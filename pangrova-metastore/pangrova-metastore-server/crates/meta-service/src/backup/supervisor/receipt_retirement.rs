//! One terminal receipt per elected local maintenance turn. The Raft owner
//! reselects the exact durable phase after every commit and on restart.
use super::*;
use meta_protocol::receipt::archive::transfer::OriginalProviderSlotKind;
use meta_protocol::{
    immutable_index_pages::PathReadLimits,
    receipt::archive::index::{
        OriginalReadUse, OriginalReadWitness, WitnessProofBuilder, WitnessProofSource,
        WitnessedArchiveReader,
    },
    storage_model::CodecError,
};
use meta_raft::node::{BackupStartedClaim, ReceiptRetirementWork};

struct IndexReader<'a> {
    work: &'a ReceiptRetirementWork,
    client: BackupProviderClient,
    runtime: tokio::runtime::Handle,
    spool: Arc<crate::backup::spool::WitnessSpoolPool>,
    check: Arc<dyn Fn() -> io::Result<()> + Send + Sync>,
}
impl WitnessedArchiveReader for IndexReader<'_> {
    fn new_witness(
        &mut self,
        root: [u8; 32],
        budget: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        self.spool.new_path(
            &self.work.route().scope_id,
            root,
            budget,
            OriginalReadWitness::maximum_stream_bytes(budget)?,
            self.check.clone(),
        )
    }
    fn read_exact(
        &mut self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        (self.check)().map_err(|_| CodecError::Inconsistent)?;
        let claim = self.work.index_claim(object, usage, witness)?;
        let selected = wire::MetaReceiptIndexPathWitness {
            scope_route: Some(wire_route(claim.scope_route.clone())),
            transfer_sequence: Some(claim.sequence),
            archive_operation_id: claim.operation,
            current_owner: Some(wire_owner(&claim.owner)),
            root_commitment_sha256: claim.root_commitment.to_vec(),
            expected_applied: Some(wire_log(claim.expected_applied)),
        };
        let input = wire::MetaBackupReadClaim {
            route: Some(wire_route(claim.root_route.clone())),
            canonical_snapshot_manifest_sha256: Vec::new(),
            original: Some(wire_ref(&claim.original)),
            absolute_deadline: Some(wire_time(claim.absolute_deadline)),
            offset: Some(claim.offset),
            length: Some(claim.length),
            required_through: Some(wire_time(claim.required_through)),
            captured_archive_member: Some(
                wire::meta_backup_read_claim::CapturedArchiveMember::ReceiptIndexPathWitness(
                    selected,
                ),
            ),
        };
        let page = self
            .runtime
            .block_on(
                self.client
                    .read_current_witness_range(input, witness, self.work.deadline()),
            )
            .map_err(|_| CodecError::Inconsistent)?;
        (self.check)().map_err(|_| CodecError::Inconsistent)?;
        Ok(page.0)
    }
}

fn started_wire(started: &BackupStartedClaim) -> wire::MetaBackupStartedClaim {
    wire::MetaBackupStartedClaim {
        claim: Some(wire_slot(&started.slot)),
        started_at: Some(wire_log(started.started_at)),
    }
}

impl RootBackupSupervisor {
    async fn read_index_path(
        &self,
        work: ReceiptRetirementWork,
    ) -> io::Result<ReceiptRetirementWork> {
        let deadline = work.deadline();
        let cancel = Arc::new(AtomicBool::new(false));
        let _guard = CancelWitness(cancel.clone());
        let check = witness_guard(
            Arc::new(self.permit(deadline).await?),
            cancel,
            self.clock.clone(),
            deadline,
        );
        let runtime = tokio::runtime::Handle::current();
        let client = self.upload.clone();
        let spool = self.spool.clone();
        // Never retain a storage read view while awaiting a provider RPC.
        let task = tokio::task::spawn_blocking(move || {
            let mut reader = IndexReader {
                work: &work,
                client,
                runtime,
                spool,
                check,
            };
            work.resolve_index(&mut reader)
        });
        tokio::time::timeout_at(deadline.monotonic_end(), task)
            .await
            .map_err(err)?
            .map_err(err)?
    }
    pub(super) async fn retire_terminal_receipt(
        &self,
        credential: [u8; 32],
        outer: ReadDeadline,
    ) -> io::Result<()> {
        // Barrier, watermark, Begin, two STARTs, two Confirms, ReserveIndex
        // and Retire. ACKs are persisted immediately in the START turn.
        let mut scope = None;
        // Confirm may need a shorter custody window. Never reuse that
        // allowance for a subsequent START, even within the same turn.
        for _ in 0..9 {
            let Some(mut work) = self
                .root
                .receipt_retirement_work(
                    credential,
                    self.provider_certificate,
                    outer,
                    self.clock.clone(),
                )
                .await
                .map_err(|e| err(format!("terminal receipt selection unavailable: {e:?}")))?
            else {
                return Ok(());
            };
            if scope.get_or_insert_with(|| work.route().clone()) != work.route() {
                return Err(err("terminal receipt scope changed during maintenance"));
            }
            let deadline = work.deadline();
            if work.needs_index_path() {
                work = self.read_index_path(work).await?;
            }
            if let Some((slot, applied)) = work.preflight() {
                self.preflight_slot(slot, applied, deadline).await?;
            }
            let confirmation = if let Some(verify) = work.verification() {
                Some(
                    self.verify_original(
                        started_wire(&verify.started),
                        verify.acknowledged_at,
                        &verify.original,
                        verify.required_through,
                        verify.admission.clone(),
                        &verify.current_owner,
                        deadline,
                    )
                    .await?,
                )
            } else {
                None
            };
            // Reserve transport capacity before making START durable. A
            // missing permit must never strand a new unresolved dispatch.
            let permit = if work.starts_upload() {
                Some(self.permit(deadline).await?)
            } else {
                None
            };
            let started = self
                .root
                .advance_receipt_retirement(&mut work, confirmation, self.clock.clone())
                .await
                .map_err(|e| err(format!("terminal receipt transition unavailable: {e:?}")))?;
            if work.retires() {
                return Ok(());
            }
            if let Some((start, body)) = started {
                let source = match start.slot.kind {
                    OriginalProviderSlotKind::Receipt => {
                        SealedBackupSource::Receipt(Cursor::new(body))
                    }
                    OriginalProviderSlotKind::Index => SealedBackupSource::Index(Cursor::new(body)),
                    _ => return Err(err("invalid terminal receipt slot")),
                };
                let permit = permit.ok_or_else(|| err("receipt upload capacity missing"))?;
                let ack = self
                    .upload
                    .put_once(started_wire(&start), source, deadline, permit)
                    .await?;
                // No role lookup, retry or other object access may precede
                // preserving the provider's original ACK.
                let original = reference(ack.original).map_err(err)?;
                let admitted = admission(ack.admission).map_err(err)?;
                self.root
                    .acknowledge_receipt_transfer(
                        &work,
                        admitted,
                        original,
                        self.ack_deadline()?,
                        self.clock.clone(),
                    )
                    .await
                    .map_err(|e| err(format!("terminal receipt ACK unresolved: {e:?}")))?;
            }
        }
        Err(err(
            "terminal receipt did not complete within its transition bound",
        ))
    }
}
