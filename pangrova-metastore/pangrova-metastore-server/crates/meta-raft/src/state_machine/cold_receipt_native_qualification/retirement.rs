//! Start on the committed hot receipt with no archive objects. Each
//! transition is selected anew from the single-voter Raft state machine.
use super::*;
use crate::node::{BackupAuthorityClaim as Claim, ReceiptRetirementWork};
use meta_protocol::receipt_archive_model::transfer::OriginalProviderSlotKind;
use std::io::Read;

struct IndexPages<'a> {
    group: &'a RootGroup,
    clock: &'a Arc<ActualClock>,
    work: &'a ReceiptRetirementWork,
    objects: &'a [(ImmutableObjectRef, Vec<u8>)],
    corrupt: bool,
}
impl WitnessedArchiveReader for IndexPages<'_> {
    fn new_witness(
        &mut self,
        root: [u8; 32],
        budget: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        Ok(Box::new(ProofBuilder {
            root,
            count: 0,
            raw: Vec::new(),
            budget,
        }))
    }
    fn read_exact(
        &mut self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        let claim = self.work.index_claim(object, usage, witness)?;
        let peer = [5; 32];
        let caller = claim.owner.credential_sha256;
        let deadline = self.work.deadline();
        let rt = tokio::runtime::Handle::current();
        let preflight = rt
            .block_on(self.group.read_receipt_index_witness_preflight(
                claim.clone(),
                peer,
                caller,
                deadline,
                self.clock.clone(),
            ))
            .unwrap();
        let mut bytes = Vec::new();
        witness
            .open_reader()?
            .take(preflight.maximum_bytes)
            .read_to_end(&mut bytes)
            .unwrap();
        let proof = Arc::new(ProofBytes(bytes));
        let verify = |request| {
            rt.block_on(self.group.read_receipt_index_witness(
                request,
                proof.clone(),
                peer,
                caller,
                deadline,
                self.clock.clone(),
            ))
        };
        let mut foreign = claim.clone();
        foreign.operation = b"cold-other".to_vec();
        assert!(verify(foreign).is_err());
        verify(claim.clone()).unwrap();
        let mut page = self
            .objects
            .iter()
            .find(|(original, _)| original == object)
            .unwrap()
            .1
            .clone();
        verify(claim).unwrap();
        if self.corrupt {
            page[0] ^= 1;
        }
        Ok(page)
    }
}

pub(super) async fn qualify(
    group: &RootGroup,
    db: &GroupDb,
    clock: &Arc<ActualClock>,
    owner: &ArchiveAuthority,
    provider: &ProviderIdentity,
    limits: ArchiveLimits,
    base: InstantValue,
) -> Vec<(ImmutableObjectRef, Vec<u8>)> {
    let caller = owner.credential_sha256;
    let peer = provider.certificate_sha256;
    let now = clock.now().unwrap();
    let outer = ReadDeadline::start_recovery(now, shift(now, 20), Duration::from_secs(20)).unwrap();
    let g = state_model::decode_active_generation(
        &db.read(Family::HardState, state_model::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let expires = selection::scoped_expiry(base);
    let beyond_role =
        ReadDeadline::start_recovery(now, shift(expires, 1), Duration::from_secs(65)).unwrap();
    assert!(outer.absolute_deadline() < expires);
    let transfer_key = state_model::archive_transfer_key(g, EXECUTION_OWNER_SCOPE).unwrap();
    let transfer = || db.read(Family::State, &transfer_key).unwrap().unwrap();
    let mut objects = Vec::new();
    assert!(group
        .receipt_retirement_work([99; 32], peer, outer, clock.clone())
        .await
        .unwrap()
        .is_none());
    assert!(group
        .receipt_retirement_work(caller, [99; 32], outer, clock.clone())
        .await
        .is_err());
    for (round, operation) in [b"cold-old", b"cold-two"].iter().enumerate() {
        let key = state_model::receipt_key(g, EXECUTION_OWNER_SCOPE, *operation).unwrap();
        let hot = || db.read(Family::Auxiliary, &key).unwrap();
        let raw = hot().unwrap();
        let mut paths = 0;
        let mut uploads = Vec::new();
        let mut confirmations = 0;
        let mut preflight = 0;
        for phase in (2 * round)..9 {
            assert_eq!(hot().as_ref(), Some(&raw));
            if matches!(phase, 2 | 3 | 6) {
                // Neither Begin nor a Reserved receipt/index may reach a
                // provider preflight with a truncated operating window.
                let prior = transfer();
                assert!(matches!(
                    group
                        .receipt_retirement_work(caller, peer, beyond_role, clock.clone())
                        .await,
                    Err(crate::state_machine::ReadFailure::DeadlineExceeded)
                ));
                assert_eq!(transfer(), prior);
                assert_eq!(hot().as_ref(), Some(&raw));
            }
            let verify_ack = matches!(phase, 4 | 7);
            let operation_deadline = if verify_ack { beyond_role } else { outer };
            let mut work = group
                .receipt_retirement_work(caller, peer, operation_deadline, clock.clone())
                .await
                .unwrap_or_else(|e| panic!("phase {phase}: {e:?}"))
                .unwrap_or_else(|| panic!("missing phase {phase}"));
            let deadline = work.deadline();
            assert_eq!(work.verification().is_some(), verify_ack);
            if verify_ack {
                assert_eq!(deadline.absolute_deadline(), expires);
                assert!(deadline.monotonic_end() <= beyond_role.monotonic_end());
            } else {
                assert_eq!(deadline.absolute_deadline(), outer.absolute_deadline());
                assert_eq!(deadline.monotonic_end(), outer.monotonic_end());
            }
            if work.needs_index_path() {
                assert_eq!(round, 1);
                assert!(matches!(phase, 5 | 6 | 8));
                let resolve = |corrupt| {
                    tokio::task::block_in_place(|| {
                        work.resolve_index(&mut IndexPages {
                            group,
                            clock,
                            work: &work,
                            objects: &objects,
                            corrupt,
                        })
                    })
                };
                assert!(resolve(true).is_err());
                assert_eq!(hot().as_ref(), Some(&raw));
                work = resolve(false).unwrap();
                paths += 1;
            }
            assert_eq!(work.retires(), phase == 8);
            if let Some((slot, expected_applied)) = work.preflight() {
                assert_eq!(slot.route.scope_id, EXECUTION_OWNER_SCOPE);
                assert_eq!(slot.absolute_deadline, outer.absolute_deadline());
                assert!(slot.absolute_deadline < slot.required_through);
                assert!(beyond_role.absolute_deadline() < slot.required_through);
                assert_eq!(
                    slot.archive_operation_id.as_deref(),
                    Some(operation.as_slice())
                );
                assert_eq!(&slot.owner, owner);
                let claim = Claim::Preflight {
                    slot: slot.clone(),
                    expected_applied,
                };
                group
                    .read_backup_authority(claim, peer, caller, deadline, clock.clone())
                    .await
                    .unwrap();
                preflight += 1;
            }
            let confirmation = if let Some(v) = work.verification() {
                assert_eq!(v.started.slot.absolute_deadline, outer.absolute_deadline());
                assert_eq!(v.absolute_deadline, expires);
                group
                    .read_backup_authority(
                        Claim::Verify(v.clone()),
                        peer,
                        caller,
                        deadline,
                        clock.clone(),
                    )
                    .await
                    .unwrap();
                confirmations += 1;
                Some(
                    FixedRetentionEvidence::from_provider_observation(
                        &v.original,
                        now,
                        v.required_through,
                        shift(base, 300),
                        limits.max_object_bytes,
                    )
                    .unwrap(),
                )
            } else {
                None
            };
            let started = group
                .advance_receipt_retirement(&mut work, confirmation, clock.clone())
                .await
                .unwrap_or_else(|e| panic!("phase {phase} commit: {e:?}"));
            assert_eq!(work.starts_upload(), started.is_some());
            if let Some((start, body)) = started {
                let target = &start.slot.target;
                assert_eq!(target.size_bytes, body.len() as i64);
                assert_eq!(target.content_sha256, sha(&body));
                if uploads.is_empty() {
                    assert_eq!(body, raw);
                }
                uploads.push(start.slot.kind);
                // No second START or PUT while an original outcome is unknown.
                assert!(group
                    .receipt_retirement_work(caller, peer, outer, clock.clone())
                    .await
                    .is_err());
                let preview = group
                    .read_backup_authority(
                        Claim::Preview(start.clone()),
                        peer,
                        caller,
                        deadline,
                        clock.clone(),
                    )
                    .await
                    .unwrap();
                let claim = preview.preview_claim_id.unwrap();
                let admission = group
                    .admit_backup_put(
                        start.clone(),
                        peer,
                        caller,
                        claim,
                        provider.enrollment_revision,
                        deadline,
                        clock.clone(),
                    )
                    .await
                    .unwrap();
                assert!(group
                    .admit_backup_put(
                        start.clone(),
                        peer,
                        caller,
                        claim,
                        provider.enrollment_revision,
                        deadline,
                        clock.clone()
                    )
                    .await
                    .is_err());
                assert!(group
                    .receipt_retirement_work(caller, peer, outer, clock.clone())
                    .await
                    .is_err());
                let original = object(target, "original-v1");
                assert!(objects.iter().all(|(v, _)| v != &original));
                objects.push((original.clone(), body));
                group
                    .acknowledge_receipt_transfer(
                        &work,
                        admission.admission,
                        original,
                        deadline,
                        clock.clone(),
                    )
                    .await
                    .unwrap();
            }
        }
        assert_eq!(
            uploads,
            [
                OriginalProviderSlotKind::Receipt,
                OriginalProviderSlotKind::Index
            ]
        );
        assert_eq!((preflight, confirmations), (3, 2));
        assert_eq!(paths, 3 * round);
        assert!(hot().is_none());
        let root = db
            .read(
                Family::State,
                &state_model::archive_root_key(g, EXECUTION_OWNER_SCOPE).unwrap(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            ArchiveRoot::decode(&root, limits).unwrap().1.count,
            round as u64 + 1
        );
        let transfer = transfer();
        assert!(
            ArchiveTransferState::decode(&transfer, limits.max_object_bytes)
                .unwrap()
                .1
                .active
                .is_idle()
        );
    }
    objects
}
