//! Exact original backup provider transport. No retry or status-to-PUT
//! conversion. A current committed provider enrollment is re-resolved
//! around every call; the endpoint is pinned operator configuration, not
//! a URI supplied by a request.
use crate::{codec::time, transport::ClientIdentity};
use meta_protocol::{command::InstantValue, rpc as wire};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use rustls::{crypto::CryptoProvider, RootCertStore};
use sha2::{Digest, Sha256};
use std::{io, sync::Arc, time::Duration};
use tonic::{transport::Channel, Request};
mod channel;
use channel::{Connection, ProviderTransport};
const CONTROL: usize = 16 * 1024;
const CHUNK: usize = 1024 * 1024;
const WIRE: usize = CHUNK + CONTROL;
type Client = wire::meta_backup_provider_service_client::MetaBackupProviderServiceClient<Channel>;
use meta_protocol::receipt::archive::transfer::ProviderIdentity;
/// One actual root owner and its original current peer network factory.
/// Follower leadership/descriptor are discovery only. Neither can grant a
/// provider operation without the current root leader's fresh ReadIndex.
pub struct RootProviderResolver {
    root: std::sync::Weak<meta_raft::node::RunningGroup>,
    pub(super) network: Arc<dyn crate::peer::RootRecoveryPeerClient>,
    pub(super) certificate: [u8; 32],
    pub(super) clock: Arc<dyn TrustedReadClock>,
}
impl RootProviderResolver {
    pub fn new(
        root: &Arc<meta_raft::node::RunningGroup>,
        network: Arc<dyn crate::peer::RootRecoveryPeerClient>,
        certificate: [u8; 32],
        clock: Arc<dyn TrustedReadClock>,
    ) -> io::Result<Self> {
        if certificate == [0; 32] {
            return Err(invalid());
        } // The physical snapshot authority retains the provider client; a
          // strong resolver backreference would keep its RocksDB owner alive.
        Ok(Self {
            root: Arc::downgrade(root),
            network,
            certificate,
            clock,
        })
    }
    pub(super) fn root(&self) -> io::Result<Arc<meta_raft::node::RunningGroup>> {
        self.root
            .upgrade()
            .ok_or_else(|| io::Error::other("actual original root provider owner stopped"))
    }
    async fn current(&self, deadline: ReadDeadline) -> io::Result<ProviderIdentity> {
        let root = self.root()?;
        let leader = root.observed_leader().await.ok_or_else(invalid)?;
        let p = if leader == root.placement().node_id {
            root.current_backup_provider(self.certificate, deadline, self.clock.clone())
                .await?
                .1
        } else {
            let descriptor = root.local_root_peer_descriptor().await?;
            let remote = descriptor
                .replica_nodes
                .iter()
                .find(|n| n.voter && n.placement.node_id == leader)
                .ok_or_else(invalid)?;
            self.network
                .provider_role(
                    remote,
                    descriptor.membership_log_id,
                    self.certificate,
                    deadline,
                )
                .await?
        };
        if root.observed_leader().await != Some(leader) || p.certificate_sha256 != self.certificate
        {
            return Err(invalid());
        }
        check(self.clock.as_ref(), deadline)?;
        Ok(p)
    }
}
/// The sealed capture, its bounded manifest, or the selected terminal
/// receipt/index bytes released by the original committed START.
pub(super) enum SealedBackupSource {
    Manifest(std::io::Cursor<Vec<u8>>),
    Capture(meta_raft::replica::RootRecoveryCapture),
    Receipt(std::io::Cursor<Vec<u8>>),
    Index(std::io::Cursor<Vec<u8>>),
}
impl std::io::Read for SealedBackupSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Manifest(v) | Self::Receipt(v) | Self::Index(v) => v.read(out),
            Self::Capture(v) => v.read(out),
        }
    }
}
fn full_id(v: &wire::RaftLogId) -> io::Result<(u64, u64, u64)> {
    Ok((required(v.term)?, required(v.node_id)?, required(v.index)?))
}
struct Settings {
    transport: ProviderTransport,
    resolver: Arc<RootProviderResolver>,
    max_object: u64,
}
#[derive(Clone)]
pub struct BackupProviderClient(Arc<Settings>);
fn invalid() -> io::Error {
    crate::error::provider_error(io::ErrorKind::Other)
}
fn required<T>(v: Option<T>) -> io::Result<T> {
    v.ok_or_else(invalid)
}
fn check(clock: &dyn TrustedReadClock, deadline: ReadDeadline) -> io::Result<()> {
    deadline.check(clock.now()?, None).map_err(|_| invalid())
}
impl BackupProviderClient {
    pub(super) fn resolver(&self) -> &Arc<RootProviderResolver> {
        &self.0.resolver
    }
    pub fn new(
        https: String,
        dns: String,
        identity: ClientIdentity,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        resolver: Arc<RootProviderResolver>,
        connect_timeout: Duration,
        max_object: u64,
    ) -> io::Result<Self> {
        Self::new_with_tasks(
            https,
            dns,
            identity,
            roots,
            crypto,
            resolver,
            connect_timeout,
            max_object,
            crate::task::TaskGroup::new(),
        )
    }
    /// Construct a provider client whose idle timer is owned by the host.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_tasks(
        https: String,
        dns: String,
        identity: ClientIdentity,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        resolver: Arc<RootProviderResolver>,
        connect_timeout: Duration,
        max_object: u64,
        tasks: crate::task::TaskGroup,
    ) -> io::Result<Self> {
        if max_object == 0 {
            return Err(invalid());
        }
        let transport = ProviderTransport::new_with_tasks(
            https,
            dns,
            identity,
            roots,
            crypto,
            connect_timeout,
            tasks,
        )?;
        Ok(Self(Arc::new(Settings {
            transport,
            resolver,
            max_object,
        })))
    }

    async fn current(&self, deadline: ReadDeadline) -> io::Result<ProviderIdentity> {
        let clock = self.0.resolver.clock.as_ref();
        check(clock, deadline)?;
        let p = self.0.resolver.current(deadline).await?;
        if p.certificate_sha256 == [0; 32]
            || p.enrollment_revision == 0
            || p.enrollment_sha256 == [0; 32]
            || p.process_sha256 == [0; 32]
        {
            return Err(invalid());
        }
        check(clock, deadline)?;
        Ok(p)
    }

    async fn connect(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<(ProviderIdentity, Client, Connection)> {
        let transport = &self.0.transport;
        let observed = transport.generation()?;
        let p = self
            .current(deadline)
            .await
            .inspect_err(|_| transport.retire(&observed))?;
        let connection = transport.checkout(&observed, &p, deadline).await?;
        transport.confirm(&connection, self.current(deadline).await)?;
        let client = self.0.transport.client(&connection)?;
        check(self.0.resolver.clock.as_ref(), deadline)?;
        Ok((p, client, connection))
    }

    async fn finish_read(
        &self,
        connection: Connection,
        deadline: ReadDeadline,
        cold_clock: Option<&dyn TrustedReadClock>,
    ) -> io::Result<()> {
        let transport = &self.0.transport;
        transport.confirm(&connection, self.current(deadline).await)?;
        transport.return_read(
            connection,
            deadline,
            self.0.resolver.clock.as_ref(),
            cold_clock,
        )
    }
    pub async fn preflight(
        &self,
        input: wire::MetaBackupPreflightRequest,
        deadline: ReadDeadline,
    ) -> io::Result<wire::MetaBackupPreflightResponse> {
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            let claim = required(input.claim.as_ref())?;
            if time(required(claim.absolute_deadline)?).map_err(|_| invalid())?
                != deadline.absolute_deadline()
            {
                return Err(invalid());
            }
            let expected = full_id(required(input.expected_applied.as_ref())?)?;
            let horizon = time(required(claim.required_through)?).map_err(|_| invalid())?;
            let (_, mut c, connection) = self.connect(deadline).await?;
            let mut req = Request::new(input.clone());
            req.set_timeout(deadline.remaining_monotonic());
            let out = c
                .preflight_backup_target(req)
                .await
                .map_err(|status| crate::error::provider_rpc_failure(&status))?
                .into_inner();
            let observed = full_id(required(out.observed_applied.as_ref())?)?;
            let sampled = time(required(out.observed_at)?).map_err(|_| invalid())?;
            let available =
                time(required(out.default_compliance_through)?).map_err(|_| invalid())?;
            let now = self.0.resolver.clock.now()?;
            check(self.0.resolver.clock.as_ref(), deadline)?;
            require_default_protection(sampled, available, horizon, now).map_err(|_| invalid())?;
            if out.claim != input.claim
                || expected.2 > observed.2
                || (expected.0, expected.1) > (observed.0, observed.1)
                || (expected.2 == observed.2 && expected != observed)
            {
                return Err(invalid());
            }
            self.finish_read(connection, deadline, None).await?;
            Ok(out)
        })
        .await
        .map_err(|_| crate::error::provider_timeout())?
    }
    /// Called exactly once after actual durable START. The provider independently
    /// performs the one-use durable admission before its one SDK PUT.
    /// A returned original ACK is validated locally and returned for immediate
    /// durable recording: never perform another network operation first.
    pub(super) async fn put_once(
        &self,
        started: wire::MetaBackupStartedClaim,
        mut source: SealedBackupSource,
        deadline: ReadDeadline,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> io::Result<wire::MetaBackupPutAck> {
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            use std::io::Read;
            use wire::meta_backup_put_frame::Value;
            let permit = Arc::new(permit);
            let producer_permit = permit.clone();
            let claim = required(started.claim.as_ref())?;
            let target = required(claim.target.as_ref())?;
            let size = u64::try_from(required(target.size_bytes)?).map_err(|_| invalid())?;
            let expected: [u8; 32] = target
                .content_sha256
                .as_slice()
                .try_into()
                .map_err(|_| invalid())?;
            if size == 0
                || size > self.0.max_object
                || expected == [0; 32]
                || time(required(claim.absolute_deadline)?).map_err(|_| invalid())?
                    != deadline.absolute_deadline()
            {
                return Err(invalid());
            }
            match (&source, claim.slot) {
                (SealedBackupSource::Manifest(_), 1) | (SealedBackupSource::Capture(_), 2)
                    if claim.archive_operation_id.is_empty() => {}
                (SealedBackupSource::Receipt(v), 3) | (SealedBackupSource::Index(v), 4)
                    if (1..=128).contains(&claim.archive_operation_id.len())
                        && v.position() == 0
                        && v.get_ref().len() as u64 == size
                        && <[u8; 32]>::from(Sha256::digest(v.get_ref())) == expected => {}
                _ => return Err(invalid()),
            }
            let (p, mut c, _one_use) = self.connect(deadline).await?;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let header = started.clone();
            let clock = self.0.resolver.clock.clone();
            let producer = tokio::task::spawn_blocking(move || -> io::Result<()> {
                let _permit = producer_permit;
                tx.blocking_send(wire::MetaBackupPutFrame {
                    value: Some(Value::Header(wire::MetaBackupPutHeader {
                        started: Some(header),
                    })),
                })
                .map_err(|_| invalid())?;
                let mut offset = 0;
                let mut sha = Sha256::new();
                while offset < size {
                    check(clock.as_ref(), deadline)?;
                    let mut data = vec![0; ((size - offset).min(CHUNK as u64)) as usize];
                    source.read_exact(&mut data)?;
                    sha.update(&data);
                    let n = data.len() as u64;
                    tx.blocking_send(wire::MetaBackupPutFrame {
                        value: Some(Value::Chunk(wire::MetaBackupDataChunk {
                            offset: Some(offset),
                            data,
                        })),
                    })
                    .map_err(|_| invalid())?;
                    offset += n;
                }
                let mut extra = [0];
                if source.read(&mut extra)? != 0 || <[u8; 32]>::from(sha.finalize()) != expected {
                    return Err(invalid());
                }
                Ok(())
            });
            let mut req = Request::new(tokio_stream::wrappers::ReceiverStream::new(rx));
            req.set_timeout(deadline.remaining_monotonic());
            let out = c
                .put_reserved_backup(req)
                .await
                .map_err(|_| invalid())?
                .into_inner();
            producer.await.map_err(|_| invalid())??;
            let admission = required(out.admission.as_ref())?;
            let original = required(out.original.as_ref())?;
            let start = required(started.started_at.as_ref())?;
            let applied = required(admission.admitted_at.as_ref())?;
            let a = full_id(start)?;
            let b = full_id(applied)?;
            if out.started.as_ref() != Some(&started)
                || admission.started_at.as_ref() != Some(start)
                || a.2 >= b.2
                || (a.0, a.1) > (b.0, b.1)
                || admission.provider_certificate_sha256 != p.certificate_sha256
                || admission.provider_enrollment_revision != Some(p.enrollment_revision)
                || admission.provider_enrollment_sha256 != p.enrollment_sha256
                || admission.permanent_process_sha256 != p.process_sha256
                || admission.claim_id.len() != 32
                || admission.claim_id == [0; 32]
                || original.target.as_ref() != Some(target)
                || original.version_id.is_empty()
            {
                return Err(invalid());
            }
            // A valid original ACK is not permission for any new I/O. Preserve
            // exactly these facts even if owner/provider changes before recording.
            Ok(out)
        })
        .await
        .map_err(|_| invalid())?
    }
    pub async fn verify_known(
        &self,
        input: wire::MetaBackupVerifyRequest,
        deadline: ReadDeadline,
    ) -> io::Result<wire::MetaBackupVerifyResponse> {
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            if time(required(input.absolute_deadline)?).map_err(|_| invalid())?
                != deadline.absolute_deadline()
            {
                return Err(invalid());
            }
            let (_, mut c, connection) = self.connect(deadline).await?;
            let mut req = Request::new(input.clone());
            req.set_timeout(deadline.remaining_monotonic());
            let out = c
                .verify_reserved_backup(req)
                .await
                .map_err(|status| crate::error::provider_rpc_failure(&status))?
                .into_inner();
            let target = required(required(input.original.as_ref())?.target.as_ref())?;
            let minimum = time(required(input.required_through)?).map_err(|_| invalid())?;
            let observed = time(required(out.observed_at)?).map_err(|_| invalid())?;
            let retained = time(required(out.retained_through)?).map_err(|_| invalid())?;
            if out.request.as_ref() != Some(&input)
                || out.observed_content_sha256 != target.content_sha256
                || retained < minimum
                || retained <= observed
                || observed > self.0.resolver.clock.now()?
                || observed.nano % 1000 != 0
            {
                return Err(invalid());
            }
            self.finish_read(connection, deadline, None).await?;
            Ok(out)
        })
        .await
        .map_err(|_| crate::error::provider_timeout())?
    }
    /// One strictly bounded range and its original immutable retention
    /// observation. No bytes escape before exact terminal + EOF + current role.
    pub async fn read_range(
        &self,
        input: wire::MetaBackupReadClaim,
        deadline: ReadDeadline,
    ) -> io::Result<(Vec<u8>, InstantValue, InstantValue)> {
        if input.captured_archive_member.is_some() {
            return Err(invalid());
        }
        self.read_selected(input, None, None, deadline, None).await
    }
    pub async fn read_captured_range(
        &self,
        input: wire::MetaBackupReadClaim,
        witness: Option<&dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
        deadline: ReadDeadline,
    ) -> io::Result<(Vec<u8>, InstantValue, InstantValue)> {
        use wire::meta_backup_read_claim::CapturedArchiveMember as M;
        if !matches!(
            (&input.captured_archive_member, witness),
            (Some(M::CapturedWitness(_)), Some(_)) | (Some(M::CapturedCustody(_)), None)
        ) {
            return Err(invalid());
        }
        self.read_selected(input, witness, None, deadline, None)
            .await
    }
    pub(super) async fn read_current_witness_range(
        &self,
        input: wire::MetaBackupReadClaim,
        witness: &dyn meta_protocol::receipt::archive::index::WitnessProofSource,
        deadline: ReadDeadline,
    ) -> io::Result<(Vec<u8>, InstantValue, InstantValue)> {
        use wire::meta_backup_read_claim::CapturedArchiveMember as M;
        if !matches!(
            &input.captured_archive_member,
            Some(M::CoverageCurrentWitness(_) | M::ReceiptIndexPathWitness(_))
        ) || !input.canonical_snapshot_manifest_sha256.is_empty()
        {
            return Err(invalid());
        }
        self.read_selected(input, Some(witness), None, deadline, None)
            .await
    }
    pub(super) async fn read_receipt_admission_range(
        &self,
        input: wire::MetaBackupReadClaim,
        intent: &dyn meta_protocol::receipt::archive::index::WitnessProofSource,
        witness: &dyn meta_protocol::receipt::archive::index::WitnessProofSource,
        deadline: ReadDeadline,
        clock: Arc<meta_raft::replica::OperationClock>,
    ) -> io::Result<(Vec<u8>, InstantValue, InstantValue)> {
        if !matches!(
            &input.captured_archive_member,
            Some(wire::meta_backup_read_claim::CapturedArchiveMember::ReceiptAdmissionWitness(_))
        ) || !input.canonical_snapshot_manifest_sha256.is_empty()
        {
            return Err(invalid());
        }
        self.read_selected(
            input,
            Some(witness),
            Some(intent),
            deadline,
            Some(clock.as_ref()),
        )
        .await
    }
    async fn read_selected(
        &self,
        input: wire::MetaBackupReadClaim,
        witness: Option<&dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
        intent: Option<&dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
        deadline: ReadDeadline,
        cold_clock: Option<&dyn TrustedReadClock>,
    ) -> io::Result<(Vec<u8>, InstantValue, InstantValue)> {
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            use wire::meta_backup_read_frame::Value;
            let clock = cold_clock.unwrap_or(self.0.resolver.clock.as_ref());
            check(clock, deadline)?;
            let length = required(input.length)?;
            let offset = required(input.offset)?;
            let target = required(required(input.original.as_ref())?.target.as_ref())?;
            let size = u64::try_from(required(target.size_bytes)?).map_err(|_| invalid())?;
            use wire::meta_backup_read_claim::CapturedArchiveMember as M;
            let captured = input.captured_archive_member.is_some();
            let fixed = match &input.captured_archive_member {
                Some(M::CapturedWitness(w)) => w.usage == 2,
                Some(M::CapturedCustody(w)) => w.usage == 2,
                Some(M::CoverageCurrentWitness(w)) => w.usage == 2,
                Some(M::ReceiptIndexPathWitness(_) | M::ReceiptAdmissionWitness(_)) => false,
                None => false,
            };
            if (fixed && (length != 0 || offset != 0))
                || (!fixed && length == 0)
                || (!captured && length > CHUNK as u64)
                || size > self.0.max_object
                || offset.checked_add(length).is_none_or(|v| v > size)
            {
                return Err(invalid());
            }
            if time(required(input.absolute_deadline)?).map_err(|_| invalid())?
                != deadline.absolute_deadline()
            {
                return Err(invalid());
            }
            let minimum = time(required(input.required_through)?).map_err(|_| invalid())?;
            let (_, mut c, connection) = self.connect(deadline).await?;
            check(clock, deadline)?;
            let (mut stream, mut producer) = if captured {
                let (frames, producer) = captured_frames(input, witness, intent)?;
                let mut req = Request::new(frames);
                req.set_timeout(deadline.remaining_monotonic());
                let stream = c
                    .max_encoding_message_size(super::spool::CAPTURED_CONTROL)
                    .read_captured_archive_range(req)
                    .await;
                (
                    stream
                        .map_err(|status| crate::error::provider_rpc_failure(&status))?
                        .into_inner(),
                    Some(producer),
                )
            } else {
                let mut req = Request::new(input);
                req.set_timeout(deadline.remaining_monotonic());
                (
                    c.read_exact_backup_range(req)
                        .await
                        .map_err(|status| crate::error::provider_rpc_failure(&status))?
                        .into_inner(),
                    None,
                )
            };
            let mut data = Vec::new();
            data.try_reserve_exact(usize::try_from(length).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            let mut sha = Sha256::new();
            loop {
                check(clock, deadline)?;
                match required(
                    required(
                        stream
                            .message()
                            .await
                            .map_err(|status| crate::error::provider_rpc_failure(&status))?,
                    )?
                    .value,
                )? {
                    Value::Chunk(chunk) => {
                        if chunk.offset != Some(offset + data.len() as u64)
                            || chunk.data.is_empty()
                            || chunk.data.len() > CHUNK
                            || (data.len() as u64)
                                .checked_add(chunk.data.len() as u64)
                                .is_none_or(|n| n > length)
                        {
                            return Err(invalid());
                        }
                        sha.update(&chunk.data);
                        data.extend(chunk.data);
                    }
                    Value::End(end) => {
                        let digest: [u8; 32] = sha.finalize().into();
                        let observed = time(required(end.observed_at)?).map_err(|_| invalid())?;
                        let retained =
                            time(required(end.retained_through)?).map_err(|_| invalid())?;
                        if data.len() as u64 != length
                            || end.next_offset != Some(offset + length)
                            || end.bytes_read != Some(length)
                            || end.range_sha256 != digest
                            || retained < minimum
                            || retained <= observed
                            || observed > clock.now()?
                            || observed.nano % 1000 != 0
                            || stream
                                .message()
                                .await
                                .map_err(|status| crate::error::provider_rpc_failure(&status))?
                                .is_some()
                        {
                            return Err(invalid());
                        }
                        drop(stream);
                        if let Some(task) = producer.take() {
                            task.await.map_err(|_| invalid())??;
                        }
                        check(clock, deadline)?;
                        self.finish_read(connection, deadline, cold_clock).await?;
                        return Ok((data, observed, retained));
                    }
                }
            }
        })
        .await
        .map_err(|_| crate::error::provider_timeout())?
    }
}

/// One original captured stream sender. The sealed spool reader owns its
/// charged resource until the real producer stops, even if RPC is canceled.
fn captured_frames(
    input: wire::MetaBackupReadClaim,
    witness: Option<&dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
    intent: Option<&dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
) -> io::Result<(
    tokio_stream::wrappers::ReceiverStream<wire::MetaBackupCapturedReadFrame>,
    tokio::task::JoinHandle<io::Result<()>>,
)> {
    use super::spool::{MAX_CANONICAL_WITNESS_BYTES, WITNESS_CHUNK_BYTES};
    use wire::{
        meta_backup_captured_read_frame::Value, MetaBackupCapturedReadFrame as Frame,
        MetaBackupCapturedReadHeader, MetaBackupWitnessChunk,
    };
    let (len, digest, reader) = match witness {
        Some(w) => {
            if w.len() == 0 || w.len() > MAX_CANONICAL_WITNESS_BYTES {
                return Err(invalid());
            }
            (
                w.len(),
                w.sha256(),
                Some(w.open_reader().map_err(|_| invalid())?),
            )
        }
        None => (0, Sha256::digest([]).into(), None),
    };
    let (intent_len, intent_digest, intent_reader) = match intent {
        Some(i) => {
            if i.len() == 0
                || i.len() > meta_protocol::receipt::admission::MAX_COLD_RECEIPT_INTENT_BYTES as u64
            {
                return Err(invalid());
            }
            (
                Some(i.len()),
                i.sha256().to_vec(),
                Some(i.open_reader().map_err(|_| invalid())?),
            )
        }
        None => (None, Vec::new(), None),
    };
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let producer = tokio::task::spawn_blocking(move || {
        tx.blocking_send(Frame {
            value: Some(Value::Header(MetaBackupCapturedReadHeader {
                claim: Some(input),
                witness_bytes: Some(len),
                witness_sha256: digest.to_vec(),
                original_intent_bytes: intent_len,
                original_intent_sha256: intent_digest.clone(),
            })),
        })
        .map_err(|_| invalid())?;
        if let Some(mut source) = intent_reader {
            let len = intent_len.ok_or_else(invalid)?;
            let mut offset = 0;
            let mut sha = Sha256::new();
            while offset < len {
                let width = (len - offset).min(WITNESS_CHUNK_BYTES as u64) as usize;
                let mut data = vec![0; width];
                source.read_exact(&mut data)?;
                sha.update(&data);
                tx.blocking_send(Frame {
                    value: Some(Value::OriginalIntentChunk(MetaBackupWitnessChunk {
                        offset: Some(offset),
                        data,
                    })),
                })
                .map_err(|_| invalid())?;
                offset += width as u64;
            }
            let mut extra = [0];
            if source.read(&mut extra)? != 0
                || <[u8; 32]>::from(sha.finalize()).as_slice() != intent_digest.as_slice()
            {
                return Err(invalid());
            }
        }
        if let Some(mut source) = reader {
            let mut offset = 0;
            let mut sha = Sha256::new();
            while offset < len {
                let width = (len - offset).min(WITNESS_CHUNK_BYTES as u64) as usize;
                let mut data = vec![0; width];
                source.read_exact(&mut data)?;
                sha.update(&data);
                tx.blocking_send(Frame {
                    value: Some(Value::Chunk(MetaBackupWitnessChunk {
                        offset: Some(offset),
                        data,
                    })),
                })
                .map_err(|_| invalid())?;
                offset += width as u64;
            }
            let mut extra = [0];
            if source.read(&mut extra)? != 0 || <[u8; 32]>::from(sha.finalize()) != digest {
                return Err(invalid());
            }
        }
        Ok(())
    });
    Ok((tokio_stream::wrappers::ReceiverStream::new(rx), producer))
}

mod coverage;

mod protection;
use protection::require_default_protection;
