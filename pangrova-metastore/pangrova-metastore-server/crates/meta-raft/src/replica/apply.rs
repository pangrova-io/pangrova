//! OpenRaft's physical apply owner. Convert one committed entry, pin the
//! group view and commit exactly the batch returned by meta-state-machine.
use crate::codec::{
    decode_stored_membership, entry_from_library, log_to_library, stored_to_library, MetaConfig,
};
use futures_util::{Stream, StreamExt};
use meta_protocol::{command::TypedResponse, storage::entry::EntryLimits};
use meta_state_machine::{plan, ApplyError, ApplyInput, CommittedCapacity, PlanContext};
use meta_storage::{AtomicBatch, BatchLimits, CommitOutcome, GroupDb, ReadView};
use openraft::{
    storage::EntryResponder,
    type_config::alias::{EntryOf, LogIdOf, StoredMembershipOf},
    OptionalSend,
};
use std::{
    io,
    sync::{Arc, Mutex, OnceLock, RwLock},
};
use tokio::sync::Semaphore;

fn error(message: &'static str) -> io::Error {
    io::Error::other(message)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub(super) type Applied = (Option<LogIdOf<MetaConfig>>, StoredMembershipOf<MetaConfig>);

/// Commit the batch planned by meta-state-machine. meta-storage owns the
/// synchronous WAL write and compare-and-swap. Raft log writes use log_store.
pub(super) fn commit_planned(
    db: &GroupDb,
    batch: AtomicBatch,
) -> Result<CommitOutcome, meta_storage::GroupError> {
    db.commit(batch)
}

pub(super) fn commit_planned_checked(
    db: &GroupDb,
    batch: AtomicBatch,
    before_write: impl FnOnce() -> Result<(), meta_storage::GroupError>,
) -> Result<CommitOutcome, meta_storage::GroupError> {
    db.commit_checked(batch, before_write)
}

pub(crate) struct ApplyCore(Arc<Inner>);
impl Clone for ApplyCore {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
pub(super) struct Inner {
    pub(super) db: GroupDb,
    pub(super) placement: meta_protocol::state::GroupPlacementIdentity,
    pub(super) live: OnceLock<crate::live_horizon::LiveHorizon>,
    pub(super) live_recovery: OnceLock<crate::recovery_floor::GroupRecoveryRuntime>,
    pub(super) root_history: Mutex<meta_protocol::root::genesis::RootHistoryVerifier>,
    crypto: OnceLock<Arc<rustls::crypto::CryptoProvider>>,
    pub(super) limits: BatchLimits,
    pub(super) entry_limits: EntryLimits,
    pub(super) apply_limits: meta_state_machine::ApplyLimits,
    pub(super) snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
    permits: Arc<Semaphore>,
    gate: RwLock<()>,
    producer: Arc<Semaphore>,
}
// The async waiter may already have gone away when a blocking read
// unwinds. RwLock only poisons writers, so quarantine inside the gate.
struct QuarantineOnPanic<'a>(&'a GroupDb);

impl Drop for QuarantineOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.quarantine();
        }
    }
}

pub(super) struct Selected {
    pub(super) generation: u64,
    pub(super) selector_raw: Vec<u8>,
    pub(super) applied_raw: Option<Vec<u8>>,
    pub(super) membership_raw: Vec<u8>,
    pub(super) applied: Applied,
}
impl Inner {
    fn guarded<T>(&self, f: impl FnOnce(&Self) -> io::Result<T>) -> io::Result<T> {
        let _guard = QuarantineOnPanic(&self.db);
        self.db.check_healthy().map_err(ioerr)?;
        f(self)
    }

    fn poisoned_gate(&self) -> io::Error {
        self.db.quarantine();
        error("state owner serialization gate poisoned")
    }

    /// The same actual host-injected original crypto provider is bound
    /// before Raft::build/replay. A signed command never obtains a default.
    pub(super) fn crypto_provider(&self) -> io::Result<&rustls::crypto::CryptoProvider> {
        self.crypto
            .get()
            .map(Arc::as_ref)
            .ok_or_else(|| error("actual selected signature crypto provider not armed"))
    }

    pub(super) fn corrupt<T>(&self, msg: &'static str) -> io::Result<T> {
        self.db.quarantine();
        Err(error(msg))
    }

    pub(super) fn selected(&self, view: &ReadView<'_>) -> io::Result<Selected> {
        let selected = meta_state_machine::selected_hard_state(view).map_err(|failure| {
            self.db.quarantine();
            failure.into_io()
        })?;
        let membership = stored_to_library(selected.membership).map_err(|_| {
            self.db.quarantine();
            error("invalid durable applied membership")
        })?;
        Ok(Selected {
            generation: selected.generation,
            selector_raw: selected.selector_raw,
            applied_raw: selected.applied_raw,
            membership_raw: selected.membership_raw,
            applied: (selected.applied.map(log_to_library), membership),
        })
    }

    fn apply_one(&self, entry: EntryOf<MetaConfig>) -> Result<TypedResponse, ApplyError> {
        if let Some(horizon) = self.live.get() {
            horizon.check_id(&entry.log_id)?;
        }
        self.db.check_healthy().map_err(ioerr)?;
        // Local log bounds are enforced before append. Committed planning
        // uses the protocol and the selected durable state on every voter.
        let entry = entry_from_library(&entry);
        let view = self.db.read_view().map_err(ioerr)?;
        let ctx = PlanContext {
            batch: self.limits,
            provider: Some(self.crypto_provider()?),
            placement: Some(&self.placement),
            snapshot: None,
        };
        let planned = plan(ApplyInput::Entry(&entry), &view, &ctx)?;
        let (response, batch) = planned.into_apply()?;
        drop(view);
        match commit_planned(&self.db, batch).map_err(ioerr)? {
            CommitOutcome::Applied => Ok(response),
            CommitOutcome::CompareFailed => Err(ApplyError::corrupt(
                "state owner observed concurrent durable generation/progress change",
            )),
        }
    }
}

impl ApplyCore {
    pub(crate) fn claim(
        db: GroupDb,
        limits: BatchLimits,
        entry_limits: EntryLimits,
        apply_limits: meta_state_machine::ApplyLimits,
        snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
        permits: Arc<Semaphore>,
        placement: meta_protocol::state::GroupPlacementIdentity,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<Self> {
        db.require_identity(&super::physical_identity(&placement)?)
            .map_err(ioerr)?;
        db.require_limits(limits).map_err(ioerr)?;
        apply_limits.require_physical(limits, entry_limits.membership.max_payload_bytes)?;
        db.claim_state_owner().map_err(ioerr)?;
        let result = Self(Arc::new(Inner {
            db,
            placement,
            live: OnceLock::new(),
            live_recovery: OnceLock::new(),
            root_history: Mutex::default(),
            crypto: OnceLock::from(crypto),
            limits,
            entry_limits,
            apply_limits,
            snapshot_limits,
            permits,
            gate: RwLock::new(()),
            producer: Arc::new(Semaphore::new(1)),
        }));
        // Fail closed before serving against an unprovisioned/invalid generation.
        let view = result.0.db.read_view().map_err(ioerr)?;
        let selected = result.0.selected(&view)?;
        let a = snapshot_limits.membership;
        let b = entry_limits.membership;
        if decode_stored_membership(&selected.membership_raw, entry_limits.membership).is_err()
            || a.max_configs != b.max_configs
            || a.max_voters_per_config != b.max_voters_per_config
            || a.max_nodes != b.max_nodes
            || a.max_endpoint_bytes != b.max_endpoint_bytes
            || a.max_payload_bytes != b.max_payload_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local membership limits cannot cover committed membership",
            ));
        }
        let capacity = CommittedCapacity::from_view(&view, selected.generation).map_err(ioerr)?;
        capacity.require_local(apply_limits, snapshot_limits, entry_limits, limits)?;
        drop(view);
        Ok(result)
    }

    async fn on_worker<T, F>(&self, f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        let owned = self.0.clone();
        let permit = owned.permits.clone().acquire_owned().await.map_err(ioerr)?;
        let failure_check = owned.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            f(&owned)
        })
        .await
        .map_err(|e| {
            failure_check.db.quarantine();
            ioerr(e)
        })?
    }

    pub(super) async fn run<T, F>(&self, f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        // Queue state producers before acquiring a physical worker. A
        // cancelled waiter cannot return the lease held by a running worker.
        let producer = self
            .0
            .producer
            .clone()
            .acquire_owned()
            .await
            .map_err(ioerr)?;
        self.on_worker(move |inner| {
            let _producer = producer;
            let _exclusive = inner.gate.write().map_err(|_| inner.poisoned_gate())?;
            inner.guarded(f)
        })
        .await
    }

    /// Capture writes a private artifact, never the selected state.
    pub(super) async fn run_root_capture<T, F>(&self, f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        let producer = self
            .0
            .producer
            .clone()
            .acquire_owned()
            .await
            .map_err(ioerr)?;
        self.on_worker(move |inner| {
            let _producer = producer;
            let _stable = inner.gate.read().map_err(|_| inner.poisoned_gate())?;
            inner.guarded(f)
        })
        .await
    }

    /// Only local peer identity reads may overlap an ongoing Root export.
    /// Both use pinned views. Apply, snapshot selection and GC stay exclusive.
    pub(super) async fn run_root_transport<T, F>(&self, f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        self.on_worker(move |inner| {
            let _stable = inner.gate.read().map_err(|_| inner.poisoned_gate())?;
            inner.guarded(f)
        })
        .await
    }

    /// The original state gate and physical semaphore, with the one stream
    /// deadline checked in both queues and on the owned blocking worker.
    /// Only the fixed ingress validation/selected-aware artifact GC uses this.
    pub(super) async fn run_snapshot_stream<T, F>(
        &self,
        deadline: &mut super::read::deadline::SnapshotStreamDeadline,
        f: F,
    ) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        let owned = self.0.clone();
        let producer = deadline.acquire(owned.producer.clone()).await?;
        let permit = deadline.acquire(owned.permits.clone()).await?;
        let failure_check = owned.clone();
        let mut worker = (*deadline).clone();
        let (result, observed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _producer = producer;
            let _guard = loop {
                worker.check()?;
                match owned.gate.try_write() {
                    Ok(guard) => break guard,
                    Err(std::sync::TryLockError::Poisoned(_)) => {
                        return Err(owned.poisoned_gate());
                    }
                    Err(std::sync::TryLockError::WouldBlock) => std::thread::sleep(
                        worker
                            .deadline()
                            .remaining_monotonic()
                            .min(std::time::Duration::from_millis(1)),
                    ),
                }
            };
            worker.check()?;
            let result = owned.guarded(f)?;
            worker.check()?;
            Ok::<_, io::Error>((result, worker))
        })
        .await
        .map_err(|e| {
            failure_check.db.quarantine();
            ioerr(e)
        })??;
        *deadline = observed;
        deadline.check()?;
        Ok(result)
    }

    pub(super) fn host_permits(&self) -> Arc<Semaphore> {
        self.0.permits.clone()
    }
    pub(crate) async fn applied_state(&self) -> io::Result<Applied> {
        self.run(|inner| {
            let view = inner.db.read_view().map_err(ioerr)?;
            Ok(inner.selected(&view)?.applied)
        })
        .await
    }

    async fn apply_durable(&self, entry: EntryOf<MetaConfig>) -> io::Result<TypedResponse> {
        self.run(move |inner| match inner.apply_one(entry) {
            Ok(value) => Ok(value),
            Err(failure) => {
                if failure.quarantines() {
                    inner.db.quarantine();
                }
                Err(failure.into_io())
            }
        })
        .await
    }

    /// Test only: observe the actual same durable response immediately before
    /// the real trait responder is sent. No alternate state or apply logic.
    #[cfg(test)]
    pub(super) async fn qualification_apply_one(
        &self,
        entry: EntryOf<MetaConfig>,
    ) -> io::Result<TypedResponse> {
        self.apply_durable(entry).await
    }

    /// Exact actual RaftStateMachine::apply signature. The later outer
    /// RaftReplica also implements the original same-DB snapshot generation
    /// lifecycle; no placeholder install or unsupported-success path exists.
    pub(crate) async fn apply<Strm>(&self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = Result<EntryResponder<MetaConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            let response = self.apply_durable(entry).await?;
            // GroupDb synchronous WAL WriteBatch was durable before this
            // point. On unknown physical result, no response; original
            // recovery owner reopens and resolves the exact receipt/progress.
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{log_from_library, stored_from_library};
    use meta_common::digest::sha256;
    use meta_protocol::{
        command::MetaScopeRoute,
        group::provision::{GroupBootstrapBody, GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY},
        root::directory::ROOT_DIRECTORY_SCOPE,
        snapshot::SnapshotLimits,
        state::{
            encode_active_generation, GroupPlacementIdentity, ACTIVE_GENERATION_KEY,
            APPLIED_MEMBERSHIP_KEY, LAST_APPLIED_KEY,
        },
        storage::entry::EntryLimits,
        storage::{
            MembershipLimits, PersistedLogId, PersistedMembership, PersistedStoredMembership,
        },
    };
    use meta_state_machine::ApplyLimits;
    use meta_storage::{
        AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory, StorageIdentity,
    };
    use openraft::entry::EntryPayload;
    use openraft::{
        impls::{BasicNode, Membership},
        type_config::alias::StoredMembershipOf,
    };
    use std::{
        collections::{BTreeMap, BTreeSet},
        ffi::OsStr,
        fs,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };
    use tokio::sync::Semaphore;

    static ID: AtomicU64 = AtomicU64::new(1);

    struct TempGroup {
        root: std::path::PathBuf,
        directory: GroupDirectory,
    }
    impl TempGroup {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "meta-apply-capacity-test-{}-{}",
                std::process::id(),
                ID.fetch_add(1, Ordering::Relaxed)
            ));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&root).unwrap();
            let root = fs::canonicalize(root).unwrap();
            let directory = GroupDirectory::new(&root, OsStr::new("db")).unwrap();
            Self { root, directory }
        }
    }
    impl Drop for TempGroup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    struct Config {
        batch: BatchLimits,
        entry: EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
    }
    fn config(local: u8) -> Config {
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 16,
            max_nodes: if local == 1 { 8 } else { 32 },
            max_endpoint_bytes: 1024,
            max_payload_bytes: if local == 1 { 8192 } else { 32768 },
        };
        let features = if local == 1 {
            meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
        } else {
            meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                | meta_protocol::command::FEATURE_RENEW_OWNED
                | meta_protocol::coordinator::FEATURE_COORDINATOR
        };
        let (max_anchors, max_receipt_bytes, scan_records, scan_bytes) = if local == 1 {
            (8, 32768, 64, 1024 * 1024)
        } else {
            (16, 65536, 128, 2 * 1024 * 1024)
        };
        Config {
            batch: BatchLimits::new(
                if local == 1 { 128 } else { 256 },
                16384,
                if local == 1 { 512 * 1024 } else { 1024 * 1024 },
                if local == 1 {
                    16 * 1024 * 1024
                } else {
                    32 * 1024 * 1024
                },
            )
            .unwrap(),
            entry: EntryLimits {
                max_entry_payload_bytes: 2 * 1024 * 1024 + 256,
                max_command_bytes: 2 * 1024 * 1024,
                membership,
                supported_features: features,
            },
            apply: ApplyLimits {
                max_anchors,
                max_receipt_bytes,
                scan_records,
                scan_bytes,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 65536,
                max_records: if local == 1 { 512 } else { 1024 },
                max_stream_bytes: if local == 1 {
                    1024 * 1024
                } else {
                    2 * 1024 * 1024
                },
                max_key_bytes: if local == 1 { 8192 } else { 16375 },
                max_value_bytes: if local == 1 {
                    2 * 1024 * 1024
                } else {
                    4 * 1024 * 1024
                },
            },
        }
    }

    fn placement() -> GroupPlacementIdentity {
        GroupPlacementIdentity {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"target-group".to_vec(),
            node_id: 1,
            storage_generation: 1,
        }
    }
    fn initial_entry() -> EntryOf<MetaConfig> {
        let membership = Membership::new(
            vec![BTreeSet::from([1])],
            BTreeMap::from([(
                1,
                BasicNode {
                    addr: "node:1".into(),
                },
            )]),
        )
        .unwrap();
        openraft::impls::Entry {
            log_id: log_to_library(PersistedLogId {
                term: 0,
                node_id: 1,
                index: 0,
            }),
            payload: EntryPayload::Membership(membership),
        }
    }
    fn marker(entry: &EntryOf<MetaConfig>) -> (GroupBootstrapBody, GroupBootstrapMarker) {
        let EntryPayload::Membership(m) = &entry.payload else {
            panic!("fixture membership");
        };
        let log_id = log_from_library(&entry.log_id);
        let stored = stored_from_library(&StoredMembershipOf::<MetaConfig>::new(
            Some(entry.log_id.clone()),
            m.clone(),
        ));
        let initial_membership_sha256 = sha256(
            &stored
                .encode(meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS)
                .unwrap(),
        );
        let body = GroupBootstrapBody {
            root_route: MetaScopeRoute {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"root-group".to_vec(),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: 1,
                authority_epoch: 1,
            },
            target_group_id: b"target-group".to_vec(),
            descriptor_sha256: [1; 32],
            initial_membership_sha256,
            capability_set: meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            max_group_records: 512,
            max_group_bytes: 1024 * 1024,
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 16 * 1024 * 1024,
        };
        let marker = GroupBootstrapMarker {
            root_created: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            },
            root_group_id: body.root_route.group_id.clone(),
            manifest_sha256: [3; 32],
            body_sha256: body.digest().unwrap(),
            canonical_body: body.canonical_bytes().unwrap(),
            initial_membership: log_id,
            initial_membership_sha256,
            unreleased_max_log_entries: body.unreleased_max_log_entries,
            unreleased_max_log_bytes: body.unreleased_max_log_bytes,
            committed_at: None,
        };
        (body, marker)
    }
    fn prepare(
        temp: &TempGroup,
        cfg: &Config,
        marker: &GroupBootstrapMarker,
    ) -> (GroupDb, GroupPlacementIdentity, Arc<Semaphore>) {
        let p = placement();
        let identity: StorageIdentity = crate::replica::physical_identity(&p).unwrap();
        let db = GroupDb::create_new(&temp.directory, &identity, cfg.batch).unwrap();
        let empty = PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: Vec::new(),
                nodes: Vec::new(),
            },
        };
        let mut batch = AtomicBatch::new(cfg.batch);
        batch
            .put(
                Family::HardState,
                ACTIVE_GENERATION_KEY,
                &encode_active_generation(1).unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::HardState,
                APPLIED_MEMBERSHIP_KEY,
                &empty
                    .encode(meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS)
                    .unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::HardState,
                GROUP_BOOTSTRAP_KEY,
                &marker.encode().unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        (db, p, Arc::new(Semaphore::new(2)))
    }
    fn crypto() -> Arc<rustls::crypto::CryptoProvider> {
        Arc::new(rustls::crypto::aws_lc_rs::default_provider())
    }
    fn claim(
        db: GroupDb,
        cfg: &Config,
        p: GroupPlacementIdentity,
        permits: Arc<Semaphore>,
    ) -> io::Result<ApplyCore> {
        ApplyCore::claim(
            db,
            cfg.batch,
            cfg.entry,
            cfg.apply,
            cfg.snapshot,
            permits,
            p,
            crypto(),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn same_committed_entry_produces_identical_response_and_state_across_local_configs() {
        let entry = initial_entry();
        let (_, marker) = marker(&entry);
        let mut results = Vec::new();
        for local in [1u8, 2u8] {
            let temp = TempGroup::new();
            let cfg = config(local);
            let (db, p, permits) = prepare(&temp, &cfg, &marker);
            let core = claim(db.clone(), &cfg, p, permits).unwrap();
            let response = core.qualification_apply_one(entry.clone()).await.unwrap();
            assert_eq!(
                response,
                TypedResponse::ControlApplied {
                    applied_revision: 0
                }
            );
            let view = db.read_view().unwrap();
            let applied = view.read(Family::HardState, LAST_APPLIED_KEY).unwrap();
            let membership = view
                .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
                .unwrap();
            results.push((response, applied, membership));
            drop(view);
            drop(core);
            drop(db);
            drop(temp);
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[0].0, results[1].0);
        assert_eq!(results[0].1, results[1].1);
        assert_eq!(results[0].2, results[1].2);
    }

    #[test]
    fn low_local_capacity_fails_at_claim_before_apply() {
        let entry = initial_entry();
        let (_, marker) = marker(&entry);
        let temp = TempGroup::new();
        let mut cfg = config(1);
        cfg.snapshot.max_records = 256;
        let (db, p, permits) = prepare(&temp, &cfg, &marker);
        let failure = claim(db, &cfg, p, permits).err().expect("claim must fail");
        assert!(
            failure.to_string().contains("committed group capacity"),
            "{failure}"
        );

        let temp = TempGroup::new();
        let mut low_batch = config(2);
        low_batch.batch = BatchLimits::new(8, 16384, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let (db, p, permits) = prepare(&temp, &low_batch, &marker);
        let failure = claim(db, &low_batch, p, permits)
            .err()
            .expect("low batch must fail at claim");
        let message = failure.to_string();
        assert!(
            message.contains("committed")
                || message.contains("page")
                || message.contains("physical limits"),
            "{message}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn corrupt_selected_state_triggers_apply_corruption_and_quarantine() {
        let entry = initial_entry();
        let (_, marker) = marker(&entry);
        let temp = TempGroup::new();
        let cfg = config(2);
        let (db, p, permits) = prepare(&temp, &cfg, &marker);
        let handle = db.clone();
        let core = claim(db, &cfg, p, permits).unwrap();
        let mut batch = AtomicBatch::new(cfg.batch);
        batch
            .put(Family::HardState, ACTIVE_GENERATION_KEY, b"corrupt")
            .unwrap();
        assert_eq!(handle.commit(batch).unwrap(), CommitOutcome::Applied);
        let failure = core
            .qualification_apply_one(entry)
            .await
            .expect_err("corrupt selected state must fail");
        assert!(
            failure.to_string().contains("generation") || failure.to_string().contains("corrupt")
        );
        assert!(handle.check_healthy().is_err());
    }
}
