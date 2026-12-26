//! Actual OpenRaft 0.10.2 suite builder. The only injectable part is the
//! constructor for the real typed state-machine owner (no fake storage).
//! Each official test gets fresh actual physical storage. Multiple builds
//! inside the snapshot transfer case represent different replicas of the SAME
//! logical fixture group, not an unauthorized cross-group snapshot.
use crate::codec::MetaConfig;
use crate::log_store::{CanonicalLogCodec, LogStoreLimits, RaftLogStore};
use meta_protocol::{command::TypedResponse, state::GroupPlacementIdentity};
use meta_storage::{GroupDb, GroupDirectory};
use openraft::{
    storage::RaftStateMachine,
    testing::log::{ApplicationStoreBuilder, ApplicationSuite, StoreBuilder, Suite},
    type_config::{alias::EntryOf, TypeConfigExt},
    StorageError,
};
use std::{
    ffi::OsStr,
    fmt::Debug,
    fs,
    future::Future,
    io,
    marker::PhantomData,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;

type LogStore = RaftLogStore<MetaConfig, CanonicalLogCodec>;
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn storage_error(e: io::Error) -> StorageError<MetaConfig> {
    StorageError::read(MetaConfig::err_from_error(&e))
}
fn private_directory(path: &PathBuf) -> io::Result<()> {
    let mut d = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        d.mode(0o700);
    }
    d.create(path)
}

/// Only a trusted test-owned fresh root; never a user or actual production path.
pub struct SuiteDirectory(PathBuf);
impl SuiteDirectory {
    fn fresh() -> io::Result<Self> {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = fs::canonicalize(std::env::temp_dir())?.join(format!(
            "pangrova-official-storage-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(ioerr)?
                .as_nanos(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        private_directory(&root)?;
        Ok(Self(root))
    }
    fn child(&self, index: u64) -> io::Result<Self> {
        let path = self.0.join(format!("fixture-{index}"));
        private_directory(&path)?;
        Ok(Self(path))
    }
}
impl Drop for SuiteDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Exact fixture group resources for the actual typed state-machine
/// constructor/verified snapshot setup. No raw mutation RPC or test-only
/// production mode is provided.
pub struct FreshGroup {
    pub directory: GroupDirectory,
    pub placement: GroupPlacementIdentity,
}

pub struct NativeSuiteBuilder<SM, F, Fut> {
    root: SuiteDirectory,
    next: AtomicU64,
    application_node: Option<u64>,
    codec: CanonicalLogCodec,
    limits: LogStoreLimits,
    cluster_incarnation: Vec<u8>,
    group_id: Vec<u8>,
    permits: Arc<Semaphore>,
    state_factory: F,
    _state: PhantomData<fn() -> (SM, Fut)>,
}
impl<SM, F, Fut> NativeSuiteBuilder<SM, F, Fut>
where
    SM: RaftStateMachine<MetaConfig>,
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, SM)>> + Send,
{
    /// Only the original upstream transfer fixture uses explicit voters
    /// [1,2,3] and two actual replicas. Other cases retain fresh identities.
    #[cfg(test)]
    pub(super) fn with_transfer_voters(self) -> Self {
        self.next.store(1, Ordering::Release);
        self
    }
    /// ApplicationSuite repeats the exact same signed logical group sequentially
    /// on three independent fresh directories, not concurrently running replicas.
    #[cfg(test)]
    fn with_application_node(mut self) -> Self {
        self.application_node = Some(1);
        self
    }
    pub fn new(
        codec: CanonicalLogCodec,
        limits: LogStoreLimits,
        permits: Arc<Semaphore>,
        state_factory: F,
    ) -> io::Result<Self> {
        let root = SuiteDirectory::fresh()?;
        let cluster_incarnation = root
            .0
            .file_name()
            .ok_or_else(|| io::Error::other("missing fixture root component"))?
            .to_str()
            .ok_or_else(|| io::Error::other("invalid fixture identity"))?
            .as_bytes()
            .to_vec();
        Ok(Self {
            root,
            next: AtomicU64::new(0),
            application_node: None,
            codec,
            limits,
            cluster_incarnation,
            group_id: b"official-suite-fixture-group".to_vec(),
            permits,
            state_factory,
            _state: PhantomData,
        })
    }
    pub fn fixture_scope(&self) -> (&[u8], &[u8]) {
        (&self.cluster_incarnation, &self.group_id)
    }
    /// Reset the fixture replica identity sequence before the original
    /// upstream transfer case builds its two voters.
    #[cfg(test)]
    fn reset_transfer_replicas(&self) {
        self.next.store(1, Ordering::Release);
    }
    async fn build_fresh(&self) -> io::Result<(SuiteDirectory, LogStore, SM)> {
        let next = self
            .next
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| io::Error::other("suite fixture identity exhausted"))?;
        let root = self.root.child(next)?;
        let directory = GroupDirectory::new(&root.0, OsStr::new("data")).map_err(ioerr)?;
        let placement = GroupPlacementIdentity {
            cluster_incarnation: self.cluster_incarnation.clone(),
            group_id: self.group_id.clone(),
            node_id: self.application_node.unwrap_or(next),
            storage_generation: 1,
        };
        // Real RaftReplica::create_new is the ONLY provisioning path in
        // the factory. No independently created or raw-seeded group DB.
        let identity = crate::replica::physical_identity(&placement)?;
        let (db, state) = (self.state_factory)(FreshGroup {
            directory,
            placement,
        })
        .await?;
        db.require_identity(&identity).map_err(ioerr)?;
        let logs =
            RaftLogStore::<MetaConfig, _>::open(db, self.codec, self.limits, self.permits.clone())
                .await?;
        Ok((root, logs, state))
    }
}
impl<SM, F, Fut> StoreBuilder<MetaConfig, LogStore, SM, SuiteDirectory>
    for NativeSuiteBuilder<SM, F, Fut>
where
    SM: RaftStateMachine<MetaConfig>,
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, SM)>> + Send,
{
    async fn build(&self) -> Result<(SuiteDirectory, LogStore, SM), StorageError<MetaConfig>> {
        self.build_fresh().await.map_err(storage_error)
    }
}

impl<F, Fut> NativeSuiteBuilder<crate::replica::RaftReplica, F, Fut>
where
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, crate::replica::RaftReplica)>> + Send,
{
    /// Invoke the **unmodified upstream** suite against the real owners.
    /// Its sparse synthetic direct-apply/snapshot fixture setup is adapted
    /// exhaustively into canonical blank prefixes and the real qualified
    /// transfer path; production RaftReplica continuity checks stay strict.
    #[inline(never)]
    pub fn run_official(
        self,
    ) -> std::pin::Pin<Box<impl Future<Output = Result<(), StorageError<MetaConfig>>>>> {
        // Measure the actual unmodified upstream aggregate type before its
        // constructor can itself consume the test thread stack. Measuring
        // the returned Pin<Box<...>> would report only the pointer size.
        fn concrete_future_bytes<A, T: Future>(_: fn(A) -> T) -> usize {
            std::mem::size_of::<T>()
        }
        let builder = fixture::ScheduledFixtureBuilder::new(self);
        let bytes = concrete_future_bytes(
            Suite::<
                MetaConfig,
                LogStore,
                fixture::FixtureState,
                fixture::ScheduledFixtureBuilder<Self>,
                SuiteDirectory,
            >::test_all,
        );
        println!("raw official concrete upstream future: {bytes} bytes");
        Box::pin(Suite::test_all(builder))
    }
}

/// One concrete application workload supplies independent logical expected
/// responses/state and reads the actual selected state-machine state. It does
/// not replace storage or apply. The normal fixture constructor may install
/// a verified test-only initial snapshot under the real owner.
pub trait ApplicationCase<SM>: Send + Sync {
    type State: Debug + Eq + Send;
    fn entries(&self) -> Vec<EntryOf<MetaConfig>>;
    fn expected_responses(&self) -> Vec<TypedResponse>;
    fn expected_state(&self) -> Self::State;
    fn read_state(&self, state: &mut SM) -> impl Future<Output = io::Result<Self::State>> + Send;
}
pub struct NativeApplicationBuilder<SM, F, Fut, A> {
    storage: NativeSuiteBuilder<SM, F, Fut>,
    case: A,
}
impl<SM, F, Fut, A> NativeApplicationBuilder<SM, F, Fut, A>
where
    SM: RaftStateMachine<MetaConfig>,
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, SM)>> + Send,
    A: ApplicationCase<SM>,
{
    pub fn new(storage: NativeSuiteBuilder<SM, F, Fut>, case: A) -> Self {
        Self { storage, case }
    }
    /// Actual upstream compares one batch, individual entries and uneven
    /// grouping, including responses, complete expected state and applied/membership.
    pub async fn run_official(&self) -> io::Result<()> {
        ApplicationSuite::test_all(self).await
    }
}
impl<SM, F, Fut, A> StoreBuilder<MetaConfig, LogStore, SM, SuiteDirectory>
    for NativeApplicationBuilder<SM, F, Fut, A>
where
    SM: RaftStateMachine<MetaConfig>,
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, SM)>> + Send,
    A: ApplicationCase<SM>,
{
    async fn build(&self) -> Result<(SuiteDirectory, LogStore, SM), StorageError<MetaConfig>> {
        self.storage.build().await
    }
}
impl<SM, F, Fut, A> ApplicationStoreBuilder<MetaConfig, LogStore, SM, SuiteDirectory>
    for NativeApplicationBuilder<SM, F, Fut, A>
where
    SM: RaftStateMachine<MetaConfig>,
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, SM)>> + Send,
    A: ApplicationCase<SM>,
{
    type State = A::State;
    fn entries(&self) -> Vec<EntryOf<MetaConfig>> {
        self.case.entries()
    }
    fn expected_responses(&self) -> Vec<TypedResponse> {
        self.case.expected_responses()
    }
    fn expected_state(&self) -> Self::State {
        self.case.expected_state()
    }
    async fn read_state(&self, replica: &mut SM) -> io::Result<Self::State> {
        self.case.read_state(replica).await
    }
}

mod concrete {
    use super::super::renewal::{LogicalState, RenewalCase};
    use super::*;
    use crate::replica::{ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
    use meta_protocol::{
        command::FEATURE_RENEW_OWNED, snapshot::SnapshotLimits, storage::entry::EntryLimits,
        storage::MembershipLimits,
    };
    use meta_storage::BatchLimits;
    use openraft::{impls::leader_id_adv::LeaderId, LogId};
    use std::time::Duration;

    #[derive(Clone, Copy)]
    pub(super) struct Config {
        pub(super) log: LogStoreLimits,
        pub(super) entry: EntryLimits,
        apply: ApplyLimits,
        pub(super) snapshot: SnapshotLimits,
        runtime: SnapshotRuntimeLimits,
    }
    pub(super) fn config() -> Config {
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 16,
            max_nodes: 32,
            max_endpoint_bytes: 256,
            max_payload_bytes: 4096,
        };
        Config {
            log: LogStoreLimits {
                batch: BatchLimits::new(512, 4096, 3 * 1024 * 1024, 32 * 1024 * 1024).unwrap(),
                max_entries: 128,
                max_bytes: 8 * 1024 * 1024,
                page_entries: 2,
                page_bytes: 3 * 1024 * 1024,
                recovery_timeout: Duration::from_secs(60),
            },
            entry: EntryLimits {
                max_entry_payload_bytes: 2 * 1024 * 1024 + 256,
                max_command_bytes: 2 * 1024 * 1024,
                membership,
                supported_features: FEATURE_RENEW_OWNED
                    | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                    | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            },
            apply: ApplyLimits {
                max_anchors: 16,
                max_receipt_bytes: 32768,
                scan_records: 17,
                scan_bytes: 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: FEATURE_RENEW_OWNED
                    | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                    | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
                max_manifest_bytes: 65536,
                max_records: 128,
                max_stream_bytes: 2 * 1024 * 1024,
                max_key_bytes: 2048,
                max_value_bytes: 131072,
            },
            runtime: SnapshotRuntimeLimits {
                stage_records: 16,
                stage_bytes: 2 * 1024 * 1024,
                artifact_files: 32,
                artifact_bytes: 32 * 1024 * 1024,
                max_inactive_records: 512,
                max_inactive_bytes: 8 * 1024 * 1024,
                gc_records: 16,
                gc_bytes: 2 * 1024 * 1024,
                uniqueness_records: 128,
                uniqueness_bytes: 2 * 1024 * 1024,
            },
        }
    }
    // The root backup transfer now retains the bounded canonical manifest
    // while an original PUT is active. A root-enabled fixture must admit
    // that actual canonical envelope and its full scan / GC mutation, not
    // merely the small cells used by a particular test.
    fn root_fixture_caps(mut c: Config) -> Config {
        use meta_protocol::{receipt::archive::backup, state, storage::max_encoded_envelope_bytes};
        let key = state::max_state_key_bytes();
        let value = state::max_state_value_bytes()
            .unwrap()
            .max(max_encoded_envelope_bytes(c.apply.max_receipt_bytes).unwrap())
            .max(max_encoded_envelope_bytes(64 * 1024).unwrap())
            .max(backup::max_encoded_bytes().unwrap());
        let record = key.checked_add(value).unwrap();
        let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
        c.snapshot.max_value_bytes = c.snapshot.max_value_bytes.max(value);
        c.apply.scan_bytes = c.apply.scan_bytes.max(record);
        c.runtime.stage_bytes = c.runtime.stage_bytes.max(mutation);
        c.runtime.gc_bytes = c.runtime.gc_bytes.max(mutation);
        c
    }
    #[inline(never)]
    pub(super) fn create(
        fresh: FreshGroup,
        c: Config,
        permits: Arc<Semaphore>,
    ) -> std::pin::Pin<Box<impl Future<Output = io::Result<(GroupDb, RaftReplica)>> + Send>> {
        Box::pin(async move {
            RaftReplica::create_new(
                &fresh.directory,
                &fresh.placement,
                c.log.batch,
                c.entry,
                c.apply,
                c.snapshot,
                c.runtime,
                permits,
                Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            )
            .await
        })
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_unmodified_official_openraft_storage_suite() {
        let c = config();
        let permits = Arc::new(Semaphore::new(2));
        let factory_permits = permits.clone();
        let builder = NativeSuiteBuilder::new(
            CanonicalLogCodec::new(c.entry),
            c.log,
            permits,
            move |fresh| create(fresh, c, factory_permits.clone()),
        )
        .unwrap();
        // Intentionally unmodified: record actual upstream fixture mismatch
        // if strict initial-zero/contiguous application rejects sparse setup.
        let original_suite = builder.run_official();
        assert!(std::mem::size_of_val(&original_suite) <= 64);
        original_suite.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_pre_raft_startup_cross_owner_and_recovery_relation() {
        use crate::log_store::StartupRelation;
        use openraft::{
            entry::RaftEntry,
            impls::Vote,
            storage::{IOFlushed, RaftLogStorage, StorageHelper},
        };
        fn e(term: u64, node_id: u64, index: u64) -> EntryOf<MetaConfig> {
            EntryOf::<MetaConfig>::new_blank(LogId::new(LeaderId { term, node_id }, index))
        }
        async fn append(log: &mut LogStore, entries: Vec<EntryOf<MetaConfig>>) {
            let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
            log.append(entries, IOFlushed::signal(tx)).await.unwrap();
            rx.await.unwrap().unwrap();
        }
        async fn apply(state: &mut RaftReplica, entries: Vec<EntryOf<MetaConfig>>) {
            state
                .apply(futures_util::stream::iter(
                    entries.into_iter().map(|e| Ok((e, None))),
                ))
                .await
                .unwrap();
        }
        let c = config();
        let permits = Arc::new(Semaphore::new(2));
        let factory_permits = permits.clone();
        let builder = NativeSuiteBuilder::new(
            CanonicalLogCodec::new(c.entry),
            c.log,
            permits,
            move |fresh| create(fresh, c, factory_permits.clone()),
        )
        .unwrap();
        let (_guard, mut log, mut state) = builder.build().await.unwrap();
        let (_foreign_guard, _foreign_log, foreign) = builder.build().await.unwrap();
        assert!(log.verify_startup_state(&foreign).await.is_err());
        assert_eq!(
            log.verify_startup_state(&state).await.unwrap(),
            StartupRelation::Empty
        );
        let entries = vec![e(0, 0, 0), e(1, 1, 1), e(2, 1, 2)];
        log.save_vote(&Vote::new_committed(2, 1)).await.unwrap();
        append(&mut log, entries.clone()).await;
        apply(&mut state, entries[..2].to_vec()).await;
        log.save_committed(Some(entries[2].log_id())).await.unwrap();
        assert_eq!(
            log.verify_startup_state(&state).await.unwrap(),
            StartupRelation::ReplayCommitted
        );
        StorageHelper::new(&mut log, &mut state)
            .with_id(0)
            .get_initial_state()
            .await
            .unwrap();
        assert_eq!(
            log.verify_startup_state(&state).await.unwrap(),
            StartupRelation::LocalConsistent
        );
        assert_eq!(
            state.applied_state().await.unwrap().0,
            Some(entries[2].log_id())
        );

        for save_cut in [false, true] {
            let (_ahead_guard, mut ahead_log, mut ahead_state) = builder.build().await.unwrap();
            let node_id = ahead_state.qualification_placement().node_id;
            ahead_log
                .save_vote(&Vote::new_committed(2, 1))
                .await
                .unwrap();
            append(&mut ahead_log, entries[..2].to_vec()).await;
            apply(&mut ahead_state, entries.clone()).await;
            let applied = ahead_state.applied_state().await.unwrap().0;
            assert_eq!(applied, Some(entries[2].log_id()));
            if save_cut {
                // Only the actual state owner's exact applied LogId can
                // bridge the gap before recovery rebuilds the snapshot.
                assert!(ahead_log
                    .save_committed(Some(e(2, 0, 2).log_id()))
                    .await
                    .is_err());
                assert_eq!(ahead_log.read_committed().await.unwrap(), None);
                ahead_log.save_committed(applied).await.unwrap();
            }
            assert_eq!(
                ahead_log.verify_startup_state(&ahead_state).await.unwrap(),
                StartupRelation::AppliedAheadOfLocalLog
            );
            StorageHelper::new(&mut ahead_log, &mut ahead_state)
                .with_id(node_id)
                .get_initial_state()
                .await
                .unwrap();
            assert_eq!(
                ahead_log.verify_startup_state(&ahead_state).await.unwrap(),
                StartupRelation::LocalConsistent
            );
            assert_eq!(
                ahead_log.read_committed().await.unwrap(),
                if save_cut { applied } else { None }
            );
            assert_eq!(
                ahead_log.get_log_state().await.unwrap().last_purged_log_id,
                applied
            );
            assert_eq!(
                ahead_state
                    .get_current_snapshot()
                    .await
                    .unwrap()
                    .unwrap()
                    .meta
                    .last_log_id,
                applied
            );
        }

        let (_bad_guard, mut bad_log, mut bad_state) = builder.build().await.unwrap();
        bad_log.save_vote(&Vote::new_committed(3, 1)).await.unwrap();
        append(&mut bad_log, vec![e(0, 0, 0), e(1, 1, 1), e(3, 1, 2)]).await;
        apply(&mut bad_state, vec![e(0, 0, 0), e(2, 2, 1)]).await;
        // Original upstream helper only compares tail vs applied; this
        // contradictory interior must be rejected before actual Raft starts.
        assert!(bad_log.verify_startup_state(&bad_state).await.is_err());
        assert!(bad_log.get_log_state().await.is_err());

        // These are physically consistent log/apply prefixes but their
        // actual prior leader's quorum vote is absent or regressed.
        for vote in [
            None,
            Some(Vote::new_committed(1, 9)),
            Some(Vote::new_committed(2, 0)),
            Some(Vote::new(2, 1)),
        ] {
            let (_vote_guard, mut vote_log, mut vote_state) = builder.build().await.unwrap();
            if let Some(v) = vote {
                vote_log.save_vote(&v).await.unwrap();
            }
            append(&mut vote_log, entries.clone()).await;
            apply(&mut vote_state, entries.clone()).await;
            vote_log
                .save_committed(Some(entries[2].log_id()))
                .await
                .unwrap();
            assert!(vote_log
                .verify_startup_state(&vote_state)
                .await
                .unwrap_err()
                .to_string()
                .contains("durable Raft vote does not cover exact prior committed leader"));
            assert!(vote_log.get_log_state().await.is_err());
        }
        // A legitimately higher durable uncommitted vote must survive.
        let (_higher_guard, mut higher_log, mut higher_state) = builder.build().await.unwrap();
        higher_log.save_vote(&Vote::new(3, 0)).await.unwrap();
        append(&mut higher_log, entries.clone()).await;
        apply(&mut higher_state, entries.clone()).await;
        higher_log
            .save_committed(Some(entries[2].log_id()))
            .await
            .unwrap();
        assert_eq!(
            higher_log
                .verify_startup_state(&higher_state)
                .await
                .unwrap(),
            StartupRelation::LocalConsistent
        );

        let (_max_guard, mut max_log, max_state) = builder.build().await.unwrap();
        append(&mut max_log, vec![e(1, 1, u64::MAX)]).await;
        assert_eq!(
            max_log
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .unwrap()
                .index,
            u64::MAX
        );
        assert!(max_log.verify_startup_state(&max_state).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_live_horizon_rejects_all_durable_write_boundaries() {
        use crate::live_horizon::LiveHorizon;
        use openraft::{
            entry::RaftEntry,
            impls::Vote,
            storage::{IOFlushed, RaftLogStorage},
            RaftLogReader,
        };
        fn e(term: u64, index: u64) -> EntryOf<MetaConfig> {
            EntryOf::<MetaConfig>::new_blank(LogId::new(LeaderId { term, node_id: 0 }, index))
        }
        let c = config();
        let permits = Arc::new(Semaphore::new(2));
        let factory_permits = permits.clone();
        let builder = NativeSuiteBuilder::new(
            CanonicalLogCodec::new(c.entry),
            c.log,
            permits,
            move |fresh| create(fresh, c, factory_permits.clone()),
        )
        .unwrap();
        let cap = LiveHorizon::new(3, 2).unwrap();
        let (_guard, mut log, mut state) = builder.build().await.unwrap();
        struct HorizonFixtureClock;
        impl crate::replica::TrustedReadClock for HorizonFixtureClock {
            fn now(&self) -> io::Result<meta_protocol::command::InstantValue> {
                Ok(meta_protocol::command::InstantValue {
                    epoch_second: 100,
                    nano: 0,
                })
            }
        }
        let recovery = crate::node::GroupRecoveryRuntime {
            placement: state.qualification_placement(),
            clock: Arc::new(HorizonFixtureClock),
            crypto: state.qualification_crypto(),
            authority: Arc::new(crate::replica::snapshot::fixture::install::DenySnapshotAuthority),
            local: crate::replica::LocalRootRecoveryIdentity {
                process_incarnation: b"horizon-fixture".to_vec(),
                certificate_sha256: [1; 32],
            },
            recovery_timeout: std::time::Duration::from_secs(30),
        };
        log.arm_live(&state, cap, recovery).await.unwrap();
        let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
        assert!(log
            .append(
                vec![e(0, 0), e(1, 1), e(1, 2), e(1, 3), e(1, 4)],
                IOFlushed::signal(tx)
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("horizon exhausted"));
        assert!(rx.await.unwrap().is_err());
        assert!(log.get_log_state().await.unwrap().last_log_id.is_none());
        assert!(log.save_vote(&Vote::new(3, 0)).await.is_err());
        assert!(log.read_vote().await.unwrap().is_none());
        assert!(log.save_committed(Some(e(1, 4).log_id())).await.is_err());
        assert!(log.read_committed().await.unwrap().is_none());
        assert!(log.purge(e(1, 4).log_id()).await.is_err());
        assert!(log.truncate_after(Some(e(1, 4).log_id())).await.is_err());
        assert!(log
            .get_log_state()
            .await
            .unwrap()
            .last_purged_log_id
            .is_none());
        let valid = vec![e(0, 0), e(1, 1), e(2, 2), e(2, 3)];
        let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
        log.append(valid.clone(), IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        log.save_vote(&Vote::new(2, 0)).await.unwrap();
        log.save_committed(Some(e(2, 3).log_id())).await.unwrap();
        state
            .apply(futures_util::stream::iter(
                valid.into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
            .unwrap();
        assert_eq!(
            state.applied_state().await.unwrap().0,
            Some(e(2, 3).log_id())
        );
        // Invalid snapshot cannot advance state beyond qualified live horizon,
        // even though canonical physical staging retains the full u64 domain.
        let candidate = state
            .fixture_snapshot(Some(e(2, 4).log_id()), Default::default(), vec![])
            .await
            .unwrap();
        assert!(state
            .install_snapshot(&candidate.meta, candidate.snapshot)
            .await
            .unwrap_err()
            .to_string()
            .contains("horizon exhausted"));
        assert_eq!(
            state.applied_state().await.unwrap().0,
            Some(e(2, 3).log_id())
        );
        assert!(state
            .apply(futures_util::stream::iter([Ok((e(2, 4), None))]))
            .await
            .unwrap_err()
            .to_string()
            .contains("horizon exhausted"));
        assert!(state.applied_state().await.is_err()); // failed live apply quarantines same owner
        assert!(log.get_log_state().await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_streamed_snapshot_exact_bytes_and_original_local_selection() {
        let future = actual_streamed_snapshot_body();
        assert!(std::mem::size_of_val(&future) <= 64);
        future.await;
    }
    #[inline(never)]
    fn actual_streamed_snapshot_body() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            use crate::replica::{
                execution::tests as domain, root::recovery::tests as qualified,
                snapshot::fixture::admin, snapshot::fixture::install::FixtureSnapshotAuthority,
                ProviderIoBudget, SnapshotGrantIdentity,
            };
            use crate::{live_horizon::LiveHorizon, recovery_floor::GroupRecoveryRuntime};
            use meta_protocol::{
                command::{InstantValue, TypedCommand},
                execution::owner::{ExecutionAction, ExecutionOwnerOutcome},
                receipt::archive::retention::ArchiveRetentionPolicy,
                root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
                root::directory::{self, FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
                scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
                scope::recovery::slots::{
                    RecoveryGrantSlots, RecoveryRoleSlots, ScopedArchiveAuthority,
                },
                snapshot::role::{
                    AdminOutcome, GrantAction, GrantIntent, GrantSnapshotInstallCommand,
                    RoleAction, RoleIntent, ScopedAdminRoleCommand, INSTALL, RETENTION,
                },
                state::{self, ReceiptBudget},
                storage::PersistedLogId,
            };
            use meta_storage::Family;
            use openraft::RaftSnapshotBuilder;
            use sha2::{Digest, Sha256};
            const CHUNK: usize = 1024;
            let mut c = config();
            c.entry.supported_features |= FEATURE_ROOT_DIRECTORY;
            c.snapshot.supported_features = c.entry.supported_features;
            c.snapshot.max_records = 256;
            c.snapshot.max_stream_bytes = 4 * 1024 * 1024;
            c.runtime.max_inactive_records = 512;
            c.runtime.max_inactive_bytes = 8 * 1024 * 1024;
            c.runtime.uniqueness_records = 512;
            c.runtime.uniqueness_bytes = 4 * 1024 * 1024;
            c.runtime.artifact_bytes = 16 * 1024 * 1024;
            // Original root-enabled configuration really failed before opening
            // the physical test owner. Keep that explicit negative coverage.
            {
                let insufficient = c;
                let permits = Arc::new(Semaphore::new(2));
                let factory_permits = permits.clone();
                let rejected = NativeSuiteBuilder::new(
                    CanonicalLogCodec::new(insufficient.entry),
                    insufficient.log,
                    permits,
                    move |fresh| create(fresh, insufficient, factory_permits.clone()),
                )
                .unwrap();
                let failure = rejected
                    .build_fresh()
                    .await
                    .err()
                    .expect("old root fixture capacity must be denied");
                assert!(failure.to_string().contains("snapshot configuration cannot cover canonical admitted state and complete uniqueness proof"));
            }
            // Use the existing complete signed execution-domain fixture capacity.
            let original_root_caps = root_fixture_caps(c);
            let c = application_config();
            assert!(c.snapshot.max_stream_bytes >= original_root_caps.snapshot.max_stream_bytes);
            let root = SuiteDirectory::fresh().unwrap();
            let cluster = root
                .0
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .as_bytes()
                .to_vec();
            let places = (1..=3u64)
                .map(|node_id| GroupPlacementIdentity {
                    cluster_incarnation: cluster.clone(),
                    group_id: b"streamed-original-root".to_vec(),
                    node_id,
                    storage_generation: 1,
                })
                .collect::<Vec<_>>();
            let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let base = admin::t(1000);
            // RFC8032 public test signer, the same actual original signing helper.
            let signer: [u8; 32] = [
                0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64,
                0x07, 0x3a, 0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68,
                0xf7, 0x07, 0x51, 0x1a,
            ];
            let pin: [u8; 32] = Sha256::digest(signer).into();
            let body = qualified::fixture_genesis_body_for_places(
                &places,
                c.entry.membership,
                c.apply,
                c.snapshot,
                base,
                pin,
            );
            let signed = RootBootstrapManifest {
                descriptor: body.group.clone(),
                initializer_node_id: 1,
                root_genesis_sha256: body.digest().unwrap(),
                unreleased_max_log_entries: body.unreleased_max_log_entries,
                unreleased_max_log_bytes: body.unreleased_max_log_bytes,
                not_before: base,
                expires_at: admin::t(1200),
            };
            let mut wire = signed.canonical_bytes().unwrap();
            wire.extend(domain::fixture_sign(&crypto, &wire));
            let verified =
                VerifiedRootBootstrap::verify(&wire, &signer, pin, &crypto, base).unwrap();
            let (leader_dir, second_dir, third_dir) = (
                root.child(1).unwrap(),
                root.child(2).unwrap(),
                root.child(3).unwrap(),
            );
            let (db1, mut leader) =
                signed_stream_replica(&leader_dir, &places[0], c, &verified, base, crypto.clone())
                    .await;
            let (db2, mut second) =
                signed_stream_replica(&second_dir, &places[1], c, &verified, base, crypto.clone())
                    .await;
            let (db3, mut third) =
                signed_stream_replica(&third_dir, &places[2], c, &verified, base, crypto.clone())
                    .await;
            let mut copies = [
                (places[1].clone(), &mut second),
                (places[2].clone(), &mut third),
            ];
            let (initial, mut entries) = qualified::qualify_initial_root_with_manifest(
                &db1,
                &mut leader,
                &places[0],
                &mut copies,
                c.entry.membership,
                c.apply,
                c.snapshot,
                base,
                pin,
                1,
                verified.body_sha256(),
                true,
            )
            .await;
            let mut execution = domain::qualify_execution_domain_replicated(
                &db1,
                &mut leader,
                &places[0],
                &mut copies,
                &mut entries,
                initial,
                c.entry.membership,
                c.snapshot,
                c.apply,
                &crypto,
            )
            .await;
            assert!(
                matches!(execution.operation_replicated(&db1,&leader,&copies,&mut entries,b"stream-original-anchor","stream-execution",ExecutionAction::AcquireFresh{lease_millis:60_000},5,100).await,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::Anchor{..}))
            );
            let before_grants = entries.len();
            let preceding = entries.last().unwrap().log_id;
            let generation = state::decode_active_generation(
                &db1.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            let actor = execution.root.actor.actor.clone();
            let credential = execution.root.actor.credential_sha256;
            let next_target = PersistedLogId {
                term: 1,
                node_id: 1,
                index: 10_000,
            };
            let destination = places[2].clone();
            let mut routes = execution.root.active_scopes.clone();
            routes.sort_by(|a, b| a.scope_id.cmp(&b.scope_id));
            let mut identities = Vec::new();
            for route in routes {
                let root_scope = route.scope_id == ROOT_DIRECTORY_SCOPE;
                let witness = if root_scope {
                    None
                } else {
                    let q = ScopeRecoveryQualified::decode(
                        &db1.read(
                            Family::State,
                            &scope_recovery_qualified_key(generation, &route.scope_id).unwrap(),
                        )
                        .unwrap()
                        .unwrap(),
                    )
                    .unwrap();
                    let current = directory::ScopeRoute::decode(
                        &db1.read(
                            Family::State,
                            &directory::scope_key(generation, &route.scope_id).unwrap(),
                        )
                        .unwrap()
                        .unwrap(),
                    )
                    .unwrap();
                    let (_, policy) = ArchiveRetentionPolicy::decode(
                        &db1.read(
                            Family::State,
                            &state::archive_retention_key(generation, &route.scope_id).unwrap(),
                        )
                        .unwrap()
                        .unwrap(),
                    )
                    .unwrap();
                    let (_, budget) = ReceiptBudget::decode(
                        &db1.read(
                            Family::State,
                            &state::receipt_budget_key(generation, &route.scope_id).unwrap(),
                        )
                        .unwrap()
                        .unwrap(),
                    )
                    .unwrap();
                    let prior = crate::codec::log_from_library(
                        &leader.applied_state().await.unwrap().0.unwrap(),
                    );
                    Some((
                        ScopedArchiveAuthority::from_selected(
                            &q, &current, &policy, &budget, prior,
                        )
                        .unwrap(),
                        <[u8; 32]>::from(Sha256::digest(
                            db1.read(
                                Family::State,
                                &state::archive_retention_key(generation, &route.scope_id).unwrap(),
                            )
                            .unwrap()
                            .unwrap(),
                        )),
                    ))
                };
                let role_key =
                    meta_protocol::snapshot::role::role_key(generation, &route.scope_id).unwrap();
                let role_raw = db1.read(Family::State, &role_key).unwrap().unwrap();
                let existing = RecoveryRoleSlots::decode(&role_raw).unwrap();
                let floor_key =
                    meta_protocol::group::floor::group_recovery_floor_key(generation).unwrap();
                let floor_before = db1.read(Family::State, &floor_key).unwrap().unwrap();
                // Scope qualification preserves the original root authority in the
                // current Ordinary cell until the first actual FloorAdvance. A
                // nonroot ordinary role instead has its separate qualified slot.
                let expected = if root_scope {
                    assert!(existing.ordinary.is_none() && existing.pending.is_none());
                    let current = existing.current.as_ref().unwrap();
                    assert_eq!(
                        current.usage,
                        meta_protocol::scope::recovery::slots::RecoveryVersionUse::Ordinary
                    );
                    let sha = current.record_sha256().unwrap();
                    assert_eq!(sha, execution.root.actor.scoped_role_sha256);
                    assert_eq!(current.record.actor, actor);
                    assert!(current.record.active && current.record.expires_at > admin::t(1190));
                    Some(sha)
                } else {
                    existing
                        .ordinary
                        .as_ref()
                        .map(|v| v.record_sha256().unwrap())
                };
                let role_action = match &witness {
                    None => RoleAction::Issue {
                        actor: actor.clone(),
                        capabilities: INSTALL | RETENTION,
                        expires_at: admin::t(1190),
                    },
                    Some((w, policy_sha)) => RoleAction::IssueScopedArchive {
                        actor: actor.clone(),
                        capabilities: INSTALL | RETENTION,
                        expires_at: admin::t(1190),
                        witness: w.clone(),
                        expected_policy_sha256: *policy_sha,
                    },
                };
                let command = ScopedAdminRoleCommand::new(
                    RoleIntent {
                        route: route.clone(),
                        issuer_credential: credential,
                        expected_role: expected,
                        deadline: admin::t(1190),
                        action: role_action,
                    },
                    admin::t(1010),
                    1,
                )
                .unwrap();
                let states = [&leader, &*copies[0].1, &*copies[1].1];
                let reply = qualified::apply_replicated(
                    &states,
                    &mut entries,
                    execution.root.next_index,
                    TypedCommand::SnapshotArchiveAdminRole(command),
                )
                .await;
                execution.root.next_index += 1;
                let role_sha = if root_scope {
                    // Correct exact CAS still cannot rotate the live recovery
                    // role before a new whole-voter floor is qualified. Preserve
                    // its identical original bytes and use its existing authority.
                    assert!(
                        matches!(
                            reply,
                            TypedResponse::SnapshotAdmin {
                                outcome: AdminOutcome::Denied,
                                ..
                            }
                        ),
                        "actual live original root role rotation: {reply:?}"
                    );
                    for db in [&db1, &db2, &db3] {
                        assert_eq!(
                            db.read(Family::State, &role_key).unwrap().as_ref(),
                            Some(&role_raw)
                        );
                        assert_eq!(
                            db.read(Family::State, &floor_key).unwrap().as_ref(),
                            Some(&floor_before)
                        );
                    }
                    expected.unwrap()
                } else {
                    let TypedResponse::SnapshotAdmin {
                        outcome: AdminOutcome::Updated { record_sha256, .. },
                        ..
                    } = reply
                    else {
                        panic!(
                            "actual ordinary snapshot role {:?}: {reply:?}",
                            route.scope_id
                        )
                    };
                    record_sha256
                };
                let existing = RecoveryGrantSlots::decode(
                    &db1.read(
                        Family::State,
                        &meta_protocol::snapshot::grant::grant_key(
                            generation,
                            &route.scope_id,
                            destination.node_id,
                        )
                        .unwrap(),
                    )
                    .unwrap()
                    .unwrap(),
                )
                .unwrap();
                let expected = existing
                    .ordinary
                    .as_ref()
                    .map(|v| v.record_sha256().unwrap());
                let grant_action = match &witness {
                    None => GrantAction::Issue {
                        maximum_target: next_target,
                        expires_at: admin::t(1190),
                    },
                    Some((w, _)) => GrantAction::IssueScopedArchive {
                        maximum_target: next_target,
                        expires_at: admin::t(1190),
                        witness: w.clone(),
                    },
                };
                let command = GrantSnapshotInstallCommand::new(
                    GrantIntent {
                        route: route.clone(),
                        target: destination.clone(),
                        actor: actor.clone(),
                        credential,
                        expected_role: role_sha,
                        expected_grant: expected,
                        deadline: admin::t(1190),
                        action: grant_action,
                    },
                    admin::t(1010),
                    1,
                )
                .unwrap();
                let reply = qualified::apply_replicated(
                    &states,
                    &mut entries,
                    execution.root.next_index,
                    TypedCommand::SnapshotInstallGrant(command),
                )
                .await;
                execution.root.next_index += 1;
                let TypedResponse::SnapshotAdmin {
                    outcome:
                        AdminOutcome::Updated {
                            record_revision,
                            record_sha256,
                        },
                    ..
                } = reply
                else {
                    panic!("actual ordinary snapshot grant: {reply:?}")
                };
                identities.push(SnapshotGrantIdentity {
                    route,
                    actor: actor.clone(),
                    credential_sha256: credential,
                    revision: record_revision,
                    sha256: record_sha256,
                });
            }
            let after_grants = entries.len();
            let prior_id = entries.last().unwrap().log_id;
            let backup = qualified::qualify_floor_advance_replicated(
                &db1,
                &mut leader,
                &places[0],
                &mut copies,
                &mut entries,
                c.entry.membership,
                c.snapshot,
                &mut execution.root,
                admin::t(1030),
                admin::t(1240),
                admin::t(1300),
                admin::t(1190),
                &[],
            )
            .await;
            let captured_id = crate::codec::log_to_library(backup.applied());
            let leader_current = leader.applied_state().await.unwrap().0.unwrap();
            assert!(prior_id.index < captured_id.index && captured_id.index < leader_current.index);
            let leader_current_rows = leader.qualification_records().await.unwrap();
            drop(copies);
            drop(third);
            drop(db3);
            drop(third_dir); // no concurrent owner for destination identity
            struct Clock;
            impl crate::replica::TrustedReadClock for Clock {
                fn now(&self) -> io::Result<InstantValue> {
                    Ok(admin::t(1031))
                }
            }
            let floor_observation = execution.root.qualification_refreshable_floor_observation();
            let runtime = GroupRecoveryRuntime {
                placement: places[0].clone(),
                clock: Arc::new(Clock),
                crypto: crypto.clone(),
                authority: floor_observation.clone(),
                local: execution.root.local.clone(),
                recovery_timeout: std::time::Duration::from_secs(60),
            };
            leader
                .arm_live(db1.clone(), LiveHorizon::new(10_000, 100).unwrap(), runtime)
                .await
                .unwrap();
            let make_deadline = || {
                crate::replica::read::deadline::ReadDeadline::start_recovery(
                    admin::t(1030),
                    admin::t(1300),
                    std::time::Duration::from_secs(120),
                )
                .unwrap()
            };
            let prior_selector = db1
                .read(
                    Family::HardState,
                    meta_protocol::state::SNAPSHOT_SELECTION_KEY,
                )
                .unwrap();
            let stale_hydration = leader
                .plan_floor_hydration(make_deadline())
                .await
                .unwrap()
                .unwrap();
            let stale = stale_hydration
                .execute()
                .await
                .err()
                .expect("stale original provider observation must fail");
            assert!(
                stale
                    .to_string()
                    .contains("floor provider retention observation stale before current session"),
                "{stale}"
            );
            assert_eq!(
                db1.read(
                    Family::HardState,
                    meta_protocol::state::SNAPSHOT_SELECTION_KEY
                )
                .unwrap(),
                prior_selector
            );
            assert_eq!(
                leader.applied_state().await.unwrap().0,
                Some(leader_current)
            );
            assert_eq!(
                leader.qualification_records().await.unwrap(),
                leader_current_rows
            );
            // The original sealed floor, immutable references and exact selected
            // grants remain unchanged; independently observe them at current time.
            floor_observation
                .refresh(&leader, &places[0], admin::t(1031), c.entry.membership)
                .await;
            let make_stream = || {
                crate::replica::read::deadline::SnapshotStreamDeadline::new(
                    make_deadline(),
                    Arc::new(Clock),
                )
            };
            let hydration = leader
                .plan_floor_hydration(make_deadline())
                .await
                .unwrap()
                .unwrap();
            let prepared = hydration.execute().await.unwrap();
            leader.publish_floor_hydration(prepared).await.unwrap();
            {
                let mut b = leader.get_snapshot_builder().await;
                let selected = b.build_snapshot().await.unwrap();
                assert_eq!(selected.meta.last_log_id, Some(captured_id));
            }
            let peer = execution.root.peer.clone();
            let authority = Arc::new(FixtureSnapshotAuthority {
                target: destination.clone(),
                identities: identities.clone(),
                clock: admin::t(1031),
                expire_on_sample: None,
            });
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let meta = snapshot.meta.clone();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let manifest = source.manifest().to_vec();
            let bytes = source.artifact_bytes();
            let digest = source.artifact_sha256();
            assert!(bytes > CHUNK as u64);
            backup
                .require_selected_manifest(&manifest, c.snapshot)
                .unwrap();
            // Preserve the original pristine-target denial, on a real empty
            // diagnostic owner only. Never seed it or activate it.
            let empty_dir = root.child(4).unwrap();
            let directory = GroupDirectory::new(&empty_dir.0, OsStr::new("data")).unwrap();
            let (empty_db, mut empty) = RaftReplica::create_new(
                &directory,
                &destination,
                c.log.batch,
                c.entry,
                c.apply,
                c.snapshot,
                c.runtime,
                Arc::new(Semaphore::new(2)),
                crypto.clone(),
            )
            .await
            .unwrap();
            let receiver = empty.snapshot_receiver(CHUNK as u64).await.unwrap();
            let foreign = leader.snapshot_receiver(CHUNK as u64).await.unwrap();
            assert!(!receiver.same_owner(&foreign));
            drop(foreign);
            let mut stream = make_stream();
            let mut missing = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                missing = missing.chunk(offset, chunk, &mut stream).await.unwrap();
            }
            let owned = missing
                .finish(
                    destination.clone(),
                    peer.clone(),
                    authority.clone(),
                    &mut stream,
                )
                .await
                .unwrap();
            assert!(empty
                .install_snapshot(&meta, owned)
                .await
                .unwrap_err()
                .to_string()
                .contains("existing co-located grant authority"));
            assert_eq!(empty.applied_state().await.unwrap().0, None);
            drop(receiver);
            drop(empty);
            drop(empty_db);
            drop(empty_dir);
            // A real historical target, individually replayed from the exact
            // signed original Genesis and committed typed log prefix.
            let target_dir = root.child(5).unwrap();
            let (target_db, mut target) = signed_stream_replica(
                &target_dir,
                &destination,
                c,
                &verified,
                base,
                crypto.clone(),
            )
            .await;
            capture_setup_replay(&mut target, &entries[..before_grants]).await;
            assert_eq!(target.applied_state().await.unwrap().0, Some(preceding));
            let receiver = target.snapshot_receiver(CHUNK as u64).await.unwrap();
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let mut stream = make_stream();
            let mut missing = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                missing = missing.chunk(offset, chunk, &mut stream).await.unwrap();
            }
            let owned = missing
                .finish(
                    destination.clone(),
                    peer.clone(),
                    authority.clone(),
                    &mut stream,
                )
                .await
                .unwrap();
            assert!(target
                .install_snapshot(&meta, owned)
                .await
                .unwrap_err()
                .to_string()
                .contains("snapshot exact selected grant absent"));
            assert_eq!(target.applied_state().await.unwrap().0, Some(preceding));
            capture_setup_replay(&mut target, &entries[before_grants..after_grants]).await;
            assert_eq!(target.applied_state().await.unwrap().0, Some(prior_id));
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let mut stream = make_stream();
            assert!(receiver
                .begin(&meta, manifest.clone(), bytes + 1, digest, &mut stream)
                .await
                .is_err());
            let mut stream = make_stream();
            let broken = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            let (_, chunk) = source.next_chunk().unwrap().unwrap();
            assert!(broken.chunk(1, chunk.clone(), &mut stream).await.is_err());
            let mut stream = make_stream();
            let mut wrong = digest;
            wrong[0] ^= 1;
            let mut receive = receiver
                .begin(&meta, manifest.clone(), bytes, wrong, &mut stream)
                .await
                .unwrap();
            receive = receive.chunk(0, chunk, &mut stream).await.unwrap();
            while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                receive = receive.chunk(offset, chunk, &mut stream).await.unwrap();
            }
            assert!(receive
                .finish(
                    destination.clone(),
                    peer.clone(),
                    authority.clone(),
                    &mut stream
                )
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("raw artifact digest mismatch"));
            assert_eq!(target.applied_state().await.unwrap().0, Some(prior_id));
            // Hold each real physical queue after the exact whole artifact has
            // been received. Timeout must return while the queue is still held;
            // no provider permission or selector/Apply publication is inferred.
            let held_selection = target_db
                .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap();
            // Actual physical stream begin and chunk queues, and wall rollback
            // across two original chunks while still above initial wall time.
            let short = || {
                crate::replica::read::deadline::ReadDeadline::start_recovery(
                    admin::t(1030),
                    admin::t(1300),
                    Duration::from_secs(1),
                )
                .unwrap()
            };
            let held = receiver
                .qualification_storage_permits()
                .acquire_many_owned(2)
                .await
                .unwrap();
            let mut stream = crate::replica::read::deadline::SnapshotStreamDeadline::new(
                short(),
                Arc::new(Clock),
            );
            let error = tokio::time::timeout(
                Duration::from_secs(3),
                receiver.begin(&meta, manifest.clone(), bytes, digest, &mut stream),
            )
            .await
            .expect("begin stayed queued past original deadline")
            .err()
            .unwrap();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            drop(held);
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let mut stream = crate::replica::read::deadline::SnapshotStreamDeadline::new(
                short(),
                Arc::new(Clock),
            );
            let queued = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            let (offset, chunk) = source.next_chunk().unwrap().unwrap();
            let held = receiver
                .qualification_storage_permits()
                .acquire_many_owned(2)
                .await
                .unwrap();
            let error = tokio::time::timeout(
                Duration::from_secs(3),
                queued.chunk(offset, chunk, &mut stream),
            )
            .await
            .expect("chunk stayed queued past original deadline")
            .err()
            .unwrap();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            drop(held);
            struct DirectedClock(std::sync::atomic::AtomicI64);
            impl crate::replica::TrustedReadClock for DirectedClock {
                fn now(&self) -> io::Result<InstantValue> {
                    Ok(admin::t(self.0.load(std::sync::atomic::Ordering::Acquire)))
                }
            }
            let wall = Arc::new(DirectedClock(std::sync::atomic::AtomicI64::new(1031)));
            let mut stream = crate::replica::read::deadline::SnapshotStreamDeadline::new(
                make_deadline(),
                wall.clone(),
            );
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let receiving = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            wall.0.store(1032, std::sync::atomic::Ordering::Release);
            let (offset, chunk) = source.next_chunk().unwrap().unwrap();
            let receiving = receiving.chunk(offset, chunk, &mut stream).await.unwrap();
            wall.0.store(1031, std::sync::atomic::Ordering::Release);
            let (offset, chunk) = source.next_chunk().unwrap().unwrap();
            assert!(receiving
                .chunk(offset, chunk, &mut stream)
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("snapshot stream clock regressed"));
            assert_eq!(target.applied_state().await.unwrap().0, Some(prior_id));
            assert_eq!(
                target_db
                    .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                    .unwrap(),
                held_selection
            );
            for pool in [
                receiver.qualification_storage_permits(),
                authority.provider_io_permits(),
            ] {
                let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
                let mut source = snapshot
                    .snapshot
                    .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                    .unwrap();
                let short = crate::replica::read::deadline::ReadDeadline::start_recovery(
                    admin::t(1030),
                    admin::t(1300),
                    Duration::from_secs(5),
                )
                .unwrap();
                let mut stream = crate::replica::read::deadline::SnapshotStreamDeadline::new(
                    short,
                    Arc::new(Clock),
                );
                let mut queued = receiver
                    .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                    .await
                    .unwrap();
                while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                    queued = queued.chunk(offset, chunk, &mut stream).await.unwrap();
                }
                let held = pool.acquire_many_owned(2).await.unwrap();
                let error = tokio::time::timeout(
                    Duration::from_secs(10),
                    queued.finish(
                        destination.clone(),
                        peer.clone(),
                        authority.clone(),
                        &mut stream,
                    ),
                )
                .await
                .expect("finalization stayed queued beyond original deadline")
                .err()
                .unwrap();
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                assert!(
                    error
                        .to_string()
                        .contains("snapshot stream permit deadline"),
                    "{error}"
                );
                drop(held);
                assert_eq!(target.applied_state().await.unwrap().0, Some(prior_id));
                assert_eq!(
                    target_db
                        .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                        .unwrap(),
                    held_selection
                );
            }
            // Same sealed genuine historical snapshot and provider proof. The
            // final peer-authority sample advances after provider verification;
            // clock rollback while queued for actual selector must still deny.
            let held_rows = target.qualification_records().await.unwrap();
            let wall = Arc::new(DirectedClock(std::sync::atomic::AtomicI64::new(1031)));
            let mut stream = crate::replica::read::deadline::SnapshotStreamDeadline::new(
                make_deadline(),
                wall.clone(),
            );
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let mut receive = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                receive = receive.chunk(offset, chunk, &mut stream).await.unwrap();
            }
            let mut owned = receive
                .finish(
                    destination.clone(),
                    peer.clone(),
                    authority.clone(),
                    &mut stream,
                )
                .await
                .unwrap();
            wall.0.store(1032, std::sync::atomic::Ordering::Release);
            stream.check().unwrap();
            owned.advance_stream_deadline(&stream).unwrap();
            wall.0.store(1031, std::sync::atomic::Ordering::Release);
            let denial = target.install_snapshot(&meta, owned).await.unwrap_err();
            assert!(
                denial
                    .to_string()
                    .contains("expired before physical selector commit"),
                "{denial}"
            );
            assert_eq!(target.applied_state().await.unwrap().0, Some(prior_id));
            assert_eq!(
                target_db
                    .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                    .unwrap(),
                held_selection
            );
            assert_eq!(target.qualification_records().await.unwrap(), held_rows);
            let mut stale = identities.clone();
            stale[0] = SnapshotGrantIdentity {
                sha256: [9; 32],
                ..stale[0].clone()
            };
            for (scope_grants, clock, expire, reason) in [
                (
                    stale,
                    admin::t(1031),
                    None,
                    "snapshot exact selected grant absent",
                ),
                (identities.clone(), admin::t(1190), None, "unavailable"),
                (
                    identities.clone(),
                    admin::t(1031),
                    Some((3, admin::t(1190))),
                    "expired before physical selector commit",
                ),
            ] {
                let auth = Arc::new(FixtureSnapshotAuthority {
                    target: destination.clone(),
                    identities: scope_grants,
                    clock,
                    expire_on_sample: expire,
                });
                let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
                let mut source = snapshot
                    .snapshot
                    .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                    .unwrap();
                let mut stream = make_stream();
                let mut receive = receiver
                    .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                    .await
                    .unwrap();
                while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                    receive = receive.chunk(offset, chunk, &mut stream).await.unwrap();
                }
                let owned = receive
                    .finish(destination.clone(), peer.clone(), auth, &mut stream)
                    .await
                    .unwrap();
                let denial = target.install_snapshot(&meta, owned).await.unwrap_err();
                assert!(denial.to_string().contains(reason), "{denial}");
                assert_eq!(target.applied_state().await.unwrap().0, Some(prior_id));
            }
            let snapshot = leader.get_current_snapshot().await.unwrap().unwrap();
            let mut source = snapshot
                .snapshot
                .prepare_transfer(c.snapshot.max_stream_bytes, CHUNK)
                .unwrap();
            let mut stream = make_stream();
            let mut receive = receiver
                .begin(&meta, manifest.clone(), bytes, digest, &mut stream)
                .await
                .unwrap();
            while let Some((offset, chunk)) = source.next_chunk().unwrap() {
                receive = receive.chunk(offset, chunk, &mut stream).await.unwrap();
            }
            let owned = receive
                .finish(destination.clone(), peer, authority, &mut stream)
                .await
                .unwrap();
            target.install_snapshot(&meta, owned).await.unwrap();
            assert_eq!(target.applied_state().await.unwrap().0, Some(captured_id));
            assert_eq!(
                target.get_current_snapshot().await.unwrap().unwrap().meta,
                meta
            );
            let installed_rows = target.qualification_records().await.unwrap();
            let capture_end = entries
                .iter()
                .position(|e| e.log_id == captured_id)
                .unwrap()
                + 1;
            assert!(capture_end < entries.len());
            let selected = |db: &GroupDb| {
                [
                    state::ACTIVE_GENERATION_KEY,
                    state::GENERATION_HIGH_WATER_KEY,
                    state::LAST_APPLIED_KEY,
                    state::APPLIED_MEMBERSHIP_KEY,
                    state::SNAPSHOT_SELECTION_KEY,
                    meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                ]
                .map(|key| db.read(Family::HardState, key).unwrap().unwrap())
            };
            let installed = selected(&target_db);
            drop(receiver);
            drop(target);
            drop(target_db);

            // Reopen the receiver's own disk without a second transfer, bootstrap
            // or grant. Compare the raw selector before and after state validation.
            let directory = GroupDirectory::new(&target_dir.0, OsStr::new("data")).unwrap();
            let identity = crate::replica::physical_identity(&destination).unwrap();
            let reopened = GroupDb::open_existing(&directory, &identity, c.log.batch).unwrap();
            assert_eq!(selected(&reopened), installed);
            let mut restored = RaftReplica::claim(
                reopened.clone(),
                c.log.batch,
                c.entry,
                c.apply,
                c.snapshot,
                c.runtime,
                Arc::new(Semaphore::new(2)),
                &destination,
                crypto.clone(),
            )
            .await
            .unwrap();
            assert_eq!(selected(&reopened), installed);
            assert_eq!(
                restored.applied_state().await.unwrap(),
                (Some(captured_id), meta.last_membership.clone())
            );
            assert_eq!(
                restored.qualification_records().await.unwrap(),
                installed_rows
            );
            {
                use std::io::Read;
                let mut current = restored.get_current_snapshot().await.unwrap().unwrap();
                assert_eq!(current.meta, meta);
                assert_eq!(current.snapshot.manifest(), manifest.as_slice());
                let file = current.snapshot.read_handle().unwrap();
                assert_eq!(file.metadata().unwrap().len(), bytes);
                let mut hash = Sha256::new();
                let mut buffer = [0u8; CHUNK];
                let mut remaining = bytes;
                while remaining > 0 {
                    let n = remaining.min(CHUNK as u64) as usize;
                    file.read_exact(&mut buffer[..n]).unwrap();
                    hash.update(&buffer[..n]);
                    remaining -= n as u64;
                }
                assert_eq!(file.read(&mut buffer).unwrap(), 0);
                assert_eq!(<[u8; 32]>::from(hash.finalize()), digest);
            }
            // Apply only the original suffix, including the denied release and
            // its accepted successor. Verify the resulting rows and membership.
            let suffix = capture_setup_replay(&mut restored, &entries[capture_end..]).await;
            assert_eq!(
                restored.applied_state().await.unwrap(),
                leader.applied_state().await.unwrap()
            );
            assert_eq!(
                restored.qualification_records().await.unwrap(),
                leader_current_rows
            );
            drop(restored);
            drop(reopened);
            // Independently replay the same original typed commands to the
            // captured (pre-release) full LogId on a fresh physical destination.
            // The live leader legitimately has later release bookkeeping.
            let oracle_dir = root.child(6).unwrap();
            let (oracle_db, mut oracle) = signed_stream_replica(
                &oracle_dir,
                &destination,
                c,
                &verified,
                base,
                crypto.clone(),
            )
            .await;
            capture_setup_replay(&mut oracle, &entries[..capture_end]).await;
            assert_eq!(oracle.applied_state().await.unwrap().0, Some(captured_id));
            assert_eq!(
                oracle.qualification_records().await.unwrap(),
                installed_rows
            );
            assert_eq!(
                capture_setup_replay(&mut oracle, &entries[capture_end..]).await,
                suffix
            );
            assert_eq!(
                oracle.applied_state().await.unwrap(),
                leader.applied_state().await.unwrap()
            );
            assert_eq!(
                oracle.qualification_records().await.unwrap(),
                leader_current_rows
            );
            drop(target_dir);
            assert_eq!(
                leader.applied_state().await.unwrap().0,
                Some(leader_current)
            );
            assert_eq!(
                leader.qualification_records().await.unwrap(),
                leader_current_rows
            );
            drop(oracle);
            drop(oracle_db);
            drop(second);
            drop(db2);
            drop(leader);
            drop(db1);
        })
    }
    #[inline(never)]
    fn signed_stream_replica<'a>(
        dir: &'a SuiteDirectory,
        place: &'a GroupPlacementIdentity,
        c: Config,
        verified: &'a meta_protocol::root::bootstrap::VerifiedRootBootstrap,
        base: meta_protocol::command::InstantValue,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> std::pin::Pin<Box<dyn Future<Output = (GroupDb, RaftReplica)> + Send + 'a>> {
        Box::pin(async move {
            let directory = GroupDirectory::new(&dir.0, OsStr::new("data")).unwrap();
            let actual = verified
                .manifest()
                .descriptor
                .replica_nodes
                .iter()
                .find(|n| n.placement == *place)
                .unwrap();
            RaftReplica::create_new_root(
                &directory,
                place,
                c.log.batch,
                c.entry,
                c.apply,
                c.snapshot,
                c.runtime,
                Arc::new(Semaphore::new(2)),
                verified,
                actual.peer_certificate_sha256,
                &actual.process_incarnation,
                base,
                crypto,
            )
            .await
            .unwrap()
        })
    }

    impl ApplicationCase<RaftReplica> for RenewalCase {
        type State = LogicalState;
        fn entries(&self) -> Vec<EntryOf<MetaConfig>> {
            RenewalCase::entries(self)
        }
        fn expected_responses(&self) -> Vec<TypedResponse> {
            RenewalCase::expected_responses(self)
        }
        fn expected_state(&self) -> Self::State {
            RenewalCase::expected_state(self).unwrap()
        }
        async fn read_state(&self, state: &mut RaftReplica) -> io::Result<Self::State> {
            state.qualification_records().await
        }
    }
    fn application_config() -> Config {
        let mut c = config();
        let features = 1
            | 4
            | 8
            | 32
            | 64
            | 128
            | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
            | 1024;
        c.log = LogStoreLimits {
            batch: BatchLimits::new(4096, 16384, 5 * 1024 * 1024, 128 * 1024 * 1024).unwrap(),
            max_entries: 1024,
            max_bytes: 64 * 1024 * 1024,
            page_entries: 2,
            page_bytes: 6 * 1024 * 1024,
            recovery_timeout: Duration::from_secs(60),
        };
        c.entry.max_entry_payload_bytes = 4 * 1024 * 1024 + 256;
        c.entry.max_command_bytes = 4 * 1024 * 1024;
        c.entry.supported_features = features;
        c.apply = ApplyLimits {
            max_anchors: 8,
            max_receipt_bytes: 32768,
            scan_records: meta_protocol::source::policy::sql_roster_required_scan_bounds()
                .unwrap()
                .0,
            scan_bytes: 8 * 1024 * 1024,
        };
        c.snapshot = SnapshotLimits {
            membership: c.entry.membership,
            supported_features: features,
            max_manifest_bytes: 8192,
            max_records: 8192,
            max_stream_bytes: 64 * 1024 * 1024,
            max_key_bytes: 16375,
            max_value_bytes: 4 * 1024 * 1024,
        };
        c.runtime = SnapshotRuntimeLimits {
            stage_records: 16,
            stage_bytes: 8 * 1024 * 1024,
            artifact_files: 32,
            artifact_bytes: 256 * 1024 * 1024,
            max_inactive_records: 16384,
            max_inactive_bytes: 128 * 1024 * 1024,
            gc_records: 16,
            gc_bytes: 8 * 1024 * 1024,
            uniqueness_records: 8192,
            uniqueness_bytes: 64 * 1024 * 1024,
        };
        c
    }
    async fn capture_setup_replay(
        state: &mut RaftReplica,
        entries: &[EntryOf<MetaConfig>],
    ) -> Vec<TypedResponse> {
        // Actual application responder path (same pinned OpenRaft entries).
        // This captures setup responses only; independent RenewalCase derives
        // all five actual workload results and the final changed rows.
        use openraft::entry::RaftEntry;
        let mut replies = Vec::new();
        for entry in entries {
            let index = entry.log_id().index;
            match &entry.payload {
                openraft::entry::EntryPayload::Normal(command) => replies.push(
                    crate::replica::snapshot::fixture::admin::apply(state, index, command.clone())
                        .await,
                ),
                _ => {
                    state
                        .apply(futures_util::stream::iter([Ok((entry.clone(), None))]))
                        .await
                        .unwrap();
                    replies.push(TypedResponse::ControlApplied {
                        applied_revision: index,
                    });
                }
            }
        }
        replies
    }
    pub(crate) async fn actual_application_workload(run_official: bool) {
        use crate::replica::{execution::tests as domain, root::recovery::tests as qualified};
        use meta_protocol::{
            command::InstantValue,
            execution::owner::{ExecutionAction, ExecutionOwnerOutcome},
            root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
        };
        use sha2::{Digest, Sha256};
        let c = application_config();
        let permits = Arc::new(Semaphore::new(2));
        let factory_permits = permits.clone();
        let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let factory_crypto = crypto.clone();
        let base = InstantValue {
            epoch_second: 1000,
            nano: 0,
        };
        let signed = Arc::new(std::sync::OnceLock::<Arc<VerifiedRootBootstrap>>::new());
        let factory_signed = signed.clone();
        let builder = NativeSuiteBuilder::new(
            CanonicalLogCodec::new(c.entry),
            c.log,
            permits,
            move |fresh| {
                let permits = factory_permits.clone();
                let crypto = factory_crypto.clone();
                let signed = factory_signed.get().unwrap().clone();
                async move {
                    RaftReplica::create_new_root(
                        &fresh.directory,
                        &fresh.placement,
                        c.log.batch,
                        c.entry,
                        c.apply,
                        c.snapshot,
                        c.runtime,
                        permits,
                        &signed,
                        [4; 32],
                        b"fixture-node-inc",
                        base,
                        crypto,
                    )
                    .await
                }
            },
        )
        .unwrap()
        .with_application_node();
        let (cluster, group) = builder.fixture_scope();
        let place = GroupPlacementIdentity {
            cluster_incarnation: cluster.to_vec(),
            group_id: group.to_vec(),
            node_id: 1,
            storage_generation: 1,
        };
        // RFC8032 public test seed and exact actual configured AWS-LC signing.
        let signer: [u8; 32] = [
            0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64,
            0x07, 0x3a, 0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68,
            0xf7, 0x07, 0x51, 0x1a,
        ];
        let pin: [u8; 32] = Sha256::digest(signer).into();
        let body = qualified::fixture_genesis_body(
            &place,
            c.entry.membership,
            c.apply,
            c.snapshot,
            base,
            pin,
        );
        let manifest = RootBootstrapManifest {
            descriptor: body.group.clone(),
            initializer_node_id: 1,
            root_genesis_sha256: body.digest().unwrap(),
            unreleased_max_log_entries: body.unreleased_max_log_entries,
            unreleased_max_log_bytes: body.unreleased_max_log_bytes,
            not_before: base,
            expires_at: InstantValue {
                epoch_second: 1200,
                nano: 0,
            },
        };
        let mut bytes = manifest.canonical_bytes().unwrap();
        bytes.extend(domain::fixture_sign(&crypto, &bytes));
        let verified =
            Arc::new(VerifiedRootBootstrap::verify(&bytes, &signer, pin, &crypto, base).unwrap());
        assert!(signed.set(verified.clone()).is_ok());
        let (_guard, _logs, mut baseline) = builder.build().await.unwrap();
        let db = baseline
            .snapshot_receiver(16)
            .await
            .unwrap()
            .db_for_startup();
        let (initial, mut entries) = qualified::qualify_initial_root_with_manifest(
            &db,
            &mut baseline,
            &place,
            &mut [],
            c.entry.membership,
            c.apply,
            c.snapshot,
            base,
            pin,
            1,
            verified.body_sha256(),
            true,
        )
        .await;
        let mut domain = domain::qualify_execution_domain_replicated_with_receipts(
            &db,
            &mut baseline,
            &place,
            &mut [],
            &mut entries,
            initial,
            c.entry.membership,
            c.snapshot,
            c.apply,
            &crypto,
            3,
        )
        .await;
        assert!(
            matches!(domain.operation_replicated(&db,&baseline,&[],&mut entries,b"initial-acquire","execution-a",ExecutionAction::AcquireFresh{lease_millis:7000},4,50).await,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::Anchor{..}))
        );
        let initial_records = baseline.qualification_records().await.unwrap();
        let (_replay_guard, _replay_logs, mut replay) = builder.build().await.unwrap();
        let responses = capture_setup_replay(&mut replay, &entries).await;
        assert_eq!(
            replay.applied_state().await.unwrap(),
            baseline.applied_state().await.unwrap()
        );
        assert_eq!(
            replay.qualification_records().await.unwrap(),
            initial_records
        );
        let case = RenewalCase::after_qualified(&db, &domain, initial_records, entries, responses)
            .unwrap();
        drop(db);
        drop(baseline);
        drop(replay);
        drop(_logs);
        drop(_replay_logs);
        if run_official {
            NativeApplicationBuilder::new(builder, case)
                .run_official()
                .await
                .unwrap();
        } else {
            // Independent full case response/row check on actual signed owner
            // plus canonical selected state verification (no self-oracle).
            let (_guard, _log, mut state) = builder.build().await.unwrap();
            assert_eq!(
                capture_setup_replay(&mut state, &case.entries()).await,
                case.expected_responses()
            );
            assert_eq!(
                state.qualification_records().await.unwrap(),
                case.expected_state().unwrap()
            );
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_official_openraft_application_suite() {
        actual_application_workload(true).await
    }
}

pub(super) use concrete::actual_application_workload;

mod fixture;

mod generic_contract;
