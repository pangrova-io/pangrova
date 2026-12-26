//! Test-only exact fixture setup for OpenRaft 0.10.2's public Suite methods.
//! No production compatibility. Each declared step names exact prior and
//! incoming advanced ID, payload kind and omitted synthetic blank prefix.
//! Retained blanks are verified against the actual original log reader.
use super::concrete::{config, create};
use super::*;
use crate::log_store::LogStoreReader;
use crate::replica::{RaftReplica, SnapshotBuilder, SnapshotData};
use futures_util::{stream, FutureExt, Stream, StreamExt};
use openraft::{
    entry::RaftEntry,
    impls::{leader_id_adv::LeaderId, BasicNode, Membership},
    storage::{EntryResponder, RaftLogStorage, RaftSnapshotBuilder},
    type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf},
    LogId, OptionalSend, RaftLogReader,
};
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::atomic::{AtomicUsize, Ordering},
};

type Id = (u64, u64);
#[derive(Clone, Copy)]
struct Step {
    prior: Option<Id>,
    next: Id,
    voters: &'static [u64],
    missing: &'static [Id],
    retained: bool,
}
const fn initial(next: Id, voters: &'static [u64], missing: &'static [Id], retained: bool) -> Step {
    Step {
        prior: None,
        next,
        voters,
        missing,
        retained,
    }
}
const fn gap(prior: Id, next: Id, missing: &'static [Id], retained: bool) -> Step {
    Step {
        prior: Some(prior),
        next,
        voters: &[],
        missing,
        retained,
    }
}
fn log_id((term, index): Id) -> LogIdOf<MetaConfig> {
    LogId::new(LeaderId { term, node_id: 0 }, index)
}
fn blank(id: Id) -> EntryOf<MetaConfig> {
    EntryOf::<MetaConfig>::new_blank(log_id(id))
}

// A const slice can be materialized at different addresses in separate code
// generation units. Only the designated transfer case may use the receiver,
// even if another case uses exactly the same synthetic apply prefix.
#[derive(Clone, Copy)]
enum FixturePlan {
    Sequential(&'static [Step]),
    Transfer,
}

impl FixturePlan {
    fn steps(self) -> &'static [Step] {
        match self {
            Self::Sequential(steps) => steps,
            Self::Transfer => TRANSFER,
        }
    }
}

pub(super) struct FixtureState {
    actual: RaftReplica,
    reader: LogStoreReader<MetaConfig, CanonicalLogCodec>,
    plan: FixturePlan,
    cursor: usize,
    completed: Arc<AtomicUsize>,
    retained_prefix: Option<Vec<EntryOf<MetaConfig>>>,
}
impl FixtureState {
    /// The upstream log_ids test purges the exact synthetic entries before
    /// directly applying its final ID. Its preceding StorageHelper checks
    /// call applied_state while the original actual range is still retained.
    /// Capture only that declared range, verified exact, before purge.
    async fn capture_retained(&mut self, applied: Option<LogIdOf<MetaConfig>>) -> io::Result<()> {
        let Some(step) = self.plan.steps().get(self.cursor) else {
            return Ok(());
        };
        if !step.retained || self.retained_prefix.is_some() || applied != step.prior.map(log_id) {
            return Ok(());
        }
        let mut prefix = Vec::with_capacity(step.missing.len());
        for &id in step.missing {
            let expected = blank(id);
            let mut observed = self.reader.try_get_log_entries(id.1..=id.1).await?;
            if observed.is_empty() {
                return Ok(());
            } // declared setup not present yet
            if observed.len() != 1 || observed[0] != expected {
                return Err(io::Error::other(
                    "declared retained upstream fixture blank mismatch",
                ));
            }
            prefix.push(observed.remove(0));
        }
        self.retained_prefix = Some(prefix);
        Ok(())
    }
}
// Construct the concrete original futures away from the nested upstream
// polling frame; report the actual phase/future size, not a synthetic case.
#[inline(never)]
fn fixture_future<F: Future>(
    phase: &'static str,
    make: impl FnOnce() -> F,
) -> std::pin::Pin<Box<F>> {
    eprintln!("explicit fixture phase {phase} enter");
    let original = make();
    eprintln!(
        "explicit fixture phase {phase} concrete future bytes={}",
        std::mem::size_of_val(&original)
    );
    Box::pin(original)
}
pub(super) struct FixtureSnapshotBuilder {
    original: Box<SnapshotBuilder>,
}
impl RaftSnapshotBuilder<MetaConfig> for FixtureSnapshotBuilder {
    type SnapshotData = SnapshotData;
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<MetaConfig, SnapshotData>> {
        let result = fixture_future("build_snapshot", move || self.original.build_snapshot()).await;
        eprintln!("explicit fixture phase build_snapshot exit");
        result
    }
}
impl RaftStateMachine<MetaConfig> for FixtureState {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = FixtureSnapshotBuilder;
    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<MetaConfig>>, StoredMembershipOf<MetaConfig>)> {
        let result = fixture_future("applied_state", || async move {
            let applied = self.actual.applied_state().await?;
            self.capture_retained(applied.0).await?;
            Ok(applied)
        })
        .await;
        eprintln!("explicit fixture phase applied_state exit");
        result
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = Result<EntryResponder<MetaConfig>, io::Error>> + Unpin + OptionalSend,
    {
        let result = fixture_future("apply", || async move {
            let Some(first) = entries.next().await else {
                return Ok(());
            };
            if let (Some(step), Ok((entry, None))) = (self.plan.steps().get(self.cursor), &first) {
                let (applied, _) = self.actual.applied_state().await?;
                let expected = if step.voters.is_empty() {
                    blank(step.next)
                } else {
                    EntryOf::<MetaConfig>::new_membership(
                        log_id(step.next),
                        Membership::from(
                            step.voters
                                .iter()
                                .map(|&id| (id, BasicNode::default()))
                                .collect::<BTreeMap<_, _>>(),
                        ),
                    )
                };
                if applied == step.prior.map(log_id) && entry == &expected {
                    // These are only the concrete declared blank fixtures, never
                    // arbitrary gap repair, and never business/membership effects.
                    let prefix: Vec<EntryOf<MetaConfig>> = if step.retained {
                        self.capture_retained(applied).await?;
                        self.retained_prefix.take().ok_or_else(|| {
                            io::Error::other("declared original retained fixture never captured")
                        })?
                    } else {
                        step.missing.iter().copied().map(blank).collect()
                    };
                    self.actual
                        .apply(stream::iter(
                            prefix.into_iter().map(|entry| Ok((entry, None))),
                        ))
                        .await?;
                    self.cursor += 1;
                    self.completed.fetch_add(1, Ordering::AcqRel);
                }
            }
            // Every ORIGINAL entry, error and responder is passed unchanged.
            // Unknown gap remains rejected by actual production RaftReplica.
            self.actual
                .apply(stream::iter([first]).chain(entries))
                .await
        })
        .await;
        eprintln!("explicit fixture phase apply exit");
        result
    }
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        let result = fixture_future("try_create_snapshot_builder", move || {
            self.actual.try_create_snapshot_builder(force)
        })
        .await;
        eprintln!("explicit fixture phase try_create_snapshot_builder exit");
        result.map(|original| FixtureSnapshotBuilder {
            original: Box::new(original),
        })
    }
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let original = fixture_future("get_snapshot_builder", move || {
            self.actual.get_snapshot_builder()
        })
        .await;
        eprintln!("explicit fixture phase get_snapshot_builder exit");
        FixtureSnapshotBuilder {
            original: Box::new(original),
        }
    }
    async fn install_snapshot(
        &mut self,
        m: &SnapshotMetaOf<MetaConfig>,
        data: SnapshotData,
    ) -> io::Result<()> {
        let result = fixture_future("install_snapshot", || async move {
            if matches!(self.plan, FixturePlan::Transfer) {
                // Upstream hands the leader's selected local handle directly to
                // another process. Adapt ONLY this exact zero-scope fixture into
                // the actual transport receiver with its true physical source and
                // destination inside the original voter membership. No mutable
                // root/role records, and no production LocalCaptured bypass.
                use crate::peer::{PeerRole, VerifiedPeer};
                use crate::replica::snapshot::fixture::install::FixtureSnapshotAuthority;
                use meta_protocol::{command::InstantValue, storage::PersistedLogId};
                let dest = self.actual.qualification_placement();
                let (_, prior) = self.actual.applied_state().await?;
                if dest.node_id != 2
                    || self.actual.applied_state().await?.0.is_some()
                    || prior.log_id().is_some()
                    || m.last_log_id != Some(log_id((3, 3)))
                    || m.last_membership.log_id() != &Some(log_id((1, 2)))
                    || m.last_membership
                        .membership()
                        .voter_ids()
                        .collect::<Vec<_>>()
                        != vec![1, 2, 3]
                {
                    return Err(io::Error::other(
                        "unexpected exact upstream transfer fixture",
                    ));
                }
                let mut source_placement = dest.clone();
                source_placement.node_id = 1;
                let mut source = data.prepare_qualification_transfer(
                    &source_placement,
                    config().snapshot.max_stream_bytes,
                    16,
                )?;
                let manifest = source.manifest().to_vec();
                let bytes = source.artifact_bytes();
                let digest = source.artifact_sha256();
                let receiver = self.actual.snapshot_receiver(16).await?;
                let peer = VerifiedPeer {
                    placement: source_placement,
                    process_incarnation: b"official-fixture-voter-1".to_vec(),
                    role: PeerRole::Voter,
                    membership_log_id: PersistedLogId {
                        term: 1,
                        node_id: 0,
                        index: 2,
                    },
                };
                let authority = Arc::new(FixtureSnapshotAuthority {
                    target: dest.clone(),
                    identities: Vec::new(),
                    clock: InstantValue {
                        epoch_second: 1000,
                        nano: 0,
                    },
                    expire_on_sample: None,
                });
                let start = InstantValue {
                    epoch_second: 1000,
                    nano: 0,
                };
                let deadline = crate::replica::read::deadline::ReadDeadline::start_recovery(
                    start,
                    InstantValue {
                        epoch_second: 1120,
                        nano: 0,
                    },
                    std::time::Duration::from_secs(120),
                )
                .map_err(|_| io::Error::other("exact transfer fixture deadline"))?;
                struct Clock(InstantValue);
                impl crate::replica::TrustedReadClock for Clock {
                    fn now(&self) -> io::Result<InstantValue> {
                        Ok(self.0)
                    }
                }
                let mut finalization = crate::replica::read::deadline::SnapshotStreamDeadline::new(
                    deadline,
                    Arc::new(Clock(start)),
                );
                let mut incoming = receiver
                    .begin(m, manifest, bytes, digest, &mut finalization)
                    .await?;
                while let Some((offset, chunk)) = source.next_chunk()? {
                    incoming = incoming.chunk(offset, chunk, &mut finalization).await?;
                }
                let verified = incoming
                    .finish(dest, peer, authority, &mut finalization)
                    .await?;
                return self.actual.install_snapshot(m, verified).await;
            }
            self.actual.install_snapshot(m, data).await
        })
        .await;
        eprintln!("explicit fixture phase install_snapshot exit");
        result
    }
    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<MetaConfig, SnapshotData>>> {
        let result = fixture_future("get_current_snapshot", || async move {
            self.actual.get_current_snapshot().await
        })
        .await;
        eprintln!("explicit fixture phase get_current_snapshot exit");
        result
    }
}
struct AdaptedBuilder<B> {
    actual: B,
    plan: FixturePlan,
    completed: Arc<AtomicUsize>,
}
impl<B> StoreBuilder<MetaConfig, LogStore, FixtureState, SuiteDirectory> for AdaptedBuilder<B>
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync,
{
    async fn build(
        &self,
    ) -> Result<(SuiteDirectory, LogStore, FixtureState), StorageError<MetaConfig>> {
        let (guard, mut logs, actual) = self.actual.build().await?;
        let reader = logs.get_log_reader().await;
        Ok((
            guard,
            logs,
            FixtureState {
                actual,
                reader,
                plan: self.plan,
                cursor: 0,
                completed: self.completed.clone(),
                retained_prefix: None,
            },
        ))
    }
}
const FIRST_1: &[Step] = &[initial((1, 1), &[], &[(0, 0)], false)];
const FIRST_3_1: &[Step] = &[initial((3, 1), &[], &[(0, 0)], false)];
const FIRST_3_2: &[Step] = &[initial((3, 2), &[], &[(0, 0), (3, 1)], false)];
const FIRST_3_3: &[Step] = &[initial((3, 3), &[], &[(0, 0), (1, 1), (1, 2)], false)];
const FIRST_1_2: &[Step] = &[initial((1, 2), &[], &[(0, 0), (1, 1)], false)];
const LAST_LOG: &[Step] = &[initial((1, 3), &[], &[(0, 0), (1, 1), (1, 2)], true)];
const LAST_APPLIED: &[Step] = &[
    initial((1, 3), &[1, 2], &[(0, 0), (1, 1), (1, 2)], false),
    gap((1, 3), (1, 5), &[(1, 4)], false),
];
const LOG_IDS: &[Step] = &[
    gap(
        (3, 6),
        (4, 13),
        &[(3, 7), (3, 8), (4, 9), (4, 10), (4, 11), (4, 12)],
        true,
    ),
    gap(
        (4, 13),
        (6, 18),
        &[(5, 14), (5, 15), (5, 16), (6, 17)],
        true,
    ),
    gap(
        (6, 18),
        (7, 28),
        &[
            (7, 19),
            (7, 20),
            (7, 21),
            (7, 22),
            (7, 23),
            (7, 24),
            (7, 25),
            (7, 26),
            (7, 27),
        ],
        true,
    ),
];
const TRANSFER: &[Step] = &[initial((1, 2), &[1, 2, 3], &[(0, 0), (1, 1)], false)];

/// Exact steps for the 46 original sequential `run_test` methods of the
/// unmodified OpenRaft 0.10.2 Storage Suite, in upstream declaration order.
const UNMODIFIED_BUILD_STEPS: &[&[Step]] = &[
    &[],
    FIRST_1,
    &[],
    &[],
    &[],
    FIRST_1,
    FIRST_1,
    FIRST_1,
    FIRST_1,
    &[],
    FIRST_1,
    FIRST_1,
    FIRST_1,
    FIRST_3_1,
    FIRST_1,
    FIRST_3_3,
    FIRST_1,
    FIRST_1,
    FIRST_3_1,
    FIRST_3_2,
    LOG_IDS,
    FIRST_1_2,
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    LAST_LOG,
    LAST_APPLIED,
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
    &[],
];
trait PrepareTransferFixture {
    fn prepare_transfer_fixture(&self);
}
impl<F, Fut> PrepareTransferFixture for NativeSuiteBuilder<RaftReplica, F, Fut>
where
    F: Fn(FreshGroup) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<(GroupDb, RaftReplica)>> + Send,
{
    fn prepare_transfer_fixture(&self) {
        self.reset_transfer_replicas();
    }
}
/// Builds each unmodified-upstream case with the same exact synthetic prefix
/// declaration as the explicit original-method qualification. The upstream
/// transfer case builds source and target replicas in sequence after the 46
/// single-build methods.
pub(super) struct ScheduledFixtureBuilder<B> {
    actual: B,
    builds: AtomicUsize,
    completed: Arc<AtomicUsize>,
}
impl<B> ScheduledFixtureBuilder<B> {
    pub(super) fn new(actual: B) -> Self {
        Self {
            actual,
            builds: AtomicUsize::new(0),
            completed: Arc::new(AtomicUsize::new(0)),
        }
    }
}
impl<B> StoreBuilder<MetaConfig, LogStore, FixtureState, SuiteDirectory>
    for ScheduledFixtureBuilder<B>
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory>
        + Send
        + Sync
        + PrepareTransferFixture,
{
    async fn build(
        &self,
    ) -> Result<(SuiteDirectory, LogStore, FixtureState), StorageError<MetaConfig>> {
        let index = self
            .builds
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| {
                storage_error(io::Error::other(
                    "official suite fixture build count exhausted",
                ))
            })?;
        let plan = if let Some(steps) = UNMODIFIED_BUILD_STEPS.get(index) {
            FixturePlan::Sequential(steps)
        } else if index == UNMODIFIED_BUILD_STEPS.len() {
            self.actual.prepare_transfer_fixture();
            FixturePlan::Transfer
        } else if index == UNMODIFIED_BUILD_STEPS.len() + 1 {
            FixturePlan::Transfer
        } else {
            return Err(storage_error(io::Error::other(
                "unexpected unmodified official suite build",
            )));
        };
        let (guard, mut logs, actual) = self.actual.build().await?;
        let reader = logs.get_log_reader().await;
        Ok((
            guard,
            logs,
            FixtureState {
                actual,
                reader,
                plan,
                cursor: 0,
                completed: self.completed.clone(),
                retained_prefix: None,
            },
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_explicit_fixture_openraft_storage_suite_all_47() {
    let c = config();
    let permits = Arc::new(Semaphore::new(2));
    let factory_permits = permits.clone();
    let actual = NativeSuiteBuilder::new(
        CanonicalLogCodec::new(c.entry),
        c.log,
        permits,
        move |fresh| create(fresh, c, factory_permits.clone()),
    )
    .unwrap();
    // One independently fresh actual physical group per original method, and
    // both replicas share the same logical group only in transfer_snapshot.
    let completed = Arc::new(AtomicUsize::new(0));
    let cases = boxed_cases(AdaptedBuilder {
        actual,
        plan: FixturePlan::Sequential(&[]),
        completed,
    });
    assert!(
        std::mem::size_of_val(&cases) <= 64,
        "explicit case handle must remain bounded"
    );
    cases.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identical_prefix_without_transfer_plan_cannot_install_another_owners_capture() {
    let c = config();
    let permits = Arc::new(Semaphore::new(2));
    let factory_permits = permits.clone();
    let actual = NativeSuiteBuilder::new(
        CanonicalLogCodec::new(c.entry),
        c.log,
        permits,
        move |fresh| create(fresh, c, factory_permits.clone()),
    )
    .unwrap()
    .with_transfer_voters();
    let builder = AdaptedBuilder {
        actual,
        plan: FixturePlan::Sequential(TRANSFER),
        completed: Arc::new(AtomicUsize::new(0)),
    };
    let error = Box::pin(
        Suite::<MetaConfig, LogStore, FixtureState, _, SuiteDirectory>::transfer_snapshot(&builder),
    )
    .await
    .unwrap_err();
    assert_eq!(builder.completed.load(Ordering::Acquire), TRANSFER.len());
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "local capture cannot install another owner or applied boundary"
    );
}
fn concrete_future_bytes<A, F: std::future::Future>(_: fn(A) -> F) -> usize {
    std::mem::size_of::<F>()
}
fn concrete_case_bytes<A, B, F: std::future::Future>(_: fn(A, B) -> F) -> usize {
    std::mem::size_of::<F>()
}
fn borrowed_future_bytes<A, F: std::future::Future>(_: &A, _: impl FnOnce(A) -> F) -> usize {
    std::mem::size_of::<F>()
}
/// Measure the actual concrete dispatcher before it is constructed. The
/// existing 16KiB gate is on its real future, not just the boxed handle.
#[inline(never)]
fn boxed_cases<B>(
    builder: AdaptedBuilder<B>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>>
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync + 'static,
{
    let bytes = concrete_future_bytes(run_cases::<B>);
    println!("explicit fixture dispatcher future: {bytes} bytes");
    assert!(
        bytes <= 16 * 1024,
        "all-case dispatcher must retain only bounded boxed case state"
    );
    eprintln!("explicit fixture dispatcher allocation");
    Box::pin(run_cases(builder))
}
/// Construct the original native fixture build outside the upstream case
/// frame; no task, setup change, extra state or alternate implementation.
#[inline(never)]
fn boxed_fixture_build<'a, B>(
    builder: &'a AdaptedBuilder<B>,
) -> std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<(SuiteDirectory, LogStore, FixtureState), StorageError<MetaConfig>>,
            > + 'a,
    >,
>
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync,
{
    let bytes = borrowed_future_bytes(&builder, AdaptedBuilder::<B>::build);
    eprintln!("explicit fixture physical build future: {bytes} bytes");
    Box::pin(builder.build())
}
#[inline(never)]
async fn run_cases<B>(mut builder: AdaptedBuilder<B>)
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync + 'static,
{
    let mut errors = Vec::new();
    let mut encountered = 0usize;
    macro_rules! case {
        ($name:ident,$steps:expr) => {{
            builder.plan = FixturePlan::Sequential($steps);
            builder.completed.store(0, Ordering::Release);
            // Failure to provision the real fixture is itself a failure, but
            // must not prevent later original methods from being attempted.
            println!("explicit fixture begin {}", stringify!($name));
            // Separate the original upstream future's construction from the
            // fixture build and dispatcher stack frames, even in debug builds.
            #[inline(never)]
            fn original<B>(
                logs: LogStore,
                sm: FixtureState,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>>>>
            where
                B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory>
                    + Send
                    + Sync
                    + 'static,
            {
                let bytes =
                    concrete_case_bytes(
                        Suite::<
                            MetaConfig,
                            LogStore,
                            FixtureState,
                            AdaptedBuilder<B>,
                            SuiteDirectory,
                        >::$name,
                    );
                eprintln!(
                    "explicit fixture original {} future: {bytes} bytes",
                    stringify!($name)
                );
                Box::pin(Suite::<
                    MetaConfig,
                    LogStore,
                    FixtureState,
                    AdaptedBuilder<B>,
                    SuiteDirectory,
                >::$name(logs, sm))
            }
            #[inline(never)]
            fn invoke<B>(
                builder: &AdaptedBuilder<B>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + '_>>
            where
                B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory>
                    + Send
                    + Sync
                    + 'static,
            {
                Box::pin(async move {
                    let (guard, logs, sm) = boxed_fixture_build(builder).await.map_err(ioerr)?;
                    eprintln!(
                        "explicit fixture physical build complete {}",
                        stringify!($name)
                    );
                    let result = original::<B>(logs, sm).await;
                    drop(guard);
                    result
                })
            }
            let result = AssertUnwindSafe(invoke(&builder)).catch_unwind().await;
            let passed = matches!(result, Ok(Ok(())))
                && builder.completed.load(Ordering::Acquire) == builder.plan.steps().len();
            encountered += 1;
            println!(
                "explicit fixture case {}: {} ({} exact setup steps)",
                stringify!($name),
                if passed { "ok" } else { "FAILED" },
                builder.completed.load(Ordering::Acquire)
            );
            if !passed {
                errors.push(format!("{}: {:?}", stringify!($name), result));
            }
        }};
    }
    case!(last_membership_in_log_initial, &[]);
    case!(last_membership_in_log, FIRST_1);
    case!(last_membership_in_log_multi_step, &[]);
    case!(get_membership_initial, &[]);
    case!(get_membership_from_log_and_empty_sm, &[]);
    case!(get_membership_from_empty_log_and_sm, FIRST_1);
    case!(get_membership_from_log_le_sm_last_applied, FIRST_1);
    case!(get_membership_from_log_gt_sm_last_applied_1, FIRST_1);
    case!(get_membership_from_log_gt_sm_last_applied_2, FIRST_1);
    case!(get_initial_state_without_init, &[]);
    case!(get_initial_state_membership_from_empty_log_and_sm, FIRST_1);
    case!(
        get_initial_state_membership_from_sm_inlog_is_smaller,
        FIRST_1
    );
    case!(
        get_initial_state_membership_from_log_insm_is_smaller,
        FIRST_1
    );
    case!(get_initial_state_with_state, FIRST_3_1);
    case!(get_initial_state_last_log_gt_sm, FIRST_1);
    case!(get_initial_state_last_log_lt_sm, FIRST_3_3);
    case!(get_initial_state_last_log_lt_sm_past_snapshot, FIRST_1);
    case!(get_initial_state_sm_lt_purged, FIRST_1);
    case!(get_initial_state_inverted_log_order, FIRST_3_1);
    case!(get_initial_state_conflict_at_same_index, FIRST_3_2);
    case!(get_initial_state_log_ids, LOG_IDS);
    case!(get_initial_state_re_apply_committed, FIRST_1_2);
    case!(save_vote, &[]);
    case!(get_log_entries, &[]);
    case!(limited_get_log_entries, &[]);
    case!(leader_bounded_stream, &[]);
    case!(entries_stream, &[]);
    case!(try_get_log_entry, &[]);
    case!(log_reader_reads_new_entries, &[]);
    case!(initial_logs, &[]);
    case!(get_log_state, &[]);
    case!(get_log_id, &[]);
    case!(last_id_in_log, LAST_LOG);
    case!(last_applied_state, LAST_APPLIED);
    case!(purge_logs_upto_0, &[]);
    case!(purge_logs_upto_5, &[]);
    case!(purge_logs_upto_20, &[]);
    case!(delete_logs_after_11, &[]);
    case!(delete_logs_after_5, &[]);
    case!(delete_logs_after_0, &[]);
    case!(delete_logs_after_none, &[]);
    case!(append_to_log, &[]);
    case!(snapshot_meta, &[]);
    case!(snapshot_meta_optional, &[]);
    case!(apply_single, &[]);
    case!(apply_multiple, &[]);
    // Independent actual source/target nodes 1/2 are members of the
    // original fixed upstream [1,2,3] roster, not arbitrary high fixture IDs.
    let c = config();
    let permits = Arc::new(Semaphore::new(2));
    let factory_permits = permits.clone();
    let actual = NativeSuiteBuilder::new(
        CanonicalLogCodec::new(c.entry),
        c.log,
        permits,
        move |fresh| create(fresh, c, factory_permits.clone()),
    )
    .unwrap()
    .with_transfer_voters();
    let builder = AdaptedBuilder {
        actual,
        plan: FixturePlan::Transfer,
        completed: Arc::new(AtomicUsize::new(0)),
    };
    println!("explicit fixture begin transfer_snapshot");
    #[inline(never)]
    fn invoke_transfer<B>(
        builder: &AdaptedBuilder<B>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + '_>>
    where
        B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync,
    {
        let bytes=borrowed_future_bytes(&builder,Suite::<MetaConfig,LogStore,FixtureState,AdaptedBuilder<B>,SuiteDirectory>::transfer_snapshot);
        eprintln!("explicit fixture original transfer_snapshot future: {bytes} bytes");
        Box::pin(Suite::<
            MetaConfig,
            LogStore,
            FixtureState,
            AdaptedBuilder<B>,
            SuiteDirectory,
        >::transfer_snapshot(builder))
    }
    let transfer = AssertUnwindSafe(invoke_transfer(&builder))
        .catch_unwind()
        .await;
    let passed = matches!(transfer, Ok(Ok(())))
        && builder.completed.load(Ordering::Acquire) == TRANSFER.len();
    encountered += 1;
    println!(
        "explicit fixture case transfer_snapshot: {} ({} exact setup steps)",
        if passed { "ok" } else { "FAILED" },
        builder.completed.load(Ordering::Acquire)
    );
    if !passed {
        errors.push(format!("transfer_snapshot: {:?}", transfer));
    }
    assert_eq!(encountered, 47);
    assert!(
        errors.is_empty(),
        "original public Suite methods with explicit fixture setup failures: {errors:?}"
    );
}
