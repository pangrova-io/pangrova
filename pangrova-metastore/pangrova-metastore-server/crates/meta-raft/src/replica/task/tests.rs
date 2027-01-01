//! Actual RaftReplica qualification for V17 S28 TaskWindow transitions.
use crate::codec::MetaConfig;
use crate::replica::{
    execution::tests,
    execution::tests::QualifiedExecutionFixture,
    physical_identity,
    root::recovery::tests::{self as root, QualifiedRootFixture},
    ApplyLimits, RaftReplica, SnapshotRuntimeLimits,
};
use meta_protocol::{
    command::{AnchorReceipt, InstantValue, TypedCommand, TypedResponse},
    execution::owner::{self, ExecutionAction, ExecutionOwnerBudget, ExecutionOwnerOutcome},
    object::{ImmutableObjectRef, ObjectProvider},
    root::directory::EXECUTION_OWNER_SCOPE,
    snapshot::SnapshotLimits,
    state::{self, GroupPlacementIdentity},
    storage::entry::{EntryBody, EntryLimits, PersistedEntry},
    storage::{CodecError, MembershipLimits, PersistedLogId},
    task::window::{
        completion_report_digest, task_window_root_key, TaskWindowAction,
        TaskWindowAttemptTerminal, TaskWindowCommand, TaskWindowCoverage, TaskWindowDrainState,
        TaskWindowIdentity, TaskWindowIntent, TaskWindowInterval, TaskWindowOutcome,
        TaskWindowOwnerFence, TaskWindowRejection, TaskWindowScopeFence, TaskWindowSinkContract,
        TaskWindowState, FEATURE_TASK_WINDOW,
    },
};
use meta_storage::{BatchLimits, Family, GroupDb, GroupDirectory};
use openraft::{
    impls::leader_id_adv::LeaderId, storage::RaftStateMachine, type_config::alias::LogIdOf,
};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::Semaphore;
pub(in crate::replica) mod quality;
mod tenant;
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
const FEATURES: u64 = 1
    | 4
    | 8
    | 32
    | 64
    | 128
    | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
    | meta_protocol::journal::acceptance::FEATURE_QUERY_JOURNAL
    | FEATURE_TASK_WINDOW;

struct Fixture {
    root: PathBuf,
    dir: GroupDirectory,
    placement: GroupPlacementIdentity,
    batch: BatchLimits,
    entry: EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
    crypto: Arc<rustls::crypto::CryptoProvider>,
}
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "meta-task-window-native-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path).unwrap();
        let root = fs::canonicalize(path).unwrap();
        let dir = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 10,
            max_nodes: 20,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        };
        let entry = EntryLimits {
            max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
            max_command_bytes: 4 * 1024 * 1024,
            membership,
            supported_features: FEATURES,
        };
        Self {
            root,
            dir,
            placement: GroupPlacementIdentity {
                cluster_incarnation: b"actual-task-window-native".to_vec(),
                group_id: b"control-group".to_vec(),
                node_id: 1,
                storage_generation: 1,
            },
            batch: BatchLimits::new(
                4096,
                16384,
                entry.max_encoded_entry_bytes().unwrap(),
                128 * 1024 * 1024,
            )
            .unwrap(),
            entry,
            apply: ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: meta_protocol::source::policy::sql_roster_required_scan_bounds()
                    .unwrap()
                    .0,
                scan_bytes: 8 * 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: FEATURES,
                max_manifest_bytes: 8192,
                max_records: 8192,
                max_stream_bytes: tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                max_key_bytes: 16375,
                max_value_bytes: 4 * 1024 * 1024,
            },
            runtime: SnapshotRuntimeLimits {
                stage_records: 16,
                stage_bytes: 8 * 1024 * 1024,
                artifact_files: 32,
                artifact_bytes: 256 * 1024 * 1024,
                max_inactive_records: 16384,
                max_inactive_bytes: 128 * 1024 * 1024,
                gc_records: 16,
                gc_bytes: 8 * 1024 * 1024,
                uniqueness_records: 8192,
                uniqueness_bytes: usize::try_from(tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES)
                    .unwrap(),
            },
            crypto: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        }
    }
    async fn qualified(&self) -> (GroupDb, RaftReplica, QualifiedExecutionFixture) {
        self.qualified_with_receipts(32).await
    }
    async fn qualified_with_receipts(
        &self,
        count: u64,
    ) -> (GroupDb, RaftReplica, QualifiedExecutionFixture) {
        self.qualified_source(count, tests::SourceFixture::Standard)
            .await
    }
    async fn qualified_source(
        &self,
        count: u64,
        source: tests::SourceFixture,
    ) -> (GroupDb, RaftReplica, QualifiedExecutionFixture) {
        let (db, mut sm) = RaftReplica::create_new(
            &self.dir,
            &self.placement,
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(Semaphore::new(2)),
            self.crypto.clone(),
        )
        .await
        .unwrap();
        let initial = root::qualify_initial_root(
            &db,
            &mut sm,
            &self.placement,
            self.entry.membership,
            self.apply,
            self.snapshot,
        )
        .await;
        let execution = tests::qualify_execution_domain_fixture(
            &db,
            &mut sm,
            &self.placement,
            &mut [],
            &mut Vec::new(),
            initial,
            self.entry.membership,
            self.snapshot,
            self.apply,
            &self.crypto,
            count,
            source,
        )
        .await;
        (db, sm, execution)
    }
    async fn reopen(&self) -> (GroupDb, std::io::Result<RaftReplica>) {
        let db = GroupDb::open_existing(
            &self.dir,
            &physical_identity(&self.placement).unwrap(),
            self.batch,
        )
        .unwrap();
        let result = RaftReplica::claim(
            db.clone(),
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(Semaphore::new(2)),
            &self.placement,
            self.crypto.clone(),
        )
        .await;
        (db, result)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn time(root: &QualifiedRootFixture, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: root.base.epoch_second + seconds,
        nano: root.base.nano,
    }
}
fn generation(db: &GroupDb) -> u64 {
    state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}
fn manifest(key: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [41; 32],
        object_key: key.into(),
        version_id: "task-window-v1".into(),
        size_bytes: 64,
        content_sha256: [42; 32],
    }
}
fn task_identity(execution: &str, window: &str) -> TaskWindowIdentity {
    TaskWindowIdentity {
        execution_id: execution.into(),
        window_id: window.as_bytes().to_vec(),
        attempt_number: 1,
    }
}
pub(in crate::replica) fn owner_fence(anchor: &AnchorReceipt) -> TaskWindowOwnerFence {
    TaskWindowOwnerFence {
        execution_id: anchor.execution_id.clone(),
        owner_id: anchor.owner_id.clone(),
        owner_incarnation: anchor.owner_incarnation.clone(),
        fencing_token: anchor.fencing_token,
    }
}
async fn acquire(
    f: &mut QualifiedExecutionFixture,
    db: &GroupDb,
    sm: &RaftReplica,
    name: &str,
) -> AnchorReceipt {
    let command = f.command(
        db,
        format!("acquire-{name}").as_bytes(),
        name,
        ExecutionAction::AcquireFresh {
            lease_millis: 50_000,
        },
        4,
        30,
    );
    let response = drive(f, sm, command).await;
    let TypedResponse::ExecutionOwner(receipt) = response else {
        panic!("actual execution acquisition {response:?}");
    };
    let ExecutionOwnerOutcome::Anchor { anchor, .. } = receipt.outcome else {
        panic!("actual anchor receipt");
    };
    anchor
}
async fn drive(
    execution: &mut QualifiedExecutionFixture,
    sm: &RaftReplica,
    command: TypedCommand,
) -> TypedResponse {
    let next = execution.root.next_index;
    let mut entries = Vec::new();
    let response = root::apply_replicated(&[sm], &mut entries, next, command).await;
    execution.root.next_index = next + 1;
    response
}

async fn submit(
    execution: &mut QualifiedExecutionFixture,
    db: &GroupDb,
    sm: &RaftReplica,
    operation: &[u8],
    identity: TaskWindowIdentity,
    action: TaskWindowAction,
    at: i64,
    deadline: i64,
) -> TypedResponse {
    let next = execution.root.next_index;
    let command = command(execution, db, operation, identity, action, at, deadline);
    let mut entries = Vec::new();
    let response = root::apply_replicated(&[sm], &mut entries, next, command).await;
    execution.root.next_index = next + 1;
    response
}

fn command(
    execution: &QualifiedExecutionFixture,
    db: &GroupDb,
    operation: &[u8],
    identity: TaskWindowIdentity,
    action: TaskWindowAction,
    at: i64,
    deadline: i64,
) -> TypedCommand {
    let intent = TaskWindowIntent {
        operation_id: operation.to_vec(),
        identity,
        owner: execution.coordinator.clone(),
        absolute_deadline: time(&execution.root, deadline),
        action,
    };
    let command = TaskWindowCommand::from_intent(
        &intent,
        execution.route.clone(),
        execution.task_window_certificate,
        execution.task_window_enrollment_revision,
        time(&execution.root, at),
        1,
        Some(tests::empty_evidence(db, EXECUTION_OWNER_SCOPE)),
    )
    .unwrap();
    TypedCommand::TaskWindow(command)
}
fn scope_fence(execution: &QualifiedExecutionFixture) -> TaskWindowScopeFence {
    TaskWindowScopeFence::from_route(&execution.route).unwrap()
}
#[allow(clippy::too_many_arguments)]
pub(in crate::replica) fn open_action(
    execution: &QualifiedExecutionFixture,
    owner: &TaskWindowOwnerFence,
    expected_slots: u32,
    slot_count: u32,
    credits: u64,
    expiry: i64,
) -> TaskWindowAction {
    TaskWindowAction::Open {
        owner_fence: owner.clone(),
        scope_fence: scope_fence(execution),
        reserved_credits: credits,
        slot_count,
        plan_roster_sha256: [1; 32],
        participant_set_sha256: [2; 32],
        roster_manifest: manifest("task-window/roster"),
        expected_slots,
        expires_at: time(&execution.root, expiry),
    }
}
pub(in crate::replica) fn reserve_action(
    owner: &TaskWindowOwnerFence,
    slot: u32,
    sink: TaskWindowSinkContract,
    attempt_id: [u8; 16],
    credits: u64,
) -> TaskWindowAction {
    TaskWindowAction::Reserve {
        owner_fence: owner.clone(),
        slot_index: slot,
        task_id: format!("task-{slot}"),
        sink,
        roster_entry_sha256: [3 + slot as u8; 32],
        credit_cost: credits,
        attempt_id,
    }
}
fn dispatch_action(
    owner: &TaskWindowOwnerFence,
    slot: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
) -> TaskWindowAction {
    TaskWindowAction::Dispatch {
        owner_fence: owner.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        worker: None,
        worker_incarnation_sha256: [30 + slot as u8; 32],
        task_id: format!("task-{slot}"),
        plan_roster_sha256: [1; 32],
        request_checksum: request(slot),
    }
}
fn request(slot: u32) -> [u8; 32] {
    [20 + slot as u8; 32]
}
#[allow(clippy::too_many_arguments)]
fn complete_action(
    identity: &TaskWindowIdentity,
    owner: &TaskWindowOwnerFence,
    slot: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
    outcome: TaskWindowOutcome,
    coverage: Vec<TaskWindowInterval>,
    drain: TaskWindowDrainState,
    winning: Option<u32>,
    output: Option<ImmutableObjectRef>,
) -> TaskWindowAction {
    let bits = TaskWindowCoverage::from_intervals(&coverage).unwrap();
    let terminal = TaskWindowAttemptTerminal {
        outcome,
        drain_state: drain,
        winning_attempt_number: winning,
        coverage: bits,
        output_manifest: output.clone(),
        report_sha256: [55; 32],
        native_fragment_sha256: None,
    };
    let report = completion_report_digest(
        identity,
        slot,
        attempt_number,
        attempt_id,
        request(slot),
        &format!("task-{slot}"),
        &terminal,
    )
    .unwrap();
    TaskWindowAction::Complete {
        owner_fence: owner.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        request_checksum: request(slot),
        outcome,
        coverage,
        drain_state: drain,
        winning_attempt_number: winning,
        output_manifest: output,
        report_sha256: report,
        original_materialization_report: None,
        original_paimon_mutation_report: None,
    }
}
fn interval(start: u32, end: u32) -> Vec<TaskWindowInterval> {
    vec![TaskWindowInterval { start, end }]
}
fn root_from_db(
    db: &GroupDb,
    identity: &TaskWindowIdentity,
) -> meta_protocol::task::window::TaskWindowRoot {
    let g = generation(db);
    let key = task_window_root_key(g, identity).unwrap();
    let raw = db.read(Family::State, &key).unwrap().unwrap();
    meta_protocol::task::window::TaskWindowRoot::decode(&raw)
        .unwrap()
        .1
}
fn budget_from_db(db: &GroupDb) -> ExecutionOwnerBudget {
    let g = generation(db);
    let key = owner::budget_key(g).unwrap();
    let raw = db.read(Family::State, &key).unwrap().unwrap();
    ExecutionOwnerBudget::decode(&raw).unwrap().1
}
fn receipt(response: TypedResponse) -> meta_protocol::task::window::TaskWindowReceipt {
    match response {
        TypedResponse::TaskWindow(receipt) => receipt,
        other => panic!("expected committed TaskWindow receipt, got {other:?}"),
    }
}
fn rejected(response: TypedResponse) -> TaskWindowRejection {
    match response {
        TypedResponse::TaskWindowRejected { reason, .. } => reason,
        other => panic!("expected TaskWindow rejection, got {other:?}"),
    }
}
async fn open_window(
    f: &mut QualifiedExecutionFixture,
    db: &GroupDb,
    sm: &RaftReplica,
    owner: &TaskWindowOwnerFence,
    execution: &str,
    window: &str,
    expected_slots: u32,
    slot_count: u32,
    credits: u64,
    expiry: i64,
    at: i64,
) -> TaskWindowIdentity {
    let identity = task_identity(execution, window);
    let action = open_action(f, owner, expected_slots, slot_count, credits, expiry);
    let response = drive(
        f,
        sm,
        command(
            f,
            db,
            format!("open-{window}").as_bytes(),
            identity.clone(),
            action,
            at,
            100,
        ),
    )
    .await;
    let receipt = receipt(response);
    assert_eq!(receipt.state, TaskWindowState::Open);
    identity
}

#[tokio::test]
async fn issue_dispatch_out_of_order_completion_duplicate_conflict_frontier_and_budget() {
    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-a").await;
    let owner = owner_fence(&anchor);
    let identity = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-a",
        "window-a",
        4,
        4,
        8,
        50,
        5,
    )
    .await;
    let budget = budget_from_db(&db);
    assert_eq!(
        (
            budget.task_windows,
            budget.task_window_slots,
            budget.task_window_credits
        ),
        (1, 4, 8)
    );

    // Reserve four slots out of order, then duplicate reservation is rejected.
    for slot in [2u32, 0, 3, 1] {
        let response = submit(
            &mut execution,
            &db,
            &sm,
            format!("reserve-{slot}").as_bytes(),
            identity.clone(),
            reserve_action(
                &owner,
                slot,
                TaskWindowSinkContract::ExternalWrites,
                [10 + slot as u8; 16],
                1,
            ),
            6,
            100,
        )
        .await;
        assert_eq!(
            receipt(response).outcome,
            meta_protocol::task::window::TaskWindowReceiptOutcome::Reserved {
                owner_fence: owner.clone(),
                slot_index: slot,
                task_id: format!("task-{slot}"),
                sink: TaskWindowSinkContract::ExternalWrites,
                attempt_number: 1,
                attempt_id: [10 + slot as u8; 16],
                roster_entry_sha256: [3 + slot as u8; 32],
                credit_cost: 1,
            }
        );
    }
    let duplicate = submit(
        &mut execution,
        &db,
        &sm,
        b"reserve-dup",
        identity.clone(),
        reserve_action(
            &owner,
            2,
            TaskWindowSinkContract::ExternalWrites,
            [99; 16],
            1,
        ),
        7,
        100,
    )
    .await;
    assert_eq!(rejected(duplicate), TaskWindowRejection::Conflict);

    // Dispatch exact attempt/worker/request binding; wrong binding is rejected.
    for slot in [2u32, 0, 3, 1] {
        let wrong_worker = submit(
            &mut execution,
            &db,
            &sm,
            format!("dispatch-wrong-{slot}").as_bytes(),
            identity.clone(),
            TaskWindowAction::Dispatch {
                owner_fence: owner.clone(),
                slot_index: slot,
                attempt_number: 1,
                attempt_id: [10 + slot as u8; 16],
                worker: None,
                worker_incarnation_sha256: [30 + slot as u8; 32],
                task_id: format!("task-{slot}"),
                plan_roster_sha256: [9; 32],
                request_checksum: request(slot),
            },
            8,
            100,
        )
        .await;
        assert_eq!(rejected(wrong_worker), TaskWindowRejection::Conflict);
    }
    let mut dispatch_at = 9;
    for slot in [2u32, 0, 3, 1] {
        let response = submit(
            &mut execution,
            &db,
            &sm,
            format!("dispatch-{slot}").as_bytes(),
            identity.clone(),
            dispatch_action(&owner, slot, 1, [10 + slot as u8; 16]),
            dispatch_at,
            100,
        )
        .await;
        assert!(
            matches!(receipt(response).outcome, meta_protocol::task::window::TaskWindowReceiptOutcome::Dispatched { slot_index, .. } if slot_index == slot)
        );
        dispatch_at += 1;
    }

    // Complete slot 2 first: coverage max index is 2 but frontier stays 0.
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-2",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            2,
            1,
            [12; 16],
            TaskWindowOutcome::Finished,
            interval(2, 2),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-2")),
        ),
        13,
        100,
    )
    .await;
    let first = receipt(response);
    assert_eq!(first.state, TaskWindowState::Open);
    assert_eq!(first.confirmed_frontier, 0);
    assert!(!first.released);
    assert_eq!(root_from_db(&db, &identity).confirmed_frontier, 0);

    // Duplicate new operation and conflicting coverage are rejected, not overwritten.
    let duplicate = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-2-dup",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            2,
            1,
            [12; 16],
            TaskWindowOutcome::Finished,
            interval(2, 2),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-2")),
        ),
        14,
        100,
    )
    .await;
    let duplicate_reason = rejected(duplicate);
    assert!(
        matches!(
            duplicate_reason,
            TaskWindowRejection::Conflict | TaskWindowRejection::StaleAttempt
        ),
        "{duplicate_reason:?}"
    );
    let overlap = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-0-overlap",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            0,
            1,
            [10; 16],
            TaskWindowOutcome::Finished,
            interval(0, 2),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-0")),
        ),
        15,
        100,
    )
    .await;
    let overlap_reason = rejected(overlap);
    assert_eq!(overlap_reason, TaskWindowRejection::Conflict);

    // Complete slots 0 and 3 out of order: frontier advances strictly to 1.
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-0",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            0,
            1,
            [10; 16],
            TaskWindowOutcome::Finished,
            interval(0, 0),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-0")),
        ),
        16,
        100,
    )
    .await;
    assert_eq!(receipt(response).confirmed_frontier, 1);
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-3",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            3,
            1,
            [13; 16],
            TaskWindowOutcome::Finished,
            interval(3, 3),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-3")),
        ),
        17,
        100,
    )
    .await;
    let gap = receipt(response);
    assert_eq!(gap.state, TaskWindowState::Open);
    assert_eq!(gap.confirmed_frontier, 1);
    assert_eq!(gap.coverage.bits.count_ones(), 3);

    // Exact replay returns the original receipt without re-entering I/O.
    let replay = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-3",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            3,
            1,
            [13; 16],
            TaskWindowOutcome::Finished,
            interval(3, 3),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-3")),
        ),
        18,
        100,
    )
    .await;
    assert_eq!(receipt(replay), gap);

    // Final contiguous slot 1 closes the whole roster and releases only after drain custody.
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-1",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            1,
            1,
            [11; 16],
            TaskWindowOutcome::Finished,
            interval(1, 1),
            TaskWindowDrainState::Drained,
            Some(1),
            Some(manifest("task-window/output-1")),
        ),
        19,
        100,
    )
    .await;
    let complete = receipt(response);
    assert_eq!(complete.state, TaskWindowState::Complete);
    assert_eq!(complete.confirmed_frontier, 4);
    assert!(complete.released);
    assert_eq!(complete.credits_used, 0);
    assert_eq!(complete.slots_reserved, 4);
    let budget = budget_from_db(&db);
    assert_eq!(
        (
            budget.task_windows,
            budget.task_window_slots,
            budget.task_window_credits
        ),
        (0, 0, 0)
    );
    assert!(budget.bytes > 0);
    assert_eq!(budget.released_task_records, 5);
    assert!(tenant::ready(&db, &execution, "execution-a", 20));
}

#[tokio::test]
async fn retained_rows_and_unmaterialized_slots_share_the_committed_record_limit() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified_with_receipts(160).await;
    let owner = owner_fence(&acquire(&mut f, &db, &sm, "row-limit").await);
    // The policy reserves 116 rows. Five are held by the execution and its
    // protection. Each cancelled window retains one root and one actual slot.
    assert_eq!(budget_from_db(&db).future_records().unwrap(), 116);
    for index in 0..49 {
        let window = format!("window-{index}");
        let slots = match index {
            47 => 15,
            48 => 14,
            _ => 1,
        };
        let id = open_window(
            &mut f,
            &db,
            &sm,
            &owner,
            "row-limit",
            &window,
            1,
            slots,
            1,
            50,
            5,
        )
        .await;
        if index == 47 {
            // 5 + 94 retained + 16 reserved = 115. There is active quota
            // for one more root and slot, but only one physical row left.
            let budget = budget_from_db(&db);
            assert_eq!((budget.task_windows, budget.task_window_slots), (1, 15));
            let extra = task_identity("row-limit", "overflow");
            let action = open_action(&f, &owner, 1, 1, 1, 50);
            let denied = submit(&mut f, &db, &sm, b"overflow", extra.clone(), action, 5, 100).await;
            assert_eq!(rejected(denied), TaskWindowRejection::Capacity);
            assert_eq!(budget_from_db(&db), budget);
            let key = task_window_root_key(generation(&db), &extra).unwrap();
            assert!(db.read(Family::State, &key).unwrap().is_none());
            sm.qualification_records().await.unwrap();
        } else if index == 48 {
            // Window 47 returned its 14 unused reservations. We are now at
            // 5 + 96 + 15 = 116. A new owner cannot take the final slot.
            let budget = budget_from_db(&db);
            assert_eq!(budget.released_task_records, 96);
            let denied = f
                .operation(
                    &db,
                    &sm,
                    b"new-owner",
                    "other-execution",
                    ExecutionAction::AcquireFresh {
                        lease_millis: 50_000,
                    },
                    5,
                    100,
                )
                .await;
            assert!(
                matches!(
                    denied,
                    TypedResponse::ExecutionOwnerRejected {
                        reason: owner::ExecutionOwnerRejection::Capacity,
                        ..
                    }
                ),
                "{denied:?}"
            );
            assert_eq!(budget_from_db(&db), budget);
        }
        let attempt = [index + 1; 16];
        let reserve = reserve_action(
            &owner,
            0,
            TaskWindowSinkContract::ExternalWrites,
            attempt,
            1,
        );
        receipt(
            submit(
                &mut f,
                &db,
                &sm,
                format!("reserve-{index}").as_bytes(),
                id.clone(),
                reserve,
                5,
                100,
            )
            .await,
        );
        let cancel = TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: attempt,
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        };
        let closed = receipt(
            submit(
                &mut f,
                &db,
                &sm,
                format!("cancel-{index}").as_bytes(),
                id,
                cancel,
                5,
                100,
            )
            .await,
        );
        assert!(closed.released);
        assert_eq!(
            budget_from_db(&db).released_task_records,
            2 * u64::from(index + 1)
        );
    }
    assert!(root_from_db(&db, &task_identity("row-limit", "window-0")).released);
    sm.qualification_records().await.unwrap();
}

#[tokio::test]
async fn no_release_before_drain_cancel_binding_and_cancel_window() {
    use meta_protocol::{snapshot::SnapshotFamily, task::window::task_window_slot_key};

    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-b").await;
    let owner = owner_fence(&anchor);
    let identity = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-b",
        "window-b",
        1,
        1,
        2,
        50,
        5,
    )
    .await;
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"reserve-0",
            identity.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::ExternalWrites,
                [21; 16],
                1,
            ),
            6,
            100,
        )
        .await,
    );
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"dispatch-0",
            identity.clone(),
            dispatch_action(&owner, 0, 1, [21; 16]),
            7,
            100,
        )
        .await,
    );
    // Cancel without proven drain is rejected and never implies terminal/cancel.
    let denied = submit(
        &mut execution,
        &db,
        &sm,
        b"cancel-undrained",
        identity.clone(),
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [21; 16],
            request_checksum: request(0),
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
        8,
        100,
    )
    .await;
    assert_eq!(rejected(denied), TaskWindowRejection::DrainUnproven);
    assert_eq!(budget_from_db(&db).task_window_credits, 2);
    // Completion reports explicit drain state. Draining keeps custody held.
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-draining",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            0,
            1,
            [21; 16],
            TaskWindowOutcome::Finished,
            interval(0, 0),
            TaskWindowDrainState::Draining,
            Some(1),
            Some(manifest("task-window/output-b")),
        ),
        9,
        100,
    )
    .await;
    let draining = receipt(response);
    assert_eq!(draining.state, TaskWindowState::Complete);
    assert!(!draining.released);
    assert_eq!(draining.credits_used, 1);
    assert_eq!(budget_from_db(&db).task_window_credits, 2);
    assert_eq!(budget_from_db(&db).released_task_records, 0);
    // Only a later proven-drain settlement releases the held envelope.
    let settled = submit(
        &mut execution,
        &db,
        &sm,
        b"cancel-settle",
        identity.clone(),
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [21; 16],
            request_checksum: request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([77; 32]),
        },
        10,
        100,
    )
    .await;
    let settled = receipt(settled);
    assert!(settled.released);
    assert_eq!(budget_from_db(&db).task_window_credits, 0);
    assert_eq!(budget_from_db(&db).released_task_records, 2);
    // Releasing quota retains the window's root and terminal slot. Compare
    // their original bytes against both the released-only and mixed snapshots.
    let g = generation(&db);
    let prefix = state::generation_prefix(g).unwrap();
    let physical_rows = |id: &TaskWindowIdentity| {
        [
            task_window_root_key(g, id).unwrap(),
            task_window_slot_key(g, id, 0).unwrap(),
        ]
        .map(|key| {
            let relative = key.strip_prefix(prefix.as_slice()).unwrap().to_vec();
            (
                SnapshotFamily::State,
                relative,
                db.read(Family::State, &key).unwrap().unwrap(),
            )
        })
    };
    let released_rows = physical_rows(&identity);
    let released_only = sm.qualification_records().await.unwrap();
    assert!(released_rows.iter().all(|row| released_only.contains(row)));
    // Wrong exact request binding is always rejected.
    let wrong_request = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-wrong-request",
        identity.clone(),
        TaskWindowAction::Complete {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [21; 16],
            request_checksum: [99; 32],
            outcome: TaskWindowOutcome::Finished,
            coverage: interval(0, 0),
            drain_state: TaskWindowDrainState::Drained,
            winning_attempt_number: Some(1),
            output_manifest: Some(manifest("task-window/output-b")),
            report_sha256: [55; 32],
            original_materialization_report: None,
        original_paimon_mutation_report: None,
        },
        11,
        100,
    )
    .await;
    assert_eq!(rejected(wrong_request), TaskWindowRejection::WindowClosed);

    // A second window proves window cancellation with drain and expiry never releases.
    let identity2 = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-b",
        "window-c",
        1,
        1,
        2,
        30,
        12,
    )
    .await;
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"reserve-c",
            identity2.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::ExternalWrites,
                [22; 16],
                1,
            ),
            13,
            100,
        )
        .await,
    );
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"dispatch-c",
            identity2.clone(),
            dispatch_action(&owner, 0, 1, [22; 16]),
            14,
            100,
        )
        .await,
    );
    // Past window expiry, new dispatch-like work is refused, but no TTL release happens.
    let expired_reserve = submit(
        &mut execution,
        &db,
        &sm,
        b"reserve-c-expired",
        identity2.clone(),
        reserve_action(
            &owner,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [23; 16],
            1,
        ),
        31,
        100,
    )
    .await;
    assert_eq!(rejected(expired_reserve), TaskWindowRejection::Expired);
    assert!(!root_from_db(&db, &identity2).released);
    assert_eq!(budget_from_db(&db).task_windows, 1);
    let mixed = sm.qualification_records().await.unwrap();
    assert!(released_rows
        .iter()
        .chain(&physical_rows(&identity2))
        .all(|row| mixed.contains(row)));
    let cancelled = submit(
        &mut execution,
        &db,
        &sm,
        b"cancel-c",
        identity2.clone(),
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [22; 16],
            request_checksum: request(0),
            cancel_window: true,
            proven_drain: true,
            drain_proof_sha256: Some([78; 32]),
        },
        32,
        100,
    )
    .await;
    let cancelled = receipt(cancelled);
    assert_eq!(cancelled.state, TaskWindowState::Cancelled);
    assert!(cancelled.released);
    assert_eq!(budget_from_db(&db).task_windows, 0);
    assert_eq!(budget_from_db(&db).released_task_records, 4);

    // Both forged budgets are individually valid. Only the snapshot's
    // selected roots and exact slot ranges prove the true retained count.
    let rows = sm.qualification_records().await.unwrap();
    let key = owner::budget_key(g).unwrap();
    let original = db.read(Family::State, &key).unwrap().unwrap();
    let (revision, budget) = ExecutionOwnerBudget::decode(&original).unwrap();
    let replace = |value: &[u8]| {
        let mut batch = meta_storage::AtomicBatch::new(fixture.batch);
        batch.put(Family::State, &key, value).unwrap();
        assert_eq!(
            db.commit(batch).unwrap(),
            meta_storage::CommitOutcome::Applied
        );
    };
    for released_task_records in [2, 6] {
        let wrong = ExecutionOwnerBudget {
            released_task_records,
            ..budget
        };
        replace(&wrong.encode(revision).unwrap());
        assert!(sm
            .qualification_records()
            .await
            .unwrap_err()
            .to_string()
            .contains("released task row count differs from committed budget"));
    }
    replace(&original);
    assert_eq!(sm.qualification_records().await.unwrap(), rows);
}

#[tokio::test]
async fn ready_coordinator_cannot_issue_against_another_process_anchor() {
    for replace_process in [false, true] {
        let fixture = Fixture::new();
        let (db, sm, mut execution) = fixture.qualified().await;
        let anchor = acquire(&mut execution, &db, &sm, "execution-owner").await;
        let owner = owner_fence(&anchor);
        let id = open_window(
            &mut execution,
            &db,
            &sm,
            &owner,
            &owner.execution_id,
            "original",
            1,
            1,
            2,
            50,
            4,
        )
        .await;
        let original = root_from_db(&db, &id);
        // Vary only one part of the identity at a time. The new process
        // obtains its own enrollment, current registry fence and Ready proof.
        let mut other = execution.coordinator.identity.clone();
        let expected = if replace_process {
            // Retire the live member before replacing it. Its outstanding execution
            // and task window remain bound to the original process.
            use meta_protocol::coordinator::{
                CoordinatorLifecycle, CoordinatorMembershipAction as Action,
                CoordinatorMembershipCommand, CoordinatorMembershipIntent,
                COORDINATOR_REGISTRY_SCOPE,
            };
            let route = execution
                .root
                .active_scopes
                .iter()
                .find(|route| route.scope_id == COORDINATOR_REGISTRY_SCOPE)
                .unwrap()
                .clone();
            let expected = execution.coordinator.clone();
            for (action, lifecycle, op) in [
                (
                    Action::BeginDrain {
                        expected: expected.clone(),
                    },
                    CoordinatorLifecycle::Draining,
                    "task-owner-drain",
                ),
                (
                    Action::Retire { expected },
                    CoordinatorLifecycle::Retired,
                    "task-owner-retire",
                ),
            ] {
                let cmd = CoordinatorMembershipCommand::from_intent(
                    &CoordinatorMembershipIntent {
                        operation_id: op.as_bytes().to_vec(),
                        certificate_sha256: execution.certificate,
                        enrollment_revision: execution.enrollment_revision,
                        absolute_deadline: time(&execution.root, 200),
                        action,
                    },
                    route.clone(),
                    time(&execution.root, 4),
                    1,
                    Some(tests::empty_evidence(&db, COORDINATOR_REGISTRY_SCOPE)),
                )
                .unwrap();
                let response = drive(
                    &mut execution,
                    &sm,
                    TypedCommand::CoordinatorMembership(cmd),
                )
                .await;
                assert!(matches!(response, TypedResponse::CoordinatorMembership(r)
                    if r.lifecycle == lifecycle && r.fence == execution.coordinator));
            }
            assert_eq!(root_from_db(&db, &id), original);
            other.incarnation = "replacement-incarnation".into();
            Some(execution.coordinator)
        } else {
            other.coordinator_id = "other-coordinator".into();
            None
        };
        let mut caller = tests::qualify_execution_coordinator(
            &db,
            &sm,
            &[],
            &mut Vec::new(),
            execution.root,
            fixture.apply,
            other,
            [23; 32],
            expected,
            "-other",
            &["lake"],
        )
        .await;
        let proposed = task_identity(&owner.execution_id, "another");
        let action = open_action(&caller, &owner, 1, 1, 2, 50);
        let response = submit(
            &mut caller,
            &db,
            &sm,
            b"foreign-open",
            proposed.clone(),
            action,
            5,
            100,
        )
        .await;
        assert_eq!(rejected(response), TaskWindowRejection::StaleOwnerFence);
        let response = submit(
            &mut caller,
            &db,
            &sm,
            b"foreign-reserve",
            id.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::ExternalWrites,
                [31; 16],
                1,
            ),
            6,
            100,
        )
        .await;
        assert_eq!(rejected(response), TaskWindowRejection::StaleOwnerFence);
        let close = TaskWindowAction::CloseEmpty {
            owner_fence: owner.clone(),
            opened_revision: original.opened_revision,
        };
        let response = submit(
            &mut caller,
            &db,
            &sm,
            b"foreign-close",
            id.clone(),
            close,
            6,
            100,
        )
        .await;
        assert_eq!(rejected(response), TaskWindowRejection::StaleOwnerFence);
        assert_eq!(root_from_db(&db, &id), original);
        let key = task_window_root_key(generation(&db), &proposed).unwrap();
        assert!(db.read(Family::State, &key).unwrap().is_none());
        assert_eq!(budget_from_db(&db).task_windows, 1);
    }
}

#[tokio::test]
async fn unacquired_execution_rejects_new_windows_but_lost_primary_is_corruption() {
    use meta_storage::{AtomicBatch, CommitOutcome};

    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let id = task_identity("not-yet-acquired", "window");
    let proposed = TaskWindowOwnerFence {
        execution_id: id.execution_id.clone(),
        owner_id: execution.coordinator.identity.coordinator_id.clone(),
        owner_incarnation: execution.coordinator.identity.incarnation.clone(),
        fencing_token: 1,
    };
    let action = open_action(&execution, &proposed, 1, 1, 2, 50);
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"before-acquire",
        id.clone(),
        action,
        4,
        100,
    )
    .await;
    assert_eq!(rejected(response), TaskWindowRejection::StaleOwnerFence);
    assert_eq!(budget_from_db(&db).task_windows, 0);
    let owner = owner_fence(&acquire(&mut execution, &db, &sm, &id.execution_id).await);
    let action = open_action(&execution, &owner, 1, 1, 2, 50);
    let open = command(
        &execution,
        &db,
        b"after-acquire",
        id.clone(),
        action.clone(),
        5,
        100,
    );
    let original = receipt(drive(&mut execution, &sm, open.clone()).await);
    assert_eq!(receipt(drive(&mut execution, &sm, open).await), original);

    // Stage directly against the damaged view. A new operation must surface
    // the physical error and cannot treat the existing window as unacquired.
    let new = command(&execution, &db, b"new-open", id.clone(), action, 6, 100);
    let g = generation(&db);
    let key = state::authoritative_anchor_key(g, &id.execution_id).unwrap();
    let mut batch = AtomicBatch::new(fixture.batch);
    batch.delete(Family::State, &key).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let log = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let next = execution.root.next_index;
    let entry = meta_protocol::storage::entry::PersistedEntry {
        log_id: log(next),
        body: meta_protocol::storage::entry::EntryBody::Normal(new),
    };
    let context = meta_state_machine::PlanContext {
        batch: fixture.batch,
        provider: Some(&fixture.crypto),
        placement: None,
        snapshot: None,
    };
    let error = match meta_state_machine::plan(
        meta_state_machine::ApplyInput::Entry(&entry),
        &db.read_view().unwrap(),
        &context,
    ) {
        Ok(_) => panic!("missing execution anchor must fail committed planning"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("task window execution anchor missing"));
}

#[tokio::test]
async fn stale_owner_scope_incarnation_budget_exhaustion_and_replacement_matrix() {
    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-c").await;
    let owner = owner_fence(&anchor);
    // Wrong scope fence is rejected on open without mutating state.
    let identity = task_identity("execution-c", "window-d");
    let mut wrong_scope = open_action(&execution, &owner, 2, 2, 4, 50);
    if let TaskWindowAction::Open { scope_fence, .. } = &mut wrong_scope {
        scope_fence.authority_epoch += 1;
    }
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"open-wrong-scope",
        identity.clone(),
        wrong_scope,
        5,
        100,
    )
    .await;
    assert_eq!(rejected(response), TaskWindowRejection::StaleScopeFence);
    // Wrong owner fence token/incarnation are rejected, not overwritten.
    let mut wrong_token = open_action(&execution, &owner, 2, 2, 4, 50);
    if let TaskWindowAction::Open { owner_fence, .. } = &mut wrong_token {
        owner_fence.fencing_token += 1;
    }
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"open-wrong-token",
        identity.clone(),
        wrong_token,
        6,
        100,
    )
    .await;
    assert_eq!(rejected(response), TaskWindowRejection::StaleOwnerFence);
    let mut wrong_inc = open_action(&execution, &owner, 2, 2, 4, 50);
    if let TaskWindowAction::Open { owner_fence, .. } = &mut wrong_inc {
        owner_fence.owner_incarnation = "wrong-inc".into();
    }
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"open-wrong-inc",
        identity.clone(),
        wrong_inc,
        7,
        100,
    )
    .await;
    assert_eq!(rejected(response), TaskWindowRejection::StaleOwnerFence);
    // Wrong Coordinator fence does not authorize an ordinary effect.
    let wrong_coordinator = command(
        &execution,
        &db,
        b"open-wrong-coord",
        identity.clone(),
        open_action(&execution, &owner, 2, 2, 4, 50),
        8,
        100,
    );
    let TypedCommand::TaskWindow(mut wrong_command) = wrong_coordinator else {
        panic!()
    };
    let mut canonical = TaskWindowIntent::decode_body(&wrong_command.canonical_intent).unwrap();
    canonical.owner.generation += 1;
    wrong_command.canonical_intent = canonical.encode_body().unwrap();
    wrong_command.intent_sha256 = canonical.digest().unwrap();
    let response = drive(&mut execution, &sm, TypedCommand::TaskWindow(wrong_command)).await;
    assert!(matches!(
        rejected(response),
        TaskWindowRejection::PermissionDenied | TaskWindowRejection::StaleRoute
    ));

    // Quota reserved credits cap internal reservations.
    let identity = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-c",
        "window-e",
        2,
        2,
        1,
        50,
        9,
    )
    .await;
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"reserve-e0",
            identity.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::ExternalWrites,
                [31; 16],
                1,
            ),
            10,
            100,
        )
        .await,
    );
    let over = submit(
        &mut execution,
        &db,
        &sm,
        b"reserve-e1",
        identity.clone(),
        reserve_action(
            &owner,
            1,
            TaskWindowSinkContract::ExternalWrites,
            [32; 16],
            1,
        ),
        11,
        100,
    )
    .await;
    assert_eq!(rejected(over), TaskWindowRejection::Capacity);

    // Replacement of never-dispatched attempt is allowed with explicit supersession.
    let replaced = submit(
        &mut execution,
        &db,
        &sm,
        b"replace-e0",
        identity.clone(),
        TaskWindowAction::Replace {
            owner_fence: owner.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [31; 16],
            new_attempt_number: 2,
            new_attempt_id: [33; 16],
            credit_cost: 1,
        },
        12,
        100,
    )
    .await;
    assert!(matches!(
        receipt(replaced).outcome,
        meta_protocol::task::window::TaskWindowReceiptOutcome::Replaced {
            new_attempt_number: 2,
            ..
        }
    ));
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"dispatch-e0",
            identity.clone(),
            dispatch_action(&owner, 0, 2, [33; 16]),
            13,
            100,
        )
        .await,
    );
    // Blind retry of a dispatched external-write DML attempt is rejected.
    let blind = submit(
        &mut execution,
        &db,
        &sm,
        b"replace-e0-blind",
        identity.clone(),
        TaskWindowAction::Replace {
            owner_fence: owner.clone(),
            slot_index: 0,
            superseded_attempt_number: 2,
            superseded_attempt_id: [33; 16],
            new_attempt_number: 3,
            new_attempt_id: [34; 16],
            credit_cost: 1,
        },
        14,
        100,
    )
    .await;
    assert_eq!(rejected(blind), TaskWindowRejection::Conflict);

    // Unknown external write stays UNKNOWN and blocks replacement/cancel/completion.
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-e0-unknown",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            0,
            2,
            [33; 16],
            TaskWindowOutcome::Unknown,
            vec![],
            TaskWindowDrainState::Drained,
            None,
            None,
        ),
        15,
        100,
    )
    .await;
    let unknown = receipt(response);
    assert_eq!(unknown.state, TaskWindowState::Open);
    assert_eq!(unknown.coverage.bits, 0);
    for (label, action) in [
        (
            "replace-unknown",
            TaskWindowAction::Replace {
                owner_fence: owner.clone(),
                slot_index: 0,
                superseded_attempt_number: 2,
                superseded_attempt_id: [33; 16],
                new_attempt_number: 3,
                new_attempt_id: [34; 16],
                credit_cost: 1,
            },
        ),
        (
            "complete-unknown-again",
            complete_action(
                &identity,
                &owner,
                0,
                2,
                [33; 16],
                TaskWindowOutcome::Finished,
                interval(0, 0),
                TaskWindowDrainState::Drained,
                Some(2),
                Some(manifest("task-window/output-e")),
            ),
        ),
        (
            "cancel-unknown",
            TaskWindowAction::Cancel {
                owner_fence: owner.clone(),
                slot_index: 0,
                attempt_number: 2,
                attempt_id: [33; 16],
                request_checksum: request(0),
                cancel_window: true,
                proven_drain: true,
                drain_proof_sha256: Some([79; 32]),
            },
        ),
    ] {
        let response = submit(
            &mut execution,
            &db,
            &sm,
            label.as_bytes(),
            identity.clone(),
            action,
            16,
            100,
        )
        .await;
        assert_eq!(
            rejected(response),
            TaskWindowRejection::UnknownOutcome,
            "{label}"
        );
    }
    assert!(!root_from_db(&db, &identity).released);

    // Pure idempotent dispatched replacement is allowed with a new attempt id.
    let pure = task_identity("execution-c", "window-pure");
    window_pure(&mut execution, &db, &sm, &owner, &pure).await;

    // Execution budget window capacity exhaustion.
    let full = task_identity("execution-c", "window-full");
    let action = open_action(&execution, &owner, 4, 16, 256, 50);
    let response = submit(
        &mut execution,
        &db,
        &sm,
        b"open-full",
        full.clone(),
        action,
        21,
        100,
    )
    .await;
    // Max credits exhausted by prior windows (e-window reserved 1, pure reserved 2) leaves 253.
    assert_eq!(rejected(response), TaskWindowRejection::Capacity);
}

#[tokio::test]
async fn proven_drain_cancels_a_superseded_dispatched_attempt_and_releases_its_credit() {
    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-superseded-drain").await;
    let owner = owner_fence(&anchor);
    let identity = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-superseded-drain",
        "window-drain",
        1,
        1,
        2,
        50,
        5,
    )
    .await;
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"reserve-drain",
            identity.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::PureIdempotent,
                [61; 16],
                1,
            ),
            6,
            100,
        )
        .await,
    );
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"dispatch-drain-1",
            identity.clone(),
            dispatch_action(&owner, 0, 1, [61; 16]),
            7,
            100,
        )
        .await,
    );
    let replaced = submit(
        &mut execution,
        &db,
        &sm,
        b"replace-drain",
        identity.clone(),
        TaskWindowAction::Replace {
            owner_fence: owner.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [61; 16],
            new_attempt_number: 2,
            new_attempt_id: [62; 16],
            credit_cost: 1,
        },
        8,
        100,
    )
    .await;
    assert!(matches!(
        receipt(replaced).outcome,
        meta_protocol::task::window::TaskWindowReceiptOutcome::Replaced {
            new_attempt_number: 2,
            ..
        }
    ));
    assert_eq!(root_from_db(&db, &identity).credits_used, 2);
    // The superseded dispatched attempt still holds one credit until exact
    // proven drain custody, never after an unproven cancellation.
    let unproven = submit(
        &mut execution,
        &db,
        &sm,
        b"cancel-drain-unproven",
        identity.clone(),
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [61; 16],
            request_checksum: request(0),
            cancel_window: false,
            proven_drain: false,
            drain_proof_sha256: None,
        },
        9,
        100,
    )
    .await;
    assert_eq!(rejected(unproven), TaskWindowRejection::DrainUnproven);
    assert_eq!(root_from_db(&db, &identity).credits_used, 2);
    let drained = submit(
        &mut execution,
        &db,
        &sm,
        b"cancel-drain-proven",
        identity.clone(),
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [61; 16],
            request_checksum: request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([81; 32]),
        },
        10,
        100,
    )
    .await;
    let drained_receipt = receipt(drained);
    assert_eq!(drained_receipt.state, TaskWindowState::Open);
    assert_eq!(drained_receipt.credits_used, 1);
    assert_eq!(drained_receipt.slots_reserved, 1);
    assert!(matches!(
        drained_receipt.outcome,
        meta_protocol::task::window::TaskWindowReceiptOutcome::Cancelled {
            cancel_window: false,
            proven_drain: true,
            ..
        }
    ));
    let root = root_from_db(&db, &identity);
    assert_eq!(root.credits_used, 1);
    assert_eq!(root.slots_reserved, 1);
    assert_eq!(root.state, TaskWindowState::Open);
    // Settling the same already-drained superseded attempt again conflicts.
    let duplicate = submit(
        &mut execution,
        &db,
        &sm,
        b"cancel-drain-duplicate",
        identity.clone(),
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [61; 16],
            request_checksum: request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([81; 32]),
        },
        11,
        100,
    )
    .await;
    assert_eq!(rejected(duplicate), TaskWindowRejection::Conflict);
    // The replacement completes and releases the final held credit plus the
    // whole window quota back to the execution budget.
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"dispatch-drain-2",
            identity.clone(),
            dispatch_action(&owner, 0, 2, [62; 16]),
            12,
            100,
        )
        .await,
    );
    let complete = submit(
        &mut execution,
        &db,
        &sm,
        b"complete-drain",
        identity.clone(),
        complete_action(
            &identity,
            &owner,
            0,
            2,
            [62; 16],
            TaskWindowOutcome::Finished,
            interval(0, 0),
            TaskWindowDrainState::Drained,
            Some(2),
            Some(manifest("task-window/drain-output")),
        ),
        13,
        100,
    )
    .await;
    let complete = receipt(complete);
    assert_eq!(complete.state, TaskWindowState::Complete);
    assert!(complete.released);
    assert_eq!(complete.credits_used, 0);
    let budget = budget_from_db(&db);
    assert_eq!(
        (
            budget.task_windows,
            budget.task_window_slots,
            budget.task_window_credits
        ),
        (0, 0, 0)
    );
}

async fn window_pure(
    execution: &mut QualifiedExecutionFixture,
    db: &GroupDb,
    sm: &RaftReplica,
    owner: &TaskWindowOwnerFence,
    identity: &TaskWindowIdentity,
) {
    let action = open_action(execution, owner, 1, 1, 2, 50);
    receipt(
        submit(
            execution,
            db,
            sm,
            b"open-pure",
            identity.clone(),
            action,
            17,
            100,
        )
        .await,
    );
    receipt(
        submit(
            execution,
            db,
            sm,
            b"reserve-pure",
            identity.clone(),
            reserve_action(
                owner,
                0,
                TaskWindowSinkContract::PureIdempotent,
                [41; 16],
                1,
            ),
            18,
            100,
        )
        .await,
    );
    receipt(
        submit(
            execution,
            db,
            sm,
            b"dispatch-pure",
            identity.clone(),
            dispatch_action(owner, 0, 1, [41; 16]),
            19,
            100,
        )
        .await,
    );
    let response = submit(
        execution,
        db,
        sm,
        b"replace-pure",
        identity.clone(),
        TaskWindowAction::Replace {
            owner_fence: owner.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [41; 16],
            new_attempt_number: 2,
            new_attempt_id: [42; 16],
            credit_cost: 1,
        },
        20,
        100,
    )
    .await;
    assert!(matches!(
        receipt(response).outcome,
        meta_protocol::task::window::TaskWindowReceiptOutcome::Replaced {
            new_attempt_number: 2,
            ..
        }
    ));
}

#[tokio::test]
async fn superseded_dispatch_from_another_roster_prevents_window_read_and_snapshot() {
    use meta_protocol::task::window::{task_window_slot_key, TaskWindowSlot};
    use meta_state_machine::task::window::read_window;
    use meta_storage::{AtomicBatch, CommitOutcome};

    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-history").await;
    let id = task_identity("execution-history", "history");
    window_pure(&mut execution, &db, &sm, &owner_fence(&anchor), &id).await;
    let generation = generation(&db);
    let key = task_window_slot_key(generation, &id, 0).unwrap();
    let pinned = db.read_view().unwrap();
    let original = pinned.read(Family::State, &key).unwrap().unwrap();
    let (revision, mut slot) = TaskWindowSlot::decode(&original).unwrap();
    let read = |view: &meta_storage::ReadView<'_>| {
        read_window(
            view,
            generation,
            &id,
            execution.root.next_index - 1,
            1,
            fixture.apply.scan_bytes,
        )
    };
    let before = read(&pinned).unwrap().unwrap();
    sm.qualification_records().await.unwrap();
    slot.attempts[0]
        .dispatch
        .as_mut()
        .unwrap()
        .plan_roster_sha256 = [9; 32];
    let mut batch = AtomicBatch::new(fixture.batch);
    batch
        .put(Family::State, &key, &slot.encode(revision).unwrap())
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert_eq!(read(&pinned).unwrap().unwrap(), before);
    assert_eq!(
        read(&db.read_view().unwrap()).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert!(sm.qualification_records().await.is_err());
}

#[tokio::test]
async fn selected_window_enforces_page_limits_and_exact_root_slot_closure() {
    use meta_protocol::task::window::task_window_slot_key;
    use meta_state_machine::task::window::read_window;
    use meta_storage::{AtomicBatch, CommitOutcome};
    use std::io::ErrorKind;

    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-p").await;
    let owner = owner_fence(&anchor);
    let id = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-p",
        "window-p",
        3,
        3,
        4,
        50,
        5,
    )
    .await;
    for index in [2, 0] {
        receipt(
            submit(
                &mut execution,
                &db,
                &sm,
                format!("slot-{index}").as_bytes(),
                id.clone(),
                reserve_action(
                    &owner,
                    index,
                    TaskWindowSinkContract::ExternalWrites,
                    [10 + index as u8; 16],
                    1,
                ),
                6,
                100,
            )
            .await,
        );
    }

    let generation = generation(&db);
    let applied = execution.root.next_index - 1;
    let pinned = db.read_view().unwrap();
    let key = |index| task_window_slot_key(generation, &id, index).unwrap();
    let zero = pinned.read(Family::State, &key(0)).unwrap().unwrap();
    let two = pinned.read(Family::State, &key(2)).unwrap().unwrap();
    let bytes = (zero.len() + key(0).len()).max(two.len() + key(2).len());
    let read = |limit| read_window(&pinned, generation, &id, applied, 1, limit);
    assert_ne!(read(bytes - 1).unwrap_err().kind(), ErrorKind::InvalidData);
    let selected = read(bytes).unwrap().unwrap();
    assert_eq!(selected.root_revision, applied);
    assert_eq!(
        selected
            .slots
            .iter()
            .map(|s| s.slot_index)
            .collect::<Vec<_>>(),
        [0, 2]
    );
    let rows = sm.qualification_records().await.unwrap();
    assert_eq!(
        read_window(&pinned, generation, &id, applied - 1, 1, bytes)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    let other = task_identity("execution-p", "other-window");
    assert!(read_window(&pinned, generation, &other, applied, 1, bytes)
        .unwrap()
        .is_none());

    let change = |target: &[u8], value: Option<&[u8]>| {
        let mut batch = AtomicBatch::new(fixture.batch);
        match value {
            Some(bytes) => batch.put(Family::State, target, bytes).unwrap(),
            None => batch.delete(Family::State, target).unwrap(),
        }
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    };
    let reject = async || {
        let current = db.read_view().unwrap();
        // The selected applied boundary allows one more revision, but each
        // slot must still be covered by its own window's root revision.
        let error = read_window(
            &current,
            generation,
            &id,
            applied + 1,
            1,
            fixture.apply.scan_bytes,
        )
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        drop(current);
        assert!(sm.qualification_records().await.is_err());
    };
    change(&key(0), None);
    reject().await;
    let mut damaged = zero.clone();
    damaged.push(0);
    change(&key(0), Some(&damaged));
    reject().await;
    change(&key(0), Some(&two));
    reject().await;
    let mut foreign = selected.slots[0].clone();
    foreign.identity = other;
    change(&key(0), Some(&foreign.encode(applied).unwrap()));
    reject().await;
    change(
        &key(0),
        Some(&selected.slots[0].encode(applied + 1).unwrap()),
    );
    reject().await;
    change(&key(0), Some(&zero));
    let mut excess = selected.slots[0].clone();
    excess.slot_index = 1;
    change(&key(1), Some(&excess.encode(applied).unwrap()));
    reject().await;
    change(&key(1), None);
    let root_key = task_window_root_key(generation, &id).unwrap();
    change(&root_key, None);
    reject().await;

    // A valid per-window roster can still exceed the committed group capacity.
    let mut excessive = selected.root.clone();
    excessive.quota.slot_count =
        u32::try_from(budget_from_db(&db).max_task_window_slots + 1).unwrap();
    excessive.validate_with_slots(&selected.slots).unwrap();
    change(&root_key, Some(&excessive.encode(applied).unwrap()));
    assert!(sm
        .qualification_records()
        .await
        .unwrap_err()
        .to_string()
        .contains("task window snapshot exceeds committed execution budget"));
    change(&root_key, Some(&selected.root.encode(applied).unwrap()));
    assert_eq!(sm.qualification_records().await.unwrap(), rows);
    assert_eq!(read(bytes).unwrap().unwrap(), selected);
}

#[tokio::test]
async fn snapshot_restore_reopen_and_feature_gate() {
    let fixture = Fixture::new();
    let (db, mut sm, mut execution) = fixture.qualified().await;
    let anchor = acquire(&mut execution, &db, &sm, "execution-s").await;
    let owner = owner_fence(&anchor);
    let identity = open_window(
        &mut execution,
        &db,
        &sm,
        &owner,
        "execution-s",
        "window-s",
        2,
        2,
        4,
        50,
        5,
    )
    .await;
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"reserve-s0",
            identity.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::ExternalWrites,
                [51; 16],
                1,
            ),
            6,
            100,
        )
        .await,
    );
    receipt(
        submit(
            &mut execution,
            &db,
            &sm,
            b"dispatch-s0",
            identity.clone(),
            dispatch_action(&owner, 0, 1, [51; 16]),
            7,
            100,
        )
        .await,
    );
    let rows = sm.qualification_records().await.unwrap();
    let before = root_from_db(&db, &identity);
    assert_eq!(before.slots_reserved, 1);
    // Snapshot install preserves exact TaskWindow occupancy/coverage records.
    let applied = sm.applied_state().await.unwrap();
    let next = applied.0.unwrap().index + 1;
    let next_id = LogIdOf::<MetaConfig>::new(
        LeaderId {
            term: 1,
            node_id: 1,
        },
        next,
    );
    let portable = sm
        .fixture_snapshot(Some(next_id), applied.1, rows.clone())
        .await
        .unwrap();
    sm.install_snapshot(&portable.meta, portable.snapshot)
        .await
        .unwrap();
    assert_eq!(sm.qualification_records().await.unwrap(), rows);
    // Restart from the same durable directory restores the same state machine.
    let applied_after = sm.applied_state().await.unwrap();
    drop(sm);
    drop(db);
    let (db, reopened) = fixture.reopen().await;
    let mut sm = reopened.unwrap();
    assert_eq!(sm.applied_state().await.unwrap(), applied_after);
    assert_eq!(root_from_db(&db, &identity), before);

    // Entry feature accounting requires the exact TaskWindow feature bit.
    let intent = TaskWindowIntent {
        operation_id: b"feature-op".to_vec(),
        identity: identity.clone(),
        owner: execution.coordinator.clone(),
        absolute_deadline: time(&execution.root, 100),
        action: open_action(&execution, &owner, 1, 1, 1, 40),
    };
    let command = TaskWindowCommand::from_intent(
        &intent,
        execution.route.clone(),
        execution.task_window_certificate,
        execution.task_window_enrollment_revision,
        time(&execution.root, 10),
        1,
        Some(execution_domain_exand_evidence(&db)),
    )
    .unwrap();
    let entry = PersistedEntry {
        log_id: PersistedLogId {
            term: 1,
            node_id: 1,
            index: next + 2,
        },
        body: EntryBody::Normal(TypedCommand::TaskWindow(command)),
    };
    let limits = fixture.entry;
    let encoded = entry.encode(limits).unwrap();
    assert_eq!(
        PersistedEntry::decode(next + 2, &encoded, limits).unwrap(),
        entry
    );
    assert_eq!(
        PersistedEntry::decode(
            next + 2,
            &encoded,
            EntryLimits {
                supported_features: limits.supported_features & !FEATURE_TASK_WINDOW,
                ..limits
            }
        )
        .unwrap_err(),
        CodecError::Feature,
    );
    let relative = task_window_root_key(1, &identity).unwrap();
    let raw = root_from_db(&db, &identity);
    let encoded_root = raw.encode(next + 1).unwrap();
    let validated =
        state::validate_relative_record(false, &relative[9..], &encoded_root, 32768, 8).unwrap();
    assert_ne!(validated.required_features & FEATURE_TASK_WINDOW, 0);
}

fn execution_domain_exand_evidence(
    db: &GroupDb,
) -> meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence {
    tests::empty_evidence(db, EXECUTION_OWNER_SCOPE)
}
