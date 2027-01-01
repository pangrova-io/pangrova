//! Exercise the selected state and physical comparisons independently of Raft.
//! The native suite drives full admission, replay, receipts and snapshot restore.
use super::{selection::select_anchor, transition::plan_action};
use meta_protocol::{
    command::{AnchorReceipt, InstantValue, MetaScopeRoute},
    coordinator::{CoordinatorFence, CoordinatorIdentity},
    execution::owner::{token_key, ExecutionTokenHighwater},
    object::{ImmutableObjectRef, ObjectProvider},
    root::directory::EXECUTION_OWNER_SCOPE,
    state::{self, AnchorState, OwnerIndex},
    task::window::{
        task_window_slot_key, TaskWindowAction as Action, TaskWindowCommand, TaskWindowIdentity,
        TaskWindowIntent, TaskWindowOwnerFence, TaskWindowRejection as Reject,
        TaskWindowScopeFence, TaskWindowSinkContract, TaskWindowSlot,
    },
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory, StorageIdentity,
};

fn with_db(name: &str, test: impl FnOnce(&GroupDb, BatchLimits)) {
    let root = std::env::temp_dir().join(format!("meta-task-window-{name}-{}", std::process::id()));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(16, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(b"task-window", b"test-format", 128).unwrap(),
        limits,
    )
    .unwrap();
    test(&db, limits);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

fn instant(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

fn execution() -> (TaskWindowIdentity, AnchorState) {
    let id = TaskWindowIdentity {
        execution_id: "query".into(),
        window_id: b"window".to_vec(),
        attempt_number: 1,
    };
    let anchor = AnchorState {
        shuffle_sealed: false,
        publication_revision: None,
        anchor: AnchorReceipt {
            execution_id: id.execution_id.clone(),
            owner_id: "coordinator".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 9,
            acquired_at: instant(10),
            expires_at: instant(20),
        },
        version: 1,
        recovery_drain_state: 0,
        retired: false,
        query_tenant: None,
        coordinator_work: None,
        quality_parent: None,
    };
    (id, anchor)
}

#[test]
fn new_window_requires_the_selected_anchor_index_and_issued_token_at_commit() {
    with_db("authority", |db, limits| {
        let (id, mut anchor) = execution();
        let owner = TaskWindowOwnerFence::from_anchor(&anchor).unwrap();
        let primary = state::authoritative_anchor_key(1, &id.execution_id).unwrap();
        let reverse = state::authoritative_owner_index_key(
            1,
            &owner.owner_id,
            &owner.owner_incarnation,
            &id.execution_id,
        )
        .unwrap();
        let token = token_key(1).unwrap();
        let index = OwnerIndex {
            token: 9,
            version: 1,
        };
        let sequence = |last_issued| ExecutionTokenHighwater { last_issued }.encode(4).unwrap();
        let put = |family, key: &[u8], raw: Vec<u8>| {
            let mut batch = AtomicBatch::new(limits);
            batch.put(family, key, &raw).unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        };
        let select = |batch: &mut AtomicBatch| {
            select_anchor(&db.read_view().unwrap(), 1, 6, &id, &owner, batch)
        };
        let current = || select(&mut AtomicBatch::new(limits));
        assert!(current().unwrap().is_none());
        put(Family::State, &primary, anchor.encode(5).unwrap());
        put(Family::State, &token, sequence(9));
        assert!(current().is_err());
        for bad in [
            index.encode(4).unwrap(),
            OwnerIndex {
                version: 2,
                ..index
            }
            .encode(5)
            .unwrap(),
            OwnerIndex { token: 8, ..index }.encode(5).unwrap(),
        ] {
            put(Family::Auxiliary, &reverse, bad);
            assert!(current().is_err());
        }
        put(Family::Auxiliary, &reverse, index.encode(5).unwrap());
        put(Family::State, &token, sequence(8));
        assert!(current().is_err());
        put(Family::State, &token, sequence(9));

        let staged = || {
            let mut batch = AtomicBatch::new(limits);
            select(&mut batch).unwrap().unwrap();
            batch.put(Family::State, b"effect", b"accepted").unwrap();
            batch
        };
        let stale = staged();
        put(Family::State, &token, sequence(10));
        assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
        let stale = staged();
        put(Family::Auxiliary, &reverse, index.encode(6).unwrap());
        assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
        put(Family::Auxiliary, &reverse, index.encode(5).unwrap());
        let stale = staged();
        anchor.version += 1;
        anchor.anchor.expires_at = instant(40);
        put(Family::State, &primary, anchor.encode(6).unwrap());
        assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
        assert!(db.read(Family::State, b"effect").unwrap().is_none());
        put(
            Family::Auxiliary,
            &reverse,
            OwnerIndex {
                version: 2,
                ..index
            }
            .encode(6)
            .unwrap(),
        );
        assert_eq!(current().unwrap().unwrap(), anchor);
        owner.require_anchor(&anchor).unwrap();
        assert_eq!(db.commit(staged()).unwrap(), CommitOutcome::Applied);
    });
}

fn route() -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"root".to_vec(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: 1,
        authority_epoch: 1,
        directory_revision: 1,
    }
}
fn advance_window(
    db: &GroupDb,
    limits: BatchLimits,
    identity: &TaskWindowIdentity,
    revision: u64,
    now: i64,
    lease: &AnchorState,
    action: Action,
) -> Result<(i64, i64, i64, u64), Reject> {
    let apply = crate::CommittedCapacity::protocol_defaults();
    // Use the production planner and the actual selected preimages. A
    // refusal must leave the previous revision available to the next step.

    let intent = TaskWindowIntent {
        operation_id: revision.to_be_bytes().to_vec(),
        identity: identity.clone(),
        owner: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: lease.anchor.owner_id.clone(),
                incarnation: lease.anchor.owner_incarnation.clone(),
            },
            generation: 1,
            token: 3,
        },
        absolute_deadline: instant(60),
        action,
    };
    let command =
        TaskWindowCommand::from_intent(&intent, route(), [7; 32], 1, instant(now), 1, None)
            .unwrap();
    let mut batch = AtomicBatch::new(limits);
    let plan = plan_action(
        &db.read_view().unwrap(),
        1,
        meta_protocol::storage::PersistedLogId { term: 1, node_id: 1, index: revision - 1 },
        revision,
        &command,
        &intent,
        lease,
        apply,
        &mut batch,
    )
    .unwrap()?;
    batch
        .compare(Family::State, &plan.root_key, plan.root_old.as_deref())
        .unwrap();
    batch
        .put(
            Family::State,
            &plan.root_key,
            &plan.root_new.encode(revision).unwrap(),
        )
        .unwrap();
    if let Some(slot) = plan.slot {
        batch
            .compare(Family::State, &slot.key, slot.old.as_deref())
            .unwrap();
        if let Some(new) = slot.new {
            batch
                .put(Family::State, &slot.key, &new.encode(revision).unwrap())
                .unwrap();
        }
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    Ok((
        plan.windows_delta,
        plan.slots_delta,
        plan.credits_delta,
        plan.root_new.credits_used,
    ))
}

#[test]
fn sparse_slot_preserves_lease_expiry_and_requires_drain_before_quota_release() {
    with_db("sparse", |db, limits| {
        let (identity, anchor) = execution();
        let owner = TaskWindowOwnerFence::from_anchor(&anchor).unwrap();
        let advance = |revision, now, lease: &AnchorState, action| {
            advance_window(db, limits, &identity, revision, now, lease, action)
        };
        let open = Action::Open {
            owner_fence: owner.clone(),
            scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
            reserved_credits: 4,
            slot_count: 4,
            expected_slots: 4,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [4; 32],
                object_key: "a/roster".into(),
                version_id: "v1".into(),
                size_bytes: 64,
                content_sha256: [5; 32],
            },
            expires_at: instant(30),
        };
        assert_eq!(
            advance(10, 9, &anchor, open.clone()),
            Err(Reject::ClockRegression)
        );
        let mut child = anchor.clone();
        child.quality_parent = Some(("parent".into(), 8));
        child.query_tenant = Some("tenant".into());
        let mut recovery = anchor.clone();
        recovery.recovery_drain_state = 1;
        for excluded in [&child, &recovery] {
            assert_eq!(
                advance(10, 10, excluded, open.clone()),
                Err(Reject::PermissionDenied)
            );
        }
        assert_eq!(advance(10, 10, &anchor, open), Ok((1, 4, 4, 0)));
        let reserve = |slot_index, attempt_id| Action::Reserve {
            owner_fence: owner.clone(),
            slot_index,
            attempt_id,
            task_id: format!("task-{slot_index}"),
            sink: TaskWindowSinkContract::ExternalWrites,
            roster_entry_sha256: [1; 32],
            credit_cost: 2,
        };
        assert_eq!(
            advance(11, 12, &anchor, reserve(3, [3; 16])),
            Ok((0, 0, 0, 2))
        );
        assert_eq!(
            advance(12, 13, &anchor, reserve(0, [1; 16])),
            Ok((0, 0, 0, 4))
        );
        assert_eq!(
            advance(13, 14, &anchor, reserve(2, [2; 16])),
            Err(Reject::Capacity)
        );
        let dispatch = Action::Dispatch {
            owner_fence: owner.clone(),
            slot_index: 3,
            attempt_number: 1,
            attempt_id: [3; 16],
            worker: None,
            worker_incarnation_sha256: [8; 32],
            task_id: "task-3".into(),
            plan_roster_sha256: [1; 32],
            request_checksum: [7; 32],
        };
        for excluded in [&child, &recovery] {
            assert_eq!(
                advance(13, 14, excluded, dispatch.clone()),
                Err(Reject::PermissionDenied)
            );
        }
        let mut renewed = anchor.clone();
        renewed.version += 1;
        renewed.anchor.expires_at = instant(40);
        assert_eq!(
            advance(13, 20, &anchor, dispatch.clone()),
            Err(Reject::Expired)
        );
        assert_eq!(
            advance(13, 30, &renewed, dispatch.clone()),
            Err(Reject::Expired)
        );
        assert_eq!(advance(13, 20, &renewed, dispatch), Ok((0, 0, 0, 4)));
        let revision = |slot| {
            let key = task_window_slot_key(1, &identity, slot).unwrap();
            TaskWindowSlot::decode(&db.read(Family::State, &key).unwrap().unwrap())
                .unwrap()
                .0
        };
        assert_eq!((revision(0), revision(3)), (12, 13));

        let drain = |proof: bool, cancel_window| Action::Cancel {
            owner_fence: owner.clone(),
            slot_index: 3,
            attempt_number: 1,
            attempt_id: [3; 16],
            request_checksum: [7; 32],
            cancel_window,
            proven_drain: proof,
            drain_proof_sha256: proof.then_some([1; 32]),
        };
        assert_eq!(
            advance(14, 9, &renewed, drain(true, false)),
            Err(Reject::ClockRegression)
        );
        assert_eq!(revision(3), 13);
        assert_eq!(
            advance(14, 41, &renewed, drain(false, false)),
            Err(Reject::DrainUnproven)
        );
        assert_eq!(
            advance(14, 41, &renewed, drain(true, true)),
            Err(Reject::DrainUnproven)
        );
        assert_eq!(revision(3), 13);
        assert_eq!(
            advance(14, 41, &renewed, drain(true, false)),
            Ok((0, 0, 0, 2))
        );
        let close = Action::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [1; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        };
        assert_eq!(
            advance(15, 42, &renewed, close.clone()),
            Ok((-1, -4, -4, 0))
        );
        assert_eq!(advance(16, 43, &renewed, close), Err(Reject::WindowClosed));
    });
}

#[test]
fn retired_read_withdrawal_requires_a_single_never_dispatched_attempt() {
    use meta_protocol::execution::owner::ExecutionOwnerBudget;
    use meta_protocol::task::window::TaskWindowState;

    fn budget() -> ExecutionOwnerBudget {
        ExecutionOwnerBudget {
            max_journal_records: 8,
            max_journal_bytes: 262144,
            max_journal_event_bytes: 1048576,
            journal_records: 0,
            journal_bytes: 0,
            journal_reserved_bytes: 0,
            max_task_windows: 8,
            max_task_window_slots: 8,
            max_task_window_credits: 8,
            task_windows: 1,
            task_window_slots: 1,
            task_window_credits: 1,
            released_task_records: 0,
            table_terms: 0,
            max_anchors: 8,
            max_protections: 16,
            max_windows: 32,
            max_windows_per_execution: 4,
            max_bytes: 1024 * 1024,
            max_lease_millis: 10000,
            anchors: 1,
            protections: 1,
            windows: 0,
            bytes: 4096,
        }
    }

    for suffix in ["empty", "reserved", "racing", "multiple", "external"] {
        with_db(&format!("retire-{suffix}"), |db, limits| {
            let (mut id, mut original) = execution();
            original.query_tenant = Some("tenant".into());
            id.window_id = b"table-free-output/v1".to_vec();
            let owner = TaskWindowOwnerFence::from_anchor(&original).unwrap();
            let open = Action::Open {
                owner_fence: owner.clone(),
                scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
                reserved_credits: 1,
                slot_count: 1,
                expected_slots: 1,
                plan_roster_sha256: [1; 32],
                participant_set_sha256: [2; 32],
                roster_manifest: ImmutableObjectRef {
                    provider: ObjectProvider::S3,
                    scope_sha256: [4; 32],
                    object_key: "a/roster".into(),
                    version_id: "v1".into(),
                    size_bytes: 64,
                    content_sha256: [1; 32],
                },
                expires_at: instant(20),
            };
            advance_window(db, limits, &id, 10, 10, &original, open.clone()).unwrap();
            let withdraw = |anchor: &AnchorState, at| {
                super::withdraw_unissued_read(
                    &db.read_view().unwrap(), 1, at, crate::CommittedCapacity::protocol_defaults(),
                    budget(), anchor, &route(), at + 1,
                ).unwrap()
            };
            let mut foreign = original.clone();
            foreign.anchor.fencing_token += 1;
            assert!(withdraw(&foreign, 10).is_none());
            if suffix == "multiple" {
                let mut second = id.clone();
                second.window_id = b"iceberg-read-output/v1".to_vec();
                advance_window(db, limits, &second, 11, 11, &original, open).unwrap();
                assert!(withdraw(&original, 11).is_none());
                return;
            }
            if suffix != "empty" {
                let reserve = Action::Reserve {
                    owner_fence: owner.clone(),
                    slot_index: 0,
                    attempt_id: [3; 16],
                    task_id: "task-0".into(),
                    sink: if suffix == "external" {
                        TaskWindowSinkContract::ExternalWrites
                    } else {
                        TaskWindowSinkContract::PureIdempotent
                    },
                    roster_entry_sha256: [3; 32],
                    credit_cost: 1,
                };
                advance_window(db, limits, &id, 11, 11, &original, reserve).unwrap();
            }
            if suffix == "external" {
                assert!(withdraw(&original, 11).is_none());
                return;
            }
            let plan = withdraw(&original, 11).unwrap();
            assert_eq!(plan.budget.task_window_credits, 0);
            assert_eq!(plan.budget.task_window_slots, 0);
            assert_eq!(plan.budget.task_windows, 0);
            assert_eq!(plan.budget.released_task_records, if suffix == "empty" { 1 } else { 2 });
            let mut batch = AtomicBatch::new(limits);
            plan.stage(&mut batch).unwrap();
            if suffix == "racing" {
                let dispatch = Action::Dispatch {
                    owner_fence: owner,
                    slot_index: 0,
                    attempt_number: 1,
                    attempt_id: [3; 16],
                    worker: None,
                    worker_incarnation_sha256: [2; 32],
                    task_id: "task-0".into(),
                    plan_roster_sha256: [1; 32],
                    request_checksum: [7; 32],
                };
                advance_window(db, limits, &id, 12, 12, &original, dispatch).unwrap();
                assert_eq!(db.commit(batch).unwrap(), CommitOutcome::CompareFailed);
                assert!(withdraw(&original, 12).is_none());
                return;
            }
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            let window = super::read_window(&db.read_view().unwrap(), 1, &id, 12, 8, 65536).unwrap().unwrap();
            assert_eq!(window.root.state, TaskWindowState::Cancelled);
            assert!(window.root.released);
            assert!(withdraw(&original, 12).is_none());
        });
    }
}

#[test]
fn compaction_takeover_only_settles_its_original_dispatched_slot() {
    with_db("compaction", |db, limits| {
        let id = meta_protocol::source::compaction::PageId {
            table: [1; 16],
            run: [2; 16],
            epoch: 7,
            ordinal: 0,
        }
        .window(0)
        .unwrap();
        let (_, mut anchor) = execution();
        anchor.anchor.execution_id = id.execution_id.clone();
        anchor.query_tenant = Some("tenant".into());
        let owner = TaskWindowOwnerFence::from_anchor(&anchor).unwrap();
        let open = Action::Open {
            owner_fence: owner.clone(),
            scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
            reserved_credits: 1,
            slot_count: 1,
            expected_slots: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [4; 32],
                object_key: "a/roster".into(),
                version_id: "v1".into(),
                size_bytes: 64,
                content_sha256: [1; 32],
            },
            expires_at: instant(30),
        };
        let task = "compact-03030303-0303-0303-0303-030303030303";
        let reserve = Action::Reserve {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_id: [3; 16],
            task_id: task.into(),
            sink: TaskWindowSinkContract::ExternalWrites,
            roster_entry_sha256: [1; 32],
            credit_cost: 1,
        };
        let dispatch = |fence| Action::Dispatch {
            owner_fence: fence,
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [3; 16],
            worker: Some(meta_protocol::worker::WorkerEndpoint {
                worker_id: "worker".into(),
                host: "worker".into(),
                http_port: 8080,
            }),
            worker_incarnation_sha256: [2; 32],
            task_id: task.into(),
            plan_roster_sha256: [1; 32],
            request_checksum: [7; 32],
        };
        let eligible = |original: Option<&AnchorState>| {
            super::selection::execution_windows(
                &db.read_view().unwrap(),
                1,
                &id.execution_id,
                20,
                crate::CommittedCapacity::protocol_defaults(),
                1 << 20,
                original,
            )
            .unwrap()
        };
        advance_window(db, limits, &id, 10, 10, &anchor, open.clone()).unwrap();
        advance_window(db, limits, &id, 11, 11, &anchor, reserve.clone()).unwrap();
        assert!(!eligible(Some(&anchor)));
        advance_window(db, limits, &id, 12, 12, &anchor, dispatch(owner.clone())).unwrap();
        assert!(eligible(Some(&anchor)));
        assert!(!eligible(None));
        let mut next = anchor.clone();
        next.anchor.owner_id = "successor".into();
        next.anchor.owner_incarnation = "next".into();
        next.anchor.fencing_token += 1;
        next.anchor.acquired_at = instant(21);
        next.anchor.expires_at = instant(40);
        next.version += 1;
        let replacement = TaskWindowOwnerFence::from_anchor(&next).unwrap();
        assert!(!eligible(Some(&next)));
        next.recovery_drain_state = 1;
        assert!(eligible(Some(&next)));
        let cancel = |checksum, proof| Action::Cancel {
            owner_fence: replacement.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [3; 16],
            request_checksum: checksum,
            cancel_window: true,
            proven_drain: proof,
            drain_proof_sha256: proof.then_some([1; 32]),
        };
        let settle = |now, action| advance_window(db, limits, &id, 13, now, &next, action);
        assert_eq!(
            settle(21, dispatch(replacement.clone())),
            Err(Reject::PermissionDenied)
        );
        assert_eq!(
            settle(21, cancel([7; 32], false)),
            Err(Reject::StaleOwnerFence)
        );
        assert!(settle(21, cancel([6; 32], true)).is_err());
        assert_eq!(
            settle(40, cancel([7; 32], true)),
            Err(Reject::StaleOwnerFence)
        );
        assert!(!eligible(None));
        assert_eq!(settle(21, cancel([7; 32], true)), Ok((-1, -1, -1, 0)));
        assert!(eligible(None));
        // A SQL window with otherwise identical external-write evidence is ineligible.
        let mut ordinary = id.clone();
        ordinary.window_id = b"ordinary".to_vec();
        advance_window(db, limits, &ordinary, 14, 14, &anchor, open).unwrap();
        advance_window(db, limits, &ordinary, 15, 15, &anchor, reserve).unwrap();
        advance_window(db, limits, &ordinary, 16, 16, &anchor, dispatch(owner)).unwrap();
        assert!(!eligible(Some(&anchor)));
        assert!(!eligible(Some(&next)));
        assert_eq!(
            advance_window(db, limits, &ordinary, 17, 21, &next, cancel([7; 32], true)),
            Err(Reject::StaleOwnerFence)
        );
    });
}

#[test]
fn recovery_fence_and_shuffle_coordinates_alone_do_not_create_work() {
    with_db("resume-without-proof", |db, limits| {
        let (mut id, mut lease) = execution();
        id.window_id = meta_protocol::task::window::SHUFFLE_WINDOW_PREFIX.to_vec();
        id.window_id.extend(2u32.to_be_bytes());
        id.window_id.extend(1u32.to_be_bytes());
        lease.query_tenant = Some("tenant".into());
        lease.recovery_drain_state = 1;
        let open = Action::Open {
            owner_fence: TaskWindowOwnerFence::from_anchor(&lease).unwrap(),
            scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
            reserved_credits: 1,
            slot_count: 1,
            expected_slots: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [4; 32],
                object_key: "a/roster".into(),
                version_id: "v1".into(),
                size_bytes: 64,
                content_sha256: [1; 32],
            },
            expires_at: instant(15),
        };
        assert_eq!(
            advance_window(db, limits, &id, 10, 11, &lease, open.clone()),
            Err(Reject::PermissionDenied)
        );
        lease.recovery_drain_state = 0;
        assert_eq!(
            advance_window(db, limits, &id, 10, 11, &lease, open),
            Ok((1, 1, 1, 0))
        );
    });
}
