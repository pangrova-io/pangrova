//! Public model contracts, corruption handling and exact replay.
use super::{
    completion_report_digest, manifest_ref_canonical_bytes, task_window_root_key,
    task_window_slot_key, validate_relative_record, TaskWindowAction, TaskWindowAttemptState,
    TaskWindowAttemptTerminal, TaskWindowCommand, TaskWindowCoverage, TaskWindowDrainState,
    TaskWindowIdentity, TaskWindowIntent, TaskWindowInterval, TaskWindowOutcome, TaskWindowReceipt,
    TaskWindowReceiptOutcome, TaskWindowRoot, TaskWindowScopeFence, TaskWindowSlot,
    TaskWindowState, MAX_TASK_WINDOW_SLOTS,
};
use crate::codec::CodecError;
use crate::state;
use fixtures::{
    attempt, coordinator, dispatched, identity, instant, manifest, open_intent, owner_fence, root,
    route, slot,
};

mod boundaries;
mod fixtures;

#[test]
fn coverage_interval_bitmap_and_no_skip_frontier() {
    let intervals = vec![
        TaskWindowInterval { start: 0, end: 0 },
        TaskWindowInterval { start: 2, end: 3 },
        TaskWindowInterval { start: 5, end: 5 },
    ];
    let coverage = TaskWindowCoverage::from_intervals(&intervals).unwrap();
    assert_eq!(coverage.bits, 0b101101);
    assert_eq!(coverage.frontier(6), 1);
    assert!(!coverage.is_complete(6));
    assert_eq!(coverage.intervals(6).unwrap(), intervals);
    let completed = TaskWindowCoverage::from_intervals(&[
        TaskWindowInterval { start: 0, end: 2 },
        TaskWindowInterval { start: 3, end: 5 },
    ])
    .unwrap();
    assert_eq!(completed.frontier(6), 6);
    assert!(completed.is_complete(6));
    assert!(completed.validate(6).is_ok());
    assert!(completed.validate(5).is_err());
    // Overlapping or duplicate intervals are rejected, never merged silently.
    assert_eq!(
        TaskWindowCoverage::from_intervals(&[
            TaskWindowInterval { start: 0, end: 2 },
            TaskWindowInterval { start: 2, end: 3 },
        ]),
        Err(CodecError::NonCanonical)
    );
    assert_eq!(
        TaskWindowCoverage::from_intervals(&[TaskWindowInterval { start: 2, end: 1 },]),
        Err(CodecError::Bounds)
    );
    // A maximum index/count/latest receipt never proves coverage of index 0.
    let hole =
        TaskWindowCoverage::from_intervals(&[TaskWindowInterval { start: 1, end: 63 }]).unwrap();
    assert_eq!(hole.frontier(64), 0);
    assert!(!hole.is_complete(64));
    assert!(TaskWindowCoverage { bits: u64::MAX }
        .union_checked(TaskWindowCoverage::EMPTY)
        .is_ok());
    assert!(TaskWindowCoverage { bits: 1 }
        .union_checked(TaskWindowCoverage { bits: 1 })
        .is_err());
}

#[test]
fn exact_identity_key_fences_and_roster_domain_separation() {
    let id = identity();
    assert!(id.validate().is_ok());
    assert!(task_window_root_key(4, &id)
        .unwrap()
        .starts_with(&state::generation_prefix(4).unwrap()));
    assert_ne!(
        task_window_root_key(4, &id).unwrap(),
        task_window_root_key(
            4,
            &TaskWindowIdentity {
                window_id: b"window-b".to_vec(),
                ..id.clone()
            }
        )
        .unwrap()
    );
    assert_ne!(
        task_window_root_key(4, &id).unwrap(),
        task_window_slot_key(4, &id, 0).unwrap()
    );
    assert!(task_window_slot_key(4, &id, MAX_TASK_WINDOW_SLOTS).is_err());
    let mut wrong_execution = identity();
    wrong_execution.execution_id = "execution-b".into();
    let mut open = open_intent(b"op-open");
    if let TaskWindowAction::Open { owner_fence, .. } = &mut open.action {
        owner_fence.execution_id = "execution-b".into();
    }
    assert!(open.validate().is_err());
    // Execution-scope fence and roster plan/participant roots are distinct domains.
    let scope = TaskWindowScopeFence::from_route(&route()).unwrap();
    let mut wrong_scope = scope.clone();
    wrong_scope.authority_epoch += 1;
    assert!(wrong_scope.require_route(&route()).is_err());
    let mut wrong_scope_route = route();
    wrong_scope_route.owner_epoch += 1;
    assert!(scope.require_route(&wrong_scope_route).is_err());
    let root_a = root();
    let mut roster_b = root_a.roster.clone();
    roster_b.plan_roster_sha256 = [9; 32];
    roster_b.participant_set_sha256 = root_a.roster.plan_roster_sha256;
    let mut root_b = root_a.clone();
    root_b.roster = roster_b;
    root_a.validate().unwrap();
    root_b.validate().unwrap();
    assert_ne!(root_a.encode(3).unwrap(), root_b.encode(3).unwrap());
    // A root window identity is never accepted as a TaskWindow execution.
    let mut root_scope = identity();
    root_scope.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
    assert!(root_scope.validate().is_err());
}

#[test]
fn canonical_root_slot_relative_and_receipt_round_trip_reject_corruption() {
    let value = root();
    let open = open_intent(b"op-open");
    assert!(open.validate().is_ok());
    assert_eq!(
        TaskWindowIntent::decode_body(&open.encode_body().unwrap()).unwrap(),
        open
    );
    let receipt = TaskWindowReceipt {
        operation_id: b"op-open".to_vec(),
        intent_sha256: open.digest().unwrap(),
        absolute_deadline: instant(100),
        applied_revision: 3,
        owner: coordinator(),
        identity: identity(),
        state: TaskWindowState::Open,
        coverage: TaskWindowCoverage::EMPTY,
        confirmed_frontier: 0,
        released: false,
        credits_used: 0,
        slots_reserved: 0,
        outcome: TaskWindowReceiptOutcome::Opened {
            owner_fence: owner_fence(),
            scope_fence: value.quota.scope_fence.clone(),
            reserved_credits: 8,
            slot_count: 4,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: manifest_ref_canonical_bytes(&manifest("task-window/roster")).unwrap(),
            expected_slots: 4,
            expires_at: instant(60),
        },
    };
    receipt.require_replay(&open).unwrap();
    let encoded_receipt = receipt.encode(16384).unwrap();
    assert_eq!(
        TaskWindowReceipt::decode(&encoded_receipt, 16384).unwrap(),
        receipt
    );
    let mut corrupted = encoded_receipt.clone();
    let last = corrupted.len() - 40;
    corrupted[last] ^= 1;
    assert!(TaskWindowReceipt::decode(&corrupted, 16384).is_err());
    let raw_root = value.encode(3).unwrap();
    assert_eq!(
        TaskWindowRoot::decode(&raw_root).unwrap(),
        (3, value.clone())
    );
    let relative = task_window_root_key(1, &identity()).unwrap();
    let record = validate_relative_record(false, &relative[9..], &raw_root).unwrap();
    assert_eq!(record.revision, 3);
    assert!(validate_relative_record(true, &relative[9..], &raw_root).is_err());
    let wrong_key = task_window_root_key(
        1,
        &TaskWindowIdentity {
            window_id: b"other".to_vec(),
            ..identity()
        },
    )
    .unwrap();
    assert!(validate_relative_record(false, &wrong_key[9..], &raw_root).is_err());
    // Wrong revision or trailing bytes are non-canonical.
    let mut extra = raw_root.clone();
    extra.push(0);
    assert!(TaskWindowRoot::decode(&extra).is_err());
    let slot = slot();
    let raw_slot = slot.encode(3).unwrap();
    assert_eq!(
        TaskWindowSlot::decode(&raw_slot).unwrap(),
        (3, slot.clone())
    );
    let slot_key = task_window_slot_key(1, &identity(), 0).unwrap();
    assert!(validate_relative_record(false, &slot_key[9..], &raw_slot).is_ok());
    let wrong_slot_key = task_window_slot_key(1, &identity(), 1).unwrap();
    assert!(validate_relative_record(false, &wrong_slot_key[9..], &raw_slot).is_err());
    // Feature gate is exact for persisted values and receipts.
    let mut bad_feature = raw_root.clone();
    bad_feature[12] = 0xff;
    assert!(TaskWindowRoot::decode(&bad_feature).is_err());
    let mut bad_receipt_feature = encoded_receipt;
    bad_receipt_feature[12] = 0xff;
    assert!(TaskWindowReceipt::decode(&bad_receipt_feature, 16384).is_err());
}

#[test]
fn command_and_intent_bounds_and_dispatch_binding() {
    let intent = open_intent(b"op-open");
    let command =
        TaskWindowCommand::from_intent(&intent, route(), [6; 32], 1, instant(20), 1, None).unwrap();
    let payload = command.encode_payload(32768).unwrap();
    assert_eq!(
        TaskWindowCommand::decode_payload(&payload, 1, 32768).unwrap(),
        command
    );
    assert!(TaskWindowCommand::decode_payload(&payload, 0, 32768).is_err());
    assert!(TaskWindowCommand::decode_payload(&payload, 1, 8).is_err());
    let mut oversized = open_intent(b"op-open");
    if let TaskWindowAction::Open {
        roster_manifest, ..
    } = &mut oversized.action
    {
        roster_manifest.object_key = "a/".repeat(600);
    }
    assert!(oversized.encode_body().is_err());
    let mut mismatch = command.clone();
    mismatch.intent_sha256[0] ^= 1;
    assert!(mismatch.intent().is_err());
    // Dispatch binds exact task identity/plan-roster digest/request checksum.
    let dispatch = TaskWindowIntent {
        operation_id: b"op-dispatch".to_vec(),
        identity: identity(),
        owner: coordinator(),
        absolute_deadline: instant(100),
        action: TaskWindowAction::Dispatch {
            owner_fence: owner_fence(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [1; 16],
            worker: None,
            worker_incarnation_sha256: [7; 32],
            task_id: "task-0".into(),
            plan_roster_sha256: [1; 32],
            request_checksum: [8; 32],
        },
    };
    dispatch.validate().unwrap();
    let mut network = dispatch.clone();
    if let TaskWindowAction::Dispatch { worker, .. } = &mut network.action {
        *worker = Some(crate::worker::WorkerEndpoint {
            worker_id: "alpha".into(),
            host: "alpha.worker.example".into(),
            http_port: 8090,
        });
    }
    let body = network.encode_body().unwrap();
    assert_eq!(TaskWindowIntent::decode_body(&body).unwrap(), network);
    assert_ne!(network.digest().unwrap(), dispatch.digest().unwrap());
    if let TaskWindowAction::Dispatch {
        worker: Some(endpoint),
        ..
    } = &mut network.action
    {
        endpoint.http_port = 0;
    }
    assert!(network.digest().is_err());
    let mut wrong_plan = dispatch.clone();
    if let TaskWindowAction::Dispatch {
        plan_roster_sha256, ..
    } = &mut wrong_plan.action
    {
        *plan_roster_sha256 = [9; 32];
    }
    assert_ne!(wrong_plan.digest().unwrap(), dispatch.digest().unwrap());
    // Completion report digest binds exact attempt/request/terminal fields.
    let terminal = TaskWindowAttemptTerminal {
        outcome: TaskWindowOutcome::Finished,
        drain_state: TaskWindowDrainState::Drained,
        winning_attempt_number: Some(1),
        coverage: TaskWindowCoverage { bits: 1 },
        output_manifest: Some(manifest("task-window/output-0")),
        report_sha256: [11; 32],
        native_fragment_sha256: None,
    };
    let first =
        completion_report_digest(&identity(), 0, 1, [1; 16], [8; 32], "task-0", &terminal).unwrap();
    let mut changed = terminal.clone();
    changed.coverage.bits = 2;
    assert_ne!(
        completion_report_digest(&identity(), 0, 1, [1; 16], [8; 32], "task-0", &changed).unwrap(),
        first
    );
    assert_ne!(
        completion_report_digest(&identity(), 1, 1, [1; 16], [8; 32], "task-0", &terminal).unwrap(),
        first
    );
    assert_ne!(
        completion_report_digest(&identity(), 0, 1, [2; 16], [8; 32], "task-0", &terminal).unwrap(),
        first
    );
}

#[test]
fn slot_attempt_replacement_and_root_closure_matrix() {
    let base_slot = slot();
    base_slot.validate().unwrap();
    // Replacement requires new contiguous attempt and explicit supersession.
    let mut replacement = base_slot.clone();
    replacement.attempts[0].state = TaskWindowAttemptState::Superseded;
    replacement.attempts[0].credit_released = true;
    let mut next = attempt(2, 2, 1);
    replacement.attempts.push(next.clone());
    replacement.validate().unwrap();
    next.supersedes = Some((1, [9; 16]));
    replacement.attempts[1] = next;
    assert!(replacement.validate().is_err());
    // Completed slot with drained custody contributes coverage and releases credit.
    let mut completed = base_slot.clone();
    let mut finished = dispatched(attempt(1, 1, 1));
    let terminal = TaskWindowAttemptTerminal {
        outcome: TaskWindowOutcome::Finished,
        drain_state: TaskWindowDrainState::Drained,
        winning_attempt_number: Some(1),
        coverage: TaskWindowCoverage { bits: 1 },
        output_manifest: Some(manifest("task-window/output-0")),
        report_sha256: [11; 32],
        native_fragment_sha256: None,
    };
    finished.state = TaskWindowAttemptState::Completed;
    finished.credit_released = true;
    finished.terminal = Some(terminal);
    completed.attempts = vec![finished.clone()];
    completed.validate().unwrap();
    let mut window = root();
    window.coverage = TaskWindowCoverage { bits: 1 };
    window.confirmed_frontier = 1;
    window.slots_reserved = 1;
    window.credits_used = 0;
    window.state = TaskWindowState::Open;
    window
        .validate_with_slots(std::slice::from_ref(&completed))
        .unwrap();
    // Completion of all 4 slots is required for Complete; a gap keeps it Open.
    let mut full = window.clone();
    full.state = TaskWindowState::Complete;
    full.roster.expected_slots = 1;
    full.quota.slot_count = 1;
    full.coverage = TaskWindowCoverage { bits: 1 };
    full.confirmed_frontier = 1;
    full.credits_used = 0;
    full.released = true;
    full.validate_with_slots(std::slice::from_ref(&completed))
        .unwrap();
    let mut unproven = finished.clone();
    unproven.credit_released = false;
    if let Some(t) = &mut unproven.terminal {
        t.drain_state = TaskWindowDrainState::Draining;
    }
    let mut held = completed.clone();
    held.attempts = vec![unproven];
    let mut not_released = full.clone();
    not_released.released = false;
    not_released.credits_used = 1;
    not_released
        .validate_with_slots(std::slice::from_ref(&held))
        .unwrap();
    let mut wrong_release = full.clone();
    wrong_release.released = true;
    assert!(wrong_release
        .validate_with_slots(std::slice::from_ref(&held))
        .is_err());
    // Unknown external write never proves completion/custody/replacement.
    let mut unknown = dispatched(attempt(1, 1, 1));
    unknown.state = TaskWindowAttemptState::Unknown;
    unknown.credit_released = false;
    unknown.terminal = Some(TaskWindowAttemptTerminal {
        outcome: TaskWindowOutcome::Unknown,
        drain_state: TaskWindowDrainState::Drained,
        winning_attempt_number: None,
        coverage: TaskWindowCoverage::EMPTY,
        output_manifest: None,
        report_sha256: [12; 32],
        native_fragment_sha256: None,
    });
    let mut unknown_slot = base_slot.clone();
    unknown_slot.slot_index = 0;
    unknown_slot.attempts = vec![unknown];
    unknown_slot.validate().unwrap();
    let mut unknown_root = root();
    unknown_root.slots_reserved = 1;
    unknown_root.credits_used = 1;
    unknown_root
        .validate_with_slots(std::slice::from_ref(&unknown_slot))
        .unwrap();
}
