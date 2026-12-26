//! Worker lifecycle contracts.
use super::super::{
    plan_worker_mutation, RegisterMode, WorkerAction, WorkerInput, WorkerLifecycle, WorkerOutcome,
    WorkerRejection, FEATURE_WORKER_REGISTRY,
};
use super::{command, member, receipt_budget, reg, rejection, route, run, t, worker_budget};

#[test]
fn lifecycle_ready_exact_static_refresh_requalifies_and_drain_irreversible() {
    let m = member();
    let (_, lease) = m.split_records().unwrap();
    let wrong = command(
        1,
        2,
        11,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: m.registration_revision,
            registration_record_sha256: [9; 32],
        },
    );
    rejection(
        run(&wrong, Some(&m), None, None, 2),
        WorkerRejection::QualificationMismatch,
    );
    let wrong_revision = command(
        1,
        90,
        11,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: m.registration_revision + 1,
            registration_record_sha256: lease.registration_record_sha256,
        },
    );
    rejection(
        run(&wrong_revision, Some(&m), None, None, 2),
        WorkerRejection::QualificationMismatch,
    );
    let ready = command(
        1,
        3,
        11,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: m.registration_revision,
            registration_record_sha256: lease.registration_record_sha256,
        },
    );
    let p = run(&ready, Some(&m), None, None, 2);
    let ready_m = p.changed.unwrap();
    assert_eq!(ready_m.lifecycle, WorkerLifecycle::Ready);
    assert_eq!(ready_m.expires_at, m.expires_at);
    assert!(!p.registration_changed);
    assert!(p.retired.is_none());
    let mut refreshed = reg(1);
    refreshed.result_port = 4810;
    let refresh = command(
        1,
        4,
        12,
        WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(m.fence.clone()),
            registration: refreshed,
            lease_millis: 1000,
        },
    );
    let p = run(&refresh, Some(&ready_m), None, None, 3);
    let changed = p.changed.unwrap();
    assert!(p.registration_changed);
    assert_eq!(changed.lifecycle, WorkerLifecycle::Registered);
    let stale_ready = command(
        1,
        5,
        13,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: m.registration_revision,
            registration_record_sha256: lease.registration_record_sha256,
        },
    );
    rejection(
        run(&stale_ready, Some(&changed), None, None, 4),
        WorkerRejection::QualificationMismatch,
    );
    let (_, static_now) = changed.split_records().unwrap();
    let ready = command(
        1,
        6,
        13,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: changed.registration_revision,
            registration_record_sha256: static_now.registration_record_sha256,
        },
    );
    let ready_m = run(&ready, Some(&changed), None, None, 4).changed.unwrap();
    assert_eq!(ready_m.lifecycle, WorkerLifecycle::Ready);
    let drain = command(
        1,
        7,
        14,
        WorkerAction::BeginDrain {
            expected: m.fence.clone(),
        },
    );
    let p = run(&drain, Some(&ready_m), None, None, 5);
    let drained = p.changed.unwrap();
    assert_eq!(drained.lifecycle, WorkerLifecycle::Draining);
    assert_eq!(drained.expires_at, ready_m.expires_at);
    assert!(!p.registration_changed);
    assert!(p.retired.is_none());
    let reopen = command(
        1,
        8,
        15,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: changed.registration_revision,
            registration_record_sha256: static_now.registration_record_sha256,
        },
    );
    rejection(
        run(&reopen, Some(&drained), None, None, 6),
        WorkerRejection::InvalidTransition,
    );
    let heartbeat = command(
        1,
        9,
        15,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 20_000,
        },
    );
    let renewed = run(&heartbeat, Some(&drained), None, None, 6)
        .changed
        .unwrap();
    assert_eq!(renewed.lifecycle, WorkerLifecycle::Draining);
    let refresh = command(
        1,
        10,
        16,
        WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(m.fence),
            registration: reg(1),
            lease_millis: 1000,
        },
    );
    assert_eq!(
        run(&refresh, Some(&renewed), None, None, 7)
            .changed
            .unwrap()
            .lifecycle,
        WorkerLifecycle::Draining
    );
}
#[test]
fn lifecycle_terminal_retains_fence_tombstone_and_exact_receipt_no_physical_claim() {
    let m = member();
    // Expired exact worker may report terminal membership, but no credential or
    // task ownership is created; the old lease deadline remains unchanged.
    let withdraw = command(
        1,
        2,
        21,
        WorkerAction::Unregister {
            expected: m.fence.clone(),
        },
    );
    let p = run(&withdraw, Some(&m), None, None, 2);
    let terminal = p.changed.unwrap();
    let retired = p.retired.unwrap();
    assert_eq!(terminal.lifecycle, WorkerLifecycle::Retired);
    assert_eq!(terminal.fence, m.fence);
    assert_eq!(terminal.expires_at, m.expires_at);
    assert_eq!(retired.fence, m.fence);
    assert_eq!(retired.retired_revision, 2);
    assert!(!p.registration_changed);
    let quota = p.new_worker_budget.unwrap();
    assert_eq!(quota.used_members, 1);
    assert_eq!(quota.used_retired_identities, 1);
    let replay = run(
        &withdraw,
        Some(&terminal),
        Some(&p.receipt),
        Some(&retired),
        3,
    );
    assert_eq!(replay.receipt, p.receipt);
    assert!(replay.changed.is_none() && !replay.persist_receipt);
    let stale = command(
        1,
        3,
        22,
        WorkerAction::BeginDrain {
            expected: m.fence.clone(),
        },
    );
    rejection(
        run(&stale, Some(&terminal), None, Some(&retired), 3),
        WorkerRejection::Fenced,
    );
    let absent = command(1, 4, 22, WorkerAction::Unregister { expected: m.fence });
    rejection(run(&absent, None, None, None, 3), WorkerRejection::Absent);
}
#[test]
fn lifecycle_command_roundtrip_stale_fence_full_quota_no_terminal_mutation() {
    use crate::command_model::TypedCommand;
    let m = member();
    let (_, lease) = m.split_records().unwrap();
    let actions = [
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: m.registration_revision,
            registration_record_sha256: lease.registration_record_sha256,
        },
        WorkerAction::BeginDrain {
            expected: m.fence.clone(),
        },
        WorkerAction::Unregister {
            expected: m.fence.clone(),
        },
    ];
    for (n, action) in actions.into_iter().enumerate() {
        let c = command(1, 2 + n as u8, 11, action);
        let typed = TypedCommand::Worker(c);
        let bytes = typed.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(
                &bytes,
                FEATURE_WORKER_REGISTRY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::watch_model::FEATURE_WATCH_JOURNAL
                    | crate::root_directory_model::FEATURE_ROOT_DIRECTORY,
                1,
                32768
            )
            .unwrap(),
            typed
        );
    }
    let mut stale = m.fence.clone();
    stale.token += 1;
    let drain = command(1, 5, 11, WorkerAction::BeginDrain { expected: stale });
    rejection(
        run(&drain, Some(&m), None, None, 2),
        WorkerRejection::Fenced,
    );
    let expired = command(
        1,
        6,
        20,
        WorkerAction::MarkReady {
            expected: m.fence.clone(),
            registration_revision: m.registration_revision,
            registration_record_sha256: lease.registration_record_sha256,
        },
    );
    rejection(
        run(&expired, Some(&m), None, None, 2),
        WorkerRejection::Fenced,
    );
    let withdraw = command(
        1,
        7,
        11,
        WorkerAction::Unregister {
            expected: m.fence.clone(),
        },
    );
    let mut b = worker_budget(Some(&m), None);
    b.max_bytes = b.used_bytes;
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: Some(&m),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &b,
        },
        &withdraw,
        2,
    )
    .unwrap();
    rejection(p, WorkerRejection::Capacity);
    let b = worker_budget(Some(&m), None);
    let mut rb = receipt_budget();
    rb.max_count = 1;
    rb.used_count = 1;
    rb.used_bytes = 100;
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: Some(&m),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &rb,
            worker_budget: &b,
        },
        &withdraw,
        2,
    )
    .unwrap();
    assert_eq!(p.receipt.outcome, WorkerOutcome::NotAdmitted);
    assert!(!p.persist_receipt && p.changed.is_none() && p.retired.is_none());
}
