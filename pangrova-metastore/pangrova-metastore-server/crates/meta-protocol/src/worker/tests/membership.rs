//! Worker membership contracts.
use super::super::{
    plan_worker_mutation, RegisterMode, StageMode, StagePreparation, WorkerAction, WorkerInput,
    WorkerLifecycle, WorkerOutcome, WorkerReceipt, WorkerRejection, WorkerRetiredIdentity,
};
use super::{
    command, initial, member, receipt_budget, reg, rejection, route, run, t, worker_budget,
};

#[test]
fn initial_row_is_registered_not_ready_and_immutable_ack() {
    let p = run(&initial(), None, None, None, 1);
    let m = p.changed.unwrap();
    assert_eq!(m.registration, reg(1));
    assert_eq!(m.fence.generation, 1);
    assert_eq!(m.fence.token, 1);
    assert_eq!(m.lifecycle, WorkerLifecycle::Registered);
    assert_eq!(m.registered_at, t(10));
    assert_eq!(m.expires_at, t(20));
    let (_, lease) = m.split_records().unwrap();
    let WorkerOutcome::Member {
        registration_payload_sha256,
        registration_record_sha256,
        registration_revision,
        ..
    } = &p.receipt.outcome
    else {
        panic!("missing exact membership receipt")
    };
    assert_ne!(registration_payload_sha256, registration_record_sha256);
    assert_eq!(
        *registration_record_sha256,
        lease.registration_record_sha256
    );
    assert_eq!(*registration_revision, m.registration_revision);
    assert!(p.persist_receipt && p.registration_changed);
    assert_eq!(p.new_clock_floor, Some(t(10)));
    let bytes = p.receipt.canonical_bytes(8192).unwrap();
    assert_eq!(
        WorkerReceipt::decode_canonical(&bytes, 8192).unwrap(),
        p.receipt
    );
    let mut replay = initial();
    replay.observed_at = t(30);
    let again = run(&replay, Some(&m), Some(&p.receipt), None, 2);
    assert_eq!(again.receipt, p.receipt);
    assert!(again.changed.is_none() && !again.persist_receipt && again.new_clock_floor.is_none());
}
#[test]
fn exact_renewal_no_static_mutation_no_replay_extension_and_conflict() {
    let mut m = member();
    m.lifecycle = WorkerLifecycle::Ready;
    let c = command(
        1,
        2,
        11,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 30_000,
        },
    );
    let p = run(&c, Some(&m), None, None, 2);
    let next = p.changed.unwrap();
    assert!(!p.registration_changed);
    assert_eq!(next.registration_revision, m.registration_revision);
    assert_eq!(next.fence, m.fence);
    assert_eq!(next.registration, m.registration);
    assert_eq!(next.lifecycle, m.lifecycle);
    assert_eq!(next.expires_at, t(41));
    let WorkerOutcome::Member {
        registration_revision,
        registration_record_sha256,
        ..
    } = &p.receipt.outcome
    else {
        panic!("missing renewed membership")
    };
    assert_eq!(*registration_revision, m.registration_revision);
    assert_eq!(
        *registration_record_sha256,
        m.split_records().unwrap().1.registration_record_sha256
    );
    let mut retry = c.clone();
    retry.observed_at = t(12);
    let r = run(&retry, Some(&next), Some(&p.receipt), None, 3);
    assert_eq!(r.receipt, p.receipt);
    assert!(!r.persist_receipt && r.changed.is_none());
    let conflict = command(
        1,
        2,
        12,
        WorkerAction::Renew {
            expected: m.fence,
            lease_millis: 40_000,
        },
    );
    let r = run(&conflict, Some(&next), Some(&p.receipt), None, 3);
    assert!(!r.persist_receipt);
    rejection(r, WorkerRejection::Conflict);
}
#[test]
fn replacement_live_exact_predecessor_retains_tombstone_prevents_reanimation() {
    let m = member();
    let replace = command(
        2,
        2,
        11,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(m.fence.clone()),
            registration: reg(2),
            lease_millis: 5000,
        },
    );
    let p = run(&replace, Some(&m), None, None, 2);
    let new = p.changed.unwrap();
    let dead = p.retired.unwrap();
    assert_eq!(new.fence.generation, 2);
    assert_eq!(new.fence.token, 2);
    assert_eq!(new.lifecycle, WorkerLifecycle::Registered);
    assert_eq!(new.expires_at, t(16));
    assert_eq!(dead.fence, m.fence);
    assert_eq!(dead.retired_revision, 2);
    let raw = dead.canonical_bytes().unwrap();
    assert_eq!(WorkerRetiredIdentity::decode_canonical(&raw).unwrap(), dead);
    let old = command(
        1,
        3,
        12,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 2000,
        },
    );
    rejection(
        run(&old, Some(&new), None, Some(&dead), 3),
        WorkerRejection::Fenced,
    );
    let recycle = command(
        1,
        4,
        12,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(new.fence.clone()),
            registration: reg(1),
            lease_millis: 2000,
        },
    );
    rejection(
        run(&recycle, Some(&new), None, Some(&dead), 3),
        WorkerRejection::Fenced,
    );
    let stale = command(
        3,
        5,
        12,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(m.fence),
            registration: reg(3),
            lease_millis: 2000,
        },
    );
    rejection(
        run(&stale, Some(&new), None, None, 3),
        WorkerRejection::Fenced,
    );
}
#[test]
fn expired_and_retired_do_not_resume_but_fresh_exact_replace_can() {
    let mut m = member();
    let r = command(
        1,
        2,
        20,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 2000,
        },
    );
    rejection(run(&r, Some(&m), None, None, 2), WorkerRejection::Fenced);
    let r = command(
        1,
        3,
        20,
        WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(m.fence.clone()),
            registration: reg(1),
            lease_millis: 2000,
        },
    );
    rejection(run(&r, Some(&m), None, None, 2), WorkerRejection::Fenced);
    let u = command(
        1,
        4,
        21,
        WorkerAction::Unregister {
            expected: m.fence.clone(),
        },
    );
    let p = run(&u, Some(&m), None, None, 2);
    m = p.changed.unwrap();
    let dead = p.retired.unwrap();
    let r = command(
        1,
        5,
        22,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 2000,
        },
    );
    rejection(
        run(&r, Some(&m), None, Some(&dead), 3),
        WorkerRejection::Fenced,
    );
    let r = command(
        2,
        6,
        22,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(m.fence.clone()),
            registration: reg(2),
            lease_millis: 2000,
        },
    );
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(21),
            current: Some(&m),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: Some(&dead),
            receipt_budget: &receipt_budget(),
            worker_budget: &worker_budget(Some(&m), Some(&dead)),
        },
        &r,
        3,
    )
    .unwrap();
    assert_eq!(p.changed.unwrap().fence.generation, 2);
    assert!(p.retired.is_none());
}
#[test]
fn exact_refresh_allows_static_updates_preserves_fence_and_immutable_stage() {
    let mut first = reg(1);
    first.copy_tls_port = 8093;
    first.stage = Some(StagePreparation {
        mode: StageMode::ExactVersioned,
        backend_scope: [5; 32],
        max_source_bytes: 123,
        allowed_mime_types: vec!["image/png".into()],
    });
    let c = command(
        1,
        1,
        10,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: first.clone(),
            lease_millis: 10_000,
        },
    );
    let m = run(&c, None, None, None, 1).changed.unwrap();
    let mut reg = first.clone();
    reg.host = "worker-2.example".into();
    reg.rack_id = None;
    reg.cdc_ingest_supported = true;
    let c = command(
        1,
        2,
        11,
        WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(m.fence.clone()),
            registration: reg.clone(),
            lease_millis: 1000,
        },
    );
    let n = run(&c, Some(&m), None, None, 2).changed.unwrap();
    assert_eq!(n.registration_revision, 2);
    assert_eq!(n.registration, reg);
    assert_eq!(n.fence, m.fence);
    assert_eq!(n.registered_at, m.registered_at);
    assert_eq!(n.expires_at, m.expires_at);
    reg.stage.as_mut().unwrap().max_source_bytes += 1;
    let c = command(
        1,
        3,
        12,
        WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(n.fence.clone()),
            registration: reg,
            lease_millis: 1000,
        },
    );
    rejection(run(&c, Some(&n), None, None, 3), WorkerRejection::Fenced);
}
#[test]
fn absent_stale_route_floor_lease_capacity_and_fence_overflow() {
    let m = member();
    let c = command(
        1,
        2,
        11,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 70_000,
        },
    );
    let p = run(&c, None, None, None, 2);
    assert_eq!(p.new_clock_floor, Some(t(11)));
    rejection(p, WorkerRejection::Absent);
    let p = run(&c, Some(&m), None, None, 2);
    assert_eq!(p.new_clock_floor, Some(t(11)));
    rejection(p, WorkerRejection::Capacity);
    let mut foreign = route();
    foreign.authority_epoch += 1;
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &foreign,
            activation_version: 1,
            clock_floor: t(1),
            current: Some(&m),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &worker_budget(Some(&m), None),
        },
        &c,
        2,
    )
    .unwrap();
    assert!(!p.persist_receipt);
    rejection(p, WorkerRejection::StaleRoute);
    assert!(plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(12),
            current: Some(&m),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &worker_budget(Some(&m), None)
        },
        &c,
        2
    )
    .is_err());
    let mut exhausted = m;
    exhausted.fence.token = i64::MAX;
    let c = command(
        2,
        3,
        12,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(exhausted.fence.clone()),
            registration: reg(2),
            lease_millis: 1000,
        },
    );
    rejection(
        run(&c, Some(&exhausted), None, None, 2),
        WorkerRejection::Capacity,
    );
}
