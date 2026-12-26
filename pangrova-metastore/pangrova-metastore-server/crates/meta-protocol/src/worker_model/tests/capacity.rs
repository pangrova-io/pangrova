//! Worker capacity contracts.
use super::super::budget::member_storage_bytes;
use super::super::{
    plan_worker_mutation, RegisterMode, StageMode, StagePreparation, WorkerAction, WorkerInput,
    WorkerLifecycle, WorkerOutcome, WorkerRegistryBudget, WorkerRejection, WorkerRetiredIdentity,
    MAX_INVENTORY, MAX_METADATA, MIN_WORKER_RECEIPT_PAYLOAD,
};
use super::{command, initial, member, receipt_budget, reg, rejection, route, t, worker_budget};
use crate::state_model::ReceiptBudget;

#[test]
fn receipt_budget_and_registration_limits_before_mutation() {
    let mut c = initial();
    c.intent.identity.worker_id = "😀".repeat(128);
    c.intent.operation_id = vec![1; 128];
    if let WorkerAction::Register { registration, .. } = &mut c.intent.action {
        registration.identity = c.intent.identity.clone();
    }
    c.intent_sha256 = c.intent.digest().unwrap();
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: None,
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &ReceiptBudget {
                max_receipt_payload: MIN_WORKER_RECEIPT_PAYLOAD as u32,
                ..receipt_budget()
            },
            worker_budget: &worker_budget(None, None),
        },
        &c,
        1,
    )
    .unwrap();
    assert_eq!(
        p.receipt
            .canonical_bytes(MIN_WORKER_RECEIPT_PAYLOAD)
            .unwrap()
            .len(),
        MIN_WORKER_RECEIPT_PAYLOAD
    );
    assert!(p.persist_receipt);
    rejection(p, WorkerRejection::Capacity);
    let mut b = reg(1);
    b.capability_inventory = vec![0; MAX_INVENTORY + 1];
    assert!(b.append(&mut Vec::new()).is_err());
    let mut b = reg(1);
    b.data_locality = vec!["x".repeat(MAX_METADATA)];
    assert!(b.append(&mut Vec::new()).is_err());
    let mut b = reg(1);
    b.stage = Some(StagePreparation {
        mode: StageMode::ExactVersioned,
        backend_scope: [0; 32],
        max_source_bytes: 1,
        allowed_mime_types: vec!["image/png".into()],
    });
    assert!(b.append(&mut Vec::new()).is_err());
}

#[test]
fn committed_scope_receipt_full_is_not_admitted_and_replay_still_exact() {
    let c = initial();
    let mut rb = receipt_budget();
    rb.max_count = 1;
    let wb = worker_budget(None, None);
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: None,
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &rb,
            worker_budget: &wb,
        },
        &c,
        1,
    )
    .unwrap();
    let next_rb = p.new_receipt_budget.unwrap();
    let next_wb = p.new_worker_budget.unwrap();
    let m = p.changed.unwrap();
    assert_eq!(next_rb.used_count, 1);
    assert!(next_rb.used_bytes > 0);
    assert_eq!(next_wb.used_members, 1);
    assert_eq!(
        next_wb.used_bytes,
        member_storage_bytes(&route().scope_id, &m).unwrap()
    );
    let replay = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(10),
            current: Some(&m),
            receipt: Some(&p.receipt),
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &next_rb,
            worker_budget: &next_wb,
        },
        &c,
        2,
    )
    .unwrap();
    assert_eq!(replay.receipt, p.receipt);
    assert!(!replay.persist_receipt && replay.changed.is_none());
    let renew = command(
        1,
        2,
        11,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 20000,
        },
    );
    let denied = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(10),
            current: Some(&m),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &next_rb,
            worker_budget: &next_wb,
        },
        &renew,
        2,
    )
    .unwrap();
    assert_eq!(denied.receipt.outcome, WorkerOutcome::NotAdmitted);
    assert!(
        denied.changed.is_none()
            && !denied.persist_receipt
            && denied.new_receipt_budget.is_none()
            && denied.new_worker_budget.is_none()
    );
    assert_eq!(denied.new_clock_floor, Some(t(11)));
}
#[test]
fn committed_worker_member_and_tombstone_caps_and_preexisting_exact_tombstone() {
    let c = initial();
    let mut b = worker_budget(None, None);
    b.max_bytes = 1;
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: None,
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &b,
        },
        &c,
        1,
    )
    .unwrap();
    assert!(p.new_worker_budget.is_none());
    rejection(p, WorkerRejection::Capacity);
    let mut old = member();
    old.lifecycle = WorkerLifecycle::Retired;
    let dead = WorkerRetiredIdentity {
        fence: old.fence.clone(),
        retired_revision: 2,
    };
    let mut b = worker_budget(Some(&old), Some(&dead));
    b.max_retired_identities = 1;
    assert_eq!(
        WorkerRegistryBudget::decode_canonical(&b.canonical_bytes().unwrap()).unwrap(),
        b
    );
    let c = command(
        2,
        2,
        12,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(old.fence.clone()),
            registration: reg(2),
            lease_millis: 5000,
        },
    );
    assert!(plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: Some(&old),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &b
        },
        &c,
        3
    )
    .is_err());
    let p = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: Some(&old),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: Some(&dead),
            receipt_budget: &receipt_budget(),
            worker_budget: &b,
        },
        &c,
        3,
    )
    .unwrap();
    let next = p.changed.unwrap();
    assert_eq!(next.fence.generation, 2);
    assert!(p.retired.is_none());
    let updated = p.new_worker_budget.unwrap_or(b);
    assert_eq!(updated.used_retired_identities, 1);
    assert_eq!(updated.used_members, 1);
}
