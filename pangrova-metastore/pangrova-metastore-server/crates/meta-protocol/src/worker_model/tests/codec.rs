//! Worker codec contracts.
use super::super::{
    lease_key, lease_key_by_id, plan_worker_mutation, registration_key, registration_key_by_id,
    registration_range, retired_identity_key, validate_worker_relative_record, worker_budget_key,
    WorkerAction, WorkerCommand, WorkerFence, WorkerInput, WorkerIntent, WorkerLeaseRecord,
    WorkerMember, WorkerOutcome, WorkerReceipt, WorkerRegistrationRecord, WorkerRegistryBudget,
    WorkerRejection, WorkerRetiredIdentity, WORKER_REGISTRY_SCOPE,
};
use super::{command, id, initial, member, receipt_budget, route, run, t, worker_budget};
use crate::command_model::framed;
use crate::state_model;

#[test]
fn rejected_receipt_exact_identity_owned_even_without_member_fence() {
    let c = command(
        1,
        8,
        10,
        WorkerAction::Renew {
            expected: WorkerFence {
                identity: id(1),
                generation: 1,
                token: 1,
            },
            lease_millis: 1000,
        },
    );
    let receipt = run(&c, None, None, None, 1).receipt;
    assert_eq!(receipt.identity, c.intent.identity);
    assert!(matches!(
        receipt.outcome,
        WorkerOutcome::Rejected(WorkerRejection::Absent)
    ));
    assert_eq!(
        WorkerReceipt::decode(&receipt.encode(8192).unwrap(), 8192).unwrap(),
        receipt
    );
    let mut foreign = receipt.clone();
    foreign.identity = id(2);
    let mut occupied = receipt_budget();
    occupied.used_count = 1;
    occupied.used_bytes = state_model::operation_receipt_storage_bytes(
        &c.intent.scope_id,
        &state_model::OperationReceipt::Worker(foreign.clone()),
        8192,
    )
    .unwrap();
    assert!(plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &c.route,
            activation_version: 1,
            clock_floor: t(10),
            current: None,
            receipt: Some(&foreign),
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &occupied,
            worker_budget: &worker_budget(None, None)
        },
        &c,
        2
    )
    .is_err());
}
#[test]
fn canonical_payload_strict_trailing_tamper_wrong_scope_and_microtime() {
    let c = initial();
    let raw = c.encode_payload(1 << 20).unwrap();
    assert_eq!(WorkerCommand::decode_payload(&raw, 1, 1 << 20).unwrap(), c);
    let mut extra = raw.clone();
    extra.push(0);
    assert!(WorkerCommand::decode_payload(&extra, 1, 1 << 20).is_err());
    let mut bad = raw.clone();
    let end = bad.len();
    bad[end - 121 - 13] ^= 1;
    assert!(WorkerCommand::decode_payload(&bad, 1, 1 << 20).is_err());
    let mut wrong = c.clone();
    wrong.route.scope_id = b"other".to_vec();
    assert!(wrong.validate().is_err());
    wrong.intent.scope_id = b"other".to_vec();
    assert!(wrong.intent.digest().is_err());
    assert!(registration_key(1, b"other", &id(1)).is_err());
    assert!(lease_key(1, b"other", &id(1)).is_err());
    assert!(retired_identity_key(1, b"other", &id(1)).is_err());
    assert!(worker_budget_key(1, b"other").is_err());
    let mut wrong = c.clone();
    wrong.observed_at.nano = 1;
    assert!(wrong.validate().is_err());
    assert!(WorkerCommand::decode_payload(&raw, 0, 1 << 20).is_err());
    assert!(c.encode_payload(16).is_err());
    assert_eq!(
        WorkerIntent::decode_canonical(&c.intent.canonical_bytes().unwrap()).unwrap(),
        c.intent
    );
}

#[test]
fn static_and_lease_records_exact_join_and_no_static_rewrite_on_heartbeat() {
    let m = member();
    let (static_old, lease_old) = m.split_records().unwrap();
    let s =
        WorkerRegistrationRecord::decode_canonical(&static_old.canonical_bytes().unwrap()).unwrap();
    let l = WorkerLeaseRecord::decode_canonical(&lease_old.canonical_bytes().unwrap()).unwrap();
    assert_eq!(WorkerMember::join_records(s, l).unwrap(), m);
    let c = command(
        1,
        2,
        11,
        WorkerAction::Renew {
            expected: m.fence.clone(),
            lease_millis: 20_000,
        },
    );
    let p = run(&c, Some(&m), None, None, 2);
    assert!(!p.registration_changed);
    let n = p.changed.unwrap();
    let (s, l) = n.split_records().unwrap();
    assert_eq!(s, static_old);
    assert_eq!(
        l.registration_record_sha256,
        lease_old.registration_record_sha256
    );
    assert_eq!(WorkerMember::join_records(s.clone(), l.clone()).unwrap(), n);
    let mut stale = s.clone();
    stale.registration.host = "different.example".into();
    assert!(WorkerMember::join_records(stale, l.clone()).is_err());
    let mut forged = l;
    forged.registration_revision += 1;
    assert!(WorkerMember::join_records(s, forged).is_err());
}

#[test]
fn original_unicode_worker_id_128_chars_no_nul_and_receipt_deadline_exact() {
    let mut identity = id(1);
    identity.worker_id = "界".repeat(128);
    assert!(identity.validate().is_ok());
    identity.worker_id.push('界');
    assert!(identity.validate().is_err());
    identity.worker_id = "worker\0A".into();
    assert!(identity.validate().is_err());
    let c = initial();
    let p = run(&c, None, None, None, 1);
    let m = p.changed.unwrap();
    let mut receipt = p.receipt;
    receipt.absolute_deadline = t(999);
    assert!(plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current: Some(&m),
            receipt: Some(&receipt),
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &worker_budget(Some(&m), None)
        },
        &c,
        2
    )
    .is_err());
}

#[test]
fn exact_typed_worker_envelopes_and_snapshot_relative_keys() {
    let c = initial();
    let p = run(&c, None, None, None, 1);
    let m = p.changed.unwrap();
    let (s, l) = m.split_records().unwrap();
    let a = s.encode().unwrap();
    let b = l.encode().unwrap();
    assert_eq!(WorkerRegistrationRecord::decode(&a).unwrap(), s);
    assert_eq!(WorkerLeaseRecord::decode(&b).unwrap(), l);
    assert!(WorkerLeaseRecord::decode(&a).is_err());
    let mut corrupt = b.clone();
    corrupt[20] ^= 1;
    assert!(WorkerLeaseRecord::decode(&corrupt).is_err());
    let exact_s = registration_key(8, &route().scope_id, &m.fence.identity).unwrap();
    let exact_l = lease_key(8, &route().scope_id, &m.fence.identity).unwrap();
    let vr = validate_worker_relative_record(false, &exact_s[9..], &a).unwrap();
    assert_eq!(vr.storage_bytes, (exact_s.len() + a.len()) as u64);
    assert!(validate_worker_relative_record(true, &exact_s[9..], &a).is_err());
    assert!(validate_worker_relative_record(false, &exact_l[9..], &a).is_err());
    let mut wrong_scope = vec![7, 1];
    framed(&mut wrong_scope, b"foreign").unwrap();
    framed(&mut wrong_scope, m.fence.identity.worker_id.as_bytes()).unwrap();
    assert!(validate_worker_relative_record(false, &wrong_scope, &a).is_err());
    let mut foreign = m.fence.identity.clone();
    foreign.worker_id = "foreign".into();
    let bad = registration_key(8, &route().scope_id, &foreign).unwrap();
    assert!(validate_worker_relative_record(false, &bad[9..], &a).is_err());
    let rr = p.receipt.encode(8192).unwrap();
    assert_eq!(WorkerReceipt::decode(&rr, 8192).unwrap(), p.receipt);
    let budget = p.new_worker_budget.unwrap();
    let raw = budget.encode(1).unwrap();
    assert_eq!(WorkerRegistryBudget::decode(&raw).unwrap(), (1, budget));
    assert!(budget.encode(0).is_err());
    let empty = worker_budget(None, None);
    assert_eq!(
        WorkerRegistryBudget::decode(&empty.encode(0).unwrap()).unwrap(),
        (0, empty)
    );
    let key = worker_budget_key(8, &route().scope_id).unwrap();
    assert!(validate_worker_relative_record(false, &key[9..], &raw).is_ok());
    let retired = WorkerRetiredIdentity {
        fence: m.fence,
        retired_revision: 2,
    };
    let raw = retired.encode().unwrap();
    let key = retired_identity_key(8, &route().scope_id, &retired.fence.identity).unwrap();
    assert!(validate_worker_relative_record(true, &key[9..], &raw).is_ok());
    assert!(validate_worker_relative_record(false, &key[9..], &raw).is_err());
}

#[test]
fn read_registration_range_and_point_use_exact_same_canonical_key() {
    let scope = WORKER_REGISTRY_SCOPE;
    let id = id(1);
    let (start, end) = registration_range(9, scope).unwrap();
    let key = registration_key(9, scope, &id).unwrap();
    assert_eq!(
        registration_key_by_id(9, scope, &id.worker_id).unwrap(),
        key
    );
    assert!(start < key && key < end);
    assert!(
        !(start <= lease_key(9, scope, &id).unwrap() && lease_key(9, scope, &id).unwrap() < end)
    );
    assert_eq!(
        lease_key_by_id(9, scope, &id.worker_id).unwrap(),
        lease_key(9, scope, &id).unwrap()
    );
    assert!(registration_key_by_id(9, scope, "worker\0A").is_err());
    assert!(registration_range(9, b"other").is_err());
}
