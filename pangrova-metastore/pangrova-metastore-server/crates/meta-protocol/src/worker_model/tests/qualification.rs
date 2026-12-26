//! Worker qualification contracts.
use super::super::{
    plan_worker_mutation, require_full_worker_receipt_policy, WorkerAction,
    WorkerAdmissionAuthority, WorkerFence, WorkerIdentity, WorkerInput, WorkerMember,
    WorkerOutcome, WorkerReceipt, WorkerRegistration, WorkerRegistrationRecord, WorkerRejection,
    MAX_WORKER_MEMBER_RECEIPT_PAYLOAD, MAX_WORKER_MEMBER_RECEIPT_STORAGE,
};
use super::{command, id, initial, receipt_budget, rejection, route, t, worker_budget};
use crate::state_model::{self, ReceiptBudget};
use sha2::{Digest, Sha256};

#[test]
fn admin_qualified_pool_is_static_immutable_and_receipt_echo_not_worker_intent() {
    let c = initial();
    let route = route();
    let receipts = receipt_budget();
    let budget = worker_budget(None, None);
    let input = WorkerInput {
        qualified_worker_pool_id: Some("gpu:地"),
        route: &route,
        activation_version: 1,
        clock_floor: t(1),
        current: None,
        receipt: None,
        prior_retired_identity: None,
        displaced_retired_identity: None,
        receipt_budget: &receipts,
        worker_budget: &budget,
    };
    let qualified = plan_worker_mutation(input, &c, 1).unwrap();
    let member = qualified.changed.unwrap();
    let none = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            ..input
        },
        &c,
        1,
    )
    .unwrap()
    .changed
    .unwrap();
    assert_eq!(member.registration, none.registration);
    assert_ne!(
        member.split_records().unwrap().1.registration_record_sha256,
        none.split_records().unwrap().1.registration_record_sha256
    );
    let WorkerOutcome::Member {
        qualified_worker_pool_id,
        ..
    } = &qualified.receipt.outcome
    else {
        panic!("missing exact receipt")
    };
    assert_eq!(qualified_worker_pool_id.as_deref(), Some("gpu:地"));
    let stored = qualified.receipt.canonical_bytes(8192).unwrap();
    assert_eq!(
        WorkerReceipt::decode_canonical(&stored, 8192).unwrap(),
        qualified.receipt
    );
    let (r, l) = member.split_records().unwrap();
    assert_eq!(
        WorkerMember::join_records(
            WorkerRegistrationRecord::decode(&r.encode().unwrap()).unwrap(),
            l
        )
        .unwrap(),
        member
    );
    let next = command(
        1,
        2,
        11,
        WorkerAction::Renew {
            expected: member.fence.clone(),
            lease_millis: 10000,
        },
    );
    let budget = worker_budget(Some(&member), None);
    let input = WorkerInput {
        worker_budget: &budget,
        current: Some(&member),
        ..input
    };
    let accepted = plan_worker_mutation(input, &next, 2).unwrap();
    assert_eq!(
        accepted.changed.unwrap().qualified_worker_pool_id,
        member.qualified_worker_pool_id
    );
    let changed = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: Some("other"),
            ..input
        },
        &next,
        2,
    )
    .unwrap();
    rejection(changed, WorkerRejection::QualificationMismatch);
    let replay = plan_worker_mutation(
        WorkerInput {
            receipt: Some(&qualified.receipt),
            ..input
        },
        &c,
        2,
    )
    .unwrap();
    assert_eq!(replay.receipt, qualified.receipt);
    assert!(replay.changed.is_none());
    assert!(plan_worker_mutation(
        WorkerInput {
            receipt: Some(&qualified.receipt),
            qualified_worker_pool_id: None,
            ..input
        },
        &c,
        2
    )
    .is_err());
    assert!(plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: Some(""),
            ..input
        },
        &next,
        2
    )
    .is_err());
}

#[test]
fn maximum_worker_pool_receipt_exact_capacity_boundary() {
    let mut c = initial();
    c.intent.identity.worker_id = "😀".repeat(128);
    c.intent.operation_id = vec![1; 128];
    if let WorkerAction::Register { registration, .. } = &mut c.intent.action {
        registration.identity = c.intent.identity.clone();
    }
    c.intent_sha256 = c.intent.digest().unwrap();
    let pool = "🟢".repeat(255);
    let route = route();
    let receipts = receipt_budget();
    let budget = worker_budget(None, None);
    let input = WorkerInput {
        qualified_worker_pool_id: Some(&pool),
        route: &route,
        activation_version: 1,
        clock_floor: t(1),
        current: None,
        receipt: None,
        prior_retired_identity: None,
        displaced_retired_identity: None,
        receipt_budget: &receipts,
        worker_budget: &budget,
    };
    let full = plan_worker_mutation(input, &c, 1).unwrap();
    assert!(full.changed.is_some());
    let bytes = full.receipt.canonical_bytes(8192).unwrap();
    assert_eq!(bytes.len(), MAX_WORKER_MEMBER_RECEIPT_PAYLOAD);
    let stored = state_model::operation_receipt_storage_bytes(
        &route.scope_id,
        &state_model::OperationReceipt::Worker(full.receipt.clone()),
        8192,
    )
    .unwrap();
    assert_eq!(stored, MAX_WORKER_MEMBER_RECEIPT_STORAGE);
    println!(
        "MAX_WORKER_MEMBER_RECEIPT_PAYLOAD={} STORAGE={}",
        bytes.len(),
        stored
    );
    let exact = ReceiptBudget {
        max_receipt_payload: bytes.len() as u32,
        ..receipts
    };
    assert_eq!(
        plan_worker_mutation(
            WorkerInput {
                receipt_budget: &exact,
                ..input
            },
            &c,
            1
        )
        .unwrap()
        .receipt,
        full.receipt
    );
    let too_small = ReceiptBudget {
        max_receipt_payload: exact.max_receipt_payload - 1,
        ..receipts
    };
    assert!(require_full_worker_receipt_policy(&exact).is_ok());
    assert!(require_full_worker_receipt_policy(&too_small).is_err());
    rejection(
        plan_worker_mutation(
            WorkerInput {
                receipt_budget: &too_small,
                ..input
            },
            &c,
            1,
        )
        .unwrap(),
        WorkerRejection::Capacity,
    );
    let no_room = ReceiptBudget {
        max_bytes: stored - 1,
        ..exact
    };
    assert!(require_full_worker_receipt_policy(&no_room).is_err());
    let denied = plan_worker_mutation(
        WorkerInput {
            receipt_budget: &no_room,
            ..input
        },
        &c,
        1,
    )
    .unwrap();
    assert_eq!(denied.receipt.outcome, WorkerOutcome::NotAdmitted);
    assert!(!denied.persist_receipt && denied.changed.is_none());
    let room = ReceiptBudget {
        max_bytes: stored,
        ..exact
    };
    assert!(require_full_worker_receipt_policy(&room).is_ok());
    assert!(plan_worker_mutation(
        WorkerInput {
            receipt_budget: &room,
            ..input
        },
        &c,
        1
    )
    .unwrap()
    .changed
    .is_some());
}

#[test]
fn qualified_pool_reciprocal_static_digest_golden() {
    let identity = WorkerIdentity {
        worker_id: "a".into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
        incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
    };
    let registration = WorkerRegistration {
        identity: identity.clone(),
        host: "worker.example".into(),
        http_port: 8090,
        transport_port: 8091,
        protocol_version: 2,
        rack_id: None,
        data_locality: vec![],
        result_port: 0,
        capability_inventory: vec![8, 2],
        copy_tls_port: 0,
        shuffle: None,
        cdc_ingest_supported: false,
        stage: None,
    };
    let record = WorkerRegistrationRecord {
        qualified_worker_pool_id: Some("gpu/生产-🟢".into()),
        fence: WorkerFence {
            identity,
            generation: 1,
            token: 1,
        },
        revision: 1,
        registration,
        registered_at: t(1),
    };
    let raw = record.canonical_bytes().unwrap();
    let digest: [u8; 32] = Sha256::digest(raw).into();
    let hex = digest
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    assert_eq!(
        hex,
        "2002a452c11eb746e0ad6ff32cfb27a7740fc1c068a63569f8bc27510b927759"
    );
    println!("POOL_STATIC_SHA={hex}");
}

#[test]
fn new_worker_scope_provision_rejects_unserviceable_complete_receipt_policy() {
    use crate::{
        coordinator_model::CoordinatorRegistryBudget,
        immutable_root_ref::ObjectProvider,
        receipt::archive::transfer::ArchiveNamespace,
        root_scope_model::{RegistryProvisionPolicy, RootScopeIntent, RootScopeSpec},
    };
    let min = ReceiptBudget {
        max_roster_anchors: 1,
        max_receipt_payload: MAX_WORKER_MEMBER_RECEIPT_PAYLOAD as u32,
        max_count: 1,
        max_bytes: MAX_WORKER_MEMBER_RECEIPT_STORAGE,
        used_count: 0,
        used_bytes: 0,
        reserved_count: 0,
        reserved_bytes: 0,
    };
    let mut spec = RootScopeSpec {
        policy: RegistryProvisionPolicy::Worker {
            budget: worker_budget(None, None),
            watch_events: 8,
        },
        receipt_budget: min,
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            key_prefix: "fixture/worker".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let digest = |spec: RootScopeSpec| {
        RootScopeIntent {
            operation_id: b"p".to_vec(),
            administrator_certificate: [7; 32],
            administrator_revision: 1,
            absolute_deadline: t(1000),
            spec,
        }
        .digest()
    };
    assert!(digest(spec.clone()).is_ok());
    spec.receipt_budget.max_receipt_payload -= 1;
    assert!(digest(spec.clone()).is_err());
    spec.receipt_budget = min;
    spec.receipt_budget.max_bytes -= 1;
    assert!(digest(spec.clone()).is_err());
    spec.receipt_budget = ReceiptBudget {
        max_receipt_payload: 774,
        max_bytes: 1024,
        ..min
    };
    spec.policy = RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget {
        max_lease_ms: 60000,
        max_members: 2,
        max_retired: 2,
        max_credentials: 4,
        max_bytes: 65536,
        members: 0,
        retired: 0,
        credentials: 0,
        bytes: 0,
    });
    assert!(digest(spec).is_ok());
}

#[test]
fn authority_exact_current_worker_role_identity_route_process_and_immutable_intent() {
    use crate::root_directory_model::{
        RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
    };
    let mut c = initial();
    let mut root = c.route.clone();
    root.scope_id = ROOT_DIRECTORY_SCOPE.to_vec();
    root.authority_epoch = 9;
    let identity = c.intent.identity.clone();
    let actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: c.route.cluster_incarnation.clone(),
        certificate_sha256: [7; 32],
        role: RootActorRole::Worker,
        logical_id: identity.worker_id.clone(),
        process_incarnation: identity.incarnation_id.clone(),
        worker_admission_domain_id: Some(identity.admission_domain_id.clone()),
        root_authority_epoch: root.authority_epoch,
        registry_authority_epoch: c.route.authority_epoch,
        active: true,
        allowed_scopes: vec![c.route.scope_id.clone()],
    };
    let process = RootActorProcess::for_actor(&actor).unwrap();
    c.authority = WorkerAdmissionAuthority {
        certificate_sha256: actor.certificate_sha256,
        enrollment_revision: 5,
        enrollment_sha256: Sha256::digest(actor.encode(5).unwrap()).into(),
        root_authority_epoch: root.authority_epoch,
        registry_authority_epoch: c.route.authority_epoch,
        permanent_process_sha256: Sha256::digest(process.encode(5).unwrap()).into(),
    };
    let a = &c.authority;
    assert!(a
        .matches_current(&identity, &root, &c.route, 5, &actor, 5, &process)
        .unwrap());
    assert_eq!(c.intent.digest().unwrap(), c.intent_sha256);
    let mut wrong = id(2);
    assert!(!a
        .matches_current(&wrong, &root, &c.route, 5, &actor, 5, &process)
        .unwrap());
    wrong = identity.clone();
    wrong.admission_domain_id = id(2).incarnation_id;
    assert!(!a
        .matches_current(&wrong, &root, &c.route, 5, &actor, 5, &process)
        .unwrap());
    let mut revoked = actor.clone();
    revoked.active = false;
    assert!(!a
        .matches_current(&identity, &root, &c.route, 6, &revoked, 5, &process)
        .unwrap());
    let mut wrong_group = root.clone();
    wrong_group.group_id = b"other".to_vec();
    assert!(!a
        .matches_current(&identity, &wrong_group, &c.route, 5, &actor, 5, &process)
        .unwrap());
    assert!(!a
        .matches_current(&identity, &root, &c.route, 5, &actor, 6, &process)
        .unwrap());
    let mut foreign_cert = process.clone();
    foreign_cert.certificate_sha256 = [8; 32];
    assert!(!a
        .matches_current(&identity, &root, &c.route, 5, &actor, 5, &foreign_cert)
        .unwrap());
    let mut wrong_role = actor.clone();
    wrong_role.role = RootActorRole::Coordinator;
    wrong_role.allowed_scopes = vec![crate::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec()];
    wrong_role.worker_admission_domain_id = None;
    let wrong_role_process = RootActorProcess::for_actor(&wrong_role).unwrap();
    assert!(!a
        .matches_current(
            &identity,
            &root,
            &c.route,
            5,
            &wrong_role,
            5,
            &wrong_role_process
        )
        .unwrap());
    let mut altered = c.clone();
    altered.authority.enrollment_sha256[0] ^= 1;
    assert_eq!(altered.intent.digest().unwrap(), c.intent_sha256);
    assert!(!altered
        .authority
        .matches_current(&identity, &root, &c.route, 5, &actor, 5, &process)
        .unwrap());
}
