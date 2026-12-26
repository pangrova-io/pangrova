//! Framed metadata limits, receipt commitments and exact occupancy.
use super::super::registration::read_registration;
use super::super::{
    actual_record_bytes, lease_key, plan_worker_mutation, registration_key, RegisterMode,
    WorkerAction, WorkerCommand, WorkerInput, WorkerOutcome, MAX_INVENTORY, MAX_METADATA,
};
use super::{command, initial, member, receipt_budget, reg, t, worker_budget};
use crate::codec::{CodecError, Cursor};
use crate::command_model::framed;
use meta_common::digest::sha256;

#[test]
fn rejects_excess_locality_before_reading_or_allocating_the_payload() {
    let mut prefix = Vec::new();
    let registration = reg(1);
    registration.identity.append(&mut prefix).unwrap();
    framed(&mut prefix, registration.host.as_bytes()).unwrap();
    for port in [
        registration.http_port,
        registration.transport_port,
        registration.protocol_version,
    ] {
        prefix.extend(port.to_be_bytes());
    }
    prefix.push(0); // No rack.
    prefix.extend(2u32.to_be_bytes());
    prefix.extend(1u32.to_be_bytes());
    prefix.push(b'a');
    // Each string would fit by itself. The second frame crosses the
    // cumulative limit even before the remaining fields are available.
    prefix.extend((MAX_METADATA as u32 - 256).to_be_bytes());
    prefix.extend(b"untouched");
    let mut cursor = Cursor::new(&prefix);
    assert_eq!(read_registration(&mut cursor), Err(CodecError::Bounds));
    assert_eq!(cursor.rest, b"untouched");
}

#[test]
fn maximal_metadata_and_inventory_keep_their_independent_bounds() {
    let mut registration = reg(1);
    registration.rack_id = None;
    let fixed = 256
        + [
            &registration.identity.worker_id,
            &registration.identity.admission_domain_id,
            &registration.identity.incarnation_id,
            &registration.host,
        ]
        .iter()
        .map(|s| s.len() + 2)
        .sum::<usize>();
    registration.data_locality = vec!["x".repeat(MAX_METADATA - fixed - 4)];
    registration.capability_inventory = vec![7; MAX_INVENTORY];
    let mut bytes = Vec::new();
    registration.append(&mut bytes).unwrap();
    let mut cursor = Cursor::new(&bytes);
    assert_eq!(read_registration(&mut cursor).unwrap(), registration);
    cursor.finish().unwrap();
    registration.data_locality[0].push('x');
    let mut rejected = Vec::new();
    assert_eq!(registration.append(&mut rejected), Err(CodecError::Bounds));
    assert!(rejected.is_empty());
}

#[test]
fn payload_and_record_digests_and_budget_match_the_durable_pair() {
    let command = initial();
    let scope = &command.intent.scope_id;
    let plan = plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: Some("pool/测试"),
            current: None,
            route: &command.route,
            activation_version: 1,
            clock_floor: t(1),
            receipt: None,
            prior_retired_identity: None,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &worker_budget(None, None),
        },
        &command,
        1,
    )
    .unwrap();
    let member = plan.changed.unwrap();
    let WorkerOutcome::Member {
        registration_payload_sha256,
        registration_record_sha256,
        ..
    } = plan.receipt.outcome
    else {
        panic!("expected an admitted Worker registration");
    };
    let (registration, lease) = member.split_records().unwrap();
    let mut payload = Vec::new();
    member.registration.append(&mut payload).unwrap();
    assert_eq!(registration_payload_sha256, sha256(&payload));
    assert_eq!(
        registration_record_sha256,
        sha256(&registration.canonical_bytes().unwrap())
    );
    assert_eq!(lease.registration_record_sha256, registration_record_sha256);
    assert_ne!(registration_payload_sha256, registration_record_sha256);
    let static_size = actual_record_bytes(
        &registration_key(9, scope, &member.fence.identity).unwrap(),
        &registration.encode().unwrap(),
    )
    .unwrap();
    let lease_size = actual_record_bytes(
        &lease_key(9, scope, &member.fence.identity).unwrap(),
        &lease.encode().unwrap(),
    )
    .unwrap();
    assert_eq!(
        plan.new_worker_budget.unwrap().used_bytes,
        static_size + lease_size
    );
}

#[test]
fn changed_intent_or_enrollment_epoch_cannot_reuse_a_command_binding() {
    let mut cmd = initial();
    let original = cmd.intent_sha256;
    let WorkerAction::Register { registration, .. } = &mut cmd.intent.action else {
        unreachable!()
    };
    registration.capability_inventory.push(0);
    assert_eq!(cmd.validate(), Err(CodecError::Inconsistent));
    assert_eq!(cmd.encode_payload(1 << 20), Err(CodecError::Inconsistent));
    cmd.intent_sha256 = cmd.intent.digest().unwrap();
    assert_ne!(cmd.intent_sha256, original);
    let raw = cmd.encode_payload(1 << 20).unwrap();
    assert_eq!(
        WorkerCommand::decode_payload(&raw, 1, 1 << 20).unwrap(),
        cmd
    );
    cmd.authority.registry_authority_epoch += 1;
    assert_eq!(cmd.encode_payload(1 << 20), Err(CodecError::Inconsistent));
}

#[test]
fn lease_only_renewal_keeps_the_exact_charge_and_rejects_an_undercharged_row() {
    let prior = member();
    let renew = command(
        1,
        2,
        11,
        WorkerAction::Renew {
            expected: prior.fence.clone(),
            lease_millis: 20_000,
        },
    );
    let budget = worker_budget(Some(&prior), None);
    let receipts = receipt_budget();
    let input = WorkerInput {
        qualified_worker_pool_id: None,
        current: Some(&prior),
        route: &renew.route,
        activation_version: 1,
        clock_floor: t(10),
        receipt: None,
        prior_retired_identity: None,
        displaced_retired_identity: None,
        receipt_budget: &receipts,
        worker_budget: &budget,
    };
    let renewed = plan_worker_mutation(input, &renew, 2).unwrap();
    assert!(!renewed.registration_changed);
    assert!(renewed.new_worker_budget.is_none());
    let (old_static, old_lease) = prior.split_records().unwrap();
    let (new_static, new_lease) = renewed.changed.unwrap().split_records().unwrap();
    assert_eq!(old_static.encode().unwrap(), new_static.encode().unwrap());
    assert_ne!(new_lease.expires_at, old_lease.expires_at);
    assert_eq!(
        old_lease.encode().unwrap().len(),
        new_lease.encode().unwrap().len()
    );

    let mut short = budget;
    short.used_bytes -= 1;
    assert!(matches!(
        plan_worker_mutation(
            WorkerInput {
                worker_budget: &short,
                ..input
            },
            &renew,
            2
        ),
        Err(CodecError::Inconsistent)
    ));

    let mut registration = reg(1);
    registration.rack_id = Some("rack".into());
    let refresh = command(
        1,
        3,
        11,
        WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(prior.fence.clone()),
            registration,
            lease_millis: 20_000,
        },
    );
    let refreshed = plan_worker_mutation(input, &refresh, 2).unwrap();
    assert!(refreshed.registration_changed);
    assert_eq!(
        refreshed.new_worker_budget.unwrap().used_bytes,
        budget.used_bytes + 4
    );
}
