//! Pinned worker scope, authority and member fixtures.
use super::budget::{member_storage_bytes, retired_storage_bytes};
use super::{
    plan_worker_mutation, RegisterMode, WorkerAction, WorkerAdmissionAuthority, WorkerCommand,
    WorkerIdentity, WorkerInput, WorkerIntent, WorkerMember, WorkerOutcome, WorkerPlan,
    WorkerReceipt, WorkerRegistration, WorkerRegistryBudget, WorkerRejection,
    WorkerRetiredIdentity, WorkerShuffle, WORKER_REGISTRY_SCOPE,
};
use crate::codec::InstantValue;
use crate::command_model::MetaScopeRoute;
use crate::state_model::ReceiptBudget;

mod bounds;
mod capacity;
mod codec;
mod lifecycle;
mod membership;
mod qualification;

fn t(s: i64) -> InstantValue {
    InstantValue {
        epoch_second: s,
        nano: 0,
    }
}
fn id(n: u8) -> WorkerIdentity {
    WorkerIdentity {
        worker_id: "worker-A".into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
        incarnation_id: format!("00000000-0000-0000-0000-0000000000{n:02}"),
    }
}
fn reg(n: u8) -> WorkerRegistration {
    WorkerRegistration {
        identity: id(n),
        host: "worker-a.example".into(),
        http_port: 8090,
        transport_port: 8091,
        protocol_version: 2,
        rack_id: Some("".into()),
        data_locality: vec!["".into(), "zone-A".into()],
        result_port: 0,
        capability_inventory: vec![8, 2],
        copy_tls_port: 0,
        shuffle: Some(WorkerShuffle::Native),
        cdc_ingest_supported: false,
        stage: None,
    }
}
fn route() -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 2,
        authority_epoch: 3,
    }
}
fn command(n: u8, op: u8, at: i64, action: WorkerAction) -> WorkerCommand {
    let route = route();
    let intent = WorkerIntent {
        scope_id: route.scope_id.clone(),
        operation_id: vec![op],
        identity: id(n),
        action,
        absolute_deadline: t(1000),
    };
    let intent_sha256 = intent.digest().unwrap();
    WorkerCommand {
        authority: WorkerAdmissionAuthority {
            certificate_sha256: [1; 32],
            enrollment_revision: 1,
            enrollment_sha256: [2; 32],
            root_authority_epoch: 1,
            registry_authority_epoch: route.authority_epoch,
            permanent_process_sha256: [3; 32],
        },
        route,
        intent,
        intent_sha256,
        observed_at: t(at),
        activation_version: 1,
        archive_evidence: None,
    }
}
fn initial() -> WorkerCommand {
    command(
        1,
        1,
        10,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: reg(1),
            lease_millis: 10_000,
        },
    )
}
fn receipt_budget() -> ReceiptBudget {
    ReceiptBudget {
        max_roster_anchors: 1,
        max_receipt_payload: 8192,
        max_count: 100,
        max_bytes: 1000000,
        used_count: 0,
        used_bytes: 0,
        reserved_count: 0,
        reserved_bytes: 0,
    }
}
fn worker_budget(
    current: Option<&WorkerMember>,
    retired: Option<&WorkerRetiredIdentity>,
) -> WorkerRegistryBudget {
    let mut b = WorkerRegistryBudget {
        max_lease_millis: 60000,
        max_members: 100,
        max_retired_identities: 100,
        max_bytes: 1 << 30,
        used_members: 0,
        used_retired_identities: 0,
        used_bytes: 0,
    };
    if let Some(m) = current {
        b.used_members = 1;
        b.used_bytes = member_storage_bytes(&route().scope_id, m).unwrap();
    }
    if let Some(r) = retired {
        b.used_retired_identities = 1;
        b.used_bytes += retired_storage_bytes(&route().scope_id, r).unwrap();
    }
    b
}
fn run(
    c: &WorkerCommand,
    current: Option<&WorkerMember>,
    receipt: Option<&WorkerReceipt>,
    retired: Option<&WorkerRetiredIdentity>,
    revision: u64,
) -> WorkerPlan {
    plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: None,
            route: &route(),
            activation_version: 1,
            clock_floor: t(1),
            current,
            receipt,
            prior_retired_identity: retired,
            displaced_retired_identity: None,
            receipt_budget: &receipt_budget(),
            worker_budget: &worker_budget(current, retired),
        },
        c,
        revision,
    )
    .unwrap()
}
fn rejection(p: WorkerPlan, r: WorkerRejection) {
    assert_eq!(p.receipt.outcome, WorkerOutcome::Rejected(r));
    assert!(p.changed.is_none());
    assert!(p.retired.is_none());
}
fn member() -> WorkerMember {
    run(&initial(), None, None, None, 1).changed.unwrap()
}
