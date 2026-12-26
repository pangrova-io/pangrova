//! Worker registry requests and their voter receipts.
use super::wire::{wire_route, wire_time};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    rpc as wire,
    worker::{
        RegisterMode, WorkerAction, WorkerFence, WorkerIdentity, WorkerIntent, WorkerRegistration,
        WORKER_REGISTRY_SCOPE,
    },
};
use tonic::transport::Channel;

pub(super) type WorkerClient =
    wire::worker_registry_service_client::WorkerRegistryServiceClient<Channel>;

pub(super) fn inventory() -> Vec<u8> {
    let hex = include_str!("../../../meta-raft/src/state_machine/worker/tests/fixture_inventory.hex").trim();
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

pub(super) fn worker_registration(identity: &WorkerIdentity) -> WorkerRegistration {
    WorkerRegistration {
        identity: identity.clone(),
        host: "worker.example".into(),
        http_port: 8090,
        transport_port: 8091,
        protocol_version: 2,
        rack_id: None,
        data_locality: vec![],
        result_port: 0,
        capability_inventory: inventory(),
        copy_tls_port: 0,
        shuffle: None,
        cdc_ingest_supported: false,
        stage: None,
    }
}

fn wire_registration(identity: &WorkerIdentity) -> wire::WorkerRegistration {
    wire::WorkerRegistration {
        identity: Some(wire::WorkerProcessIdentity {
            worker_id: identity.worker_id.clone(),
            admission_domain_id: identity.admission_domain_id.clone(),
            incarnation_id: identity.incarnation_id.clone(),
        }),
        host: "worker.example".into(),
        http_port: Some(8090),
        transport_port: Some(8091),
        result_port: Some(0),
        copy_tls_port: Some(0),
        protocol_version: Some(2),
        rack_id: None,
        data_locality: vec![],
        capability_inventory: inventory(),
        shuffle: None,
        cdc_ingest_supported: Some(false),
        stage: None,
    }
}

pub(super) fn wire_worker_fence(f: &WorkerFence) -> wire::WorkerProcessFence {
    wire::WorkerProcessFence {
        identity: Some(wire::WorkerProcessIdentity {
            worker_id: f.identity.worker_id.clone(),
            admission_domain_id: f.identity.admission_domain_id.clone(),
            incarnation_id: f.identity.incarnation_id.clone(),
        }),
        generation: Some(f.generation),
        fencing_token: Some(f.token),
    }
}

pub(super) fn member_fence(member: &wire::WorkerMemberApplied) -> WorkerFence {
    let fence = member
        .lease
        .as_ref()
        .expect("lease")
        .fence
        .as_ref()
        .expect("fence");
    let identity = fence.identity.as_ref().expect("identity");
    WorkerFence {
        identity: WorkerIdentity {
            worker_id: identity.worker_id.clone(),
            admission_domain_id: identity.admission_domain_id.clone(),
            incarnation_id: identity.incarnation_id.clone(),
        },
        generation: fence.generation.unwrap(),
        token: fence.fencing_token.unwrap(),
    }
}

pub(super) fn worker_member(receipt: &wire::WorkerMutationReceipt) -> &wire::WorkerMemberApplied {
    match &receipt.outcome {
        Some(wire::worker_mutation_receipt::Outcome::Member(m)) => m,
        other => panic!("expected worker member receipt, got {other:?}"),
    }
}

pub(super) fn worker_rejected(receipt: &wire::WorkerMutationReceipt) -> i32 {
    match &receipt.outcome {
        Some(wire::worker_mutation_receipt::Outcome::Rejected(r)) => r.reason,
        other => panic!("expected worker rejection receipt, got {other:?}"),
    }
}

pub(super) async fn worker_mutate(
    client: &mut WorkerClient,
    registration_method: bool,
    route: &MetaScopeRoute,
    operation_id: &[u8],
    identity: &WorkerIdentity,
    action: WorkerAction,
    absolute_deadline: InstantValue,
) -> wire::WorkerMutationReceipt {
    let intent = WorkerIntent {
        scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
        operation_id: operation_id.to_vec(),
        identity: identity.clone(),
        action: action.clone(),
        absolute_deadline,
    };
    let digest = intent.digest().unwrap();
    use wire::worker_mutation_request::Action as A;
    let wire_action = match action {
        WorkerAction::Register {
            mode,
            expected,
            registration,
            lease_millis,
        } => match mode {
            RegisterMode::Initial => A::Register(wire::RegisterWorker {
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
            RegisterMode::Refresh => A::Refresh(wire::RefreshWorker {
                expected: expected.as_ref().map(wire_worker_fence),
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
            RegisterMode::Replace => A::Replace(wire::ReplaceWorker {
                expected_predecessor: expected.as_ref().map(wire_worker_fence),
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
        },
        WorkerAction::Renew {
            expected,
            lease_millis,
        } => A::Renew(wire::RenewWorker {
            expected: Some(wire_worker_fence(&expected)),
            lease_millis: Some(lease_millis),
        }),
        WorkerAction::MarkReady {
            expected,
            registration_revision,
            registration_record_sha256,
        } => A::MarkReady(wire::MarkWorkerReady {
            expected: Some(wire_worker_fence(&expected)),
            registration_revision: Some(registration_revision),
            registration_record_sha256: registration_record_sha256.to_vec(),
        }),
        WorkerAction::BeginDrain { expected } => A::BeginDrain(wire::BeginWorkerDrain {
            expected: Some(wire_worker_fence(&expected)),
        }),
        WorkerAction::Unregister { expected } => A::Unregister(wire::UnregisterWorker {
            expected: Some(wire_worker_fence(&expected)),
        }),
    };
    let request = wire::WorkerMutationRequest {
        route: Some(wire_route(route)),
        operation_id: operation_id.to_vec(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(absolute_deadline)),
        action: Some(wire_action),
    };
    let response = if registration_method {
        client.mutate_worker_registration(request).await
    } else {
        client.mutate_worker(request).await
    }
    .unwrap()
    .into_inner();
    match response.result {
        Some(wire::worker_mutation_response::Result::Receipt(receipt)) => receipt,
        Some(wire::worker_mutation_response::Result::Unavailable(u)) => {
            panic!("worker mutation unavailable: {u:?}")
        }
        None => panic!("worker mutation response missing"),
    }
}
