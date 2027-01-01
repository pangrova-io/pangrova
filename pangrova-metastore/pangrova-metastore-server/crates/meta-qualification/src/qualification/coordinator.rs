//! Coordinator membership requests, registration fences and acknowledged baselines.
use super::wire::{from_wire_log, from_wire_route, wire_route, wire_time};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::cache::CoordinatorCacheBaseline,
    coordinator::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipAction,
        CoordinatorMembershipIntent, CoordinatorRegistration,
    },
    rpc as wire,
    watch::WatchPosition,
};
use tonic::transport::Channel;

pub(super) type CoordClient =
    wire::coordinator_membership_service_client::CoordinatorMembershipServiceClient<Channel>;

pub(super) fn wire_fence(f: &CoordinatorFence) -> wire::CoordinatorProcessFence {
    wire::CoordinatorProcessFence {
        identity: Some(wire::CoordinatorProcessIdentity {
            coordinator_id: f.identity.coordinator_id.clone(),
            incarnation: f.identity.incarnation.clone(),
        }),
        generation: Some(f.generation),
        token: Some(f.token),
    }
}

pub(super) fn fence_from_wire(f: &wire::CoordinatorProcessFence) -> CoordinatorFence {
    let identity = f.identity.as_ref().unwrap();
    CoordinatorFence {
        identity: CoordinatorIdentity {
            coordinator_id: identity.coordinator_id.clone(),
            incarnation: identity.incarnation.clone(),
        },
        generation: f.generation.unwrap(),
        token: f.token.unwrap(),
    }
}

pub(super) fn coord_request(
    route: &MetaScopeRoute,
    certificate_sha256: [u8; 32],
    enrollment_revision: u64,
    operation_id: &[u8],
    deadline: InstantValue,
    action: CoordinatorMembershipAction,
    wire_action: wire::coordinator_membership_mutation_request::Action,
) -> wire::CoordinatorMembershipMutationRequest {
    let intent = CoordinatorMembershipIntent {
        operation_id: operation_id.to_vec(),
        certificate_sha256,
        enrollment_revision,
        absolute_deadline: deadline,
        action,
    };
    let digest = intent.digest().unwrap();
    wire::CoordinatorMembershipMutationRequest {
        route: Some(wire_route(route)),
        operation_id: operation_id.to_vec(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(deadline)),
        original_certificate_sha256: certificate_sha256.to_vec(),
        original_enrollment_revision: Some(enrollment_revision),
        action: Some(wire_action),
    }
}

pub(super) async fn coord_mutate(
    client: &mut CoordClient,
    route: &MetaScopeRoute,
    certificate_sha256: [u8; 32],
    enrollment_revision: u64,
    operation_id: &[u8],
    deadline: InstantValue,
    action: CoordinatorMembershipAction,
    wire_action: wire::coordinator_membership_mutation_request::Action,
) -> wire::CoordinatorMembershipMutationResponse {
    let request = coord_request(
        route,
        certificate_sha256,
        enrollment_revision,
        operation_id,
        deadline,
        action,
        wire_action,
    );
    client
        .mutate_coordinator_membership(request)
        .await
        .unwrap()
        .into_inner()
}

pub(super) fn coord_receipt(
    response: wire::CoordinatorMembershipMutationResponse,
) -> wire::CoordinatorMembershipReceipt {
    match response.result {
        Some(wire::coordinator_membership_mutation_response::Result::Receipt(r)) => r,
        other => panic!("expected coordinator membership receipt, got {other:?}"),
    }
}

pub(super) fn coord_rejected(response: wire::CoordinatorMembershipMutationResponse) -> i32 {
    match response.result {
        Some(wire::coordinator_membership_mutation_response::Result::Rejected(o)) => o.reason,
        other => panic!("expected coordinator membership rejection, got {other:?}"),
    }
}

pub(super) fn coord_register(
    registration: CoordinatorRegistration,
    expected: Option<CoordinatorFence>,
    lease_millis: i64,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    let wire_registration = wire::CoordinatorRegistration {
        identity: Some(wire::CoordinatorProcessIdentity {
            coordinator_id: registration.identity.coordinator_id.clone(),
            incarnation: registration.identity.incarnation.clone(),
        }),
        host: registration.host.clone(),
        http_port: Some(u32::from(registration.http_port)),
        capabilities: registration.capabilities.clone(),
    };
    (
        CoordinatorMembershipAction::Register {
            registration,
            expected: expected.clone(),
            lease_millis,
        },
        wire::coordinator_membership_mutation_request::Action::Register(
            wire::CoordinatorRegister {
                registration: Some(wire_registration),
                expected: expected.as_ref().map(wire_fence),
                lease_millis: Some(lease_millis),
            },
        ),
    )
}

pub(super) fn coord_renew(
    expected: CoordinatorFence,
    lease_millis: i64,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::Renew {
            expected: expected.clone(),
            lease_millis,
        },
        wire::coordinator_membership_mutation_request::Action::Renew(wire::CoordinatorRenew {
            expected: Some(wire_fence(&expected)),
            lease_millis: Some(lease_millis),
        }),
    )
}

pub(super) fn coord_mark_ready(
    expected: CoordinatorFence,
    baseline: CoordinatorCacheBaseline,
    baseline_wire: wire::CoordinatorCatalogBaseline,
    completed_seal: Vec<u8>,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::MarkReady {
            expected: expected.clone(),
            baseline,
        },
        wire::coordinator_membership_mutation_request::Action::MarkReady(
            wire::CoordinatorMarkReady {
                expected: Some(wire_fence(&expected)),
                baseline: Some(baseline_wire),
                completed_seal,
            },
        ),
    )
}

pub(super) fn baseline_from_wire(
    baseline: &wire::CoordinatorCatalogBaseline,
) -> CoordinatorCacheBaseline {
    CoordinatorCacheBaseline {
        catalog_route: from_wire_route(baseline.catalog_route.as_ref().expect("catalog route")),
        applied: from_wire_log(baseline.applied.as_ref().expect("applied")),
        generation: baseline.generation.unwrap(),
        activation_version: baseline.activation_version.unwrap(),
        newest: baseline.newest.as_ref().map(|p| WatchPosition {
            sequence: p.sequence.unwrap(),
            log: from_wire_log(p.producing_log.as_ref().expect("watch log")),
        }),
        registration_revision: baseline.registration_revision.unwrap(),
        registration_sha256: baseline
            .registration_sha256
            .clone()
            .try_into()
            .expect("registration sha"),
        catalog_count: baseline.catalog_count.unwrap(),
        catalog_roster_sha256: baseline
            .catalog_roster_sha256
            .clone()
            .try_into()
            .expect("catalog roster sha"),
    }
}
