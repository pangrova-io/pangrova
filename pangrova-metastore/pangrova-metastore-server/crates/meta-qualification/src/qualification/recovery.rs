//! Root recovery RPCs shared by the budget and backup scenarios.
use super::{
    wire::{wire_deadline, wire_route, wire_time},
    AdvancingClock,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    rpc as wire,
};
use tonic::transport::Channel;

pub(super) type RecoveryControl =
    wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>;

pub(super) async fn mutate_root(
    client: &mut RecoveryControl,
    request: wire::RootRecoveryMutationRequest,
) -> wire::root_recovery_mutation_response::Result {
    client
        .mutate_root_recovery(request)
        .await
        .unwrap()
        .into_inner()
        .result
        .expect("root recovery response result")
}

pub(super) async fn issue_root_role(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    expires_at: InstantValue,
) -> [u8; 32] {
    let result = mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Role(
                wire::RootSnapshotRoleChange {
                    expected_role_sha256: None,
                    action: Some(wire::root_snapshot_role_change::Action::Issue(
                        wire::RootSnapshotRoleIssue {
                            anchor: Some(anchor.clone()),
                            capabilities: Some(3),
                            expires_at: Some(wire_time(expires_at)),
                        },
                    )),
                    target_route: Some(wire_route(route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await;
    match result {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r
            .record_sha256
            .try_into()
            .expect("exact role SHA-256 record"),
        other => panic!("root role issue failed: {other:?}"),
    }
}
