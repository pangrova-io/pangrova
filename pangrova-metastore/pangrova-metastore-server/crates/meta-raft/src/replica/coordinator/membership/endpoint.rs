//! A selected Ready Coordinator may read one other exact Ready endpoint.
//! A lease term is deliberately absent: it belongs to the control authority.
use super::{point, selected_coordinator, SelectedCoordinator};
use crate::replica::{
    read::{deadline::ReadDeadline, with_verified_view, ReadFailure, TrustedReadClock},
    ReadPublication,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::{
        check_actor, member_key, CoordinatorFence, CoordinatorIdentity, CoordinatorMember,
        CoordinatorMembershipCell, CoordinatorPurpose, VerifiedCoordinatorActor,
    },
    root::directory::{EXECUTION_OWNER_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE},
    storage::PersistedLogId,
};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct CurrentCoordinatorEndpoint {
    pub route: MetaScopeRoute,
    pub generation: u64,
    pub activation: u64,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires: InstantValue,
    pub requester: CoordinatorFence,
    pub target: CoordinatorMember,
    pub target_certificate: [u8; 32],
    pub target_enrollment_revision: u64,
}

fn ready(
    enrolled: &SelectedCoordinator,
    cell: &CoordinatorMembershipCell,
    expected: &CoordinatorFence,
    route: &MetaScopeRoute,
    observed: InstantValue,
) -> bool {
    enrolled.identity == expected.identity
        && enrolled.certificate == cell.enrollment.certificate_sha256
        && enrolled.enrollment_revision == cell.enrollment.enrollment_revision
        && [EXECUTION_OWNER_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE]
            .iter()
            .all(|scope| {
                enrolled
                    .allowed_scopes
                    .binary_search_by(|s| s.as_slice().cmp(scope))
                    .is_ok()
            })
        && check_actor(
            &cell.member,
            &VerifiedCoordinatorActor {
                fence: expected.clone(),
                membership_route: route.clone(),
                authorized_route: route.clone(),
            },
            route,
            route,
            observed,
            CoordinatorPurpose::NewQuery,
            None,
        )
        .is_ok()
}

pub(crate) async fn read_endpoint(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    requester: CoordinatorFence,
    target: CoordinatorIdentity,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(CurrentCoordinatorEndpoint, ReadPublication), ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let generation = selected.generation;
            let enroll = |cert| {
                selected_coordinator(
                    inner, view, selected, cluster, group, applied, observed, &route, cert,
                )
            };
            let caller = match enroll(certificate)? {
                Ok(c) if c.identity == requester.identity => c,
                Err(e) => return Ok(Err(e)),
                _ => return Ok(Err(ReadFailure::PermissionDenied)),
            };
            let member =
                |id: &str| point::member_cell(inner, view, generation, applied, &route, id);
            let Some(local) = member(&caller.identity.coordinator_id)? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if !ready(&caller, &local, &requester, &route, observed)
                || member_key(generation, &target.coordinator_id).is_err()
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(remote) = member(&target.coordinator_id)? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if remote.member.fence.identity != target {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let peer = match enroll(remote.enrollment.certificate_sha256)? {
                Ok(c) => c,
                Err(e) => return Ok(Err(e)),
            };
            if !ready(&peer, &remote, &remote.member.fence, &route, observed) {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(CurrentCoordinatorEndpoint {
                route,
                generation,
                activation: caller.activation,
                applied,
                observed,
                requester,
                expires: local.member.expires_at.min(remote.member.expires_at),
                target: remote.member,
                target_certificate: peer.certificate,
                target_enrollment_revision: peer.enrollment_revision,
            }))
        },
    )
    .await?;
    let mut value = cut.value;
    let publication = ReadPublication::new(deadline, cut.observed, value.expires);
    publication.check(clock.as_ref())?;
    value.expires = value.expires.min(deadline.absolute_deadline());
    Ok((value, publication))
}
