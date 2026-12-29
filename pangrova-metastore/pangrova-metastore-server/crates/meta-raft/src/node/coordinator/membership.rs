//! Actual sole co-located Coordinator membership proposal/read methods.
use crate::node::RunningGroup;
use crate::replica::{
    coordinator::membership, read::deadline::ReadDeadline, CoordinatorOperationStatus,
    CurrentCoordinatorEndpoint, CurrentCoordinatorEnrollment, ReadFailure, ReadPublication,
    TrustedReadClock,
};
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand, TypedResponse},
    coordinator::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipCommand,
        CoordinatorMembershipIntent,
    },
};
use std::sync::Arc;
impl RunningGroup {
    pub async fn read_coordinator_enrollment(
        &self,
        route: MetaScopeRoute,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CurrentCoordinatorEnrollment, ReadFailure> {
        membership::read_enrollment(&self.raft, route, certificate, deadline, clock).await
    }
    pub async fn read_coordinator_endpoint(
        &self,
        route: MetaScopeRoute,
        certificate: [u8; 32],
        requester: CoordinatorFence,
        target: CoordinatorIdentity,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<(CurrentCoordinatorEndpoint, ReadPublication), ReadFailure> {
        membership::read_endpoint(
            &self.raft,
            route,
            certificate,
            requester,
            target,
            deadline,
            clock,
        )
        .await
    }
    pub async fn mutate_coordinator_membership(
        &self,
        route: MetaScopeRoute,
        intent: CoordinatorMembershipIntent,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TypedResponse, ReadFailure> {
        if certificate != intent.certificate_sha256
            || deadline.absolute > intent.absolute_deadline
            || intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest
        {
            return Err(ReadFailure::PermissionDenied);
        }
        let (observed, activation, evidence) = membership::prepare(
            &self.raft,
            route.clone(),
            certificate,
            intent.clone(),
            deadline,
            clock.clone(),
        )
        .await?;
        let command = CoordinatorMembershipCommand::from_intent(
            &intent, route, observed, activation, evidence,
        )
        .map_err(|_| ReadFailure::PermissionDenied)?;
        self.submit_root_control_command(
            TypedCommand::CoordinatorMembership(command),
            deadline,
            clock,
        )
        .await
    }
    pub async fn resolve_coordinator_membership(
        &self,
        route: MetaScopeRoute,
        intent: CoordinatorMembershipIntent,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CoordinatorOperationStatus, ReadFailure> {
        if certificate != intent.certificate_sha256
            || intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest
        {
            return Err(ReadFailure::PermissionDenied);
        }
        membership::resolve(
            &self.raft,
            route,
            certificate,
            intent,
            digest,
            deadline,
            clock,
        )
        .await
    }
}
