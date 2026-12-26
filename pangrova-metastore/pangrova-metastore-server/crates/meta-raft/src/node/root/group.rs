use crate::node::RunningGroup;
use crate::replica::{read::deadline::ReadDeadline, root::group, ReadFailure, TrustedReadClock};
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand, TypedResponse},
    group::provision::{RootGroupAccepted, RootGroupAction, RootGroupCommand, RootGroupIntent},
};
use std::sync::Arc;
impl RunningGroup {
    pub async fn mutate_root_group(
        &self,
        route: MetaScopeRoute,
        intent: RootGroupIntent,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TypedResponse, ReadFailure> {
        // Public operator request can never supply a voter activation proof.
        if matches!(&intent.action, RootGroupAction::Activate { .. }) {
            return Err(ReadFailure::PermissionDenied);
        }
        self.submit_original_root_group(route, intent, certificate, deadline, clock)
            .await
    }
    // Only the internal actual authenticated all-voter collector uses this
    // host-internal port for Activate after checking all current target responses.
    // It is not mounted on any public service.
    pub async fn submit_original_root_group(
        &self,
        route: MetaScopeRoute,
        intent: RootGroupIntent,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TypedResponse, ReadFailure> {
        let (activation, observed, proof) = match group::prepare(
            &self.raft,
            route.clone(),
            intent.clone(),
            certificate,
            deadline,
            clock.clone(),
        )
        .await?
        {
            group::PreparedRootGroup::Known(r) => return Ok(TypedResponse::RootGroup(r)),
            group::PreparedRootGroup::New {
                activation,
                observed,
                proof,
            } => (activation, observed, proof),
        };
        let command =
            RootGroupAccepted::from_intent(&intent, route, observed, activation, Some(proof))
                .map_err(|_| ReadFailure::PermissionDenied)?;
        self.submit_root_control_command(
            TypedCommand::RootGroup(RootGroupCommand::Root(command)),
            deadline,
            clock,
        )
        .await
    }
    pub async fn resolve_root_group(
        &self,
        route: MetaScopeRoute,
        intent: RootGroupIntent,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<group::RootGroupStatus, ReadFailure> {
        if matches!(intent.action, RootGroupAction::Activate { .. }) {
            return Err(ReadFailure::PermissionDenied);
        }
        group::resolve(&self.raft, route, intent, certificate, deadline, clock).await
    }
    pub async fn pending_group_activations(
        &self,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Vec<crate::replica::PendingRootGroupActivation>, ReadFailure> {
        group::pending_activations(&self.raft, deadline, clock).await
    }
    pub async fn read_root_group_status(
        &self,
        route: MetaScopeRoute,
        group: Vec<u8>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<group::RootGroupObservation, ReadFailure> {
        group::status(&self.raft, route, group, certificate, deadline, clock).await
    }
}
