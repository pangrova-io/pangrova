//! Actual narrow user-facing original root recovery control owner. No caller
//! can submit arbitrary Raft commands, select reserved capacity, set trusted
//! observed time, or choose the current administrator identity.
use super::RunningGroup;
use crate::state_machine::root_control_read::SnapshotTarget;
use crate::state_machine::{
    read_deadline::ReadDeadline,
    root_control_read::{
        prepare_root_admin, resolve_root_operation, CurrentRootActor, RootControlOperationStatus,
    },
    ReadFailure, TrustedReadClock,
};
use meta_protocol::root_scope_model::{RootScopeCommand, RootScopeSpec};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    receipt::archive::transfer::ArchiveActor,
    root_actor_command::RootActorCommand,
    root_directory_model::{RootActorRole, ROOT_DIRECTORY_SCOPE},
    root_recovery_anchor::{RootRecoveryAnchorAction, RootRecoveryAnchorCommand},
    snapshot_admin_role::{
        GrantAction, GrantIntent, GrantSnapshotInstallCommand, RoleAction, RoleIntent,
        ScopedAdminRoleCommand,
    },
    state_model::GroupPlacementIdentity,
};
use std::sync::Arc;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootActorEnrollmentRequest {
    pub certificate_sha256: [u8; 32],
    pub role: RootActorRole,
    pub logical_id: String,
    pub process_incarnation: String,
    pub worker_admission_domain_id: Option<String>,
    pub qualified_worker_pool_id: Option<String>,
    pub allowed_scopes: Vec<Vec<u8>>,
    pub registry_authority_epoch: u64,
}
#[derive(Clone, Debug)]
pub enum RootRecoveryControlAction {
    Enroll(RootActorEnrollmentRequest),
    Revoke {
        certificate: [u8; 32],
        expected_revision: u64,
    },
    Anchor {
        action: RootRecoveryAnchorAction,
        lease_millis: i64,
    },
    ProvisionScope(RootScopeSpec),
    SnapshotRole {
        target_route: MetaScopeRoute,
        expected_role: Option<[u8; 32]>,
        action: RoleAction,
    },
    SnapshotGrant {
        target_route: MetaScopeRoute,
        target: GroupPlacementIdentity,
        anchor: ArchiveActor,
        expected_role: [u8; 32],
        expected_grant: Option<[u8; 32]>,
        action: GrantAction,
    },
}
#[derive(Clone, Debug)]
pub struct RootRecoveryControlRequest {
    pub route: MetaScopeRoute,
    pub operation_id: Option<Vec<u8>>,
    pub original_admin: Option<OriginalRootAdministrator>,
    pub absolute_deadline: InstantValue,
    pub action: RootRecoveryControlAction,
}
/// Stable original operation identity, not an authorization. The same actual
/// active root enrollment must match both fields on mutation AND resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OriginalRootAdministrator {
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootRecoveryActorObservation {
    pub route: MetaScopeRoute,
    pub identity: OriginalRootAdministrator,
    pub logical_id: String,
    pub process_incarnation: String,
    pub applied: meta_protocol::storage_model::PersistedLogId,
    pub observed: InstantValue,
}
mod original;
use original::OriginalRootOperation;

impl RootRecoveryControlRequest {
    // Describe the target without selecting it. An invalid envelope is
    // reported only after authenticating the administrator on the read view.
    fn snapshot_target(&self) -> Result<Option<SnapshotTarget>, ReadFailure> {
        let (target, anchor, allow_provisioning) = match &self.action {
            RootRecoveryControlAction::SnapshotRole {
                target_route,
                action,
                ..
            } => {
                let (anchor, recovery) = match action {
                    RoleAction::Issue { actor, .. }
                    | RoleAction::IssueScopedArchive { actor, .. } => (Some(actor), false),
                    RoleAction::IssueRecovery { actor, .. }
                    | RoleAction::IssueFloorAdvance { actor, .. } => (Some(actor), true),
                    RoleAction::Revoke | RoleAction::RevokeScopedArchive { .. } => (None, false),
                };
                (target_route, anchor, recovery)
            }
            RootRecoveryControlAction::SnapshotGrant {
                target_route,
                anchor,
                action,
                ..
            } => (
                target_route,
                Some(anchor),
                matches!(
                    action,
                    GrantAction::IssueRecovery { .. } | GrantAction::IssueFloorAdvance { .. }
                ),
            ),
            _ => return Ok(None),
        };
        if self.operation_id.is_some() || self.original_admin.is_some() {
            return Err(ReadFailure::PermissionDenied);
        }
        Ok(Some(SnapshotTarget {
            route: target.clone(),
            anchor: anchor.cloned(),
            allow_provisioning,
        }))
    }
}

impl RunningGroup {
    pub async fn read_root_snapshot_slot(
        &self,
        root_route: MetaScopeRoute,
        target: MetaScopeRoute,
        slot: crate::state_machine::RootSnapshotSlot,
        attempt: Option<crate::state_machine::RootSnapshotPendingAttempt>,
        include_archive_selection: bool,
        presented_leaf: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::state_machine::RootSnapshotSlotObservation, ReadFailure> {
        crate::state_machine::root_snapshot_slot_read::read_slot(
            &self.raft,
            root_route,
            target,
            slot,
            attempt,
            include_archive_selection,
            presented_leaf,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_root_scope_status(
        &self,
        root_route: MetaScopeRoute,
        scope_id: Vec<u8>,
        presented_leaf: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::state_machine::RootScopeStatus, ReadFailure> {
        crate::state_machine::root_scope_read::read_scope(
            &self.raft,
            root_route,
            scope_id,
            presented_leaf,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_root_recovery_actor(
        &self,
        route: MetaScopeRoute,
        presented_leaf: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<RootRecoveryActorObservation, ReadFailure> {
        if route.scope_id != ROOT_DIRECTORY_SCOPE
            || route.group_id != self.placement().group_id
            || route.cluster_incarnation != self.placement().cluster_incarnation
        {
            return Err(ReadFailure::StaleRoute);
        }
        let actor = crate::state_machine::root_control_read::read_current_root_actor(
            &self.raft,
            route,
            presented_leaf,
            RootActorRole::Administrator,
            deadline,
            clock,
        )
        .await?;
        Ok(RootRecoveryActorObservation {
            route: actor.route,
            identity: OriginalRootAdministrator {
                certificate_sha256: actor.enrollment.certificate_sha256,
                enrollment_revision: actor.enrollment_revision,
            },
            logical_id: actor.enrollment.logical_id,
            process_incarnation: actor.enrollment.process_incarnation,
            applied: actor.applied,
            observed: actor.observed,
        })
    }
    pub async fn mutate_root_recovery(
        &self,
        request: RootRecoveryControlRequest,
        presented_leaf: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TypedResponse, ReadFailure> {
        if request.route.scope_id != ROOT_DIRECTORY_SCOPE
            || request.route.group_id != self.placement().group_id
            || request.route.cluster_incarnation != self.placement().cluster_incarnation
            || request.absolute_deadline != deadline.absolute
        {
            return Err(ReadFailure::StaleRoute);
        }
        let selected = prepare_root_admin(
            &self.raft,
            request.route.clone(),
            presented_leaf,
            deadline,
            clock.clone(),
            request.snapshot_target(),
        )
        .await?;
        let actor = selected.actor;
        let activation = selected.activation;
        let archive_evidence = selected.archive_evidence;
        let observed = actor.observed;
        let route = actor.route.clone();
        let absolute_deadline = request.absolute_deadline;
        let original = OriginalRootOperation::from_request(&request, &actor)?;
        let c = if let Some(original) = original {
            let digest = original.digest()?;
            match original {
                OriginalRootOperation::Actor(intent) => TypedCommand::RootActor(RootActorCommand {
                    route,
                    intent_sha256: digest,
                    intent,
                    observed_at: observed,
                    activation_version: activation,
                    archive_evidence,
                }),
                OriginalRootOperation::Anchor(intent) => TypedCommand::RootRecoveryAnchor(
                    RootRecoveryAnchorCommand::from_intent(
                        &intent,
                        route,
                        observed,
                        activation,
                        archive_evidence,
                    )
                    .map_err(|_| ReadFailure::PermissionDenied)?,
                ),
                OriginalRootOperation::Scope(intent) => TypedCommand::RootScope(
                    RootScopeCommand::from_intent(
                        &intent,
                        route,
                        observed,
                        activation,
                        archive_evidence,
                    )
                    .map_err(|_| ReadFailure::PermissionDenied)?,
                ),
            }
        } else {
            match request.action {
                RootRecoveryControlAction::SnapshotRole {
                    target_route,
                    expected_role,
                    action,
                } => {
                    let intent = RoleIntent {
                        route: target_route,
                        issuer_credential: presented_leaf,
                        expected_role,
                        deadline: absolute_deadline,
                        action,
                    };
                    TypedCommand::SnapshotArchiveAdminRole(
                        ScopedAdminRoleCommand::new(intent, observed, activation)
                            .map_err(|_| ReadFailure::PermissionDenied)?,
                    )
                }
                RootRecoveryControlAction::SnapshotGrant {
                    target_route,
                    target,
                    anchor,
                    expected_role,
                    expected_grant,
                    action,
                } => {
                    let intent = GrantIntent {
                        route: target_route,
                        target,
                        actor: anchor,
                        credential: presented_leaf,
                        expected_role,
                        expected_grant,
                        deadline: absolute_deadline,
                        action,
                    };
                    TypedCommand::SnapshotInstallGrant(
                        GrantSnapshotInstallCommand::new(intent, observed, activation)
                            .map_err(|_| ReadFailure::PermissionDenied)?,
                    )
                }
                _ => return Err(ReadFailure::PermissionDenied),
            }
        };
        // Actual root admission and all subsequent proposal waits share this one
        // request deadline; a canceled reply after submission remains unknown.
        self.submit_root_control_command(c, deadline, clock).await
    }
    pub async fn resolve_root_recovery_operation(
        &self,
        original: RootRecoveryControlRequest,
        presented_leaf: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<(RootControlOperationStatus, Vec<u8>, [u8; 32]), ReadFailure> {
        if original.route.scope_id != ROOT_DIRECTORY_SCOPE
            || original.route.group_id != self.placement().group_id
            || original.route.cluster_incarnation != self.placement().cluster_incarnation
        {
            return Err(ReadFailure::StaleRoute);
        }
        // Bind the original intent to the administrator selected by the same
        // ReadIndex as the receipt. Only the status deadline governs this read.
        resolve_root_operation(
            &self.raft,
            original.route.clone(),
            presented_leaf,
            deadline,
            clock,
            move |actor| {
                let intent = OriginalRootOperation::from_request(&original, actor)?
                    .ok_or(ReadFailure::PermissionDenied)?;
                let digest = intent.digest()?;
                Ok((intent.into_operation_id(), digest))
            },
        )
        .await
    }
}
