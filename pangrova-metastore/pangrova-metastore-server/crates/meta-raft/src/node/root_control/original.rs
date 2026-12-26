//! The exact original operation used for both submission and receipt resolution.
use super::{
    CurrentRootActor, OriginalRootAdministrator, ReadFailure, RootRecoveryControlAction,
    RootRecoveryControlRequest,
};
use meta_protocol::{
    root_actor_command::{RootActorChange, RootActorIntent},
    root_directory_model::RootActorEnrollment,
    root_recovery_anchor::RootRecoveryAnchorIntent,
    root_scope_model::RootScopeIntent,
};

pub(super) enum OriginalRootOperation {
    Actor(RootActorIntent),
    Anchor(RootRecoveryAnchorIntent),
    Scope(RootScopeIntent),
}
impl OriginalRootOperation {
    pub(super) fn from_request(
        request: &RootRecoveryControlRequest,
        actor: &CurrentRootActor,
    ) -> Result<Option<Self>, ReadFailure> {
        let route = &actor.route;
        let cert = actor.enrollment.certificate_sha256;
        let revision = actor.enrollment_revision;
        let absolute_deadline = request.absolute_deadline;
        let original_operation = matches!(
            &request.action,
            RootRecoveryControlAction::Enroll(_)
                | RootRecoveryControlAction::Revoke { .. }
                | RootRecoveryControlAction::Anchor { .. }
                | RootRecoveryControlAction::ProvisionScope(_)
        );
        if original_operation {
            if request.original_admin
                != Some(OriginalRootAdministrator {
                    certificate_sha256: cert,
                    enrollment_revision: revision,
                })
            {
                return Err(ReadFailure::PermissionDenied);
            }
        } else if request.original_admin.is_some() {
            return Err(ReadFailure::PermissionDenied);
        }
        let op = || {
            request
                .operation_id
                .clone()
                .ok_or(ReadFailure::PermissionDenied)
        };
        Ok(Some(match &request.action {
            RootRecoveryControlAction::Enroll(target) => {
                let target = RootActorEnrollment {
                    qualified_worker_pool_id: target.qualified_worker_pool_id.clone(),
                    cluster_incarnation: route.cluster_incarnation.clone(),
                    certificate_sha256: target.certificate_sha256,
                    role: target.role.clone(),
                    logical_id: target.logical_id.clone(),
                    process_incarnation: target.process_incarnation.clone(),
                    worker_admission_domain_id: target.worker_admission_domain_id.clone(),
                    root_authority_epoch: route.authority_epoch,
                    registry_authority_epoch: target.registry_authority_epoch,
                    active: true,
                    allowed_scopes: target.allowed_scopes.clone(),
                };
                Self::Actor(RootActorIntent {
                    operation_id: op()?,
                    administrator_certificate: cert,
                    administrator_revision: revision,
                    absolute_deadline,
                    change: RootActorChange::Enroll(target),
                })
            }
            RootRecoveryControlAction::Revoke {
                certificate,
                expected_revision,
            } => Self::Actor(RootActorIntent {
                operation_id: op()?,
                administrator_certificate: cert,
                administrator_revision: revision,
                absolute_deadline,
                change: RootActorChange::Revoke {
                    certificate: *certificate,
                    expected_revision: *expected_revision,
                },
            }),
            RootRecoveryControlAction::Anchor {
                action,
                lease_millis,
            } => Self::Anchor(RootRecoveryAnchorIntent {
                operation_id: op()?,
                administrator_certificate: cert,
                administrator_revision: revision,
                absolute_deadline,
                action: *action,
                lease_millis: *lease_millis,
            }),
            RootRecoveryControlAction::ProvisionScope(spec) => Self::Scope(RootScopeIntent {
                operation_id: op()?,
                administrator_certificate: cert,
                administrator_revision: revision,
                absolute_deadline,
                spec: spec.clone(),
            }),
            _ => return Ok(None),
        }))
    }
    pub(super) fn digest(&self) -> Result<[u8; 32], ReadFailure> {
        match self {
            Self::Actor(i) => i.digest(),
            Self::Anchor(i) => i.digest(),
            Self::Scope(i) => i.digest(),
        }
        .map_err(|_| ReadFailure::PermissionDenied)
    }
    pub(super) fn into_operation_id(self) -> Vec<u8> {
        match self {
            Self::Actor(i) => i.operation_id,
            Self::Anchor(i) => i.operation_id,
            Self::Scope(i) => i.operation_id,
        }
    }
}
