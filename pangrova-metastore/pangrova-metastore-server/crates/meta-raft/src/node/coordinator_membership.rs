//! Actual sole co-located Coordinator membership proposal/read methods.
use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},coordinator_model::{CoordinatorMembershipIntent,CoordinatorMembershipCommand}};
use crate::state_machine::{CurrentCoordinatorEnrollment,CoordinatorOperationStatus,ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,coordinator_membership_read};
use super::RunningGroup;
impl RunningGroup{
 pub async fn read_coordinator_enrollment(&self,route:MetaScopeRoute,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentCoordinatorEnrollment,ReadFailure>{coordinator_membership_read::read_enrollment(&self.raft,route,certificate,deadline,clock).await}
 pub async fn mutate_coordinator_membership(&self,route:MetaScopeRoute,intent:CoordinatorMembershipIntent,digest:[u8;32],certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  if certificate!=intent.certificate_sha256||intent.digest().map_err(|_|ReadFailure::PermissionDenied)?!=digest{return Err(ReadFailure::PermissionDenied)}
  let(current,activation,evidence)=coordinator_membership_read::prepare(&self.raft,route.clone(),certificate,intent.clone(),deadline,clock.clone()).await?;
  let command=CoordinatorMembershipCommand::from_intent(&intent,route,current.observed,activation,evidence).map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::CoordinatorMembership(command),deadline,clock).await
 }
 pub async fn resolve_coordinator_membership(&self,route:MetaScopeRoute,intent:CoordinatorMembershipIntent,digest:[u8;32],certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CoordinatorOperationStatus,ReadFailure>{if certificate!=intent.certificate_sha256||intent.digest().map_err(|_|ReadFailure::PermissionDenied)?!=digest{return Err(ReadFailure::PermissionDenied)}coordinator_membership_read::resolve(&self.raft,route,certificate,intent,digest,deadline,clock).await}
}
