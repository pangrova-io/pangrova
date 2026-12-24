//! Actual narrow user-facing original root recovery control owner. No caller
//! can submit arbitrary Raft commands, select reserved capacity, set trusted
//! observed time, or choose the current administrator identity.
use super::RunningGroup;
use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue,TypedCommand,TypedResponse},root_directory_model::{RootActorEnrollment,RootActorRole,ROOT_DIRECTORY_SCOPE},root_actor_command::{RootActorChange,RootActorIntent,RootActorCommand},root_recovery_anchor::{RootRecoveryAnchorIntent,RootRecoveryAnchorAction,RootRecoveryAnchorCommand,ROOT_RECOVERY_EXECUTION_ID},receipt_archive_model::transfer::ArchiveActor,snapshot_admin_role::{RoleAction,GrantAction,RoleIntent,GrantIntent,ScopedAdminRoleCommand,GrantSnapshotInstallCommand},state_model::GroupPlacementIdentity};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,root_control_read::{CurrentRootActor,prepare_root_admin,resolve_root_operation,RootControlOperationStatus}};
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RootActorEnrollmentRequest{pub certificate_sha256:[u8;32],pub role:RootActorRole,pub logical_id:String,pub process_incarnation:String,pub worker_admission_domain_id:Option<String>,pub allowed_scopes:Vec<Vec<u8>>,pub registry_authority_epoch:u64}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum RootRecoveryControlAction{
 Enroll(RootActorEnrollmentRequest),Revoke{certificate:[u8;32],expected_revision:u64},
 Anchor{action:RootRecoveryAnchorAction,lease_millis:i64},
 SnapshotRole{expected_role:Option<[u8;32]>,action:RoleAction},
 SnapshotGrant{target:GroupPlacementIdentity,anchor:ArchiveActor,expected_role:[u8;32],expected_grant:Option<[u8;32]>,action:GrantAction},
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RootRecoveryControlRequest{pub route:MetaScopeRoute,pub operation_id:Option<Vec<u8>>,pub original_admin:Option<OriginalRootAdministrator>,pub absolute_deadline:InstantValue,pub action:RootRecoveryControlAction}
/// Stable original operation identity, not an authorization. The same actual
/// active root enrollment must match both fields on mutation AND resolution.
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub struct OriginalRootAdministrator{pub certificate_sha256:[u8;32],pub enrollment_revision:u64}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RootRecoveryActorObservation{pub route:MetaScopeRoute,pub identity:OriginalRootAdministrator,pub logical_id:String,pub process_incarnation:String,pub applied:meta_protocol::storage_model::PersistedLogId,pub observed:InstantValue}
enum OriginalRootOperation{Actor(RootActorIntent),Anchor(RootRecoveryAnchorIntent)}
impl OriginalRootOperation{
 fn from_request(request:&RootRecoveryControlRequest,actor:&CurrentRootActor)->Result<Option<Self>,ReadFailure>{let route=&actor.route;let cert=actor.enrollment.certificate_sha256;let revision=actor.enrollment_revision;let absolute_deadline=request.absolute_deadline;
  let original_operation=matches!(&request.action,RootRecoveryControlAction::Enroll(_)|RootRecoveryControlAction::Revoke{..}|RootRecoveryControlAction::Anchor{..});
  if original_operation{if request.original_admin!=Some(OriginalRootAdministrator{certificate_sha256:cert,enrollment_revision:revision}){return Err(ReadFailure::PermissionDenied)}}else if request.original_admin.is_some(){return Err(ReadFailure::PermissionDenied)}
let op=||request.operation_id.clone().ok_or(ReadFailure::PermissionDenied);
  Ok(Some(match &request.action{
   RootRecoveryControlAction::Enroll(target)=>{let target=RootActorEnrollment{cluster_incarnation:route.cluster_incarnation.clone(),certificate_sha256:target.certificate_sha256,role:target.role.clone(),logical_id:target.logical_id.clone(),process_incarnation:target.process_incarnation.clone(),worker_admission_domain_id:target.worker_admission_domain_id.clone(),root_authority_epoch:route.authority_epoch,registry_authority_epoch:target.registry_authority_epoch,active:true,allowed_scopes:target.allowed_scopes.clone()};Self::Actor(RootActorIntent{operation_id:op()?,administrator_certificate:cert,administrator_revision:revision,absolute_deadline,change:RootActorChange::Enroll(target)})},
   RootRecoveryControlAction::Revoke{certificate,expected_revision}=>Self::Actor(RootActorIntent{operation_id:op()?,administrator_certificate:cert,administrator_revision:revision,absolute_deadline,change:RootActorChange::Revoke{certificate:*certificate,expected_revision:*expected_revision}}),
   RootRecoveryControlAction::Anchor{action,lease_millis}=>Self::Anchor(RootRecoveryAnchorIntent{operation_id:op()?,administrator_certificate:cert,administrator_revision:revision,absolute_deadline,action:*action,lease_millis:*lease_millis}),
   _=>return Ok(None),
  }))
 }
 fn digest(&self)->Result<[u8;32],ReadFailure>{match self{Self::Actor(i)=>i.digest(),Self::Anchor(i)=>i.digest()}.map_err(|_|ReadFailure::PermissionDenied)}
 fn operation_id(&self)->Vec<u8>{match self{Self::Actor(i)=>i.operation_id.clone(),Self::Anchor(i)=>i.operation_id.clone()}}
}
impl RunningGroup{
 pub async fn read_root_recovery_actor(&self,route:MetaScopeRoute,presented_leaf:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<RootRecoveryActorObservation,ReadFailure>{
  if route.scope_id!=ROOT_DIRECTORY_SCOPE||route.group_id!=self.placement().group_id||route.cluster_incarnation!=self.placement().cluster_incarnation{return Err(ReadFailure::StaleRoute)}
  let actor=crate::state_machine::root_control_read::read_current_root_actor(&self.raft,route,presented_leaf,RootActorRole::Administrator,deadline,clock).await?;
  Ok(RootRecoveryActorObservation{route:actor.route,identity:OriginalRootAdministrator{certificate_sha256:actor.enrollment.certificate_sha256,enrollment_revision:actor.enrollment_revision},logical_id:actor.enrollment.logical_id,process_incarnation:actor.enrollment.process_incarnation,applied:actor.applied,observed:actor.observed})
 }
 pub async fn mutate_root_recovery(&self,request:RootRecoveryControlRequest,presented_leaf:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  if request.route.scope_id!=ROOT_DIRECTORY_SCOPE||request.route.group_id!=self.placement().group_id||request.route.cluster_incarnation!=self.placement().cluster_incarnation||request.absolute_deadline!=deadline.absolute{return Err(ReadFailure::StaleRoute)}
  let(actor,archive_evidence)=prepare_root_admin(&self.raft,request.route.clone(),presented_leaf,deadline,clock.clone()).await?;
  let observed=actor.observed;let route=actor.route.clone();let activation=actor.activation_version;let absolute_deadline=request.absolute_deadline;
  let original=OriginalRootOperation::from_request(&request,&actor)?;
  let current_anchor=|a:&ArchiveActor|a.execution_id==ROOT_RECOVERY_EXECUTION_ID&&a.owner_id==actor.enrollment.logical_id&&a.owner_incarnation==actor.enrollment.process_incarnation&&a.fencing_token>0;
  let c=if let Some(original)=original{let digest=original.digest()?;match original{OriginalRootOperation::Actor(intent)=>TypedCommand::RootActor(RootActorCommand{route,intent_sha256:digest,intent,observed_at:observed,activation_version:activation,archive_evidence}),OriginalRootOperation::Anchor(intent)=>TypedCommand::RootRecoveryAnchor(RootRecoveryAnchorCommand::from_intent(&intent,route,observed,activation,archive_evidence).map_err(|_|ReadFailure::PermissionDenied)?)}}else{match request.action{
   RootRecoveryControlAction::SnapshotRole{expected_role,action}=>{if request.operation_id.is_some()||matches!(&action,RoleAction::Issue{actor,..} if !current_anchor(actor)){return Err(ReadFailure::PermissionDenied)}let intent=RoleIntent{route,issuer_credential:presented_leaf,expected_role,deadline:absolute_deadline,action};TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(intent,observed,activation).map_err(|_|ReadFailure::PermissionDenied)?)},
   RootRecoveryControlAction::SnapshotGrant{target,anchor,expected_role,expected_grant,action}=>{if request.operation_id.is_some()||!current_anchor(&anchor){return Err(ReadFailure::PermissionDenied)}let intent=GrantIntent{route,target,actor:anchor,credential:presented_leaf,expected_role,expected_grant,deadline:absolute_deadline,action};TypedCommand::SnapshotInstallGrant(GrantSnapshotInstallCommand::new(intent,observed,activation).map_err(|_|ReadFailure::PermissionDenied)?)},
   _=>return Err(ReadFailure::PermissionDenied),
  }};
  // Actual root admission and all subsequent proposal waits share this one
  // request deadline; a canceled reply after submission remains unknown.
  self.submit_root_control_command(c,deadline,clock).await
 }
 pub async fn resolve_root_recovery_operation(&self,original:RootRecoveryControlRequest,presented_leaf:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(RootControlOperationStatus,Vec<u8>,[u8;32]),ReadFailure>{
  if original.route.scope_id!=ROOT_DIRECTORY_SCOPE||original.route.group_id!=self.placement().group_id||original.route.cluster_incarnation!=self.placement().cluster_incarnation{return Err(ReadFailure::StaleRoute)}
  let actor=crate::state_machine::root_control_read::read_current_root_actor(&self.raft,original.route.clone(),presented_leaf,RootActorRole::Administrator,deadline,clock.clone()).await?;
  let original_intent=OriginalRootOperation::from_request(&original,&actor)?.ok_or(ReadFailure::PermissionDenied)?;let digest=original_intent.digest()?;let op=original_intent.operation_id();
  // No mutation deadline or command observed sample is reconstructed into a
  // proposal. Only the stable original bytes are hashed; current root actor
  // authorization is read again under this one current status deadline.
  let status=resolve_root_operation(&self.raft,original.route,presented_leaf,op.clone(),digest,deadline,clock).await?;Ok((status,op,digest))
 }
}
