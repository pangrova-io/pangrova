use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},group_provision_model::{RootGroupAccepted,RootGroupAction,RootGroupCommand,RootGroupIntent}};
use crate::state_machine::{root_group_read,ReadFailure,TrustedReadClock,read_deadline::ReadDeadline};
use super::RunningGroup;
impl RunningGroup{
 pub async fn mutate_root_group(&self,route:MetaScopeRoute,intent:RootGroupIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  // Public operator request can never supply a voter activation proof.
  if matches!(&intent.action,RootGroupAction::Activate{..}){return Err(ReadFailure::PermissionDenied)}
  self.submit_original_root_group(route,intent,certificate,deadline,clock).await
 }
 // Only the internal actual authenticated all-voter collector uses this
 // host-internal port for Activate after checking all current target responses.
 // It is not mounted on any public service.
 pub async fn submit_original_root_group(&self,route:MetaScopeRoute,intent:RootGroupIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  let(activation,observed,proof)=match root_group_read::prepare(&self.raft,route.clone(),intent.clone(),certificate,deadline,clock.clone()).await?{
   root_group_read::PreparedRootGroup::Known(r)=>return Ok(TypedResponse::RootGroup(r)),
   root_group_read::PreparedRootGroup::New{activation,observed,proof}=>(activation,observed,proof)};
  let command=RootGroupAccepted::from_intent(&intent,route,observed,activation,Some(proof)).map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::RootGroup(RootGroupCommand::Root(command)),deadline,clock).await
 }
 pub async fn resolve_root_group(&self,route:MetaScopeRoute,intent:RootGroupIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<root_group_read::RootGroupStatus,ReadFailure>{
  if matches!(intent.action,RootGroupAction::Activate{..}){return Err(ReadFailure::PermissionDenied)}root_group_read::resolve(&self.raft,route,intent,certificate,deadline,clock).await
 }
 pub async fn pending_group_activations(&self,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<Vec<crate::state_machine::PendingRootGroupActivation>,ReadFailure>{
  root_group_read::pending_activations(&self.raft,deadline,clock).await
 }
 pub async fn read_root_group_status(&self,route:MetaScopeRoute,group:Vec<u8>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<root_group_read::RootGroupObservation,ReadFailure>{
  root_group_read::status(&self.raft,route,group,certificate,deadline,clock).await
 }
}
