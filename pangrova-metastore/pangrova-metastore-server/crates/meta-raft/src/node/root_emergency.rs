use super::RunningGroup;
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,root_emergency_read::{self,EmergencyPreflight}};
use meta_protocol::command_model::{TypedCommand,TypedResponse};
use std::sync::Arc;
pub use crate::state_machine::root_emergency_read::{SignedRootEmergencyIntent,OriginalEmergencyReceipt};
impl RunningGroup{
 pub async fn recover_root_administrator(&self,signed:SignedRootEmergencyIntent,presented:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<OriginalEmergencyReceipt,ReadFailure>{
  let intent=signed.details(presented)?;let digest=intent.digest().map_err(|_|ReadFailure::PermissionDenied)?;
  let command=match root_emergency_read::prepare(&self.raft,signed,presented,deadline,clock.clone()).await?{
   EmergencyPreflight::Known(receipt)=>return Ok(receipt),EmergencyPreflight::New(command)=>command,
  };
  let(id,response)=self.submit_root_control_with_id(TypedCommand::RootEmergency(command),deadline,clock).await?;
  let receipt=match response{
   TypedResponse::RootEmergency(r) if r.operation_id==intent.operation_id&&r.intent_sha256==digest&&r.new_certificate==presented&&r.previous_certificate==intent.old_certificate&&r.applied_revision<=id.index=>r,
   TypedResponse::RootActorRejected{..}=>return Err(ReadFailure::PermissionDenied),
   _=>return Err(ReadFailure::Unavailable),
  };
  Ok(OriginalEmergencyReceipt{receipt,observed_applied:id})
 }
 pub async fn resolve_root_administrator_recovery(&self,signed:SignedRootEmergencyIntent,presented:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<OriginalEmergencyReceipt,ReadFailure>{
  root_emergency_read::resolve(&self.raft,signed,presented,deadline,clock).await
 }
}
