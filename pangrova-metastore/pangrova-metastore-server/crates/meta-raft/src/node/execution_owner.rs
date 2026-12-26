//! Sole generic original execution owner proposals, on the same actual root
//! group and original proposal capacity gate as every co-located domain.
use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},execution_owner_model::{ExecutionOwnerIntent,ExecutionOwnerCommand}};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,execution_owner_read::{self,ExecutionOwnership,ExecutionOperationStatus}};
use super::RunningGroup;
impl RunningGroup{
 pub async fn mutate_execution_owner(&self,route:MetaScopeRoute,intent:ExecutionOwnerIntent,digest:[u8;32],certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  if intent.digest().map_err(|_|ReadFailure::PermissionDenied)?!=digest{return Err(ReadFailure::PermissionDenied)}
  let execution_owner_read::PreparedExecution{enrollment_revision,mut observed,activation,evidence,..}=execution_owner_read::prepare(&self.raft,&route,&intent.owner,certificate,deadline,clock.clone()).await?;
  let (mut deadline,mut clock)=(deadline,clock);
  let evidence=if evidence.is_none(){
   use meta_protocol::{receipt::admission::ReceiptAdmissionIntent,receipt::archive::retention::AdmissionDecision,state_model::OperationReceipt};
   let request=crate::state_machine::ReceiptAdmissionRequest{route:route.clone(),user_certificate:certificate,intent:Arc::new(ReceiptAdmissionIntent::Execution{intent:intent.clone(),resolve:false})};
   let result=self.cold_receipt_admission(request,deadline,clock.clone()).await?;
   let (bounded,accumulated,latest)=result.finish_timing(deadline)?;deadline=bounded;clock=accumulated;
   if let AdmissionDecision::ExactReplay(OperationReceipt::ExecutionOwner(r))=result.decision{return Ok(TypedResponse::ExecutionOwner(r))}
   if !matches!(result.decision,AdmissionDecision::ProvenNewOperation){return Err(ReadFailure::PermissionDenied)}
   if result.selected.actor.enrollment_revision!=enrollment_revision||result.selected.archive.activation_version!=activation{return Err(ReadFailure::PermissionDenied)}
   observed=latest;result.evidence
  }else{evidence};
  let command=ExecutionOwnerCommand::from_intent(&intent,route,certificate,enrollment_revision,observed,activation,evidence).map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::ExecutionOwner(command),deadline,clock).await
 }
 pub async fn resolve_execution_owner(&self,route:MetaScopeRoute,intent:ExecutionOwnerIntent,digest:[u8;32],certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ExecutionOperationStatus,ReadFailure>{{
  use meta_protocol::{receipt::admission::ReceiptAdmissionIntent,receipt::archive::retention::AdmissionDecision,state_model::OperationReceipt};
  let result=execution_owner_read::resolve(&self.raft,route.clone(),intent.clone(),digest,certificate,deadline,clock.clone()).await?;
  if !matches!(result,ExecutionOperationStatus::Unavailable){return Ok(result)}
  let request=crate::state_machine::ReceiptAdmissionRequest{route,user_certificate:certificate,intent:Arc::new(ReceiptAdmissionIntent::Execution{intent,resolve:true})};
  let result=self.cold_receipt_admission(request,deadline,clock).await?;
  result.finish_timing(deadline)?;
  match result.decision{
   AdmissionDecision::ExactReplay(OperationReceipt::ExecutionOwner(r))=>Ok(ExecutionOperationStatus::Receipt(r)),
   AdmissionDecision::ProvenNewOperation=>Ok(ExecutionOperationStatus::KnownMissing{applied:result.selected.archive.applied,observed:result.selected.observed}),
   AdmissionDecision::Conflict=>Err(ReadFailure::PermissionDenied),
   _=>Ok(ExecutionOperationStatus::Unavailable),
  }
 }}
 pub async fn read_execution_ownership(&self,route:MetaScopeRoute,execution_id:String,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ExecutionOwnership,ReadFailure>{execution_owner_read::read_ownership(&self.raft,route,execution_id,certificate,deadline,clock).await}
}
