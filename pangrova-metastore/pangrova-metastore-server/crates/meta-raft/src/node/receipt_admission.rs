//! One actual current selected cold original receipt admission owner.
use std::sync::Arc;
use meta_protocol::receipt_archive_model::{index_pages::{WitnessProofSource,WitnessedArchiveReader,WitnessProofBuilder,OriginalReadUse,read_admission_evidence},retention::AdmissionDecision};
use crate::state_machine::{self,ReadFailure,TrustedReadClock,ReceiptAdmissionRequest,ReceiptAdmissionSelection,ReceiptAdmissionResult,ReceiptAdmissionRangeClaim,ReceiptAdmissionPreflight,ReceiptAdmissionObservationClock,read_deadline::ReadDeadline,root_backup_read::BackupAuthorityObservation};
use super::RunningGroup;
struct ColdReader(Box<dyn WitnessedArchiveReader+Send>);
impl WitnessedArchiveReader for ColdReader{
 fn new_witness(&mut self,root:[u8;32],budget:meta_protocol::immutable_index_pages::PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,meta_protocol::storage_model::CodecError>{self.0.new_witness(root,budget)}
 fn read_exact(&mut self,object:&meta_protocol::immutable_root_ref::ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,meta_protocol::storage_model::CodecError>{self.0.read_exact(object,usage,witness)}
}
impl RunningGroup{
 pub async fn receipt_admission_selection(&self,request:ReceiptAdmissionRequest,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ReceiptAdmissionSelection,ReadFailure>{
  if request.route.group_id!=self.placement.group_id||request.route.cluster_incarnation!=self.placement.cluster_incarnation{return Err(ReadFailure::StaleRoute)}
  state_machine::receipt_admission_read::select_receipt_admission(&self.raft,request,deadline,clock,None).await
 }
 pub(crate) async fn cold_receipt_admission(&self,request:ReceiptAdmissionRequest,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ReceiptAdmissionResult,ReadFailure>{
  let initial=clock.now().map_err(|_|ReadFailure::Unavailable)?;
  let (authority,actual_clock)=tokio::time::timeout_at(deadline.monotonic_end(),self.state.receipt_provider_authority(self.receiver.db_for_startup())).await.map_err(|_|ReadFailure::DeadlineExceeded)?.map_err(|_|ReadFailure::Unavailable)?;
  let clock=ReceiptAdmissionObservationClock::new(actual_clock,deadline,initial).map_err(|_|ReadFailure::Unavailable)?;
  let before=self.receipt_admission_selection(request.clone(),deadline,clock.clone()).await?;
  if before.archive.hot_receipt.is_some(){let decision=before.decide(None).map_err(|_|ReadFailure::Unavailable)?;return Ok(ReceiptAdmissionResult{selected:before,evidence:None,decision,clock})}
  if before.archive.root.count==0{
   let evidence=before.archive.root.empty_admission_evidence(before.archive.limits).map_err(|_|ReadFailure::Unavailable)?;
   let decision=before.decide(Some(&evidence)).map_err(|_|ReadFailure::Unavailable)?;
   return Ok(ReceiptAdmissionResult{selected:before,evidence:Some(evidence),decision,clock})
  }
  let permit=tokio::time::timeout_at(deadline.monotonic_end(),authority.provider_io_permits().acquire_owned()).await.map_err(|_|ReadFailure::DeadlineExceeded)?.map_err(|_|ReadFailure::Unavailable)?;
  let placement=self.placement.clone();let context=before.clone();let provider_clock=clock.clone();let scope=request.route.scope_id.clone();let intent=request.intent.clone();
  let evidence=tokio::time::timeout_at(deadline.monotonic_end(),tokio::task::spawn_blocking(move||{
   let _permit=permit;
   let mut reader=ColdReader(authority.open_receipt_admission(&placement,context.clone(),deadline,provider_clock).map_err(|_|ReadFailure::Unavailable)?);
   let operation=intent.operation_id().map_err(|_|ReadFailure::PermissionDenied)?;let digest=intent.intent_sha256().map_err(|_|ReadFailure::PermissionDenied)?;
   let purpose=intent.purpose();
   if purpose.is_history_read(){
    meta_protocol::receipt_archive_model::index_pages::read_historical_admission_evidence(&context.archive.root,&context.archive.transfer,&scope,&operation,purpose.kind(),&mut reader,context.archive.limits,context.path_budget()).map_err(|_|ReadFailure::Unavailable)
   }else{
    read_admission_evidence(&context.archive.root,&context.archive.transfer,&scope,&operation,purpose.kind(),digest,&mut reader,context.archive.limits,context.path_budget()).map_err(|_|ReadFailure::Unavailable)
   }
  })).await.map_err(|_|ReadFailure::DeadlineExceeded)?.map_err(|_|ReadFailure::Unavailable)??;
  let after=self.receipt_admission_selection(request,deadline,clock.clone()).await?;
  if !before.same_current(&after){return Err(ReadFailure::Unavailable)}
  let decision=after.decide(Some(&evidence)).map_err(|_|ReadFailure::Unavailable)?;
  if matches!(decision,AdmissionDecision::NotAdmittedUnavailable){return Err(ReadFailure::Unavailable)}
  Ok(ReceiptAdmissionResult{selected:after,evidence:Some(evidence),decision,clock})
 }
 pub async fn preflight_receipt_admission_range(&self,claim:ReceiptAdmissionRangeClaim,provider:[u8;32],peer:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ReceiptAdmissionPreflight,ReadFailure>{state_machine::receipt_admission_read::preflight_receipt_admission(&self.raft,claim,provider,peer,deadline,clock).await}
 #[allow(clippy::too_many_arguments)]
 pub async fn verify_receipt_admission_range(&self,claim:ReceiptAdmissionRangeClaim,intent:Arc<dyn WitnessProofSource>,witness:Arc<dyn WitnessProofSource>,provider:[u8;32],peer:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<BackupAuthorityObservation,ReadFailure>{state_machine::receipt_admission_read::verify_receipt_admission_range(&self.raft,claim,intent,witness,provider,peer,deadline,clock).await}
}
