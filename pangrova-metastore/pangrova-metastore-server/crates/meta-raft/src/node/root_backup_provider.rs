//! Actual reverse provider read and exclusive one-use admission entry points.
//! Only this typed node wrapper can construct the durable root backup command.
use super::RunningGroup;
pub use crate::state_machine::receipt_archive_provider_read::retirement::ReceiptRetirementWork;
use meta_protocol::{immutable_root_ref::ImmutableObjectRef,receipt_archive_model::safety::FixedRetentionEvidence};
use std::sync::Arc;
use meta_protocol::{command_model::TypedCommand,receipt_archive_model::{control::ArchiveControlOutcome,transfer::ProviderAdmission}};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,root_backup_read::{BackupAuthorityClaim,BackupAuthorityObservation,BackupStartedClaim,read_current_backup_authority}};
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct BackupPutAdmission{
 pub admission:ProviderAdmission,pub expires_at:meta_protocol::command_model::InstantValue,
 pub provider_logical_id:String,pub provider_process_incarnation:String,
}
impl RunningGroup{
 /// Select one authorized local terminal receipt step. No arbitrary object,
 /// user operation or Raft command can be supplied by the supervisor.
 pub async fn receipt_retirement_work(&self,credential:[u8;32],provider:[u8;32],deadline:ReadDeadline,
     clock:Arc<dyn TrustedReadClock>)->Result<Option<ReceiptRetirementWork>,ReadFailure>{
  crate::state_machine::receipt_archive_provider_read::retirement::select(&self.raft,credential,provider,deadline,clock).await
 }
 /// Bytes are released only on the first committed START for this step.
 pub async fn advance_receipt_retirement(&self,work:&mut ReceiptRetirementWork,
     confirmation:Option<FixedRetentionEvidence>,clock:Arc<dyn TrustedReadClock>)
     ->Result<Option<(BackupStartedClaim,Vec<u8>)>,ReadFailure>{
  let command=work.command(clock.now().map_err(|_|ReadFailure::Unavailable)?,confirmation)?;
  let(id,result)=self.submit_root_control_with_id(TypedCommand::ArchiveControl(command),work.deadline(),clock).await?;
  match result{
   meta_protocol::command_model::TypedResponse::ArchiveControl{applied_revision,outcome:ArchiveControlOutcome::Retired{..},..}
    if applied_revision==id.index&&work.retires()=>Ok(None),
   meta_protocol::command_model::TypedResponse::ArchiveControl{applied_revision,outcome:ArchiveControlOutcome::Updated{..},..}
    if applied_revision==id.index&&!work.retires()=>Ok(work.started(id)),
   _=>Err(ReadFailure::Unavailable)
  }
 }
 /// A late original ACK has its own bounded persistence budget. Apply checks
 /// exact dispatch custody even if the current maintenance role has changed.
 pub async fn acknowledge_receipt_transfer(&self,work:&ReceiptRetirementWork,claim:ProviderAdmission,
     original:ImmutableObjectRef,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(),ReadFailure>{
  let command=work.acknowledge(clock.now().map_err(|_|ReadFailure::Unavailable)?,claim,original)?;
  let(id,result)=self.submit_root_control_with_id(TypedCommand::ArchiveControl(command),deadline,clock).await?;
  match result{
   meta_protocol::command_model::TypedResponse::ArchiveControl{applied_revision,outcome:ArchiveControlOutcome::Updated{..},..}
    if applied_revision==id.index=>Ok(()),
   _=>Err(ReadFailure::Unavailable)
  }
 }
 pub async fn read_receipt_index_witness_preflight(&self,claim:super::ReceiptIndexPathClaim,provider:[u8;32],caller:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<super::CapturedWitnessPreflight,ReadFailure>{
  crate::state_machine::receipt_archive_provider_read::receipt_index_witness_preflight(&self.raft,claim,provider,caller,self.limits.snapshot,deadline,clock).await
 }
 pub async fn read_receipt_index_witness(&self,claim:super::ReceiptIndexPathClaim,proof:Arc<dyn meta_protocol::receipt_archive_model::index_pages::WitnessProofSource>,provider:[u8;32],caller:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<BackupAuthorityObservation,ReadFailure>{
  crate::state_machine::receipt_archive_provider_read::receipt_index_witness(&self.raft,claim,proof,provider,caller,self.limits.snapshot,deadline,clock).await
 }

 /// Header admission only, never a provider range authorization. The full
 /// sealed witness must later enter the original actual selected read.
 pub async fn read_captured_witness_preflight(&self,claim:super::BackupRangeClaim,provider_certificate:[u8;32],original_peer_certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<super::CapturedWitnessPreflight,ReadFailure>{
  crate::state_machine::root_backup_read::read_captured_witness_preflight(&self.raft,self.placement.clone(),claim,provider_certificate,original_peer_certificate,self.limits.snapshot,deadline,clock).await
 }
 pub async fn read_backup_authority(&self,claim:BackupAuthorityClaim,provider_certificate:[u8;32],original_peer_certificate:[u8;32],
  deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<BackupAuthorityObservation,ReadFailure>{
  Ok(read_current_backup_authority(&self.raft,self.placement.clone(),claim,provider_certificate,original_peer_certificate,
      self.limits.snapshot,deadline,clock).await?.observation)
 }
 pub async fn admit_backup_put(&self,started:BackupStartedClaim,provider_certificate:[u8;32],original_peer_certificate:[u8;32],
  claim_id:[u8;32],enrollment_revision:u64,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<BackupPutAdmission,ReadFailure>{
  use meta_protocol::command_model::TypedResponse;
  let selected=read_current_backup_authority(&self.raft,self.placement.clone(),BackupAuthorityClaim::Preview(started.clone()),
    provider_certificate,original_peer_certificate,self.limits.snapshot,deadline,clock.clone()).await?;
  let preview=selected.observation;
  if preview.preview_claim_id!=Some(claim_id)||preview.provider.enrollment_revision!=enrollment_revision||claim_id==[0;32]{
    return Err(ReadFailure::PermissionDenied)
  }
  let Some(command)=selected.admission else{return Err(ReadFailure::Unavailable)};
  // Retain the original monotonic cap; independently narrow the deadline to
  // the exact current original role/anchor/grants expiry before admission.
  let sample=clock.now().map_err(|_|ReadFailure::Unavailable)?;
  deadline.check(sample,None).map_err(|_|ReadFailure::DeadlineExceeded)?;
  let mut narrowed=ReadDeadline::start(sample,deadline.absolute.min(preview.expires_at)).map_err(|_|ReadFailure::DeadlineExceeded)?;
  narrowed.end=narrowed.end.min(deadline.end);
  let (id,response)=self.submit_root_control_with_id(TypedCommand::ArchiveControl(command),narrowed,clock.clone()).await?;
  if !matches!(response,TypedResponse::ArchiveControl{applied_revision,sequence,outcome:ArchiveControlOutcome::Updated{..}}
    if applied_revision==id.index&&sequence==started.slot.sequence){
    // This is not a receipt lookup: repeated or unresolved admission must
    // never be returned as one new physical provider PUT permission.
    return Err(ReadFailure::PermissionDenied)
  }
  let completed=clock.now().map_err(|_|ReadFailure::Unavailable)?;
  narrowed.check(completed,Some(sample)).map_err(|_|ReadFailure::Unavailable)?;
  Ok(BackupPutAdmission{admission:ProviderAdmission{start_log:started.started_at,admitted_log:id,provider:preview.provider,claim_id},
    expires_at:preview.expires_at,provider_logical_id:preview.provider_logical_id,
    provider_process_incarnation:preview.provider_process_incarnation})
 }
}
