use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},query_journal_command::QueryJournalReceipt};
use meta_state_machine::{QueryJournalAcceptanceReadIntent,QueryJournalTransferReadIntent,QueryJournalTransferObservation};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,source_authority_read::CurrentSourceActorObservation,
 query_journal_read::{self,QueryJournalOriginal,QueryJournalPrepared,JournalClaimIdentity,JournalAcceptanceRead,JournalReadCut,SelectedJournalClaim}};
use super::RunningGroup;
impl RunningGroup{
 pub async fn mutate_query_journal(&self,original:QueryJournalOriginal,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  match query_journal_read::prepare(&self.raft,original.clone(),cert,None,deadline,clock.clone()).await?{
   QueryJournalPrepared::Known(r)=>Ok(TypedResponse::QueryJournal(r)),
   QueryJournalPrepared::New(c)=>self.submit_root_control_command(TypedCommand::QueryJournal(c),deadline,clock).await,
   QueryJournalPrepared::Cold(command)=>{
    use meta_protocol::{receipt_admission_intent::ReceiptAdmissionIntent,receipt_archive_model::retention::AdmissionDecision,state_model::OperationReceipt};
    let request=crate::state_machine::ReceiptAdmissionRequest{route:original.route.clone(),user_certificate:cert,intent:Arc::new(ReceiptAdmissionIntent::QueryJournal{intent:original.intent.clone(),absolute_deadline:original.absolute_deadline,resolve:false})};
    let result=self.cold_receipt_admission(request,deadline,clock.clone()).await?;
    let (deadline,clock,_)=result.finish_timing(deadline)?;
    if let AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(r))=&result.decision{return Ok(TypedResponse::QueryJournal(r.clone()))}
    let actor=&result.selected.actor;
    if actor.enrollment_revision!=command.transport.enrollment_revision||actor.enrollment_sha256!=command.transport.enrollment_sha256||actor.permanent_process_sha256!=command.transport.permanent_process_sha256||actor.root_route!=command.transport.root_route||actor.registry_route!=command.transport.registry_route||result.selected.archive.activation_version!=command.activation_version{return Err(ReadFailure::PermissionDenied)}
    if !matches!(result.decision,AdmissionDecision::ProvenNewOperation){return Err(ReadFailure::PermissionDenied)}
    match query_journal_read::prepare(&self.raft,original,cert,result.evidence,deadline,clock.clone()).await?{
     QueryJournalPrepared::Known(r)=>{let observed=clock.now().map_err(|_|ReadFailure::Unavailable)?;if deadline.check(observed,None).is_err(){return Err(ReadFailure::DeadlineExceeded)}Ok(TypedResponse::QueryJournal(r))},
     QueryJournalPrepared::New(c)=>self.submit_root_control_command(TypedCommand::QueryJournal(c),deadline,clock).await,
     QueryJournalPrepared::Cold(_)=>Err(ReadFailure::Unavailable),
    }
   }
  }
 }
 pub async fn resolve_query_journal(&self,original:QueryJournalOriginal,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<QueryJournalReceipt,ReadFailure>{{
  use meta_protocol::{receipt_admission_intent::ReceiptAdmissionIntent,receipt_archive_model::retention::AdmissionDecision,state_model::OperationReceipt};
  match query_journal_read::resolve(&self.raft,original.clone(),cert,deadline,clock.clone()).await?{
   query_journal_read::QueryJournalResolve::Known(r)=>Ok(r),
   query_journal_read::QueryJournalResolve::Missing=>Err(ReadFailure::Unavailable),
   query_journal_read::QueryJournalResolve::Cold=>{
    let request=crate::state_machine::ReceiptAdmissionRequest{route:original.route,user_certificate:cert,intent:Arc::new(ReceiptAdmissionIntent::QueryJournal{intent:original.intent,absolute_deadline:original.absolute_deadline,resolve:true})};
    let result=self.cold_receipt_admission(request,deadline,clock).await?;
    result.finish_timing(deadline)?;
    match result.decision{AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(r))=>Ok(r),AdmissionDecision::Conflict=>Err(ReadFailure::PermissionDenied),_=>Err(ReadFailure::Unavailable)}
   }
  }
 }}
 pub async fn read_query_journal_acceptance(&self,intent:QueryJournalAcceptanceReadIntent,cert:[u8;32],provider:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalAcceptanceRead,ReadFailure>{query_journal_read::read_acceptance(&self.raft,intent,cert,provider,deadline,clock).await}
 pub async fn redeem_query_journal_claim(&self,claim:JournalClaimIdentity,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalReadCut<SelectedJournalClaim>,ReadFailure>{query_journal_read::redeem(&self.raft,claim,cert,deadline,clock).await}
 pub async fn read_query_journal_transfer(&self,intent:QueryJournalTransferReadIntent,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalReadCut<QueryJournalTransferObservation>,ReadFailure>{query_journal_read::read_transfer(&self.raft,intent,cert,deadline,clock).await}
 pub async fn read_current_query_journal_provider_actor(&self,route:MetaScopeRoute,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentSourceActorObservation,ReadFailure>{query_journal_read::read_provider(&self.raft,route,cert,deadline,clock).await}
}
