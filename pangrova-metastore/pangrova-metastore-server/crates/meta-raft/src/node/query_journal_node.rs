use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},query_journal_command::QueryJournalReceipt};
use meta_state_machine::{QueryJournalAcceptanceReadIntent,QueryJournalTransferReadIntent,QueryJournalTransferObservation};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,source_authority_read::CurrentSourceActorObservation,
 query_journal_read::{self,QueryJournalOriginal,QueryJournalPrepared,JournalClaimIdentity,JournalAcceptanceRead,JournalReadCut,SelectedJournalClaim}};
use super::RunningGroup;
impl RunningGroup{
 pub async fn mutate_query_journal(&self,original:QueryJournalOriginal,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  match query_journal_read::prepare(&self.raft,original,cert,deadline,clock.clone()).await?{
   QueryJournalPrepared::Known(r)=>Ok(TypedResponse::QueryJournal(r)),
   QueryJournalPrepared::New(c)=>self.submit_root_control_command(TypedCommand::QueryJournal(c),deadline,clock).await
  }
 }
 pub async fn resolve_query_journal(&self,original:QueryJournalOriginal,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<QueryJournalReceipt,ReadFailure>{query_journal_read::resolve(&self.raft,original,cert,deadline,clock).await}
 pub async fn read_query_journal_acceptance(&self,intent:QueryJournalAcceptanceReadIntent,cert:[u8;32],provider:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalAcceptanceRead,ReadFailure>{query_journal_read::read_acceptance(&self.raft,intent,cert,provider,deadline,clock).await}
 pub async fn redeem_query_journal_claim(&self,claim:JournalClaimIdentity,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalReadCut<SelectedJournalClaim>,ReadFailure>{query_journal_read::redeem(&self.raft,claim,cert,deadline,clock).await}
 pub async fn read_query_journal_transfer(&self,intent:QueryJournalTransferReadIntent,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalReadCut<QueryJournalTransferObservation>,ReadFailure>{query_journal_read::read_transfer(&self.raft,intent,cert,deadline,clock).await}
 pub async fn read_current_query_journal_provider_actor(&self,route:MetaScopeRoute,cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentSourceActorObservation,ReadFailure>{query_journal_read::read_provider(&self.raft,route,cert,deadline,clock).await}
}
