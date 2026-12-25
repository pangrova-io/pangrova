use std::sync::Arc;
use meta_protocol::command_model::{TypedCommand,TypedResponse};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,source_authority_read::{self,SourceAuthorityOriginal,SourceAuthorityPrepared,SourceAuthorityStatus,SourceSelectedObservation,CurrentSourceActorObservation,SelectedSqlSessionObservation,OriginalSqlSessionRead}};
use super::RunningGroup;
impl RunningGroup{
 pub async fn mutate_source_authority(&self,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  match source_authority_read::prepare(&self.raft,original,certificate,deadline,clock.clone()).await?{
   SourceAuthorityPrepared::Known(r)=>Ok(TypedResponse::SourceAuthority(r)),
   SourceAuthorityPrepared::New(c)=>self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await
  }
 }
 pub async fn register_original_source_task(&self,route:meta_protocol::command_model::MetaScopeRoute,request:meta_protocol::source_task_model::OriginalTaskSelectionRequest,archive_evidence:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  match source_authority_read::prepare_original_task_registration(&self.raft,route,request,archive_evidence,certificate,deadline,clock.clone()).await?{
   SourceAuthorityPrepared::Known(r)=>Ok(TypedResponse::SourceAuthority(r)),
   SourceAuthorityPrepared::New(c)=>self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await
  }
 }
 pub async fn resolve_source_authority(&self,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityStatus,ReadFailure>{
  source_authority_read::resolve(&self.raft,original,certificate,deadline,clock).await
 }
 pub async fn read_catalog_config_transfer(&self,original:SourceAuthorityOriginal,purpose:meta_protocol::source_catalog_model::CatalogConfigReadPurpose,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceSelectedObservation<meta_protocol::source_catalog_model::CatalogConfigTransfer>,ReadFailure>{source_authority_read::read_catalog_config_transfer(&self.raft,original,purpose,certificate,deadline,clock).await}
 pub async fn read_source_query_admission(&self,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceSelectedObservation<meta_protocol::source_sql_session_model::OriginalQueryAdmission>,ReadFailure>{source_authority_read::read_source_query_admission(&self.raft,original,certificate,deadline,clock).await}
 pub async fn read_current_source_actor(&self,route:meta_protocol::command_model::MetaScopeRoute,role:meta_protocol::root_directory_model::RootActorRole,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentSourceActorObservation,ReadFailure>{source_authority_read::read_current_source_actor(&self.raft,route,role,certificate,deadline,clock).await}
 pub async fn read_source_sql_session(&self,route:meta_protocol::command_model::MetaScopeRoute,intent:OriginalSqlSessionRead,archive_evidence:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SelectedSqlSessionObservation,ReadFailure>{source_authority_read::read_source_sql_session(&self.raft,route,intent,archive_evidence,certificate,deadline,clock).await}
 pub async fn read_worker_execution_authority(&self,root:meta_protocol::command_model::MetaScopeRoute,registry:meta_protocol::command_model::MetaScopeRoute,intent:meta_state_machine::WorkerExecutionProofIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<crate::state_machine::WorkerExecutionAuthorityObservation,ReadFailure>{source_authority_read::worker_execution_authority_raft::read_worker_execution_authority(&self.raft,root,registry,intent,certificate,deadline,clock).await}
}
