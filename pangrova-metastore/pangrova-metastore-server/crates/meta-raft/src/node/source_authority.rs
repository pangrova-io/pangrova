use std::sync::Arc;
use meta_protocol::command_model::{MetaScopeRoute,TypedCommand,TypedResponse};
use meta_protocol::receipt::archive::retention::{AdmissionDecision,ArchiveAdmissionEvidence};
use meta_protocol::receipt::admission::ReceiptAdmissionIntent;
use meta_protocol::source_bootstrap_command::SourceBootstrapIntent;
use meta_protocol::source_publication_model::SourceIntentPreimage;
use meta_protocol::source_sql_session_model::{SqlSessionReadPurpose,SqlSessionReceiptRead};
use crate::state_machine::{ReadFailure,TrustedReadClock,read_deadline::ReadDeadline,ReceiptAdmissionRequest,source_authority_read::{self,SourceAuthorityOriginal,SourceAuthorityPrepared,SourceAuthorityResolved,SourceAuthorityStatus,SourceSelectedObservation,CurrentSourceActorObservation,SelectedSqlSessionObservation,SourceSqlSessionReadOutcome,OriginalSqlSessionRead,CatalogAclReadObservation,ManagedIcebergCatalogReadObservation}};
use super::RunningGroup;
impl RunningGroup{
 pub(super) async fn cold_source_evidence(&self,route:MetaScopeRoute,certificate:[u8;32],intent:ReceiptAdmissionIntent,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(ReadDeadline,Arc<dyn TrustedReadClock>,Option<ArchiveAdmissionEvidence>),ReadFailure>{
  let request=ReceiptAdmissionRequest{route,user_certificate:certificate,intent:Arc::new(intent)};
  let result=self.cold_receipt_admission(request,deadline,clock).await?;
  let(bounded,accumulated,_)=result.finish_timing(deadline)?;
  if matches!(result.decision,AdmissionDecision::Conflict){return Err(ReadFailure::PermissionDenied)}
  Ok((bounded,accumulated,result.evidence))
 }
 pub(super) async fn cold_source_authority_original(&self,original:&SourceAuthorityOriginal,resolve:bool,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(ReadDeadline,Arc<dyn TrustedReadClock>,Option<ArchiveAdmissionEvidence>),ReadFailure>{
  let preimage=SourceIntentPreimage{scope_id:original.route.scope_id.clone(),operation_id:original.operation_id.clone(),absolute_deadline:original.absolute_deadline,intent:original.intent.clone()};
  if preimage.digest().map_err(|_|ReadFailure::PermissionDenied)?!=original.intent_sha256{return Err(ReadFailure::PermissionDenied)}
  self.cold_source_evidence(original.route.clone(),certificate,ReceiptAdmissionIntent::SourceAuthority{preimage:Box::new(preimage),resolve},deadline,clock).await
 }
 pub(super) async fn cold_source_bootstrap(&self,route:MetaScopeRoute,intent:SourceBootstrapIntent,resolve:bool,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(ReadDeadline,Arc<dyn TrustedReadClock>,Option<ArchiveAdmissionEvidence>),ReadFailure>{
  self.cold_source_evidence(route,certificate,ReceiptAdmissionIntent::SourceBootstrap{intent:Box::new(intent),resolve},deadline,clock).await
 }
 async fn cold_source_history(&self,route:MetaScopeRoute,intent:&OriginalSqlSessionRead,operation_id:Vec<u8>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(ReadDeadline,Arc<dyn TrustedReadClock>,Option<ArchiveAdmissionEvidence>),ReadFailure>{
  let read=match intent{
   OriginalSqlSessionRead::Known(i)=>match &i.purpose{
    SqlSessionReadPurpose::AssignmentReceipt{..}=>SqlSessionReceiptRead::Assignment(i.clone()),
    SqlSessionReadPurpose::ActiveHead=>return Err(ReadFailure::PermissionDenied),
   },
   OriginalSqlSessionRead::Open(i)=>SqlSessionReceiptRead::Open(i.clone()),
  };
  if read.operation_id().map_err(|_|ReadFailure::PermissionDenied)?!=operation_id{return Err(ReadFailure::PermissionDenied)}
  self.cold_source_evidence(route,certificate,ReceiptAdmissionIntent::SourceAuthorityHistory{read},deadline,clock).await
 }
 pub async fn read_file_registry(&self,route:meta_protocol::command_model::MetaScopeRoute,query:meta_protocol::source_file_model::FileRegistryQuery,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<crate::state_machine::source_file_read::SelectedFileRegistryObservation,ReadFailure>{crate::state_machine::source_file_read::read_file_registry(&self.raft,route,query,certificate,deadline,clock).await}
 pub async fn mutate_source_authority(&self,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  let(mut deadline,mut clock)=(deadline,clock);
  let mut original=original;
  let prepared=match source_authority_read::prepare(&self.raft,original.clone(),certificate,deadline,clock.clone()).await?{
   SourceAuthorityPrepared::Cold(cold)=>{
    let(bounded,accumulated,evidence)=self.cold_source_authority_original(&cold,false,certificate,deadline,clock).await?;
    deadline=bounded;clock=accumulated;original=cold;original.archive_evidence=evidence;
    source_authority_read::prepare(&self.raft,original,certificate,deadline,clock.clone()).await?
   },
   other=>other,
  };
  match prepared{
   SourceAuthorityPrepared::Known(r)=>Ok(TypedResponse::SourceAuthority(r)),
   SourceAuthorityPrepared::New(c)=>self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await,
   SourceAuthorityPrepared::Cold(_)|SourceAuthorityPrepared::ColdTask{..}=>Err(ReadFailure::Unavailable),
  }
 }
 pub async fn register_original_source_task(&self,route:meta_protocol::command_model::MetaScopeRoute,request:meta_protocol::source_task_model::OriginalTaskSelectionRequest,archive_evidence:Option<meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  let(mut deadline,mut clock)=(deadline,clock);
  let prepared=match source_authority_read::prepare_original_task_registration(&self.raft,route,request,archive_evidence,certificate,deadline,clock.clone()).await?{
   SourceAuthorityPrepared::ColdTask{original,request}=>{
    let(bounded,accumulated,evidence)=self.cold_source_authority_original(&original,false,certificate,deadline,clock).await?;
    deadline=bounded;clock=accumulated;
    match source_authority_read::prepare_original_task_registration(&self.raft,original.route.clone(),request,evidence,certificate,deadline,clock.clone()).await?{
     SourceAuthorityPrepared::Known(r)=>return Ok(TypedResponse::SourceAuthority(r)),
     SourceAuthorityPrepared::New(c)=>return self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await,
     SourceAuthorityPrepared::Cold(_)|SourceAuthorityPrepared::ColdTask{..}=>return Err(ReadFailure::Unavailable),
    }
   },
   other=>other,
  };
  match prepared{
   SourceAuthorityPrepared::Known(r)=>Ok(TypedResponse::SourceAuthority(r)),
   SourceAuthorityPrepared::New(c)=>self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await,
   SourceAuthorityPrepared::Cold(_)|SourceAuthorityPrepared::ColdTask{..}=>Err(ReadFailure::Unavailable),
  }
 }
 pub async fn resolve_source_authority(&self,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityStatus,ReadFailure>{
  match source_authority_read::resolve(&self.raft,original,certificate,deadline,clock.clone()).await?{
   SourceAuthorityResolved::Status(s)=>Ok(s),
   SourceAuthorityResolved::Cold(cold)=>{
    let(bounded,accumulated,evidence)=match self.cold_source_authority_original(&cold,true,certificate,deadline,clock).await{
     Ok(v)=>v,Err(ReadFailure::Unavailable|ReadFailure::NoQuorum)=>return Ok(SourceAuthorityStatus::Unavailable),Err(e)=>return Err(e),
    };
    let mut original=cold;original.archive_evidence=evidence;
    match source_authority_read::resolve(&self.raft,original,certificate,bounded,accumulated).await?{
     SourceAuthorityResolved::Status(s)=>Ok(s),
     SourceAuthorityResolved::Cold(_)=>Ok(SourceAuthorityStatus::Unavailable),
    }
   },
  }
 }
 pub async fn read_catalog_config_transfer(&self,original:SourceAuthorityOriginal,purpose:meta_protocol::source_catalog_model::CatalogConfigReadPurpose,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceSelectedObservation<meta_protocol::source_catalog_model::CatalogConfigTransfer>,ReadFailure>{source_authority_read::read_catalog_config_transfer(&self.raft,original,purpose,certificate,deadline,clock).await}
 pub async fn read_source_query_admission(&self,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(SourceSelectedObservation<meta_protocol::source_sql_session_model::OriginalQueryAdmission>,crate::state_machine::ReadPublication),ReadFailure>{source_authority_read::read_source_query_admission(&self.raft,original,certificate,deadline,clock).await}
 pub async fn read_current_source_actor(&self,route:meta_protocol::command_model::MetaScopeRoute,role:meta_protocol::root_directory_model::RootActorRole,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentSourceActorObservation,ReadFailure>{source_authority_read::read_current_source_actor(&self.raft,route,role,certificate,deadline,clock).await}
 pub async fn read_catalog_acl(&self,route:meta_protocol::command_model::MetaScopeRoute,tenant:String,principal:String,check:Option<meta_state_machine::CatalogAclCheck>,expected_authorization_revision:Option<u64>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CatalogAclReadObservation,ReadFailure>{source_authority_read::read_catalog_acl(&self.raft,route,tenant,principal,check,expected_authorization_revision,certificate,deadline,clock).await}
 pub async fn read_file_acl(&self,route:meta_protocol::command_model::MetaScopeRoute,tenant:Option<String>,principal:String,check:Option<meta_state_machine::FileAclCheck>,expected_authorization_revision:Option<u64>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CatalogAclReadObservation,ReadFailure>{source_authority_read::read_file_acl(&self.raft,route,tenant,principal,check,expected_authorization_revision,certificate,deadline,clock).await}
 pub async fn read_managed_iceberg_catalog(&self,route:meta_protocol::command_model::MetaScopeRoute,tenant:String,principal:String,catalog:String,query:meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogQuery,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ManagedIcebergCatalogReadObservation,ReadFailure>{source_authority_read::read_managed_iceberg_catalog(&self.raft,route,tenant,principal,catalog,query,certificate,deadline,clock).await}
 pub async fn read_source_sql_session(&self,route:meta_protocol::command_model::MetaScopeRoute,intent:OriginalSqlSessionRead,archive_evidence:Option<meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SelectedSqlSessionObservation,ReadFailure>{
  match source_authority_read::read_source_sql_session(&self.raft,route,intent,archive_evidence,certificate,deadline,clock.clone()).await?{
   SourceSqlSessionReadOutcome::Selected(selected)=>Ok(selected),
   SourceSqlSessionReadOutcome::Cold{route,intent,operation_id}=>{
    let(bounded,accumulated,evidence)=match self.cold_source_history(route.clone(),&intent,operation_id,certificate,deadline,clock).await{
     Ok(v)=>v,Err(ReadFailure::Unavailable|ReadFailure::NoQuorum)=>return Err(ReadFailure::PermissionDenied),Err(e)=>return Err(e),
    };
    match source_authority_read::read_source_sql_session(&self.raft,route,intent,evidence,certificate,bounded,accumulated).await?{
     SourceSqlSessionReadOutcome::Selected(selected)=>Ok(selected),
     SourceSqlSessionReadOutcome::Cold{..}=>Err(ReadFailure::PermissionDenied),
    }
   },
  }
 }
 pub async fn read_worker_execution_authority(&self,root:meta_protocol::command_model::MetaScopeRoute,registry:meta_protocol::command_model::MetaScopeRoute,intent:meta_state_machine::WorkerExecutionProofIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<crate::state_machine::WorkerExecutionAuthorityObservation,ReadFailure>{source_authority_read::worker_execution_authority_raft::read_worker_execution_authority(&self.raft,root,registry,intent,certificate,deadline,clock).await}
}
