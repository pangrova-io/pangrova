use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},source_bootstrap_command::{SourceBootstrapCommand,SourceBootstrapIntent}};
use crate::state_machine::{source_bootstrap_read,ReadFailure,TrustedReadClock,read_deadline::ReadDeadline};
use super::RunningGroup;
use crate::state_machine::source_bootstrap_read::CatalogConfigQualificationOriginal;
impl RunningGroup{
 pub async fn mutate_source_bootstrap(&self,root_route:MetaScopeRoute,intent:SourceBootstrapIntent,archive_evidence:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  let(activation,observed,proof)=match source_bootstrap_read::prepare(&self.raft,root_route.clone(),intent.clone(),archive_evidence,certificate,deadline,clock.clone()).await?{source_bootstrap_read::SourceBootstrapPrepared::Known(r)=>return Ok(TypedResponse::SourceAuthority(r)),source_bootstrap_read::SourceBootstrapPrepared::New{activation,observed,proof}=>(activation,observed,proof)};
  let command=SourceBootstrapCommand::from_intent(&intent,root_route,observed,activation,proof).map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::SourceBootstrap(command),deadline,clock).await
 }
 pub async fn resolve_source_bootstrap(&self,root_route:MetaScopeRoute,intent:SourceBootstrapIntent,archive_evidence:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<source_bootstrap_read::SourceBootstrapStatus,ReadFailure>{
  source_bootstrap_read::resolve(&self.raft,root_route,intent,archive_evidence,certificate,deadline,clock).await
 }

 pub async fn install_catalog_config_qualification(&self,root_route:MetaScopeRoute,original:CatalogConfigQualificationOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  match source_bootstrap_read::prepare_qualification(&self.raft,root_route,original,certificate,deadline,clock.clone()).await?{
   source_bootstrap_read::CatalogConfigPrepared::Known(r)=>Ok(TypedResponse::SourceAuthority(r)),
   source_bootstrap_read::CatalogConfigPrepared::New(c)=>self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await
  }
 }
 pub async fn resolve_catalog_config_qualification(&self,root_route:MetaScopeRoute,original:CatalogConfigQualificationOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<source_bootstrap_read::SourceBootstrapStatus,ReadFailure>{
  source_bootstrap_read::resolve_qualification(&self.raft,root_route,original,certificate,deadline,clock).await
 }
}
