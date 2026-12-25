use std::sync::Arc;
use meta_protocol::{command_model::{MetaScopeRoute,TypedCommand,TypedResponse},receipt_archive_model::retention::ArchiveAdmissionEvidence,source_bootstrap_command::{SourceBootstrapCommand,SourceBootstrapIntent},source_publication_model::{SourceIntent,SourceIntentPreimage}};
use crate::state_machine::{source_bootstrap_read,ReadFailure,TrustedReadClock,read_deadline::ReadDeadline};
use super::RunningGroup;
use crate::state_machine::source_bootstrap_read::CatalogConfigQualificationOriginal;
impl RunningGroup{
 async fn cold_source_qualification(&self,original:&CatalogConfigQualificationOriginal,resolve:bool,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<(ReadDeadline,Arc<dyn TrustedReadClock>,Option<ArchiveAdmissionEvidence>),ReadFailure>{
  let preimage=SourceIntentPreimage{scope_id:original.route.scope_id.clone(),operation_id:original.operation_id.clone(),absolute_deadline:original.absolute_deadline,intent:SourceIntent::QualifyCatalogConfig(original.qualification.clone())};
  if preimage.digest().map_err(|_|ReadFailure::PermissionDenied)?!=original.intent_sha256{return Err(ReadFailure::PermissionDenied)}
  self.cold_source_evidence(original.route.clone(),certificate,meta_protocol::receipt_admission_intent::ReceiptAdmissionIntent::SourceAuthority{preimage:Box::new(preimage),resolve},deadline,clock).await
 }
 pub async fn mutate_source_bootstrap(&self,root_route:MetaScopeRoute,intent:SourceBootstrapIntent,archive_evidence:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  let(mut deadline,mut clock)=(deadline,clock);
  let(activation,observed,proof)=match source_bootstrap_read::prepare(&self.raft,root_route.clone(),intent.clone(),archive_evidence,certificate,deadline,clock.clone()).await?{
   source_bootstrap_read::SourceBootstrapPrepared::Known(r)=>return Ok(TypedResponse::SourceAuthority(r)),
   source_bootstrap_read::SourceBootstrapPrepared::New{activation,observed,proof}=>(activation,observed,proof),
   source_bootstrap_read::SourceBootstrapPrepared::Cold(cold)=>{
    let target_route=cold.target_route.clone();
    let(bounded,accumulated,evidence)=self.cold_source_bootstrap(target_route,cold,false,certificate,deadline,clock).await?;
    deadline=bounded;clock=accumulated;
    match source_bootstrap_read::prepare(&self.raft,root_route.clone(),intent.clone(),evidence,certificate,deadline,clock.clone()).await?{
     source_bootstrap_read::SourceBootstrapPrepared::Known(r)=>return Ok(TypedResponse::SourceAuthority(r)),
     source_bootstrap_read::SourceBootstrapPrepared::New{activation,observed,proof}=>(activation,observed,proof),
     source_bootstrap_read::SourceBootstrapPrepared::Cold(_)=>return Err(ReadFailure::Unavailable),
    }
   },
  };
  let command=SourceBootstrapCommand::from_intent(&intent,root_route,observed,activation,proof).map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::SourceBootstrap(command),deadline,clock).await
 }
 pub async fn resolve_source_bootstrap(&self,root_route:MetaScopeRoute,intent:SourceBootstrapIntent,archive_evidence:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<source_bootstrap_read::SourceBootstrapStatus,ReadFailure>{
  match source_bootstrap_read::resolve(&self.raft,root_route.clone(),intent.clone(),archive_evidence,certificate,deadline,clock.clone()).await?{
   source_bootstrap_read::SourceBootstrapResolved::Status(status)=>Ok(status),
   source_bootstrap_read::SourceBootstrapResolved::Cold(cold)=>{
    let target_route=cold.target_route.clone();
    let(bounded,accumulated,evidence)=match self.cold_source_bootstrap(target_route,cold,true,certificate,deadline,clock).await{
     Ok(v)=>v,Err(ReadFailure::Unavailable|ReadFailure::NoQuorum)=>return Ok(source_bootstrap_read::SourceBootstrapStatus::Unavailable),Err(e)=>return Err(e),
    };
    match source_bootstrap_read::resolve(&self.raft,root_route,intent,evidence,certificate,bounded,accumulated).await?{
     source_bootstrap_read::SourceBootstrapResolved::Status(status)=>Ok(status),
     source_bootstrap_read::SourceBootstrapResolved::Cold(_)=>Ok(source_bootstrap_read::SourceBootstrapStatus::Unavailable),
    }
   },
  }
 }
 pub async fn install_catalog_config_qualification(&self,root_route:MetaScopeRoute,original:CatalogConfigQualificationOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<TypedResponse,ReadFailure>{
  let(mut deadline,mut clock)=(deadline,clock);
  let mut original=original;
  let prepared=match source_bootstrap_read::prepare_qualification(&self.raft,root_route.clone(),original.clone(),certificate,deadline,clock.clone()).await?{
   source_bootstrap_read::CatalogConfigPrepared::Cold(cold)=>{
    let(bounded,accumulated,evidence)=self.cold_source_qualification(&cold,false,certificate,deadline,clock).await?;
    deadline=bounded;clock=accumulated;original=cold;original.archive_evidence=evidence;
    source_bootstrap_read::prepare_qualification(&self.raft,root_route,original,certificate,deadline,clock.clone()).await?
   },
   other=>other,
  };
  match prepared{
   source_bootstrap_read::CatalogConfigPrepared::Known(r)=>Ok(TypedResponse::SourceAuthority(r)),
   source_bootstrap_read::CatalogConfigPrepared::New(c)=>self.submit_root_control_command(TypedCommand::SourceAuthority(c),deadline,clock).await,
   source_bootstrap_read::CatalogConfigPrepared::Cold(_)=>Err(ReadFailure::Unavailable),
  }
 }
 pub async fn resolve_catalog_config_qualification(&self,root_route:MetaScopeRoute,original:CatalogConfigQualificationOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<source_bootstrap_read::SourceBootstrapStatus,ReadFailure>{
  match source_bootstrap_read::resolve_qualification(&self.raft,root_route.clone(),original.clone(),certificate,deadline,clock.clone()).await?{
   source_bootstrap_read::CatalogConfigResolved::Status(status)=>Ok(status),
   source_bootstrap_read::CatalogConfigResolved::Cold(cold)=>{
    let(bounded,accumulated,evidence)=match self.cold_source_qualification(&cold,true,certificate,deadline,clock).await{
     Ok(v)=>v,Err(ReadFailure::Unavailable|ReadFailure::NoQuorum)=>return Ok(source_bootstrap_read::SourceBootstrapStatus::Unavailable),Err(e)=>return Err(e),
    };
    let mut original=cold;original.archive_evidence=evidence;
    match source_bootstrap_read::resolve_qualification(&self.raft,root_route,original,certificate,bounded,accumulated).await?{
     source_bootstrap_read::CatalogConfigResolved::Status(status)=>Ok(status),
     source_bootstrap_read::CatalogConfigResolved::Cold(_)=>Ok(source_bootstrap_read::SourceBootstrapStatus::Unavailable),
    }
   },
  }
 }
}
