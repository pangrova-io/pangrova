//! Exact typed codecs on the same actual provider authority service.
use super::*;
use meta_raft::node::{CoverageExtensionStartClaim,CoverageExtensionReconcileClaim,CoverageExtensionAuthorityClaim};
use meta_protocol::receipt_archive_model::{index_pages::coverage::extension::{CoverageExtensionKind,ExtensionAdmission},safety::FixedRetentionEvidence};
fn coverage_instant(value:Option<wire::AnchorInstant>)->Result<InstantValue,Status>{time(required(value,"exact coverage instant")?)}
pub(crate) fn coverage_start(value:Option<wire::MetaCoverageExtensionStart>)->Result<CoverageExtensionStartClaim,Status>{
 let v=required(value,"original coverage extension START")?;let original=reference(v.original)?;
 let before=FixedRetentionEvidence::from_provider_observation(&original,coverage_instant(v.prior_observed_at)?,coverage_instant(v.prior_required_through)?,coverage_instant(v.prior_retained_through)?,8*1024*1024).map_err(|_|invalid())?;
 let c=CoverageExtensionStartClaim{route:route(required(v.scope_route,"exact scoped route")?)?,progress:hash(v.expected_progress_sha256)?,
  kind:match v.slot{1=>CoverageExtensionKind::Page,2=>CoverageExtensionKind::Receipt,_=>return Err(invalid())},original,owner:owner(v.original_owner)?,started:log(v.started_at)?,
  absolute_deadline:coverage_instant(v.absolute_deadline)?,before,required:coverage_instant(v.required_through)?};
 c.validate().map_err(|_|invalid())?;Ok(c)
}
pub(crate) fn coverage_admission(value:Option<wire::MetaCoverageExtensionAdmission>)->Result<ExtensionAdmission,Status>{
 let v=required(value,"exact prior extension admission")?;let a=admission(v.provider_admission)?;
 Ok(ExtensionAdmission{started:a.start_log,admitted:a.admitted_log,deadline:coverage_instant(v.original_absolute_deadline)?,provider:a.provider,prior_progress_sha256:hash(v.prior_progress_sha256)?,claim:a.claim_id})
}
fn wire_coverage_admission(v:ExtensionAdmission)->wire::MetaCoverageExtensionAdmission{
 wire::MetaCoverageExtensionAdmission{provider_admission:Some(wire_admission(ProviderAdmission{start_log:v.started,admitted_log:v.admitted,claim_id:v.claim,provider:v.provider})),
  prior_progress_sha256:v.prior_progress_sha256.to_vec(),original_absolute_deadline:Some(wire_time(v.deadline))}
}
pub(crate) fn coverage_reconcile(value:wire::MetaCoverageExtensionReconcile)->Result<CoverageExtensionReconcileClaim,Status>{
 let c=CoverageExtensionReconcileClaim{original_start:coverage_start(value.original_start)?,original_admission:coverage_admission(value.original_admission)?,
  progress:hash(value.expected_current_progress_sha256)?,owner:owner(value.current_owner)?,absolute_deadline:coverage_instant(value.absolute_deadline)?};
 c.validate().map_err(|_|invalid())?;Ok(c)
}
impl BackupAuthorityService{
 pub(super) async fn observe_coverage_extension(&self,request:Request<wire::MetaCoverageExtensionAuthorityRequest>)->Result<Response<wire::MetaCoverageExtensionAuthorityObservation>,Status>{
  use wire::{meta_coverage_extension_authority_request::Purpose,meta_coverage_extension_authority_observation::Selected};
  let provider=certificate(&request)?;let raw=request.into_inner();let caller=hash(raw.original_peer_certificate_sha256.clone())?;
  let claim=match required(raw.purpose.clone(),"exact coverage extension purpose")?{
   Purpose::PreviewStarted(s)=>CoverageExtensionAuthorityClaim::Preview(coverage_start(Some(s))?),
   Purpose::ReconcileAdmitted(r)=>CoverageExtensionAuthorityClaim::Reconcile(coverage_reconcile(r)?)};
  let deadline=self.deadline(claim.absolute_deadline())?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("root provider admission bound"))?;
  let is_preview=matches!(&claim,CoverageExtensionAuthorityClaim::Preview(_));
  let obs=self.root.read_coverage_extension_authority(claim,provider,caller,deadline,self.clock.clone()).await.map_err(status)?;
  let p=obs.provider;
  let selected=match (is_preview,obs.preview_claim_id){
   (true,Some(claim_id))=>Selected::PreviewStarted(wire::MetaBackupProviderPreview{claim_id:claim_id.to_vec(),provider_certificate_sha256:p.certificate_sha256.to_vec(),provider_enrollment_revision:Some(p.enrollment_revision),provider_enrollment_sha256:p.enrollment_sha256.to_vec(),permanent_process_sha256:p.process_sha256.to_vec()}),
   (false,None)=>Selected::CurrentReadOnlyObserver(wire::MetaCoverageExtensionObserver{certificate_sha256:p.certificate_sha256.to_vec(),enrollment_revision:Some(p.enrollment_revision),enrollment_sha256:p.enrollment_sha256.to_vec(),permanent_process_sha256:p.process_sha256.to_vec()}),
   _=>return Err(status(ReadFailure::Unavailable)),
  };
  Ok(Response::new(wire::MetaCoverageExtensionAuthorityObservation{request:Some(raw),observed_applied:Some(wire_log(obs.applied)),expires_at:Some(wire_time(obs.expires_at)),selected:Some(selected),provider_logical_id:obs.provider_logical_id,provider_process_incarnation:obs.provider_process_incarnation}))
 }
 pub(super) async fn admit_current_coverage_extension(&self,request:Request<wire::MetaCoverageExtensionAdmitRequest>)->Result<Response<wire::MetaCoverageExtensionAdmitResponse>,Status>{
  let provider=certificate(&request)?;let raw=request.into_inner();let caller=hash(raw.original_peer_certificate_sha256)?;let original=raw.original_start.clone();
  let claim=coverage_start(raw.original_start)?;let claim_id=hash(raw.claim_id)?;let revision=required(raw.provider_enrollment_revision,"current provider enrollment revision")?;
  let deadline=self.deadline(claim.absolute_deadline)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("root provider admission bound"))?;
  let admitted=self.root.admit_coverage_extension(claim,provider,caller,claim_id,revision,deadline,self.clock.clone()).await.map_err(status)?;
  Ok(Response::new(wire::MetaCoverageExtensionAdmitResponse{original_start:original,admission:Some(wire_coverage_admission(admitted.admission)),admitted_progress_sha256:admitted.admitted_progress.to_vec(),
   expires_at:Some(wire_time(admitted.expires_at)),provider_logical_id:admitted.provider_logical_id,provider_process_incarnation:admitted.provider_process_incarnation}))
 }
}

pub(super) fn coverage_witness_claim(read:&wire::MetaBackupReadClaim,length:u64,digest:[u8;32])->Result<meta_raft::node::CoverageWitnessClaim,Status>{
 use wire::meta_backup_read_claim::CapturedArchiveMember as M;
 let Some(M::CoverageCurrentWitness(v))=&read.captured_archive_member else{return Err(invalid())};
 if !read.canonical_snapshot_manifest_sha256.is_empty(){return Err(invalid())}
 let offset=required(read.offset,"exact original range offset")?;let range=required(read.length,"exact original range length")?;
 let claim=meta_raft::node::CoverageWitnessClaim{root_route:route(required(read.route.clone(),"root route")?)?,scope_route:route(required(v.scope_route.clone(),"current coverage scope")?)?,
   progress:hash(v.expected_progress_sha256.clone())?,owner:owner(v.current_owner.clone())?,original:reference(read.original.clone())?,absolute_deadline:coverage_instant(read.absolute_deadline)?,
   offset,length:range,usage:read_use(v.usage,offset,range)?,required_through:coverage_instant(read.required_through)?,witness_length:length,witness_sha256:digest};
 claim.validate().map_err(|_|invalid())?;Ok(claim)
}
