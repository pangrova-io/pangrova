//! Dedicated reverse root authorization for the original Java backup
//! provider. Strict canonical generated codec, authenticated actual TLS leaf,
//! exact typed current root read/one-use durable admission; no generic KV.
use meta_protocol::{rpc as wire,command_model::InstantValue,immutable_root_ref::{ObjectProvider,ImmutableObjectTarget,ImmutableObjectRef},
 storage_model::PersistedLogId,receipt_archive_model::{root_backup::{BackupSlotKind,ProviderAdmission,ProviderIdentity},transfer::{ArchiveActor,ArchiveAuthority}}};
use meta_raft::{node::{RunningGroup,BackupAuthorityClaim,BackupSlotClaim,BackupStartedClaim,BackupVerifyClaim,BackupRangeClaim},
 state_machine::{ReadFailure,TrustedReadClock,read_deadline::{ReadDeadline,DeadlineFailure}}};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request,Response,Status};
use super::{peer_service::certificate,anchor_service::{required,route,time,wire_time}};
const LIMIT:usize=16*1024;
fn invalid()->Status{Status::invalid_argument("incomplete or noncanonical original backup authority request")}
fn hash(bytes:Vec<u8>)->Result<[u8;32],Status>{
 let v:[u8;32]=bytes.try_into().map_err(|_|invalid())?;if v==[0;32]{return Err(invalid())}Ok(v)
}
fn log(v:Option<wire::RaftLogId>)->Result<PersistedLogId,Status>{
 let v=required(v,"backup full LogId")?;Ok(PersistedLogId{term:required(v.term,"term")?,node_id:required(v.node_id,"node ID")?,index:required(v.index,"index")?})
}
pub(super) fn wire_log(v:PersistedLogId)->wire::RaftLogId{wire::RaftLogId{term:Some(v.term),node_id:Some(v.node_id),index:Some(v.index)}}
fn target(v:Option<wire::MetaBackupObjectTarget>)->Result<ImmutableObjectTarget,Status>{
 let v=required(v,"original target presence")?;
 let t=ImmutableObjectTarget{provider:match v.provider{1=>ObjectProvider::S3,2=>ObjectProvider::Oss,_=>return Err(invalid())},
  scope_sha256:hash(v.provider_scope_sha256)?,object_key:v.object_key,size_bytes:required(v.size_bytes,"target size")?,content_sha256:hash(v.content_sha256)?};
 t.validate(i64::MAX as u64).map_err(|_|invalid())?;Ok(t)
}
pub(super) fn reference(v:Option<wire::MetaBackupObjectRevision>)->Result<ImmutableObjectRef,Status>{
 let v=required(v,"original version present")?;let t=target(v.target)?;
 let r=ImmutableObjectRef{provider:t.provider,scope_sha256:t.scope_sha256,object_key:t.object_key,version_id:v.version_id,size_bytes:t.size_bytes,content_sha256:t.content_sha256};
 r.validate(i64::MAX as u64).map_err(|_|invalid())?;Ok(r)
}
fn owner(v:Option<wire::MetaBackupOwner>)->Result<ArchiveAuthority,Status>{
 let v=required(v,"original owner")?;
 let actor=ArchiveActor{execution_id:v.execution_id,owner_id:v.owner_id,owner_incarnation:v.owner_incarnation,fencing_token:required(v.fencing_token,"positive fencing token")?};
 if actor.fencing_token<=0||actor.execution_id.is_empty()||actor.owner_id.is_empty()||actor.owner_incarnation.is_empty(){return Err(invalid())}
 Ok(ArchiveAuthority{actor,credential_sha256:hash(v.certificate_sha256)?,scoped_role_sha256:hash(v.scoped_role_sha256)?})
}
fn slot(v:Option<wire::MetaBackupSlotClaim>)->Result<BackupSlotClaim,Status>{
 let v=required(v,"slot claim")?;
 Ok(BackupSlotClaim{route:route(required(v.route,"route")?)?,sequence:required(v.sequence,"sequence")?,
  kind:match v.slot{1=>BackupSlotKind::Manifest,2=>BackupSlotKind::Content,_=>return Err(invalid())},target:target(v.target)?,owner:owner(v.owner)?,
  absolute_deadline:time(required(v.absolute_deadline,"deadline")?)?})
}
fn started(v:Option<wire::MetaBackupStartedClaim>)->Result<BackupStartedClaim,Status>{
 let v=required(v,"original START claim")?;
 Ok(BackupStartedClaim{slot:slot(v.claim)?,started_at:log(v.started_at)?})
}
pub(super) fn admission(v:Option<wire::MetaBackupProviderAdmission>)->Result<ProviderAdmission,Status>{
 let v=required(v,"provider admission")?;
 Ok(ProviderAdmission{start_log:log(v.started_at)?,admitted_log:log(v.admitted_at)?,claim_id:hash(v.claim_id)?,
  provider:ProviderIdentity{certificate_sha256:hash(v.provider_certificate_sha256)?,enrollment_revision:required(v.provider_enrollment_revision,"provider enrollment revision")?,
   enrollment_sha256:hash(v.provider_enrollment_sha256)?,process_sha256:hash(v.permanent_process_sha256)?}})
}
pub(super) fn wire_admission(v:ProviderAdmission)->wire::MetaBackupProviderAdmission{
 wire::MetaBackupProviderAdmission{started_at:Some(wire_log(v.start_log)),admitted_at:Some(wire_log(v.admitted_log)),claim_id:v.claim_id.to_vec(),
 provider_certificate_sha256:v.provider.certificate_sha256.to_vec(),provider_enrollment_revision:Some(v.provider.enrollment_revision),
 provider_enrollment_sha256:v.provider.enrollment_sha256.to_vec(),permanent_process_sha256:v.provider.process_sha256.to_vec()}
}
fn read_claim(v:wire::MetaBackupAuthorityRequest)->Result<BackupAuthorityClaim,Status>{
 use wire::meta_backup_authority_request::Operation as W;
 Ok(match required(v.operation,"backup original operation")?{
  W::Preflight(v)=>BackupAuthorityClaim::Preflight{slot:slot(v.claim)?,expected_applied:log(v.expected_applied)?},
  W::PreviewPut(v)=>BackupAuthorityClaim::Preview(started(Some(v))?),
  W::Verify(v)=>BackupAuthorityClaim::Verify(BackupVerifyClaim{started:started(v.started)?,acknowledged_at:log(v.acknowledged_at)?,
    original:reference(v.original)?,required_through:time(required(v.required_through,"fixed retention horizon")?)?,admission:admission(v.admission)?,current_owner:owner(v.current_owner)?,absolute_deadline:time(required(v.absolute_deadline,"current verification deadline")?)?}),
  W::Read(v)=>BackupAuthorityClaim::Read(BackupRangeClaim{route:route(required(v.route,"route")?)?,manifest_sha256:hash(v.canonical_snapshot_manifest_sha256)?,
   original:reference(v.original)?,absolute_deadline:time(required(v.absolute_deadline,"deadline")?)?,offset:required(v.offset,"offset")?,length:required(v.length,"length")?,
   required_through:time(required(v.required_through,"retention horizon")?)?}),
 })
}
fn status(f:ReadFailure)->Status{match f{ReadFailure::PermissionDenied=>Status::permission_denied("current original root backup authority denied"),
 ReadFailure::DeadlineExceeded=>Status::deadline_exceeded("original backup authority deadline"),
 _=>Status::unavailable("original root backup authority unavailable or admission outcome unknown")}}
pub struct BackupAuthorityService{root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>}
impl BackupAuthorityService{
 pub fn new(root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>)->Self{Self{root,clock,admission}}
 pub fn into_server(self)->wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityServiceServer<Self>{
  wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityServiceServer::new(self).max_decoding_message_size(LIMIT).max_encoding_message_size(LIMIT)
 }
 fn deadline(&self,absolute:InstantValue)->Result<ReadDeadline,Status>{
  ReadDeadline::start(self.clock.now().map_err(|_|status(ReadFailure::Unavailable))?,absolute).map_err(|f|status(match f{DeadlineFailure::Exceeded=>ReadFailure::DeadlineExceeded,DeadlineFailure::ClockRegressed=>ReadFailure::Unavailable}))
 }
}
#[tonic::async_trait]
impl wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityService for BackupAuthorityService{
 async fn read_current_backup_authority(&self,request:Request<wire::MetaBackupAuthorityRequest>)->Result<Response<wire::MetaBackupAuthorityObservation>,Status>{
  let cert=certificate(&request)?;let raw=request.into_inner();let caller=hash(raw.original_peer_certificate_sha256.clone())?;let claim=read_claim(raw.clone())?;
  let deadline=self.deadline(claim.absolute_deadline())?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("root provider admission bound"))?;
  let observed=self.root.read_backup_authority(claim,cert,caller,deadline,self.clock.clone()).await.map_err(status)?;
  let preview=observed.preview_claim_id.map(|claim_id|wire::MetaBackupProviderPreview{claim_id:claim_id.to_vec(),
    provider_certificate_sha256:observed.provider.certificate_sha256.to_vec(),provider_enrollment_revision:Some(observed.provider.enrollment_revision),
    provider_enrollment_sha256:observed.provider.enrollment_sha256.to_vec(),permanent_process_sha256:observed.provider.process_sha256.to_vec()});
  Ok(Response::new(wire::MetaBackupAuthorityObservation{request:Some(raw),observed_applied:Some(wire_log(observed.applied)),expires_at:Some(wire_time(observed.expires_at)),preview,
    provider_logical_id:observed.provider_logical_id,provider_process_incarnation:observed.provider_process_incarnation}))
 }
 async fn admit_backup_put(&self,request:Request<wire::MetaBackupAdmitPutRequest>)->Result<Response<wire::MetaBackupAdmitPutResponse>,Status>{
  let cert=certificate(&request)?;let raw=request.into_inner();let caller=hash(raw.original_peer_certificate_sha256)?;
  let original=raw.started.clone();let claim=started(raw.started)?;let claim_id=hash(raw.claim_id)?;let revision=required(raw.provider_enrollment_revision,"provider enrollment revision")?;
  let deadline=self.deadline(claim.slot.absolute_deadline)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("root provider admission bound"))?;
  let admitted=self.root.admit_backup_put(claim,cert,caller,claim_id,revision,deadline,self.clock.clone()).await.map_err(status)?;
  Ok(Response::new(wire::MetaBackupAdmitPutResponse{started:original,admission:Some(wire_admission(admitted.admission)),expires_at:Some(wire_time(admitted.expires_at)),
   provider_logical_id:admitted.provider_logical_id,provider_process_incarnation:admitted.provider_process_incarnation}))
 }
}
