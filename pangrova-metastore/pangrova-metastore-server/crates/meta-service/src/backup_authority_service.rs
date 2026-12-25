//! Dedicated reverse root authorization for the original Java backup
//! provider. Strict canonical generated codec, authenticated actual TLS leaf,
//! exact typed current root read/one-use durable admission; no generic KV.
use meta_protocol::{rpc as wire,command_model::InstantValue,immutable_root_ref::{ObjectProvider,ImmutableObjectTarget,ImmutableObjectRef},
 storage_model::PersistedLogId,receipt_archive_model::{transfer::{OriginalProviderSlotKind,ProviderAdmission,ProviderIdentity},transfer::{ArchiveActor,ArchiveAuthority}}};
use meta_raft::{node::{RunningGroup,BackupAuthorityClaim,BackupSlotClaim,BackupStartedClaim,BackupVerifyClaim,BackupRangeClaim,BackupRangeSelection},
 state_machine::{ReadFailure,TrustedReadClock,read_deadline::{ReadDeadline,DeadlineFailure}}};
use std::{sync::{Arc,atomic::{AtomicBool,Ordering}},time::Duration};
use sha2::{Digest,Sha256};
use super::witness_spool::{WitnessSpoolPool,WITNESS_CHUNK_BYTES,MAX_CANONICAL_WITNESS_BYTES};
use tokio::sync::Semaphore;
use tonic::{Request,Response,Status};
use super::{peer_service::certificate,anchor_service::{required,route,time,wire_time}};
const LIMIT:usize=16*1024;
pub(super) const CAPTURED_CONTROL:usize=WITNESS_CHUNK_BYTES+4096;
use meta_protocol::{receipt_archive_model::{index_pages::{WitnessProofSource,OriginalReadUse},transfer::SlotKind},immutable_index_pages::PathReadLimits};
pub(super) fn witness_limits()->PathReadLimits{PathReadLimits{max_page_reads:meta_protocol::authenticated_index::DEPTH+1,max_total_bytes:(meta_protocol::authenticated_index::DEPTH as u64+1)*meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64}}
fn read_use(kind:i32,offset:u64,length:u64)->Result<OriginalReadUse,Status>{
 match kind{1 if length>0=>Ok(OriginalReadUse::Range{offset,length}),2 if offset==0&&length==0=>Ok(OriginalReadUse::FixedRetention),_=>Err(invalid())}
}
fn range_selection(v:&wire::MetaBackupReadClaim,witness:Option<Arc<dyn WitnessProofSource>>)->Result<BackupRangeSelection,Status>{
 use wire::meta_backup_read_claim::CapturedArchiveMember as M;
 let offset=required(v.offset,"offset")?;let length=required(v.length,"length")?;
 Ok(match &v.captured_archive_member{
 None if length>0&&witness.is_none()=>BackupRangeSelection::BackupObject,
 Some(M::CapturedWitness(w))=>BackupRangeSelection::CapturedWitness{scope_route:route(required(w.scope_route.clone(),"captured scope route")?)?,witness:required(witness,"sealed captured witness")?,usage:read_use(w.usage,offset,length)?},
 Some(M::CapturedCustody(w)) if witness.is_none()=>BackupRangeSelection::CapturedCustody{scope_route:route(required(w.scope_route.clone(),"captured scope route")?)?,sequence:required(w.transfer_sequence,"transfer sequence")?,kind:match w.slot{1=>SlotKind::Receipt,2=>SlotKind::Index,_=>return Err(invalid())},usage:read_use(w.usage,offset,length)?},
 _=>return Err(invalid())})
}
fn receipt_index_claim(v:&wire::MetaBackupReadClaim,witness_length:u64,witness_sha256:[u8;32])->Result<meta_raft::node::ReceiptIndexPathClaim,Status>{
 use wire::meta_backup_read_claim::CapturedArchiveMember as M;
 let Some(M::ReceiptIndexPathWitness(w))=&v.captured_archive_member else{return Err(invalid())};
 if !v.canonical_snapshot_manifest_sha256.is_empty()||w.archive_operation_id.is_empty()||w.archive_operation_id.len()>128{return Err(invalid())}
 Ok(meta_raft::node::ReceiptIndexPathClaim{root_route:route(required(v.route.clone(),"root route")?)?,scope_route:route(required(w.scope_route.clone(),"current receipt scope route")?)?,sequence:required(w.transfer_sequence,"exact transfer sequence")?,operation:w.archive_operation_id.clone(),owner:owner(w.current_owner.clone())?,
  root_commitment:hash(w.root_commitment_sha256.clone())?,expected_applied:log(w.expected_applied.clone())?,original:reference(v.original.clone())?,absolute_deadline:time(required(v.absolute_deadline,"deadline")?)?,required_through:time(required(v.required_through,"retention horizon")?)?,offset:required(v.offset,"index page offset")?,length:required(v.length,"index page length")?,witness_length,witness_sha256})
}
fn receipt_admission_claim(v:&wire::MetaBackupReadClaim,intent_length:u64,intent_body_sha256:[u8;32],witness_length:u64,witness_sha256:[u8;32])->Result<meta_raft::state_machine::ReceiptAdmissionRangeClaim,Status>{
 use wire::meta_backup_read_claim::CapturedArchiveMember as M;
 use meta_protocol::{receipt_admission_intent::ReceiptAdmissionPurpose as P,receipt_archive_model::ReceiptKind};
 let Some(M::ReceiptAdmissionWitness(w))=&v.captured_archive_member else{return Err(invalid())};
 if !v.canonical_snapshot_manifest_sha256.is_empty()||w.archive_operation_id.is_empty()||w.archive_operation_id.len()>128{return Err(invalid())}
 let purpose=match w.purpose{1=>P::WorkerMutation,2=>P::WorkerResolve,3=>P::ExecutionMutation,4=>P::ExecutionResolve,5=>P::QueryJournalMutation,6=>P::QueryJournalResolve,7=>P::TaskWindowMutation,8=>P::TaskWindowResolve,9=>P::SourceAuthorityMutation,10=>P::SourceAuthorityResolve,11=>P::SourceBootstrapMutation,12=>P::SourceBootstrapResolve,13=>P::SourceAuthorityHistoryRead,_=>return Err(invalid())};
 let kind=match w.receipt_kind{2=>ReceiptKind::Worker,4=>ReceiptKind::SourceAuthority,10=>ReceiptKind::ExecutionOwner,13=>ReceiptKind::QueryJournal,14=>ReceiptKind::TaskWindow,_=>return Err(invalid())};
 if purpose.kind()!=kind{return Err(invalid())}
 Ok(meta_raft::state_machine::ReceiptAdmissionRangeClaim{root_route:route(required(v.route.clone(),"root route")?)?,scope_route:route(required(w.scope_route.clone(),"exact original operation scope")?)?,purpose,kind,operation_id:w.archive_operation_id.clone(),intent_sha256:hash(w.stable_intent_sha256.clone())?,user_certificate:hash(w.original_user_certificate_sha256.clone())?,actor_sha256:hash(w.original_user_authority_sha256.clone())?,original_deadline:w.original_absolute_deadline.map(time).transpose()?,root_commitment:hash(w.root_commitment_sha256.clone())?,expected_applied:log(w.expected_applied.clone())?,original:reference(v.original.clone())?,absolute_deadline:time(required(v.absolute_deadline,"operation read deadline")?)?,required_through:time(required(v.required_through,"original retention horizon")?)?,offset:required(v.offset,"original range offset")?,length:required(v.length,"original range length")?,intent_length,intent_body_sha256,witness_length,witness_sha256})
}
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
 let kind=match v.slot{1=>OriginalProviderSlotKind::BackupManifest,2=>OriginalProviderSlotKind::BackupContent,3=>OriginalProviderSlotKind::Receipt,4=>OriginalProviderSlotKind::Index,_=>return Err(invalid())};
 let archive_operation_id=if kind.archive_kind().is_some(){if v.archive_operation_id.is_empty()||v.archive_operation_id.len()>128{return Err(invalid())}Some(v.archive_operation_id)}else{if !v.archive_operation_id.is_empty(){return Err(invalid())}None};
 Ok(BackupSlotClaim{route:route(required(v.route,"route")?)?,sequence:required(v.sequence,"sequence")?,
  kind,archive_operation_id,target:target(v.target)?,owner:owner(v.owner)?,
  absolute_deadline:time(required(v.absolute_deadline,"deadline")?)?,required_through:time(required(v.required_through,"requested fixed protection horizon")?)?})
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
fn read_claim(v:wire::MetaBackupAuthorityRequest,witness:Option<Arc<dyn WitnessProofSource>>)->Result<BackupAuthorityClaim,Status>{
 use wire::meta_backup_authority_request::Operation as W;
 Ok(match required(v.operation,"backup original operation")?{
  W::Preflight(v)=>BackupAuthorityClaim::Preflight{slot:slot(v.claim)?,expected_applied:log(v.expected_applied)?},
  W::PreviewPut(v)=>BackupAuthorityClaim::Preview(started(Some(v))?),
  W::Verify(v)=>BackupAuthorityClaim::Verify(BackupVerifyClaim{started:started(v.started)?,acknowledged_at:log(v.acknowledged_at)?,
    original:reference(v.original)?,required_through:time(required(v.required_through,"fixed retention horizon")?)?,admission:admission(v.admission)?,current_owner:owner(v.current_owner)?,absolute_deadline:time(required(v.absolute_deadline,"current verification deadline")?)?}),
  W::Read(v)=>BackupAuthorityClaim::Read(BackupRangeClaim{selection:range_selection(&v,witness)?,route:route(required(v.route,"route")?)?,manifest_sha256:hash(v.canonical_snapshot_manifest_sha256)?,
   original:reference(v.original)?,absolute_deadline:time(required(v.absolute_deadline,"deadline")?)?,offset:required(v.offset,"offset")?,length:required(v.length,"length")?,
   required_through:time(required(v.required_through,"retention horizon")?)?}),
 })
}
fn status(f:ReadFailure)->Status{match f{ReadFailure::PermissionDenied=>Status::permission_denied("current original root backup authority denied"),
 ReadFailure::DeadlineExceeded=>Status::deadline_exceeded("original backup authority deadline"),
 _=>Status::unavailable("original root backup authority unavailable or admission outcome unknown")}}
pub struct BackupAuthorityService{root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>,spool:Arc<WitnessSpoolPool>,recovery_cap:Duration}
impl BackupAuthorityService{
 pub fn new(root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>,spool:Arc<WitnessSpoolPool>,recovery_cap:Duration)->std::io::Result<Self>{if recovery_cap.is_zero(){return Err(std::io::Error::other("invalid captured recovery deadline"))}Ok(Self{root,clock,admission,spool,recovery_cap})}
 pub fn into_server(self)->BackupAuthorityTransport{BackupAuthorityTransport::new(self)}
 fn deadline(&self,absolute:InstantValue)->Result<ReadDeadline,Status>{
  ReadDeadline::start(self.clock.now().map_err(|_|status(ReadFailure::Unavailable))?,absolute).map_err(|f|status(match f{DeadlineFailure::Exceeded=>ReadFailure::DeadlineExceeded,DeadlineFailure::ClockRegressed=>ReadFailure::Unavailable}))
 }
}
pub(super) mod coverage_extension;
#[tonic::async_trait]
impl wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityService for BackupAuthorityService{
 async fn read_current_coverage_extension(&self,request:Request<wire::MetaCoverageExtensionAuthorityRequest>)->Result<Response<wire::MetaCoverageExtensionAuthorityObservation>,Status>{
    self.observe_coverage_extension(request).await
 }
 async fn admit_coverage_extension(&self,request:Request<wire::MetaCoverageExtensionAdmitRequest>)->Result<Response<wire::MetaCoverageExtensionAdmitResponse>,Status>{
    self.admit_current_coverage_extension(request).await
 }

 async fn read_current_backup_authority(&self,request:Request<wire::MetaBackupAuthorityRequest>)->Result<Response<wire::MetaBackupAuthorityObservation>,Status>{
  let cert=certificate(&request)?;let raw=request.into_inner();let caller=hash(raw.original_peer_certificate_sha256.clone())?;let claim=read_claim(raw.clone(),None)?;
  if matches!(&claim,BackupAuthorityClaim::Read(v) if !matches!(v.selection,BackupRangeSelection::BackupObject)){return Err(invalid())}
  let deadline=self.deadline(claim.absolute_deadline())?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("root provider admission bound"))?;
  Ok(Response::new(self.observe(raw,claim,cert,caller,deadline,None).await?))
 }
 async fn read_current_captured_backup_authority(&self,request:Request<tonic::Streaming<wire::MetaBackupCapturedAuthorityFrame>>)->Result<Response<wire::MetaBackupCapturedAuthorityObservation>,Status>{
  use wire::{meta_backup_captured_authority_frame::Value,meta_backup_authority_request::Operation,meta_backup_read_claim::CapturedArchiveMember as M};
  let cert=certificate(&request)?;let permit=Arc::new(self.admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("root provider admission bound"))?);
  let cancelled=Arc::new(AtomicBool::new(false));let _cancel=CancelWitness(cancelled.clone());
  let mut stream=request.into_inner();let started=tokio::time::Instant::now();let initial=self.clock.now().map_err(|_|status(ReadFailure::Unavailable))?;
  let end=started.checked_add(self.recovery_cap).ok_or_else(invalid)?;
  let header=match required(required(tokio::time::timeout_at(end,stream.message()).await.map_err(|_|status(ReadFailure::DeadlineExceeded))??,"captured initial frame")?.value,"captured initial value")?{Value::Header(h)=>h,_=>return Err(invalid())};
  let raw=required(header.request,"captured request")?;let caller=hash(raw.original_peer_certificate_sha256.clone())?;
  let read=match raw.operation.as_ref(){Some(Operation::Read(v))=>v,_=>return Err(invalid())};
  let absolute=time(required(read.absolute_deadline.clone(),"captured operation absolute deadline")?)?;
  let now=self.clock.now().map_err(|_|status(ReadFailure::Unavailable))?;if now<initial{return Err(status(ReadFailure::Unavailable))}
  let mut deadline=ReadDeadline::start_recovery(now,absolute,end.saturating_duration_since(tokio::time::Instant::now())).map_err(|_|status(ReadFailure::DeadlineExceeded))?;
  let length=required(header.witness_bytes,"exact canonical witness bytes")?;let digest=hash(header.witness_sha256)?;
  if matches!(&read.captured_archive_member,Some(M::ReceiptAdmissionWitness(_))){
   let intent_length=required(header.original_intent_bytes,"exact original intent bytes")?;let intent_digest=hash(header.original_intent_sha256)?;
   let claim=receipt_admission_claim(read,intent_length,intent_digest,length,digest)?;
   let clock=meta_raft::state_machine::ReceiptAdmissionObservationClock::new(self.clock.clone(),deadline,now).map_err(|_|status(ReadFailure::Unavailable))?;
   let pre=self.root.preflight_receipt_admission_range(claim.clone(),cert,caller,deadline,clock.clone()).await.map_err(status)?;
   deadline=deadline.shorten_to(clock.now().map_err(|_|status(ReadFailure::Unavailable))?,pre.expires_at).map_err(|_|status(ReadFailure::DeadlineExceeded))?;
   let pool=self.spool.clone();let scope=claim.scope_route.scope_id.clone();let intent_cap=pre.maximum_intent_bytes;let witness_cap=pre.maximum_witness_bytes;let spool_permit=permit.clone();
   let (mut intent_spool,mut witness_spool)=tokio::time::timeout_at(deadline.monotonic_end(),tokio::task::spawn_blocking(move||{let _permit=spool_permit;pool.reserve_admission(&scope,intent_length,length,intent_cap,witness_cap)})).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?.map_err(|_|status(ReadFailure::Unavailable))?.map_err(|_|Status::resource_exhausted("cold receipt combined spool quota"))?;
   let mut previous=now;let mut intent_offset=0u64;
   loop{
    let sampled=clock.now().map_err(|_|status(ReadFailure::Unavailable))?;deadline.check(sampled,Some(previous)).map_err(|_|status(ReadFailure::DeadlineExceeded))?;previous=sampled;
    let Some(frame)=tokio::time::timeout_at(deadline.monotonic_end(),stream.message()).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?? else{break};
    match required(frame.value,"exact cold original proof frame")?{
     Value::OriginalIntentChunk(chunk) if intent_offset<intent_length=>{
      let offset=required(chunk.offset,"exact original intent offset")?;if offset!=intent_offset{return Err(invalid())}
      intent_offset=intent_offset.checked_add(chunk.data.len() as u64).ok_or_else(invalid)?;
      let spool_permit=permit.clone();
      intent_spool=tokio::time::timeout_at(deadline.monotonic_end(),tokio::task::spawn_blocking(move||{let _permit=spool_permit;intent_spool.append(offset,&chunk.data)?;Ok::<_,std::io::Error>(intent_spool)})).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?.map_err(|_|status(ReadFailure::Unavailable))?.map_err(|_|invalid())?;
     },
     Value::Chunk(chunk) if intent_offset==intent_length=>{
      let offset=required(chunk.offset,"exact original path offset")?;let spool_permit=permit.clone();
      witness_spool=tokio::time::timeout_at(deadline.monotonic_end(),tokio::task::spawn_blocking(move||{let _permit=spool_permit;witness_spool.append(offset,&chunk.data)?;Ok::<_,std::io::Error>(witness_spool)})).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?.map_err(|_|status(ReadFailure::Unavailable))?.map_err(|_|invalid())?;
     },
     _=>return Err(invalid()),
    }
   }
   let seal=|sealed| -> Arc<dyn WitnessProofSource>{Arc::new(AdmittedWitness{sealed,permit:permit.clone(),cancelled:cancelled.clone(),clock:clock.clone(),deadline})};
   let intent=seal(intent_spool.finish(intent_digest).map_err(|_|invalid())?);let witness=seal(witness_spool.finish(digest).map_err(|_|invalid())?);
   let observed=self.root.verify_receipt_admission_range(claim,intent,witness,cert,caller,deadline,clock.clone()).await.map_err(status)?;
   deadline.check(clock.now().map_err(|_|status(ReadFailure::Unavailable))?,Some(previous)).map_err(|_|status(ReadFailure::DeadlineExceeded))?;
   if observed.provider!=pre.provider||observed.preview_claim_id.is_some(){return Err(status(ReadFailure::PermissionDenied))}
   let observation=wire::MetaBackupAuthorityObservation{request:Some(raw),observed_applied:Some(wire_log(observed.applied)),expires_at:Some(wire_time(observed.expires_at)),preview:None,provider_logical_id:observed.provider_logical_id,provider_process_incarnation:observed.provider_process_incarnation};
   return Ok(Response::new(wire::MetaBackupCapturedAuthorityObservation{observation:Some(observation),witness_bytes:Some(length),witness_sha256:digest.to_vec(),original_intent_bytes:Some(intent_length),original_intent_sha256:intent_digest.to_vec()}))
  }
  if header.original_intent_bytes.is_some()||!header.original_intent_sha256.is_empty(){return Err(invalid())}
  let (witness,expected_provider):(Option<Arc<dyn WitnessProofSource>>,Option<ProviderIdentity>)=match &read.captured_archive_member{
   Some(M::CapturedWitness(_)|M::CoverageCurrentWitness(_)|M::ReceiptIndexPathWitness(_))=>{
    if length<34||length>MAX_CANONICAL_WITNESS_BYTES||length>self.spool.max_per_witness(){return Err(invalid())}
    // Header preflight uses an explicit distinct authority selection. Both
    // routes share the original bounded sealed witness spool, never a grant.
    let (scope,qualified)=match read.captured_archive_member.as_ref(){
     Some(M::CapturedWitness(meta))=>{
      let scope=route(required(meta.scope_route.clone(),"exact captured scope route")?)?;
      let offset=required(read.offset,"offset")?;let range=required(read.length,"length")?;
      let preflight=BackupRangeClaim{route:route(required(read.route.clone(),"root route")?)?,manifest_sha256:hash(read.canonical_snapshot_manifest_sha256.clone())?,
       original:reference(read.original.clone())?,absolute_deadline:absolute,offset,length:range,required_through:time(required(read.required_through,"retention horizon")?)?,selection:BackupRangeSelection::CapturedWitnessHeader{scope_route:scope.clone(),witness_length:length,witness_sha256:digest,usage:read_use(meta.usage,offset,range)?}};
      let q=self.root.read_captured_witness_preflight(preflight,cert,caller,deadline,self.clock.clone()).await.map_err(status)?;(scope,q)
     },
     Some(M::CoverageCurrentWitness(_))=>{
      let claim=coverage_extension::coverage_witness_claim(read,length,digest)?;let scope=claim.scope_route.clone();
      let q=self.root.read_current_coverage_witness_preflight(claim,cert,caller,deadline,self.clock.clone()).await.map_err(status)?;(scope,q)
     },
     Some(M::ReceiptIndexPathWitness(_))=>{
      let claim=receipt_index_claim(read,length,digest)?;let scope=claim.scope_route.clone();
      let q=self.root.read_receipt_index_witness_preflight(claim,cert,caller,deadline,self.clock.clone()).await.map_err(status)?;(scope,q)
     },
     _=>return Err(invalid()),
    };
    deadline=deadline.shorten_recovery_to(self.clock.now().map_err(|_|status(ReadFailure::Unavailable))?,qualified.expires_at).map_err(|_|status(ReadFailure::DeadlineExceeded))?;
    let pool=self.spool.clone();let signed=qualified.maximum_bytes;let scope=scope.scope_id;let spool_permit=permit.clone();
    let mut spool=tokio::time::timeout_at(deadline.monotonic_end(),tokio::task::spawn_blocking(move||{let _permit=spool_permit;pool.reserve(&scope,length,signed)})).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?.map_err(|_|status(ReadFailure::Unavailable))?.map_err(|_|Status::resource_exhausted("captured witness spool quota"))?;
    let mut previous=now;
    loop{
     let clock=self.clock.now().map_err(|_|status(ReadFailure::Unavailable))?;deadline.check(clock,Some(previous)).map_err(|_|status(ReadFailure::DeadlineExceeded))?;previous=clock;
     let Some(frame)=tokio::time::timeout_at(deadline.monotonic_end(),stream.message()).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?? else{break};
     let chunk=match required(frame.value,"captured witness frame")?{Value::Chunk(v)=>v,_=>return Err(invalid())};
     let offset=required(chunk.offset,"exact witness offset")?;let spool_permit=permit.clone();
     spool=tokio::time::timeout_at(deadline.monotonic_end(),tokio::task::spawn_blocking(move||{let _permit=spool_permit;spool.append(offset,&chunk.data)?;Ok::<_,std::io::Error>(spool)})).await.map_err(|_|status(ReadFailure::DeadlineExceeded))?.map_err(|_|status(ReadFailure::Unavailable))?.map_err(|_|invalid())?;
    }
    let sealed=spool.finish(digest).map_err(|_|invalid())?;
    (Some(Arc::new(AdmittedWitness{sealed,permit:permit.clone(),cancelled:cancelled.clone(),clock:self.clock.clone(),deadline})),Some(qualified.selected_provider))
   },
   Some(M::CapturedCustody(_))=>{
    if length!=0||digest!=<[u8;32]>::from(Sha256::digest([]))||tokio::time::timeout_at(deadline.monotonic_end(),stream.message()).await.map_err(|_|status(ReadFailure::DeadlineExceeded))??.is_some(){return Err(invalid())}
    (None,None)
   },
   _=>return Err(invalid()),
  };
  let observation=if matches!(&read.captured_archive_member,Some(M::CoverageCurrentWitness(_)|M::ReceiptIndexPathWitness(_))){
   let observed=match &read.captured_archive_member{
    Some(M::CoverageCurrentWitness(_))=>{let claim=coverage_extension::coverage_witness_claim(read,length,digest)?;self.root.read_current_coverage_witness(claim,required(witness,"sealed exact current coverage witness")?,cert,caller,deadline,self.clock.clone()).await.map_err(status)?},
    Some(M::ReceiptIndexPathWitness(_))=>{let claim=receipt_index_claim(read,length,digest)?;self.root.read_receipt_index_witness(claim,required(witness,"sealed exact current receipt index witness")?,cert,caller,deadline,self.clock.clone()).await.map_err(status)?},
    _=>return Err(invalid()),
   };
   if expected_provider.as_ref()!=Some(&observed.provider)||observed.preview_claim_id.is_some(){return Err(status(ReadFailure::PermissionDenied))}
   wire::MetaBackupAuthorityObservation{request:Some(raw),observed_applied:Some(wire_log(observed.applied)),expires_at:Some(wire_time(observed.expires_at)),preview:None,
    provider_logical_id:observed.provider_logical_id,provider_process_incarnation:observed.provider_process_incarnation}
  }else{
   let claim=read_claim(raw.clone(),witness)?;
   self.observe(raw,claim,cert,caller,deadline,expected_provider).await?
  };
  Ok(Response::new(wire::MetaBackupCapturedAuthorityObservation{observation:Some(observation),witness_bytes:Some(length),witness_sha256:digest.to_vec(),original_intent_bytes:None,original_intent_sha256:Vec::new()}))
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

impl BackupAuthorityService{
 async fn observe(&self,raw:wire::MetaBackupAuthorityRequest,claim:BackupAuthorityClaim,cert:[u8;32],caller:[u8;32],deadline:ReadDeadline,expected_provider:Option<ProviderIdentity>)->Result<wire::MetaBackupAuthorityObservation,Status>{
  let observed=self.root.read_backup_authority(claim,cert,caller,deadline,self.clock.clone()).await.map_err(status)?;
  if expected_provider.is_some_and(|p|p!=observed.provider){return Err(Status::permission_denied("original captured provider changed during proof stream"))}
  let preview=observed.preview_claim_id.map(|claim_id|wire::MetaBackupProviderPreview{claim_id:claim_id.to_vec(),
    provider_certificate_sha256:observed.provider.certificate_sha256.to_vec(),provider_enrollment_revision:Some(observed.provider.enrollment_revision),
    provider_enrollment_sha256:observed.provider.enrollment_sha256.to_vec(),permanent_process_sha256:observed.provider.process_sha256.to_vec()});
  Ok(wire::MetaBackupAuthorityObservation{request:Some(raw),observed_applied:Some(wire_log(observed.applied)),expires_at:Some(wire_time(observed.expires_at)),preview,
    provider_logical_id:observed.provider_logical_id,provider_process_incarnation:observed.provider_process_incarnation})
 }
}

// Same service owner and exact method discriminator before protobuf decoding.
use std::{convert::Infallible,task::{Context,Poll}};
use tonic::{body::Body as TonicBody,codegen::{Body,BoxFuture,Service,StdError,http},server::NamedService};
type Server=wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityServiceServer<BackupAuthorityService>;
#[derive(Clone)]
pub struct BackupAuthorityTransport{ordinary:Server,captured:Server}
impl BackupAuthorityTransport{
 fn new(service:BackupAuthorityService)->Self{let owner=Arc::new(service);Self{
 ordinary:Server::from_arc(owner.clone()).max_decoding_message_size(LIMIT).max_encoding_message_size(LIMIT),
 captured:Server::from_arc(owner).max_decoding_message_size(CAPTURED_CONTROL).max_encoding_message_size(CAPTURED_CONTROL)}}
}
impl NamedService for BackupAuthorityTransport{const NAME:&'static str=<Server as NamedService>::NAME;}
impl<B:Body+Send+'static> Service<http::Request<B>> for BackupAuthorityTransport where B::Error:Into<StdError>+Send+'static{
 type Response=http::Response<TonicBody>;type Error=Infallible;type Future=BoxFuture<Self::Response,Self::Error>;
 fn poll_ready(&mut self,_:&mut Context<'_>)->Poll<Result<(),Self::Error>>{Poll::Ready(Ok(()))}
 fn call(&mut self,req:http::Request<B>)->Self::Future{if req.uri().path()=="/pangrova.protocol.meta.v1.MetaBackupOperationAuthorityService/ReadCurrentCapturedBackupAuthority"{self.captured.call(req)}else{self.ordinary.call(req)}}
}

/// A canceled request cannot return its real parser/stream permit while a
/// blocking incremental verifier still owns the exact source or reader.
struct CancelWitness(Arc<AtomicBool>);
impl Drop for CancelWitness{fn drop(&mut self){self.0.store(true,Ordering::Release);}}
struct AdmittedWitness{sealed:Arc<super::witness_spool::SealedWitness>,permit:Arc<tokio::sync::OwnedSemaphorePermit>,cancelled:Arc<AtomicBool>,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline}
impl WitnessProofSource for AdmittedWitness{
 fn len(&self)->u64{self.sealed.len()}
 fn sha256(&self)->[u8;32]{self.sealed.sha256()}
 fn open_reader(&self)->Result<Box<dyn std::io::Read+Send>,meta_protocol::storage_model::CodecError>{
  Ok(Box::new(AdmittedWitnessReader{reader:self.sealed.reader(),_permit:self.permit.clone(),cancelled:self.cancelled.clone(),clock:self.clock.clone(),deadline:self.deadline,previous:None}))
 }
}
struct AdmittedWitnessReader{reader:Box<dyn std::io::Read+Send>,_permit:Arc<tokio::sync::OwnedSemaphorePermit>,cancelled:Arc<AtomicBool>,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline,previous:Option<InstantValue>}
impl AdmittedWitnessReader{fn check(&mut self)->std::io::Result<()>{
 let now=self.clock.now()?;if self.cancelled.load(Ordering::Acquire)||self.deadline.check(now,self.previous).is_err(){return Err(std::io::Error::new(std::io::ErrorKind::TimedOut,"captured witness verification canceled or expired"))}self.previous=Some(now);Ok(())
}}
impl std::io::Read for AdmittedWitnessReader{fn read(&mut self,bytes:&mut[u8])->std::io::Result<usize>{self.check()?;let n=self.reader.read(bytes)?;self.check()?;Ok(n)}}

#[cfg(test)]
mod tests {
 use super::*;
 use meta_protocol::receipt_admission_intent::ReceiptAdmissionPurpose as P;
 use meta_protocol::receipt_archive_model::ReceiptKind;

 fn route(scope:&[u8])->wire::ReadRoute{
  wire::ReadRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:scope.to_vec(),owner_epoch:Some(1),directory_revision:Some(1),authority_epoch:Some(1)}
 }
 fn source_claim(purpose:i32,kind:i32,deadline:Option<InstantValue>)->wire::MetaBackupReadClaim{
  wire::MetaBackupReadClaim{route:Some(route(meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE)),
   canonical_snapshot_manifest_sha256:Vec::new(),
   original:Some(wire::MetaBackupObjectRevision{target:Some(wire::MetaBackupObjectTarget{provider:1,provider_scope_sha256:vec![3;32],object_key:"archive/original".into(),size_bytes:Some(5),content_sha256:vec![4;32]}),version_id:"v1".into()}),
   absolute_deadline:Some(wire_time(InstantValue{epoch_second:500,nano:0})),offset:Some(0),length:Some(5),
   required_through:Some(wire_time(InstantValue{epoch_second:900,nano:0})),
   captured_archive_member:Some(wire::meta_backup_read_claim::CapturedArchiveMember::ReceiptAdmissionWitness(wire::MetaReceiptAdmissionWitness{
    scope_route:Some(route(meta_protocol::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE)),purpose,receipt_kind:kind,
    archive_operation_id:b"original-source-op".to_vec(),stable_intent_sha256:vec![5;32],original_user_certificate_sha256:vec![6;32],
    original_user_authority_sha256:vec![7;32],original_absolute_deadline:deadline.map(wire_time),root_commitment_sha256:vec![8;32],
    expected_applied:Some(wire::RaftLogId{term:Some(1),node_id:Some(1),index:Some(9)})}))}
 }
 #[test]
 fn receipt_admission_claim_maps_source_and_historical_purposes_exactly(){
  let deadline=InstantValue{epoch_second:400,nano:0};
  let cases=[
   (9,P::SourceAuthorityMutation,ReceiptKind::SourceAuthority),
   (10,P::SourceAuthorityResolve,ReceiptKind::SourceAuthority),
   (11,P::SourceBootstrapMutation,ReceiptKind::SourceAuthority),
   (12,P::SourceBootstrapResolve,ReceiptKind::SourceAuthority),
   (13,P::SourceAuthorityHistoryRead,ReceiptKind::SourceAuthority),
  ];
  for (wire_purpose,purpose,kind) in cases{
   let claim=source_claim(wire_purpose,match kind{ReceiptKind::SourceAuthority=>4,_=>unreachable!()},
    if wire_purpose==13{None}else{Some(deadline)});
   let parsed=receipt_admission_claim(&claim,512,[8;32],64,[9;32]).unwrap();
   assert_eq!(parsed.purpose,purpose);assert_eq!(parsed.kind,kind);
   assert_eq!(parsed.operation_id,b"original-source-op");
   assert_eq!(parsed.intent_sha256,[5;32]);assert_eq!(parsed.intent_body_sha256,[8;32]);assert_eq!(parsed.intent_length,512);
   assert_eq!(parsed.witness_sha256,[9;32]);assert_eq!(parsed.witness_length,64);
   assert_eq!(parsed.scope_route.scope_id,meta_protocol::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE);
   assert_eq!(parsed.original_deadline,if wire_purpose==13{None}else{Some(deadline)});
   assert_eq!(parsed.expected_applied,PersistedLogId{term:1,node_id:1,index:9});
  }
  // A mismatched receipt kind, unknown purpose and unknown kind stay invalid
  // before any authority/provider I/O.
  assert!(receipt_admission_claim(&source_claim(13,10,None),512,[8;32],64,[9;32]).is_err());
  assert!(receipt_admission_claim(&source_claim(14,4,None),512,[8;32],64,[9;32]).is_err());
  assert!(receipt_admission_claim(&source_claim(9,5,Some(deadline)),512,[8;32],64,[9;32]).is_err());
 }
}
