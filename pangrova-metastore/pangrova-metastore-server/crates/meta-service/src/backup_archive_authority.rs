//! The same actual current root state owner, original provider transport and
//! bounded provider admission for root-only recovery. No storage/user FILE
//! endpoint and no generic provider credentials in the Meta process.
use std::{io::{self,Read,Seek,SeekFrom},sync::{Arc,OnceLock,Weak}};
use meta_protocol::{rpc as wire,command_model::{InstantValue,MetaScopeRoute},state_model::GroupPlacementIdentity,
 snapshot_model::{SnapshotManifest,SnapshotLimits},storage_model::{CodecError,PersistedLogId},
 immutable_root_ref::{ImmutableObjectRef,ObjectProvider},
 receipt_archive_model::{ArchiveRoot,captured_roster::CapturedArchiveScope,transfer::SlotKind,index_pages::{OriginalReadWitness,OriginalReadUse,WitnessedArchiveReader,WitnessProofSource,WitnessProofBuilder,coverage::OriginalCoverageReader},snapshot_proof::AuthorizedSnapshotArchiveReader,safety::FixedRetentionEvidence},
 group_recovery_floor::GroupRecoveryFloor};
use meta_raft::{node::RunningGroup,peer::VerifiedPeer,state_machine::{RootBackupSessionFacts,LocalRootRecoveryIdentity,RootRecoveryArchiveSession,
 RootRecoveryBackupReader,SnapshotArchiveAuthority,SnapshotArchiveSession,SnapshotGrantIdentity,TrustedReadClock,read_deadline::ReadDeadline}};
use super::{backup_provider_client::{BackupProviderClient,CurrentProviderResolver},anchor_service::wire_time};
use sha2::{Digest,Sha256};
use tokio::{runtime::Handle,sync::Semaphore};
const CHUNK:usize=1024*1024;
fn err(s:impl std::fmt::Display)->io::Error{io::Error::other(s.to_string())}
fn codec(_:io::Error)->CodecError{CodecError::Inconsistent}
pub(super) fn wire_route(v:&MetaScopeRoute)->wire::ReadRoute{wire::ReadRoute{cluster_incarnation:v.cluster_incarnation.clone(),group_id:v.group_id.clone(),scope_id:v.scope_id.clone(),
 owner_epoch:Some(v.owner_epoch),directory_revision:Some(v.directory_revision),authority_epoch:Some(v.authority_epoch)}}
pub(super) fn wire_ref(v:&ImmutableObjectRef)->wire::MetaBackupObjectRevision{wire::MetaBackupObjectRevision{target:Some(wire::MetaBackupObjectTarget{
 provider:match v.provider{ObjectProvider::S3=>1,ObjectProvider::Oss=>2},provider_scope_sha256:v.scope_sha256.to_vec(),object_key:v.object_key.clone(),
 size_bytes:Some(v.size_bytes),content_sha256:v.content_sha256.to_vec()}),version_id:v.version_id.clone()}}
// This authority is itself retained by the physical state-machine owner.
// Its bound backreference must never keep that owner alive after shutdown.
struct RootArchivePeerOwner<R>{root:Weak<RunningGroup>,client:BackupProviderClient<R>}
pub struct RootArchiveAuthority<R>{binding:OnceLock<Arc<RootArchivePeerOwner<R>>>,local:LocalRootRecoveryIdentity,limits:SnapshotLimits,
 clock:Arc<dyn TrustedReadClock>,permits:Arc<Semaphore>,runtime:Handle,spool:Arc<super::witness_spool::WitnessSpoolPool>}
impl<R:CurrentProviderResolver> RootArchiveAuthority<R>{
 pub fn new(local:LocalRootRecoveryIdentity,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,permits:Arc<Semaphore>,runtime:Handle,spool:Arc<super::witness_spool::WitnessSpoolPool>)->io::Result<Self>{
  if local.certificate_sha256==[0;32]||local.process_incarnation.is_empty()||permits.is_closed(){return Err(err("invalid actual root provider admission"))}
  Ok(Self{binding:OnceLock::new(),local,limits,clock,permits,runtime,spool})
 }
 /// One-time publication of the same actual root Raft owner after construction.
 /// No replacement or alternate authority path; before bind no provider I/O.
 pub fn bind(&self,root:Arc<RunningGroup>,client:BackupProviderClient<R>)->io::Result<()>{
  self.binding.set(Arc::new(RootArchivePeerOwner{root:Arc::downgrade(&root),client})).map_err(|_|err("actual root provider owner already bound"))
 }
 fn session(&self,target:&GroupPlacementIdentity,peer:Option<VerifiedPeer>,manifest:[u8;32],released:bool,deadline:ReadDeadline)->io::Result<Session<R>>{
  let binding=self.binding.get().ok_or_else(||err("actual root provider owner not yet bound"))?.clone();
  let root=binding.root.upgrade().ok_or_else(||err("actual original root provider owner stopped"))?;
  if target!=root.placement(){return Err(err("root provider recovery requires exact same local root owner"))}
  let original=self.runtime.block_on(root.root_backup_session_facts(self.local.clone(),peer.clone(),manifest,released,deadline,self.clock.clone()))?;
  let deadline=deadline.shorten_recovery_to(self.clock.now()?,original.expires_at).map_err(|_|err("root provider grant deadline"))?;
  Ok(Session{binding,local:self.local.clone(),peer,manifest,released,original,selected_scope:None,deadline,clock:self.clock.clone(),runtime:self.runtime.clone(),spool:self.spool.clone()})
 }
}
impl<R:CurrentProviderResolver> SnapshotArchiveAuthority for RootArchiveAuthority<R>{
 fn provider_io_permits(&self)->Arc<Semaphore>{self.permits.clone()}
 fn open_receipt_admission(&self,target:&GroupPlacementIdentity,selected:meta_raft::state_machine::ReceiptAdmissionSelection,deadline:ReadDeadline,clock:Arc<meta_raft::state_machine::ReceiptAdmissionObservationClock>)->io::Result<Box<dyn WitnessedArchiveReader+Send>>{
  let binding=self.binding.get().ok_or_else(||err("actual original provider owner not yet bound"))?.clone();
  let root=binding.root.upgrade().ok_or_else(||err("actual original provider owner stopped"))?;
  if target!=root.placement()||!clock.same_source(&self.clock){return Err(err("receipt admission must be the same current physical root/clock owner"))}
  let current=self.runtime.block_on(root.receipt_admission_selection(selected.request.clone(),deadline,clock.clone())).map_err(|e|err(format!("{e:?}")))?;
  if !selected.same_current(&current)||current.archive.hot_receipt.is_some()||current.archive.root.count==0{return Err(err("current cold receipt admission cut changed"))}
  let authority_deadline=deadline;let deadline=deadline.shorten_to(clock.now()?,current.expires_at.min(current.required_through()?)).map_err(|_|err("current cold receipt admission deadline"))?;
  Ok(Box::new(ColdReceiptSession{binding,selected:current,authority_deadline,deadline,clock,runtime:self.runtime.clone(),spool:self.spool.clone(),intent:None}))
 }

 fn open(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,deadline:ReadDeadline)->io::Result<Box<dyn SnapshotArchiveSession>>{
  let bytes=manifest.encode(self.limits).map_err(err)?;let session=self.session(target,Some(peer.clone()),Sha256::digest(&bytes).into(),true,deadline)?;
  session.original.proof.require_selected_manifest(&bytes,self.limits).map_err(err)?;Ok(Box::new(session))
 }
 fn open_root_recovery(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{
  let bytes=manifest.encode(self.limits).map_err(err)?;let session=self.session(target,Some(peer.clone()),Sha256::digest(&bytes).into(),false,deadline)?;
  session.original.proof.require_selected_manifest(&bytes,self.limits).map_err(err)?;Ok(Box::new(session))
 }
 fn open_floor_recovery(&self,target:&GroupPlacementIdentity,local:&LocalRootRecoveryIdentity,floor:&GroupRecoveryFloor,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{
  if local.certificate_sha256!=self.local.certificate_sha256||local.process_incarnation!=self.local.process_incarnation{return Err(err("original local root recovery identity changed"))}
  let session=self.session(target,None,floor.backup.original_refs().0.content_sha256,true,deadline)?;
  if session.original.proof!=floor.backup{return Err(err("actual selected original floor proof differs"))}Ok(Box::new(session))
 }
}
struct Session<R>{binding:Arc<RootArchivePeerOwner<R>>,local:LocalRootRecoveryIdentity,peer:Option<VerifiedPeer>,manifest:[u8;32],released:bool,
 original:RootBackupSessionFacts,selected_scope:Option<MetaScopeRoute>,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,runtime:Handle,spool:Arc<super::witness_spool::WitnessSpoolPool>}
impl<R> Clone for Session<R>{fn clone(&self)->Self{Self{binding:self.binding.clone(),local:self.local.clone(),peer:self.peer.clone(),manifest:self.manifest,
 released:self.released,original:self.original.clone(),selected_scope:self.selected_scope.clone(),deadline:self.deadline,clock:self.clock.clone(),runtime:self.runtime.clone(),spool:self.spool.clone()}}}
impl<R:CurrentProviderResolver> Session<R>{
 fn fresh(&self)->io::Result<RootBackupSessionFacts>{
  self.deadline.check(self.clock.now()?,None).map_err(|_|err("root provider operation expired"))?;
  let root=self.binding.root.upgrade().ok_or_else(||err("actual original root provider owner stopped"))?;
  let current=self.runtime.block_on(root.root_backup_session_facts(self.local.clone(),self.peer.clone(),self.manifest,self.released,self.deadline,self.clock.clone()))?;
  if current.route!=self.original.route||current.captured_archive!=self.original.captured_archive||current.grants!=self.original.grants||
   current.proof!=self.original.proof||current.expires_at!=self.original.expires_at||current.max_archive_object!=self.original.max_archive_object||current.max_witness_bytes!=self.original.max_witness_bytes||current.retained_through!=self.original.retained_through{
   return Err(err("current original root provider role, grant or immutable backup changed"))
  }Ok(current)
 }
 fn allowed(&self,v:&ImmutableObjectRef)->io::Result<()>{
  let(m,c)=self.original.proof.original_refs();if v!=m&&v!=c{return Err(err("original object is not an exact selected root recovery member"))}Ok(())
 }
 fn range(&self,v:&ImmutableObjectRef,offset:u64,length:u64,minimum:InstantValue)->io::Result<(Vec<u8>,InstantValue,InstantValue)>{
  self.allowed(v)?;self.range_selected(v,offset,length,minimum,None,None)
 }
 fn range_selected(&self,v:&ImmutableObjectRef,offset:u64,length:u64,minimum:InstantValue,selection:Option<wire::meta_backup_read_claim::CapturedArchiveMember>,witness:Option<&dyn WitnessProofSource>)->io::Result<(Vec<u8>,InstantValue,InstantValue)>{
  let before=self.fresh()?;
  // The committed proof's exact common immutable protection is the
  // request bound. Sampling 'now+policy' locally would already be stale
  // by the time the authoritative leader performs its later observation.
  let required=before.retained_through;
  if required<minimum||required<before.required_horizon{return Err(err("original immutable retention no longer covers current policy"))}
  let claim=wire::MetaBackupReadClaim{route:Some(wire_route(&before.route)),canonical_snapshot_manifest_sha256:self.manifest.to_vec(),
   original:Some(wire_ref(v)),absolute_deadline:Some(wire_time(self.deadline.absolute_deadline())),offset:Some(offset),length:Some(length),required_through:Some(wire_time(required)),captured_archive_member:selection};
  let result=if claim.captured_archive_member.is_some(){self.runtime.block_on(self.binding.client.read_captured_range(claim,witness,self.deadline))?}else{self.runtime.block_on(self.binding.client.read_range(claim,self.deadline))?};
  let after=self.fresh()?;if result.2<after.required_horizon{return Err(err("provider retention no longer covers current selected horizon"))}Ok(result)
 }
}
impl<R:CurrentProviderResolver> Session<R>{
 fn captured_scope(&self)->Result<&CapturedArchiveScope,CodecError>{
  let route=self.selected_scope.as_ref().ok_or(CodecError::Inconsistent)?;
  self.original.captured_archive.scope(&route.scope_id).and_then(|scope|if &scope.route==route{Ok(scope)}else{Err(CodecError::Inconsistent)})
 }
 fn witness_range(&self,object:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource,minimum:InstantValue)->Result<(Vec<u8>,InstantValue,InstantValue),CodecError>{
  use wire::meta_backup_read_claim::CapturedArchiveMember as M;
  let scope=self.captured_scope()?;let budget=super::backup_authority_service::witness_limits();
  OriginalReadWitness::require_source(witness,&scope.root,&scope.transfer,object,usage,scope.limits,budget)?;
  let(offset,length,usage)=match usage{OriginalReadUse::Range{offset,length}=>(offset,length,1),OriginalReadUse::FixedRetention=>(0,0,2)};
  self.range_selected(object,offset,length,minimum,Some(M::CapturedWitness(wire::MetaBackupCapturedWitness{scope_route:Some(wire_route(&scope.route)),usage})),Some(witness)).map_err(codec)
 }
 fn custody_range(&self,scope:&CapturedArchiveScope,sequence:u64,kind:SlotKind,object:&ImmutableObjectRef,usage:OriginalReadUse,minimum:InstantValue)->Result<(Vec<u8>,InstantValue,InstantValue),CodecError>{
  use wire::meta_backup_read_claim::CapturedArchiveMember as M;
  if self.captured_scope()?!=scope{return Err(CodecError::Inconsistent)}
  scope.require_custody_target(sequence,kind,object,usage)?;
  let(offset,length,usage)=match usage{OriginalReadUse::Range{offset,length}=>(offset,length,1),OriginalReadUse::FixedRetention=>(0,0,2)};
  self.range_selected(object,offset,length,minimum,Some(M::CapturedCustody(wire::MetaBackupKnownCustody{scope_route:Some(wire_route(&scope.route)),transfer_sequence:Some(sequence),slot:match kind{SlotKind::Receipt=>1,SlotKind::Index=>2},usage})),None).map_err(codec)
 }
}
impl<R:CurrentProviderResolver> WitnessedArchiveReader for Session<R>{
 fn new_witness(&mut self,root_commitment:[u8;32],budget:meta_protocol::immutable_index_pages::PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{let scope=self.captured_scope()?;if scope.root.commitment(scope.limits)?!=root_commitment{return Err(CodecError::Inconsistent)}let max=meta_protocol::receipt_archive_model::index_pages::OriginalReadWitness::maximum_stream_bytes(meta_protocol::immutable_index_pages::PathReadLimits{max_page_reads:meta_protocol::authenticated_index::DEPTH+1,max_total_bytes:(meta_protocol::authenticated_index::DEPTH as u64+1)*scope.limits.max_object_bytes.min(meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64)})?;let deadline=self.deadline;let clock=self.clock.clone();self.spool.new_path(&scope.route.scope_id,root_commitment,budget,self.original.max_witness_bytes.min(max),Arc::new(move||deadline.check(clock.now()?,None).map_err(|_|err("captured path proof deadline"))))}
 fn read_exact(&mut self,object:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{
  if !matches!(usage,OriginalReadUse::Range{..}){return Err(CodecError::Inconsistent)}
  Ok(self.witness_range(object,usage,witness,self.original.required_horizon)?.0)
 }
}
impl<R:CurrentProviderResolver> AuthorizedSnapshotArchiveReader for Session<R>{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{
  let facts=self.fresh().map_err(codec)?;if !facts.captured_archive.scope(&route.scope_id).is_ok_and(|s|&s.route==route&&&s.root==root)||manifest!=self.manifest||applied!=facts.proof.applied(){self.selected_scope=None;return Err(CodecError::Inconsistent)}self.selected_scope=Some(route.clone());Ok(())
 }
}
impl<R:CurrentProviderResolver> SnapshotArchiveSession for Session<R>{
 fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>{Ok(self.fresh()?.grants)}
 fn current_clock(&mut self)->io::Result<InstantValue>{let now=self.clock.now()?;self.deadline.check(now,None).map_err(|_|err("root provider operation expired"))?;Ok(now)}
 fn local_clock(&self)->Arc<dyn TrustedReadClock>{self.clock.clone()}
}
impl<R:CurrentProviderResolver> OriginalCoverageReader for Session<R>{
 fn fixed_retention_witnessed(&mut self,object:&ImmutableObjectRef,required:InstantValue,witness:&dyn WitnessProofSource)->Result<FixedRetentionEvidence,CodecError>{
  let(_,observed,until)=self.witness_range(object,OriginalReadUse::FixedRetention,witness,required)?;
  FixedRetentionEvidence::from_provider_observation(object,observed,required,until,self.captured_scope()?.limits.max_object_bytes)
 }
 fn read_known_custody(&mut self,scope:&CapturedArchiveScope,sequence:u64,kind:SlotKind,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{
  let size=u64::try_from(object.size_bytes).map_err(|_|CodecError::Bounds)?;
  if size>scope.limits.max_object_bytes{return Err(CodecError::Bounds)}
  let(data,_,_)=self.custody_range(scope,sequence,kind,object,OriginalReadUse::Range{offset:0,length:size},self.original.required_horizon)?;
  if data.len() as u64!=size{return Err(CodecError::Inconsistent)}
  if <[u8;32]>::from(Sha256::digest(&data))!=object.content_sha256{return Err(CodecError::Checksum)}Ok(data)
 }
 fn fixed_retention_known_custody(&mut self,scope:&CapturedArchiveScope,sequence:u64,kind:SlotKind,object:&ImmutableObjectRef,required:InstantValue)->Result<FixedRetentionEvidence,CodecError>{
  let(_,observed,until)=self.custody_range(scope,sequence,kind,object,OriginalReadUse::FixedRetention,required)?;
  FixedRetentionEvidence::from_provider_observation(object,observed,required,until,scope.limits.max_object_bytes)
 }
}
impl<R:CurrentProviderResolver> RootRecoveryArchiveSession for Session<R>{
 fn read_backup_manifest(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{
  let(m,_)=self.original.proof.original_refs();if object!=m||object.size_bytes>CHUNK as i64{return Err(CodecError::Bounds)}
  let(data,_,_)=self.range(object,0,object.size_bytes as u64,self.original.required_horizon).map_err(codec)?;
  if <[u8;32]>::from(Sha256::digest(&data))!=object.content_sha256{return Err(CodecError::Checksum)}Ok(data)
 }
 fn fixed_retention_backup(&mut self,object:&ImmutableObjectRef,required:InstantValue)->Result<FixedRetentionEvidence,CodecError>{
  let(_,observed,until)=self.range(object,0,1,required).map_err(codec)?;
  FixedRetentionEvidence::from_provider_observation(object,observed,required,until,i64::MAX as u64)
 }
 fn open_exact_backup(&mut self,object:&ImmutableObjectRef,max_total_read_bytes:u64,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryBackupReader>>{
  self.allowed(object)?;self.fresh()?;let mut owned=self.clone();owned.deadline=owned.deadline.shorten_recovery_to(owned.clock.now()?,deadline.absolute_deadline()).map_err(|_|err("original recovery deadline"))?;
  if owned.deadline.monotonic_end()>deadline.monotonic_end(){return Err(err("original recovery monotonic deadline widened"))}
  if max_total_read_bytes==0{return Err(err("original recovery cumulative read bound"))}
  Ok(Box::new(ProviderReader{session:owned,object:object.clone(),position:0,total:0,cap:max_total_read_bytes}))
 }
}
struct ProviderReader<R>{session:Session<R>,object:ImmutableObjectRef,position:u64,total:u64,cap:u64}
impl<R:CurrentProviderResolver> Read for ProviderReader<R>{
 fn read(&mut self,out:&mut[u8])->io::Result<usize>{
  let size=u64::try_from(self.object.size_bytes).map_err(err)?;if self.position>size{return Err(err("original provider range position"))}
  let length=(out.len().min(CHUNK) as u64).min(size-self.position);if length==0{return Ok(0)}
  if self.total.checked_add(length).is_none_or(|v|v>self.cap){return Err(err("original provider cumulative read bound"))}
  let(data,_,_)=self.session.range(&self.object,self.position,length,self.session.original.required_horizon)?;
  if data.len() as u64!=length{return Err(err("original provider range length"))}
  out[..data.len()].copy_from_slice(&data);self.position+=length;self.total+=length;Ok(data.len())
 }
}
impl<R:CurrentProviderResolver> Seek for ProviderReader<R>{
 fn seek(&mut self,seek:SeekFrom)->io::Result<u64>{
  let size=u64::try_from(self.object.size_bytes).map_err(err)?;
  let p=match seek{SeekFrom::Start(p)=>i128::from(p),SeekFrom::Current(n)=>i128::from(self.position)+i128::from(n),SeekFrom::End(n)=>i128::from(size)+i128::from(n)};
  let p=u64::try_from(p).map_err(err)?;if p>size{return Err(err("original provider seek outside object"))}self.position=p;Ok(p)
 }
}

struct ColdReceiptSession<R>{binding:Arc<RootArchivePeerOwner<R>>,selected:meta_raft::state_machine::ReceiptAdmissionSelection,authority_deadline:ReadDeadline,deadline:ReadDeadline,clock:Arc<meta_raft::state_machine::ReceiptAdmissionObservationClock>,runtime:Handle,spool:Arc<super::witness_spool::WitnessSpoolPool>,intent:Option<Arc<super::witness_spool::SealedWitness>>}
impl<R:CurrentProviderResolver> ColdReceiptSession<R>{
 fn fresh(&self)->io::Result<meta_raft::state_machine::ReceiptAdmissionSelection>{
  self.deadline.check(self.clock.now()?,Some(self.selected.observed)).map_err(|_|err("cold receipt permission expired"))?;
  let root=self.binding.root.upgrade().ok_or_else(||err("actual original provider owner stopped"))?;
  let current=self.runtime.block_on(root.receipt_admission_selection(self.selected.request.clone(),self.authority_deadline,self.clock.clone())).map_err(|e|err(format!("{e:?}")))?;
  if !self.selected.same_current(&current){return Err(err("current original receipt actor/root/route changed"))}
  Ok(current)
 }
}
impl<R:CurrentProviderResolver> WitnessedArchiveReader for ColdReceiptSession<R>{
 fn new_witness(&mut self,root:[u8;32],budget:meta_protocol::immutable_index_pages::PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{
  let current=self.fresh().map_err(codec)?;if current.archive.root_commitment()?!=root||budget.max_page_reads!=current.path_budget().max_page_reads||budget.max_total_bytes!=current.path_budget().max_total_bytes||self.intent.is_some(){return Err(CodecError::Inconsistent)}
  let body=current.request.intent.encode_body()?;let maximum=OriginalReadWitness::maximum_stream_bytes(budget)?;let deadline=self.deadline;let clock=self.clock.clone();
  let (builder,intent)=self.spool.new_admission_path(&current.request.route.scope_id,root,budget,maximum,&body,current.request.intent.purpose().maximum_body_bytes() as u64,Arc::new(move||deadline.check(clock.now()?,None).map_err(|_|err("original admission proof deadline"))))?;
  self.intent=Some(intent);Ok(builder)
 }
 fn read_exact(&mut self,object:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{
  use wire::meta_backup_read_claim::CapturedArchiveMember as M;
  let current=self.fresh().map_err(codec)?;let intent=current.request.intent.as_ref();let operation=intent.operation_id()?;let digest=intent.intent_sha256()?;let purpose=intent.purpose();
  let OriginalReadUse::Range{offset,length}=usage else{return Err(CodecError::Inconsistent)};
  if purpose.is_history_read(){
   OriginalReadWitness::require_historical_receipt_source(witness,&current.archive.root,&current.archive.transfer,&operation,purpose.kind(),object,usage,current.archive.limits,current.path_budget())?;
  }else{
   OriginalReadWitness::require_receipt_admission_source(witness,&current.archive.root,&current.archive.transfer,&operation,purpose.kind(),digest,object,usage,current.archive.limits,current.path_budget())?;
  }
  let required=current.required_through().map_err(codec)?;
  use meta_protocol::receipt_admission_intent::ReceiptAdmissionPurpose as P;
  let selection=wire::MetaReceiptAdmissionWitness{scope_route:Some(wire_route(&current.request.route)),purpose:match purpose{P::TaskWindowMutation=>7,P::TaskWindowResolve=>8,P::WorkerMutation=>1,P::WorkerResolve=>2,P::ExecutionMutation=>3,P::ExecutionResolve=>4,P::QueryJournalMutation=>5,P::QueryJournalResolve=>6,P::SourceAuthorityMutation=>9,P::SourceAuthorityResolve=>10,P::SourceBootstrapMutation=>11,P::SourceBootstrapResolve=>12,P::SourceAuthorityHistoryRead=>13},receipt_kind:match purpose.kind(){meta_protocol::receipt_archive_model::ReceiptKind::TaskWindow=>14,meta_protocol::receipt_archive_model::ReceiptKind::Worker=>2,meta_protocol::receipt_archive_model::ReceiptKind::SourceAuthority=>4,meta_protocol::receipt_archive_model::ReceiptKind::ExecutionOwner=>10,meta_protocol::receipt_archive_model::ReceiptKind::QueryJournal=>13,_=>return Err(CodecError::Inconsistent)},archive_operation_id:operation,stable_intent_sha256:digest.to_vec(),original_user_certificate_sha256:current.request.user_certificate.to_vec(),original_user_authority_sha256:current.actor_sha256.to_vec(),original_absolute_deadline:intent.absolute_deadline().map(wire_time),root_commitment_sha256:current.archive.root_commitment()?.to_vec(),expected_applied:Some(wire::RaftLogId{term:Some(current.archive.applied.term),node_id:Some(current.archive.applied.node_id),index:Some(current.archive.applied.index)})};
  let claim=wire::MetaBackupReadClaim{route:Some(wire_route(&current.root_route)),canonical_snapshot_manifest_sha256:Vec::new(),original:Some(wire_ref(object)),absolute_deadline:Some(wire_time(self.deadline.absolute_deadline())),offset:Some(offset),length:Some(length),required_through:Some(wire_time(required)),captured_archive_member:Some(M::ReceiptAdmissionWitness(selection))};
  let sealed=self.intent.as_ref().ok_or(CodecError::Inconsistent)?;
  let result=self.runtime.block_on(self.binding.client.read_receipt_admission_range(claim,sealed.as_ref(),witness,self.deadline,self.clock.clone())).map_err(codec)?;
  let after=self.fresh().map_err(codec)?;if result.2<after.required_through().map_err(codec)?{return Err(CodecError::Inconsistent)}
  Ok(result.0)
 }
}
