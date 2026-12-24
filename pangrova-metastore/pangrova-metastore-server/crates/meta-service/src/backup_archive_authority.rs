//! The same actual current root state owner, original provider transport and
//! bounded provider admission for root-only recovery. No storage/user FILE
//! endpoint and no generic provider credentials in the Meta process.
use std::{io::{self,Read,Seek,SeekFrom},sync::{Arc,OnceLock}};
use meta_protocol::{rpc as wire,command_model::{InstantValue,MetaScopeRoute},state_model::GroupPlacementIdentity,
 snapshot_model::{SnapshotManifest,SnapshotLimits},storage_model::{CodecError,PersistedLogId},
 immutable_root_ref::{ImmutableObjectRef,ObjectProvider},immutable_index_pages::OriginalIndexReader,
 receipt_archive_model::{ArchiveRoot,index_pages::coverage::OriginalCoverageReader,snapshot_proof::AuthorizedSnapshotArchiveReader,safety::FixedRetentionEvidence},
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
struct RootArchivePeerOwner<R>{root:Arc<RunningGroup>,client:BackupProviderClient<R>}
pub struct RootArchiveAuthority<R>{binding:OnceLock<Arc<RootArchivePeerOwner<R>>>,local:LocalRootRecoveryIdentity,limits:SnapshotLimits,
 clock:Arc<dyn TrustedReadClock>,permits:Arc<Semaphore>,runtime:Handle}
impl<R:CurrentProviderResolver> RootArchiveAuthority<R>{
 pub fn new(local:LocalRootRecoveryIdentity,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,permits:Arc<Semaphore>,runtime:Handle)->io::Result<Self>{
  if local.certificate_sha256==[0;32]||local.process_incarnation.is_empty()||permits.is_closed(){return Err(err("invalid actual root provider admission"))}
  Ok(Self{binding:OnceLock::new(),local,limits,clock,permits,runtime})
 }
 /// One-time publication of the same actual root Raft owner after construction.
 /// No replacement or alternate authority path; before bind no provider I/O.
 pub fn bind(&self,root:Arc<RunningGroup>,client:BackupProviderClient<R>)->io::Result<()>{
  self.binding.set(Arc::new(RootArchivePeerOwner{root,client})).map_err(|_|err("actual root provider owner already bound"))
 }
 fn session(&self,target:&GroupPlacementIdentity,peer:Option<VerifiedPeer>,manifest:[u8;32],released:bool,deadline:ReadDeadline)->io::Result<Session<R>>{
  let binding=self.binding.get().ok_or_else(||err("actual root provider owner not yet bound"))?.clone();
  if target!=binding.root.placement(){return Err(err("root provider recovery requires exact same local root owner"))}
  let original=self.runtime.block_on(binding.root.root_backup_session_facts(self.local.clone(),peer.clone(),manifest,released,deadline,self.clock.clone()))?;
  if original.root.count!=0{return Err(err("initial root provider requires exact empty archive closure"))}
  let deadline=deadline.shorten_recovery_to(self.clock.now()?,original.expires_at).map_err(|_|err("root provider grant deadline"))?;
  Ok(Session{binding,local:self.local.clone(),peer,manifest,released,original,deadline,clock:self.clock.clone(),runtime:self.runtime.clone()})
 }
}
impl<R:CurrentProviderResolver> SnapshotArchiveAuthority for RootArchiveAuthority<R>{
 fn provider_io_permits(&self)->Arc<Semaphore>{self.permits.clone()}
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
 original:RootBackupSessionFacts,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,runtime:Handle}
impl<R> Clone for Session<R>{fn clone(&self)->Self{Self{binding:self.binding.clone(),local:self.local.clone(),peer:self.peer.clone(),manifest:self.manifest,
 released:self.released,original:self.original.clone(),deadline:self.deadline,clock:self.clock.clone(),runtime:self.runtime.clone()}}}
impl<R:CurrentProviderResolver> Session<R>{
 fn fresh(&self)->io::Result<RootBackupSessionFacts>{
  self.deadline.check(self.clock.now()?,None).map_err(|_|err("root provider operation expired"))?;
  let current=self.runtime.block_on(self.binding.root.root_backup_session_facts(self.local.clone(),self.peer.clone(),self.manifest,self.released,self.deadline,self.clock.clone()))?;
  if current.route!=self.original.route||current.root!=self.original.root||current.grant!=self.original.grant||
   current.proof!=self.original.proof||current.expires_at!=self.original.expires_at||current.max_archive_object!=self.original.max_archive_object{
   return Err(err("current original root provider role, grant or immutable backup changed"))
  }Ok(current)
 }
 fn allowed(&self,v:&ImmutableObjectRef)->io::Result<()>{
  let(m,c)=self.original.proof.original_refs();if v!=m&&v!=c{return Err(err("original object is not an exact selected root recovery member"))}Ok(())
 }
 fn range(&self,v:&ImmutableObjectRef,offset:u64,length:u64,minimum:InstantValue)->io::Result<(Vec<u8>,InstantValue,InstantValue)>{
  self.allowed(v)?;let before=self.fresh()?;
  // The committed proof's exact common immutable protection is the
  // request bound. Sampling 'now+policy' locally would already be stale
  // by the time the authoritative leader performs its later observation.
  let required=before.proof.minimum_retained_through();
  if required<minimum||required<before.required_horizon{return Err(err("original immutable retention no longer covers current policy"))}
  let claim=wire::MetaBackupReadClaim{route:Some(wire_route(&before.route)),canonical_snapshot_manifest_sha256:self.manifest.to_vec(),
   original:Some(wire_ref(v)),absolute_deadline:Some(wire_time(self.deadline.absolute_deadline())),offset:Some(offset),length:Some(length),required_through:Some(wire_time(required))};
  let result=self.runtime.block_on(self.binding.client.read_range(claim,self.deadline))?;
  let after=self.fresh()?;if result.2<after.required_horizon{return Err(err("provider retention no longer covers current selected horizon"))}Ok(result)
 }
}
impl<R:CurrentProviderResolver> OriginalIndexReader for Session<R>{
 fn read_original(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{
  // The initial root archive is explicitly empty; whole metadata reads are
  // only exact bounded original manifest bytes (never arbitrary page refs).
  self.allowed(object).map_err(codec)?;
  let(m,_)=self.original.proof.original_refs();if object!=m||object.size_bytes>CHUNK as i64{return Err(CodecError::Bounds)}
  let(data,_,_)=self.range(object,0,object.size_bytes as u64,self.original.required_horizon).map_err(codec)?;
  if <[u8;32]>::from(Sha256::digest(&data))!=object.content_sha256{return Err(CodecError::Inconsistent)}Ok(data)
 }
}
impl<R:CurrentProviderResolver> AuthorizedSnapshotArchiveReader for Session<R>{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{
  let facts=self.fresh().map_err(codec)?;if &facts.route!=route||&facts.root!=root||manifest!=self.manifest||applied!=facts.proof.applied(){return Err(CodecError::Inconsistent)}Ok(())
 }
}
impl<R:CurrentProviderResolver> SnapshotArchiveSession for Session<R>{
 fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>{Ok(vec![self.fresh()?.grant])}
 fn current_clock(&mut self)->io::Result<InstantValue>{let now=self.clock.now()?;self.deadline.check(now,None).map_err(|_|err("root provider operation expired"))?;Ok(now)}
 fn local_clock(&self)->Arc<dyn TrustedReadClock>{self.clock.clone()}
}
impl<R:CurrentProviderResolver> OriginalCoverageReader for Session<R>{
 fn fixed_retention(&mut self,object:&ImmutableObjectRef,required:InstantValue)->Result<FixedRetentionEvidence,CodecError>{
  let(_,observed,until)=self.range(object,0,1,required).map_err(codec)?;
  FixedRetentionEvidence::from_provider_observation(object,observed,required,until,i64::MAX as u64)
 }
}
impl<R:CurrentProviderResolver> RootRecoveryArchiveSession for Session<R>{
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
