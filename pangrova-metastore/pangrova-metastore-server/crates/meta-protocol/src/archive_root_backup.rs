//! Exact original root-only Ready recovery backup: one discriminated active
//! archive owner/highwater, two immutable provider slots, one current
//! verified compact backup pointer. UNKNOWN never retries or guesses ACK.
use super::*;
use super::{transfer::{ArchiveAuthority,ArchiveTransferState,TransferSlot,SlotPhase},safety::FixedRetentionEvidence,backup_proof::VerifiedBackupCoverage};
use crate::{command_model::InstantValue,immutable_root_ref::ImmutableObjectTarget,root_directory_model::ROOT_DIRECTORY_SCOPE,snapshot_model::{SnapshotManifest,SnapshotLimits},state_model::{AnchorState,generation_prefix},storage_model::PersistedLogId,snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT};
use crate::scope_recovery_roster::RecoveryPurpose;
use super::captured_roster::{CapturedArchiveRoster,MAX_CAPTURED_ROSTER_BYTES};
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum BackupPurpose{InitialRoot,ScopeRecovery(RecoveryPurpose),FloorAdvance(crate::floor_advance::FloorAdvancePurpose)}
impl BackupPurpose{
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{match self{Self::InitialRoot=>p.push(1),Self::ScopeRecovery(v)=>{p.push(2);v.append(p)?},Self::FloorAdvance(v)=>{p.push(3);v.append(p)?}}Ok(())}
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{match r.u8()?{1=>Ok(Self::InitialRoot),2=>Ok(Self::ScopeRecovery(RecoveryPurpose::read(r)?)),3=>Ok(Self::FloorAdvance(crate::floor_advance::FloorAdvancePurpose::read(r)?)),_=>Err(CodecError::Kind)}}
 fn require_applied(&self,id:PersistedLogId)->Result<(),CodecError>{match self{Self::ScopeRecovery(p)=>{if !p.pending_created.at_or_before(id)||p.pending_created.index>=id.index{return Err(CodecError::Inconsistent)}},Self::FloorAdvance(p)=>p.require_capture(id)?,Self::InitialRoot=>{}}Ok(())}
}
const MAX_BACKUP_STATE:usize=MAX_MANIFEST_BYTES+80*1024+2*MAX_CAPTURED_ROSTER_BYTES;
const MAX_OBJECT:u64=i64::MAX as u64;
pub fn max_encoded_bytes()->Result<usize,CodecError>{storage_model::max_encoded_envelope_bytes(MAX_BACKUP_STATE)}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]pub enum BackupSlotKind{Manifest,Content}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct BackupCapture{
 pub purpose:BackupPurpose,pub applied:PersistedLogId,pub manifest_sha256:Hash,pub manifest_bytes:u64,pub content_sha256:Hash,pub content_bytes:u64,pub canonical_stream_sha256:Hash,pub required_through:InstantValue,
}
impl BackupCapture{
 pub fn from_manifest(purpose:BackupPurpose,manifest:&[u8],content_sha256:Hash,required_through:InstantValue,limits:SnapshotLimits,cluster:&[u8],group:&[u8])->Result<Self,CodecError>{
  let body=SnapshotManifest::decode(manifest,limits)?;body.require_scope(cluster,group)?;
  let v=Self{purpose,applied:body.last_applied.ok_or(CodecError::Inconsistent)?,manifest_sha256:sha(manifest),manifest_bytes:u64::try_from(manifest.len()).map_err(|_|CodecError::Bounds)?,content_sha256,content_bytes:body.content.bytes,canonical_stream_sha256:body.content.sha256,required_through};
  v.append(&mut Vec::new())?;Ok(v)
 }
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  self.required_through.validate()?;if self.applied.index==0||self.manifest_bytes==0||self.content_bytes==0||self.manifest_bytes>MAX_OBJECT||self.content_bytes>MAX_OBJECT||self.required_through.nano%1000!=0||[self.manifest_sha256,self.content_sha256,self.canonical_stream_sha256].contains(&[0;32]){return Err(CodecError::Inconsistent)}
  self.purpose.require_applied(self.applied)?;self.purpose.append(p)?;self.applied.append_payload(p);p.extend(self.manifest_sha256);p.extend(self.manifest_bytes.to_be_bytes());p.extend(self.content_sha256);p.extend(self.content_bytes.to_be_bytes());p.extend(self.canonical_stream_sha256);self.required_through.append(p);Ok(())
 }
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let v=Self{purpose:BackupPurpose::read(r)?,applied:PersistedLogId::read_payload(r)?,manifest_sha256:hash(r)?,manifest_bytes:r.u64()?,content_sha256:hash(r)?,content_bytes:r.u64()?,canonical_stream_sha256:hash(r)?,required_through:InstantValue::read(r)?};v.append(&mut Vec::new())?;Ok(v)
 }
 pub fn require_manifest(&self,raw:&[u8],limits:SnapshotLimits,cluster:&[u8],group:&[u8])->Result<(),CodecError>{
  if Self::from_manifest(self.purpose.clone(),raw,self.content_sha256,self.required_through,limits,cluster,group)?!=*self{return Err(CodecError::Inconsistent)}Ok(())
 }
 /// Exact frozen capture derives both proposed immutable targets from the
 /// same original next reservation. This is preview only, never START.
 pub fn preview_target(&self,transfer:&ArchiveTransferState,kind:BackupSlotKind,max_archive_object:u64)->Result<(u64,ImmutableObjectTarget),CodecError>{
  let next=transfer.reserve_root_backup(max_archive_object)?;
  let target=self.target(&next,next.highwater,kind)?;
  transfer.require_next_root_backup_target(next.highwater,kind,&target,max_archive_object)?;Ok((next.highwater,target))
 }
 fn target(&self,transfer:&ArchiveTransferState,sequence:u64,kind:BackupSlotKind)->Result<ImmutableObjectTarget,CodecError>{
  let (bytes,digest)=match kind{BackupSlotKind::Manifest=>(self.manifest_bytes,self.manifest_sha256),BackupSlotKind::Content=>(self.content_bytes,self.content_sha256)};
  let t=ImmutableObjectTarget{provider:transfer.namespace.provider,scope_sha256:transfer.namespace.scope_sha256,object_key:transfer.namespace.backup_key(&transfer.cluster_incarnation,&transfer.scope_id,sequence,kind==BackupSlotKind::Manifest)?,size_bytes:i64::try_from(bytes).map_err(|_|CodecError::Bounds)?,content_sha256:digest};t.validate(MAX_OBJECT)?;Ok(t)
 }
}
/// Original provider process identity is independently authenticated by the
/// fixed host and checked against current exact root enrollment + process
/// index in the same mutation. No authority from these digests alone.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ProviderIdentity{pub certificate_sha256:Hash,pub enrollment_revision:u64,pub enrollment_sha256:Hash,pub process_sha256:Hash}
impl ProviderIdentity{
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{if self.enrollment_revision==0||[self.certificate_sha256,self.enrollment_sha256,self.process_sha256].contains(&[0;32]){return Err(CodecError::Inconsistent)}p.extend(self.certificate_sha256);p.extend(self.enrollment_revision.to_be_bytes());p.extend(self.enrollment_sha256);p.extend(self.process_sha256);Ok(())}
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{certificate_sha256:hash(r)?,enrollment_revision:r.u64()?,enrollment_sha256:hash(r)?,process_sha256:hash(r)?};v.append(&mut Vec::new())?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ProviderAdmission{pub start_log:PersistedLogId,pub admitted_log:PersistedLogId,pub provider:ProviderIdentity,pub claim_id:Hash}
impl ProviderAdmission{
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{if self.start_log.index==0||self.start_log.index>=self.admitted_log.index||!self.start_log.at_or_before(self.admitted_log)||self.claim_id==[0;32]||self.provider.enrollment_revision>self.admitted_log.index{return Err(CodecError::Inconsistent)}self.start_log.append_payload(p);self.admitted_log.append_payload(p);self.provider.append(p)?;p.extend(self.claim_id);Ok(())}
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{start_log:PersistedLogId::read_payload(r)?,admitted_log:PersistedLogId::read_payload(r)?,provider:ProviderIdentity::read(r)?,claim_id:hash(r)?};v.append(&mut Vec::new())?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum BackupDispatch{Unstarted,Started{start_log:PersistedLogId},ProviderAdmitted(ProviderAdmission)}
/// Shared original TransferSlot still owns immutable target/START starter,
/// original ACK and COMPLIANCE VERIFY. The explicit one-use dispatch phase
/// additionally proves a physical provider claim; neither can conflict.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RootBackupSlot{pub slot:TransferSlot,pub dispatch:BackupDispatch,pub started_deadline:Option<InstantValue>,pub acknowledged_at:Option<PersistedLogId>,pub verified_at:Option<PersistedLogId>}
impl RootBackupSlot{
 fn reserved(target:ImmutableObjectTarget)->Self{Self{slot:TransferSlot{target,phase:SlotPhase::Reserved},dispatch:BackupDispatch::Unstarted,started_deadline:None,acknowledged_at:None,verified_at:None}}
 pub fn target(&self)->&ImmutableObjectTarget{&self.slot.target}
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  self.slot.append(p,MAX_OBJECT)?;
  match (&self.slot.phase,&self.dispatch){
   (SlotPhase::Reserved,BackupDispatch::Unstarted)=>p.push(0),
   (SlotPhase::Started(_),BackupDispatch::Started{start_log})=>{if start_log.index==0{return Err(CodecError::Inconsistent)}p.push(1);start_log.append_payload(p)},
   (SlotPhase::Started(_)|SlotPhase::Acknowledged(..)|SlotPhase::Verified(..),BackupDispatch::ProviderAdmitted(v))=>{p.push(2);v.append(p)?;},
   _=>return Err(CodecError::Inconsistent),
  }
  match (&self.slot.phase,self.started_deadline){(SlotPhase::Reserved,None)=>(),(SlotPhase::Started(_)|SlotPhase::Acknowledged(..)|SlotPhase::Verified(..),Some(deadline))=>{deadline.validate()?;if deadline.nano%1000!=0{return Err(CodecError::Bounds)}deadline.append(p)},_=>return Err(CodecError::Inconsistent)}
  let after=|prior:PersistedLogId,next:PersistedLogId| prior.index<next.index&&prior.at_or_before(next);
  match (&self.slot.phase,&self.dispatch,self.acknowledged_at,self.verified_at){
   (SlotPhase::Reserved|SlotPhase::Started(_),_,None,None)=>(),
   (SlotPhase::Acknowledged(..),BackupDispatch::ProviderAdmitted(v),Some(ack),None) if after(v.admitted_log,ack)=>ack.append_payload(p),
   (SlotPhase::Verified(..),BackupDispatch::ProviderAdmitted(v),Some(ack),Some(verified)) if after(v.admitted_log,ack)&&after(ack,verified)=>{ack.append_payload(p);verified.append_payload(p)},
   _=>return Err(CodecError::Inconsistent),
  }Ok(())
 }
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let slot=TransferSlot::read(r,MAX_OBJECT)?;let dispatch=match r.u8()?{0=>BackupDispatch::Unstarted,1=>BackupDispatch::Started{start_log:PersistedLogId::read_payload(r)?},2=>BackupDispatch::ProviderAdmitted(ProviderAdmission::read(r)?),_=>return Err(CodecError::Kind)};
  let started_deadline=if matches!(&slot.phase,SlotPhase::Reserved){None}else{Some(InstantValue::read(r)?)};let(acknowledged_at,verified_at)=match &slot.phase{SlotPhase::Reserved|SlotPhase::Started(_)=>(None,None),SlotPhase::Acknowledged(..)=>(Some(PersistedLogId::read_payload(r)?),None),SlotPhase::Verified(..)=>(Some(PersistedLogId::read_payload(r)?),Some(PersistedLogId::read_payload(r)?))};
  let v=Self{slot,dispatch,started_deadline,acknowledged_at,verified_at};v.append(&mut Vec::new())?;Ok(v)
 }
}
/// Never reused: exact original cluster/scope/sequence/slot/START and actual
/// provider enrollment/process derive the only admitted claim identifier.
pub fn provider_claim_id(transfer:&ArchiveTransferState,sequence:u64,kind:BackupSlotKind,start_log:PersistedLogId,provider:&ProviderIdentity)->Result<Hash,CodecError>{
 if transfer.active.backup_sequence()!=Some(sequence)||start_log.index==0{return Err(CodecError::Inconsistent)}
 let mut p=b"PANGROVA-META-ROOT-BACKUP-PROVIDER-CLAIM-V1\0".to_vec();framed(&mut p,&transfer.cluster_incarnation)?;framed(&mut p,&transfer.scope_id)?;p.extend(sequence.to_be_bytes());p.push(match kind{BackupSlotKind::Manifest=>1,BackupSlotKind::Content=>2});start_log.append_payload(&mut p);provider.append(&mut p)?;Ok(sha(&p))
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct RootBackupAttempt{
 pub sequence:u64,pub holder:ArchiveAuthority,pub capture:BackupCapture,pub canonical_manifest:Vec<u8>,pub captured_archive:CapturedArchiveRoster,pub manifest:RootBackupSlot,pub content:RootBackupSlot,
}
impl RootBackupAttempt{
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  if self.sequence==0||(!matches!(&self.content.slot.phase,SlotPhase::Reserved)&&!matches!(&self.manifest.slot.phase,SlotPhase::Verified(..))){return Err(CodecError::Inconsistent)}
  self.manifest.slot.require_starter(&self.holder)?;self.content.slot.require_starter(&self.holder)?;
  if !matches!(&self.content.slot.phase,SlotPhase::Reserved){let verified=self.manifest.verified_at.ok_or(CodecError::Inconsistent)?;let start=match &self.content.dispatch{BackupDispatch::Started{start_log}=>*start_log,BackupDispatch::ProviderAdmitted(v)=>v.start_log,_=>return Err(CodecError::Inconsistent)};if verified.index>=start.index||!verified.at_or_before(start){return Err(CodecError::Inconsistent)}}
  p.extend(self.sequence.to_be_bytes());self.holder.append(p)?;self.capture.append(p)?;if self.canonical_manifest.len() as u64!=self.capture.manifest_bytes||sha(&self.canonical_manifest)!=self.capture.manifest_sha256{return Err(CodecError::Checksum)}manifest_bytes(p,&self.canonical_manifest)?;if self.captured_archive.captured!=self.capture.applied{return Err(CodecError::Inconsistent)}self.captured_archive.require_backup_purpose(&self.capture.purpose)?;self.captured_archive.append(p)?;self.manifest.append(p)?;self.content.append(p)?;Ok(())
 }
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{sequence:r.u64()?,holder:ArchiveAuthority::read(r)?,capture:BackupCapture::read(r)?,canonical_manifest:read_manifest(r)?,captured_archive:CapturedArchiveRoster::read(r)?,manifest:RootBackupSlot::read(r)?,content:RootBackupSlot::read(r)?};v.append(&mut Vec::new())?;Ok(v)}
 fn slot_mut(&mut self,kind:BackupSlotKind)->&mut RootBackupSlot{match kind{BackupSlotKind::Manifest=>&mut self.manifest,BackupSlotKind::Content=>&mut self.content}}
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct CompletedRootBackup{pub purpose:BackupPurpose,pub sequence:u64,pub completed_at:PersistedLogId,pub captured_archive:CapturedArchiveRoster,pub proof:VerifiedBackupCoverage}
impl CompletedRootBackup{
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{if self.sequence==0||self.completed_at.index==0||!self.proof.applied().at_or_before(self.completed_at)||self.proof.applied().index>=self.completed_at.index{return Err(CodecError::Inconsistent)}self.purpose.require_applied(self.proof.applied())?;self.purpose.append(p)?;p.extend(self.sequence.to_be_bytes());self.completed_at.append_payload(p);self.captured_archive.require_capture(self.proof.applied(),&self.captured_archive.scopes.first().ok_or(CodecError::Inconsistent)?.route.cluster_incarnation,&self.captured_archive.scopes.first().ok_or(CodecError::Inconsistent)?.route.group_id)?;self.captured_archive.require_backup_purpose(&self.purpose)?;self.captured_archive.append(p)?;self.proof.append(p)?;Ok(())}
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{purpose:BackupPurpose::read(r)?,sequence:r.u64()?,completed_at:PersistedLogId::read_payload(r)?,captured_archive:CapturedArchiveRoster::read(r)?,proof:VerifiedBackupCoverage::read(r)?};v.append(&mut Vec::new())?;Ok(v)}
}
 /// One compact exact known immutable canceled completed backup. This is
 /// custody only, not a current floor, no new install/purge/read authorization.
 /// A second such cancel must wait for original durable custody export.
 #[derive(Clone,Debug,Eq,PartialEq)]pub struct AbandonedBackupCustody{pub purpose:crate::floor_advance::FloorAdvancePurpose,pub sequence:u64,pub completed_at:PersistedLogId,pub abandoned_at:PersistedLogId,pub proof:VerifiedBackupCoverage}
 impl AbandonedBackupCustody{
  fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.purpose.require_capture(self.proof.applied())?;if self.sequence==0||!self.proof.applied().at_or_before(self.completed_at)||self.proof.applied().index>=self.completed_at.index||!self.completed_at.at_or_before(self.abandoned_at)||self.completed_at.index>=self.abandoned_at.index{return Err(CodecError::Inconsistent)}self.purpose.append(p)?;p.extend(self.sequence.to_be_bytes());self.completed_at.append_payload(p);self.abandoned_at.append_payload(p);self.proof.append(p)}
  fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{purpose:crate::floor_advance::FloorAdvancePurpose::read(r)?,sequence:r.u64()?,completed_at:PersistedLogId::read_payload(r)?,abandoned_at:PersistedLogId::read_payload(r)?,proof:VerifiedBackupCoverage::read(r)?};v.append(&mut Vec::new())?;Ok(v)}
 }
#[derive(Clone,Debug,Eq,PartialEq)]pub struct RootBackupTransfer{pub attempt:Option<RootBackupAttempt>,pub completed:Option<CompletedRootBackup>,pub abandoned:Option<AbandonedBackupCustody>}
impl RootBackupTransfer{
 pub fn empty()->Self{Self{attempt:None,completed:None,abandoned:None}}
 fn payload(&self)->Result<Vec<u8>,CodecError>{let mut p=Vec::new();match &self.attempt{None=>p.push(0),Some(v)=>{p.push(1);v.append(&mut p)?;}}match &self.completed{None=>p.push(0),Some(v)=>{if self.attempt.as_ref().is_some_and(|a|a.sequence<=v.sequence){return Err(CodecError::Inconsistent)}p.push(1);v.append(&mut p)?;}}match &self.abandoned{None=>p.push(0),Some(v)=>{if self.attempt.as_ref().is_some_and(|a|a.sequence<=v.sequence)||self.completed.as_ref().is_some_and(|c|c.sequence<=v.sequence){return Err(CodecError::Inconsistent)}p.push(1);v.append(&mut p)?;}}Ok(p)}
 pub fn encode(&self,revision:u64)->Result<Vec<u8>,CodecError>{storage_model::encode(Kind::RootBackupTransfer,revision,FEATURE_SNAPSHOT_INSTALL_GRANT,&self.payload()?,MAX_BACKUP_STATE)}
 pub fn decode(raw:&[u8])->Result<(u64,Self),CodecError>{let(revision,features,p)=storage_model::decode(Kind::RootBackupTransfer,raw,FEATURE_SNAPSHOT_INSTALL_GRANT,MAX_BACKUP_STATE)?;if features!=FEATURE_SNAPSHOT_INSTALL_GRANT{return Err(CodecError::Feature)}let mut r=Cursor::new(p);let v=Self{attempt:match r.u8()?{0=>None,1=>Some(RootBackupAttempt::read(&mut r)?),_=>return Err(CodecError::Kind)},completed:match r.u8()?{0=>None,1=>Some(CompletedRootBackup::read(&mut r)?),_=>return Err(CodecError::Kind)},abandoned:match r.u8()?{0=>None,1=>Some(AbandonedBackupCustody::read(&mut r)?),_=>return Err(CodecError::Kind)}};r.finish()?;if v.payload()?!=p{return Err(CodecError::NonCanonical)}Ok((revision,v))}
 pub fn require_owner(&self,transfer:&ArchiveTransferState)->Result<(),CodecError>{
  if transfer.scope_id!=ROOT_DIRECTORY_SCOPE||transfer.active.backup_sequence()!=self.attempt.as_ref().map(|v|v.sequence){return Err(CodecError::Inconsistent)}
  if let Some(a)=&self.attempt{
   let root_scope=a.captured_archive.scope(ROOT_DIRECTORY_SCOPE)?;a.captured_archive.require_capture(a.capture.applied,&transfer.cluster_incarnation,&root_scope.route.group_id)?;if root_scope.transfer.namespace!=transfer.namespace||root_scope.transfer.highwater.checked_add(1)!=Some(a.sequence){return Err(CodecError::Inconsistent)}
   if a.sequence!=transfer.highwater||a.manifest.slot.target!=a.capture.target(transfer,a.sequence,BackupSlotKind::Manifest)?||a.content.slot.target!=a.capture.target(transfer,a.sequence,BackupSlotKind::Content)?{return Err(CodecError::Inconsistent)}
   for(kind,slot)in[(BackupSlotKind::Manifest,&a.manifest),(BackupSlotKind::Content,&a.content)]{
    match &slot.dispatch{BackupDispatch::Unstarted=>(),BackupDispatch::Started{start_log}=>if !a.capture.applied.at_or_before(*start_log)||a.capture.applied.index>=start_log.index{return Err(CodecError::Inconsistent)},BackupDispatch::ProviderAdmitted(v)=>if !a.capture.applied.at_or_before(v.start_log)||a.capture.applied.index>=v.start_log.index||v.claim_id!=provider_claim_id(transfer,a.sequence,kind,v.start_log,&v.provider)?{return Err(CodecError::Inconsistent)}}
   }

  }
  if let Some(c)=&self.completed{
   let root_scope=c.captured_archive.scope(ROOT_DIRECTORY_SCOPE)?;c.captured_archive.require_capture(c.proof.applied(),&transfer.cluster_incarnation,&root_scope.route.group_id)?;if root_scope.transfer.namespace!=transfer.namespace||root_scope.transfer.highwater.checked_add(1)!=Some(c.sequence){return Err(CodecError::Inconsistent)}let(m,d)=c.proof.original_refs();if c.sequence>transfer.highwater||self.attempt.as_ref().is_some_and(|a|a.sequence<=c.sequence)||m.provider!=transfer.namespace.provider||d.provider!=transfer.namespace.provider||m.scope_sha256!=transfer.namespace.scope_sha256||d.scope_sha256!=transfer.namespace.scope_sha256||m.object_key!=transfer.namespace.backup_key(&transfer.cluster_incarnation,&transfer.scope_id,c.sequence,true)?||d.object_key!=transfer.namespace.backup_key(&transfer.cluster_incarnation,&transfer.scope_id,c.sequence,false)?{return Err(CodecError::Inconsistent)}
  }if let Some(c)=&self.abandoned{let(m,d)=c.proof.original_refs();if c.sequence>transfer.highwater||m.provider!=transfer.namespace.provider||d.provider!=transfer.namespace.provider||m.scope_sha256!=transfer.namespace.scope_sha256||d.scope_sha256!=transfer.namespace.scope_sha256||m.object_key!=transfer.namespace.backup_key(&transfer.cluster_incarnation,&transfer.scope_id,c.sequence,true)?||d.object_key!=transfer.namespace.backup_key(&transfer.cluster_incarnation,&transfer.scope_id,c.sequence,false)?{return Err(CodecError::Inconsistent)}}self.payload()?;Ok(())
 }
 pub fn require_applied(&self,revision:u64,applied:PersistedLogId)->Result<(),CodecError>{
  if revision>applied.index{return Err(CodecError::Inconsistent)}
  let check=|log:PersistedLogId|if log.index>revision||!log.at_or_before(applied){Err(CodecError::Inconsistent)}else{Ok(())};
  if let Some(a)=&self.attempt{check(a.capture.applied)?;for slot in [&a.manifest,&a.content]{match &slot.dispatch{BackupDispatch::Unstarted=>(),BackupDispatch::Started{start_log}=>check(*start_log)?,BackupDispatch::ProviderAdmitted(v)=>{check(v.start_log)?;check(v.admitted_log)?;}}if let Some(log)=slot.acknowledged_at{check(log)?}if let Some(log)=slot.verified_at{check(log)?}}}
  if let Some(c)=&self.completed{check(c.completed_at)?;}if let Some(c)=&self.abandoned{check(c.completed_at)?;check(c.abandoned_at)?;}Ok(())
 }
 /// Explicit completed but never-promoted known custody. No object is
 /// deleted or forgotten, and no original sequence is reused.
 pub fn cancel_completed(&self,transfer:&ArchiveTransferState,attempt:&crate::floor_advance::FloorAdvanceAttempt,at:PersistedLogId)->Result<Self,CodecError>{
  self.require_owner(transfer)?;if self.attempt.is_some()||self.abandoned.is_some()||!transfer.active.is_idle(){return Err(CodecError::Inconsistent)}
  let c=self.completed.as_ref().ok_or(CodecError::Inconsistent)?;let BackupPurpose::FloorAdvance(p)=&c.purpose else{return Err(CodecError::Inconsistent)};
  if p.created!=attempt.created||p.pending_sha256!=attempt.pending_sha256{return Err(CodecError::Inconsistent)}
  let next=Self{attempt:None,completed:None,abandoned:Some(AbandonedBackupCustody{purpose:p.clone(),sequence:c.sequence,completed_at:c.completed_at,abandoned_at:at,proof:c.proof.clone()})};next.require_owner(transfer)?;Ok(next)
 }
 /// Never-submitted attempt only; the original sequence remains consumed
 /// forever and prior completed immutable coverage is preserved unchanged.
 pub fn cancel_unsubmitted(&self,transfer:&ArchiveTransferState,attempt:&crate::floor_advance::FloorAdvanceAttempt,max:u64)->Result<(Self,ArchiveTransferState),CodecError>{
  self.require_owner(transfer)?;let a=self.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
  let BackupPurpose::FloorAdvance(p)=&a.capture.purpose else{return Err(CodecError::Inconsistent)};
  if p.created!=attempt.created||p.pending_sha256!=attempt.pending_sha256||[&a.manifest,&a.content].iter().any(|s|s.dispatch!=BackupDispatch::Unstarted||!matches!(s.slot.phase,SlotPhase::Reserved)){return Err(CodecError::Inconsistent)}
  let next_transfer=transfer.complete_root_backup(a.sequence,max)?;let next=Self{attempt:None,completed:self.completed.clone(),abandoned:self.abandoned.clone()};next.require_owner(&next_transfer)?;Ok((next,next_transfer))
 }
 pub fn begin(&self,transfer:&ArchiveTransferState,holder:ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,capture:BackupCapture,canonical_manifest:Vec<u8>,captured_archive:CapturedArchiveRoster,max_archive_object:u64)->Result<(Self,ArchiveTransferState),CodecError>{
  self.require_owner(transfer)?;holder.require_current(anchor,clock)?;
  if self.attempt.is_some()||!transfer.active.is_idle()||capture.required_through<=clock{return Err(CodecError::Inconsistent)}
  let next_transfer=transfer.reserve_root_backup(max_archive_object)?;let sequence=next_transfer.highwater;
  let a=RootBackupAttempt{sequence,holder,canonical_manifest,captured_archive,manifest:RootBackupSlot::reserved(capture.target(&next_transfer,sequence,BackupSlotKind::Manifest)?),content:RootBackupSlot::reserved(capture.target(&next_transfer,sequence,BackupSlotKind::Content)?),capture};
  let next=Self{attempt:Some(a),completed:self.completed.clone(),abandoned:self.abandoned.clone()};next.require_owner(&next_transfer)?;Ok((next,next_transfer))
 }
 fn current(&self,transfer:&ArchiveTransferState,holder:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,sequence:u64)->Result<(),CodecError>{
  self.require_owner(transfer)?;holder.require_current(anchor,clock)?;
  if self.attempt.as_ref().is_none_or(|v|v.sequence!=sequence||&v.holder!=holder){return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn claim(&self,transfer:&ArchiveTransferState,holder:ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,sequence:u64)->Result<Self,CodecError>{
  self.require_owner(transfer)?;holder.require_current(anchor,clock)?;let mut next=self.clone();let a=next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
  if a.sequence!=sequence||holder.actor.execution_id!=a.holder.actor.execution_id||holder.actor.fencing_token<=a.holder.actor.fencing_token{return Err(CodecError::Inconsistent)}a.holder=holder;next.require_owner(transfer)?;Ok(next)
 }
 pub fn start(&self,transfer:&ArchiveTransferState,holder:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,sequence:u64,kind:BackupSlotKind,absolute_deadline:InstantValue,applied:PersistedLogId)->Result<Self,CodecError>{
  absolute_deadline.validate()?;if absolute_deadline.nano%1000!=0||absolute_deadline<=clock||absolute_deadline>anchor.anchor.expires_at{return Err(CodecError::Inconsistent)}self.current(transfer,holder,anchor,clock,sequence)?;let mut next=self.clone();let a=next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
  if !a.capture.applied.at_or_before(applied)||a.capture.applied.index>=applied.index{return Err(CodecError::Inconsistent)}
  if kind==BackupSlotKind::Content{a.manifest.slot.verified()?;}
  let slot=a.slot_mut(kind);if slot.dispatch!=BackupDispatch::Unstarted{return Err(CodecError::Inconsistent)}slot.slot.start_exact(holder)?;slot.dispatch=BackupDispatch::Started{start_log:applied};slot.started_deadline=Some(absolute_deadline);next.require_owner(transfer)?;Ok(next)
 }
 /// Exactly one first known CAS response may authorize the same physical
 /// provider request. Repeated identical claims are deliberately denied,
 /// including after response loss. No later status read creates permission.
 pub fn admit_provider(&self,transfer:&ArchiveTransferState,holder:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,sequence:u64,kind:BackupSlotKind,start_log:PersistedLogId,provider:ProviderIdentity,claim_id:Hash,applied:PersistedLogId)->Result<Self,CodecError>{
  self.current(transfer,holder,anchor,clock,sequence)?;
  if !start_log.at_or_before(applied)||start_log.index>=applied.index||claim_id!=provider_claim_id(transfer,sequence,kind,start_log,&provider)?{return Err(CodecError::Inconsistent)}
  let mut next=self.clone();let a=next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;let slot=a.slot_mut(kind);
  if slot.started_deadline.is_none_or(|d|clock>=d)||slot.dispatch!=(BackupDispatch::Started{start_log})||!matches!(&slot.slot.phase,SlotPhase::Started(starter) if starter.actor.execution_id==holder.actor.execution_id&&starter.actor.fencing_token<=holder.actor.fencing_token){return Err(CodecError::Inconsistent)}
  slot.dispatch=BackupDispatch::ProviderAdmitted(ProviderAdmission{start_log,admitted_log:applied,provider,claim_id});
  next.require_owner(transfer)?;Ok(next)
 }
 /// Frozen original starter even if role revoked or higher fence now owns
 /// recovery. ACK is custody evidence only, not authorization/retry.
 pub fn acknowledge(&self,transfer:&ArchiveTransferState,starter:&ArchiveAuthority,sequence:u64,kind:BackupSlotKind,claim:&ProviderAdmission,original:ImmutableObjectRef,applied:PersistedLogId)->Result<Self,CodecError>{
  self.require_owner(transfer)?;let mut next=self.clone();let a=next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
  if a.sequence!=sequence{return Err(CodecError::Inconsistent)}
  let slot=a.slot_mut(kind);if !matches!(&slot.dispatch,BackupDispatch::ProviderAdmitted(v) if v==claim){return Err(CodecError::Inconsistent)}if slot.acknowledged_at.is_none(){if claim.admitted_log.index>=applied.index||!claim.admitted_log.at_or_before(applied){return Err(CodecError::Inconsistent)}slot.acknowledged_at=Some(applied)}else if !slot.acknowledged_at.unwrap().at_or_before(applied){return Err(CodecError::Inconsistent)}
  slot.slot.acknowledge_exact(starter,original,MAX_OBJECT)?;next.require_owner(transfer)?;Ok(next)
 }
 pub fn confirm(&self,transfer:&ArchiveTransferState,holder:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,sequence:u64,kind:BackupSlotKind,original:&ImmutableObjectRef,observed_sha256:Hash,retention:FixedRetentionEvidence,applied:PersistedLogId)->Result<Self,CodecError>{
  self.current(transfer,holder,anchor,clock,sequence)?;let mut next=self.clone();let a=next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
  let horizon=a.capture.required_through;
  let slot=a.slot_mut(kind);if !matches!(slot.dispatch,BackupDispatch::ProviderAdmitted(_)){return Err(CodecError::Inconsistent)}let ack=slot.acknowledged_at.ok_or(CodecError::Inconsistent)?;
  if slot.verified_at.is_none(){if ack.index>=applied.index||!ack.at_or_before(applied){return Err(CodecError::Inconsistent)}slot.verified_at=Some(applied)}else if !slot.verified_at.unwrap().at_or_before(applied){return Err(CodecError::Inconsistent)}
  slot.slot.confirm_exact(original,observed_sha256,retention,horizon,clock,MAX_OBJECT)?;next.require_owner(transfer)?;Ok(next)
 }
 pub fn finish(&self,transfer:&ArchiveTransferState,holder:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,sequence:u64,manifest:&[u8],proof:VerifiedBackupCoverage,applied:PersistedLogId,limits:SnapshotLimits,group:&[u8],max_archive_object:u64)->Result<(Self,ArchiveTransferState),CodecError>{
  self.current(transfer,holder,anchor,clock,sequence)?;self.require_applied(applied.index,applied)?;let a=self.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
  a.capture.require_manifest(manifest,limits,&transfer.cluster_incarnation,group)?;if a.canonical_manifest!=manifest{return Err(CodecError::Checksum)}
  proof.require_selected_manifest(manifest,limits)?;
  let(m,d)=proof.original_refs();let(mr,cr)=proof.original_retention();
  if m!=a.manifest.slot.verified()?||d!=a.content.slot.verified()?||mr!=a.manifest.slot.retention()?||cr!=a.content.slot.retention()?||d.content_sha256!=a.capture.content_sha256||proof.applied()!=a.capture.applied||!a.capture.applied.at_or_before(applied)||a.capture.applied.index>=applied.index{return Err(CodecError::Inconsistent)}
  proof.require(&transfer.cluster_incarnation,group,a.capture.applied.index,a.capture.required_through,clock)?;
  let next_transfer=transfer.complete_root_backup(sequence,max_archive_object)?;
  let next=Self{attempt:None,completed:Some(CompletedRootBackup{purpose:a.capture.purpose.clone(),sequence,completed_at:applied,captured_archive:a.captured_archive.clone(),proof}),abandoned:self.abandoned.clone()};next.require_owner(&next_transfer)?;Ok((next,next_transfer))
 }
}
/// Existing outer ArchiveControl command3, explicit root-backup actions
/// only. Manifest bytes are bounded canonical metadata, never backup body.
#[derive(Clone,Debug)]
pub enum RootBackupAction{
 Begin{purpose:BackupPurpose,manifest:Vec<u8>,content_sha256:Hash,required_through:InstantValue},
 Claim{sequence:u64},
 Start{sequence:u64,kind:BackupSlotKind,absolute_deadline:InstantValue},
 ProviderAdmit{sequence:u64,kind:BackupSlotKind,start_log:PersistedLogId,provider_certificate_sha256:Hash,provider_enrollment_revision:u64,claim_id:Hash},
 Acknowledge{sequence:u64,kind:BackupSlotKind,claim:ProviderAdmission,original:ImmutableObjectRef},
 Confirm{sequence:u64,kind:BackupSlotKind,original:ImmutableObjectRef,observed_sha256:Hash,retention:FixedRetentionEvidence},
 Finish{sequence:u64,manifest:Vec<u8>,proof:VerifiedBackupCoverage},
}
const MAX_MANIFEST_BYTES:usize=256*1024;
fn manifest_bytes(p:&mut Vec<u8>,raw:&[u8])->Result<(),CodecError>{if raw.is_empty()||raw.len()>MAX_MANIFEST_BYTES{return Err(CodecError::Bounds)}p.extend(u32::try_from(raw.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(raw);Ok(())}
fn read_manifest(r:&mut Cursor<'_>)->Result<Vec<u8>,CodecError>{let n=usize::try_from(r.u32()?).map_err(|_|CodecError::Bounds)?;if n==0||n>MAX_MANIFEST_BYTES{return Err(CodecError::Bounds)}Ok(r.take(n)?.to_vec())}
fn sequence(p:&mut Vec<u8>,s:u64)->Result<(),CodecError>{if s==0{return Err(CodecError::Bounds)}p.extend(s.to_be_bytes());Ok(())}
fn kind(p:&mut Vec<u8>,v:BackupSlotKind){p.push(match v{BackupSlotKind::Manifest=>1,BackupSlotKind::Content=>2})}
fn read_kind(r:&mut Cursor<'_>)->Result<BackupSlotKind,CodecError>{match r.u8()?{1=>Ok(BackupSlotKind::Manifest),2=>Ok(BackupSlotKind::Content),_=>Err(CodecError::Kind)}}
impl RootBackupAction{
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  match self{
   Self::Begin{purpose,manifest,content_sha256,required_through}=>{p.push(11);purpose.append(p)?;manifest_bytes(p,manifest)?;if *content_sha256==[0;32]{return Err(CodecError::Inconsistent)}p.extend(content_sha256);required_through.validate()?;required_through.append(p);},
   Self::Claim{sequence:s}=>{p.push(12);sequence(p,*s)?;},
   Self::Start{sequence:s,kind:k,absolute_deadline}=>{p.push(13);sequence(p,*s)?;kind(p,*k);absolute_deadline.validate()?;if absolute_deadline.nano%1000!=0{return Err(CodecError::Bounds)}absolute_deadline.append(p); },
   Self::Acknowledge{sequence:s,kind:k,claim,original}=>{p.push(14);sequence(p,*s)?;kind(p,*k);claim.append(p)?;original.append(p,MAX_OBJECT)?;},
   Self::ProviderAdmit{sequence:s,kind:k,start_log,provider_certificate_sha256,provider_enrollment_revision,claim_id}=>{p.push(17);sequence(p,*s)?;kind(p,*k);if start_log.index==0||*provider_certificate_sha256==[0;32]||*provider_enrollment_revision==0||*claim_id==[0;32]{return Err(CodecError::Inconsistent)}start_log.append_payload(p);p.extend(provider_certificate_sha256);p.extend(provider_enrollment_revision.to_be_bytes());p.extend(claim_id);},
   Self::Confirm{sequence:s,kind:k,original,observed_sha256,retention}=>{p.push(15);sequence(p,*s)?;kind(p,*k);original.append(p,MAX_OBJECT)?;if *observed_sha256!=original.content_sha256{return Err(CodecError::Checksum)}p.extend(observed_sha256);retention.append(p)?;},
   Self::Finish{sequence:s,manifest,proof}=>{p.push(16);sequence(p,*s)?;manifest_bytes(p,manifest)?;proof.append(p)?;},
  }Ok(())
 }
 pub(crate) fn read(tag:u8,r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let v=match tag{
   11=>Self::Begin{purpose:BackupPurpose::read(r)?,manifest:read_manifest(r)?,content_sha256:hash(r)?,required_through:InstantValue::read(r)?},
   12=>Self::Claim{sequence:r.u64()?},
   13=>Self::Start{sequence:r.u64()?,kind:read_kind(r)?,absolute_deadline:InstantValue::read(r)?},
   14=>Self::Acknowledge{sequence:r.u64()?,kind:read_kind(r)?,claim:ProviderAdmission::read(r)?,original:ImmutableObjectRef::read(r,MAX_OBJECT)?},
   17=>Self::ProviderAdmit{sequence:r.u64()?,kind:read_kind(r)?,start_log:PersistedLogId::read_payload(r)?,provider_certificate_sha256:hash(r)?,provider_enrollment_revision:r.u64()?,claim_id:hash(r)?},
   15=>Self::Confirm{sequence:r.u64()?,kind:read_kind(r)?,original:ImmutableObjectRef::read(r,MAX_OBJECT)?,observed_sha256:hash(r)?,retention:FixedRetentionEvidence::read(r)?},
   16=>Self::Finish{sequence:r.u64()?,manifest:read_manifest(r)?,proof:VerifiedBackupCoverage::read(r)?},
   _=>return Err(CodecError::Kind),
  };v.append(&mut Vec::new())?;Ok(v)
 }
 pub fn is_ack(&self)->bool{matches!(self,Self::Acknowledge{..})}
}
pub fn root_backup_key(generation:u64)->Result<Vec<u8>,CodecError>{let mut k=generation_prefix(generation)?;k.extend([43,1]);framed(&mut k,ROOT_DIRECTORY_SCOPE)?;Ok(k)}
pub fn validate_relative(aux:bool,key:&[u8],raw:&[u8])->Result<(u64,RootBackupTransfer),CodecError>{if aux||root_backup_key(1)?.get(9..)!=Some(key){return Err(CodecError::Inconsistent)}RootBackupTransfer::decode(raw)}

#[cfg(test)]
mod tests{
 use super::*;
 use crate::{command_model::{MetaScopeRoute,AnchorReceipt,TypedCommand},state_model,receipt_archive_model::transfer::{ArchiveActor,ArchiveNamespace,ArchiveActiveTransfer,SlotKind},immutable_root_ref::ObjectProvider,snapshot_model::{SnapshotWriter,SnapshotFamily},storage_model::{MembershipLimits,PersistedStoredMembership,PersistedMembership}};
 fn t(epoch_second:i64)->InstantValue{InstantValue{epoch_second,nano:0}}
 fn id(index:u64)->PersistedLogId{PersistedLogId{term:1,node_id:1,index}}
 fn limits()->SnapshotLimits{SnapshotLimits{membership:MembershipLimits{max_configs:2,max_voters_per_config:5,max_nodes:5,max_endpoint_bytes:128,max_payload_bytes:4096},supported_features:8|64|128,max_manifest_bytes:8192,max_records:16,max_stream_bytes:1024*1024,max_key_bytes:2048,max_value_bytes:8192}}
 fn route()->MetaScopeRoute{MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:ROOT_DIRECTORY_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1}}
 fn capture()->(BackupCapture,Vec<u8>,Vec<u8>){
  let route=route();let limits=limits();let mut writer=SnapshotWriter::new(Vec::new(),limits);
  let k=state_model::route_key(1,&route.scope_id).unwrap();let v=state_model::encode_route(&route,1,5).unwrap();
  writer.push(SnapshotFamily::State,&k[9..],&v,&mut|f,k,v|state_model::validate_relative_record(f==SnapshotFamily::Auxiliary,k,v,32768,8).map(|r|r.required_features)).unwrap();
  let(body,content)=writer.finish().unwrap();
  let m=SnapshotManifest{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),last_applied:Some(id(5)),membership:PersistedStoredMembership{log_id:None,membership:PersistedMembership{configs:vec![],nodes:vec![]}},content}.encode(limits).unwrap();
  (BackupCapture::from_manifest(BackupPurpose::InitialRoot,&m,sha(&body),t(200),limits,&route.cluster_incarnation,&route.group_id).unwrap(),m,body)
 }
 fn actor(token:i64)->ArchiveAuthority{ArchiveAuthority{actor:ArchiveActor{execution_id:"root-admin".into(),owner_id:"owner".into(),owner_incarnation:format!("inc-{token}"),fencing_token:token},credential_sha256:[token as u8;32],scoped_role_sha256:[(token+5) as u8;32]}}
 fn anchor(holder:&ArchiveAuthority)->AnchorState{AnchorState{anchor:AnchorReceipt{execution_id:holder.actor.execution_id.clone(),owner_id:holder.actor.owner_id.clone(),owner_incarnation:holder.actor.owner_incarnation.clone(),fencing_token:holder.actor.fencing_token,acquired_at:t(1),expires_at:t(1000)},version:holder.actor.fencing_token,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None}}
 fn captured(c:&BackupCapture,transfer:&ArchiveTransferState)->CapturedArchiveRoster{let r=route();CapturedArchiveRoster{captured:c.applied,scopes:vec![super::super::captured_roster::CapturedArchiveScope{route:r.clone(),root:ArchiveRoot::empty(r.scope_id.clone()).unwrap(),transfer:transfer.clone(),limits:ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:8,max_leaf_bytes:8192},mode:super::super::captured_roster::CapturedArchiveMode::Idle,coverage:None,route_raw_sha256:[1;32],root_raw_sha256:[2;32],transfer_raw_sha256:[3;32],budget_raw_sha256:[4;32],policy_raw_sha256:[5;32]}]}}
 fn owner()->ArchiveTransferState{ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:ROOT_DIRECTORY_SCOPE.to_vec(),namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[9;32],key_prefix:"archive/root".into()},highwater:0,active:ArchiveActiveTransfer::Idle}}
 fn object(t:&ImmutableObjectTarget,version:&str)->ImmutableObjectRef{ImmutableObjectRef{provider:t.provider,scope_sha256:t.scope_sha256,object_key:t.object_key.clone(),version_id:version.into(),size_bytes:t.size_bytes,content_sha256:t.content_sha256}}
 fn retained(o:&ImmutableObjectRef)->FixedRetentionEvidence{FixedRetentionEvidence::from_provider_observation(o,t(12),t(200),t(300),MAX_OBJECT).unwrap()}
 #[test]fn floor_cancel_only_never_submitted_exact_pending_and_never_reuses_sequence(){
  use crate::floor_advance::{FloorAdvancePurpose,FloorAdvanceAttempt,PriorRecoveryFloor};
  let(mut capture,manifest,_)=capture();let attempt=FloorAdvanceAttempt{created:id(3),pending_sha256:[7;32]};capture.purpose=BackupPurpose::FloorAdvance(FloorAdvancePurpose{created:attempt.created,prior:PriorRecoveryFloor{floor:id(1),recorded_at:id(2),proof_sha256:[8;32],state_sha256:[9;32]},pending_sha256:attempt.pending_sha256,group_sha256:[10;32],roster_sha256:[11;32]});
  let a=actor(1);let aa=anchor(&a);let o=owner();let max=1024*1024;let(state,owner)=RootBackupTransfer::empty().begin(&o,a.clone(),&aa,t(6),capture.clone(),manifest.clone(),captured(&capture,&o),max).unwrap();
  let mut foreign=attempt.clone();foreign.pending_sha256=[99;32];assert!(state.cancel_unsubmitted(&owner,&foreign,max).is_err());
  let started=state.start(&owner,&a,&aa,t(7),1,BackupSlotKind::Manifest,t(50),id(7)).unwrap();assert!(started.cancel_unsubmitted(&owner,&attempt,max).is_err());
  let (empty,idle)=state.cancel_unsubmitted(&owner,&attempt,max).unwrap();assert!(empty.attempt.is_none());assert!(idle.active.is_idle());assert_eq!(idle.highwater,1);
  let(next,owner2)=empty.begin(&idle,a,&aa,t(8),capture.clone(),manifest,captured(&capture,&idle),max).unwrap();assert_eq!(owner2.highwater,2);assert_ne!(state.attempt.unwrap().manifest.slot.target.object_key,next.attempt.unwrap().manifest.slot.target.object_key);
 }
 #[test]fn actual_canonical_original_two_slot_backup_unknown_ack_recovery_and_no_sequence_reuse(){
  let(capture,manifest,content)=capture();let a=actor(1);let aa=anchor(&a);let b=actor(2);let bb=anchor(&b);let max=1024*1024;
  let owner=owner();let empty=RootBackupTransfer::empty();let(state,owner)=empty.begin(&owner,a.clone(),&aa,t(6),capture.clone(),manifest.clone(),captured(&capture,&owner),max).unwrap();
  assert_eq!(owner.active.backup_sequence(),Some(1));assert_eq!(owner.highwater,1);assert!(owner.next_key(SlotKind::Receipt).is_err());assert!(empty.require_owner(&owner).is_err());
  let attempt=state.attempt.as_ref().unwrap();assert_eq!(attempt.canonical_manifest,manifest);let m=object(attempt.manifest.target(),"exact-v1");let d=object(attempt.content.target(),"exact-v2");
  assert!(state.start(&owner,&a,&aa,t(7),1,BackupSlotKind::Content,t(50),id(7)).is_err());assert!(state.begin(&owner,a.clone(),&aa,t(7),capture.clone(),manifest.clone(),captured(&capture,&owner),max).is_err());
  assert!(state.start(&owner,&a,&aa,t(7),1,BackupSlotKind::Manifest,t(7),id(7)).is_err());let state=state.start(&owner,&a,&aa,t(7),1,BackupSlotKind::Manifest,t(50),id(7)).unwrap();assert_eq!(state.attempt.as_ref().unwrap().manifest.started_deadline,Some(t(50)));
  assert!(state.start(&owner,&a,&aa,t(7),1,BackupSlotKind::Manifest,t(50),id(7)).is_err());assert!(state.confirm(&owner,&a,&aa,t(12),1,BackupSlotKind::Manifest,&m,sha(&manifest),retained(&m),id(8)).is_err());
  let state=state.claim(&owner,b.clone(),&bb,t(11),1).unwrap();assert!(state.start(&owner,&b,&bb,t(11),1,BackupSlotKind::Manifest,t(50),id(11)).is_err());
  let provider=ProviderIdentity{certificate_sha256:[11;32],enrollment_revision:3,enrollment_sha256:[12;32],process_sha256:[13;32]};
  let claim_id=provider_claim_id(&owner,1,BackupSlotKind::Manifest,id(7),&provider).unwrap();
  let claim=ProviderAdmission{start_log:id(7),admitted_log:id(11),provider:provider.clone(),claim_id};
  assert!(state.acknowledge(&owner,&a,1,BackupSlotKind::Manifest,&claim,m.clone(),id(12)).is_err());
  assert!(state.admit_provider(&owner,&b,&bb,t(50),1,BackupSlotKind::Manifest,id(7),provider.clone(),claim_id,id(11)).is_err());let state=state.admit_provider(&owner,&b,&bb,t(11),1,BackupSlotKind::Manifest,id(7),provider.clone(),claim_id,id(11)).unwrap();
  assert!(state.admit_provider(&owner,&b,&bb,t(11),1,BackupSlotKind::Manifest,id(7),provider.clone(),claim_id,id(12)).is_err());
  assert!(state.require_applied(10,id(10)).is_err());assert!(state.require_applied(11,id(11)).is_ok());
  let mut wrong_boundary=id(11);wrong_boundary.node_id+=1;assert!(state.require_applied(11,wrong_boundary).is_err());
  assert_eq!(RootBackupTransfer::decode(&state.encode(11).unwrap()).unwrap(),(11,state.clone()));

  assert!(state.acknowledge(&owner,&b,1,BackupSlotKind::Manifest,&claim,m.clone(),id(12)).is_err());
  let state=state.acknowledge(&owner,&a,1,BackupSlotKind::Manifest,&claim,m.clone(),id(12)).unwrap();
  let replay=state.acknowledge(&owner,&a,1,BackupSlotKind::Manifest,&claim,m.clone(),id(13)).unwrap();assert_eq!(replay,state);assert_eq!(replay.attempt.as_ref().unwrap().manifest.acknowledged_at,Some(id(12)));
  assert!(state.require_applied(11,id(11)).is_err());assert!(state.require_applied(12,id(12)).is_ok());

  assert!(state.acknowledge(&owner,&a,1,BackupSlotKind::Manifest,&claim,object(state.attempt.as_ref().unwrap().manifest.target(),"wrong-version"),id(13)).is_err());
  let state=state.confirm(&owner,&b,&bb,t(12),1,BackupSlotKind::Manifest,&m,sha(&manifest),retained(&m),id(13)).unwrap();
  let state=state.start(&owner,&b,&bb,t(12),1,BackupSlotKind::Content,t(50),id(14)).unwrap();
  let claim_id=provider_claim_id(&owner,1,BackupSlotKind::Content,id(14),&provider).unwrap();
  let claim=ProviderAdmission{start_log:id(14),admitted_log:id(15),provider:provider.clone(),claim_id};
  let state=state.admit_provider(&owner,&b,&bb,t(12),1,BackupSlotKind::Content,id(14),provider,claim_id,id(15)).unwrap();
  let state=state.acknowledge(&owner,&b,1,BackupSlotKind::Content,&claim,d.clone(),id(16)).unwrap();
  let state=state.confirm(&owner,&b,&bb,t(12),1,BackupSlotKind::Content,&d,sha(&content),retained(&d),id(17)).unwrap();
  let proof=VerifiedBackupCoverage::verify(&manifest,b"cluster",b"group",m.clone(),retained(&m),&manifest,d.clone(),retained(&d),content.as_slice(),t(200),t(12),limits(),32768,8).unwrap();
  let(complete,idle)=state.finish(&owner,&b,&bb,t(12),1,&manifest,proof.clone(),id(18),limits(),b"group",max).unwrap();assert!(idle.active.is_idle());assert_eq!(idle.highwater,1);assert!(complete.attempt.is_none());assert_eq!(&complete.completed.as_ref().unwrap().proof,&proof);
  assert_eq!(RootBackupTransfer::decode(&complete.encode(18).unwrap()).unwrap(),(18,complete.clone()));assert_eq!(ArchiveTransferState::decode(&idle.encode(18,max).unwrap(),max).unwrap(),(18,idle.clone()));
  // Known completed but unpromoted maintenance is kept by exact old
  // immutable refs in the sole bounded abandoned slot; never overwritten.
  use crate::floor_advance::{FloorAdvancePurpose,FloorAdvanceAttempt,PriorRecoveryFloor};
  let purpose=FloorAdvancePurpose{created:id(3),prior:PriorRecoveryFloor{floor:id(1),recorded_at:id(2),proof_sha256:[8;32],state_sha256:[9;32]},pending_sha256:[7;32],group_sha256:[10;32],roster_sha256:[11;32]};
  let attempt=FloorAdvanceAttempt{created:purpose.created,pending_sha256:purpose.pending_sha256};
  let mut maintenance=complete.clone();maintenance.completed.as_mut().unwrap().purpose=BackupPurpose::FloorAdvance(purpose.clone());let abandoned=maintenance.cancel_completed(&idle,&attempt,id(19)).unwrap();
  assert!(abandoned.completed.is_none());assert_eq!(abandoned.abandoned.as_ref().unwrap().proof,proof);assert_eq!(abandoned.abandoned.as_ref().unwrap().purpose,purpose);assert_eq!(RootBackupTransfer::decode(&abandoned.encode(19).unwrap()).unwrap().1,abandoned);
  assert!(abandoned.cancel_completed(&idle,&attempt,id(20)).is_err());
  let mut new_manifest=SnapshotManifest::decode(&manifest,limits()).unwrap();new_manifest.last_applied=Some(id(21));let new_manifest=new_manifest.encode(limits()).unwrap();
  let purpose2=FloorAdvancePurpose{created:id(20),pending_sha256:[12;32],..purpose};let next_capture=BackupCapture::from_manifest(BackupPurpose::FloorAdvance(purpose2.clone()),&new_manifest,sha(&content),t(200),limits(),b"cluster",b"group").unwrap();
  let(next,owner2)=abandoned.begin(&idle,b.clone(),&bb,t(13),next_capture.clone(),new_manifest.clone(),captured(&next_capture,&idle),max).unwrap();assert_eq!(next.abandoned,abandoned.abandoned);assert_eq!(owner2.highwater,2);
  let a2=next.attempt.as_ref().unwrap();let m2=object(a2.manifest.target(),"other-manifest-v2");let d2=object(a2.content.target(),"other-content-v2");let p2=VerifiedBackupCoverage::verify(&new_manifest,b"cluster",b"group",m2.clone(),retained(&m2),&new_manifest,d2.clone(),retained(&d2),content.as_slice(),t(200),t(12),limits(),32768,8).unwrap();
  let owner2=owner2.complete_root_backup(2,max).unwrap();let next_complete=RootBackupTransfer{attempt:None,completed:Some(CompletedRootBackup{purpose:BackupPurpose::FloorAdvance(purpose2.clone()),sequence:2,completed_at:id(22),captured_archive:a2.captured_archive.clone(),proof:p2}),abandoned:abandoned.abandoned.clone()};
  assert!(next_complete.require_owner(&owner2).is_ok());assert!(next_complete.cancel_completed(&owner2,&FloorAdvanceAttempt{created:purpose2.created,pending_sha256:purpose2.pending_sha256},id(23)).is_err());assert_eq!(next_complete.abandoned,abandoned.abandoned);
  let(next,owner)=complete.begin(&idle,b.clone(),&bb,t(13),capture.clone(),manifest.clone(),captured(&capture,&idle),max).unwrap();assert_eq!(owner.highwater,2);assert_ne!(next.attempt.as_ref().unwrap().manifest.target().object_key,m.object_key);assert_eq!(next.completed,complete.completed);
 }
 #[test]fn root_backup_action_outer_codec_and_scope_is_exact(){
  let(c,manifest,_)=capture();let action=super::super::control::ArchiveAction::RootBackup(RootBackupAction::Begin{purpose:BackupPurpose::InitialRoot,manifest,content_sha256:c.content_sha256,required_through:c.required_through});
  let command=TypedCommand::ArchiveControl(super::super::control::ArchiveControlCommand::new(route(),1,t(6),[1;32],[2;32],&actor(1),&action,ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:8,max_leaf_bytes:8192}).unwrap());
  let encoded=command.encode_payload(32768).unwrap();assert_eq!(TypedCommand::decode_payload(&encoded,command.required_features(),1,32768).unwrap(),command);
  let mut wrong=route();wrong.scope_id=b"foreign".to_vec();assert!(super::super::control::ArchiveControlCommand::new(wrong,1,t(6),[1;32],[2;32],&actor(1),&action,ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:8,max_leaf_bytes:8192}).is_err());
 }
}
