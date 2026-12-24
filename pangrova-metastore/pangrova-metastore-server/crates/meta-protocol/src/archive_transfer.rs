//! Original durable archive transfer state. At most one active transfer per
//! scope; highwater never reuses one-shot object keys. START/ACK/VERIFY are
//! separate durable stages, and unknown outcome remains held. Exact current
//! actor is the existing selected execution AnchorState, not a caller boolean.
use super::*;
use super::safety::FixedRetentionEvidence;
use crate::{command_model::{text,read_text},immutable_root_ref::{ImmutableObjectTarget,ObjectProvider,require_object_key},state_model::AnchorState};
const MAX_TRANSFER_PAYLOAD:usize=64*1024;
const NAMESPACE_DOMAIN:&[u8]=b"PANGROVA-META-ARCHIVE-OBJECT-KEY-V1\0";

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchiveActor{pub execution_id:String,pub owner_id:String,pub owner_incarnation:String,pub fencing_token:i64}
impl ArchiveActor{
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{for s in [&self.execution_id,&self.owner_id,&self.owner_incarnation]{text(s)?;if s.contains('\0'){return Err(CodecError::Bounds)}framed(p,s.as_bytes())?;}if self.fencing_token<=0{return Err(CodecError::Bounds)}p.extend(self.fencing_token.to_be_bytes());Ok(())}
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let a=Self{execution_id:read_text(r)?,owner_id:read_text(r)?,owner_incarnation:read_text(r)?,fencing_token:r.u64()? as i64};let mut p=Vec::new();a.append(&mut p)?;Ok(a)}
 /// Existing exact selected execution lease, with authenticated original actor
 /// role checked separately by the sole ingress. This has no credential power.
 pub fn require_current(&self,current:&AnchorState,clock:InstantValue)->Result<(),CodecError>{
  let mut p=Vec::new();self.append(&mut p)?;clock.validate()?;
  let a=&current.anchor;
  if a.execution_id!=self.execution_id||a.owner_id!=self.owner_id||a.owner_incarnation!=self.owner_incarnation||a.fencing_token!=self.fencing_token
   ||a.acquired_at>clock||a.expires_at<=clock||current.recovery_drain_state!=0{return Err(CodecError::Inconsistent)}Ok(())
 }
}

/// Exact original authenticated identity frozen into every START/ACK slot.
/// A new role/credential cannot impersonate an old starter. This data has no
/// authorization power until current scoped role/anchor is verified by Apply.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchiveAuthority{pub actor:ArchiveActor,pub credential_sha256:Hash,pub scoped_role_sha256:Hash}
impl ArchiveAuthority{
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.actor.append(p)?;if self.credential_sha256==[0;32]||self.scoped_role_sha256==[0;32]{return Err(CodecError::Inconsistent)}p.extend(self.credential_sha256);p.extend(self.scoped_role_sha256);Ok(())}
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{actor:ArchiveActor::read(r)?,credential_sha256:hash(r)?,scoped_role_sha256:hash(r)?};let mut check=Vec::new();v.append(&mut check)?;Ok(v)}
 pub fn require_current(&self,current:&AnchorState,clock:InstantValue)->Result<(),CodecError>{self.append(&mut Vec::new())?;self.actor.require_current(current,clock)}
}

/// Original authenticated immutable object location, provisioned by same
/// scope authority. Namespace/provider scope is not derived from user URI.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchiveNamespace{pub provider:ObjectProvider,pub scope_sha256:Hash,pub key_prefix:String}
impl ArchiveNamespace{
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{require_object_key(&self.key_prefix)?;p.push(self.provider as u8);p.extend(self.scope_sha256);framed(p,self.key_prefix.as_bytes())?;Ok(())}
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{provider:ObjectProvider::read(r)?,scope_sha256:hash(r)?,key_prefix:String::from_utf8(read_frame(r,1024)?).map_err(|_|CodecError::Utf8)?};let mut p=Vec::new();v.append(&mut p)?;Ok(v)}
 pub(super) fn key(&self,cluster:&[u8],scope:&[u8],sequence:u64,kind:SlotKind)->Result<String,CodecError>{self.owned_key(cluster,scope,sequence,match kind{SlotKind::Receipt=>"receipt",SlotKind::Index=>"index"})}
 pub(crate) fn backup_key(&self,cluster:&[u8],scope:&[u8],sequence:u64,manifest:bool)->Result<String,CodecError>{if scope!=crate::root_directory_model::ROOT_DIRECTORY_SCOPE{return Err(CodecError::Inconsistent)}self.owned_key(cluster,scope,sequence,if manifest{"backup-manifest"}else{"backup-content"})}
 fn owned_key(&self,cluster:&[u8],scope:&[u8],sequence:u64,tail:&str)->Result<String,CodecError>{
  if sequence==0{return Err(CodecError::Bounds)}opaque(cluster)?;opaque(scope)?;let mut p=Vec::new();framed(&mut p,cluster)?;framed(&mut p,scope)?;
  let mut h=Sha256::new();h.update(NAMESPACE_DOMAIN);h.update(p);let digest:Hash=h.finalize().into();
  let hex=digest.iter().map(|b|format!("{b:02x}")).collect::<String>();
  let key=format!("{}/{}/{}/{}",self.key_prefix,hex,sequence,tail);require_object_key(&key)?;Ok(key)
 }
 /// Exact original committed namespace, never inferred from an object URL.
 fn require_committed_ref(&self,cluster:&[u8],scope:&[u8],max_sequence:u64,kind:SlotKind,object:&ImmutableObjectRef,max:u64)->Result<(),CodecError>{
  object.validate(max)?;
  let mut tail=object.object_key.rsplit('/');
  if tail.next()!=Some(match kind{SlotKind::Receipt=>"receipt",SlotKind::Index=>"index"}){return Err(CodecError::Inconsistent)}
  let seq=tail.next().ok_or(CodecError::Inconsistent)?.parse::<u64>().map_err(|_|CodecError::NonCanonical)?;
  if seq==0||seq>max_sequence||object.provider!=self.provider||object.scope_sha256!=self.scope_sha256||object.object_key!=self.key(cluster,scope,seq,kind)?{return Err(CodecError::Inconsistent)}Ok(())
 }
 pub(super) fn require_index_ref(&self,cluster:&[u8],scope:&[u8],max_sequence:u64,object:&ImmutableObjectRef,max:u64)->Result<(),CodecError>{self.require_committed_ref(cluster,scope,max_sequence,SlotKind::Index,object,max)}
 pub(super) fn require_receipt_ref(&self,cluster:&[u8],scope:&[u8],max_sequence:u64,object:&ImmutableObjectRef,max:u64)->Result<(),CodecError>{self.require_committed_ref(cluster,scope,max_sequence,SlotKind::Receipt,object,max)}
 fn require_target(&self,cluster:&[u8],scope:&[u8],sequence:u64,kind:SlotKind,target:&ImmutableObjectTarget,max:u64)->Result<(),CodecError>{
  target.validate(max)?;if target.provider!=self.provider||target.scope_sha256!=self.scope_sha256||target.object_key!=self.key(cluster,scope,sequence,kind)?{return Err(CodecError::Inconsistent)}Ok(())
 }
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]pub enum SlotKind{Receipt,Index}
#[derive(Clone,Debug,Eq,PartialEq)]pub enum SlotPhase{Reserved,Started(ArchiveAuthority),Acknowledged(ArchiveAuthority,ImmutableObjectRef),Verified(ArchiveAuthority,ImmutableObjectRef,FixedRetentionEvidence)}
/// Provider actor reports the exact known immutable ACK version, verified
/// whole content and irreversible COMPLIANCE horizon for an already verified slot.
#[derive(Clone,Debug,Eq,PartialEq)]pub struct RecoveryVerifiedEvidence{pub original:ImmutableObjectRef,pub observed_sha256:Hash,pub retention:FixedRetentionEvidence}
impl RecoveryVerifiedEvidence{
 pub(crate) fn append(&self,p:&mut Vec<u8>,max:u64)->Result<(),CodecError>{self.original.append(p,max)?;if self.original.content_sha256!=self.observed_sha256{return Err(CodecError::Checksum)}p.extend(self.observed_sha256);self.retention.require(&self.original,self.retention.required_through,self.retention.observed_at,max)?;self.retention.append(p)}
 pub(crate) fn read(r:&mut Cursor<'_>,max:u64)->Result<Self,CodecError>{let v=Self{original:ImmutableObjectRef::read(r,max)?,observed_sha256:hash(r)?,retention:FixedRetentionEvidence::read(r)?};v.append(&mut Vec::new(),max)?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct TransferSlot{pub target:ImmutableObjectTarget,pub phase:SlotPhase}
impl TransferSlot{
 pub(crate) fn append(&self,p:&mut Vec<u8>,max:u64)->Result<(),CodecError>{self.target.append(p,max)?;match &self.phase{
  SlotPhase::Reserved=>p.push(0),SlotPhase::Started(a)=>{p.push(1);a.append(p)?;},
  SlotPhase::Acknowledged(a,o)=>{p.push(2);a.append(p)?;self.target.require_matches(o,max)?;o.append(p,max)?;},
  SlotPhase::Verified(a,o,retention)=>{p.push(3);a.append(p)?;self.target.require_matches(o,max)?;o.append(p,max)?;retention.require(o,retention.required_through,retention.observed_at,max)?;retention.append(p)?;}
 }Ok(())}
 pub(crate) fn read(r:&mut Cursor<'_>,max:u64)->Result<Self,CodecError>{let target=ImmutableObjectTarget::read(r,max)?;let phase=match r.u8()?{
  0=>SlotPhase::Reserved,1=>SlotPhase::Started(ArchiveAuthority::read(r)?),2=>SlotPhase::Acknowledged(ArchiveAuthority::read(r)?,ImmutableObjectRef::read(r,max)?),3=>SlotPhase::Verified(ArchiveAuthority::read(r)?,ImmutableObjectRef::read(r,max)?,FixedRetentionEvidence::read(r)?),_=>return Err(CodecError::Kind)};
  let v=Self{target,phase};let mut p=Vec::new();v.append(&mut p,max)?;Ok(v)}
 pub(crate) fn require_starter(&self,current:&ArchiveAuthority)->Result<(),CodecError>{
  let starter=match &self.phase{SlotPhase::Reserved=>return Ok(()),SlotPhase::Started(a)|SlotPhase::Acknowledged(a,_)|SlotPhase::Verified(a,_,_)=>a};
  if starter.actor.execution_id!=current.actor.execution_id||starter.actor.fencing_token>current.actor.fencing_token||(starter.actor.fencing_token==current.actor.fencing_token&&starter!=current){return Err(CodecError::Inconsistent)}Ok(())
 }
 pub(crate) fn start_exact(&mut self,actor:&ArchiveAuthority)->Result<(),CodecError>{if !matches!(self.phase,SlotPhase::Reserved){return Err(CodecError::Inconsistent)}self.phase=SlotPhase::Started(actor.clone());Ok(())}
 pub(crate) fn acknowledge_exact(&mut self,starter:&ArchiveAuthority,original:ImmutableObjectRef,max:u64)->Result<(),CodecError>{self.target.require_matches(&original,max)?;match &self.phase{SlotPhase::Started(a) if a==starter=>self.phase=SlotPhase::Acknowledged(starter.clone(),original),SlotPhase::Acknowledged(a,o)|SlotPhase::Verified(a,o,_) if a==starter&&o==&original=>(),_=>return Err(CodecError::Inconsistent)}Ok(())}
 pub(crate) fn confirm_exact(&mut self,original:&ImmutableObjectRef,observed_sha256:Hash,retention:FixedRetentionEvidence,required:InstantValue,clock:InstantValue,max:u64)->Result<(),CodecError>{self.target.require_matches(original,max)?;if observed_sha256!=original.content_sha256{return Err(CodecError::Checksum)}retention.require(original,required,clock,max)?;match &self.phase{SlotPhase::Acknowledged(a,o) if o==original=>self.phase=SlotPhase::Verified(a.clone(),o.clone(),retention),SlotPhase::Verified(_,o,prior) if o==original&&prior==&retention=>(),_=>return Err(CodecError::Inconsistent)}Ok(())}
 pub fn retention(&self)->Result<&FixedRetentionEvidence,CodecError>{match &self.phase{SlotPhase::Verified(_,_,e)=>Ok(e),_=>Err(CodecError::Inconsistent)}}
 pub(crate) fn verified(&self)->Result<&ImmutableObjectRef,CodecError>{match &self.phase{SlotPhase::Verified(_,o,_)=>Ok(o),_=>Err(CodecError::Inconsistent)}}
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct ActiveArchiveTransfer{
 pub sequence:u64,pub actor:ArchiveAuthority,pub root_commitment:Hash,pub operation_id:Vec<u8>,pub receipt_sha256:Hash,
 pub receipt:TransferSlot,pub index:Option<TransferSlot>,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum ArchiveActiveTransfer{Idle,Receipt(ActiveArchiveTransfer),RootBackup{sequence:u64}}
impl ArchiveActiveTransfer{
 pub fn is_idle(&self)->bool{matches!(self,Self::Idle)}
 pub fn receipt(&self)->Option<&ActiveArchiveTransfer>{if let Self::Receipt(v)=self{Some(v)}else{None}}
 fn receipt_mut(&mut self)->Option<&mut ActiveArchiveTransfer>{if let Self::Receipt(v)=self{Some(v)}else{None}}
 pub fn backup_sequence(&self)->Option<u64>{if let Self::RootBackup{sequence}=self{Some(*sequence)}else{None}}
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct ArchiveTransferState{
 pub cluster_incarnation:Vec<u8>,pub scope_id:Vec<u8>,pub namespace:ArchiveNamespace,pub highwater:u64,pub active:ArchiveActiveTransfer,
}
impl ArchiveTransferState{
 fn payload(&self,max:u64)->Result<Vec<u8>,CodecError>{
  opaque(&self.cluster_incarnation)?;opaque(&self.scope_id)?;let mut p=Vec::new();framed(&mut p,&self.cluster_incarnation)?;framed(&mut p,&self.scope_id)?;self.namespace.append(&mut p)?;p.extend(self.highwater.to_be_bytes());
  match &self.active{ArchiveActiveTransfer::Idle=>p.push(0),ArchiveActiveTransfer::RootBackup{sequence}=>{if *sequence==0||*sequence!=self.highwater||self.scope_id!=crate::root_directory_model::ROOT_DIRECTORY_SCOPE{return Err(CodecError::Inconsistent)}p.push(2);p.extend(sequence.to_be_bytes())},ArchiveActiveTransfer::Receipt(a)=>{
   if a.sequence==0||a.sequence!=self.highwater||a.receipt.target.content_sha256!=a.receipt_sha256{return Err(CodecError::Inconsistent)}opaque(&a.operation_id)?;
   self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,a.sequence,SlotKind::Receipt,&a.receipt.target,max)?;a.receipt.require_starter(&a.actor)?;
   p.push(1);p.extend(a.sequence.to_be_bytes());a.actor.append(&mut p)?;p.extend(a.root_commitment);framed(&mut p,&a.operation_id)?;p.extend(a.receipt_sha256);a.receipt.append(&mut p,max)?;
   match &a.index{None=>p.push(0),Some(v)=>{a.receipt.verified()?;v.require_starter(&a.actor)?;self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,a.sequence,SlotKind::Index,&v.target,max)?;p.push(1);v.append(&mut p,max)?;}}
  }}if p.len()>MAX_TRANSFER_PAYLOAD{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn required_features(&self)->u64{super::retention::FEATURE_ARCHIVE|if self.active.backup_sequence().is_some(){crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT}else{0}}
 pub fn encode(&self,revision:u64,max:u64)->Result<Vec<u8>,CodecError>{storage_model::encode(Kind::ArchiveTransferState,revision,self.required_features(),&self.payload(max)?,MAX_TRANSFER_PAYLOAD)}
 pub fn decode(bytes:&[u8],max:u64)->Result<(u64,Self),CodecError>{
  let (revision,features,p)=storage_model::decode(Kind::ArchiveTransferState,bytes,super::retention::FEATURE_ARCHIVE|crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT,MAX_TRANSFER_PAYLOAD)?;
  let mut r=Cursor::new(p);let cluster_incarnation=read_frame(&mut r,MAX_OP_ID)?;let scope_id=read_frame(&mut r,MAX_OP_ID)?;let namespace=ArchiveNamespace::read(&mut r)?;let highwater=r.u64()?;
  let active=match r.u8()?{0=>ArchiveActiveTransfer::Idle,1=>ArchiveActiveTransfer::Receipt(ActiveArchiveTransfer{sequence:r.u64()?,actor:ArchiveAuthority::read(&mut r)?,root_commitment:hash(&mut r)?,operation_id:read_frame(&mut r,MAX_OP_ID)?,receipt_sha256:hash(&mut r)?,receipt:TransferSlot::read(&mut r,max)?,index:match r.u8()?{0=>None,1=>Some(TransferSlot::read(&mut r,max)?),_=>return Err(CodecError::Kind)}}),2=>ArchiveActiveTransfer::RootBackup{sequence:r.u64()?},_=>return Err(CodecError::Kind)};
  r.finish()?;let v=Self{cluster_incarnation,scope_id,namespace,highwater,active};if features!=v.required_features(){return Err(CodecError::Feature)}if v.payload(max)?!=p{return Err(CodecError::NonCanonical)}Ok((revision,v))
 }
 pub(super) fn prior_committed_sequence(&self)->Result<u64,CodecError>{match &self.active{ArchiveActiveTransfer::Idle=>Ok(self.highwater),ArchiveActiveTransfer::Receipt(a) if a.sequence==self.highwater=>self.highwater.checked_sub(1).ok_or(CodecError::Inconsistent),ArchiveActiveTransfer::RootBackup{sequence} if *sequence==self.highwater=>self.highwater.checked_sub(1).ok_or(CodecError::Inconsistent),_=>Err(CodecError::Inconsistent)}}
 pub(crate) fn reserve_root_backup(&self,max:u64)->Result<Self,CodecError>{if self.scope_id!=crate::root_directory_model::ROOT_DIRECTORY_SCOPE||!self.active.is_idle(){return Err(CodecError::Inconsistent)}let mut n=self.checked(max)?;n.highwater=n.highwater.checked_add(1).ok_or(CodecError::Bounds)?;n.active=ArchiveActiveTransfer::RootBackup{sequence:n.highwater};n.checked(max)}
 /// Original next reservation preview only: no physical write permission.
 pub fn require_next_root_backup_target(&self,sequence:u64,kind:super::root_backup::BackupSlotKind,target:&ImmutableObjectTarget,max_archive_object:u64)->Result<(),CodecError>{
  let next=self.reserve_root_backup(max_archive_object)?;
  target.validate(i64::MAX as u64)?;
  if next.highwater!=sequence||target.provider!=self.namespace.provider||target.scope_sha256!=self.namespace.scope_sha256||target.object_key!=self.namespace.backup_key(&self.cluster_incarnation,&self.scope_id,sequence,kind==super::root_backup::BackupSlotKind::Manifest)?{return Err(CodecError::Inconsistent)}Ok(())
 }
 pub(crate) fn complete_root_backup(&self,sequence:u64,max:u64)->Result<Self,CodecError>{if self.active.backup_sequence()!=Some(sequence){return Err(CodecError::Inconsistent)}let mut n=self.checked(max)?;n.active=ArchiveActiveTransfer::Idle;n.checked(max)}
 pub fn next_key(&self,kind:SlotKind)->Result<String,CodecError>{let sequence=match kind{SlotKind::Receipt=>{if !self.active.is_idle(){return Err(CodecError::Inconsistent)}self.highwater.checked_add(1).ok_or(CodecError::Bounds)?},SlotKind::Index=>self.active.receipt().ok_or(CodecError::Inconsistent)?.sequence};self.namespace.key(&self.cluster_incarnation,&self.scope_id,sequence,kind)}
 fn checked(&self,max:u64)->Result<Self,CodecError>{self.payload(max)?;Ok(self.clone())}
 fn current_active(&self,actor:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue)->Result<&ActiveArchiveTransfer,CodecError>{actor.require_current(anchor,clock)?;let a=self.active.receipt().ok_or(CodecError::Inconsistent)?;if &a.actor!=actor{return Err(CodecError::Inconsistent)}Ok(a)}
 fn slot_mut(active:&mut ActiveArchiveTransfer,kind:SlotKind)->Result<&mut TransferSlot,CodecError>{match kind{SlotKind::Receipt=>Ok(&mut active.receipt),SlotKind::Index=>active.index.as_mut().ok_or(CodecError::Inconsistent)}}
 pub fn begin(&self,actor:ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,root:&ArchiveRoot,hot_receipt:&[u8],target:ImmutableObjectTarget,limits:ArchiveLimits)->Result<Self,CodecError>{
  actor.require_current(anchor,clock)?;let mut next=self.checked(limits.max_object_bytes)?;if !next.active.is_idle()||root.scope_id!=self.scope_id{return Err(CodecError::Inconsistent)}
  let receipt=decode_operation_receipt(hot_receipt,limits.max_receipt_payload,limits.max_roster_anchors)?;
  operation_receipt_storage_bytes(&self.scope_id,&receipt,limits.max_receipt_payload)?;
  if target.size_bytes!=i64::try_from(hot_receipt.len()).map_err(|_|CodecError::Bounds)?||target.content_sha256!=sha(hot_receipt){return Err(CodecError::Checksum)}
  let sequence=self.highwater.checked_add(1).ok_or(CodecError::Bounds)?;self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,sequence,SlotKind::Receipt,&target,limits.max_object_bytes)?;
  next.highwater=sequence;next.active=ArchiveActiveTransfer::Receipt(ActiveArchiveTransfer{sequence,actor,root_commitment:root.commitment(limits)?,operation_id:receipt.operation_id()?.to_vec(),receipt_sha256:sha(hot_receipt),receipt:TransferSlot{target,phase:SlotPhase::Reserved},index:None});next.checked(limits.max_object_bytes)
 }
 /// Recovery only of same original execution anchor and strictly newer fence.
 /// Never changes an already STARTED slot back to RESERVED.
 pub fn claim_recovery(&self,actor:ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,max:u64)->Result<Self,CodecError>{
  actor.require_current(anchor,clock)?;let mut n=self.checked(max)?;let a=n.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
  if actor.actor.execution_id!=a.actor.actor.execution_id||actor.actor.fencing_token<=a.actor.actor.fencing_token{return Err(CodecError::Inconsistent)}a.actor=actor;n.checked(max)
 }
 /// Explicit custody handoff to the newly qualified scoped role, with
 /// the same exact higher-fence actor and certificate. Actual Apply must
 /// independently authorize the original root maintenance holder, the
 /// current scoped role, and the new whole-voter recovery floor.
 pub fn handoff_recovery_role(&self,maintenance:&ArchiveAuthority,scoped:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,max:u64)->Result<Self,CodecError>{
  maintenance.require_current(anchor,clock)?;scoped.require_current(anchor,clock)?;
  if maintenance.actor!=scoped.actor||maintenance.credential_sha256!=scoped.credential_sha256||maintenance.scoped_role_sha256==scoped.scoped_role_sha256{return Err(CodecError::Inconsistent)}
  let mut out=self.checked(max)?;let a=out.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
  if a.actor!=*maintenance||[Some(&a.receipt),a.index.as_ref()].into_iter().flatten().any(|s|matches!(s.phase,SlotPhase::Started(_))){return Err(CodecError::Inconsistent)}
  a.actor=scoped.clone();out.checked(max)
 }
 /// New authority may rebind only a held sequence whose exact original
 /// provider outcomes are all known (or not STARTED). A VERIFIED slot must
 /// be rechecked against the new horizon; original ACK/starter never changes.
 pub fn rebind_recovery(&self,actor:&ArchiveAuthority,prior_actor:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,minimum_observed_at:InstantValue,seq:u64,root:&ArchiveRoot,hot_receipt:&[u8],required:InstantValue,receipt:Option<&RecoveryVerifiedEvidence>,index:Option<&RecoveryVerifiedEvidence>,limits:ArchiveLimits)->Result<Self,CodecError>{
  let active=self.current_active(actor,anchor,clock)?;minimum_observed_at.validate()?;if minimum_observed_at>clock{return Err(CodecError::Inconsistent)}
  if active.sequence!=seq||active.actor.actor.execution_id!=prior_actor.actor.execution_id||active.actor.actor.fencing_token<=prior_actor.actor.fencing_token||active.root_commitment!=root.commitment(limits)?||active.receipt_sha256!=sha(hot_receipt){return Err(CodecError::Inconsistent)}
  let original=decode_operation_receipt(hot_receipt,limits.max_receipt_payload,limits.max_roster_anchors)?;
  if original.operation_id()?!=active.operation_id||active.receipt.target.content_sha256!=sha(hot_receipt)||active.receipt.target.size_bytes!=i64::try_from(hot_receipt.len()).map_err(|_|CodecError::Bounds)?{return Err(CodecError::Inconsistent)}
  operation_receipt_storage_bytes(&self.scope_id,&original,limits.max_receipt_payload)?;
  fn known(slot:&mut TransferSlot,evidence:Option<&RecoveryVerifiedEvidence>,required:InstantValue,clock:InstantValue,minimum_observed_at:InstantValue,max:u64)->Result<(),CodecError>{
   match &mut slot.phase{
    SlotPhase::Reserved|SlotPhase::Acknowledged(_,_) if evidence.is_none()=>Ok(()),
    SlotPhase::Verified(_,o,e)=>{let observed=evidence.ok_or(CodecError::Inconsistent)?;if &observed.original!=o||observed.observed_sha256!=o.content_sha256{return Err(CodecError::Inconsistent)}observed.retention.require(o,required,clock,max)?;if observed.retention.observed_at<=e.observed_at||observed.retention.observed_at<minimum_observed_at||observed.retention.retained_through<e.retained_through{return Err(CodecError::Inconsistent)}*e=observed.retention.clone();Ok(())},
    _=>Err(CodecError::Inconsistent),
   }
  }
  let mut next=self.checked(limits.max_object_bytes)?;let a=next.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
  known(&mut a.receipt,receipt,required,clock,minimum_observed_at,limits.max_object_bytes)?;
  match &mut a.index{Some(slot)=>known(slot,index,required,clock,minimum_observed_at,limits.max_object_bytes)?,None if index.is_none()=>(),None=>return Err(CodecError::Inconsistent)}
  next.checked(limits.max_object_bytes)
 }
 /// Retention-only commitment rebind AFTER the exact original known-custody
 /// recovery transition. The immutable physical tree and every slot/ACK
 /// stay unchanged; caller must bind actual completed all-voter floor proof.
 pub fn rebind_retention_root(&self,sequence:u64,old:&ArchiveRoot,minimum:InstantValue,limits:ArchiveLimits)->Result<(Self,ArchiveRoot),CodecError>{
  let mut next=self.checked(limits.max_object_bytes)?;let active=next.active.receipt_mut().ok_or(CodecError::Inconsistent)?;
  if active.sequence!=sequence||active.root_commitment!=old.commitment(limits)?||old.scope_id!=self.scope_id||old.count==0||old.min_retained_through.is_none_or(|v|minimum<v)||[Some(&active.receipt),active.index.as_ref()].into_iter().flatten().any(|s|matches!(s.phase,SlotPhase::Started(_))){return Err(CodecError::Inconsistent)}
  let mut root=old.clone();root.min_retained_through=Some(minimum);active.root_commitment=root.commitment(limits)?;Ok((next.checked(limits.max_object_bytes)?,root))
 }
 pub fn start(&self,actor:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,kind:SlotKind,max:u64)->Result<Self,CodecError>{
  self.current_active(actor,anchor,clock)?;let mut n=self.checked(max)?;let slot=Self::slot_mut(n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,kind)?;
  slot.start_exact(actor)?;n.checked(max)
 }
 /// Original exact ACK only. The actual authenticated original starter can
 /// preserve a late one-shot provider ACK even after its lease expired/rebound.
 /// No inferred HEAD, caller-supplied new identity or repeat PUT is allowed.
 pub fn acknowledge(&self,starter:&ArchiveAuthority,kind:SlotKind,original:ImmutableObjectRef,max:u64)->Result<Self,CodecError>{
  let mut n=self.checked(max)?;let slot=Self::slot_mut(n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,kind)?;slot.acknowledge_exact(starter,original,max)?;n.checked(max)
 }
 pub fn confirm(&self,actor:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,kind:SlotKind,original:&ImmutableObjectRef,observed_sha256:Hash,retention:FixedRetentionEvidence,required_through:InstantValue,max:u64)->Result<Self,CodecError>{
  self.current_active(actor,anchor,clock)?;let mut n=self.checked(max)?;let slot=Self::slot_mut(n.active.receipt_mut().ok_or(CodecError::Inconsistent)?,kind)?;slot.confirm_exact(original,observed_sha256,retention,required_through,clock,max)?;n.checked(max)
 }
 pub fn reserve_index(&self,actor:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,root:&ArchiveRoot,path:&super::index_pages::OriginalPath,leaf:&ArchiveLeaf,target:ImmutableObjectTarget,limits:ArchiveLimits)->Result<Self,CodecError>{
  let a=self.current_active(actor,anchor,clock)?;if a.index.is_some()||a.root_commitment!=root.commitment(limits)?||leaf.scope_id!=self.scope_id||leaf.operation_id!=a.operation_id||leaf.receipt_sha256!=a.receipt_sha256||leaf.object!=*a.receipt.verified()?||leaf.offset!=0||leaf.length!=leaf.object.size_bytes as u64{return Err(CodecError::Inconsistent)}
  path.require_original_namespace(self,limits)?;let page=super::index_pages::prepare_page(root,path,leaf,limits)?;self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,a.sequence,SlotKind::Index,&target,limits.max_object_bytes)?;
  if target.size_bytes!=i64::try_from(page.len()).map_err(|_|CodecError::Bounds)?||target.content_sha256!=sha(&page){return Err(CodecError::Checksum)}
  let mut n=self.checked(limits.max_object_bytes)?;n.active.receipt_mut().ok_or(CodecError::Inconsistent)?.index=Some(TransferSlot{target,phase:SlotPhase::Reserved});n.checked(limits.max_object_bytes)
 }
 /// Prepare cleared state ONLY for the same atomic terminal root/counter/hot
 /// receipt batch. The caller must publish this together, never separately.
 pub fn finish_verified(&self,actor:&ArchiveAuthority,anchor:&AnchorState,clock:InstantValue,root:&ArchiveRoot,leaf:&ArchiveLeaf,index:&ImmutableObjectRef,limits:ArchiveLimits)->Result<Self,CodecError>{
  let a=self.current_active(actor,anchor,clock)?;if a.root_commitment!=root.commitment(limits)?||leaf.scope_id!=self.scope_id||leaf.operation_id!=a.operation_id||leaf.receipt_sha256!=a.receipt_sha256||leaf.object!=*a.receipt.verified()?||leaf.offset!=0||leaf.length!=leaf.object.size_bytes as u64||a.index.as_ref().ok_or(CodecError::Inconsistent)?.verified()?!=index{return Err(CodecError::Inconsistent)}
  let mut n=self.checked(limits.max_object_bytes)?;n.active=ArchiveActiveTransfer::Idle;n.checked(limits.max_object_bytes)
 }
}

#[cfg(test)]
mod tests{
 use super::*;
 use crate::{command_model::AnchorReceipt};
 use super::super::index_pages::{read_path,prepare_page};
 use crate::immutable_index_pages::{OriginalIndexReader,PathReadLimits,MAX_PAGE_BYTES};
 fn time(epoch_second:i64)->InstantValue{InstantValue{epoch_second,nano:0}}
 fn limits()->ArchiveLimits{ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:16,max_leaf_bytes:8192}}
 fn actor(n:i64)->ArchiveAuthority{ArchiveAuthority{actor:ArchiveActor{execution_id:"archive-owner".into(),owner_id:format!("owner-{n}"),owner_incarnation:format!("inc-{n}"),fencing_token:n},credential_sha256:[7;32],scoped_role_sha256:[8;32]}}
 fn anchor(actor:&ArchiveAuthority,expiry:i64)->AnchorState{AnchorState{anchor:AnchorReceipt{execution_id:actor.actor.execution_id.clone(),owner_id:actor.actor.owner_id.clone(),owner_incarnation:actor.actor.owner_incarnation.clone(),fencing_token:actor.actor.fencing_token,acquired_at:time(1),expires_at:time(expiry)},version:actor.actor.fencing_token,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None}}
 fn target(state:&ArchiveTransferState,kind:SlotKind,bytes:&[u8])->ImmutableObjectTarget{ImmutableObjectTarget{provider:state.namespace.provider,scope_sha256:state.namespace.scope_sha256,object_key:state.next_key(kind).unwrap(),size_bytes:bytes.len() as i64,content_sha256:sha(bytes)}}
 fn ack(v:&ImmutableObjectTarget,version:&str)->ImmutableObjectRef{ImmutableObjectRef{provider:v.provider,scope_sha256:v.scope_sha256,object_key:v.object_key.clone(),version_id:version.into(),size_bytes:v.size_bytes,content_sha256:v.content_sha256}}
 fn retained(object:&ImmutableObjectRef,observed:i64)->FixedRetentionEvidence{FixedRetentionEvidence::from_provider_observation(object,time(observed),time(200),time(300),limits().max_object_bytes).unwrap()}
 fn initial()->(ArchiveTransferState,ArchiveRoot,Vec<u8>){
  let scope=crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec();let state=ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:scope.clone(),namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[1;32],key_prefix:"archive/qualified".into()},highwater:0,active:ArchiveActiveTransfer::Idle};
  let root=ArchiveRoot::empty(scope).unwrap();let raw=crate::execution_owner_model::fixture_bulk_capacity(b"op".to_vec(),[3;32],8,time(100)).encode(32768).unwrap();(state,root,raw)
 }
 struct Empty;impl OriginalIndexReader for Empty{fn read_original(&mut self,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{panic!("explicit empty archive")}}
 #[test]fn exact_original_start_late_ack_recovery_and_index_finish(){
  let (state,root,raw)=initial();let a=actor(1);let aa=anchor(&a,10);let b=actor(2);let bb=anchor(&b,1000);let chunk_target=target(&state,SlotKind::Receipt,&raw);
  let state=state.begin(a.clone(),&aa,time(2),&root,&raw,chunk_target.clone(),limits()).unwrap();let state=state.start(&a,&aa,time(3),SlotKind::Receipt,limits().max_object_bytes).unwrap();
  assert!(state.start(&a,&aa,time(4),SlotKind::Receipt,limits().max_object_bytes).is_err());assert!(state.confirm(&a,&aa,time(4),SlotKind::Receipt,&ack(&chunk_target,"v1"),sha(&raw),retained(&ack(&chunk_target,"v1"),4),time(200),limits().max_object_bytes).is_err());
  let state=state.claim_recovery(b.clone(),&bb,time(11),limits().max_object_bytes).unwrap();assert!(state.start(&b,&bb,time(11),SlotKind::Receipt,limits().max_object_bytes).is_err());
  let chunk=ack(&chunk_target,"v1");assert!(state.acknowledge(&b,SlotKind::Receipt,chunk.clone(),limits().max_object_bytes).is_err());
  let mut transplant=a.clone();transplant.credential_sha256=[9;32];assert!(state.acknowledge(&transplant,SlotKind::Receipt,chunk.clone(),limits().max_object_bytes).is_err());let state=state.acknowledge(&a,SlotKind::Receipt,chunk.clone(),limits().max_object_bytes).unwrap();assert!(state.acknowledge(&a,SlotKind::Receipt,ack(&chunk_target,"v2"),limits().max_object_bytes).is_err());
  assert!(state.confirm(&a,&aa,time(12),SlotKind::Receipt,&chunk,sha(&raw),retained(&chunk,12),time(200),limits().max_object_bytes).is_err());
  let state=state.confirm(&b,&bb,time(12),SlotKind::Receipt,&chunk,sha(&raw),retained(&chunk,12),time(200),limits().max_object_bytes).unwrap();
  let leaf=ArchiveLeaf{scope_id:crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),operation_id:b"op".to_vec(),kind:ReceiptKind::ExecutionOwner,intent_sha256:[3;32],absolute_deadline:time(100),applied_revision:8,object:chunk,offset:0,length:raw.len() as u64,receipt_sha256:sha(&raw)};
  let path=read_path(&root,&state,crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"op",&mut Empty,limits(),PathReadLimits{max_page_reads:1,max_total_bytes:MAX_PAGE_BYTES as u64}).unwrap();let page=prepare_page(&root,&path,&leaf,limits()).unwrap();let page_target=target(&state,SlotKind::Index,&page);let page_object=ack(&page_target,"index-v1");
  assert!(state.finish_verified(&b,&bb,time(12),&root,&leaf,&page_object,limits()).is_err());
  let state=state.reserve_index(&b,&bb,time(12),&root,&path,&leaf,page_target,limits()).unwrap();let state=state.start(&b,&bb,time(13),SlotKind::Index,limits().max_object_bytes).unwrap();let state=state.acknowledge(&b,SlotKind::Index,page_object.clone(),limits().max_object_bytes).unwrap();
  let state=state.confirm(&b,&bb,time(14),SlotKind::Index,&page_object,sha(&page),retained(&page_object,14),time(200),limits().max_object_bytes).unwrap();let encoded=state.encode(14,limits().max_object_bytes).unwrap();assert_eq!(ArchiveTransferState::decode(&encoded,limits().max_object_bytes).unwrap(),(14,state.clone()));
  let finished=state.finish_verified(&b,&bb,time(14),&root,&leaf,&page_object,limits()).unwrap();assert!(finished.active.is_idle());assert_eq!(finished.highwater,1);assert_ne!(finished.next_key(SlotKind::Receipt).unwrap(),chunk_target.object_key);
 }
 #[test]fn captured_recovery_custody_never_infers_unknown_start(){
  use super::super::{captured_roster::{CapturedArchiveScope,CapturedArchiveMode},index_pages::OriginalReadUse};
  let(state,root,raw)=initial();let a=actor(1);let aa=anchor(&a,1000);
  let target=target(&state,SlotKind::Receipt,&raw);let object=ack(&target,"exact-v1");
  let reserved=state.begin(a.clone(),&aa,time(2),&root,&raw,target,limits()).unwrap();
  let capture=|transfer:ArchiveTransferState|CapturedArchiveScope{route:crate::command_model::MetaScopeRoute{cluster_incarnation:transfer.cluster_incarnation.clone(),group_id:b"group".to_vec(),scope_id:transfer.scope_id.clone(),owner_epoch:1,directory_revision:1,authority_epoch:1},root:root.clone(),transfer,limits:limits(),mode:CapturedArchiveMode::KnownReceiptCustody,coverage:None,route_raw_sha256:[1;32],root_raw_sha256:[2;32],transfer_raw_sha256:[3;32],budget_raw_sha256:[4;32],policy_raw_sha256:[5;32]};
  assert!(capture(reserved.clone()).known_custody_objects().unwrap().is_empty());
  let started=reserved.start(&a,&aa,time(3),SlotKind::Receipt,limits().max_object_bytes).unwrap();assert!(capture(started.clone()).known_custody_objects().is_err());
  let acked=started.acknowledge(&a,SlotKind::Receipt,object.clone(),limits().max_object_bytes).unwrap();let selected=capture(acked.clone());
  assert_eq!(selected.known_custody_objects().unwrap(),vec![(SlotKind::Receipt,object.clone())]);
  let proof=retained(&object,4);assert_eq!(selected.verify_custody_readback(1,SlotKind::Receipt,&object,&raw,&proof,time(200),time(4)).unwrap(),time(300));
  assert!(selected.verify_custody_readback(1,SlotKind::Receipt,&object,&raw[..raw.len()-1],&proof,time(200),time(4)).is_err());
  assert!(selected.verify_custody_readback(1,SlotKind::Receipt,&object,&raw,&proof,time(301),time(4)).is_err());
  assert!(selected.require_custody_target(2,SlotKind::Receipt,&object,OriginalReadUse::FixedRetention).is_err());
  let mut foreign=object.clone();foreign.version_id="other".into();assert!(selected.require_custody_target(1,SlotKind::Receipt,&foreign,OriginalReadUse::FixedRetention).is_err());
  let confirmed=acked.confirm(&a,&aa,time(5),SlotKind::Receipt,&object,sha(&raw),retained(&object,5),time(200),limits().max_object_bytes).unwrap();assert!(capture(confirmed).verify_custody_readback(1,SlotKind::Receipt,&object,&raw,&proof,time(200),time(5)).is_err());
 }
 #[test]fn explicit_recovery_requires_original_ack_current_higher_fence_and_fresh_exact_retention(){
  let(state,root,raw)=initial();let a=actor(1);let aa=anchor(&a,10);let b=actor(2);let bb=anchor(&b,1000);
  let target=target(&state,SlotKind::Receipt,&raw);let chunk=ack(&target,"v1");
  let state=state.begin(a.clone(),&aa,time(2),&root,&raw,target,limits()).unwrap();
  let state=state.start(&a,&aa,time(3),SlotKind::Receipt,limits().max_object_bytes).unwrap();
  let held=state.claim_recovery(b.clone(),&bb,time(11),limits().max_object_bytes).unwrap();let mut scoped=b.clone();scoped.scoped_role_sha256=[19;32];assert!(held.handoff_recovery_role(&b,&scoped,&bb,time(11),limits().max_object_bytes).is_err());
  let rebind=|state:&ArchiveTransferState,prior:&ArchiveAuthority,evidence:Option<&RecoveryVerifiedEvidence>|state.rebind_recovery(&b,prior,&bb,time(13),time(12),1,&root,&raw,time(220),evidence,None,limits());
  assert!(rebind(&held,&a,None).is_err());
  assert!(held.start(&b,&bb,time(12),SlotKind::Receipt,limits().max_object_bytes).is_err());
  let acknowledged=held.acknowledge(&a,SlotKind::Receipt,chunk.clone(),limits().max_object_bytes).unwrap();
  assert_eq!(rebind(&acknowledged,&a,None).unwrap(),acknowledged);
  assert!(rebind(&acknowledged,&b,None).is_err());
  assert!(acknowledged.rebind_recovery(&b,&a,&bb,time(13),time(12),2,&root,&raw,time(220),None,None,limits()).is_err());
  let verified=acknowledged.confirm(&b,&bb,time(12),SlotKind::Receipt,&chunk,sha(&raw),retained(&chunk,12),time(200),limits().max_object_bytes).unwrap();
  let stale=RecoveryVerifiedEvidence{original:chunk.clone(),observed_sha256:sha(&raw),retention:retained(&chunk,12)};
  assert!(rebind(&verified,&a,None).is_err());assert!(rebind(&verified,&a,Some(&stale)).is_err());
  let fresh=RecoveryVerifiedEvidence{retention:FixedRetentionEvidence::from_provider_observation(&chunk,time(13),time(220),time(300),limits().max_object_bytes).unwrap(),..stale.clone()};
  let mut wrong=fresh.clone();wrong.original.version_id="foreign".into();assert!(rebind(&verified,&a,Some(&wrong)).is_err());
  let rebound=rebind(&verified,&a,Some(&fresh)).unwrap();let active=rebound.active.receipt().unwrap();assert_eq!(active.actor,b);
  assert!(matches!(&active.receipt.phase,SlotPhase::Verified(starter,original,evidence) if starter==&a&&original==&chunk&&evidence==&fresh.retention));
 }
 #[test]fn unknown_started_is_not_replayed_or_reused_and_foreign_actor_rejected(){
  let (state,root,raw)=initial();let a=actor(1);let aa=anchor(&a,10);let target=target(&state,SlotKind::Receipt,&raw);let mut wrong=target.clone();wrong.object_key.push('x');assert!(state.begin(a.clone(),&aa,time(2),&root,&raw,wrong,limits()).is_err());
  let state=state.begin(a.clone(),&aa,time(2),&root,&raw,target.clone(),limits()).unwrap();let state=state.start(&a,&aa,time(3),SlotKind::Receipt,limits().max_object_bytes).unwrap();
  assert!(state.begin(a.clone(),&aa,time(4),&root,&raw,target,limits()).is_err());assert!(state.next_key(SlotKind::Receipt).is_err());
  let mut foreign=actor(2);foreign.actor.execution_id="foreign".into();let foreign_anchor=anchor(&foreign,100);assert!(state.claim_recovery(foreign,&foreign_anchor,time(11),limits().max_object_bytes).is_err());
  let raw=state.encode(4,limits().max_object_bytes).unwrap();let recovered=ArchiveTransferState::decode(&raw,limits().max_object_bytes).unwrap().1;assert_eq!(recovered,state);assert!(matches!(&recovered.active.receipt().unwrap().receipt.phase,SlotPhase::Started(_)));
 }
}
