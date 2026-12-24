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

/// Original authenticated immutable object location, provisioned by same
/// scope authority. Namespace/provider scope is not derived from user URI.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchiveNamespace{pub provider:ObjectProvider,pub scope_sha256:Hash,pub key_prefix:String}
impl ArchiveNamespace{
 fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{require_object_key(&self.key_prefix)?;p.push(self.provider as u8);p.extend(self.scope_sha256);framed(p,self.key_prefix.as_bytes())?;Ok(())}
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{provider:ObjectProvider::read(r)?,scope_sha256:hash(r)?,key_prefix:String::from_utf8(read_frame(r,1024)?).map_err(|_|CodecError::Utf8)?};let mut p=Vec::new();v.append(&mut p)?;Ok(v)}
 fn key(&self,cluster:&[u8],scope:&[u8],sequence:u64,kind:SlotKind)->Result<String,CodecError>{
  if sequence==0{return Err(CodecError::Bounds)}opaque(cluster)?;opaque(scope)?;let mut p=Vec::new();framed(&mut p,cluster)?;framed(&mut p,scope)?;
  let mut h=Sha256::new();h.update(NAMESPACE_DOMAIN);h.update(p);let digest:Hash=h.finalize().into();
  let hex=digest.iter().map(|b|format!("{b:02x}")).collect::<String>();
  let key=format!("{}/{}/{}/{}",self.key_prefix,hex,sequence,match kind{SlotKind::Receipt=>"receipt",SlotKind::Index=>"index"});require_object_key(&key)?;Ok(key)
 }
 fn require_target(&self,cluster:&[u8],scope:&[u8],sequence:u64,kind:SlotKind,target:&ImmutableObjectTarget,max:u64)->Result<(),CodecError>{
  target.validate(max)?;if target.provider!=self.provider||target.scope_sha256!=self.scope_sha256||target.object_key!=self.key(cluster,scope,sequence,kind)?{return Err(CodecError::Inconsistent)}Ok(())
 }
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]pub enum SlotKind{Receipt,Index}
#[derive(Clone,Debug,Eq,PartialEq)]pub enum SlotPhase{Reserved,Started(ArchiveActor),Acknowledged(ArchiveActor,ImmutableObjectRef),Verified(ArchiveActor,ImmutableObjectRef,FixedRetentionEvidence)}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct TransferSlot{pub target:ImmutableObjectTarget,pub phase:SlotPhase}
impl TransferSlot{
 fn append(&self,p:&mut Vec<u8>,max:u64)->Result<(),CodecError>{self.target.append(p,max)?;match &self.phase{
  SlotPhase::Reserved=>p.push(0),SlotPhase::Started(a)=>{p.push(1);a.append(p)?;},
  SlotPhase::Acknowledged(a,o)=>{p.push(2);a.append(p)?;self.target.require_matches(o,max)?;o.append(p,max)?;},
  SlotPhase::Verified(a,o,retention)=>{p.push(3);a.append(p)?;self.target.require_matches(o,max)?;o.append(p,max)?;retention.require(o,retention.required_through,retention.observed_at,max)?;retention.append(p)?;}
 }Ok(())}
 fn read(r:&mut Cursor<'_>,max:u64)->Result<Self,CodecError>{let target=ImmutableObjectTarget::read(r,max)?;let phase=match r.u8()?{
  0=>SlotPhase::Reserved,1=>SlotPhase::Started(ArchiveActor::read(r)?),2=>SlotPhase::Acknowledged(ArchiveActor::read(r)?,ImmutableObjectRef::read(r,max)?),3=>SlotPhase::Verified(ArchiveActor::read(r)?,ImmutableObjectRef::read(r,max)?,FixedRetentionEvidence::read(r)?),_=>return Err(CodecError::Kind)};
  let v=Self{target,phase};let mut p=Vec::new();v.append(&mut p,max)?;Ok(v)}
 fn require_starter(&self,current:&ArchiveActor)->Result<(),CodecError>{
  let starter=match &self.phase{SlotPhase::Reserved=>return Ok(()),SlotPhase::Started(a)|SlotPhase::Acknowledged(a,_)|SlotPhase::Verified(a,_,_)=>a};
  if starter.execution_id!=current.execution_id||starter.fencing_token>current.fencing_token||(starter.fencing_token==current.fencing_token&&starter!=current){return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn retention(&self)->Result<&FixedRetentionEvidence,CodecError>{match &self.phase{SlotPhase::Verified(_,_,e)=>Ok(e),_=>Err(CodecError::Inconsistent)}}
 fn verified(&self)->Result<&ImmutableObjectRef,CodecError>{match &self.phase{SlotPhase::Verified(_,o,_)=>Ok(o),_=>Err(CodecError::Inconsistent)}}
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct ActiveArchiveTransfer{
 pub sequence:u64,pub actor:ArchiveActor,pub root_commitment:Hash,pub operation_id:Vec<u8>,pub receipt_sha256:Hash,
 pub receipt:TransferSlot,pub index:Option<TransferSlot>,
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct ArchiveTransferState{
 pub cluster_incarnation:Vec<u8>,pub scope_id:Vec<u8>,pub namespace:ArchiveNamespace,pub highwater:u64,pub active:Option<ActiveArchiveTransfer>,
}
impl ArchiveTransferState{
 fn payload(&self,max:u64)->Result<Vec<u8>,CodecError>{
  opaque(&self.cluster_incarnation)?;opaque(&self.scope_id)?;let mut p=Vec::new();framed(&mut p,&self.cluster_incarnation)?;framed(&mut p,&self.scope_id)?;self.namespace.append(&mut p)?;p.extend(self.highwater.to_be_bytes());
  match &self.active{None=>p.push(0),Some(a)=>{
   if a.sequence==0||a.sequence!=self.highwater||a.receipt.target.content_sha256!=a.receipt_sha256{return Err(CodecError::Inconsistent)}opaque(&a.operation_id)?;
   self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,a.sequence,SlotKind::Receipt,&a.receipt.target,max)?;a.receipt.require_starter(&a.actor)?;
   p.push(1);p.extend(a.sequence.to_be_bytes());a.actor.append(&mut p)?;p.extend(a.root_commitment);framed(&mut p,&a.operation_id)?;p.extend(a.receipt_sha256);a.receipt.append(&mut p,max)?;
   match &a.index{None=>p.push(0),Some(v)=>{a.receipt.verified()?;v.require_starter(&a.actor)?;self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,a.sequence,SlotKind::Index,&v.target,max)?;p.push(1);v.append(&mut p,max)?;}}
  }}if p.len()>MAX_TRANSFER_PAYLOAD{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn encode(&self,revision:u64,max:u64)->Result<Vec<u8>,CodecError>{storage_model::encode(Kind::ArchiveTransferState,revision,super::retention::FEATURE_ARCHIVE,&self.payload(max)?,MAX_TRANSFER_PAYLOAD)}
 pub fn decode(bytes:&[u8],max:u64)->Result<(u64,Self),CodecError>{
  let (revision,features,p)=storage_model::decode(Kind::ArchiveTransferState,bytes,super::retention::FEATURE_ARCHIVE,MAX_TRANSFER_PAYLOAD)?;if features!=super::retention::FEATURE_ARCHIVE{return Err(CodecError::Feature)}
  let mut r=Cursor::new(p);let cluster_incarnation=read_frame(&mut r,MAX_OP_ID)?;let scope_id=read_frame(&mut r,MAX_OP_ID)?;let namespace=ArchiveNamespace::read(&mut r)?;let highwater=r.u64()?;
  let active=match r.u8()?{0=>None,1=>Some(ActiveArchiveTransfer{sequence:r.u64()?,actor:ArchiveActor::read(&mut r)?,root_commitment:hash(&mut r)?,operation_id:read_frame(&mut r,MAX_OP_ID)?,receipt_sha256:hash(&mut r)?,receipt:TransferSlot::read(&mut r,max)?,index:match r.u8()?{0=>None,1=>Some(TransferSlot::read(&mut r,max)?),_=>return Err(CodecError::Kind)}}),_=>return Err(CodecError::Kind)};
  r.finish()?;let v=Self{cluster_incarnation,scope_id,namespace,highwater,active};if v.payload(max)?!=p{return Err(CodecError::NonCanonical)}Ok((revision,v))
 }
 pub fn next_key(&self,kind:SlotKind)->Result<String,CodecError>{let sequence=match kind{SlotKind::Receipt=>{if self.active.is_some(){return Err(CodecError::Inconsistent)}self.highwater.checked_add(1).ok_or(CodecError::Bounds)?},SlotKind::Index=>self.active.as_ref().ok_or(CodecError::Inconsistent)?.sequence};self.namespace.key(&self.cluster_incarnation,&self.scope_id,sequence,kind)}
 fn checked(&self,max:u64)->Result<Self,CodecError>{self.payload(max)?;Ok(self.clone())}
 fn current_active(&self,actor:&ArchiveActor,anchor:&AnchorState,clock:InstantValue)->Result<&ActiveArchiveTransfer,CodecError>{actor.require_current(anchor,clock)?;let a=self.active.as_ref().ok_or(CodecError::Inconsistent)?;if &a.actor!=actor{return Err(CodecError::Inconsistent)}Ok(a)}
 fn slot_mut(active:&mut ActiveArchiveTransfer,kind:SlotKind)->Result<&mut TransferSlot,CodecError>{match kind{SlotKind::Receipt=>Ok(&mut active.receipt),SlotKind::Index=>active.index.as_mut().ok_or(CodecError::Inconsistent)}}
 pub fn begin(&self,actor:ArchiveActor,anchor:&AnchorState,clock:InstantValue,root:&ArchiveRoot,hot_receipt:&[u8],target:ImmutableObjectTarget,limits:ArchiveLimits)->Result<Self,CodecError>{
  actor.require_current(anchor,clock)?;let mut next=self.checked(limits.max_object_bytes)?;if next.active.is_some()||root.scope_id!=self.scope_id{return Err(CodecError::Inconsistent)}
  let receipt=decode_operation_receipt(hot_receipt,limits.max_receipt_payload,limits.max_roster_anchors)?;
  operation_receipt_storage_bytes(&self.scope_id,&receipt,limits.max_receipt_payload)?;
  if target.size_bytes!=i64::try_from(hot_receipt.len()).map_err(|_|CodecError::Bounds)?||target.content_sha256!=sha(hot_receipt){return Err(CodecError::Checksum)}
  let sequence=self.highwater.checked_add(1).ok_or(CodecError::Bounds)?;self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,sequence,SlotKind::Receipt,&target,limits.max_object_bytes)?;
  next.highwater=sequence;next.active=Some(ActiveArchiveTransfer{sequence,actor,root_commitment:root.commitment(limits)?,operation_id:receipt.operation_id()?.to_vec(),receipt_sha256:sha(hot_receipt),receipt:TransferSlot{target,phase:SlotPhase::Reserved},index:None});next.checked(limits.max_object_bytes)
 }
 /// Recovery only of same original execution anchor and strictly newer fence.
 /// Never changes an already STARTED slot back to RESERVED.
 pub fn claim_recovery(&self,actor:ArchiveActor,anchor:&AnchorState,clock:InstantValue,max:u64)->Result<Self,CodecError>{
  actor.require_current(anchor,clock)?;let mut n=self.checked(max)?;let a=n.active.as_mut().ok_or(CodecError::Inconsistent)?;
  if actor.execution_id!=a.actor.execution_id||actor.fencing_token<=a.actor.fencing_token{return Err(CodecError::Inconsistent)}a.actor=actor;n.checked(max)
 }
 pub fn start(&self,actor:&ArchiveActor,anchor:&AnchorState,clock:InstantValue,kind:SlotKind,max:u64)->Result<Self,CodecError>{
  self.current_active(actor,anchor,clock)?;let mut n=self.checked(max)?;let slot=Self::slot_mut(n.active.as_mut().ok_or(CodecError::Inconsistent)?,kind)?;
  if !matches!(slot.phase,SlotPhase::Reserved){return Err(CodecError::Inconsistent)}slot.phase=SlotPhase::Started(actor.clone());n.checked(max)
 }
 /// Original exact ACK only. The actual authenticated original starter can
 /// preserve a late one-shot provider ACK even after its lease expired/rebound.
 /// No inferred HEAD, caller-supplied new identity or repeat PUT is allowed.
 pub fn acknowledge(&self,starter:&ArchiveActor,kind:SlotKind,original:ImmutableObjectRef,max:u64)->Result<Self,CodecError>{
  let mut n=self.checked(max)?;let slot=Self::slot_mut(n.active.as_mut().ok_or(CodecError::Inconsistent)?,kind)?;slot.target.require_matches(&original,max)?;
  match &slot.phase{SlotPhase::Started(a) if a==starter=>slot.phase=SlotPhase::Acknowledged(starter.clone(),original),SlotPhase::Acknowledged(a,o)|SlotPhase::Verified(a,o,_) if a==starter&&o==&original=>(),_=>return Err(CodecError::Inconsistent)}n.checked(max)
 }
 pub fn confirm(&self,actor:&ArchiveActor,anchor:&AnchorState,clock:InstantValue,kind:SlotKind,original:&ImmutableObjectRef,observed_sha256:Hash,retention:FixedRetentionEvidence,required_through:InstantValue,max:u64)->Result<Self,CodecError>{
  self.current_active(actor,anchor,clock)?;let mut n=self.checked(max)?;let slot=Self::slot_mut(n.active.as_mut().ok_or(CodecError::Inconsistent)?,kind)?;slot.target.require_matches(original,max)?;
  if observed_sha256!=original.content_sha256{return Err(CodecError::Checksum)}retention.require(original,required_through,clock,max)?;
  match &slot.phase{SlotPhase::Acknowledged(a,o) if o==original=>slot.phase=SlotPhase::Verified(a.clone(),o.clone(),retention),SlotPhase::Verified(_,o,prior) if o==original&&prior==&retention=>(),_=>return Err(CodecError::Inconsistent)}n.checked(max)
 }
 pub fn reserve_index(&self,actor:&ArchiveActor,anchor:&AnchorState,clock:InstantValue,root:&ArchiveRoot,path:&super::index_pages::OriginalPath,leaf:&ArchiveLeaf,target:ImmutableObjectTarget,limits:ArchiveLimits)->Result<Self,CodecError>{
  let a=self.current_active(actor,anchor,clock)?;if a.index.is_some()||a.root_commitment!=root.commitment(limits)?||leaf.scope_id!=self.scope_id||leaf.operation_id!=a.operation_id||leaf.receipt_sha256!=a.receipt_sha256||leaf.object!=*a.receipt.verified()?||leaf.offset!=0||leaf.length!=leaf.object.size_bytes as u64{return Err(CodecError::Inconsistent)}
  let page=super::index_pages::prepare_page(root,path,leaf,limits)?;self.namespace.require_target(&self.cluster_incarnation,&self.scope_id,a.sequence,SlotKind::Index,&target,limits.max_object_bytes)?;
  if target.size_bytes!=i64::try_from(page.len()).map_err(|_|CodecError::Bounds)?||target.content_sha256!=sha(&page){return Err(CodecError::Checksum)}
  let mut n=self.checked(limits.max_object_bytes)?;n.active.as_mut().ok_or(CodecError::Inconsistent)?.index=Some(TransferSlot{target,phase:SlotPhase::Reserved});n.checked(limits.max_object_bytes)
 }
 /// Prepare cleared state ONLY for the same atomic terminal root/counter/hot
 /// receipt batch. The caller must publish this together, never separately.
 pub fn finish_verified(&self,actor:&ArchiveActor,anchor:&AnchorState,clock:InstantValue,root:&ArchiveRoot,leaf:&ArchiveLeaf,index:&ImmutableObjectRef,limits:ArchiveLimits)->Result<Self,CodecError>{
  let a=self.current_active(actor,anchor,clock)?;if a.root_commitment!=root.commitment(limits)?||leaf.scope_id!=self.scope_id||leaf.operation_id!=a.operation_id||leaf.receipt_sha256!=a.receipt_sha256||leaf.object!=*a.receipt.verified()?||leaf.offset!=0||leaf.length!=leaf.object.size_bytes as u64||a.index.as_ref().ok_or(CodecError::Inconsistent)?.verified()?!=index{return Err(CodecError::Inconsistent)}
  let mut n=self.checked(limits.max_object_bytes)?;n.active=None;n.checked(limits.max_object_bytes)
 }
}

#[cfg(test)]
mod tests{
 use super::*;
 use crate::{command_model::{AnchorReceipt,TypedResponse,RenewalRejection},state_model::PersistedRenewalReceipt};
 use super::super::index_pages::{ArchivePageReader,PathReadLimits,read_path,prepare_page,MAX_PAGE_BYTES};
 fn time(epoch_second:i64)->InstantValue{InstantValue{epoch_second,nano:0}}
 fn limits()->ArchiveLimits{ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:16,max_leaf_bytes:8192}}
 fn actor(n:i64)->ArchiveActor{ArchiveActor{execution_id:"archive-owner".into(),owner_id:format!("owner-{n}"),owner_incarnation:format!("inc-{n}"),fencing_token:n}}
 fn anchor(actor:&ArchiveActor,expiry:i64)->AnchorState{AnchorState{anchor:AnchorReceipt{execution_id:actor.execution_id.clone(),owner_id:actor.owner_id.clone(),owner_incarnation:actor.owner_incarnation.clone(),fencing_token:actor.fencing_token,acquired_at:time(1),expires_at:time(expiry)},version:actor.fencing_token,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None}}
 fn target(state:&ArchiveTransferState,kind:SlotKind,bytes:&[u8])->ImmutableObjectTarget{ImmutableObjectTarget{provider:state.namespace.provider,scope_sha256:state.namespace.scope_sha256,object_key:state.next_key(kind).unwrap(),size_bytes:bytes.len() as i64,content_sha256:sha(bytes)}}
 fn ack(v:&ImmutableObjectTarget,version:&str)->ImmutableObjectRef{ImmutableObjectRef{provider:v.provider,scope_sha256:v.scope_sha256,object_key:v.object_key.clone(),version_id:version.into(),size_bytes:v.size_bytes,content_sha256:v.content_sha256}}
 fn retained(object:&ImmutableObjectRef,observed:i64)->FixedRetentionEvidence{FixedRetentionEvidence::from_provider_observation(object,time(observed),time(200),time(300),limits().max_object_bytes).unwrap()}
 fn initial()->(ArchiveTransferState,ArchiveRoot,Vec<u8>){
  let scope=b"scope".to_vec();let state=ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:scope.clone(),namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[1;32],key_prefix:"archive/qualified".into()},highwater:0,active:None};
  let root=ArchiveRoot::empty(scope).unwrap();let raw=OperationReceipt::Renewal(PersistedRenewalReceipt{response:TypedResponse::Rejected{operation_id:b"op".to_vec(),intent_sha256:[3;32],applied_revision:8,reason:RenewalRejection::Capacity},absolute_deadline:time(100)}).encode(32768).unwrap();(state,root,raw)
 }
 struct Empty;impl ArchivePageReader for Empty{fn read_original(&mut self,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{panic!("explicit empty archive")}}
 #[test]fn exact_original_start_late_ack_recovery_and_index_finish(){
  let (state,root,raw)=initial();let a=actor(1);let aa=anchor(&a,10);let b=actor(2);let bb=anchor(&b,1000);let chunk_target=target(&state,SlotKind::Receipt,&raw);
  let state=state.begin(a.clone(),&aa,time(2),&root,&raw,chunk_target.clone(),limits()).unwrap();let state=state.start(&a,&aa,time(3),SlotKind::Receipt,limits().max_object_bytes).unwrap();
  assert!(state.start(&a,&aa,time(4),SlotKind::Receipt,limits().max_object_bytes).is_err());assert!(state.confirm(&a,&aa,time(4),SlotKind::Receipt,&ack(&chunk_target,"v1"),sha(&raw),retained(&ack(&chunk_target,"v1"),4),time(200),limits().max_object_bytes).is_err());
  let state=state.claim_recovery(b.clone(),&bb,time(11),limits().max_object_bytes).unwrap();assert!(state.start(&b,&bb,time(11),SlotKind::Receipt,limits().max_object_bytes).is_err());
  let chunk=ack(&chunk_target,"v1");assert!(state.acknowledge(&b,SlotKind::Receipt,chunk.clone(),limits().max_object_bytes).is_err());
  let state=state.acknowledge(&a,SlotKind::Receipt,chunk.clone(),limits().max_object_bytes).unwrap();assert!(state.acknowledge(&a,SlotKind::Receipt,ack(&chunk_target,"v2"),limits().max_object_bytes).is_err());
  assert!(state.confirm(&a,&aa,time(12),SlotKind::Receipt,&chunk,sha(&raw),retained(&chunk,12),time(200),limits().max_object_bytes).is_err());
  let state=state.confirm(&b,&bb,time(12),SlotKind::Receipt,&chunk,sha(&raw),retained(&chunk,12),time(200),limits().max_object_bytes).unwrap();
  let leaf=ArchiveLeaf{scope_id:b"scope".to_vec(),operation_id:b"op".to_vec(),kind:ReceiptKind::RenewOwned,intent_sha256:[3;32],absolute_deadline:time(100),applied_revision:8,object:chunk,offset:0,length:raw.len() as u64,receipt_sha256:sha(&raw)};
  let path=read_path(&root,b"scope",b"op",&mut Empty,limits(),PathReadLimits{max_page_reads:1,max_total_bytes:MAX_PAGE_BYTES as u64}).unwrap();let page=prepare_page(&root,&path,&leaf,limits()).unwrap();let page_target=target(&state,SlotKind::Index,&page);let page_object=ack(&page_target,"index-v1");
  assert!(state.finish_verified(&b,&bb,time(12),&root,&leaf,&page_object,limits()).is_err());
  let state=state.reserve_index(&b,&bb,time(12),&root,&path,&leaf,page_target,limits()).unwrap();let state=state.start(&b,&bb,time(13),SlotKind::Index,limits().max_object_bytes).unwrap();let state=state.acknowledge(&b,SlotKind::Index,page_object.clone(),limits().max_object_bytes).unwrap();
  let state=state.confirm(&b,&bb,time(14),SlotKind::Index,&page_object,sha(&page),retained(&page_object,14),time(200),limits().max_object_bytes).unwrap();let encoded=state.encode(14,limits().max_object_bytes).unwrap();assert_eq!(ArchiveTransferState::decode(&encoded,limits().max_object_bytes).unwrap(),(14,state.clone()));
  let finished=state.finish_verified(&b,&bb,time(14),&root,&leaf,&page_object,limits()).unwrap();assert!(finished.active.is_none());assert_eq!(finished.highwater,1);assert_ne!(finished.next_key(SlotKind::Receipt).unwrap(),chunk_target.object_key);
 }
 #[test]fn unknown_started_is_not_replayed_or_reused_and_foreign_actor_rejected(){
  let (state,root,raw)=initial();let a=actor(1);let aa=anchor(&a,10);let target=target(&state,SlotKind::Receipt,&raw);let mut wrong=target.clone();wrong.object_key.push('x');assert!(state.begin(a.clone(),&aa,time(2),&root,&raw,wrong,limits()).is_err());
  let state=state.begin(a.clone(),&aa,time(2),&root,&raw,target.clone(),limits()).unwrap();let state=state.start(&a,&aa,time(3),SlotKind::Receipt,limits().max_object_bytes).unwrap();
  assert!(state.begin(a.clone(),&aa,time(4),&root,&raw,target,limits()).is_err());assert!(state.next_key(SlotKind::Receipt).is_err());
  let mut foreign=actor(2);foreign.execution_id="foreign".into();let foreign_anchor=anchor(&foreign,100);assert!(state.claim_recovery(foreign,&foreign_anchor,time(11),limits().max_object_bytes).is_err());
  let raw=state.encode(4,limits().max_object_bytes).unwrap();let recovered=ArchiveTransferState::decode(&raw,limits().max_object_bytes).unwrap().1;assert_eq!(recovered,state);assert!(matches!(recovered.active.unwrap().receipt.phase,SlotPhase::Started(_)));
 }
}
