//! Persisted original source stage control and bounded transient slots.
//! All records are owned by the existing source-domain budget and source
//! publication transaction; no generic task/store or accepted media roster.
use crate::{authenticated_index::Hash,command_model::{framed,read_frame,text,opaque},storage_model::{CodecError,Cursor},
 immutable_root_ref::{ImmutableObjectTarget,ImmutableObjectRef},source_stage_model::{self as stage,StageWorker,
 OriginalStageIssue,VerifiedInitial,OriginalStageTerminal,OriginalStageRetirement,OriginalObserverIssue,OriginalStageSlot,
 OriginalStageMember,MemberRole,SlotState},worker_model::{WorkerFence,WorkerIdentity}};
fn h(r:&mut Cursor<'_>)->Result<Hash,CodecError>{r.take(32)?.try_into().map_err(|_|CodecError::Truncated)}
fn nz(v:&Hash)->Result<(),CodecError>{if v==&[0;32]{Err(CodecError::Inconsistent)}else{Ok(())}}
fn string(p:&mut Vec<u8>,s:&str)->Result<(),CodecError>{text(s)?;if s.len()>4096||s.contains('\0'){return Err(CodecError::Bounds)}framed(p,s.as_bytes())}
fn read_string(r:&mut Cursor<'_>)->Result<String,CodecError>{let s=String::from_utf8(read_frame(r,4096)?).map_err(|_|CodecError::Utf8)?;string(&mut Vec::new(),&s)?;Ok(s)}
fn flag(r:&mut Cursor<'_>)->Result<bool,CodecError>{match r.u8()?{0=>Ok(false),1=>Ok(true),_=>Err(CodecError::NonCanonical)}}
fn optional<T>(p:&mut Vec<u8>,v:Option<&T>,write:impl Fn(&T,&mut Vec<u8>)->Result<(),CodecError>)->Result<(),CodecError>{
 match v{None=>p.push(0),Some(v)=>{p.push(1);write(v,p)?;}}Ok(())
}
fn read_optional<T>(r:&mut Cursor<'_>,read:impl Fn(&mut Cursor<'_>)->Result<T,CodecError>)->Result<Option<T>,CodecError>{if flag(r)?{Ok(Some(read(r)?))}else{Ok(None)}}
pub(crate) fn worker(v:&StageWorker,p:&mut Vec<u8>)->Result<(),CodecError>{
 v.fence.validate()?;nz(&v.certificate_sha256)?;if v.enrollment_revision==0||v.registration_revision==0{return Err(CodecError::Bounds)}
 for t in [&v.fence.identity.worker_id,&v.fence.identity.admission_domain_id,&v.fence.identity.incarnation_id]{string(p,t)?;}
 p.extend(v.fence.generation.to_be_bytes());p.extend(v.fence.token.to_be_bytes());p.extend(v.certificate_sha256);
 p.extend(v.enrollment_revision.to_be_bytes());p.extend(v.registration_revision.to_be_bytes());Ok(())
}
pub(crate) fn read_worker(r:&mut Cursor<'_>)->Result<StageWorker,CodecError>{
 let v=StageWorker{fence:WorkerFence{identity:WorkerIdentity{worker_id:read_string(r)?,admission_domain_id:read_string(r)?,incarnation_id:read_string(r)?},generation:r.u64()?,token:r.u64()? as i64},
 certificate_sha256:h(r)?,enrollment_revision:r.u64()?,registration_revision:r.u64()?};worker(&v,&mut Vec::new())?;Ok(v)
}
fn member(v:&OriginalStageMember,p:&mut Vec<u8>)->Result<(),CodecError>{
 let max=if v.role==MemberRole::ExtentPack{stage::MAX_PACK_BYTES}else{stage::MAX_OBJECT_BYTES};
 if v.bytes==0||v.bytes>max{return Err(CodecError::Bounds)}
 p.push(v.role as u8);string(p,&v.relative_path)?;p.extend(v.bytes.to_be_bytes());nz(&v.sha256)?;p.extend(v.sha256);Ok(())
}
fn read_member(r:&mut Cursor<'_>)->Result<OriginalStageMember,CodecError>{
 let role=match r.u8()?{1=>MemberRole::Manifest,2=>MemberRole::Transaction,3=>MemberRole::Data,4=>MemberRole::Media,6=>MemberRole::ExtentPack,_=>return Err(CodecError::Kind)};
 let v=OriginalStageMember{role,relative_path:read_string(r)?,bytes:r.u64()?,sha256:h(r)?};member(&v,&mut Vec::new())?;Ok(v)
}
pub(crate) fn issue(v:&OriginalStageIssue,p:&mut Vec<u8>)->Result<(),CodecError>{
 for f in [&v.allocation_sha256,&v.signed_release_sha256,&v.request_sha256]{nz(f)?;p.extend(f);}
 worker(&v.producer,p)?;string(p,&v.invocation_id)?;
 if v.transaction_uuid==[0;16]||v.timestamp_nanos==0||v.timestamp_nanos>i64::MAX as u64||v.stage_bytes==0||v.stage_bytes>256*1024*1024
  ||v.metadata_bytes<64*1024||v.metadata_bytes>8*1024*1024{return Err(CodecError::Bounds)}
 p.extend(v.transaction_uuid);p.extend(v.timestamp_nanos.to_be_bytes());p.extend(v.stage_bytes.to_be_bytes());p.extend(v.metadata_bytes.to_be_bytes());Ok(())
}
pub(crate) fn read_issue(r:&mut Cursor<'_>)->Result<OriginalStageIssue,CodecError>{
 let allocation_sha256=h(r)?;let signed_release_sha256=h(r)?;let request_sha256=h(r)?;
 let v=OriginalStageIssue{allocation_sha256,signed_release_sha256,request_sha256,producer:read_worker(r)?,invocation_id:read_string(r)?,
 transaction_uuid:r.take(16)?.try_into().map_err(|_|CodecError::Truncated)?,timestamp_nanos:r.u64()?,stage_bytes:r.u64()?,metadata_bytes:r.u64()?};issue(&v,&mut Vec::new())?;Ok(v)
}
fn initial(v:&VerifiedInitial,p:&mut Vec<u8>)->Result<(),CodecError>{
 for f in [&v.original_response_sha256,&v.inventory_sha256,&v.row_root_sha256]{nz(f)?;p.extend(f);}
 if v.count<3||v.count as usize>stage::MAX_PREFIX||v.delta_rows==0||v.delta_rows>4096||v.data_objects!=u64::from(v.count)-2
  ||v.data_bytes==0||v.data_bytes>256*1024*1024||v.metadata_bytes==0||v.metadata_bytes>8*1024*1024{return Err(CodecError::Bounds)}
 p.extend(v.delta_rows.to_be_bytes());p.extend(v.data_objects.to_be_bytes());p.extend(v.data_bytes.to_be_bytes());p.extend(v.metadata_bytes.to_be_bytes());p.extend(v.count.to_be_bytes());Ok(())
}
fn read_initial(r:&mut Cursor<'_>)->Result<VerifiedInitial,CodecError>{
 let original_response_sha256=h(r)?;let inventory_sha256=h(r)?;let row_root_sha256=h(r)?;
 let v=VerifiedInitial{original_response_sha256,inventory_sha256,row_root_sha256,delta_rows:r.u64()?,data_objects:r.u64()?,data_bytes:r.u64()?,metadata_bytes:r.u64()?,count:r.u16()?};initial(&v,&mut Vec::new())?;Ok(v)
}
fn terminal(v:&OriginalStageTerminal,p:&mut Vec<u8>)->Result<(),CodecError>{
 for f in [&v.original_response_sha256,&v.original_initial_sha256,&v.verified_prefix_sha256,&v.terminal_inventory_sha256,
  &v.row_root_sha256,&v.member_root_sha256,&v.index_sha256,&v.parent_pack_sha256]{nz(f)?;p.extend(f);}
 if v.index_bytes==0||v.index_bytes>64*1024||v.index_bytes>=v.pack.bytes||v.pack.role!=MemberRole::ExtentPack
  ||v.cumulative_rows==0||v.cumulative_rows>(1u64<<32)||v.cumulative_objects==0||v.cumulative_objects>4096*512||v.cumulative_bytes==0||v.blob_field_id>i32::MAX as u32{return Err(CodecError::Bounds)}
 for n in [v.index_bytes,v.cumulative_rows,v.cumulative_objects,v.cumulative_bytes]{p.extend(n.to_be_bytes());}
 p.extend(v.blob_field_id.to_be_bytes());member(&v.pack,p)
}
fn read_terminal(r:&mut Cursor<'_>)->Result<OriginalStageTerminal,CodecError>{
 let v=OriginalStageTerminal{original_response_sha256:h(r)?,original_initial_sha256:h(r)?,verified_prefix_sha256:h(r)?,terminal_inventory_sha256:h(r)?,
 row_root_sha256:h(r)?,member_root_sha256:h(r)?,index_sha256:h(r)?,parent_pack_sha256:h(r)?,index_bytes:r.u64()?,cumulative_rows:r.u64()?,cumulative_objects:r.u64()?,
 cumulative_bytes:r.u64()?,blob_field_id:r.u32()?,pack:read_member(r)?};terminal(&v,&mut Vec::new())?;Ok(v)
}
fn retirement(v:&OriginalStageRetirement,p:&mut Vec<u8>)->Result<(),CodecError>{
 worker(&v.producer,p)?;string(p,&v.invocation_id)?;for f in [&v.stage_request_sha256,&v.response_sha256]{nz(f)?;p.extend(f);}Ok(())
}
fn read_retirement(r:&mut Cursor<'_>)->Result<OriginalStageRetirement,CodecError>{let v=OriginalStageRetirement{producer:read_worker(r)?,invocation_id:read_string(r)?,stage_request_sha256:h(r)?,response_sha256:h(r)?};retirement(&v,&mut Vec::new())?;Ok(v)}
fn observer(v:&OriginalObserverIssue,p:&mut Vec<u8>)->Result<(),CodecError>{
 worker(&v.observer,p)?;string(p,&v.invocation_id)?;for f in [&v.request_sha256,&v.selection_sha256]{nz(f)?;p.extend(f);}Ok(())
}
fn read_observer(r:&mut Cursor<'_>)->Result<OriginalObserverIssue,CodecError>{let v=OriginalObserverIssue{observer:read_worker(r)?,invocation_id:read_string(r)?,request_sha256:h(r)?,selection_sha256:h(r)?};observer(&v,&mut Vec::new())?;Ok(v)}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceStageState{
 pub fingerprint:Hash,pub issue:OriginalStageIssue,pub initial:Option<VerifiedInitial>,pub terminal:Option<OriginalStageTerminal>,
 pub retirement:Option<OriginalStageRetirement>,pub observer:Option<OriginalObserverIssue>,pub observed_seal_sha256:Option<Hash>,
}
impl SourceStageState{
 pub fn phase(&self)->u8{
  if self.observed_seal_sha256.is_some(){6}else if self.observer.is_some(){5}else if self.retirement.is_some(){4}else if self.terminal.is_some(){3}else if self.initial.is_some(){2}else{1}
 }
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  nz(&self.fingerprint)?;p.extend(self.fingerprint);issue(&self.issue,p)?;
  if self.terminal.is_some()&&self.initial.is_none()||self.retirement.is_some()&&self.terminal.is_none()
   ||self.observer.is_some()&&self.retirement.is_none()||self.observed_seal_sha256.is_some()&&self.observer.is_none(){return Err(CodecError::Inconsistent)}
  if let(Some(i),Some(t))=(&self.initial,&self.terminal){if t.original_initial_sha256!=i.original_response_sha256||t.row_root_sha256!=i.row_root_sha256{return Err(CodecError::Inconsistent)}}
  if let Some(r)=&self.retirement{if r.producer!=self.issue.producer||r.invocation_id!=self.issue.invocation_id||r.stage_request_sha256!=self.issue.request_sha256{return Err(CodecError::Inconsistent)}}
  if let Some(o)=&self.observer{if o.observer.fence.identity==self.issue.producer.fence.identity||o.observer.certificate_sha256==self.issue.producer.certificate_sha256||o.invocation_id==self.issue.invocation_id{return Err(CodecError::Inconsistent)}}
  optional(p,self.initial.as_ref(),initial)?;optional(p,self.terminal.as_ref(),terminal)?;optional(p,self.retirement.as_ref(),retirement)?;
  optional(p,self.observer.as_ref(),observer)?;optional(p,self.observed_seal_sha256.as_ref(),|h,p|{nz(h)?;p.extend(h);Ok(())})
 }
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let v=Self{fingerprint:h(r)?,issue:read_issue(r)?,initial:read_optional(r,read_initial)?,terminal:read_optional(r,read_terminal)?,
   retirement:read_optional(r,read_retirement)?,observer:read_optional(r,read_observer)?,observed_seal_sha256:read_optional(r,h)?};
  v.append(&mut Vec::new())?;Ok(v)
 }
}
pub(crate) fn append_slot(v:&OriginalStageSlot,p:&mut Vec<u8>)->Result<(),CodecError>{
 nz(&v.fingerprint)?;if usize::from(v.ordinal)>stage::MAX_PREFIX{return Err(CodecError::Bounds)}
 p.extend(v.fingerprint);p.extend(v.ordinal.to_be_bytes());member(&v.member,p)?;v.target.append(p,stage::MAX_OBJECT_BYTES)?;
 if v.target.size_bytes!=v.member.bytes as i64||v.target.content_sha256!=v.member.sha256{return Err(CodecError::Inconsistent)}
 match &v.state{
  SlotState::Reserved=>p.push(1),SlotState::Started{original_start_sha256}=>{p.push(2);nz(original_start_sha256)?;p.extend(original_start_sha256);},
  SlotState::Acknowledged{original_start_sha256,revision}|SlotState::Verified{original_start_sha256,revision}=>{
   p.push(if matches!(v.state,SlotState::Acknowledged{..}){3}else{4});nz(original_start_sha256)?;p.extend(original_start_sha256);
   v.target.require_matches(revision,stage::MAX_OBJECT_BYTES)?;revision.append(p,stage::MAX_OBJECT_BYTES)?;
  }
 }Ok(())
}
pub(crate) fn read_slot(r:&mut Cursor<'_>)->Result<OriginalStageSlot,CodecError>{
 let fingerprint=h(r)?;let ordinal=r.u16()?;let member=read_member(r)?;let target=ImmutableObjectTarget::read(r,stage::MAX_OBJECT_BYTES)?;
 let state=match r.u8()?{1=>SlotState::Reserved,2=>SlotState::Started{original_start_sha256:h(r)?},
  phase@ (3|4)=>{let original_start_sha256=h(r)?;let revision=ImmutableObjectRef::read(r,stage::MAX_OBJECT_BYTES)?;
   if phase==3{SlotState::Acknowledged{original_start_sha256,revision}}else{SlotState::Verified{original_start_sha256,revision}}},_=>return Err(CodecError::Kind)};
 let v=OriginalStageSlot{fingerprint,ordinal,member,target,state};append_slot(&v,&mut Vec::new())?;Ok(v)
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum SourceStageAction{
 Issue(OriginalStageIssue),Initial{original_response:Vec<u8>},Start{ordinal:u16,original_start_sha256:Hash},
 Ack{ordinal:u16,original_start_sha256:Hash,original_response:Vec<u8>},Verify{ordinal:u16,original_start_sha256:Hash,original_response:Vec<u8>},
 Finalize{original_response:Vec<u8>},Retire{original_response:Vec<u8>},IssueObserver{observer:OriginalObserverIssue,original_selection:Vec<u8>},
 ObserveCandidate{original_response:Vec<u8>},
 FrameReserve{stage_issue:OriginalStageIssue,target:ImmutableObjectTarget},FrameStart,
 FrameAck{start_sha256:Hash,revision:ImmutableObjectRef},
 FrameVerify{start_sha256:Hash,frame:crate::source_input_frame::OriginalStageInputFrame},
}
fn blob(p:&mut Vec<u8>,raw:&[u8],max:usize)->Result<(),CodecError>{
 if raw.is_empty()||raw.len()>max{return Err(CodecError::Bounds)}p.extend(u32::try_from(raw.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(raw);Ok(())
}
fn read_blob(r:&mut Cursor<'_>,max:usize)->Result<Vec<u8>,CodecError>{let n=r.u32()? as usize;if n==0||n>max{return Err(CodecError::Bounds)}Ok(r.take(n)?.to_vec())}
impl SourceStageAction{
 pub fn tag(&self)->u8{match self{Self::Issue(_)=>1,Self::Initial{..}=>2,Self::Start{..}=>3,Self::Ack{..}=>4,Self::Verify{..}=>5,
 Self::Finalize{..}=>6,Self::Retire{..}=>7,Self::IssueObserver{..}=>8,Self::ObserveCandidate{..}=>9,Self::FrameReserve{..}=>10,Self::FrameStart=>11,Self::FrameAck{..}=>12,Self::FrameVerify{..}=>13}}
 pub fn may_enter_io(&self)->bool{matches!(self,Self::Issue(_)|Self::Start{..}|Self::IssueObserver{..}|Self::FrameStart)}
 pub fn is_frame(&self)->bool{self.tag()>=10}
 pub fn ordinal(&self)->Option<u16>{match self{Self::Start{ordinal,..}|Self::Ack{ordinal,..}|Self::Verify{ordinal,..}=>Some(*ordinal),_=>None}}
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  p.push(self.tag());match self{
   Self::Issue(v)=>issue(v,p),
   Self::FrameReserve{stage_issue,target}=>{issue(stage_issue,p)?;target.append(p,crate::source_input_frame::MAX_INPUT_FRAME_BYTES)},
   Self::FrameStart=>Ok(()),
   Self::FrameAck{start_sha256,revision}=>{nz(start_sha256)?;p.extend(start_sha256);revision.append(p,crate::source_input_frame::MAX_INPUT_FRAME_BYTES)},
   Self::FrameVerify{start_sha256,frame}=>{nz(start_sha256)?;p.extend(start_sha256);frame.append(p)},
   Self::Initial{original_response}|Self::Finalize{original_response}=>blob(p,original_response,300*1024),
   Self::Retire{original_response}|Self::ObserveCandidate{original_response}=>blob(p,original_response,1024),
   Self::Start{ordinal,original_start_sha256}=>{if usize::from(*ordinal)>stage::MAX_PREFIX{return Err(CodecError::Bounds)}p.extend(ordinal.to_be_bytes());nz(original_start_sha256)?;p.extend(original_start_sha256);Ok(())},
   Self::Ack{ordinal,original_start_sha256,original_response}|Self::Verify{ordinal,original_start_sha256,original_response}=>{
    if usize::from(*ordinal)>stage::MAX_PREFIX{return Err(CodecError::Bounds)}p.extend(ordinal.to_be_bytes());nz(original_start_sha256)?;p.extend(original_start_sha256);blob(p,original_response,4096)
   },
   Self::IssueObserver{observer:o,original_selection}=>{observer(o,p)?;blob(p,original_selection,400*1024)},
  }
 }
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let v=match r.u8()?{
   1=>Self::Issue(read_issue(r)?),2=>Self::Initial{original_response:read_blob(r,300*1024)?},
   3=>Self::Start{ordinal:r.u16()?,original_start_sha256:h(r)?},4=>Self::Ack{ordinal:r.u16()?,original_start_sha256:h(r)?,original_response:read_blob(r,4096)?},
   5=>Self::Verify{ordinal:r.u16()?,original_start_sha256:h(r)?,original_response:read_blob(r,4096)?},
   6=>Self::Finalize{original_response:read_blob(r,300*1024)?},7=>Self::Retire{original_response:read_blob(r,1024)?},
   8=>Self::IssueObserver{observer:read_observer(r)?,original_selection:read_blob(r,400*1024)?},9=>Self::ObserveCandidate{original_response:read_blob(r,1024)?},
   10=>Self::FrameReserve{stage_issue:read_issue(r)?,target:ImmutableObjectTarget::read(r,crate::source_input_frame::MAX_INPUT_FRAME_BYTES)?},
   11=>Self::FrameStart,12=>Self::FrameAck{start_sha256:h(r)?,revision:ImmutableObjectRef::read(r,crate::source_input_frame::MAX_INPUT_FRAME_BYTES)?},
   13=>Self::FrameVerify{start_sha256:h(r)?,frame:crate::source_input_frame::OriginalStageInputFrame::read(r)?},_=>return Err(CodecError::Kind)};
  v.append(&mut Vec::new())?;Ok(v)
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceStageIntent{
 // Same canonical exact original elected write/current owner identity as
 // source preparation; its operation discriminator here is always Allocate,
 // not a second mutable command. The StageAction supplies the stage transition.
 pub write:crate::source_prepare_model::SourcePrepareIntent,
 pub accepted_actor_certificate_sha256:Hash,pub action:SourceStageAction,
}
impl SourceStageIntent{
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  if !matches!(self.write.action,crate::source_prepare_model::SourcePrepareAction::Allocate){return Err(CodecError::Inconsistent)}
  self.write.append(p)?;nz(&self.accepted_actor_certificate_sha256)?;p.extend(self.accepted_actor_certificate_sha256);self.action.append(p)
 }
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let v=Self{write:crate::source_prepare_model::SourcePrepareIntent::read(r)?,accepted_actor_certificate_sha256:h(r)?,action:SourceStageAction::read(r)?};v.append(&mut Vec::new())?;Ok(v)
 }
 pub fn require_operation(&self,operation:&[u8])->Result<(),CodecError>{
  use sha2::{Digest,Sha256};opaque(operation)?;self.append(&mut Vec::new())?;
  if let SourceStageAction::Start{ordinal,original_start_sha256}=&self.action{
    let mut h=Sha256::new();h.update(b"PANGROVA-META-ORIGINAL-STAGE-START-V17\0");h.update(self.write.fingerprint);h.update(ordinal.to_be_bytes());h.update(operation);
    let actual:Hash=h.finalize().into();if &actual!=original_start_sha256{return Err(CodecError::Inconsistent)}
  }Ok(())
 }
}

/// The actual source owner selects these from one original state snapshot.
/// Raw Worker bodies are checked through the sole generated original codec;
/// the shared receipt never itself grants a second dispatch.
#[cfg(feature="capability-ingress")]
pub struct CurrentSourceStage<'a>{
 pub original:&'a crate::source_prepare_model::CurrentSourcePrepare<'a>,
 pub current_worker:crate::source_stage_model::CurrentStageWorker<'a>,
 pub stage:Option<&'a SourceStageState>,
 pub selected_input_frame:&'a crate::source_input_frame::OriginalStageInputFrame,
 pub slots:&'a [OriginalStageSlot],
 pub existing_observed:Option<&'a crate::source_prepare_model::OriginalQualifiedStageSeal>,
}
#[cfg(feature="capability-ingress")]
pub struct SourceStagePlan{
 pub cells:Vec<crate::source_publication_model::SourceCell>,pub delete_slots:Vec<u16>,pub phase:u8,pub entered_now:bool,
}
#[cfg(feature="capability-ingress")]
impl SourceStageIntent{
 pub fn require_current(&self,current:&CurrentSourceStage<'_>)->Result<(),CodecError>{
  self.write.require(current.original)?;if self.action.is_frame(){return Err(CodecError::Kind)}
  let allocation=current.original.allocation.ok_or(CodecError::Inconsistent)?;
  if allocation.fingerprint!=self.write.fingerprint||allocation.exact_elected_journal_sha256!=self.write.exact_elected_journal_sha256{return Err(CodecError::Inconsistent)}
  let issue=match &self.action{SourceStageAction::Issue(i)=>i,_=>&current.stage.ok_or(CodecError::Inconsistent)?.issue};
  current.selected_input_frame.require_issue(allocation,issue)?;
  let worker=match &self.action{
   SourceStageAction::Issue(i)=>&i.producer,
   SourceStageAction::IssueObserver{observer,..}=>&observer.observer,
   SourceStageAction::ObserveCandidate{..}=>&current.stage.and_then(|s|s.observer.as_ref()).ok_or(CodecError::Inconsistent)?.observer,
   _=>&current.stage.ok_or(CodecError::Inconsistent)?.issue.producer,
  };
  let issuing=matches!(self.action,SourceStageAction::Issue(_)|SourceStageAction::Start{..}|SourceStageAction::IssueObserver{..});
  current.current_worker.require(worker,allocation,issuing)?;
  let actor=if matches!(self.action,SourceStageAction::Issue(_)|SourceStageAction::Start{..}|SourceStageAction::IssueObserver{..}){
   self.write.coordinator_certificate_sha256
  }else{worker.certificate_sha256};
  // Actual ingress must bind this certificate from the authenticated
  // original private HTTP/mTLS actor; not a caller-provided assertion.
  if self.accepted_actor_certificate_sha256!=actor{return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn plan_new(&self,current:&CurrentSourceStage<'_>)->Result<SourceStagePlan,CodecError>{
  use crate::source_publication_model::SourceCell;
  self.require_current(current)?;
  let a=current.original.allocation.ok_or(CodecError::Inconsistent)?;
  let worker=&current.current_worker;
  let(mut cells,mut delete_slots)=(Vec::new(),Vec::new());
  let state=match &self.action{
   SourceStageAction::Issue(issue)=>{
    if current.stage.is_some()||!current.slots.is_empty()||current.existing_observed.is_some(){return Err(CodecError::Inconsistent)}
    issue.require(a,worker)?;
    SourceStageState{fingerprint:a.fingerprint,issue:issue.clone(),initial:None,terminal:None,retirement:None,observer:None,observed_seal_sha256:None}
   },
   action=>{
    let mut state=current.stage.ok_or(CodecError::Inconsistent)?.clone();
    if state.fingerprint!=a.fingerprint||state.issue.allocation_sha256!=a.commitment()?||state.issue.signed_release_sha256!=worker.selected_signed_source_release.acceptance_sha256{
      return Err(CodecError::Inconsistent)
    }
    match action{
     SourceStageAction::Initial{original_response} if state.phase()==1&&current.slots.is_empty()=>{
      let parsed=stage::OriginalStageInitial::from_original_inventory(a,&state.issue,original_response)?;
      let(header,slots)=parsed.verify(a,&state.issue,worker)?;state.initial=Some(header);cells.extend(slots.into_iter().map(SourceCell::StageSlot));
     },
     SourceStageAction::Start{ordinal,original_start_sha256}|SourceStageAction::Ack{ordinal,original_start_sha256,..}|SourceStageAction::Verify{ordinal,original_start_sha256,..}
      if matches!(state.phase(),2|3)=>{
      let slot=current.slots.iter().find(|s|s.ordinal==*ordinal).ok_or(CodecError::Inconsistent)?;
      let count=state.initial.as_ref().ok_or(CodecError::Inconsistent)?.count;
      if slot.fingerprint!=a.fingerprint||slot.target!=slot.member.target(a)?||usize::from(*ordinal)>=usize::from(count)+usize::from(state.terminal.is_some()){
       return Err(CodecError::Inconsistent)
      }
      let next=match action{
       SourceStageAction::Start{..}=>slot.start(*original_start_sha256)?,
       SourceStageAction::Ack{original_response,..}=>slot.original_member_result(&state.issue,a,worker,*original_start_sha256,false,original_response)?,
       SourceStageAction::Verify{original_response,..}=>slot.original_member_result(&state.issue,a,worker,*original_start_sha256,true,original_response)?,
       _=>return Err(CodecError::Kind),
      };
      if &next!=slot{cells.push(SourceCell::StageSlot(next));}
     },
     SourceStageAction::Finalize{original_response} if state.phase()==2=>{
      let initial=state.initial.as_ref().ok_or(CodecError::Inconsistent)?;
      let terminal=stage::OriginalStageTerminal::from_original_inventory(a,&state.issue,initial,current.slots,original_response)?;
      let pack=terminal.verify(a,&state.issue,initial,current.slots,worker)?;
      state.terminal=Some(terminal);cells.push(SourceCell::StageSlot(pack));
     },
     SourceStageAction::Retire{original_response} if state.phase()==3=>{
      let initial=state.initial.as_ref().ok_or(CodecError::Inconsistent)?;let terminal=state.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
      stage::stage_verified_objects(a,initial,terminal,current.slots)?;
      state.retirement=Some(stage::OriginalStageRetirement::from_original_response(a,&state.issue,worker,original_response)?);
     },
     SourceStageAction::IssueObserver{observer,original_selection} if state.phase()==4=>{
      let initial=state.initial.as_ref().ok_or(CodecError::Inconsistent)?;let terminal=state.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
      let retirement=state.retirement.as_ref().ok_or(CodecError::Inconsistent)?;
      stage::verify_original_candidate_selection(a,current.original.head,current.original.catalog,&state.issue,initial,terminal,current.slots,retirement,observer,original_selection)?;
      stage::issue_observer(a,&state.issue,initial,terminal,current.slots,retirement,observer,worker)?;
      state.observer=Some(observer.clone());
     },
     SourceStageAction::ObserveCandidate{original_response} if state.phase()==5&&current.existing_observed.is_none()=>{
      let initial=state.initial.as_ref().ok_or(CodecError::Inconsistent)?;let terminal=state.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
      let retirement=state.retirement.as_ref().ok_or(CodecError::Inconsistent)?;let observer=state.observer.as_ref().ok_or(CodecError::Inconsistent)?;
      let observed=stage::observe_candidate(a,&state.issue,initial,terminal,current.slots,retirement,observer,worker,original_response)?;
      state.observed_seal_sha256=Some(observed.commitment()?);cells.push(SourceCell::ObservedStage(observed));
      // Positive joined producer and independent observer close the transient
      // roster. Provider object versions are never deleted by this operation.
      // Native immutable pack/manifest are the sole accepted member authority.
      delete_slots=current.slots.iter().map(|s|s.ordinal).collect();
     },
     _=>return Err(CodecError::Inconsistent),
    }
    state
   },
  };
  let phase=state.phase();if current.stage!=Some(&state){cells.push(SourceCell::Stage(state));}
  Ok(SourceStagePlan{cells,delete_slots,phase,entered_now:self.action.may_enter_io()})
 }
}

/// Frame I/O uses the explicitly qualified provider namespace and the
/// original selected source/Coordinator. Every transition preserves the
/// same exact native stage grant and elected input identity.
#[cfg(feature="capability-ingress")]
pub struct CurrentSourceFrame<'a>{
 pub original:&'a crate::source_prepare_model::CurrentSourcePrepare<'a>,
 pub worker:crate::source_stage_model::CurrentStageWorker<'a>,
 pub transfer:Option<&'a crate::source_input_frame::OriginalFrameTransfer>,
 pub frame:Option<&'a crate::source_input_frame::OriginalStageInputFrame>,
}
#[cfg(feature="capability-ingress")]
impl SourceStageIntent{
 pub fn require_frame_current(&self,c:&CurrentSourceFrame<'_>)->Result<(),CodecError>{
  self.write.require(c.original)?;
  let a=c.original.allocation.ok_or(CodecError::Inconsistent)?;
  if self.accepted_actor_certificate_sha256!=self.write.coordinator_certificate_sha256{return Err(CodecError::Inconsistent)}
  let(issue,target)=match &self.action{
   SourceStageAction::FrameReserve{stage_issue,target}=>(stage_issue,target),
   SourceStageAction::FrameStart|SourceStageAction::FrameAck{..}|SourceStageAction::FrameVerify{..}=>{
    let t=c.transfer.ok_or(CodecError::Inconsistent)?;t.require_allocation(a)?;if t.provider_authority_sha256!=c.worker.selected_signed_source_release.frame_authority_sha256{return Err(CodecError::Inconsistent)}(&t.stage_issue,&t.target)
   },_=>return Err(CodecError::Kind)
  };
  // The same signed source-worker policy explicitly delegates frame keys.
  // Neither Native DATA nor a caller-provided current/latest object grants I/O.
  issue.require_grant(a,&c.worker,matches!(self.action,SourceStageAction::FrameReserve{..}|SourceStageAction::FrameStart))?;
  c.worker.selected_signed_source_release.frame_provider.require_target(&a.fingerprint,target)?;
  Ok(())
 }
 pub fn plan_frame_new(&self,c:&CurrentSourceFrame<'_>,operation:&[u8])->Result<SourceStagePlan,CodecError>{
  use crate::{source_input_frame::{OriginalFrameTransfer,FrameTransferPhase},source_publication_model::SourceCell};
  self.require_frame_current(c)?;let a=c.original.allocation.ok_or(CodecError::Inconsistent)?;
  let mut cells=Vec::new();
  let transfer=match &self.action{
   SourceStageAction::FrameReserve{stage_issue,target} if c.transfer.is_none()&&c.frame.is_none()=>OriginalFrameTransfer{
    fingerprint:a.fingerprint,allocation_sha256:a.commitment()?,cohort_sha256:a.elected_cohort_sha256,target:target.clone(),stage_issue:stage_issue.clone(),provider_authority_sha256:c.worker.selected_signed_source_release.frame_authority_sha256,phase:FrameTransferPhase::Reserved},
   SourceStageAction::FrameStart=>c.transfer.ok_or(CodecError::Inconsistent)?.start(operation)?,
   SourceStageAction::FrameAck{start_sha256,revision}=>c.transfer.ok_or(CodecError::Inconsistent)?.acknowledge(*start_sha256,revision.clone())?,
   SourceStageAction::FrameVerify{start_sha256,frame} if c.frame.is_none()=>{
    let t=c.transfer.ok_or(CodecError::Inconsistent)?;frame.require_issue(a,&t.stage_issue)?;
    // Trusted original provider actor must have run verify_original_frame
    // on exact immutable readback outside Raft; actual secure command ingress
    // must bind this evidence (no public callback accepts a raw caller frame).
    let next=t.verify(*start_sha256,frame)?;cells.push(SourceCell::StageInputFrame(frame.clone()));next
   },_=>return Err(CodecError::Inconsistent)
  };
  let phase=transfer.phase_number();cells.push(SourceCell::FrameTransfer(transfer));
  Ok(SourceStagePlan{cells,delete_slots:Vec::new(),phase,entered_now:matches!(self.action,SourceStageAction::FrameStart)})
 }
}
