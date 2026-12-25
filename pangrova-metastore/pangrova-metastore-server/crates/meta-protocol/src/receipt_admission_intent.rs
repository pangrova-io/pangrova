//! Sealed original typed request for cold receipt admission. This is the
//! same original domain intent codec, not a permission or new receipt.
use crate::{command_model::{InstantValue,framed,read_frame},storage_model::{CodecError,Cursor},worker_model::{WorkerIntent,MAX_WORKER_INTENT_BYTES},execution_owner_model::ExecutionOwnerIntent,query_journal_command::{QueryJournalIntent,QueryJournalCommand,MAX_JOURNAL_COMMAND_BYTES},receipt_archive_model::ReceiptKind,task_window_model::TaskWindowIntent};
pub const MAX_COLD_RECEIPT_INTENT_BYTES:usize=MAX_WORKER_INTENT_BYTES;
const WORKER_RESOLVE_DOMAIN:&[u8]=b"PANGROVA-META-WORKER-RESOLVE-V1\0";
pub const MAX_WORKER_RESOLVE_INTENT_BYTES:usize=WORKER_RESOLVE_DOMAIN.len()+2+128+32;
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum ReceiptAdmissionPurpose{WorkerMutation,WorkerResolve,ExecutionMutation,ExecutionResolve,QueryJournalMutation,QueryJournalResolve,TaskWindowMutation,TaskWindowResolve}
impl ReceiptAdmissionPurpose{
 pub fn kind(self)->ReceiptKind{match self{Self::WorkerMutation|Self::WorkerResolve=>ReceiptKind::Worker,Self::ExecutionMutation|Self::ExecutionResolve=>ReceiptKind::ExecutionOwner,Self::QueryJournalMutation|Self::QueryJournalResolve=>ReceiptKind::QueryJournal,Self::TaskWindowMutation|Self::TaskWindowResolve=>ReceiptKind::TaskWindow}}
 pub fn require_scope(self,scope:&[u8])->Result<(),CodecError>{self.kind().require_scope(scope)}
 pub fn is_mutation(self)->bool{matches!(self,Self::WorkerMutation|Self::ExecutionMutation|Self::QueryJournalMutation|Self::TaskWindowMutation)}
 pub fn maximum_body_bytes(self)->usize{match self{Self::WorkerMutation=>MAX_WORKER_INTENT_BYTES,Self::WorkerResolve=>MAX_WORKER_RESOLVE_INTENT_BYTES,Self::ExecutionMutation|Self::ExecutionResolve=>ExecutionOwnerIntent::MAX_CANONICAL_BODY_BYTES,Self::QueryJournalMutation|Self::QueryJournalResolve=>MAX_JOURNAL_COMMAND_BYTES,Self::TaskWindowMutation|Self::TaskWindowResolve=>TaskWindowIntent::MAX_CANONICAL_BODY_BYTES}}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum ReceiptAdmissionIntent{
 WorkerMutation(WorkerIntent),
 WorkerResolve{operation_id:Vec<u8>,intent_sha256:[u8;32]},
 Execution{intent:ExecutionOwnerIntent,resolve:bool},
 QueryJournal{intent:QueryJournalIntent,absolute_deadline:InstantValue,resolve:bool},
 TaskWindow{intent:TaskWindowIntent,resolve:bool},
}
impl ReceiptAdmissionIntent{
 pub fn purpose(&self)->ReceiptAdmissionPurpose{match self{Self::WorkerMutation(_)=>ReceiptAdmissionPurpose::WorkerMutation,Self::WorkerResolve{..}=>ReceiptAdmissionPurpose::WorkerResolve,Self::Execution{resolve:false,..}=>ReceiptAdmissionPurpose::ExecutionMutation,Self::Execution{resolve:true,..}=>ReceiptAdmissionPurpose::ExecutionResolve,Self::QueryJournal{resolve:false,..}=>ReceiptAdmissionPurpose::QueryJournalMutation,Self::QueryJournal{resolve:true,..}=>ReceiptAdmissionPurpose::QueryJournalResolve,Self::TaskWindow{resolve:false,..}=>ReceiptAdmissionPurpose::TaskWindowMutation,Self::TaskWindow{resolve:true,..}=>ReceiptAdmissionPurpose::TaskWindowResolve}}
 pub fn operation_id(&self)->Result<Vec<u8>,CodecError>{Ok(match self{Self::WorkerMutation(v)=>v.operation_id.clone(),Self::WorkerResolve{operation_id,..}=>operation_id.clone(),Self::Execution{intent,..}=>intent.operation_id.clone(),Self::QueryJournal{intent,..}=>intent.operation_id()?,Self::TaskWindow{intent,..}=>intent.operation_id.clone()})}
 pub fn intent_sha256(&self)->Result<[u8;32],CodecError>{match self{Self::WorkerMutation(v)=>v.digest(),Self::WorkerResolve{intent_sha256,..}=>if *intent_sha256==[0;32]{Err(CodecError::Inconsistent)}else{Ok(*intent_sha256)},Self::Execution{intent,..}=>intent.digest(),Self::QueryJournal{intent,absolute_deadline,..}=>QueryJournalCommand::intent_digest(intent,*absolute_deadline),Self::TaskWindow{intent,..}=>intent.digest()}}
 pub fn absolute_deadline(&self)->Option<InstantValue>{match self{Self::WorkerMutation(v)=>Some(v.absolute_deadline),Self::WorkerResolve{..}=>None,Self::Execution{intent,..}=>Some(intent.absolute_deadline),Self::QueryJournal{absolute_deadline,..}=>Some(*absolute_deadline),Self::TaskWindow{intent,..}=>Some(intent.absolute_deadline)}}
 pub fn encode_body(&self)->Result<Vec<u8>,CodecError>{
  let body=match self{
   Self::WorkerMutation(v)=>v.canonical_bytes()?,
   Self::WorkerResolve{operation_id,intent_sha256}=>{crate::command_model::opaque(operation_id)?;if *intent_sha256==[0;32]{return Err(CodecError::Inconsistent)}let mut p=WORKER_RESOLVE_DOMAIN.to_vec();framed(&mut p,operation_id)?;p.extend(intent_sha256);p},
   Self::Execution{intent,..}=>intent.encode_body()?,
   Self::QueryJournal{intent,..}=>intent.encode_body()?,
   Self::TaskWindow{intent,..}=>intent.encode_body()?,
  };
  if body.is_empty()||body.len()>self.purpose().maximum_body_bytes(){return Err(CodecError::Bounds)}
  self.intent_sha256()?;if let Some(t)=self.absolute_deadline(){t.validate()?;if t.nano%1000!=0{return Err(CodecError::Bounds)}}Ok(body)
 }
 pub fn decode_body(purpose:ReceiptAdmissionPurpose,raw:&[u8],absolute_deadline:Option<InstantValue>)->Result<Self,CodecError>{
  if raw.is_empty()||raw.len()>purpose.maximum_body_bytes(){return Err(CodecError::Bounds)}
  let v=match purpose{
   ReceiptAdmissionPurpose::WorkerMutation=>Self::WorkerMutation(WorkerIntent::decode_canonical(raw)?),
   ReceiptAdmissionPurpose::WorkerResolve=>{let raw=raw.strip_prefix(WORKER_RESOLVE_DOMAIN).ok_or(CodecError::Kind)?;let mut r=Cursor::new(raw);let operation_id=read_frame(&mut r,128)?;let intent_sha256=r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?;r.finish()?;Self::WorkerResolve{operation_id,intent_sha256}},
   ReceiptAdmissionPurpose::ExecutionMutation|ReceiptAdmissionPurpose::ExecutionResolve=>Self::Execution{intent:ExecutionOwnerIntent::decode_body(raw)?,resolve:purpose==ReceiptAdmissionPurpose::ExecutionResolve},
   ReceiptAdmissionPurpose::QueryJournalMutation|ReceiptAdmissionPurpose::QueryJournalResolve=>Self::QueryJournal{intent:QueryJournalIntent::decode_body(raw)?,absolute_deadline:absolute_deadline.ok_or(CodecError::Inconsistent)?,resolve:purpose==ReceiptAdmissionPurpose::QueryJournalResolve},
   ReceiptAdmissionPurpose::TaskWindowMutation|ReceiptAdmissionPurpose::TaskWindowResolve=>Self::TaskWindow{intent:TaskWindowIntent::decode_body(raw)?,resolve:purpose==ReceiptAdmissionPurpose::TaskWindowResolve},
  };
  if v.purpose()!=purpose||v.absolute_deadline()!=absolute_deadline||v.encode_body()?!=raw{return Err(CodecError::NonCanonical)}Ok(v)
 }
}

#[cfg(test)]mod tests{
 use super::*;
 #[test]fn exact_original_cold_intent_purposes_and_small_worker_resolve(){
  use crate::{worker_model::{WorkerIdentity,WorkerFence,WorkerAction,WORKER_REGISTRY_SCOPE},coordinator_model::{CoordinatorIdentity,CoordinatorFence},execution_owner_model::ExecutionAction,query_journal_command::JournalEventSelector,query_journal_acceptance::JournalProviderActor};
  let deadline=InstantValue{epoch_second:100,nano:1000};
  let worker=WorkerIdentity{worker_id:"worker-a".into(),admission_domain_id:"00000000-0000-0000-0000-000000000001".into(),incarnation_id:"00000000-0000-0000-0000-000000000002".into()};
  let intent=WorkerIntent{scope_id:WORKER_REGISTRY_SCOPE.to_vec(),operation_id:b"worker-op".to_vec(),identity:worker.clone(),absolute_deadline:deadline,action:WorkerAction::Renew{expected:WorkerFence{identity:worker,generation:1,token:1},lease_millis:1000}};
  let canonical=intent.canonical_bytes().unwrap();let digest=intent.digest().unwrap();
  let v=ReceiptAdmissionIntent::WorkerMutation(intent);
  assert_eq!(v.encode_body().unwrap(),canonical);assert_eq!(v.intent_sha256().unwrap(),digest);
  assert_eq!(ReceiptAdmissionIntent::decode_body(v.purpose(),&canonical,Some(deadline)).unwrap(),v);
  assert!(ReceiptAdmissionIntent::decode_body(ReceiptAdmissionPurpose::WorkerResolve,&canonical,None).is_err());
  assert!(ReceiptAdmissionIntent::decode_body(v.purpose(),&canonical,None).is_err());
  let resolve=ReceiptAdmissionIntent::WorkerResolve{operation_id:vec![1;128],intent_sha256:digest};let raw=resolve.encode_body().unwrap();assert_eq!(raw.len(),MAX_WORKER_RESOLVE_INTENT_BYTES);
  assert_eq!(ReceiptAdmissionIntent::decode_body(resolve.purpose(),&raw,None).unwrap(),resolve);
  let mut extra=raw.clone();extra.push(0);assert!(ReceiptAdmissionIntent::decode_body(resolve.purpose(),&extra,None).is_err());
  assert!(ReceiptAdmissionIntent::decode_body(resolve.purpose(),&raw,Some(deadline)).is_err());
  let execution=ExecutionOwnerIntent{operation_id:b"exec-op".to_vec(),execution_id:String::new(),owner:CoordinatorFence{identity:CoordinatorIdentity{coordinator_id:"coord".into(),incarnation:"proc".into()},generation:1,token:1},absolute_deadline:deadline,action:ExecutionAction::RenewOwned{lease_millis:1000}};
  let digest=execution.digest().unwrap();let raw=execution.encode_body().unwrap();
  for resolve in [false,true]{let v=ReceiptAdmissionIntent::Execution{intent:execution.clone(),resolve};assert_eq!(v.intent_sha256().unwrap(),digest);assert_eq!(ReceiptAdmissionIntent::decode_body(v.purpose(),&raw,Some(deadline)).unwrap(),v)}
  let journal=QueryJournalIntent::Start{selector:JournalEventSelector{query_id:"query-cold".into(),event_id:[4;16],draft_sha256:[5;32]},actor:JournalProviderActor{certificate_sha256:[6;32],enrollment_revision:7},terminal:false};
  let digest=QueryJournalCommand::intent_digest(&journal,deadline).unwrap();let raw=journal.encode_body().unwrap();
  for resolve in [false,true]{let v=ReceiptAdmissionIntent::QueryJournal{intent:journal.clone(),absolute_deadline:deadline,resolve};assert_eq!(v.intent_sha256().unwrap(),digest);assert_eq!(ReceiptAdmissionIntent::decode_body(v.purpose(),&raw,Some(deadline)).unwrap(),v);assert!(ReceiptAdmissionIntent::decode_body(v.purpose(),&raw,None).is_err())}
  assert_eq!(MAX_COLD_RECEIPT_INTENT_BYTES,4_227_072);
 }
}

/// Ephemeral commitment of actual selected original actor facts. This
/// canonical value is recomputed independently at every reverse read;
/// its digest is not a bearer permission and is never a persistent row.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ReceiptAdmissionActorCut{
 pub certificate_sha256:[u8;32],pub enrollment_revision:u64,pub enrollment_sha256:[u8;32],pub permanent_process_sha256:[u8;32],
 pub root_route:crate::command_model::MetaScopeRoute,pub registry_route:crate::command_model::MetaScopeRoute,pub scope_route:crate::command_model::MetaScopeRoute,
 pub coordinator:Option<ReceiptCoordinatorCut>,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ReceiptCoordinatorCut{
 pub fence:crate::coordinator_model::CoordinatorFence,pub member_revision:u64,pub credential_revision:u64,pub expires_at:InstantValue,
}
impl ReceiptAdmissionActorCut{
 pub fn commitment(&self,purpose:ReceiptAdmissionPurpose)->Result<[u8;32],CodecError>{
  use sha2::{Digest,Sha256};
  if self.enrollment_revision==0||[self.certificate_sha256,self.enrollment_sha256,self.permanent_process_sha256].contains(&[0;32])||self.root_route.scope_id!=crate::root_directory_model::ROOT_DIRECTORY_SCOPE||self.root_route.cluster_incarnation!=self.scope_route.cluster_incarnation||self.root_route.group_id!=self.scope_route.group_id||self.root_route.cluster_incarnation!=self.registry_route.cluster_incarnation||self.root_route.group_id!=self.registry_route.group_id{return Err(CodecError::Inconsistent)}
  purpose.kind().require_scope(&self.scope_route.scope_id)?;
  let exec=matches!(purpose,ReceiptAdmissionPurpose::ExecutionMutation|ReceiptAdmissionPurpose::ExecutionResolve|ReceiptAdmissionPurpose::TaskWindowMutation|ReceiptAdmissionPurpose::TaskWindowResolve);
  if exec&&self.coordinator.is_none()||matches!(purpose,ReceiptAdmissionPurpose::WorkerMutation|ReceiptAdmissionPurpose::WorkerResolve)&&self.coordinator.is_some(){return Err(CodecError::Inconsistent)}
  let mut p=b"PANGROVA-META-COLD-RECEIPT-ACTOR-CUT-V1\0".to_vec();
  p.push(match purpose{ReceiptAdmissionPurpose::WorkerMutation=>1,ReceiptAdmissionPurpose::WorkerResolve=>2,ReceiptAdmissionPurpose::ExecutionMutation=>3,ReceiptAdmissionPurpose::ExecutionResolve=>4,ReceiptAdmissionPurpose::QueryJournalMutation=>5,ReceiptAdmissionPurpose::QueryJournalResolve=>6,ReceiptAdmissionPurpose::TaskWindowMutation=>7,ReceiptAdmissionPurpose::TaskWindowResolve=>8});
  p.extend(self.certificate_sha256);p.extend(self.enrollment_revision.to_be_bytes());p.extend(self.enrollment_sha256);p.extend(self.permanent_process_sha256);
  self.root_route.append(&mut p)?;self.registry_route.append(&mut p)?;self.scope_route.append(&mut p)?;
  p.push(u8::from(self.coordinator.is_some()));if let Some(c)=&self.coordinator{if c.member_revision==0||c.credential_revision==0||c.expires_at.nano%1000!=0{return Err(CodecError::Inconsistent)}c.expires_at.validate()?;crate::coordinator_model::append_fence(&c.fence,&mut p)?;p.extend(c.member_revision.to_be_bytes());p.extend(c.credential_revision.to_be_bytes());c.expires_at.append(&mut p);}
  Ok(Sha256::digest(&p).into())
 }
}
