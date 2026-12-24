//! V17 root directory: typed placement and exact scope-transfer state.
//! No physical provider I/O, network redirect trust or second write authority.
//! Proof objects below must be constructed by actual authenticated quorum/
//! storage verifiers before proposing the corresponding directory command.
use crate::command_model::{InstantValue,MetaScopeRoute,opaque,text,framed};
use crate::storage_model::{CodecError,PersistedLogId};
use crate::state_model::GroupPlacementIdentity;
use serde::{Serialize,Deserialize};
use sha2::{Digest,Sha256};
use std::collections::BTreeSet;
pub const ROOT_DIRECTORY_SCOPE:&[u8]=b"system/root-directory/v1";
const DIRECTORY_INTENT:&[u8]=b"PANGROVA-META-DIRECTORY-INTENT-V1\0";
fn digest(kind:&[u8],body:&[u8])->[u8;32]{let mut h=Sha256::new();h.update(DIRECTORY_INTENT);h.update(kind);h.update([0]);h.update(body);h.finalize().into()}
fn nonzero(v:&[u8;32])->Result<(),CodecError>{if *v==[0;32]{Err(CodecError::Bounds)}else{Ok(())}}
fn exact_id(id:&[u8])->Result<(),CodecError>{opaque(id)}
fn put_u64(p:&mut Vec<u8>,v:u64){p.extend(v.to_be_bytes())}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ReplicaNode{pub placement:GroupPlacementIdentity,pub voter:bool,pub failure_domain:String,pub peer_endpoint:String,pub peer_certificate_sha256:[u8;32]}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct GroupDescriptor{
 pub cluster_incarnation:Vec<u8>,pub group_id:Vec<u8>,pub replica_nodes:Vec<ReplicaNode>,
 pub membership_revision:u64,pub minimum_distinct_voter_domains:u8,pub capability_set:u64,
}
impl GroupDescriptor{
 /// Stable qualified placement (1/3/5 voters); actual joint-consensus
 /// membership changes must remain committed by OpenRaft, not this codec.
 pub fn validate(&self)->Result<(),CodecError>{
  exact_id(&self.cluster_incarnation)?;exact_id(&self.group_id)?;
  if self.membership_revision==0||self.replica_nodes.is_empty()||self.replica_nodes.len()>32{return Err(CodecError::Bounds)}
  let mut last=None;let mut domains=BTreeSet::new();let mut certs=BTreeSet::new();let mut endpoints=BTreeSet::new();let mut voters=0;
  for node in &self.replica_nodes{
    let id=node.placement.node_id;
    if last.is_some_and(|n|n>=id)||node.placement.cluster_incarnation!=self.cluster_incarnation||node.placement.group_id!=self.group_id{return Err(CodecError::Inconsistent)}
    node.placement.encode()?;text(&node.peer_endpoint)?;text(&node.failure_domain)?;nonzero(&node.peer_certificate_sha256)?;
    if !certs.insert(node.peer_certificate_sha256)||!endpoints.insert(&node.peer_endpoint){return Err(CodecError::Inconsistent)}
    if node.voter{voters+=1;domains.insert(&node.failure_domain);}
    last=Some(id);
  }
  if ![1usize,3,5].contains(&voters)||self.minimum_distinct_voter_domains==0||usize::from(self.minimum_distinct_voter_domains)>voters||domains.len()<usize::from(self.minimum_distinct_voter_domains){return Err(CodecError::Inconsistent)}Ok(())
 }
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum CoverageRange{SingletonSystem,Bounded{lower:Vec<u8>,upper:Vec<u8>},OpenEnded{lower:Vec<u8>}}
impl CoverageRange{
 fn validate(&self)->Result<(),CodecError>{match self{Self::SingletonSystem=>Ok(()),Self::Bounded{lower,upper}=>{if lower.len()>128||upper.is_empty()||upper.len()>128||lower>=upper{return Err(CodecError::Bounds)}Ok(())},Self::OpenEnded{lower}=>{if lower.len()>128{return Err(CodecError::Bounds)}Ok(())}}}
}
#[derive(Clone,Copy,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum RouteState{Active,Prepared,Copying,CaughtUp,Frozen,Installed,Switched}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct ScopeRoute{
 pub cluster_incarnation:Vec<u8>,pub stable_scope_id:Vec<u8>,pub parent_id:Option<Vec<u8>>,pub coverage:CoverageRange,
 pub home_group_id:Vec<u8>,pub owner_epoch:u64,pub directory_revision:u64,pub authority_epoch:u64,
 pub state:RouteState,pub transfer_id:Option<Vec<u8>>,
}
impl ScopeRoute{
 pub fn validate(&self)->Result<(),CodecError>{
  exact_id(&self.cluster_incarnation)?;exact_id(&self.stable_scope_id)?;exact_id(&self.home_group_id)?;self.coverage.validate()?;
  if self.owner_epoch==0||self.directory_revision==0||self.authority_epoch==0{return Err(CodecError::Bounds)}
  if let Some(p)=&self.parent_id{exact_id(p)?;if p==&self.stable_scope_id{return Err(CodecError::Inconsistent)}}
  if let Some(t)=&self.transfer_id{exact_id(t)?;}
  if self.state!=RouteState::Active&&self.transfer_id.is_none(){return Err(CodecError::Inconsistent)}
  if [crate::worker_model::WORKER_REGISTRY_SCOPE,crate::coordinator_model::COORDINATOR_REGISTRY_SCOPE,ROOT_DIRECTORY_SCOPE].contains(&self.stable_scope_id.as_slice())&&self.coverage!=CoverageRange::SingletonSystem{return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn binding(&self)->Result<MetaScopeRoute,CodecError>{self.validate()?;Ok(MetaScopeRoute{cluster_incarnation:self.cluster_incarnation.clone(),group_id:self.home_group_id.clone(),scope_id:self.stable_scope_id.clone(),owner_epoch:self.owner_epoch,directory_revision:self.directory_revision,authority_epoch:self.authority_epoch})}
 /// The old source remains the sole ordinary writer during capture/copy.
 /// A SWITCHED route is deliberately unavailable until target activation.
 pub fn permits_ordinary(&self,request:&MetaScopeRoute)->Result<bool,CodecError>{
  Ok(matches!(self.state,RouteState::Active|RouteState::Prepared|RouteState::Copying|RouteState::CaughtUp)&&&self.binding()?==request)
 }
}
/// Full actual advanced LogId and exact immutable record hash. This struct
/// alone proves no quorum; only trusted verifier may admit it to commands.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct VerifiedCommitWitness{pub cluster_incarnation:Vec<u8>,pub group_id:Vec<u8>,pub membership_revision:u64,pub log_id:PersistedLogId,pub record_digest:[u8;32]}
impl VerifiedCommitWitness{
 fn verify(&self,descriptor:&GroupDescriptor,record:[u8;32])->Result<(),CodecError>{
  descriptor.validate()?;nonzero(&self.record_digest)?;
  if self.cluster_incarnation!=descriptor.cluster_incarnation||self.group_id!=descriptor.group_id||self.membership_revision!=descriptor.membership_revision||self.record_digest!=record||self.log_id.index==0{return Err(CodecError::Inconsistent)}Ok(())
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SnapshotWitness{pub base_revision:u64,pub base_sequence:u64,pub manifest_digest:[u8;32],pub semantic_digest:[u8;32],pub commit:VerifiedCommitWitness}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct DeltaWitness{pub previous_sequence:u64,pub last_sequence:u64,pub source_revision:u64,pub semantic_digest:[u8;32],pub transaction_group_digest:[u8;32],pub commit:VerifiedCommitWitness}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct FreezeWitness{pub final_revision:u64,pub previous_sequence:u64,pub final_sequence:u64,pub tail_transaction_group_digest:Option<[u8;32]>,pub semantic_digest:[u8;32],pub original_safety_digest:[u8;32],pub commit:VerifiedCommitWitness}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct InstallWitness{pub source_final_revision:u64,pub source_final_sequence:u64,pub semantic_digest:[u8;32],pub commit:VerifiedCommitWitness}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ActivationWitness{pub switched_directory_revision:u64,pub installed_record_digest:[u8;32],pub commit:VerifiedCommitWitness}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RetentionWitness{pub archive_and_history_digest:[u8;32],pub resolved_unknown_and_hold_digest:[u8;32],pub commit:VerifiedCommitWitness}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum TransferStatus{Prepared,Copying,CaughtUp,Frozen,Installed,Switched,Active,Retired}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Transfer{
 pub transfer_id:Vec<u8>,pub scope_id:Vec<u8>,pub cluster_incarnation:Vec<u8>,pub old_group:Vec<u8>,pub new_group:Vec<u8>,
 pub old_epoch:u64,pub new_epoch:u64,pub authority_epoch:u64,pub prepare_directory_revision:u64,pub required_capabilities:u64,pub scope_graph_digest:[u8;32],
 pub status:TransferStatus,pub snapshot:Option<SnapshotWitness>,pub delta:Option<DeltaWitness>,pub freeze:Option<FreezeWitness>,
 pub install:Option<InstallWitness>,pub activation:Option<ActivationWitness>,pub retirement:Option<RetentionWitness>,
}
impl Transfer{
 fn frame(&self)->Result<Vec<u8>,CodecError>{
  let mut p=Vec::new();for id in [&self.transfer_id,&self.scope_id,&self.cluster_incarnation,&self.old_group,&self.new_group]{exact_id(id)?;framed(&mut p,id)?;}
  if self.old_group==self.new_group||self.old_epoch==0||self.authority_epoch==0||self.prepare_directory_revision==0||self.old_epoch.checked_add(1)!=Some(self.new_epoch){return Err(CodecError::Inconsistent)}
  nonzero(&self.scope_graph_digest)?;put_u64(&mut p,self.old_epoch);put_u64(&mut p,self.new_epoch);put_u64(&mut p,self.authority_epoch);put_u64(&mut p,self.prepare_directory_revision);put_u64(&mut p,self.required_capabilities);p.extend(self.scope_graph_digest);Ok(p)
 }
 fn require_current_route(&self,r:&ScopeRoute)->Result<(),CodecError>{
  let (state,group,epoch)=match self.status{
   TransferStatus::Prepared=>(RouteState::Prepared,&self.old_group,self.old_epoch),
   TransferStatus::Copying=>(RouteState::Copying,&self.old_group,self.old_epoch),
   TransferStatus::CaughtUp=>(RouteState::CaughtUp,&self.old_group,self.old_epoch),
   TransferStatus::Frozen=>(RouteState::Frozen,&self.old_group,self.old_epoch),
   TransferStatus::Installed=>(RouteState::Installed,&self.old_group,self.old_epoch),
   TransferStatus::Switched=>(RouteState::Switched,&self.new_group,self.new_epoch),
   TransferStatus::Active|TransferStatus::Retired=>(RouteState::Active,&self.new_group,self.new_epoch),
  };
  if r.state!=state||&r.home_group_id!=group||r.owner_epoch!=epoch||r.authority_epoch!=self.authority_epoch||r.directory_revision<self.prepare_directory_revision||r.transfer_id.as_ref()!=Some(&self.transfer_id)||r.stable_scope_id!=self.scope_id||r.cluster_incarnation!=self.cluster_incarnation{return Err(CodecError::Inconsistent)}
  Ok(())
 }
 pub fn proof_digest(&self,kind:&[u8],fields:&[u8])->Result<[u8;32],CodecError>{let mut p=self.frame()?;p.extend(fields);Ok(digest(kind,&p))}
 fn require_groups(&self,source:&GroupDescriptor,target:&GroupDescriptor)->Result<(),CodecError>{
  source.validate()?;target.validate()?;
  if source.cluster_incarnation!=self.cluster_incarnation||target.cluster_incarnation!=self.cluster_incarnation||source.group_id!=self.old_group||target.group_id!=self.new_group||target.capability_set&self.required_capabilities!=self.required_capabilities{return Err(CodecError::Inconsistent)}Ok(())
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum DirectoryAction{
 Prepare{transfer_id:Vec<u8>,target_group:Vec<u8>,scope_graph_digest:[u8;32],required_capabilities:u64},
 Copy(SnapshotWitness),CatchUp(DeltaWitness),Freeze(FreezeWitness),Install(InstallWitness),
 Switch,Activate(ActivationWitness),Retire(RetentionWitness),
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct DirectoryPlan{pub route:ScopeRoute,pub transfer:Transfer}
fn fields_snapshot(w:&SnapshotWitness)->Vec<u8>{let mut p=Vec::new();put_u64(&mut p,w.base_revision);put_u64(&mut p,w.base_sequence);p.extend(w.manifest_digest);p.extend(w.semantic_digest);p}
fn fields_delta(w:&DeltaWitness)->Vec<u8>{let mut p=Vec::new();put_u64(&mut p,w.previous_sequence);put_u64(&mut p,w.last_sequence);put_u64(&mut p,w.source_revision);p.extend(w.semantic_digest);p.extend(w.transaction_group_digest);p}
fn fields_freeze(w:&FreezeWitness)->Vec<u8>{let mut p=Vec::new();put_u64(&mut p,w.final_revision);put_u64(&mut p,w.previous_sequence);put_u64(&mut p,w.final_sequence);if let Some(tail)=w.tail_transaction_group_digest{p.push(1);p.extend(tail)}else{p.push(0)}p.extend(w.semantic_digest);p.extend(w.original_safety_digest);p}
fn fields_install(w:&InstallWitness)->Vec<u8>{let mut p=Vec::new();put_u64(&mut p,w.source_final_revision);put_u64(&mut p,w.source_final_sequence);p.extend(w.semantic_digest);p}
fn fields_activation(w:&ActivationWitness)->Vec<u8>{let mut p=Vec::new();put_u64(&mut p,w.switched_directory_revision);p.extend(w.installed_record_digest);p}
fn fields_retire(w:&RetentionWitness)->Vec<u8>{let mut p=Vec::new();p.extend(w.archive_and_history_digest);p.extend(w.resolved_unknown_and_hold_digest);p}
/// Root directory CAS plan; caller supplies exact current typed objects and
/// actual authenticated proofs from their original group owners. Commit
/// route+transfer+receipt in the one root state machine, never separate.
pub fn plan_directory(current:&ScopeRoute,existing:Option<&Transfer>,expected:&MetaScopeRoute,
 source:&GroupDescriptor,target:&GroupDescriptor,action:&DirectoryAction,next_directory_revision:u64)->Result<DirectoryPlan,CodecError>{
 current.validate()?;if &current.binding()?!=expected||next_directory_revision<=current.directory_revision{return Err(CodecError::Inconsistent)}
 let mut route=current.clone();let mut t=if let DirectoryAction::Prepare{transfer_id,target_group,scope_graph_digest,required_capabilities}=action{
   if current.state!=RouteState::Active||existing.is_some_and(|t|t.status!=TransferStatus::Retired||t.transfer_id==*transfer_id||t.require_current_route(current).is_err())||target_group!=&target.group_id||source.group_id!=current.home_group_id{return Err(CodecError::Inconsistent)}
   let transfer=Transfer{transfer_id:transfer_id.clone(),scope_id:current.stable_scope_id.clone(),cluster_incarnation:current.cluster_incarnation.clone(),old_group:source.group_id.clone(),new_group:target_group.clone(),old_epoch:current.owner_epoch,new_epoch:current.owner_epoch.checked_add(1).ok_or(CodecError::Bounds)?,authority_epoch:current.authority_epoch,prepare_directory_revision:next_directory_revision,required_capabilities:*required_capabilities,scope_graph_digest:*scope_graph_digest,status:TransferStatus::Prepared,snapshot:None,delta:None,freeze:None,install:None,activation:None,retirement:None};
   transfer.frame()?;transfer.require_groups(source,target)?;route.transfer_id=Some(transfer_id.clone());route.state=RouteState::Prepared;route.directory_revision=next_directory_revision;route.validate()?;return Ok(DirectoryPlan{route,transfer})
 }else{existing.cloned().ok_or(CodecError::Inconsistent)?};
 t.frame()?;t.require_groups(source,target)?;
 t.require_current_route(current)?;
 match action{
  DirectoryAction::Prepare{..}=>return Err(CodecError::Inconsistent),
  DirectoryAction::Copy(w)=>{if t.status!=TransferStatus::Prepared||w.base_revision==0||w.commit.log_id.index!=w.base_revision{return Err(CodecError::Inconsistent)}nonzero(&w.manifest_digest)?;nonzero(&w.semantic_digest)?;w.commit.verify(source,t.proof_digest(b"snapshot",&fields_snapshot(w))?)?;t.snapshot=Some(w.clone());t.status=TransferStatus::Copying;route.state=RouteState::Copying;}
  DirectoryAction::CatchUp(w)=>{if !matches!(t.status,TransferStatus::Copying|TransferStatus::CaughtUp){return Err(CodecError::Inconsistent)}let s=t.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;let prior=t.delta.as_ref().map_or(s.base_sequence,|d|d.last_sequence);let prior_rev=t.delta.as_ref().map_or(s.base_revision,|d|d.source_revision);
    if w.previous_sequence!=prior||w.last_sequence<=prior||w.source_revision<=prior_rev||w.commit.log_id.index!=w.source_revision{return Err(CodecError::Inconsistent)}nonzero(&w.semantic_digest)?;nonzero(&w.transaction_group_digest)?;w.commit.verify(source,t.proof_digest(b"delta",&fields_delta(w))?)?;t.delta=Some(w.clone());t.status=TransferStatus::CaughtUp;route.state=RouteState::CaughtUp;}
  DirectoryAction::Freeze(w)=>{if !matches!(t.status,TransferStatus::Copying|TransferStatus::CaughtUp){return Err(CodecError::Inconsistent)}let s=t.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;let prior=t.delta.as_ref().map_or(s.base_sequence,|d|d.last_sequence);let prior_rev=t.delta.as_ref().map_or(s.base_revision,|d|d.source_revision);
    if w.previous_sequence!=prior||w.final_sequence<prior||w.final_revision<=prior_rev||w.commit.log_id.index!=w.final_revision||(w.final_sequence>prior)!=w.tail_transaction_group_digest.is_some(){return Err(CodecError::Inconsistent)}nonzero(&w.semantic_digest)?;nonzero(&w.original_safety_digest)?;if let Some(tail)=&w.tail_transaction_group_digest{nonzero(tail)?;}w.commit.verify(source,t.proof_digest(b"freeze",&fields_freeze(w))?)?;t.freeze=Some(w.clone());t.status=TransferStatus::Frozen;route.state=RouteState::Frozen;}
  DirectoryAction::Install(w)=>{if t.status!=TransferStatus::Frozen{return Err(CodecError::Inconsistent)}let f=t.freeze.as_ref().ok_or(CodecError::Inconsistent)?;if w.source_final_revision!=f.final_revision||w.source_final_sequence!=f.final_sequence||w.semantic_digest!=f.semantic_digest{return Err(CodecError::Inconsistent)}w.commit.verify(target,t.proof_digest(b"install",&fields_install(w))?)?;t.install=Some(w.clone());t.status=TransferStatus::Installed;route.state=RouteState::Installed;}
  DirectoryAction::Switch=>{if t.status!=TransferStatus::Installed||t.freeze.is_none()||t.install.is_none()||current.home_group_id!=t.old_group||current.owner_epoch!=t.old_epoch{return Err(CodecError::Inconsistent)}route.home_group_id=t.new_group.clone();route.owner_epoch=t.new_epoch;route.state=RouteState::Switched;t.status=TransferStatus::Switched;}
  DirectoryAction::Activate(w)=>{if t.status!=TransferStatus::Switched||current.home_group_id!=t.new_group||current.owner_epoch!=t.new_epoch||w.switched_directory_revision!=current.directory_revision||w.installed_record_digest!=t.install.as_ref().ok_or(CodecError::Inconsistent)?.commit.record_digest{return Err(CodecError::Inconsistent)}w.commit.verify(target,t.proof_digest(b"activate",&fields_activation(w))?)?;t.activation=Some(w.clone());t.status=TransferStatus::Active;route.state=RouteState::Active;}
  DirectoryAction::Retire(w)=>{if t.status!=TransferStatus::Active||current.home_group_id!=t.new_group||current.owner_epoch!=t.new_epoch{return Err(CodecError::Inconsistent)}nonzero(&w.archive_and_history_digest)?;nonzero(&w.resolved_unknown_and_hold_digest)?;w.commit.verify(source,t.proof_digest(b"retire",&fields_retire(w))?)?;t.retirement=Some(w.clone());t.status=TransferStatus::Retired;route.state=RouteState::Active;}
 }
 route.directory_revision=next_directory_revision;route.validate()?;t.require_current_route(&route)?;Ok(DirectoryPlan{route,transfer:t})
}
/// Domain-specific root transaction intent. Exact stable operation ID and
/// digest are persisted through the shared receipt mechanism on integration.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct DirectoryCommand{pub operation_id:Vec<u8>,pub route:MetaScopeRoute,pub effective_subject:Vec<u8>,pub required_capabilities:u64,pub absolute_deadline:InstantValue,pub action:DirectoryAction}
impl DirectoryCommand{
 pub fn canonical_intent_digest(&self)->Result<[u8;32],CodecError>{
  exact_id(&self.operation_id)?;exact_id(&self.effective_subject)?;self.route.validate()?;self.absolute_deadline.validate()?;
  let mut p=Vec::new();framed(&mut p,&self.operation_id)?;framed(&mut p,&self.route.cluster_incarnation)?;framed(&mut p,&self.route.group_id)?;framed(&mut p,&self.route.scope_id)?;put_u64(&mut p,self.route.authority_epoch);put_u64(&mut p,self.route.owner_epoch);put_u64(&mut p,self.route.directory_revision);framed(&mut p,&self.effective_subject)?;put_u64(&mut p,self.required_capabilities);self.absolute_deadline.append(&mut p);
  // Typed action digest includes exact immutable proof record and full
  // producing group/log identity. No generic deserialization or arbitrary KV.
  let proof=|p:&mut Vec<u8>,w:&VerifiedCommitWitness|->Result<(),CodecError>{for id in [&w.cluster_incarnation,&w.group_id]{framed(p,id)?;}put_u64(p,w.membership_revision);w.log_id.append_payload(p);p.extend(w.record_digest);Ok(())};
  match &self.action{
   DirectoryAction::Prepare{transfer_id,target_group,scope_graph_digest,required_capabilities}=>{p.push(1);framed(&mut p,transfer_id)?;framed(&mut p,target_group)?;p.extend(scope_graph_digest);put_u64(&mut p,*required_capabilities)},
   DirectoryAction::Copy(w)=>{p.push(2);p.extend(fields_snapshot(w));proof(&mut p,&w.commit)?},
   DirectoryAction::CatchUp(w)=>{p.push(3);p.extend(fields_delta(w));proof(&mut p,&w.commit)?},
   DirectoryAction::Freeze(w)=>{p.push(4);p.extend(fields_freeze(w));proof(&mut p,&w.commit)?},
   DirectoryAction::Install(w)=>{p.push(5);p.extend(fields_install(w));proof(&mut p,&w.commit)?},
   DirectoryAction::Switch=>p.push(6),
   DirectoryAction::Activate(w)=>{p.push(7);p.extend(fields_activation(w));proof(&mut p,&w.commit)?},
   DirectoryAction::Retire(w)=>{p.push(8);p.extend(fields_retire(w));proof(&mut p,&w.commit)?},
  }Ok(digest(b"command",&p))
 }
}
#[cfg(test)]
mod tests{
 use super::*;
 fn g(id:u8)->GroupDescriptor{let cluster=b"cluster".to_vec();let group=vec![id];GroupDescriptor{cluster_incarnation:cluster.clone(),group_id:group.clone(),replica_nodes:(0..3).map(|node|ReplicaNode{placement:GroupPlacementIdentity{cluster_incarnation:cluster.clone(),group_id:group.clone(),node_id:node,storage_generation:1},voter:true,failure_domain:format!("zone-{node}"),peer_endpoint:format!("node-{node}:7443"),peer_certificate_sha256:[(node+1) as u8;32]}).collect(),membership_revision:1,minimum_distinct_voter_domains:3,capability_set:7}}
 fn route()->ScopeRoute{ScopeRoute{cluster_incarnation:b"cluster".to_vec(),stable_scope_id:b"tenant-scope".to_vec(),parent_id:None,coverage:CoverageRange::Bounded{lower:b"a".to_vec(),upper:b"z".to_vec()},home_group_id:vec![1],owner_epoch:1,directory_revision:1,authority_epoch:1,state:RouteState::Active,transfer_id:None}}
 fn proof(g:&GroupDescriptor,index:u64)->VerifiedCommitWitness{VerifiedCommitWitness{cluster_incarnation:g.cluster_incarnation.clone(),group_id:g.group_id.clone(),membership_revision:g.membership_revision,log_id:PersistedLogId{term:2,node_id:1,index},record_digest:[1;32]}}
 fn step(p:&DirectoryPlan,a:DirectoryAction,s:&GroupDescriptor,t:&GroupDescriptor)->Result<DirectoryPlan,CodecError>{plan_directory(&p.route,Some(&p.transfer),&p.route.binding().unwrap(),s,t,&a,p.route.directory_revision+1)}
 #[test]fn no_double_active_complete_exact_transfer(){
  let s=g(1);let t=g(2);let r=route();let binding=r.binding().unwrap();
  let p=plan_directory(&r,None,&binding,&s,&t,&DirectoryAction::Prepare{transfer_id:b"transfer".to_vec(),target_group:vec![2],scope_graph_digest:[3;32],required_capabilities:3},2).unwrap();assert!(p.route.permits_ordinary(&p.route.binding().unwrap()).unwrap());assert!(!p.route.permits_ordinary(&binding).unwrap());
  let mut copy=SnapshotWitness{base_revision:10,base_sequence:5,manifest_digest:[4;32],semantic_digest:[5;32],commit:proof(&s,10)};copy.commit.record_digest=p.transfer.proof_digest(b"snapshot",&fields_snapshot(&copy)).unwrap();
  let mut wrong=p.route.clone();wrong.authority_epoch+=1;
  assert!(plan_directory(&wrong,Some(&p.transfer),&wrong.binding().unwrap(),&s,&t,&DirectoryAction::Copy(copy.clone()),3).is_err());
  let mut wrong=p.route.clone();wrong.state=RouteState::Frozen;
  assert!(plan_directory(&wrong,Some(&p.transfer),&wrong.binding().unwrap(),&s,&t,&DirectoryAction::Copy(copy.clone()),3).is_err());
  let mut wrong=p.route.clone();wrong.home_group_id=t.group_id.clone();
  assert!(plan_directory(&wrong,Some(&p.transfer),&wrong.binding().unwrap(),&s,&t,&DirectoryAction::Copy(copy.clone()),3).is_err());
  let p=step(&p,DirectoryAction::Copy(copy),&s,&t).unwrap();
  let mut delta=DeltaWitness{previous_sequence:5,last_sequence:7,source_revision:12,semantic_digest:[6;32],transaction_group_digest:[7;32],commit:proof(&s,12)};delta.commit.record_digest=p.transfer.proof_digest(b"delta",&fields_delta(&delta)).unwrap();
  let mut gap=delta.clone();gap.previous_sequence=4;assert!(step(&p,DirectoryAction::CatchUp(gap),&s,&t).is_err());let p=step(&p,DirectoryAction::CatchUp(delta),&s,&t).unwrap();
  let mut freeze=FreezeWitness{final_revision:13,previous_sequence:7,final_sequence:7,tail_transaction_group_digest:None,semantic_digest:[8;32],original_safety_digest:[9;32],commit:proof(&s,13)};freeze.commit.record_digest=p.transfer.proof_digest(b"freeze",&fields_freeze(&freeze)).unwrap();let mut missing=freeze.clone();missing.final_sequence=8;missing.commit.record_digest=p.transfer.proof_digest(b"freeze",&fields_freeze(&missing)).unwrap();assert!(step(&p,DirectoryAction::Freeze(missing),&s,&t).is_err());let p=step(&p,DirectoryAction::Freeze(freeze),&s,&t).unwrap();
  assert!(!p.route.permits_ordinary(&p.route.binding().unwrap()).unwrap());assert!(step(&p,DirectoryAction::Switch,&s,&t).is_err());
  let mut install=InstallWitness{source_final_revision:13,source_final_sequence:7,semantic_digest:[8;32],commit:proof(&t,3)};install.commit.record_digest=p.transfer.proof_digest(b"install",&fields_install(&install)).unwrap();let mut wrong=install.clone();wrong.semantic_digest=[7;32];assert!(step(&p,DirectoryAction::Install(wrong),&s,&t).is_err());let p=step(&p,DirectoryAction::Install(install),&s,&t).unwrap();
  let p=step(&p,DirectoryAction::Switch,&s,&t).unwrap();assert_eq!(p.route.home_group_id,vec![2]);assert_eq!(p.route.owner_epoch,2);assert!(!p.route.permits_ordinary(&p.route.binding().unwrap()).unwrap());
  let mut activate=ActivationWitness{switched_directory_revision:p.route.directory_revision,installed_record_digest:p.transfer.install.as_ref().unwrap().commit.record_digest,commit:proof(&t,4)};activate.commit.record_digest=p.transfer.proof_digest(b"activate",&fields_activation(&activate)).unwrap();let p=step(&p,DirectoryAction::Activate(activate),&s,&t).unwrap();assert!(p.route.permits_ordinary(&p.route.binding().unwrap()).unwrap());assert!(!p.route.permits_ordinary(&binding).unwrap());
  let mut retire=RetentionWitness{archive_and_history_digest:[1;32],resolved_unknown_and_hold_digest:[2;32],commit:proof(&s,14)};retire.commit.record_digest=p.transfer.proof_digest(b"retire",&fields_retire(&retire)).unwrap();let p=step(&p,DirectoryAction::Retire(retire),&s,&t).unwrap();assert_eq!(p.transfer.status,TransferStatus::Retired);assert_eq!(p.route.home_group_id,vec![2]);assert!(p.route.permits_ordinary(&p.route.binding().unwrap()).unwrap());
 }
 #[test]fn reject_wrong_group_cluster_scope_and_unqualified_placement(){
   let s=g(1);let mut t=g(2);let r=route();let expected=r.binding().unwrap();let a=DirectoryAction::Prepare{transfer_id:b"t".to_vec(),target_group:vec![2],scope_graph_digest:[1;32],required_capabilities:4};
   t.replica_nodes[1].failure_domain=t.replica_nodes[0].failure_domain.clone();assert!(plan_directory(&r,None,&expected,&s,&t,&a,2).is_err());
   let t=g(2);let mut stale=expected.clone();stale.directory_revision+=1;assert!(plan_directory(&r,None,&stale,&s,&t,&a,2).is_err());
   let mut t=g(2);t.capability_set=1;assert!(plan_directory(&r,None,&expected,&s,&t,&a,2).is_err());
   let mut t=g(2);t.cluster_incarnation=b"foreign".to_vec();assert!(plan_directory(&r,None,&expected,&s,&t,&a,2).is_err());
 }
 #[test]fn no_duplicate_peer_principal_or_endpoint_and_all_system_scopes_singleton(){
  let mut source=g(1);source.replica_nodes[1].peer_certificate_sha256=source.replica_nodes[0].peer_certificate_sha256;
  assert!(source.validate().is_err());
  let mut source=g(1);source.replica_nodes[1].peer_endpoint=source.replica_nodes[0].peer_endpoint.clone();
  assert!(source.validate().is_err());
  for scope in [crate::worker_model::WORKER_REGISTRY_SCOPE,crate::coordinator_model::COORDINATOR_REGISTRY_SCOPE,ROOT_DIRECTORY_SCOPE]{
   let mut r=route();r.stable_scope_id=scope.to_vec();assert!(r.validate().is_err());r.coverage=CoverageRange::SingletonSystem;assert!(r.validate().is_ok());
  }
 }

}
