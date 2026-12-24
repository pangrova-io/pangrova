//! The actual canonical internal ExecutionAnchor RPC. It has no generic KV
//! or caller actor, and uses the same selected live Raft owners.
use meta_protocol::{rpc as wire,command_model::{MetaScopeRoute,InstantValue}};
use meta_raft::{node::RunningGroup,state_machine::{ReadOutcome,ReadFailure,ReadRequest,TrustedReadClock,read_deadline::{ReadDeadline,DeadlineFailure}}};
use std::{collections::BTreeMap,sync::Arc,io};
use tokio::sync::Semaphore;
use tonic::{Request,Response,Status};

pub(super) fn invalid(name:&str)->Status{Status::invalid_argument(name.to_owned())}
pub(super) fn required<T>(v:Option<T>,name:&str)->Result<T,Status>{v.ok_or_else(||invalid(name))}
pub(super) fn route(w:wire::ReadRoute)->Result<MetaScopeRoute,Status>{
 let r=MetaScopeRoute{cluster_incarnation:w.cluster_incarnation,group_id:w.group_id,scope_id:w.scope_id,owner_epoch:required(w.owner_epoch,"owner epoch presence")?,directory_revision:required(w.directory_revision,"directory revision presence")?,authority_epoch:required(w.authority_epoch,"authority epoch presence")?};
 r.validate().map_err(|_|invalid("invalid exact route"))?;Ok(r)
}
pub(super) fn time(w:wire::AnchorInstant)->Result<InstantValue,Status>{
 let t=InstantValue{epoch_second:required(w.epoch_second,"epoch second presence")?,nano:required(w.nano,"nano presence")?};t.validate().map_err(|_|invalid("invalid exact time"))?;Ok(t)
}
pub(super) fn wire_route(r:MetaScopeRoute)->wire::ReadRoute{wire::ReadRoute{cluster_incarnation:r.cluster_incarnation,group_id:r.group_id,scope_id:r.scope_id,owner_epoch:Some(r.owner_epoch),directory_revision:Some(r.directory_revision),authority_epoch:Some(r.authority_epoch)}}
pub(super) fn wire_time(t:InstantValue)->wire::AnchorInstant{wire::AnchorInstant{epoch_second:Some(t.epoch_second),nano:Some(t.nano)}}
fn encode(outcome:ReadOutcome)->wire::ReadCurrentExecutionAnchorResponse{
 use wire::{read_current_execution_anchor_response::Result as W,current_anchor_observation::Value,current_anchor_unavailable::Reason};
 let result=match outcome{
  ReadOutcome::Unavailable(reason)=>W::Unavailable(wire::CurrentAnchorUnavailable{reason:match reason{ReadFailure::NoQuorum=>Reason::NoQuorum,ReadFailure::Unavailable=>Reason::Unavailable,ReadFailure::StaleRoute=>Reason::StaleRoute,ReadFailure::PermissionDenied=>Reason::PermissionDenied,ReadFailure::DeadlineExceeded=>Reason::DeadlineExceeded} as i32}),
  ReadOutcome::Observation{route,execution_id,applied_revision,observed_at,live}=>W::Observation(wire::CurrentAnchorObservation{route:Some(wire_route(route)),execution_id,applied_revision:Some(applied_revision),observed_at:Some(wire_time(observed_at)),value:Some(match live{None=>Value::Absent(wire::CurrentAnchorAbsent{}),Some(a)=>Value::Live(wire::CurrentExecutionAnchor{execution_id:a.execution_id,owner_id:a.owner_id,owner_incarnation:a.owner_incarnation,fencing_token:Some(a.fencing_token),acquired_at:Some(wire_time(a.acquired_at)),expires_at:Some(wire_time(a.expires_at))})})}),
 };wire::ReadCurrentExecutionAnchorResponse{result:Some(result)}
}
pub struct AnchorService{root:Arc<RunningGroup>,groups:BTreeMap<Vec<u8>,Arc<RunningGroup>>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>}
impl AnchorService{
 /// The supervisor supplies only its authenticated, already recovered
 /// actual group handles. A stale/missing local group is unavailable; never
 /// redirect to an arbitrary requester-provided endpoint. Fresh root
 /// routing is rechecked by the actual read, including the registry group.
 pub fn new(root:Arc<RunningGroup>,groups:Vec<Arc<RunningGroup>>,max_groups:usize,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>)->io::Result<Self>{
  let cluster=&root.placement().cluster_incarnation;
  if max_groups==0||groups.is_empty()||groups.len()>max_groups||admission.is_closed(){return Err(io::Error::other("invalid exact anchor host authority"))}
  let mut map=BTreeMap::new();for group in groups{if group.placement().cluster_incarnation!=*cluster||map.insert(group.placement().group_id.clone(),group).is_some(){return Err(io::Error::other("duplicate or foreign actual group"))}}
  // Prevent supplying two actual local owners for the same placement.
  for group in [&root]{if map.get(&group.placement().group_id).is_none_or(|owned|!Arc::ptr_eq(owned,group)){return Err(io::Error::other("authority group not the exact owned host group"))}}
  Ok(Self{root,groups:map,clock,admission})
 }
 pub fn into_server(self)->wire::execution_anchor_read_service_server::ExecutionAnchorReadServiceServer<Self>{
  wire::execution_anchor_read_service_server::ExecutionAnchorReadServiceServer::new(self).max_decoding_message_size(16*1024).max_encoding_message_size(16*1024)
 }

}
#[tonic::async_trait]
impl wire::execution_anchor_read_service_server::ExecutionAnchorReadService for AnchorService{
 async fn read_current_execution_anchor(&self,request:Request<wire::ReadCurrentExecutionAnchorRequest>)->Result<Response<wire::ReadCurrentExecutionAnchorResponse>,Status>{
  let cert=super::peer_service::certificate(&request)?;let w=request.into_inner();let route=route(required(w.route,"route presence")?)?;
  let request=ReadRequest{route:route.clone(),execution_id:w.execution_id,absolute_deadline:time(required(w.absolute_deadline,"absolute deadline presence")?)?,minimum_applied_revision:w.minimum_applied_revision};
  if request.minimum_applied_revision==Some(0)||meta_protocol::state_model::anchor_key(1,&route.scope_id,&request.execution_id).is_err(){return Err(invalid("invalid exact anchor identity or revision"))}
  let Ok(_permit)=self.admission.try_acquire()else{return Ok(Response::new(encode(ReadOutcome::Unavailable(ReadFailure::Unavailable))))};
  let now=match self.clock.now(){Ok(t)=>t,Err(_)=>return Ok(Response::new(encode(ReadOutcome::Unavailable(ReadFailure::Unavailable))))};
  let deadline=match ReadDeadline::start(now,request.absolute_deadline){Ok(v)=>v,Err(DeadlineFailure::Exceeded)=>return Ok(Response::new(encode(ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded)))),Err(DeadlineFailure::ClockRegressed)=>return Ok(Response::new(encode(ReadOutcome::Unavailable(ReadFailure::Unavailable))))};
  let current_registry=match self.root.read_directory_scope(meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec(),deadline,self.clock.clone()).await{Ok(r)=>r,Err(e)=>return Ok(Response::new(encode(ReadOutcome::Unavailable(e))))};
  let Some(registry)=self.groups.get(&current_registry.home_group_id)else{return Ok(Response::new(encode(ReadOutcome::Unavailable(ReadFailure::Unavailable))))};
  let Some(target)=self.groups.get(&route.group_id)else{return Ok(Response::new(encode(ReadOutcome::Unavailable(ReadFailure::StaleRoute))))};
  let outcome=target.read_current_execution_anchor(&self.root,registry,request,cert,deadline,self.clock.clone()).await;
  Ok(Response::new(encode(outcome)))
 }
}
