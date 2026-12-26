//! Sole generated Worker Registry service over actual selected owners. List
//! continuations are one-use; watches never retain a Raft writer or a cache.
use std::{collections::BTreeMap,io,sync::{Arc,Mutex}};
use meta_protocol::{rpc as wire,command_model::{MetaScopeRoute,InstantValue,TypedResponse},worker_model::WORKER_REGISTRY_SCOPE,worker_telemetry_model::WorkerSoftTelemetryStamp,watch_model::WatchChange};
use meta_raft::{node::RunningGroup,state_machine::{check_publication,ReadFailure,TrustedReadClock,WorkerPoint,WorkerPointRequest,WorkerListRequest,WorkerListLimits,WorkerListSession,WorkerWatchRequest,WorkerOperationStatus,WorkerTelemetryRequest,WorkerPrivatePeerRequest,read_deadline::ReadDeadline}};
use prost::Message;
use tonic::{Request,Response,Status};
use tokio::sync::{Semaphore,mpsc};
use super::{codec::{required,invalid,route,time},worker_registry_codec as c,worker_soft_telemetry::WorkerSoftTelemetryStore,read_cursor_seal::ReadCursorSeal};
const WIRE_MAX:usize=8*1024*1024;
const WIRE_OVERHEAD:usize=16*1024;
struct SavedList{session:WorkerListSession,certificate:[u8;32],requested_deadline:InstantValue,max_members:usize,max_bytes:usize}
pub struct WorkerRegistryService{root:Arc<RunningGroup>,groups:Arc<BTreeMap<Vec<u8>,Arc<RunningGroup>>>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>,list_slots:Arc<Semaphore>,lists:Arc<Mutex<BTreeMap<[u8;32],SavedList>>>,telemetry:Mutex<WorkerSoftTelemetryStore>,list_max:usize,scan_bytes:usize,seal:Arc<ReadCursorSeal>}
impl WorkerRegistryService{
 pub fn new(root:Arc<RunningGroup>,groups:Vec<Arc<RunningGroup>>,max_groups:usize,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>,list_max:usize,scan_bytes:usize,seal:Arc<ReadCursorSeal>)->io::Result<Self>{
  if groups.is_empty()||groups.len()>max_groups||list_max==0||list_max>1024||scan_bytes==0||admission.is_closed(){return Err(io::Error::other("invalid Worker service capacity"))}
  let mut group_map=BTreeMap::new();for group in groups{if group.placement().cluster_incarnation!=root.placement().cluster_incarnation||group_map.insert(group.placement().group_id.clone(),group).is_some(){return Err(io::Error::other("invalid actual Worker group roster"))}}
  if group_map.get(&root.placement().group_id).is_none_or(|g|!Arc::ptr_eq(g,&root)){return Err(io::Error::other("Worker root is not exact actual host owner"))}
  let lists=Arc::new(Mutex::new(BTreeMap::<[u8;32],SavedList>::new()));let weak=Arc::downgrade(&lists);let trusted=clock.clone();
  let _reaper=tokio::runtime::Handle::try_current().map_err(|_|io::Error::other("Worker session reaper runtime unavailable"))?.spawn(async move{let mut interval=tokio::time::interval(std::time::Duration::from_millis(250));loop{interval.tick().await;let Some(active)=weak.upgrade()else{break};if let Ok(mut m)=active.lock(){match trusted.now(){Err(_)=>m.clear(),Ok(now)=>m.retain(|_,v|v.session.cursor_deadline().check(now,None).is_ok())}};}});
  Ok(Self{root,groups:Arc::new(group_map),clock,admission,list_slots:Arc::new(Semaphore::new(list_max)),lists,telemetry:Mutex::new(WorkerSoftTelemetryStore::new()),list_max,scan_bytes,seal})
 }
 fn target(&self,r:&MetaScopeRoute)->Result<Arc<RunningGroup>,ReadFailure>{if r.scope_id!=WORKER_REGISTRY_SCOPE||r.cluster_incarnation!=self.root.placement().cluster_incarnation{return Err(ReadFailure::StaleRoute)}self.groups.get(&r.group_id).cloned().ok_or(ReadFailure::StaleRoute)}
 async fn coordinator(&self,d:ReadDeadline)->Result<Arc<RunningGroup>,ReadFailure>{let r=self.root.read_directory_scope(meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec(),d,self.clock.clone()).await?;self.groups.get(&r.home_group_id).cloned().ok_or(ReadFailure::Unavailable)}
 fn seal_cursor(&self,mut cursor:wire::WorkerWatchCursor,actor:&meta_raft::state_machine::WorkerReadActorIdentity,observed:InstantValue,expiry:InstantValue,deadline:ReadDeadline)->Result<wire::WorkerWatchCursor,ReadFailure>{cursor.sealed_token=self.seal.issue(&cursor,actor,observed,expiry,self.clock.now().map_err(|_|ReadFailure::Unavailable)?,deadline).map_err(|_|ReadFailure::DeadlineExceeded)?;Ok(cursor)}
 fn clean_lists(&self,lists:&mut BTreeMap<[u8;32],SavedList>){match self.clock.now(){Err(_)=>lists.clear(),Ok(now)=>lists.retain(|_,s|s.session.cursor_deadline().check(now,None).is_ok())}}
}
fn page_limit(n:Option<u32>,max:usize)->Result<usize,Status>{let n=required(n,"page limit")? as usize;if n==0||n>max{return Err(invalid("page limit bounds"))}Ok(n)}
fn bytes_limit(n:Option<u32>)->Result<usize,Status>{let n=page_limit(n,WIRE_MAX)?;if n<=WIRE_OVERHEAD{return Err(invalid("page response capacity"))}Ok(n)}
fn list_error(e:ReadFailure)->wire::ListWorkersResponse{use wire::list_workers_response::Result as R;wire::ListWorkersResponse{result:Some(if e==ReadFailure::StaleRoute{R::ResyncRequired(wire::WorkerResyncRequired{})}else{R::Unavailable(crate::codec::worker_unavailable(e))})}}
fn watch_error(e:ReadFailure)->wire::WatchWorkersResponse{use wire::watch_workers_response::Result as R;wire::WatchWorkersResponse{result:Some(if e==ReadFailure::StaleRoute{R::ResyncRequired(wire::WorkerResyncRequired{})}else{R::Unavailable(crate::codec::worker_unavailable(e))})}}
impl WorkerRegistryService{
 async fn mutate_exact(&self,request:Request<wire::WorkerMutationRequest>,registration:bool)->Result<Response<wire::WorkerMutationResponse>,Status>{
  use wire::worker_mutation_response::Result as R;
  let cert=crate::transport::tls::certificate(&request)?;let(r,intent,digest)=c::mutation(request.into_inner())?;
  if matches!(&intent.action,meta_protocol::worker_model::WorkerAction::Register{..})!=registration{return Err(invalid("wrong exact Worker mutation transport action"))}
  let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;let d=ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;let target=self.target(&r)?;if !Arc::ptr_eq(&target,&self.root){return Err(ReadFailure::StaleRoute)}
   match target.mutate_worker(r,intent,digest,cert,d,self.clock.clone()).await?{TypedResponse::Worker(receipt)=>Ok(R::Receipt(c::receipt(receipt))),TypedResponse::ArchiveUnavailable{..}=>Err(ReadFailure::Unavailable),_=>Err(ReadFailure::Unavailable)}
  }.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));Ok(Response::new(wire::WorkerMutationResponse{result:Some(result)}))
 }
}
#[tonic::async_trait]
impl wire::worker_registry_service_server::WorkerRegistryService for WorkerRegistryService{
 async fn mutate_worker(&self,request:Request<wire::WorkerMutationRequest>)->Result<Response<wire::WorkerMutationResponse>,Status>{self.mutate_exact(request,false).await}
 async fn mutate_worker_registration(&self,request:Request<wire::WorkerMutationRequest>)->Result<Response<wire::WorkerMutationResponse>,Status>{self.mutate_exact(request,true).await}
 async fn resolve_worker_operation(&self,request:Request<wire::ResolveWorkerOperationRequest>)->Result<Response<wire::ResolveWorkerOperationResponse>,Status>{
  use wire::resolve_worker_operation_response::Result as R;let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;let digest=crate::codec::require_sha256_bytes(w.intent_sha256)?;
  let op=w.operation_id;let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;if !Arc::ptr_eq(&target,&self.root){return Err(ReadFailure::StaleRoute)}
   match target.resolve_worker_operation(r,op.clone(),digest,cert,d,self.clock.clone()).await?{WorkerOperationStatus::Receipt(receipt)=>Ok(R::Receipt(c::receipt(receipt))),WorkerOperationStatus::KnownMissing{revision}=>Ok(R::Absent(wire::WorkerReceiptAbsent{cut:Some(c::cut(revision)),operation_id:op,intent_sha256:digest.to_vec()})),WorkerOperationStatus::Unavailable=>Err(ReadFailure::Unavailable)}
  }.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));Ok(Response::new(wire::ResolveWorkerOperationResponse{result:Some(result)}))
 }
 async fn get_worker(&self,request:Request<wire::GetWorkerRequest>)->Result<Response<wire::GetWorkerResponse>,Status>{
  use wire::{get_worker_response::Result as R,worker_point_observation::Value as V};let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;let worker_id=w.worker_id;let expected=w.expected.map(c::fence).transpose()?;let minimum=w.minimum_applied.map(crate::codec::log).transpose()?;
  let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;let coordinator=self.coordinator(d).await?;let request=WorkerPointRequest{route:r,worker_id:worker_id.clone(),expected,minimum};let v=target.read_worker_point(&self.root,&coordinator,request,cert,d,self.clock.clone()).await?;
   let value=match v.point{WorkerPoint::KnownAbsent=>V::Absent(wire::WorkerKnownAbsent{}),WorkerPoint::Fenced{expected}=>V::Fenced(c::fenced(expected)),WorkerPoint::Member(o)=>V::Member(c::member(o.member,o.transport_fenced).map_err(|_|ReadFailure::Unavailable)?)};Ok(R::Observation(wire::WorkerPointObservation{cut:Some(c::cut(v.revision)),worker_id,value:Some(value)}))
  }.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));Ok(Response::new(wire::GetWorkerResponse{result:Some(result)}))
 }
 async fn report_worker_soft_telemetry(&self,request:Request<wire::ReportWorkerSoftTelemetryRequest>)->Result<Response<wire::ReportWorkerSoftTelemetryResponse>,Status>{
  use wire::report_worker_soft_telemetry_response::Result as R;
  let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();
  let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;
  let expected=c::fence(required(w.expected,"expected Worker fence")?)?;
  let sample=c::decode_soft_telemetry(required(w.sample,"worker soft telemetry")?)?;
  let worker_id=expected.identity.worker_id.clone();
  let result=async{
   let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;
   let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;
   let binding=target.report_worker_soft_telemetry(&self.root,r,worker_id,expected,cert,d,self.clock.clone()).await?;
   let accepted={
    let mut store=self.telemetry.lock().map_err(|_|ReadFailure::Unavailable)?;
    check_publication(d,self.clock.as_ref(),binding.observed_at,binding.expires_at)?;
    store.accept(&binding,&sample)
   };
   if !accepted{return Err(ReadFailure::Unavailable)}
   Ok(R::Accepted(wire::WorkerSoftTelemetryAccepted{}))
  }.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));
  Ok(Response::new(wire::ReportWorkerSoftTelemetryResponse{result:Some(result)}))
 }
 async fn read_worker_soft_telemetry(&self,request:Request<wire::ReadWorkerSoftTelemetryRequest>)->Result<Response<wire::ReadWorkerSoftTelemetryResponse>,Status>{
  use wire::read_worker_soft_telemetry_response::Result as R;
  let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();
  let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;
  let worker_id=w.worker_id;
  if worker_id.is_empty()||meta_protocol::worker_model::registration_key_by_id(1,WORKER_REGISTRY_SCOPE,&worker_id).is_err(){return Err(invalid("invalid Worker identity"))}
  let result=async{
   let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;
   let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;let coordinator=self.coordinator(d).await?;
   let auth=target.read_worker_soft_telemetry(&self.root,&coordinator,r,worker_id.clone(),cert,d,self.clock.clone()).await?;
   let mut revision=auth.revision;
   let mut store=self.telemetry.lock().map_err(|_|ReadFailure::Unavailable)?;
   check_publication(d,self.clock.as_ref(),auth.reauthorized_at,revision.expires_at)?;
   match auth.member{
    None=>{store.remove(&worker_id);Ok(R::Absent(wire::WorkerSoftTelemetryAbsent{cut:Some(c::cut(revision)),worker_id}))},
    Some(member)=>{
     let binding=WorkerSoftTelemetryStamp{route:revision.route.clone(),generation:revision.generation,activation_version:revision.activation_version,applied:revision.applied,observed_at:revision.observed_at,expires_at:revision.expires_at,worker_id:worker_id.clone(),fence:member.lease.fence.clone(),static_revision:member.lease.registration_revision,static_record_sha256:member.lease.registration_record_sha256,lease_revision:member.lease.revision,lease_expires_at:member.lease.expires_at};
     binding.validate().map_err(|_|ReadFailure::Unavailable)?;
     let sample=store.current(&binding);
     drop(store);
     match sample{
      Some((sample,original_expiry))=>{
       revision.expires_at=revision.expires_at.min(original_expiry);
       let sample=c::encode_soft_telemetry(&sample).map_err(|_|ReadFailure::Unavailable)?;
       check_publication(d,self.clock.as_ref(),auth.reauthorized_at,revision.expires_at)?;
       Ok(R::Observation(wire::WorkerSoftTelemetryObservation{cut:Some(c::cut(revision)),lease:Some(c::lease(member.lease)),worker_id,sample:Some(sample)}))
      }
      None=>Ok(R::Absent(wire::WorkerSoftTelemetryAbsent{cut:Some(c::cut(revision)),worker_id})),
     }
    }
   }
  }.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));
  Ok(Response::new(wire::ReadWorkerSoftTelemetryResponse{result:Some(result)}))
 }
 async fn verify_worker_telemetry_peer(&self,request:Request<wire::VerifyWorkerTelemetryPeerRequest>)->Result<Response<wire::VerifyWorkerTelemetryPeerResponse>,Status>{
  use wire::verify_worker_telemetry_peer_response::Result as R;let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;
  let original_leaf_sha256=crate::codec::require_sha256_bytes(w.original_leaf_sha256)?;let expected=c::identity(required(w.expected,"expected original worker")?);
  let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;let coordinator=self.coordinator(d).await?;let v=target.verify_worker_telemetry(&self.root,&coordinator,WorkerTelemetryRequest{route:r,original_leaf_sha256,expected,absolute_deadline:absolute},cert,d,self.clock.clone()).await?;let cut=c::peer_identity_cut(&v);Ok(R::Grant(wire::WorkerTelemetryPeerGrant{cut:Some(cut),lease:Some(c::lease(v.lease)),original_leaf_sha256:v.original_leaf_sha256.to_vec(),root_authority_epoch:Some(v.root_authority_epoch),root_applied:Some(crate::codec::wire_log(v.root_applied)),root_enrollment_revision:Some(v.root_enrollment_revision)}))}.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));Ok(Response::new(wire::VerifyWorkerTelemetryPeerResponse{result:Some(result)}))
 }
 async fn verify_worker_private_peer(&self,request:Request<wire::VerifyWorkerPrivatePeerRequest>)->Result<Response<wire::VerifyWorkerPrivatePeerResponse>,Status>{
  use wire::verify_worker_private_peer_response::Result as R;
  let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();
  let r=route(required(w.route,"private Worker registry route")?)?;let absolute=time(required(w.absolute_deadline,"private peer deadline")?)?;
  let original_leaf_sha256=crate::codec::require_sha256_bytes(w.original_leaf_sha256)?;let expected=w.expected.map(c::identity);
  if !matches!(w.purpose,1|2){return Err(invalid("explicit private existing operation purpose"))}
  let purpose=w.purpose;
  let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;
   let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;let coordinator=self.coordinator(d).await?;
   let v=target.verify_worker_private(&self.root,&coordinator,WorkerPrivatePeerRequest{route:r,original_leaf_sha256,expected,absolute_deadline:absolute},cert,d,self.clock.clone()).await?;
   let cut=c::peer_identity_cut(&v);
   Ok(R::Observation(wire::WorkerPrivatePeerObservation{cut:Some(cut),lease:Some(c::lease(v.lease)),original_leaf_sha256:v.original_leaf_sha256.to_vec(),root_authority_epoch:Some(v.root_authority_epoch),root_applied:Some(crate::codec::wire_log(v.root_applied)),root_enrollment_revision:Some(v.root_enrollment_revision),capability_inventory_sha256:v.inventory_sha256.to_vec(),coordinator:Some(super::coordinator_membership_service::wf(v.coordinator_fence)),purpose}))
  }.await.unwrap_or_else(|e|R::Unavailable(crate::codec::worker_unavailable(e)));
  Ok(Response::new(wire::VerifyWorkerPrivatePeerResponse{result:Some(result)}))
 }
 async fn list_workers(&self,request:Request<wire::ListWorkersRequest>)->Result<Response<wire::ListWorkersResponse>,Status>{
  use wire::{list_workers_request::Start as S,list_workers_response::Result as R,worker_list_page::Continuation as C};
  let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;let max_members=page_limit(w.max_members,128)?;let max_bytes=bytes_limit(w.max_response_bytes)?;let minimum=w.minimum_applied.map(crate::codec::log).transpose()?;let start=required(w.start,"list start")?;
  let result=async{let _permit=self.admission.try_acquire().map_err(|_|ReadFailure::Unavailable)?;let target=self.target(&r)?;
   let(mut saved,coordinator)=match start{S::Fresh(_)=>{let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;{let mut lists=self.lists.lock().map_err(|_|ReadFailure::Unavailable)?;self.clean_lists(&mut lists);}let pin=self.list_slots.clone().try_acquire_owned().map_err(|_|ReadFailure::Unavailable)?;let coordinator=self.coordinator(d).await?;
    let session=target.open_worker_list(&self.root,&coordinator,WorkerListRequest{route:r,minimum,limits:WorkerListLimits{max_members,max_response_bytes:max_bytes-WIRE_OVERHEAD,scan_bytes:self.scan_bytes}},cert,d,self.clock.clone(),pin).await?;(SavedList{session,certificate:cert,requested_deadline:absolute,max_members,max_bytes},coordinator)
   },S::PageToken(token)=>{if minimum.is_some(){return Err(ReadFailure::StaleRoute)}let token=<[u8;32]>::try_from(token).map_err(|_|ReadFailure::StaleRoute)?;let saved={let mut lists=self.lists.lock().map_err(|_|ReadFailure::Unavailable)?;self.clean_lists(&mut lists);let Some(v)=lists.get(&token)else{return Err(ReadFailure::StaleRoute)};if v.certificate!=cert{return Err(ReadFailure::PermissionDenied)}lists.remove(&token).ok_or(ReadFailure::StaleRoute)?};if saved.session.route()!=&r||saved.requested_deadline!=absolute||saved.max_bytes!=max_bytes||saved.max_members!=max_members{return Err(ReadFailure::StaleRoute)}let coordinator=self.coordinator(saved.session.cursor_deadline()).await?;(saved,coordinator)}};
   let v=target.next_worker_list(&self.root,&coordinator,cert,&mut saved.session,self.clock.clone()).await?;let rev=v.page.revision.clone();let members=v.page.members.into_iter().map(|o|c::member(o.member,o.transport_fenced)).collect::<Result<Vec<_>,_>>().map_err(|_|ReadFailure::Unavailable)?;
   let mut pending=None;let continuation=match v.completed_watch{Some(cursor)=>C::CompleteWatchCursor(self.seal_cursor(c::cursor(cursor,rev.activation_version),&saved.session.identity(),rev.observed_at,rev.expires_at,saved.session.cursor_deadline())?),None=>{if !v.page.has_more{return Err(ReadFailure::Unavailable)}let token=self.seal.random_token().map_err(|_|ReadFailure::Unavailable)?;pending=Some(token);C::NextPageToken(token.to_vec())}};
   let response=wire::ListWorkersResponse{result:Some(R::Page(wire::WorkerListPage{cut:Some(c::cut(rev)),members,continuation:Some(continuation)}))};if response.encoded_len()>max_bytes{return Err(ReadFailure::Unavailable)}
   if let Some(token)=pending{let mut lists=self.lists.lock().map_err(|_|ReadFailure::Unavailable)?;self.clean_lists(&mut lists);if lists.len()>=self.list_max||lists.contains_key(&token){return Err(ReadFailure::Unavailable)}lists.insert(token,saved);}
   Ok(response)
  }.await.unwrap_or_else(list_error);Ok(Response::new(result))
 }
 type WatchWorkersStream=tokio_stream::wrappers::ReceiverStream<Result<wire::WatchWorkersResponse,Status>>;
 async fn watch_workers(&self,request:Request<wire::WatchWorkersRequest>)->Result<Response<Self::WatchWorkersStream>,Status>{
  use wire::watch_workers_response::Result as R;let cert=crate::transport::tls::certificate(&request)?;let w=request.into_inner();let r=route(required(w.route,"route")?)?;let absolute=time(required(w.absolute_deadline,"deadline")?)?;let original=required(w.cursor,"watch cursor")?;let(cursor,activation_version)=c::parse_cursor(&original)?;let max_events=page_limit(w.max_events,128)?;let max_bytes=bytes_limit(w.max_response_bytes)?;
  let(tx,rx)=mpsc::channel(1);
  let prepared=async{let permit=self.admission.clone().try_acquire_owned().map_err(|_|ReadFailure::Unavailable)?;let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let target=self.target(&r)?;Ok((permit,d,target))}.await;
  let(permit,d,target)=match prepared{Ok(v)=>v,Err(e)=>{tx.try_send(Ok(watch_error(e))).map_err(|_|Status::unavailable("watch response capacity"))?;return Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(rx)))}};
  // Watch tasks share the immutable host roster; each page still resolves the current coordinator route.
  let root=self.root.clone();let groups=Arc::clone(&self.groups);let clock=self.clock.clone();let seal=self.seal.clone();
  tokio::spawn(async move{
   let _permit=permit;let mut current=original;let mut parsed=cursor;
   loop{
    // Bounded transport backpressure before opening another actual read.
    let Ok(Ok(slot))=tokio::time::timeout_at(d.monotonic_end(),tx.reserve()).await else{break};
    let result=async{
     let directory=root.read_directory_scope(meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec(),d,clock.clone()).await?;let coordinator=groups.get(&directory.home_group_id).ok_or(ReadFailure::Unavailable)?;
     let v=target.read_worker_watch(&root,coordinator,WorkerWatchRequest{route:r.clone(),cursor:parsed.clone(),activation_version,max_events,max_bytes:max_bytes-WIRE_OVERHEAD},cert,d,clock.clone(),|actor|clock.now().is_ok_and(|now|seal.verify(&current,actor,now))).await?;
     let next_model=v.page.next;let mut next=c::cursor(next_model.clone(),v.revision.activation_version);
     next.sealed_token=seal.issue(&next,&v.actor,v.revision.observed_at,v.revision.expires_at,clock.now().map_err(|_|ReadFailure::Unavailable)?,v.deadline).map_err(|_|ReadFailure::DeadlineExceeded)?;
     let events=v.page.events.into_iter().map(|event|match event.change{WatchChange::Worker{lease,static_changed}=>Ok(wire::WorkerWatchEvent{position:Some(c::position(event.position)),lease:Some(c::lease(lease)),registration_changed:Some(static_changed),transport_fenced:Some(false)}),WatchChange::WorkerTransportFenced{lease,..}=>Ok(wire::WorkerWatchEvent{position:Some(c::position(event.position)),lease:Some(c::lease(lease)),registration_changed:Some(false),transport_fenced:Some(true)}),_=>Err(ReadFailure::Unavailable)}).collect::<Result<Vec<_>,_>>()?;
     let response=wire::WatchWorkersResponse{result:Some(R::Page(wire::WorkerWatchPage{cut:Some(c::cut(v.revision)),events,next:Some(next.clone()),has_more:Some(v.page.has_more)}))};if response.encoded_len()>max_bytes{return Err(ReadFailure::Unavailable)}Ok((response,next,next_model,v.page.has_more))
    }.await;
    match result{Ok((response,next,next_model,more))=>{slot.send(Ok(response));if !more{break}current=next;parsed=next_model;},Err(e)=>{slot.send(Ok(watch_error(e)));break}}
   }
  });
  Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(rx)))
 }
}
