//! Actual strongly consistent Worker Registry reads. A fixed-revision List
//! task owns one original RocksDB read pin outside the Apply writer gate;
//! no detached cursor can reopen a newer view. Each page reauthorizes the
//! current Coordinator and exact scope under the one original deadline.
use std::{io,sync::{Arc,mpsc}};
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue},root_directory_model::GroupDescriptor,storage_model::{PersistedLogId,PersistedStoredMembership,MembershipLimits},state_model::{self,APPLIED_MEMBERSHIP_KEY},worker_model::{WorkerFence,WORKER_REGISTRY_SCOPE},watch_model::WatchCursor};
use meta_storage::{Family,GroupDb};
use tokio::sync::{OwnedSemaphorePermit,oneshot};
use super::{StateMachine,authority_read::{authorize_live as authorize,authorize_worker_self,exact_membership,root_actor_role,short_deadline_until,worker_self_unchanged,VerifiedActorContext,VerifiedWorkerSelfContext},current_anchor_read::{with_verified_view,exact_scope,deadline_check,ReadFailure,TrustedReadClock},read_deadline::{ReadDeadline,DeadlineFailure},worker_read::{WorkerReadSession,WorkerReadError,WorkerReadRevision,WorkerPoint,WorkerListLimits,WorkerPage,WorkerWatchPage}};
use crate::codec::MetaConfig;
type ActualRaft=openraft::Raft<MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn map_read(db:&GroupDb,e:WorkerReadError)->ReadFailure{match e{WorkerReadError::InvalidRequest=>ReadFailure::PermissionDenied,WorkerReadError::StaleRoute|WorkerReadError::ResyncRequired=>ReadFailure::StaleRoute,WorkerReadError::Expired=>ReadFailure::DeadlineExceeded,WorkerReadError::Corrupt(_)=>{db.quarantine();ReadFailure::Unavailable},WorkerReadError::NotApplied|WorkerReadError::Capacity|WorkerReadError::Unavailable(_)=>ReadFailure::Unavailable}}
fn now(clock:&dyn TrustedReadClock)->Result<InstantValue,WorkerReadError>{clock.now().map_err(WorkerReadError::Unavailable)}
/// A process-local cursor seal binds only to this original authenticated
/// actor identity. It cannot itself grant read or mutation authority.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct WorkerReadActorIdentity{certificate:[u8;32],root_enrollment_revision:u64,root_authority_epoch:u64,registry_authority_epoch:u64,fence:meta_protocol::coordinator_model::CoordinatorFence}
impl WorkerReadActorIdentity{
 fn from_context(c:&VerifiedActorContext)->Self{Self{certificate:c.certificate,root_enrollment_revision:c.cut.enrollment_revision,root_authority_epoch:c.cut.root.authority_epoch,registry_authority_epoch:c.cut.registry.authority_epoch,fence:c.fence.clone()}}
 pub fn seal_binding(&self)->Vec<u8>{let mut p=b"PANGROVA-META-WORKER-READ-ACTOR-V1\0".to_vec();p.extend(self.certificate);p.extend(self.root_enrollment_revision.to_be_bytes());p.extend(self.root_authority_epoch.to_be_bytes());p.extend(self.registry_authority_epoch.to_be_bytes());for value in [&self.fence.identity.coordinator_id,&self.fence.identity.incarnation]{p.extend((value.len() as u16).to_be_bytes());p.extend(value.as_bytes())}p.extend(self.fence.generation.to_be_bytes());p.extend(self.fence.token.to_be_bytes());p}
}
fn unchanged(before:&VerifiedActorContext,after:&VerifiedActorContext,observed:InstantValue)->bool{before.cut==after.cut&&before.fence==after.fence&&before.member_revision==after.member_revision&&before.credential_revision==after.credential_revision&&before.member_expires_at==after.member_expires_at&&before.root_applied.at_or_before(after.root_applied)&&before.registry_applied.at_or_before(after.registry_applied)&&after.observed>=observed}
fn short_deadline(deadline:ReadDeadline,actor:&VerifiedActorContext,clock:&dyn TrustedReadClock)->Result<ReadDeadline,ReadFailure>{let now=clock.now().map_err(|_|ReadFailure::Unavailable)?;deadline.shorten_to(now,actor.authority_expires_at()).map_err(|e|match e{DeadlineFailure::Exceeded=>ReadFailure::PermissionDenied,DeadlineFailure::ClockRegressed=>ReadFailure::Unavailable})}
#[derive(Clone,Debug)]pub struct WorkerPointRequest{pub route:MetaScopeRoute,pub worker_id:String,pub expected:Option<WorkerFence>,pub minimum:Option<PersistedLogId>}
#[derive(Clone,Debug)]
pub enum WorkerPointAuthorization{Coordinator(WorkerReadActorIdentity),WorkerSelf(VerifiedWorkerSelfContext)}
#[derive(Clone,Debug)]pub struct WorkerAuthorizedPoint{pub revision:WorkerReadRevision,pub point:WorkerPoint,pub authorization:WorkerPointAuthorization}
pub(crate) async fn read_worker_point(root:&ActualRaft,coordinator:&ActualRaft,worker:&ActualRaft,request:WorkerPointRequest,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<WorkerAuthorizedPoint,ReadFailure>{
 if request.route.scope_id!=WORKER_REGISTRY_SCOPE||request.worker_id.is_empty(){return Err(ReadFailure::StaleRoute)}
 let role=root_actor_role(root,certificate,deadline,clock.clone()).await?;
 enum PointActor{Coordinator(VerifiedActorContext),WorkerSelf(VerifiedWorkerSelfContext)}
 let before=match role{
  meta_protocol::root_directory_model::RootActorRole::Coordinator=>PointActor::Coordinator(authorize(root,coordinator,request.route.clone(),certificate,deadline,clock.clone()).await?),
  meta_protocol::root_directory_model::RootActorRole::Worker=>{
   if request.expected.is_some()||request.minimum.is_some(){return Err(ReadFailure::PermissionDenied)}
   PointActor::WorkerSelf(authorize_worker_self(root,worker,request.route.clone(),request.worker_id.clone(),certificate,deadline,clock.clone()).await?)
  },
  _=>return Err(ReadFailure::PermissionDenied),
 };
 let (target_group,before_observed,expiry)=match &before{
  PointActor::Coordinator(v)=>(v.cut.target_group.clone(),v.observed,v.authority_expires_at()),
  PointActor::WorkerSelf(v)=>(v.cut.target_group.clone(),v.observed,v.authority_expires_at()),
 };
 let deadline=short_deadline_until(deadline,expiry,clock.as_ref())?;
 let route=request.route.clone();let c=clock.clone();let worker_id=request.worker_id.clone();let expected=request.expected.clone();let minimum=request.minimum;
 let selected=with_verified_view(worker,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if observed<before_observed{return Ok(Err(ReadFailure::Unavailable))}if let Err(e)=exact_membership(selected,&target_group,cluster,group,applied){return Ok(Err(e))}if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&route)?{return Ok(Err(e))}
  if minimum.is_some_and(|min|!min.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
  let raw=view.read(Family::State,&state_model::route_key(selected.generation,&route.scope_id).map_err(err)?).map_err(err)?.ok_or_else(||err("exact worker route missing"))?;let(_,_,activation)=state_model::decode_route(&raw).map_err(err)?;
  let mut trusted=||now(c.as_ref());let session=match WorkerReadSession::open_after_shared_read_index(view,&route,activation,applied,observed,deadline,&mut trusted){Ok(s)=>s,Err(e)=>return Ok(Err(map_read(&inner.db,e)))};
  let point=match session.point(&worker_id,expected.as_ref(),&mut trusted){Ok(p)=>p,Err(e)=>return Ok(Err(map_read(&inner.db,e)))};Ok(Ok((session.revision().clone(),point)))
 }).await?;
 let after=match before{
  PointActor::Coordinator(prev)=>{
   let after=authorize(root,coordinator,prev.cut.target.clone(),certificate,deadline,clock.clone()).await?;
   if !unchanged(&prev,&after,selected.observed){return Err(ReadFailure::Unavailable)}
   WorkerPointAuthorization::Coordinator(WorkerReadActorIdentity::from_context(&after))
  },
  PointActor::WorkerSelf(prev)=>{
   let after=authorize_worker_self(root,worker,prev.cut.target.clone(),request.worker_id.clone(),certificate,deadline,clock.clone()).await?;
   if !worker_self_unchanged(&prev,&after,selected.observed){return Err(ReadFailure::Unavailable)}
   if let WorkerPoint::Member(observation)=&selected.value.1{
    if after.cut.enrollment.worker_admission_domain_id.as_deref()!=Some(observation.member.fence.identity.admission_domain_id.as_str()){
     return Err(ReadFailure::PermissionDenied)
    }
   }
   WorkerPointAuthorization::WorkerSelf(after)
  },
 };
 deadline_check(deadline,clock.as_ref(),Some(selected.observed))?;
 Ok(WorkerAuthorizedPoint{revision:selected.value.0,point:selected.value.1,authorization:after})
}
#[derive(Clone,Debug)]pub struct WorkerListRequest{pub route:MetaScopeRoute,pub minimum:Option<PersistedLogId>,pub limits:WorkerListLimits}
#[derive(Debug)]pub struct WorkerRegistryPage{pub page:WorkerPage,pub completed_watch:Option<WatchCursor>}
struct WorkerListJob{reply:oneshot::Sender<Result<WorkerRegistryPage,ReadFailure>>}
/// Opaque bounded handle to actual pinned original read cursor. Drop closes
/// the only producer, so abandoned sessions release the physical read pin.
pub struct WorkerListSession{sender:mpsc::SyncSender<WorkerListJob>,before:VerifiedActorContext,deadline:ReadDeadline,revision:WorkerReadRevision,finished:bool}
impl WorkerListSession{pub fn identity(&self)->WorkerReadActorIdentity{WorkerReadActorIdentity::from_context(&self.before)}pub fn route(&self)->&MetaScopeRoute{&self.before.cut.target}pub fn absolute_deadline(&self)->InstantValue{self.deadline.absolute}pub fn cursor_deadline(&self)->ReadDeadline{self.deadline}}
#[derive(Clone)]struct ListSeed{db:GroupDb,descriptor:GroupDescriptor,membership_limits:MembershipLimits,minimum:PersistedLogId,activation:u64,route:MetaScopeRoute,observed:InstantValue}
fn run_list(seed:ListSeed,limits:WorkerListLimits,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,receive:mpsc::Receiver<WorkerListJob>,opened:oneshot::Sender<Result<WorkerReadRevision,ReadFailure>>,_permit:OwnedSemaphorePermit){
 let mut opened=Some(opened);let mut run=||->Result<(),ReadFailure>{seed.db.check_healthy().map_err(|_|ReadFailure::Unavailable)?;let view=seed.db.read_view().map_err(|_|ReadFailure::Unavailable)?;
  let membership=view.read(Family::HardState,APPLIED_MEMBERSHIP_KEY).map_err(|_|ReadFailure::Unavailable)?.ok_or(ReadFailure::Unavailable)?;let membership=PersistedStoredMembership::decode(&membership,seed.membership_limits).map_err(|_|{seed.db.quarantine();ReadFailure::Unavailable})?;
  let observed=clock.now().map_err(|_|ReadFailure::Unavailable)?;if observed<seed.observed{return Err(ReadFailure::Unavailable)}
  let mut trusted=||now(clock.as_ref());let session=WorkerReadSession::open_after_shared_read_index(&view,&seed.route,seed.activation,seed.minimum,observed,deadline,&mut trusted).map_err(|e|map_read(&seed.db,e))?;
  if seed.descriptor.require_current_membership(&membership,session.revision().applied).is_err(){return Err(ReadFailure::StaleRoute)}
  let mut cursor=session.list(limits,&mut trusted).map_err(|e|map_read(&seed.db,e))?;
  if opened.take().ok_or(ReadFailure::Unavailable)?.send(Ok(session.revision().clone())).is_err(){return Ok(())}
  loop{let remaining=deadline.end.saturating_duration_since(tokio::time::Instant::now());if remaining.is_zero(){break}let job=match receive.recv_timeout(remaining){Ok(j)=>j,Err(_)=>break};
   let page=match cursor.next_page(&mut trusted){Ok(p)=>p,Err(e)=>{let _=job.reply.send(Err(map_read(&seed.db,e)));break}};
   let has_more=page.has_more;let completed_watch=if has_more{None}else{match cursor.completed_watch_cursor(&mut trusted){Ok(v)=>Some(v),Err(e)=>{let _=job.reply.send(Err(map_read(&seed.db,e)));break}}};
   if seed.db.check_healthy().is_err(){let _=job.reply.send(Err(ReadFailure::Unavailable));break}
   if job.reply.send(Ok(WorkerRegistryPage{page,completed_watch})).is_err()||!has_more{break}
  }Ok(())};
 // Failure before open drops the sender, making the actual caller fail
 // closed. Failure after open drops the cursor/read pin with no extra page.
 if let Err(e)=run(){if let Some(sender)=opened.take(){let _=sender.send(Err(e));}}
}
pub(crate) async fn open_worker_list(root:&ActualRaft,coordinator:&ActualRaft,worker:&ActualRaft,request:WorkerListRequest,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,permit:OwnedSemaphorePermit)->Result<WorkerListSession,ReadFailure>{
 if request.route.scope_id!=WORKER_REGISTRY_SCOPE{return Err(ReadFailure::StaleRoute)}let before=authorize(root,coordinator,request.route.clone(),certificate,deadline,clock.clone()).await?;let deadline=short_deadline(deadline,&before,clock.as_ref())?;let lookup=before.clone();let limits=request.limits;
 let seed=with_verified_view(worker,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if observed<lookup.observed{return Ok(Err(ReadFailure::Unavailable))}if let Err(e)=exact_membership(selected,&lookup.cut.target_group,cluster,group,applied){return Ok(Err(e))}if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&request.route)?{return Ok(Err(e))}if request.minimum.is_some_and(|min|!min.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
  let raw=view.read(Family::State,&state_model::route_key(selected.generation,&request.route.scope_id).map_err(err)?).map_err(err)?.ok_or_else(||err("worker list route absent"))?;let(_,_,activation)=state_model::decode_route(&raw).map_err(err)?;
  Ok(Ok(ListSeed{db:inner.db.clone(),descriptor:lookup.cut.target_group,membership_limits:inner.entry_limits.membership,minimum:applied,activation,route:request.route,observed}))
 }).await?;
 let(sender,receiver)=mpsc::sync_channel(1);let(opened,ready)=oneshot::channel();let worker_clock=clock.clone();let _task=tokio::task::spawn_blocking(move||run_list(seed.value,limits,deadline,worker_clock,receiver,opened,permit));
 let revision=match tokio::time::timeout_at(deadline.end,ready).await{Ok(Ok(Ok(v)))=>v,Ok(Ok(Err(e)))=>return Err(e),Ok(Err(_))=>return Err(ReadFailure::Unavailable),Err(_)=>return Err(ReadFailure::DeadlineExceeded)};
 deadline_check(deadline,clock.as_ref(),None)?;Ok(WorkerListSession{sender,before,deadline,revision,finished:false})
}
async fn verify_list_owner(worker:&ActualRaft,session:&WorkerListSession,clock:Arc<dyn TrustedReadClock>)->Result<(),ReadFailure>{let cut=session.revision.clone();let descriptor=session.before.cut.target_group.clone();let result=with_verified_view(worker,session.deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
 if let Err(e)=exact_membership(selected,&descriptor,cluster,group,applied){return Ok(Err(e))}if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&cut.route)?{return Ok(Err(e))}
 if selected.generation!=cut.generation||applied.term!=cut.applied.term||applied.node_id!=cut.applied.node_id||applied.index<cut.applied.index{return Ok(Err(ReadFailure::StaleRoute))}
 let raw=view.read(Family::State,&state_model::route_key(selected.generation,&cut.route.scope_id).map_err(err)?).map_err(err)?.ok_or_else(||err("pinned Worker List current route missing"))?;let(_,_,activation)=state_model::decode_route(&raw).map_err(err)?;if activation!=cut.activation_version{return Ok(Err(ReadFailure::StaleRoute))}Ok(Ok(()))
 }).await?;Ok(result.value)}
pub(crate) async fn next_worker_list(root:&ActualRaft,coordinator:&ActualRaft,worker:&ActualRaft,certificate:[u8;32],session:&mut WorkerListSession,clock:Arc<dyn TrustedReadClock>)->Result<WorkerRegistryPage,ReadFailure>{
 if session.finished||session.before.certificate!=certificate{return Err(ReadFailure::StaleRoute)}
 let deadline=session.deadline;let first=authorize(root,coordinator,session.before.cut.target.clone(),certificate,deadline,clock.clone()).await?;if !unchanged(&session.before,&first,session.before.observed){session.finished=true;return Err(ReadFailure::StaleRoute)}
 if let Err(e)=verify_list_owner(worker,session,clock.clone()).await{session.finished=true;return Err(e)}
 let(tx,rx)=oneshot::channel();if session.sender.try_send(WorkerListJob{reply:tx}).is_err(){session.finished=true;return Err(ReadFailure::StaleRoute)}
 let result=match tokio::time::timeout_at(deadline.end,rx).await{Ok(Ok(Ok(page)))=>page,Ok(Ok(Err(e)))=>{session.finished=true;return Err(e)},Ok(Err(_))=>{session.finished=true;return Err(ReadFailure::Unavailable)},Err(_)=>{session.finished=true;return Err(ReadFailure::DeadlineExceeded)}};
 let after=authorize(root,coordinator,session.before.cut.target.clone(),certificate,deadline,clock.clone()).await;let after=match after{Ok(a)=>a,Err(e)=>{session.finished=true;return Err(e)}};if !unchanged(&session.before,&after,result.page.revision.observed_at){session.finished=true;return Err(ReadFailure::StaleRoute)}if let Err(e)=verify_list_owner(worker,session,clock.clone()).await{session.finished=true;return Err(e)}deadline_check(deadline,clock.as_ref(),Some(after.observed))?;session.finished=!result.page.has_more;Ok(result)
}
#[derive(Clone,Debug)]pub struct WorkerWatchRequest{pub route:MetaScopeRoute,pub cursor:WatchCursor,pub activation_version:u64,pub max_events:usize,pub max_bytes:usize}
#[derive(Debug)]pub struct WorkerAuthorizedWatch{pub revision:WorkerReadRevision,pub page:WorkerWatchPage,pub actor:WorkerReadActorIdentity,pub deadline:ReadDeadline}
pub(crate) async fn read_worker_watch(root:&ActualRaft,coordinator:&ActualRaft,worker:&ActualRaft,request:WorkerWatchRequest,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,verify_cursor:impl FnOnce(&WorkerReadActorIdentity)->bool)->Result<WorkerAuthorizedWatch,ReadFailure>{
 if request.route.scope_id!=WORKER_REGISTRY_SCOPE||request.route!=request.cursor.route{return Err(ReadFailure::StaleRoute)}let before=authorize(root,coordinator,request.route.clone(),certificate,deadline,clock.clone()).await?;if !verify_cursor(&WorkerReadActorIdentity::from_context(&before)){return Err(ReadFailure::StaleRoute)}let deadline=short_deadline(deadline,&before,clock.as_ref())?;let lookup=before.clone();let route=request.route.clone();let c=clock.clone();
 let selected=with_verified_view(worker,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if observed<lookup.observed{return Ok(Err(ReadFailure::Unavailable))}if let Err(e)=exact_membership(selected,&lookup.cut.target_group,cluster,group,applied){return Ok(Err(e))}if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&route)?{return Ok(Err(e))}
  if applied.term!=request.cursor.applied.term||applied.node_id!=request.cursor.applied.node_id{return Ok(Err(ReadFailure::StaleRoute))}
  let mut trusted=||now(c.as_ref());let session=match WorkerReadSession::open_after_shared_read_index(view,&route,request.activation_version,applied,observed,deadline,&mut trusted){Ok(s)=>s,Err(e)=>return Ok(Err(map_read(&inner.db,e)))};
  let page=match session.watch_page(&request.cursor,request.max_events,request.max_bytes,&mut trusted){Ok(v)=>v,Err(e)=>return Ok(Err(map_read(&inner.db,e)))};Ok(Ok((session.revision().clone(),page)))
 }).await?;
 let after=authorize(root,coordinator,before.cut.target.clone(),certificate,deadline,clock.clone()).await?;if !unchanged(&before,&after,selected.observed){return Err(ReadFailure::Unavailable)}deadline_check(deadline,clock.as_ref(),Some(after.observed))?;Ok(WorkerAuthorizedWatch{revision:selected.value.0,page:selected.value.1,actor:WorkerReadActorIdentity::from_context(&after),deadline})
}
