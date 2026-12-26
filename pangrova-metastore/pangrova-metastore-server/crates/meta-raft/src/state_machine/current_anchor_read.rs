//! Actual strongly consistent typed reads, shared by the real group owner.
//! No cached watch, detached source or public generic KV path.
use super::{StateMachine,apply_core::{Inner,Selected},read_deadline::{ReadDeadline,DeadlineFailure}};
use crate::codec::{MetaConfig,log_from_library};
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue,AnchorReceipt},state_model::{self,AnchorState},storage_model::PersistedLogId};
use meta_storage::{Family,ReadView};
use openraft::{Raft,ReadPolicy,errors::{RaftError,LinearizableReadError}};
use std::{io,sync::Arc,time::Duration};

pub trait TrustedReadClock:Send+Sync+'static{
 fn now(&self)->io::Result<InstantValue>;
}
#[derive(Clone,Debug)]
pub struct ReadRequest{pub route:MetaScopeRoute,pub execution_id:String,pub absolute_deadline:InstantValue,pub minimum_applied_revision:Option<u64>}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum ReadFailure{PermissionDenied,StaleRoute,DeadlineExceeded,NoQuorum,Unavailable}
#[derive(Debug,Eq,PartialEq)]
pub enum ReadOutcome{Observation{route:MetaScopeRoute,execution_id:String,applied_revision:u64,observed_at:InstantValue,live:Option<AnchorReceipt>},Unavailable(ReadFailure)}
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn checked_clock(clock:&dyn TrustedReadClock)->Result<InstantValue,ReadFailure>{
 let now=clock.now().map_err(|_|ReadFailure::Unavailable)?;
 if now.validate().is_err()||now.nano%1000!=0{return Err(ReadFailure::Unavailable)}Ok(now)
}
fn checked_at(deadline:ReadDeadline,clock:&dyn TrustedReadClock,observed:Option<InstantValue>)->Result<InstantValue,ReadFailure>{
 let wall=checked_clock(clock)?;
 match deadline.check(wall,observed){Ok(())=>Ok(wall),Err(DeadlineFailure::Exceeded)=>Err(ReadFailure::DeadlineExceeded),Err(DeadlineFailure::ClockRegressed)=>Err(ReadFailure::Unavailable)}
}
pub(super) fn deadline_check(deadline:ReadDeadline,clock:&dyn TrustedReadClock,observed:Option<InstantValue>)->Result<(),ReadFailure>{
 checked_at(deadline,clock,observed).map(|_|())
}
/// A read can finish after the last ReadIndex observation. Check both
/// bounds at one trusted instant before returning a Coordinator result.
pub(super) fn check_publication(
    deadline: ReadDeadline, clock: &dyn TrustedReadClock, observed: InstantValue, expires: InstantValue,
) -> Result<(), ReadFailure> {
    if checked_at(deadline, clock, Some(observed))? >= expires {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(())
}
pub(super) struct PinnedResult<T>{pub(super) value:T,pub(super) applied:PersistedLogId,pub(super) observed:InstantValue}
/// Generic only within the state owner; no remote arbitrary read API.
/// Each domain supplies a fixed typed lookup on the same pinned view.
pub(super) async fn with_verified_view<T,F>(raft:&Raft<MetaConfig,StateMachine>,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,f:F)->Result<PinnedResult<T>,ReadFailure>
 where T:Send+'static,F:FnOnce(&Inner,&ReadView<'_>,&Selected,&[u8],&[u8],PersistedLogId,InstantValue)->io::Result<Result<T,ReadFailure>>+Send+'static{
 deadline_check(deadline,clock.as_ref(),None)?;
 let cap=deadline.end;let bound=cap.saturating_duration_since(tokio::time::Instant::now());
 let barrier=match tokio::time::timeout_at(cap,raft.ensure_linearizable(openraft::LinearizerOption::from(ReadPolicy::ReadIndex).with_wait_timeout(bound.min(Duration::from_secs(2))))).await{
  Ok(Ok(v))=>log_from_library(v.log_id()),
  Ok(Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))))=>{deadline_check(deadline,clock.as_ref(),None)?;return Err(ReadFailure::NoQuorum)},
  Ok(Err(_))=>{deadline_check(deadline,clock.as_ref(),None)?;return Err(ReadFailure::Unavailable)},
  Err(_)=>return Err(ReadFailure::DeadlineExceeded)};
 deadline_check(deadline,clock.as_ref(),None)?;
 let view_clock=clock.clone();
 let result=tokio::time::timeout_at(cap,raft.with_state_machine(move|sm|Box::pin(async move{
  let core=sm.current_read_core();let(cluster,group)=sm.current_group_identity();
  core.run(move|inner|{
   inner.db.check_healthy().map_err(err)?;
   let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   let Some(applied)=selected.applied.0.as_ref().map(log_from_library)else{return Ok(Err(ReadFailure::Unavailable))};
   if applied.term!=barrier.term||applied.node_id!=barrier.node_id||applied.index<barrier.index||applied.index==0{return Ok(Err(ReadFailure::Unavailable))}
   let observed=match checked_clock(view_clock.as_ref()){Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   if let Err(e)=deadline_check(deadline,view_clock.as_ref(),Some(observed)){return Ok(Err(e))}
   let value=f(inner,&view,&selected,&cluster,&group,applied,observed)?;
   inner.db.check_healthy().map_err(err)?;
   Ok(value.map(|value|PinnedResult{value,applied,observed}))
  }).await
 }))).await;
 let observation=match result{Ok(Ok(Ok(v)))=>v?,Err(_)=>return Err(ReadFailure::DeadlineExceeded),_=>return Err(ReadFailure::Unavailable)};
 deadline_check(deadline,clock.as_ref(),Some(observation.observed))?;Ok(observation)
}
pub(super) fn exact_scope(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,expected:&MetaScopeRoute)->io::Result<Result<(),ReadFailure>>{
 if expected.cluster_incarnation!=cluster||expected.group_id!=group{return Ok(Err(ReadFailure::StaleRoute))}
 let scope=&expected.scope_id;
 let Some(route)=view.read(Family::State,&state_model::route_key(selected.generation,scope).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::StaleRoute))};
 let(rev,binding,_activation)=state_model::decode_route(&route).map_err(|e|{inner.db.quarantine();err(e)})?;
 if rev>applied.index{return inner.corrupt("read route beyond exact applied boundary")}
 if &binding!=expected{return Ok(Err(ReadFailure::StaleRoute))}
 let Some(clock)=view.read(Family::State,&state_model::clock_key(selected.generation,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("read scope missing committed clock")};
 let(rev,floor)=state_model::decode_clock(&clock).map_err(|e|{inner.db.quarantine();err(e)})?;
 if rev>applied.index{return inner.corrupt("read scope clock exceeds applied")}
 if observed<floor{return Ok(Err(ReadFailure::Unavailable))}Ok(Ok(()))
}
#[cfg(test)]
pub(super) async fn read_current_anchor(raft:&Raft<MetaConfig,StateMachine>,request:ReadRequest,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->ReadOutcome{
 read_current_anchor_checked(raft,request,deadline,clock,|_,_,_,_,_|Ok(())).await
}
pub(super) async fn read_current_anchor_checked<F>(raft:&Raft<MetaConfig,StateMachine>,request:ReadRequest,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>,verify:F)->ReadOutcome
 where F:FnOnce(&Selected,&[u8],&[u8],PersistedLogId,InstantValue)->Result<(),ReadFailure>+Send+'static{

 if request.absolute_deadline!=deadline.absolute||request.route.validate().is_err()||request.minimum_applied_revision==Some(0)||state_model::anchor_key(1,&request.route.scope_id,&request.execution_id).is_err(){return ReadOutcome::Unavailable(ReadFailure::Unavailable)}
 let route=request.route.clone();let execution_id=request.execution_id.clone();
 let got=with_verified_view(raft,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=verify(selected,cluster,group,applied,observed){return Ok(Err(e))}
  if request.minimum_applied_revision.is_some_and(|v|applied.index<v){return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&request.route)?{return Ok(Err(e))}
  let key=state_model::anchor_key(selected.generation,&request.route.scope_id,&request.execution_id).map_err(err)?;
  let live=if let Some(bytes)=view.read(Family::State,&key).map_err(err)?{
   let(rev,a)=AnchorState::decode(&bytes).map_err(|e|{inner.db.quarantine();err(e)})?;
   if rev>applied.index||a.anchor.execution_id!=request.execution_id{return inner.corrupt("read anchor identity or revision mismatch")}
   if a.anchor.acquired_at>observed{return Ok(Err(ReadFailure::Unavailable))}
   if a.anchor.expires_at>observed{Some(a.anchor)}else{None}
  }else{None};Ok(Ok(live))
 }).await;
 match got{Ok(v)=>ReadOutcome::Observation{route,execution_id,applied_revision:v.applied.index,observed_at:v.observed,live:v.value},Err(e)=>ReadOutcome::Unavailable(e)}
}
