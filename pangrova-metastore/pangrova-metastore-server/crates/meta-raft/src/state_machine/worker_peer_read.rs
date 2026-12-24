//! Exact original Worker peer authentication for separate bounded identity observations. The caller is a current
//! Coordinator; the presented Worker TLS leaf is independently resolved in
//! the actual root and current Worker registry under fresh ReadIndex.
use super::{StateMachine,authority_read::{authorize_live as authorize,exact_membership,decode_scope,decode_group,require_ready_root,VerifiedActorContext},current_anchor_read::{with_verified_view,exact_scope,deadline_check,ReadFailure,TrustedReadClock},read_deadline::{ReadDeadline,DeadlineFailure}};
use crate::codec::MetaConfig;
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue},root_directory_model::{self,RootActorEnrollment,RootActorProcess,RootActorRole,ROOT_DIRECTORY_SCOPE},worker_model::{self,WorkerIdentity,WorkerRegistrationRecord,WorkerLeaseRecord,WorkerLifecycle,WORKER_REGISTRY_SCOPE},state_model,storage_model::PersistedLogId};
use meta_storage::Family;
use openraft::Raft;
use std::{sync::Arc,io};
use sha2::{Digest,Sha256};
type ActualRaft=Raft<MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
#[derive(Clone,Debug)]
pub struct WorkerTelemetryRequest{pub route:MetaScopeRoute,pub original_leaf_sha256:[u8;32],pub expected:WorkerIdentity,pub absolute_deadline:InstantValue}
#[derive(Clone,Debug)]
pub struct WorkerPrivatePeerRequest{pub route:MetaScopeRoute,pub original_leaf_sha256:[u8;32],pub expected:Option<WorkerIdentity>,pub absolute_deadline:InstantValue}
#[derive(Clone,Debug)]
struct WorkerPeerRequest{route:MetaScopeRoute,original_leaf_sha256:[u8;32],expected:Option<WorkerIdentity>,absolute_deadline:InstantValue}
#[derive(Clone,Debug)]
pub struct WorkerPeerIdentityObservation{pub route:MetaScopeRoute,pub generation:u64,pub activation_version:u64,pub applied:PersistedLogId,pub observed_at:InstantValue,pub expires_at:InstantValue,pub lease:WorkerLeaseRecord,pub original_leaf_sha256:[u8;32],pub root_authority_epoch:u64,pub root_applied:PersistedLogId,pub root_enrollment_revision:u64,pub inventory_sha256:[u8;32],pub coordinator_fence:meta_protocol::coordinator_model::CoordinatorFence}
#[derive(Clone,Debug,Eq,PartialEq)]
struct WorkerRootEnrolled{enrollment:RootActorEnrollment,revision:u64,identity:WorkerIdentity}
async fn worker_root(root:&ActualRaft,coordinator:&VerifiedActorContext,request:&WorkerPeerRequest,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<super::current_anchor_read::PinnedResult<WorkerRootEnrolled>,ReadFailure>{
 let cut=coordinator.cut.clone();let cert=request.original_leaf_sha256;let expected=request.expected.clone();let min=coordinator.root_applied;
 with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
  if !min.at_or_before(applied){return Ok(Err(ReadFailure::Unavailable))}
  let Some(root_scope)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let root_route=root_scope.binding().map_err(err)?;
  if root_route!=cut.root||root_scope.state!=root_directory_model::RouteState::Active||root_scope.transfer_id.is_some(){return Ok(Err(ReadFailure::StaleRoute))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&root_route)?{return Ok(Err(e))}
  let Some(current_group)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  if current_group!=cut.root_group{return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_membership(selected,&current_group,cluster,group,applied){return Ok(Err(e))}
  let Some(scope)=decode_scope(inner,view,selected,WORKER_REGISTRY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
  if !scope.permits_ordinary(&cut.target).map_err(err)?{return Ok(Err(ReadFailure::StaleRoute))}
  let Some(target)=decode_group(inner,view,selected,&cut.target.group_id,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  if target!=cut.target_group{return Ok(Err(ReadFailure::Unavailable))}
  let Some(raw)=view.read(Family::State,&root_directory_model::actor_enrollment_key(selected.generation,cert).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let(revision,enrollment)=RootActorEnrollment::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
  if revision>applied.index||enrollment.certificate_sha256!=cert{return inner.corrupt("worker telemetry enrollment key/revision mismatch")}
  if !enrollment.active||enrollment.role!=RootActorRole::Worker||enrollment.cluster_incarnation!=cluster||enrollment.root_authority_epoch!=root_route.authority_epoch||enrollment.registry_authority_epoch!=cut.target.authority_epoch||enrollment.allowed_scopes.as_slice()!=[WORKER_REGISTRY_SCOPE.to_vec()]{return Ok(Err(ReadFailure::PermissionDenied))}
  let Some(domain)=enrollment.worker_admission_domain_id.clone()else{return inner.corrupt("worker root enrollment missing admission domain")};
  let identity=WorkerIdentity{worker_id:enrollment.logical_id.clone(),incarnation_id:enrollment.process_incarnation.clone(),admission_domain_id:domain};
  if worker_model::registration_key(1,WORKER_REGISTRY_SCOPE,&identity).is_err(){return inner.corrupt("worker root enrollment identity malformed")}
  if expected.as_ref().is_some_and(|v|v!=&identity){return Ok(Err(ReadFailure::PermissionDenied))}
  let index=RootActorProcess::for_actor(&enrollment).map_err(err)?;
  let Some(raw)=view.read(Family::State,&index.key(selected.generation).map_err(err)?).map_err(err)?else{return inner.corrupt("worker telemetry enrollment missing process identity")};
  let(rev,stored)=RootActorProcess::decode(&raw).map_err(err)?;
  if rev>applied.index||stored!=index{return inner.corrupt("worker telemetry process identity mismatch")}
  Ok(Ok(WorkerRootEnrolled{enrollment,revision,identity}))
 }).await
}
async fn verify_worker_peer(root:&ActualRaft,registry:&ActualRaft,worker:&ActualRaft,request:WorkerPeerRequest,coordinator_certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<WorkerPeerIdentityObservation,ReadFailure>{
 if request.route.scope_id!=WORKER_REGISTRY_SCOPE||request.original_leaf_sha256==[0;32]||request.original_leaf_sha256==coordinator_certificate||request.route.validate().is_err()||request.expected.as_ref().is_some_and(|v|worker_model::registration_key(1,WORKER_REGISTRY_SCOPE,v).is_err()){return Err(ReadFailure::PermissionDenied)}
 if deadline.absolute!=request.absolute_deadline{return Err(ReadFailure::Unavailable)}deadline_check(deadline,clock.as_ref(),None)?;
 let caller_before=authorize(root,registry,request.route.clone(),coordinator_certificate,deadline,clock.clone()).await?;
 let before=worker_root(root,&caller_before,&request,deadline,clock.clone()).await?;
 let descriptor=caller_before.cut.target_group.clone();let route=request.route.clone();let expected=before.value.identity.clone();let expected_pool=before.value.enrollment.qualified_worker_pool_id.clone();let before_time=before.observed;
 let selected=with_verified_view(worker,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if observed<before_time{return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_membership(selected,&descriptor,cluster,group,applied){return Ok(Err(e))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&route)?{return Ok(Err(e))}
  let Some(raw)=view.read(Family::State,&state_model::route_key(selected.generation,WORKER_REGISTRY_SCOPE).map_err(err)?).map_err(err)?else{return inner.corrupt("worker telemetry missing selected route")};
  let(_,_,activation)=state_model::decode_route(&raw).map_err(err)?;
  let raw_reg=view.read(Family::State,&worker_model::registration_key(selected.generation,WORKER_REGISTRY_SCOPE,&expected).map_err(err)?).map_err(err)?;
  let raw_lease=view.read(Family::State,&worker_model::lease_key(selected.generation,WORKER_REGISTRY_SCOPE,&expected).map_err(err)?).map_err(err)?;
  let(reg,lease)=match(raw_reg,raw_lease){(None,None)=>return Ok(Err(ReadFailure::PermissionDenied)),(Some(r),Some(l))=>(WorkerRegistrationRecord::decode(&r).map_err(err)?,WorkerLeaseRecord::decode(&l).map_err(err)?),_=>return inner.corrupt("worker telemetry incomplete current registration/lease")};
  let current=worker_model::WorkerMember::join_records(reg,lease.clone()).map_err(err)?;
  if lease.revision>applied.index||current.fence.identity.worker_id!=expected.worker_id{return inner.corrupt("worker telemetry current record identity/revision mismatch")}
  let Some(raw)=view.read(Family::State,&state_model::clock_key(selected.generation,WORKER_REGISTRY_SCOPE).map_err(err)?).map_err(err)?else{return inner.corrupt("worker telemetry missing current clock")};
  let(_,floor)=state_model::decode_clock(&raw).map_err(err)?;
  if current.registered_at>floor{return inner.corrupt("worker telemetry registration beyond committed clock floor")}
  if current.fence.identity==expected&&current.qualified_worker_pool_id!=expected_pool{return inner.corrupt("immutable worker pool differs from current root enrollment")}
  if current.fence.identity!=expected||lease.lifecycle!=WorkerLifecycle::Ready||lease.expires_at<=observed{return Ok(Err(ReadFailure::PermissionDenied))}
  let inventory_sha256=Sha256::digest(&current.registration.capability_inventory).into();
  Ok(Ok((selected.generation,activation,lease,inventory_sha256)))
 }).await?;
 let caller_after=authorize(root,registry,request.route.clone(),coordinator_certificate,deadline,clock.clone()).await?;
 if caller_before.cut!=caller_after.cut||caller_before.fence!=caller_after.fence||caller_before.member_revision!=caller_after.member_revision||caller_before.credential_revision!=caller_after.credential_revision||!caller_before.root_applied.at_or_before(caller_after.root_applied)||!caller_before.registry_applied.at_or_before(caller_after.registry_applied)||caller_after.observed<selected.observed{return Err(ReadFailure::Unavailable)}
 let after=worker_root(root,&caller_after,&request,deadline,clock.clone()).await?;
 if before.value!=after.value||!before.applied.at_or_before(after.applied)||after.observed<caller_after.observed{return Err(ReadFailure::PermissionDenied)}
 deadline_check(deadline,clock.as_ref(),Some(after.observed))?;
 let(generation,activation_version,lease,inventory_sha256)=selected.value;let cap=InstantValue{epoch_second:deadline.start_wall.epoch_second.checked_add(5).ok_or(ReadFailure::Unavailable)?,nano:deadline.start_wall.nano};let expires_at=lease.expires_at.min(caller_after.authority_expires_at()).min(request.absolute_deadline).min(cap);
 let now=clock.now().map_err(|_|ReadFailure::Unavailable)?;
 match deadline.check(now,Some(after.observed)){Ok(())=>(),Err(DeadlineFailure::Exceeded)=>return Err(ReadFailure::DeadlineExceeded),Err(DeadlineFailure::ClockRegressed)=>return Err(ReadFailure::Unavailable)}
 if now>=expires_at{return Err(ReadFailure::PermissionDenied)}
 Ok(WorkerPeerIdentityObservation{route:request.route,generation,activation_version,applied:selected.applied,observed_at:selected.observed,expires_at,lease,original_leaf_sha256:request.original_leaf_sha256,root_authority_epoch:caller_after.cut.root.authority_epoch,root_applied:after.applied,root_enrollment_revision:after.value.revision,inventory_sha256,coordinator_fence:caller_after.fence})
}

// Separate actual service methods consume the same identity fact, never each
// other's public soft/private response or authority.
pub(crate) async fn verify_worker_telemetry(root:&ActualRaft,registry:&ActualRaft,worker:&ActualRaft,request:WorkerTelemetryRequest,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<WorkerPeerIdentityObservation,ReadFailure>{
 verify_worker_peer(root,registry,worker,WorkerPeerRequest{route:request.route,original_leaf_sha256:request.original_leaf_sha256,expected:Some(request.expected),absolute_deadline:request.absolute_deadline},certificate,deadline,clock).await
}
pub(crate) async fn verify_worker_private(root:&ActualRaft,registry:&ActualRaft,worker:&ActualRaft,request:WorkerPrivatePeerRequest,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<WorkerPeerIdentityObservation,ReadFailure>{
 verify_worker_peer(root,registry,worker,WorkerPeerRequest{route:request.route,original_leaf_sha256:request.original_leaf_sha256,expected:request.expected,absolute_deadline:request.absolute_deadline},certificate,deadline,clock).await
}
