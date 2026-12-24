//! Request-time authority for an internal Coordinator's exact execution read.
//! No bearer authorization, watch/cache fallback or arbitrary storage lookup.
use super::{StateMachine,apply_core::{Inner,Selected},current_anchor_read::{ReadRequest,ReadOutcome,ReadFailure,TrustedReadClock,with_verified_view,exact_scope,deadline_check,read_current_anchor_checked},read_deadline::{ReadDeadline,DeadlineFailure}};
use crate::codec::{MetaConfig,stored_from_library};
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue},coordinator_model::{self,CoordinatorFence,CoordinatorCredentialIndex,CoordinatorMembershipCell,VerifiedCoordinatorActor,CoordinatorPurpose,COORDINATOR_REGISTRY_SCOPE},root_directory_model::{self,GroupDescriptor,ScopeRoute,RootActorEnrollment,RootActorProcess,ROOT_DIRECTORY_SCOPE},state_model,storage_model::PersistedLogId};
use meta_storage::{Family,ReadView};
use openraft::Raft;
use std::{io,sync::Arc};
type ActualRaft=Raft<MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

#[derive(Clone,Debug,Eq,PartialEq)]
pub(super) struct DirectoryCut{pub(super) enrollment_revision:u64,pub(super) enrollment:RootActorEnrollment,pub(super) root:MetaScopeRoute,pub(super) target:MetaScopeRoute,pub(super) registry:MetaScopeRoute,pub(super) root_group:GroupDescriptor,pub(super) registry_group:GroupDescriptor,pub(super) target_group:GroupDescriptor}
/// Private and only constructed through actual root + registry ReadIndex.
#[derive(Clone,Debug,Eq,PartialEq)]
pub(super) struct VerifiedActorContext{pub(super) certificate:[u8;32],pub(super) fence:CoordinatorFence,pub(super) member_revision:u64,pub(super) credential_revision:u64,pub(super) member_expires_at:InstantValue,pub(super) cut:DirectoryCut,pub(super) root_applied:PersistedLogId,pub(super) registry_applied:PersistedLogId,pub(super) observed:InstantValue}

pub(super) fn exact_membership(selected:&Selected,expected:&GroupDescriptor,cluster:&[u8],group:&[u8],applied:PersistedLogId)->Result<(),ReadFailure>{
 if expected.cluster_incarnation!=cluster||expected.group_id!=group{return Err(ReadFailure::StaleRoute)}
 let membership=stored_from_library(&selected.applied.1);
 let nodes:Vec<_>=expected.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect();
 if membership.log_id!=Some(expected.membership_log_id)||!expected.membership_log_id.at_or_before(applied)||membership.membership.configs!=expected.voter_configs||membership.membership.nodes!=nodes{return Err(ReadFailure::Unavailable)}
 Ok(())
}
pub(super) fn decode_scope(inner:&Inner,view:&ReadView<'_>,selected:&Selected,scope:&[u8],cluster:&[u8],applied:PersistedLogId)->io::Result<Option<ScopeRoute>>{
 let Some(raw)=view.read(Family::State,&root_directory_model::scope_key(selected.generation,scope).map_err(err)?).map_err(err)?else{return Ok(None)};
 let route=ScopeRoute::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
 if route.cluster_incarnation!=cluster||route.stable_scope_id!=scope||route.directory_revision>applied.index{return inner.corrupt("directory scope identity/revision invalid")}
 Ok(Some(route))
}
pub(super) fn decode_group(inner:&Inner,view:&ReadView<'_>,selected:&Selected,group:&[u8],cluster:&[u8],applied:PersistedLogId)->io::Result<Option<GroupDescriptor>>{
 let Some(raw)=view.read(Family::State,&root_directory_model::group_key(selected.generation,group).map_err(err)?).map_err(err)?else{return Ok(None)};
 let(rev,descriptor)=GroupDescriptor::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
 if descriptor.group_id!=group||descriptor.cluster_incarnation!=cluster||rev>applied.index{return inner.corrupt("directory group identity/revision invalid")}
 Ok(Some(descriptor))
}
pub(super) fn require_ready_root(inner:&Inner,view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId)->io::Result<Result<(),ReadFailure>>{
 let Some(raw)=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(err)?else{return Ok(Err(ReadFailure::Unavailable))};
 let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
 if marker.ready.as_ref().is_none_or(|r|!r.ready_at.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
 let Some(raw)=view.read(Family::State,&meta_protocol::root_genesis::root_genesis_history_key(selected.generation).map_err(err)?).map_err(err)?else{return inner.corrupt("ready signed root lacks exact original history")};
 let history=meta_protocol::root_genesis::RootGenesisHistory::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
 if history.marker!=marker||history.require_applied(applied).is_err(){return inner.corrupt("root current history and committed physical marker differ")}
 Ok(Ok(()))
}
pub(super) async fn authorize(root:&ActualRaft,registry:&ActualRaft,target:MetaScopeRoute,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<VerifiedActorContext,ReadFailure>{
 if certificate==[0;32]{return Err(ReadFailure::PermissionDenied)}
 let root_cut=with_verified_view(root,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
  let Some(root_scope)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let root_route=root_scope.binding().map_err(err)?;
  if root_scope.state!=root_directory_model::RouteState::Active||root_scope.transfer_id.is_some()||root_route.group_id!=group{return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&root_route)?{return Ok(Err(e))}
  let Some(root_group)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  if let Err(e)=exact_membership(selected,&root_group,cluster,group,applied){return Ok(Err(e))}
  let Some(target_scope)=decode_scope(inner,view,selected,&target.scope_id,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
  if !target_scope.permits_ordinary(&target).map_err(err)?{return Ok(Err(ReadFailure::StaleRoute))}
  let Some(registry_scope)=decode_scope(inner,view,selected,COORDINATOR_REGISTRY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let registry=registry_scope.binding().map_err(err)?;
  if !registry_scope.permits_ordinary(&registry).map_err(err)?{return Ok(Err(ReadFailure::Unavailable))}
  let Some(registry_group)=decode_group(inner,view,selected,&registry.group_id,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let Some(target_group)=decode_group(inner,view,selected,&target.group_id,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let Some(raw)=view.read(Family::State,&root_directory_model::actor_enrollment_key(selected.generation,certificate).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let(enrollment_revision,enrollment)=RootActorEnrollment::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
  if enrollment_revision>applied.index||enrollment.certificate_sha256!=certificate{return inner.corrupt("root actor enrollment key/revision mismatch")}
  let process=RootActorProcess::for_actor(&enrollment).map_err(err)?;
  let Some(raw)=view.read(Family::State,&process.key(selected.generation).map_err(err)?).map_err(err)?else{return inner.corrupt("root actor missing exact process index")};
  let(pr,index)=RootActorProcess::decode(&raw).map_err(|e|{inner.db.quarantine();err(e)})?;
  if pr>applied.index||index!=process{return inner.corrupt("root actor process index mismatch")}
  if !enrollment.permits_coordinator_read(&root_route,&registry,&target,certificate){return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok(DirectoryCut{enrollment_revision,enrollment,root:root_route,target,registry,root_group,registry_group,target_group}))
 }).await?;
 let cut=root_cut.value;let lookup=cut.clone();
 let member=with_verified_view(registry,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if observed<root_cut.observed{return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_membership(selected,&lookup.registry_group,cluster,group,applied){return Ok(Err(e))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&lookup.registry)?{return Ok(Err(e))}
  let Some(credential_raw)=view.read(Family::Auxiliary,&coordinator_model::credential_key(selected.generation,certificate).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let(credential_revision,credential)=CoordinatorCredentialIndex::decode(&credential_raw).map_err(|e|{inner.db.quarantine();err(e)})?;
  if credential_revision>applied.index||credential.certificate_sha256!=certificate{return inner.corrupt("credential key/revision mismatch")}
  if credential.retired{return Ok(Err(ReadFailure::PermissionDenied))}
  let Some(member_raw)=view.read(Family::State,&coordinator_model::member_key(selected.generation,&credential.fence.identity.coordinator_id).map_err(err)?).map_err(err)?else{return inner.corrupt("current credential missing member")};
  let(member_revision,cell)=CoordinatorMembershipCell::decode(&member_raw).map_err(|e|{inner.db.quarantine();err(e)})?;
  if member_revision>applied.index||cell.member.fence!=credential.fence{return inner.corrupt("credential member identity/revision mismatch")}
  let Some(clock_raw)=view.read(Family::State,&state_model::clock_key(selected.generation,COORDINATOR_REGISTRY_SCOPE).map_err(err)?).map_err(err)?else{return inner.corrupt("registry missing clock floor")};
  let(_,floor)=state_model::decode_clock(&clock_raw).map_err(err)?;
  if cell.require_clock_floor(floor).is_err(){return inner.corrupt("registry member beyond clock floor")}
  if cell.enrollment.enrollment_revision!=lookup.enrollment_revision||cell.member.fence.identity.coordinator_id!=lookup.enrollment.logical_id||cell.member.fence.identity.incarnation!=lookup.enrollment.process_incarnation{return Ok(Err(ReadFailure::PermissionDenied))}
  if credential.require_current(&cell,&lookup.registry,certificate).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  let actor=VerifiedCoordinatorActor{fence:credential.fence.clone(),membership_route:lookup.registry.clone(),authorized_route:lookup.target.clone()};
  if coordinator_model::check_actor(&cell.member,&actor,&lookup.registry,&lookup.target,observed,CoordinatorPurpose::ExistingExecutionRead,None).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok((actor.fence,member_revision,credential_revision,cell.member.expires_at)))
 }).await?;
 Ok(VerifiedActorContext{certificate,fence:member.value.0,member_revision:member.value.1,credential_revision:member.value.2,member_expires_at:member.value.3,cut,root_applied:root_cut.applied,registry_applied:member.applied,observed:member.observed})
}

/// Reads only the original internal current ExecutionAnchor operation. Root,
/// registry and target are actual same-owner Raft handles from trusted host
/// assembly; the certificate hash is derived from verified mTLS leaf DER.
/// This is *not* a generic ACL grant or write authorization.
pub(crate) async fn read_authorized_current_anchor(root:&ActualRaft,registry:&ActualRaft,target:&ActualRaft,request:ReadRequest,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->ReadOutcome{
 if deadline.absolute!=request.absolute_deadline{return ReadOutcome::Unavailable(ReadFailure::Unavailable)}
 if let Err(e)=deadline_check(deadline,clock.as_ref(),None){return ReadOutcome::Unavailable(e)}
 let before=match authorize(root,registry,request.route.clone(),certificate,deadline,clock.clone()).await{Ok(v)=>v,Err(e)=>return ReadOutcome::Unavailable(e)};
 let descriptor=before.cut.target_group.clone();let after_first=before.observed;
 let answer=read_current_anchor_checked(target,request.clone(),deadline,clock.clone(),move|selected,cluster,group,applied,observed|{
  if observed<after_first{return Err(ReadFailure::Unavailable)}exact_membership(selected,&descriptor,cluster,group,applied)
 }).await;
 let ReadOutcome::Observation{observed_at,live,..}=&answer else{return answer};
 let after=match authorize(root,registry,request.route,certificate,deadline,clock.clone()).await{Ok(v)=>v,Err(e)=>return ReadOutcome::Unavailable(e)};
 if before.cut!=after.cut||before.fence!=after.fence||before.member_revision!=after.member_revision||before.credential_revision!=after.credential_revision||before.member_expires_at!=after.member_expires_at||!before.root_applied.at_or_before(after.root_applied)||!before.registry_applied.at_or_before(after.registry_applied)||after.observed<*observed_at{return ReadOutcome::Unavailable(ReadFailure::Unavailable)}
 if let Err(e)=deadline_check(deadline,clock.as_ref(),Some(after.observed)){return ReadOutcome::Unavailable(e)}
 let final_wall=match clock.now(){Ok(v)=>v,Err(_)=>return ReadOutcome::Unavailable(ReadFailure::Unavailable)};
 match deadline.check(final_wall,Some(after.observed)){Ok(())=>(),Err(DeadlineFailure::Exceeded)=>return ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded),Err(DeadlineFailure::ClockRegressed)=>return ReadOutcome::Unavailable(ReadFailure::Unavailable)};
 if let Err(e)=final_lease_check(final_wall,after.member_expires_at,live.as_ref().map(|a|a.expires_at)){return ReadOutcome::Unavailable(e)}
 answer
}


fn final_lease_check(wall:InstantValue,actor_expires:InstantValue,anchor_expires:Option<InstantValue>)->Result<(),ReadFailure>{
 if wall>=actor_expires{return Err(ReadFailure::PermissionDenied)}
 if anchor_expires.is_some_and(|t|wall>=t){return Err(ReadFailure::Unavailable)}Ok(())
}
#[cfg(test)]
mod tests {
 use super::*;
 #[test]fn final_actor_expiry_never_publishes_live_or_known_absence(){
  let t=|epoch_second|InstantValue{epoch_second,nano:0};
  assert_eq!(final_lease_check(t(10),t(10),Some(t(20))),Err(ReadFailure::PermissionDenied));
  assert_eq!(final_lease_check(t(10),t(10),None),Err(ReadFailure::PermissionDenied));
  assert_eq!(final_lease_check(t(10),t(20),Some(t(10))),Err(ReadFailure::Unavailable));
  assert_eq!(final_lease_check(t(10),t(20),None),Ok(()));
 }
}

/// Transport-only local committed root view, never a user read or permission
/// grant. Root election cannot require its own quorum ReadIndex before peer
/// messages can be authenticated. No fallback after signed genesis consumed.
pub(crate) async fn local_root_peer_descriptor(raft:&ActualRaft)->io::Result<GroupDescriptor>{
 let (descriptor,_,_)=local_root_cut(raft).await?;Ok(descriptor)
}
/// Transport-only acknowledgement from the same actual selected committed
/// root descriptor, marker and applied boundary, one pinned view.
pub(crate) async fn local_root_genesis_ack(raft:&ActualRaft,placement:&meta_protocol::state_model::GroupPlacementIdentity,
 expected_signed:[u8;32],expected_genesis:[u8;32],expected_membership:[u8;32],expected_id:meta_protocol::storage_model::PersistedLogId)
 ->io::Result<meta_protocol::root_genesis::RootGenesisAppliedAck>{
 let (descriptor,marker,applied)=local_root_cut(raft).await?;
 let own=descriptor.replica_nodes.iter().find(|v|v.voter&&&v.placement==placement).ok_or_else(||err("local root voter not selected"))?;
 if descriptor.membership_log_id.index!=0||marker.signed_manifest_sha256!=expected_signed||
  marker.root_genesis_sha256!=expected_genesis||marker.initial_membership_sha256!=expected_membership||
  marker.committed_at!=Some(expected_id){return Err(err("actual root genesis acknowledgement differs from original commitment"))}
 Ok(meta_protocol::root_genesis::RootGenesisAppliedAck{node_id:placement.node_id,storage_generation:placement.storage_generation,
    process_incarnation:own.process_incarnation.clone(),peer_certificate_sha256:own.peer_certificate_sha256,
    signed_manifest_sha256:marker.signed_manifest_sha256,root_genesis_sha256:marker.root_genesis_sha256,initial_membership_sha256:marker.initial_membership_sha256,
    genesis_applied:expected_id,local_applied:applied})
}
async fn local_root_cut(raft:&ActualRaft)->io::Result<(GroupDescriptor,meta_protocol::root_genesis::RootGenesisCommitment,meta_protocol::storage_model::PersistedLogId)>{
 raft.with_state_machine(|sm|Box::pin(async move{
  let core=sm.current_read_core();let(cluster,group)=sm.current_group_identity();
  core.run(move|inner|local_root_selected_cut(inner,&cluster,&group)).await
 })).await.map_err(err)?
}
/// The exact same local selected-directory check for a prepared, not-yet-run
/// root recovery owner. Opening/reading a second physical DB is forbidden.
pub(super) fn local_root_selected_cut(inner:&Inner,cluster:&[u8],group:&[u8])->io::Result<(GroupDescriptor,meta_protocol::root_genesis::RootGenesisCommitment,PersistedLogId)>{
   inner.db.check_healthy().map_err(err)?;let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   let applied=selected.applied.0.as_ref().map(crate::codec::log_from_library).ok_or_else(||err("root local transport has no committed applied state"))?;
   let raw=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(err)?.ok_or_else(||err("root transport lacks signed physical genesis commitment"))?;
   let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
   if marker.committed_at.is_none_or(|id|!id.at_or_before(applied)){return Err(err("root transport genesis not committed"))}
   let history_raw=view.read(Family::State,&meta_protocol::root_genesis::root_genesis_history_key(selected.generation).map_err(err)?).map_err(err)?
       .ok_or_else(||err("root selected portable genesis history absent"))?;
   let history=meta_protocol::root_genesis::RootGenesisHistory::decode(&history_raw).map_err(err)?;
   history.require_applied(applied).map_err(err)?;
   if history.marker!=marker{return inner.corrupt("root transport selected history differs from exact local marker")}

   let route=decode_scope(inner,&view,&selected,ROOT_DIRECTORY_SCOPE,&cluster,applied)?.ok_or_else(||err("root local transport lacks current root scope"))?;
   if route.home_group_id!=group||route.state!=root_directory_model::RouteState::Active||route.transfer_id.is_some(){return Err(err("root transport route differs from current root owner"))}
   let group_descriptor=decode_group(inner,&view,&selected,&group,&cluster,applied)?.ok_or_else(||err("root local transport lacks current descriptor"))?;
   exact_membership(&selected,&group_descriptor,&cluster,&group,applied).map_err(|_|err("root local transport membership is not exact current descriptor"))?;
   if group_descriptor.membership_log_id.index==0{
    marker.require_initial_membership(&crate::codec::stored_from_library(&selected.applied.1),inner.entry_limits.membership).map_err(err)?;
   }
   inner.db.check_healthy().map_err(err)?;Ok((group_descriptor,marker,applied))

}

/// Non-root transport resolves the actual current root directory under
/// a fresh quorum barrier with one trusted host deadline. Caller still
/// checks exact current local membership for an assigned target group.
pub(crate) async fn read_directory_group(root:&ActualRaft,target_group:Vec<u8>,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<GroupDescriptor,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
  let Some(root_scope)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let root_route=root_scope.binding().map_err(err)?;
  if root_scope.state!=root_directory_model::RouteState::Active||root_scope.transfer_id.is_some(){return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&root_route)?{return Ok(Err(e))}
  let Some(root_descriptor)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  if let Err(e)=exact_membership(selected,&root_descriptor,cluster,group,applied){return Ok(Err(e))}
  let Some(descriptor)=decode_group(inner,view,selected,&target_group,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};Ok(Ok(descriptor))
 }).await?;Ok(cut.value)
}

/// Current selected root route lookup for actual local scope-owner selection.
/// No known-absent or redirect fallback, and no ordinary provisioning route.
pub(crate) async fn read_directory_scope(root:&ActualRaft,target_scope:Vec<u8>,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ScopeRoute,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
  let Some(root_scope)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let root_route=root_scope.binding().map_err(err)?;
  if root_scope.state!=root_directory_model::RouteState::Active||root_scope.transfer_id.is_some(){return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&root_route)?{return Ok(Err(e))}
  let Some(root_descriptor)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  if let Err(e)=exact_membership(selected,&root_descriptor,cluster,group,applied){return Ok(Err(e))}
  let Some(scope)=decode_scope(inner,view,selected,&target_scope,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
  if scope.state!=root_directory_model::RouteState::Active{return Ok(Err(ReadFailure::Unavailable))}
  let Some(_descriptor)=decode_group(inner,view,selected,&scope.home_group_id,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
  Ok(Ok(scope))
 }).await?;Ok(cut.value)
}
