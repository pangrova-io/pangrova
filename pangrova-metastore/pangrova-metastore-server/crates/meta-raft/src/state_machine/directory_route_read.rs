//! Strong current root route lookup for the original enrolled TLS process.
//! Dynamic lookup is not a permission or peer redirect. Initial own-registry
//! lookup is allowed before hard membership; other Coordinator scopes use
//! the same actual current membership/role verifier as ordinary reads.
use std::{io,sync::Arc};
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},root_directory_model::{self,RootActorEnrollment,RootActorProcess,RootActorRole,RouteState,ROOT_DIRECTORY_SCOPE},storage_model::PersistedLogId,coordinator_model::COORDINATOR_REGISTRY_SCOPE,worker_model::WORKER_REGISTRY_SCOPE};
use meta_storage::Family;
use super::{StateMachine,authority_read::{authorize,decode_scope,decode_group,exact_membership,require_ready_root},current_anchor_read::{with_verified_view,exact_scope,deadline_check,ReadFailure,TrustedReadClock},read_deadline::ReadDeadline};
use crate::codec::MetaConfig;type ActualRaft=openraft::Raft<MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct ResolvedScopeRoute{pub route:MetaScopeRoute,pub root_applied:PersistedLogId,pub group_membership:PersistedLogId,pub observed_at:InstantValue,pub expires_at:InstantValue}
pub(crate) async fn resolve_scope(root:&ActualRaft,root_route:MetaScopeRoute,scope_id:Vec<u8>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ResolvedScopeRoute,ReadFailure>{
 if root_route.scope_id!=ROOT_DIRECTORY_SCOPE||root_directory_model::scope_key(1,&scope_id).is_err()||certificate==[0;32]{return Err(ReadFailure::PermissionDenied)}
 let initial_root=root_route.clone();
 let selected=with_verified_view(root,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
  let Some(root)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};if root.state!=RouteState::Active||root.binding().map_err(err)?!=root_route{return Ok(Err(ReadFailure::StaleRoute))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&root_route)?{return Ok(Err(e))}
  let Some(root_group)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};if let Err(e)=exact_membership(selected,&root_group,cluster,group,applied){return Ok(Err(e))}
  let Some(raw)=view.read(Family::State,&root_directory_model::actor_enrollment_key(selected.generation,certificate).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};let(rev,actor)=RootActorEnrollment::decode(&raw).map_err(err)?;if rev>applied.index||actor.certificate_sha256!=certificate{return inner.corrupt("directory enrollment key/revision mismatch")}
  let process=RootActorProcess::for_actor(&actor).map_err(err)?;let Some(process_raw)=view.read(Family::State,&process.key(selected.generation).map_err(err)?).map_err(err)?else{return inner.corrupt("directory actor permanent process missing")};let(pr,index)=RootActorProcess::decode(&process_raw).map_err(err)?;if pr>applied.index||index!=process{return inner.corrupt("directory actor permanent process mismatch")}
  if !actor.active||actor.cluster_incarnation!=cluster||actor.root_authority_epoch!=root_route.authority_epoch||actor.allowed_scopes.binary_search(&scope_id).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  let own=match actor.role{RootActorRole::Coordinator=>scope_id==COORDINATOR_REGISTRY_SCOPE,RootActorRole::Worker=>scope_id==WORKER_REGISTRY_SCOPE,RootActorRole::Administrator|RootActorRole::BackupProvider=>scope_id==ROOT_DIRECTORY_SCOPE,RootActorRole::AuthenticationIssuer|RootActorRole::CatalogConfigProvider=>scope_id==root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE,RootActorRole::Shuffle=>scope_id==root_directory_model::SHUFFLE_CUSTODY_SCOPE,RootActorRole::QueryJournalProvider=>scope_id==root_directory_model::EXECUTION_OWNER_SCOPE};
  if !own&&actor.role!=RootActorRole::Coordinator{return Ok(Err(ReadFailure::PermissionDenied))}
  let Some(directory)=decode_scope(inner,view,selected,&scope_id,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};let route=directory.binding().map_err(err)?;if !directory.permits_ordinary(&route).map_err(err)?{return Ok(Err(ReadFailure::Unavailable))}
  // Initial one selected group only. A future physical group relocation
  // requires the real independently authenticated selected target owner.
  if route.group_id!=group{return Ok(Err(ReadFailure::Unavailable))}if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&route)?{return Ok(Err(e))}
  if scope_id!=ROOT_DIRECTORY_SCOPE{
   let key=meta_protocol::scope_recovery_release::scope_recovery_qualified_key(selected.generation,&scope_id).map_err(err)?;
   let Some(raw)=view.read(Family::State,&key).map_err(err)?else{return inner.corrupt("active directory route missing exact recovery qualification")};
   let qualification=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::decode(&raw).map_err(err)?;
   if qualification.require_route(&directory,applied).is_err(){return Ok(Err(ReadFailure::StaleRoute))}
  }
  if own&&actor.registry_authority_epoch!=route.authority_epoch{return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok((route,root_group.membership_log_id,own)))
 }).await?;
 let(route,membership,own)=selected.value;let wall_cap=InstantValue{epoch_second:deadline.start_wall.epoch_second.checked_add(5).ok_or(ReadFailure::DeadlineExceeded)?,nano:deadline.start_wall.nano};
 if own{deadline_check(deadline,clock.as_ref(),Some(selected.observed))?;return Ok(ResolvedScopeRoute{route,root_applied:selected.applied,group_membership:membership,observed_at:selected.observed,expires_at:deadline.absolute.min(wall_cap)})}
 let current=authorize(root,root,route.clone(),certificate,deadline,clock.clone()).await?;
 if current.cut.root!=initial_root||current.cut.target!=route||current.cut.target_group.membership_log_id!=membership||!selected.applied.at_or_before(current.root_applied)||current.observed<selected.observed{return Err(ReadFailure::StaleRoute)}
 let expiry=deadline.absolute.min(wall_cap).min(current.member_expires_at);let now=clock.now().map_err(|_|ReadFailure::Unavailable)?;if now>=expiry{return Err(ReadFailure::DeadlineExceeded)}deadline_check(deadline,clock.as_ref(),Some(current.observed))?;
 Ok(ResolvedScopeRoute{route,root_applied:current.root_applied,group_membership:membership,observed_at:current.observed,expires_at:expiry})
}
