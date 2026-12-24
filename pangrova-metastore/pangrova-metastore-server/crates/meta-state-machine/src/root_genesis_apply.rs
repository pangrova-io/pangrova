//! Only deterministic initial root authority. Trusted physical creation must
//! already have persisted same signed commitment; no ordinary write can
//! create root state without it.
use meta_protocol::{root_genesis::{RootGenesisCommand,RootGenesisCommitment,ROOT_GENESIS_KEY},root_directory_model::{self,RootActorProcess,ROOT_DIRECTORY_SCOPE},state_model::{self},storage_model::{PersistedLogId,PersistedStoredMembership},command_model::TypedResponse,snapshot_model::SnapshotLimits};
use meta_storage::{AtomicBatch,Family,ReadView,ScanStart,StateFamily};
use std::io;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
pub fn stage(view:&ReadView<'_>,generation:u64,command:&RootGenesisCommand,applied:PersistedLogId,membership:&PersistedStoredMembership,batch:&mut AtomicBatch,limits:super::ApplyLimits,snapshot_limits:SnapshotLimits)->io::Result<TypedResponse>{
 let Some(marker_raw)=view.read(Family::HardState,ROOT_GENESIS_KEY).map_err(err)?else{return Err(err("root genesis absent trusted physical signed commitment"))};
 let mut marker=RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
 if marker.root_genesis_sha256!=command.digest().map_err(err)?{return Err(err("root genesis command differs from trusted signed commitment"))}
 batch.compare(Family::HardState,ROOT_GENESIS_KEY,Some(&marker_raw)).map_err(err)?;
 if let Some(id)=marker.committed_at{
  if !id.at_or_before(applied)||id.index>=applied.index{return Err(err("root genesis committed marker beyond current apply"))}
  return Ok(TypedResponse::ControlApplied{applied_revision:id.index})
 }
 marker.require_initial_membership(membership,snapshot_limits.membership).map_err(err)?;
 let body=command.body().map_err(err)?;
 if marker.unreleased_max_log_entries!=body.unreleased_max_log_entries||marker.unreleased_max_log_bytes!=body.unreleased_max_log_bytes{return Err(err("signed root unreleased log cap differs from immutable marker"))}
 let nodes:Vec<_>=body.group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect();
 if applied.index==0||membership.log_id!=Some(body.group.membership_log_id)||membership.membership.configs!=body.group.voter_configs||membership.membership.nodes!=nodes{return Err(err("root genesis differs from exact committed initial membership"))}
 let (lo,hi)=state_model::generation_range(generation).map_err(err)?;
 for family in [StateFamily::State,StateFamily::Auxiliary]{
  let mut cursor=view.state_cursor(family,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?;
  let page=cursor.next_page(1,limits.scan_bytes).map_err(err)?;
  if !page.records.is_empty()||page.has_more{return Err(err("root genesis requires truly empty selected generation"))}
 }
 let rows=planned_rows(&body,generation,applied.index,limits,snapshot_limits)?;
 for (key,value) in rows{batch.compare(Family::State,&key,None).map_err(err)?;batch.put(Family::State,&key,&value).map_err(err)?;}
 marker.committed_at=Some(applied);
 let history=meta_protocol::root_genesis::RootGenesisHistory{marker:marker.clone(),canonical_genesis:command.canonical_body.clone(),canonical_ready:None,canonical_release:None};
 let key=meta_protocol::root_genesis::root_genesis_history_key(generation).map_err(err)?;
 batch.compare(Family::State,&key,None).map_err(err)?;batch.put(Family::State,&key,&history.encode().map_err(err)?).map_err(err)?;
 batch.put(Family::HardState,ROOT_GENESIS_KEY,&marker.encode().map_err(err)?).map_err(err)?;
 Ok(TypedResponse::ControlApplied{applied_revision:applied.index})
}

/// Actual trusted startup and deterministic apply both use this same
/// canonical plan and physical preflight. No independent local user policy.
pub fn preflight(command:&RootGenesisCommand,apply:super::ApplyLimits,snapshot:SnapshotLimits,batch:meta_storage::BatchLimits)->io::Result<()>{
 let body=command.body().map_err(err)?;let mut rows=planned_rows(&body,1,1,apply,snapshot)?;
 let placeholder=RootGenesisCommitment{signed_manifest_sha256:[1;32],root_genesis_sha256:command.digest().map_err(err)?,initial_membership_sha256:[2;32],unreleased_max_log_entries:body.unreleased_max_log_entries,unreleased_max_log_bytes:body.unreleased_max_log_bytes,committed_at:Some(PersistedLogId{term:1,node_id:body.group.membership_log_id.node_id,index:1}),ready:None,retention_released:None};
 let history=meta_protocol::root_genesis::RootGenesisHistory{marker:placeholder,canonical_genesis:command.canonical_body.clone(),canonical_ready:None,canonical_release:None};
 let size=history.max_encoded_bytes().map_err(err)?;
 if size>snapshot.max_value_bytes{return Err(err("root signed history future proof exceeds local snapshot value capacity"))}
 rows.push((meta_protocol::root_genesis::root_genesis_history_key(1).map_err(err)?,history.encode().map_err(err)?));
 let max_key=rows.iter().map(|(k,_)|k.len()).max().unwrap_or(0).max(64);
 let max_value=rows.iter().map(|(_,v)|v.len()).max().unwrap_or(0).max(meta_protocol::storage_model::max_encoded_envelope_bytes(snapshot.membership.max_payload_bytes).map_err(err)?);
 // Exact initial row compares and puts plus selector, membership, progress
 // and signed physical marker; conservative admitted physical requirement.
 let n=rows.len().checked_mul(2).and_then(|v|v.checked_add(8)).ok_or_else(||err("root genesis operation count overflow"))?;
 let bytes=n.checked_mul(max_key.checked_add(max_value).ok_or_else(||err("root genesis record bound overflow"))?).ok_or_else(||err("root genesis batch bound overflow"))?;
 if !batch.covers(n,max_key,max_value,bytes){return Err(err("signed root genesis exceeds actual physical batch capability"))}Ok(())
}
fn planned_rows(body:&meta_protocol::root_genesis::RootGenesisBody,generation:u64,revision:u64,limits:super::ApplyLimits,snapshot_limits:SnapshotLimits)->io::Result<Vec<(Vec<u8>,Vec<u8>)>>{
 let route=body.route(revision).map_err(err)?;let scope=ROOT_DIRECTORY_SCOPE;
 let process=RootActorProcess::for_actor(&body.admin).map_err(err)?;
 let authority_rows=[
  (root_directory_model::group_key(generation,&body.group.group_id).map_err(err)?,body.group.encode(revision).map_err(err)?),
  (root_directory_model::scope_key(generation,scope).map_err(err)?,route.encode().map_err(err)?),
  (root_directory_model::actor_enrollment_key(generation,body.admin.certificate_sha256).map_err(err)?,body.admin.encode(revision).map_err(err)?),
  (process.key(generation).map_err(err)?,process.encode(revision).map_err(err)?),
 ];
 let mut budget=body.directory_budget.clone();budget.groups=1;budget.scopes=1;budget.actors=1;
 budget.bytes=authority_rows.iter().try_fold(0u64,|sum,(k,v)|sum.checked_add(u64::try_from(k.len().checked_add(v.len()).ok_or_else(||err("root genesis byte overflow"))?).map_err(err)?).ok_or_else(||err("root genesis byte overflow")))?;
 budget.validate().map_err(err)?;limits.require_committed_budget(&body.receipt_budget)?;
 let a=body.archive().map_err(err)?;let archive_limits=a.retention.limits(&body.receipt_budget).map_err(err)?;
 let scope_rows=[
  (state_model::route_key(generation,scope).map_err(err)?,state_model::encode_route(&route.binding().map_err(err)?,RootGenesisCommand::ACTIVATION_VERSION,revision).map_err(err)?),
  (state_model::clock_key(generation,scope).map_err(err)?,state_model::encode_clock(body.clock,revision).map_err(err)?),
  (state_model::receipt_budget_key(generation,scope).map_err(err)?,body.receipt_budget.encode(revision).map_err(err)?),
  (state_model::archive_root_key(generation,scope).map_err(err)?,a.root.encode(revision,archive_limits).map_err(err)?),
  (state_model::archive_retention_key(generation,scope).map_err(err)?,a.retention.encode(revision).map_err(err)?),
  (state_model::archive_transfer_key(generation,scope).map_err(err)?,a.transfer.encode(revision,archive_limits.max_object_bytes).map_err(err)?),
  (state_model::archive_safety_key(generation,scope).map_err(err)?,a.barrier.encode(revision,archive_limits.max_object_bytes).map_err(err)?),
  (root_directory_model::directory_budget_key(generation).map_err(err)?,budget.encode(revision).map_err(err)?),
 ];
 // Actual committed maxima must fit local complete retained snapshot before
 // a group can adopt the signed policy. No local policy substituted for it.
 let records=budget.max_groups.checked_add(budget.max_scopes).and_then(|v|v.checked_add(budget.max_transfers)).and_then(|v|v.checked_add(budget.max_actors.checked_mul(2)?)).and_then(|v|v.checked_add(body.receipt_budget.max_count)).and_then(|v|v.checked_add(u64::try_from(scope_rows.len()).ok()?)).and_then(|v|v.checked_add(1)).ok_or_else(||err("root genesis snapshot quota overflow"))?;
 let scope_bytes=scope_rows.iter().enumerate().try_fold(0u64,|sum,(i,(k,v))|{
  let bound=match i{3=>meta_protocol::storage_model::max_encoded_envelope_bytes(meta_protocol::immutable_root_ref::MAX_ROOT_REF_BYTES+256).map_err(err)?,4=>meta_protocol::storage_model::max_encoded_envelope_bytes(512).map_err(err)?,5=>meta_protocol::storage_model::max_encoded_envelope_bytes(64*1024).map_err(err)?,6=>meta_protocol::storage_model::max_encoded_envelope_bytes(32*1024).map_err(err)?,_=>v.len()};
  sum.checked_add(u64::try_from(k.len().checked_add(bound.max(v.len())).ok_or_else(||err("root genesis scope bytes overflow"))?).map_err(err)?).ok_or_else(||err("root genesis scope bytes overflow"))
 })?;
 let placeholder=RootGenesisCommitment{signed_manifest_sha256:[1;32],root_genesis_sha256:body.digest().map_err(err)?,initial_membership_sha256:[2;32],unreleased_max_log_entries:body.unreleased_max_log_entries,unreleased_max_log_bytes:body.unreleased_max_log_bytes,committed_at:Some(PersistedLogId{term:1,node_id:body.group.membership_log_id.node_id,index:1}),ready:None,retention_released:None};
 let history=meta_protocol::root_genesis::RootGenesisHistory{marker:placeholder,canonical_genesis:body.canonical_bytes().map_err(err)?,canonical_ready:None,canonical_release:None};
 let history_size=history.max_encoded_bytes().map_err(err)?;
 if history_size>snapshot_limits.max_value_bytes{return Err(err("root genesis history future value exceeds local capability"))}
 let history_bytes=u64::try_from(meta_protocol::root_genesis::root_genesis_history_key(generation).map_err(err)?.len().checked_add(history_size).ok_or_else(||err("root genesis history bound overflow"))?).map_err(err)?;
 let bytes=budget.max_bytes.checked_add(body.receipt_budget.max_bytes).and_then(|v|v.checked_add(scope_bytes)).and_then(|v|v.checked_add(history_bytes)).ok_or_else(||err("root genesis snapshot quota overflow"))?;
 if records>body.max_group_records||bytes>body.max_group_bytes||body.max_group_records>snapshot_limits.max_records||body.max_group_bytes>snapshot_limits.max_stream_bytes{return Err(err("signed root policy exceeds complete local snapshot capability"))}
 let rows:Vec<_>=authority_rows.into_iter().chain(scope_rows).collect();
 for (key,value) in &rows{
  if key.len().saturating_sub(9)>snapshot_limits.max_key_bytes||value.len()>snapshot_limits.max_value_bytes{return Err(err("signed root genesis row exceeds local snapshot capability"))}
 }Ok(rows)
}

/// One-time exact full initial roster acknowledgement. The actual peer
/// supervisor supplies only authenticated current-voter evidence. Deterministic
/// apply rechecks the original signed marker, exact current committed initial
/// membership and every canonical voter before releasing genesis log retention.
pub fn stage_ready(view:&ReadView<'_>,generation:u64,command:&meta_protocol::root_genesis::RootGenesisReadyCommand,applied:PersistedLogId,previous:Option<PersistedLogId>,membership:&PersistedStoredMembership,batch:&mut AtomicBatch,limits:SnapshotLimits)->io::Result<TypedResponse>{
 let previous=previous.ok_or_else(||err("root genesis ready before applied membership"))?;
 let raw=view.read(Family::HardState,ROOT_GENESIS_KEY).map_err(err)?.ok_or_else(||err("root genesis ready lacks original marker"))?;
 let mut marker=RootGenesisCommitment::decode(&raw).map_err(err)?;let proof=command.proof().map_err(err)?;let digest=proof.digest().map_err(err)?;
 batch.compare(Family::HardState,ROOT_GENESIS_KEY,Some(&raw)).map_err(err)?;
 if let Some(ready)=marker.ready{
  if ready.proof_sha256!=digest||!ready.ready_at.at_or_before(previous){return Err(err("root genesis release cannot be replaced"))}
  return Ok(TypedResponse::ControlApplied{applied_revision:ready.ready_at.index})
 }
 if marker.committed_at.is_none_or(|v|!v.at_or_before(previous)){return Err(err("root genesis ready before exact committed genesis"))}
 marker.require_initial_membership(membership,limits.membership).map_err(err)?;
 let root_key=root_directory_model::scope_key(generation,ROOT_DIRECTORY_SCOPE).map_err(err)?;
 let root_raw=view.read(Family::State,&root_key).map_err(err)?.ok_or_else(||err("root genesis ready missing current root scope"))?;
 let root=root_directory_model::ScopeRoute::decode(&root_raw).map_err(err)?;
 if root.stable_scope_id!=ROOT_DIRECTORY_SCOPE||root.directory_revision>previous.index||root.state!=root_directory_model::RouteState::Active||root.transfer_id.is_some(){return Err(err("root genesis ready root scope mismatch"))}
 batch.compare(Family::State,&root_key,Some(&root_raw)).map_err(err)?;
 let group_key=root_directory_model::group_key(generation,&root.home_group_id).map_err(err)?;
 let group_raw=view.read(Family::State,&group_key).map_err(err)?.ok_or_else(||err("root genesis ready missing exact initial group"))?;
 let(rev,group)=root_directory_model::GroupDescriptor::decode(&group_raw).map_err(err)?;
 let nodes:Vec<_>=group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect();
 if rev>previous.index||group.cluster_incarnation!=root.cluster_incarnation||group.group_id!=root.home_group_id||membership.log_id!=Some(group.membership_log_id)||membership.membership.configs!=group.voter_configs||membership.membership.nodes!=nodes{return Err(err("root genesis ready exact initial group membership mismatch"))}
 proof.require(&marker,&group,previous).map_err(err)?;
 batch.compare(Family::State,&group_key,Some(&group_raw)).map_err(err)?;
 let history_key=meta_protocol::root_genesis::root_genesis_history_key(generation).map_err(err)?;
 let history_raw=view.read(Family::State,&history_key).map_err(err)?.ok_or_else(||err("root genesis ready missing exact immutable history"))?;
 let mut history=meta_protocol::root_genesis::RootGenesisHistory::decode(&history_raw).map_err(err)?;
 if history.marker!=marker{return Err(err("root genesis history and same physical marker differ"))}
 batch.compare(Family::State,&history_key,Some(&history_raw)).map_err(err)?;
 marker.ready=Some(meta_protocol::root_genesis::RootGenesisReadyMark{proof_sha256:digest,ready_at:applied});
 history.marker=marker.clone();history.canonical_ready=Some(command.canonical_proof.clone());
 batch.put(Family::State,&history_key,&history.encode().map_err(err)?).map_err(err)?;
 batch.put(Family::HardState,ROOT_GENESIS_KEY,&marker.encode().map_err(err)?).map_err(err)?;
 Ok(TypedResponse::ControlApplied{applied_revision:applied.index})
}
