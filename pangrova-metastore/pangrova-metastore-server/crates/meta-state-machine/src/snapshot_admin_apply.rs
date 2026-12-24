//! Same selected group exact original role and snapshot-grant conditional
//! transitions. No provider/network, no caller-created privilege, no separate
//! commit or root mirror. A cross-group root lookup is deliberately rejected.
use std::{io,collections::BTreeMap};
use meta_storage::{AtomicBatch,Family,ReadView,StateFamily,ScanStart};
use meta_protocol::{command_model::{MetaScopeRoute,TypedResponse,InstantValue},root_directory_model::{self,ROOT_DIRECTORY_SCOPE},snapshot_install_grant::{self,SnapshotInstallGrant},snapshot_admin_role::{self,RootAdminFacts,SnapshotArchiveAdminRole,ScopedAdminRoleCommand,GrantSnapshotInstallCommand,RoleAction,AdminOutcome,Change},state_model::{self,AnchorState},storage_model::{PersistedLogId,PersistedStoredMembership,MembershipLimits},receipt_archive_model::transfer::ArchiveActor};
use sha2::{Digest,Sha256};
fn err(s:impl std::fmt::Display)->io::Error{io::Error::other(s.to_string())}
fn sha(v:&[u8])->[u8;32]{Sha256::digest(v).into()}
fn deny(revision:u64)->TypedResponse{TypedResponse::SnapshotAdmin{applied_revision:revision,outcome:AdminOutcome::Denied}}
fn result(revision:u64,record_revision:u64,record_sha256:[u8;32],replay:bool)->TypedResponse{TypedResponse::SnapshotAdmin{applied_revision:revision,outcome:if replay{AdminOutcome::Replay{record_revision,record_sha256}}else{AdminOutcome::Updated{record_revision,record_sha256}}}}
/// Exact original typed local authority comparisons only. Private map,
/// populated exclusively by canonical existing state keys in this module.
#[derive(Default)]
pub struct AdminPreimages(BTreeMap<Vec<u8>,Option<Vec<u8>>>);
impl AdminPreimages{
 fn add(&mut self,k:Vec<u8>,v:Option<Vec<u8>>)->io::Result<()>{
  if let Some(old)=self.0.get(&k){if old!=&v{return Err(err("same pinned admin authority key differs"))}return Ok(())}
  self.0.insert(k,v);Ok(())
 }
 pub fn stage(self,batch:&mut AtomicBatch)->io::Result<()>{for(k,v)in self.0{batch.compare(Family::State,&k,v.as_deref()).map_err(err)?;}Ok(())}
}
fn observed(view:&ReadView<'_>,key:&[u8])->io::Result<Option<Vec<u8>>>{view.read(Family::State,key).map_err(err)}
fn required(view:&ReadView<'_>,key:&[u8])->io::Result<Vec<u8>>{observed(view,key)?.ok_or_else(||err("missing original co-located scope record"))}
fn root_facts(view:&ReadView<'_>,generation:u64,route:&MetaScopeRoute,credential:[u8;32],prior:PersistedLogId,membership_limits:MembershipLimits,compares:&mut AdminPreimages)->io::Result<Option<RootAdminFacts>>{
 let root_key=root_directory_model::scope_key(generation,ROOT_DIRECTORY_SCOPE).map_err(err)?;
 let target_key=root_directory_model::scope_key(generation,&route.scope_id).map_err(err)?;
 let group_key=root_directory_model::group_key(generation,&route.group_id).map_err(err)?;
 let actor_key=root_directory_model::actor_enrollment_key(generation,credential).map_err(err)?;
 // Missing co-located root records is a denied, unsupported delegation,
 // never a remote root ReadIndex fallback.
 let Some(root)=observed(view,&root_key)? else{return Ok(None)};
 let Some(target)=observed(view,&target_key)? else{return Ok(None)};
 let Some(group)=observed(view,&group_key)? else{return Ok(None)};
 let Some(actor)=observed(view,&actor_key)? else{return Ok(None)};
 let facts=RootAdminFacts::from_original(&root,&target,&group,&actor,prior).map_err(err)?;
 let process=root_directory_model::RootActorProcess::for_actor(&facts.actor).map_err(err)?;
 let process_key=process.key(generation).map_err(err)?;
 let Some(process_raw)=observed(view,&process_key)? else{return Err(err("missing current root admin process index"))};
 let(process_revision,actual_process)=root_directory_model::RootActorProcess::decode(&process_raw).map_err(err)?;
 if process_revision>prior.index||actual_process!=process{return Err(err("current root admin process index mismatch"))}
 compares.add(process_key,Some(process_raw))?;
 if facts.require(route,credential,prior).is_err(){return Ok(None)}
 // Actual same selected group full membership, not a directory copy guessed
 // from endpoints. The one outer Apply/selector already compares this exact
 // HardState membership raw value, so never register a duplicate CAS here.
 let Some(membership_raw)=view.read(Family::HardState,state_model::APPLIED_MEMBERSHIP_KEY).map_err(err)? else{return Err(err("missing exact original applied membership"))};
 let membership=PersistedStoredMembership::decode(&membership_raw,membership_limits).map_err(err)?;
 let descriptor_nodes=facts.group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect::<Vec<_>>();
 if membership.log_id!=Some(facts.group.membership_log_id)||membership.membership.configs!=facts.group.voter_configs||membership.membership.nodes!=descriptor_nodes{return Ok(None)}
 for(k,v)in[(root_key,root),(target_key,target),(group_key,group),(actor_key,actor)]{compares.add(k,Some(v))?;}Ok(Some(facts))
}
/// Used by both install grant publication and eventual original archive
/// retention actor gate. The exact current root directory is consulted under
/// the same target snapshot view, and every role/root record is compared.
pub fn require_current_admin(view:&ReadView<'_>,generation:u64,route:&MetaScopeRoute,actor:&ArchiveActor,anchor:&AnchorState,credential:[u8;32],cap:u8,prior:PersistedLogId,membership_limits:MembershipLimits,clock_floor:InstantValue,now:InstantValue,compares:&mut AdminPreimages)->io::Result<Option<(SnapshotArchiveAdminRole,[u8;32],RootAdminFacts)>>{
 let Some(facts)=root_facts(view,generation,route,credential,prior,membership_limits,compares)? else{return Ok(None)};
 let role_key=snapshot_admin_role::role_key(generation,&route.scope_id).map_err(err)?;
 let Some(raw)=observed(view,&role_key)? else{return Ok(None)};
 let role=SnapshotArchiveAdminRole::decode(&raw).map_err(err)?;
 if role.route.scope_id!=route.scope_id||role.last_change.index>prior.index{return Err(err("current scoped admin role key/revision mismatch"))}
 if role.require_current(&facts,route,actor,anchor,credential,cap,prior,clock_floor,now).is_err(){return Ok(None)}
 let digest=sha(&raw);compares.add(role_key,Some(raw))?;Ok(Some((role,digest,facts)))
}
fn scope_clock(view:&ReadView<'_>,generation:u64,route:&MetaScopeRoute,activation:u64,prior:PersistedLogId,now:InstantValue,pre:&mut AdminPreimages)->io::Result<Option<(Vec<u8>,InstantValue)>>{
 let route_key=state_model::route_key(generation,&route.scope_id).map_err(err)?;
 let Some(raw)=observed(view,&route_key)? else{return Ok(None)};
 let(rev,actual,a)=state_model::decode_route(&raw).map_err(err)?;
 if rev>prior.index||actual.scope_id!=route.scope_id{return Err(err("current admin generic route key/revision mismatch"))}
 if &actual!=route||a!=activation{return Ok(None)}
 let key=state_model::clock_key(generation,&route.scope_id).map_err(err)?;
 let clock_raw=required(view,&key)?;let(rev,floor)=state_model::decode_clock(&clock_raw).map_err(err)?;
 if rev>prior.index{return Err(err("current admin clock beyond prior applied"))}
 if now<floor||now.nano%1000!=0{return Ok(None)}
 pre.add(route_key,Some(raw))?;pre.add(key.clone(),Some(clock_raw))?;Ok(Some((key,floor)))
}
fn anchor(view:&ReadView<'_>,generation:u64,route:&MetaScopeRoute,actor:&ArchiveActor,prior:PersistedLogId,pre:&mut AdminPreimages)->io::Result<Option<AnchorState>>{
 let key=state_model::anchor_key(generation,&route.scope_id,&actor.execution_id).map_err(err)?;
 let Some(raw)=observed(view,&key)? else{return Ok(None)};
 let(rev,a)=AnchorState::decode(&raw).map_err(err)?;
 if rev>prior.index||a.anchor.execution_id!=actor.execution_id{return Err(err("current admin actor key/revision mismatch"))}
 pre.add(key,Some(raw))?;Ok(Some(a))
}
pub(crate) fn stage_role(view:&ReadView<'_>,generation:u64,previous:Option<PersistedLogId>,applied:PersistedLogId,c:&ScopedAdminRoleCommand,batch:&mut AtomicBatch,membership_limits:MembershipLimits)->io::Result<TypedResponse>{
 let rev=applied.index;let Some(prior)=previous else{return Ok(deny(rev))};let(i,now)=c.details().map_err(err)?;let mut pre=AdminPreimages::default();
 let Some((clock_key,floor))=scope_clock(view,generation,&i.route,c.activation_version,prior,now,&mut pre)? else{return Ok(deny(rev))};
 let Some(facts)=root_facts(view,generation,&i.route,i.issuer_credential,prior,membership_limits,&mut pre)? else{return Ok(deny(rev))};
 let role_key=snapshot_admin_role::role_key(generation,&i.route.scope_id).map_err(err)?;
 let raw=observed(view,&role_key)?;let old=raw.as_ref().map(|v|SnapshotArchiveAdminRole::decode(v)).transpose().map_err(err)?;
 if old.as_ref().is_some_and(|r|r.route.scope_id!=i.route.scope_id||r.last_change.index>prior.index){return Err(err("scoped admin role key/revision mismatch"))}
 pre.add(role_key.clone(),raw.clone())?;
 let a=match &i.action{RoleAction::Issue{actor,..}=>anchor(view,generation,&i.route,actor,prior,&mut pre)?,RoleAction::Revoke=>None};
 let plan=match snapshot_admin_role::plan_role(&facts,&i,old.as_ref(),raw.as_ref().map(|r|sha(r)),a.as_ref(),prior,applied,floor,now){Ok(v)=>v,Err(_)=>return Ok(deny(rev))};
 match plan{
 Change::Denied=>Ok(deny(rev)),
 Change::Replay(r)=>{pre.stage(batch)?;Ok(result(rev,r.last_change.index,sha(&r.encode().map_err(err)?),true))},
 Change::Write(r)=>{let bytes=r.encode().map_err(err)?;pre.stage(batch)?;batch.put(Family::State,&role_key,&bytes).map_err(err)?;batch.put(Family::State,&clock_key,&state_model::encode_clock(now,rev).map_err(err)?).map_err(err)?;Ok(result(rev,rev,sha(&bytes),false))}
 }
}
pub(crate) fn stage_grant(view:&ReadView<'_>,generation:u64,previous:Option<PersistedLogId>,applied:PersistedLogId,c:&GrantSnapshotInstallCommand,batch:&mut AtomicBatch,membership_limits:MembershipLimits)->io::Result<TypedResponse>{
 let rev=applied.index;let Some(prior)=previous else{return Ok(deny(rev))};let(i,now)=c.details().map_err(err)?;let mut pre=AdminPreimages::default();
 let Some((clock_key,floor))=scope_clock(view,generation,&i.route,c.activation_version,prior,now,&mut pre)? else{return Ok(deny(rev))};
 let Some(a)=anchor(view,generation,&i.route,&i.actor,prior,&mut pre)? else{return Ok(deny(rev))};
 let Some((role,role_sha,facts))=require_current_admin(view,generation,&i.route,&i.actor,&a,i.credential,snapshot_admin_role::INSTALL,prior,membership_limits,floor,now,&mut pre)? else{return Ok(deny(rev))};
 let key=snapshot_install_grant::grant_key(generation,&i.route.scope_id,i.target.node_id).map_err(err)?;
 let raw=observed(view,&key)?;let old=raw.as_ref().map(|v|SnapshotInstallGrant::decode(v)).transpose().map_err(err)?;
 if old.as_ref().is_some_and(|g|g.route.scope_id!=i.route.scope_id||g.target.node_id!=i.target.node_id||g.last_change_log.index>prior.index){return Err(err("snapshot install grant key/revision mismatch"))}
 pre.add(key.clone(),raw.clone())?;
 // Never accumulate unbounded historical node slots. Stable node/storage
 // generation replacement uses its one existing slot. New membership may
 // consume a bounded slot; no age-delete or unproved retired-slot reuse.
 if old.is_none(){
  let(lo,hi)=snapshot_install_grant::grant_range(generation,&i.route.scope_id).map_err(err)?;
  let mut cursor=view.state_cursor(StateFamily::State,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?;
  let mut count=0usize;
  loop{
   let page=cursor.next_page(1,64*1024).map_err(err)?;
   if page.records.is_empty()&&page.has_more{return Err(err("grant slot cursor made no progress"))}
   for row in page.records{
    let g=SnapshotInstallGrant::decode(&row.value).map_err(err)?;
    if g.route.scope_id!=i.route.scope_id||g.last_change_log.index>prior.index||snapshot_install_grant::grant_key(generation,&g.route.scope_id,g.target.node_id).map_err(err)?!=row.key{return Err(err("grant slot canonical identity mismatch"))}
    count+=1;if count>=snapshot_install_grant::MAX_SCOPE_GRANT_SLOTS{return Ok(deny(rev))}
   }
   if !page.has_more{break}
  }
 }
 let plan=match snapshot_admin_role::plan_grant(&facts,&role,role_sha,&i,&a,old.as_ref(),raw.as_ref().map(|r|sha(r)),prior,applied,floor,now){Ok(v)=>v,Err(_)=>return Ok(deny(rev))};
 match plan{
 Change::Denied=>Ok(deny(rev)),
 Change::Replay(g)=>{pre.stage(batch)?;Ok(result(rev,g.last_change_log.index,sha(&g.encode().map_err(err)?),true))},
 Change::Write(g)=>{let bytes=g.encode().map_err(err)?;pre.stage(batch)?;batch.put(Family::State,&key,&bytes).map_err(err)?;batch.put(Family::State,&clock_key,&state_model::encode_clock(now,rev).map_err(err)?).map_err(err)?;Ok(result(rev,rev,sha(&bytes),false))}
 }
}
