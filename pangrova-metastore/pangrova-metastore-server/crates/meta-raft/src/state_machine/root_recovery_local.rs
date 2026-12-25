//! Actual root-only initial recovery acknowledgement. The authenticated peer
//! requests evidence of this original voter's LOCAL applied grant, not a
//! linearizable read of a remote leader or permission to publish a snapshot.
//! Provider I/O occurs outside the serialized state gate; every selected
//! authority fact is independently rechecked afterward.
use super::{StateMachine,SnapshotArchiveAuthority,SnapshotArchiveSession,SnapshotGrantIdentity,apply_core::{Inner,Selected},current_anchor_read::TrustedReadClock,read_deadline::ReadDeadline};
use crate::{codec::{MetaConfig,log_from_library},peer::{VerifiedPeer,PeerRole}};
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},state_model::{self,AnchorState,GroupPlacementIdentity,RelativeValue},storage_model::{PersistedLogId,MembershipLimits,CodecError},root_directory_model::{self,ROOT_DIRECTORY_SCOPE,DirectoryBudget,GroupDescriptor},root_genesis::{self,RootGenesisCommitment,RootGenesisHistory,RootGenesisRecoveryAck},snapshot_admin_role,scope_recovery_slots::{RecoveryRoleSlots,RecoveryGrantSlots,RecoveryVersionUse},snapshot_model::{SnapshotLimits,SnapshotManifest,SnapshotFamily,read_snapshot},receipt_archive_model::{ArchiveRoot,transfer::ArchiveActor,retention::ArchiveRetentionPolicy,backup_proof::VerifiedBackupCoverage,index_pages::coverage::OriginalCoverageReader,snapshot_proof::{self,SnapshotArchiveBudget}},immutable_root_ref::ImmutableObjectRef};
use meta_storage::{Family,ReadView};
use openraft::Raft;
use sha2::{Digest,Sha256};
use std::{io::{self,Read,Seek,SeekFrom},sync::Arc};
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn sha(v:&[u8])->[u8;32]{Sha256::digest(v).into()}
fn require_clock(clock:&dyn TrustedReadClock,deadline:ReadDeadline,prior:Option<InstantValue>)->io::Result<InstantValue>{let now=clock.now()?;if now.nano%1000!=0{return Err(err("unqualified root recovery clock"))}deadline.check(now,prior).map_err(|_|err("root recovery absolute deadline or clock regression"))?;Ok(now)}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(err)?.ok_or_else(||err("original root recovery state absent"))}
fn prior(revision:u64,applied:PersistedLogId)->io::Result<()>{if revision==0||revision>applied.index{return Err(err("root recovery record beyond applied boundary"))}Ok(())}

/// An owned, bounded version-specific original provider reader. Every range
/// operation uses the same session/deadline, never latest or raw caller URI.
pub trait RootRecoveryBackupReader:Read+Seek+Send{}
impl<T:Read+Seek+Send> RootRecoveryBackupReader for T{}
/// Special capability of the SAME fixed SnapshotArchiveAuthority session,
/// with original exact immutable recovery capture read and COMPLIANCE checks.
/// No generic provider credentials, permission fallback, or caller booleans.
pub trait RootRecoveryArchiveSession:SnapshotArchiveSession+OriginalCoverageReader{
 fn read_backup_manifest(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>;
 fn fixed_retention_backup(&mut self,object:&ImmutableObjectRef,required:InstantValue)->Result<meta_protocol::receipt_archive_model::safety::FixedRetentionEvidence,CodecError>;
 fn open_exact_backup(&mut self,object:&ImmutableObjectRef,max_total_read_bytes:u64,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryBackupReader>>;
}
/// Actual local host TLS identity; only the service supplies verified own
/// certificate digest/process, never a peer-controlled request field.
#[derive(Clone,Debug)]
pub struct LocalRootRecoveryIdentity{pub process_incarnation:Vec<u8>,pub certificate_sha256:[u8;32]}
#[derive(Clone,Debug,Eq,PartialEq)]
struct GrantFact{identity:SnapshotGrantIdentity,issued:PersistedLogId,target:GroupPlacementIdentity}
#[derive(Clone,Debug)]
pub(super) struct RootCaptureFacts{
 pub(super) route:MetaScopeRoute,pub(super) actor:ArchiveActor,pub(super) role_sha256:[u8;32],
 pub(super) applied:PersistedLogId,pub(super) capture_log:PersistedLogId,pub(super) expires_at:InstantValue,pub(super) observed_at:InstantValue,
 pub(super) ready_at:PersistedLogId,history_sha:[u8;32],pub(super) group:GroupDescriptor,root:ArchiveRoot,pub(super) credential:[u8;32],pub(super) completed:Option<meta_protocol::receipt_archive_model::root_backup::CompletedRootBackup>,
 scope_grants:Vec<GrantFact>,pub(super) purpose:meta_protocol::receipt_archive_model::root_backup::BackupPurpose,group_recovery:Option<meta_state_machine::scope_recovery_roster_apply::SelectedRecoveryRoster>,advance_recovery:Option<meta_state_machine::SelectedFloorAdvanceRoster>,pub(super) floor_roster:Option<meta_state_machine::scope_recovery_roster_apply::SelectedFloorRoster>,max_receipt:usize,max_anchors:usize,verify_max_receipt:usize,verify_max_anchors:usize,pub(super) required_horizon:InstantValue,
 pub(super) archive_root_sha256:[u8;32],pub(super) policy_sha256:[u8;32],max_archive_object:u64,max_leaf:usize,
 pub(super) floor:Option<meta_protocol::group_recovery_floor::GroupRecoveryFloor>,
 pub(super) transfer:meta_protocol::receipt_archive_model::transfer::ArchiveTransferState,pub(super) backup:meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer,
}
impl RootCaptureFacts{
 /// Current ordinary holder may expire after this operation. The next
 /// published floor is authorized by its actual independently selected
 /// promoted all-voter roster, never a synthetic extension of the old
 /// ordinary role. Initial root uses the original exact current grants.
 pub(super) fn next_floor_authorization_until(&self)->InstantValue{
  if let Some(r)=&self.advance_recovery{r.roster.minimum_expiry}
  else if let Some(r)=&self.group_recovery{r.roster.minimum_expiry}
  else{self.expires_at}
 }
 pub(super) fn same_authority(&self,next:&Self)->bool{
  self.route==next.route&&self.actor==next.actor&&self.role_sha256==next.role_sha256&&self.credential==next.credential&&self.ready_at==next.ready_at&&self.history_sha==next.history_sha&&self.group==next.group&&self.root==next.root&&self.archive_root_sha256==next.archive_root_sha256&&self.policy_sha256==next.policy_sha256&&self.max_archive_object==next.max_archive_object&&self.max_leaf==next.max_leaf&&self.max_receipt==next.max_receipt&&self.max_anchors==next.max_anchors&&self.verify_max_receipt==next.verify_max_receipt&&self.verify_max_anchors==next.verify_max_anchors&&self.completed==next.completed&&self.transfer==next.transfer&&self.backup==next.backup&&self.floor==next.floor&&self.scope_grants==next.scope_grants&&self.purpose==next.purpose&&self.capture_log==next.capture_log&&match(&self.floor_roster,&next.floor_roster){(None,None)=>true,(Some(a),Some(b))=>a.routes==b.routes&&a.grants==b.grants,_=>false}&&match(&self.group_recovery,&next.group_recovery){(None,None)=>true,(Some(a),Some(b))=>a.roster==b.roster&&a.scopes==b.scopes&&a.grants==b.grants,_=>false}&&match(&self.advance_recovery,&next.advance_recovery){(None,None)=>true,(Some(a),Some(b))=>a.roster==b.roster&&a.scopes==b.scopes&&a.grants==b.grants,_=>false}&&self.applied.at_or_before(next.applied)&&self.observed_at<=next.observed_at
 }
 pub(super) fn can_continue_original_capture(&self,attempt:&meta_protocol::receipt_archive_model::root_backup::RootBackupAttempt)->bool{let authority=meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor:self.actor.clone(),credential_sha256:self.credential,scoped_role_sha256:self.role_sha256};attempt.holder==authority&&self.purpose==attempt.capture.purpose&&self.scope_grants.iter().all(|g|g.issued.at_or_before(attempt.capture.applied))&&self.required_horizon<=attempt.capture.required_through&&match &self.purpose{meta_protocol::receipt_archive_model::root_backup::BackupPurpose::InitialRoot=>true,meta_protocol::receipt_archive_model::root_backup::BackupPurpose::ScopeRecovery(p)=>self.group_recovery.as_ref().is_some_and(|r|r.roster.purpose==*p),meta_protocol::receipt_archive_model::root_backup::BackupPurpose::FloorAdvance(p)=>self.advance_recovery.as_ref().is_some_and(|r|r.roster.purpose==*p)}}
 pub(super) fn captured_archive(&self)->io::Result<&meta_protocol::receipt_archive_model::captured_roster::CapturedArchiveRoster>{
  if let Some(f)=&self.floor{return Ok(&f.captured_archive)}
  if let Some(a)=&self.backup.attempt{if a.capture.applied==self.capture_log&&a.capture.purpose==self.purpose{return Ok(&a.captured_archive)}}
  if let Some(c)=&self.completed{if c.proof.applied()==self.capture_log&&c.purpose==self.purpose{return Ok(&c.captured_archive)}}
  Err(err("exact original captured archive roster not selected"))
 }
 pub(super) fn verification_limits(&self)->(usize,usize){(self.verify_max_receipt,self.verify_max_anchors)}
 pub(super) fn archive_limits(&self)->meta_protocol::receipt_archive_model::ArchiveLimits{meta_protocol::receipt_archive_model::ArchiveLimits{max_object_bytes:self.max_archive_object,max_receipt_payload:self.max_receipt,max_roster_anchors:self.max_anchors,max_leaf_bytes:self.max_leaf}}
 pub(super) fn local_grant_identities(&self,placement:&GroupPlacementIdentity)->io::Result<Vec<SnapshotGrantIdentity>>{let out:Vec<_>=self.scope_grants.iter().filter(|v|&v.target==placement).map(|v|v.identity.clone()).collect();if out.is_empty(){return Err(err("local original recovery grant roster absent"))}Ok(out)}
 fn grant(&self,placement:&GroupPlacementIdentity)->io::Result<&GrantFact>{self.scope_grants.iter().find(|v|&v.target==placement&&v.identity.route.scope_id==ROOT_DIRECTORY_SCOPE).ok_or_else(||err("local original recovery grant not present"))}
}

/// Capture authority used by the sole SnapshotOwner's Ready/unreleased backup
/// capture. All original voter grants must already be applied and cover the
/// exact captured full LogId; no snapshot selector write occurs here.
pub(super) fn read_root_capture_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,membership_limits:MembershipLimits)->io::Result<RootCaptureFacts>{
 read_root_authority(inner,view,selected,placement,credential,now,membership_limits,None,None,false,false)
}
/// Same selected root/grant/role/clock owner for original preview and
/// provider verify, with an exact explicitly selected active sequence only.
/// In no case is this a provider admission or authority for physical PUT.
pub(super) fn read_root_backup_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,membership_limits:MembershipLimits,target:PersistedLogId,expected_sequence:Option<u64>)->io::Result<RootCaptureFacts>{
 read_root_authority(inner,view,selected,placement,credential,now,membership_limits,Some(target),expected_sequence,false,false)
}
/// Read-only rehydration of the exact currently committed recoverable floor.
/// A newer grant can authorize reading this exact immutable prior artifact
/// under the CURRENT selected cut, but never authorizes installing its older
/// FSM state or rolling back current role/grant records.
pub(super) fn read_released_floor_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,membership_limits:MembershipLimits)->io::Result<RootCaptureFacts>{
 read_root_authority(inner,view,selected,placement,credential,now,membership_limits,None,None,true,false)
}
pub(super) fn read_known_ack_recovery_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,membership_limits:MembershipLimits,target:PersistedLogId,sequence:u64)->io::Result<RootCaptureFacts>{read_root_authority(inner,view,selected,placement,credential,now,membership_limits,Some(target),Some(sequence),false,true)}
fn read_root_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,membership_limits:MembershipLimits,target:Option<PersistedLogId>,expected_sequence:Option<u64>,released_floor:bool,known_ack_recovery:bool)->io::Result<RootCaptureFacts>{
 inner.db.require_identity(&super::physical_identity(placement)?).map_err(err)?;
 let actual=inner.entry_limits.membership;
 if (membership_limits.max_configs,membership_limits.max_voters_per_config,membership_limits.max_nodes,membership_limits.max_endpoint_bytes,membership_limits.max_payload_bytes)!=(actual.max_configs,actual.max_voters_per_config,actual.max_nodes,actual.max_endpoint_bytes,actual.max_payload_bytes){return Err(err("root recovery membership bounds differ from actual owner"))}
 let applied=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("root recovery has no local applied state"))?;
 let target=target.unwrap_or(applied);
 let marker=RootGenesisCommitment::decode(&need(view,Family::HardState,root_genesis::ROOT_GENESIS_KEY)?).map_err(err)?;
 let ready=marker.ready.as_ref().ok_or_else(||err("root Ready not applied locally"))?;
 if (released_floor&&marker.retention_released.is_none())||!ready.ready_at.at_or_before(applied)||!ready.ready_at.at_or_before(target){return Err(err("root recovery not in original Ready/unreleased stage"))}
 let history_raw=need(view,Family::State,&root_genesis::root_genesis_history_key(selected.generation).map_err(err)?)?;
 let history=RootGenesisHistory::decode(&history_raw).map_err(err)?;history.require_applied(applied).map_err(err)?;
 if history.marker!=marker{return Err(err("root recovery local marker/history differ"))}
 let original=root_genesis::RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
 let scope=ROOT_DIRECTORY_SCOPE;
 let (r,route,_)=state_model::decode_route(&need(view,Family::State,&state_model::route_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 if route.scope_id!=scope||route.group_id!=placement.group_id||route.cluster_incarnation!=placement.cluster_incarnation{return Err(err("root recovery local route mismatch"))}
 let (r,clock_floor)=state_model::decode_clock(&need(view,Family::State,&state_model::clock_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 let (r,budget)=DirectoryBudget::decode(&need(view,Family::State,&root_directory_model::directory_budget_key(selected.generation).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 let later_capture=!released_floor&&marker.retention_released.is_some();if !released_floor&&(budget.transfers!=0||if later_capture{budget.groups==0||budget.scopes==0}else{budget.groups!=1||budget.scopes!=1}){return Err(err("root recovery exact selected scope roster unavailable"))}
 let role_raw=need(view,Family::State,&snapshot_admin_role::role_key(selected.generation,scope).map_err(err)?)?;
 let role_cell=RecoveryRoleSlots::decode(&role_raw).map_err(err)?;let role=&if role_cell.ordinary.is_some(){role_cell.root_ordinary().map_err(err)?}else{role_cell.current.as_ref().filter(|r|r.usage==RecoveryVersionUse::Ordinary).ok_or_else(||err("root ordinary role absent"))?}.record;
 let (r,anchor)=AnchorState::decode(&need(view,Family::State,&state_model::anchor_key(selected.generation,scope,&role.actor.execution_id).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 let mut preimages=meta_state_machine::AdminPreimages::default();
 let Some((role,role_sha256,facts))=meta_state_machine::require_current_admin(view,selected.generation,&route,&role.actor,&anchor,credential,snapshot_admin_role::INSTALL|snapshot_admin_role::RETENTION,applied,membership_limits,clock_floor,now,&mut preimages)?else{return Err(err("original root recovery current local role unavailable"))};
 if (!released_floor&&!later_capture&&facts.group!=original.group)||facts.group.require_current_membership(&crate::codec::stored_from_library(&selected.applied.1),applied).is_err()||facts.root.stable_scope_id!=scope||!facts.root.permits_ordinary(&route).map_err(err)?{return Err(err("initial root recovery membership or route changed before release"))}
 let mut expires_at=role.expires_at.min(anchor.anchor.expires_at);
 let mut scope_grants=Vec::new();
 let authority=meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor:role.actor.clone(),credential_sha256:credential,scoped_role_sha256:role_sha256};
 let mut grant_rows=Vec::new();
 let mut group_recovery=None;let mut advance_recovery=None;let mut floor_roster=None;let mut selected_floor=None;let mut purpose=meta_protocol::receipt_archive_model::root_backup::BackupPurpose::InitialRoot;
 if later_capture{
  use meta_protocol::floor_advance::GroupRecoveryPending;
  let pending_raw=need(view,Family::State,&meta_protocol::root_scope_model::scope_recovery_pending_key(selected.generation).map_err(err)?)?;
  let old_raw=need(view,Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(selected.generation).map_err(err)?)?;
  let old=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&old_raw).map_err(err)?;old.require_applied(applied).map_err(err)?;
  match GroupRecoveryPending::decode(&pending_raw).map_err(err)?{
   GroupRecoveryPending::ScopeProvision(pending)=>{
    let selected_roster=meta_state_machine::scope_recovery_roster_apply::read_group_recovery_roster(view,selected.generation,applied,&pending,&facts.group,&route,&old,target,now,clock_floor,membership_limits)?.ok_or_else(||err("actual complete pending recovery roster unavailable"))?;
    purpose=meta_protocol::receipt_archive_model::root_backup::BackupPurpose::ScopeRecovery(selected_roster.roster.purpose.clone());expires_at=expires_at.min(selected_roster.roster.minimum_expiry);
    for g in &selected_roster.grants{scope_grants.push(GrantFact{identity:SnapshotGrantIdentity{route:g.route.clone(),actor:g.actor.clone(),credential_sha256:g.credential,revision:g.revision,sha256:g.sha256},issued:g.issued,target:g.target.clone()});}group_recovery=Some(selected_roster);
   },
   GroupRecoveryPending::FloorAdvance(pending)=>{
    let group_raw=need(view,Family::State,&root_directory_model::group_key(selected.generation,&facts.group.group_id).map_err(err)?)?;
    let selected_roster=meta_state_machine::read_floor_advance_roster(view,selected.generation,applied,&pending,&pending_raw,&facts.group,&group_raw,&route,&old,&old_raw,target,now)?.ok_or_else(||err("actual complete maintenance recovery roster unavailable"))?;
    purpose=meta_protocol::receipt_archive_model::root_backup::BackupPurpose::FloorAdvance(selected_roster.roster.purpose.clone());expires_at=expires_at.min(selected_roster.roster.minimum_expiry);
    for g in &selected_roster.grants{scope_grants.push(GrantFact{identity:SnapshotGrantIdentity{route:g.route.clone(),actor:g.actor.clone(),credential_sha256:g.credential,revision:g.revision,sha256:g.sha256},issued:g.issued,target:g.target.clone()});}advance_recovery=Some(selected_roster);
   }
  }
 }else if released_floor{
  let floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&need(view,Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(selected.generation).map_err(err)?)?).map_err(err)?;floor.require_applied(applied).map_err(err)?;
  let release=marker.retention_released.as_ref().ok_or_else(||err("root retention release absent"))?;let initial=root_genesis::RootGenesisRetentionProof::decode(history.canonical_release.as_deref().ok_or_else(||err("root original release proof absent"))?).map_err(err)?;
  if !release.released_at.at_or_before(floor.recorded_at){return Err(err("released recovery floor precedes original root release"))}
  match (&floor.qualification_scope,&floor.advanced_from){(None,None)=>if floor.recorded_at!=release.released_at||floor.proof_sha256!=release.proof_sha256||floor.backup!=initial.backup||floor.retained_through!=initial.backup.minimum_retained_through().min(initial.acks.iter().map(|a|a.retained_through).min().ok_or_else(||err("empty original voter proof"))?){return Err(err("initial root floor differs from exact original release"))},(Some(scope),None)=>{
    let q=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::decode(&need(view,Family::State,&meta_protocol::scope_recovery_release::scope_recovery_qualified_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;floor.require_qualification(&q).map_err(err)?;let r=root_directory_model::ScopeRoute::decode(&need(view,Family::State,&root_directory_model::scope_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;q.require_route(&r,applied).map_err(err)?;
  },(None,Some(origin))=>{if !release.released_at.at_or_before(origin.prior.recorded_at)||!initial.backup.applied().at_or_before(origin.prior.floor)||origin.prior.floor.index>=floor.floor().index{return Err(err("maintenance floor differs from original release lineage"))}},_=>return Err(err("ambiguous current floor lineage"))}
  let selected_roster=meta_state_machine::scope_recovery_roster_apply::read_current_floor_roster(view,selected.generation,applied,&facts.group,&route,&floor,now,membership_limits)?.ok_or_else(||err("actual current proven floor complete grant roster unavailable"))?;
  if !floor.captured_archive.scopes.iter().map(|s|&s.route).eq(selected_roster.routes.iter()){return Err(err("current floor captured scope roster differs from qualified authority"))}
  expires_at=expires_at.min(selected_roster.minimum_expiry).min(floor.effective_deadline());for g in &selected_roster.grants{scope_grants.push(GrantFact{identity:SnapshotGrantIdentity{route:g.route.clone(),actor:g.actor.clone(),credential_sha256:g.credential,revision:g.revision,sha256:g.sha256},issued:g.issued,target:g.target.clone()});}
  floor_roster=Some(selected_roster);selected_floor=Some(floor);
 }else{
 let grants_ok=if released_floor||known_ack_recovery{meta_state_machine::require_floor_read_grants(view,selected.generation,applied,&route,now,clock_floor,&authority,&anchor,&role,&facts,ready.ready_at,target,&mut grant_rows)?}else{meta_state_machine::require_capture_grants(view,selected.generation,applied,&route,now,clock_floor,&authority,&anchor,&role,&facts,ready.ready_at,target,&mut grant_rows)?};
 if !grants_ok{return Err(err("root recovery exact current all-voter grant unavailable"))}
 for ((_,raw),member) in grant_rows.into_iter().zip(facts.group.replica_nodes.iter().filter(|n|n.voter)){
  let cell=RecoveryGrantSlots::decode(&raw).map_err(err)?;let version=cell.current.as_ref().ok_or_else(||err("root selected grant absent"))?;let grant=&version.record;
  expires_at=expires_at.min(grant.expires_at);
  scope_grants.push(GrantFact{identity:SnapshotGrantIdentity{route:route.clone(),actor:role.actor.clone(),credential_sha256:credential,revision:grant.last_change_log.index,sha256:version.record_sha256().map_err(err)?},issued:grant.issued_log,target:member.placement.clone()});
 }}
 let (r,budget)=state_model::ReceiptBudget::decode(&need(view,Family::State,&state_model::receipt_budget_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 inner.apply_limits.require_committed_budget(&budget)?;
 let policy_raw=need(view,Family::State,&state_model::archive_retention_key(selected.generation,scope).map_err(err)?)?;let (r,policy)=ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;prior(r,applied)?;
 if policy.scope_id!=scope{return Err(err("root recovery archive policy scope mismatch"))}
 let limits=policy.limits(&budget).map_err(err)?;
 let (r,root)=ArchiveRoot::decode(&need(view,Family::State,&state_model::archive_root_key(selected.generation,scope).map_err(err)?)?,limits).map_err(err)?;prior(r,applied)?;
 if root.scope_id!=scope{return Err(err("root recovery archive root scope mismatch"))}let archive_root_sha256=root.commitment(limits).map_err(err)?;let policy_sha256=sha(&policy_raw);
 let (r,transfer)=meta_protocol::receipt_archive_model::transfer::ArchiveTransferState::decode(&need(view,Family::State,&state_model::archive_transfer_key(selected.generation,scope).map_err(err)?)?,limits.max_object_bytes).map_err(err)?;prior(r,applied)?;
 if transfer.scope_id!=scope||transfer.cluster_incarnation!=route.cluster_incarnation||(!released_floor&&match expected_sequence{None=>!transfer.active.is_idle(),Some(seq)=>transfer.active.backup_sequence()!=Some(seq)}){return Err(err("root recovery original archive transfer unresolved"))}
 let key=meta_protocol::receipt_archive_model::root_backup::root_backup_key(selected.generation).map_err(err)?;
 let (r,backup)=meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::decode(&need(view,Family::State,&key)?).map_err(err)?;prior(r,applied)?;backup.require_owner(&transfer).map_err(err)?;backup.require_applied(r,applied).map_err(err)?;
 if let Some(a)=&backup.attempt{a.capture.require_manifest(&a.canonical_manifest,inner.snapshot_limits,&route.cluster_incarnation,&route.group_id).map_err(err)?;}if backup.completed.as_ref().is_some_and(|b|!b.completed_at.at_or_before(applied)){return Err(err("original root backup completion not durable"))}
 if !released_floor{match (expected_sequence,backup.attempt.as_ref()){
  (None,None)=>(),
  (Some(sequence),Some(attempt)) if attempt.sequence==sequence&&attempt.capture.applied==target&&(known_ack_recovery||attempt.holder==authority&&attempt.capture.purpose==purpose)=>(),
  _=>return Err(err("original root backup attempt is not exact current holder/capture")),
 }}
 if known_ack_recovery{let a=backup.attempt.as_ref().ok_or_else(||err("original known ACK recovery attempt absent"))?;purpose=a.capture.purpose.clone();}
 let completed=backup.completed.clone();if !released_floor&&completed.as_ref().is_some_and(|c|c.proof.applied()==target&&c.purpose!=purpose){return Err(err("selected completed backup purpose mismatch"))}
 let required_horizon=if released_floor{
  selected_floor.as_ref().ok_or_else(||err("actual released floor absent"))?.minimum_retained_through()
 }else{policy.required_archive_horizon(now).map_err(err)?.max(group_recovery.as_ref().map_or(now,|r|r.required_horizon)).max(advance_recovery.as_ref().map_or(now,|r|r.required_horizon))};
 let floor=selected_floor;

 Ok(RootCaptureFacts{route,actor:role.actor,role_sha256,applied,capture_log:target,expires_at,observed_at:now,ready_at:ready.ready_at,history_sha:sha(&history_raw),group:facts.group,root,credential,completed,scope_grants,purpose,group_recovery,advance_recovery,floor_roster,max_receipt:budget.max_receipt_payload as usize,max_anchors:budget.max_roster_anchors as usize,verify_max_receipt:inner.apply_limits.max_receipt_bytes,verify_max_anchors:inner.apply_limits.max_anchors,required_horizon,archive_root_sha256,policy_sha256,max_archive_object:limits.max_object_bytes,max_leaf:limits.max_leaf_bytes,floor,transfer,backup})
}
fn require_peer(facts:&RootCaptureFacts,placement:&GroupPlacementIdentity,local:&LocalRootRecoveryIdentity,peer:&VerifiedPeer)->io::Result<()>{
 let owner=facts.group.replica_nodes.iter().find(|n|&n.placement==placement).ok_or_else(||err("local root voter absent"))?;
 if !owner.voter||owner.process_incarnation!=local.process_incarnation||owner.peer_certificate_sha256!=local.certificate_sha256||peer.role!=PeerRole::Voter||peer.membership_log_id!=facts.group.membership_log_id
 ||!facts.group.replica_nodes.iter().any(|n|n.voter&&n.placement==peer.placement&&n.process_incarnation==peer.process_incarnation){return Err(err("original root recovery peer/local TLS identity no longer current"))}Ok(())
}
#[derive(Clone,Copy)]
enum BackupReadTarget{Captured(PersistedLogId),Completed{completed_at:PersistedLogId,commitment:[u8;32]}}
/// Remote peers name the exact completed log and commitment, not arbitrary
/// portable proof bytes. The actual selected local durable owner supplies the
/// canonical backup under its current exact grant and original voter identity.
pub(crate) async fn read_completed_root_backup(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,local:LocalRootRecoveryIdentity,peer:VerifiedPeer,completed_at:PersistedLogId,commitment:[u8;32],limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<VerifiedBackupCoverage>{
 let facts=pinned(raft,placement,local,peer,BackupReadTarget::Completed{completed_at,commitment},limits,clock,deadline,None).await?;
 Ok(facts.completed.ok_or_else(||err("selected original completed backup absent"))?.proof)
}
async fn pinned(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,local:LocalRootRecoveryIdentity,peer:VerifiedPeer,target:BackupReadTarget,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline,prior_clock:Option<InstantValue>)->io::Result<RootCaptureFacts>{
 let now=require_clock(clock.as_ref(),deadline,prior_clock)?;
 tokio::time::timeout_at(deadline.end,raft.with_state_machine(move|sm|Box::pin(async move{
  let core=sm.current_read_core();
  let facts=core.run(move|inner|{
   let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   // Read-only fact; possession of the current certificate digest is not
   // provider authorization. The fixed provider session must independently
   // authenticate this same exact original local grant and role.
   let cell=RecoveryRoleSlots::decode(&need(&view,Family::State,&snapshot_admin_role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;let role=&cell.current.as_ref().ok_or_else(||err("root ordinary role absent"))?.record;
   let now=require_clock(clock.as_ref(),deadline,Some(now))?;
   let (target,expected)=match target{
    BackupReadTarget::Captured(target)=>(target,None),
    BackupReadTarget::Completed{completed_at,commitment}=>{
     let applied=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("local original applied boundary absent"))?;
     let raw=need(&view,Family::State,&meta_protocol::receipt_archive_model::root_backup::root_backup_key(selected.generation).map_err(err)?)?;
     let(revision,backup)=meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::decode(&raw).map_err(err)?;backup.require_applied(revision,applied).map_err(err)?;
     let completed=backup.completed.ok_or_else(||err("selected original completed backup absent"))?;
     if completed.completed_at!=completed_at||completed.proof.commitment().map_err(err)?!=commitment{return Err(err("requested completion differs from actual local durable backup"))}
     (completed.proof.applied(),Some(completed))
    }
   };
   let f=if selected.applied.0.as_ref().map(log_from_library)==Some(target){read_root_capture_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership)?}else{read_root_backup_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership,target,None)?};
   if expected.as_ref().is_some_and(|v|f.completed.as_ref()!=Some(v)){return Err(err("current root backup completion changed"))}
   require_peer(&f,&placement,&local,&peer)?;inner.db.check_healthy().map_err(err)?;Ok(f)
  }).await?;
  Ok::<_,io::Error>(facts)
 }))).await.map_err(err)?.map_err(err)?
}
/// Immutable facts selected from the sole actual local state owner before
/// external provider I/O. Fresh root provider role/transport still required;
/// this is neither a network bearer grant nor an install selector.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RootBackupSessionFacts{
 pub route:MetaScopeRoute,pub captured_archive:meta_protocol::receipt_archive_model::captured_roster::CapturedArchiveRoster,pub grants:Vec<SnapshotGrantIdentity>,pub proof:VerifiedBackupCoverage,
 pub expires_at:InstantValue,pub required_horizon:InstantValue,pub max_archive_object:u64,pub max_witness_bytes:u64,pub retained_through:InstantValue,
}
pub(crate) async fn root_backup_session_cut(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,
 local:LocalRootRecoveryIdentity,peer:Option<VerifiedPeer>,expected_manifest:[u8;32],released_floor:bool,
 limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<RootBackupSessionFacts>{
 let first=require_clock(clock.as_ref(),deadline,None)?;
 tokio::time::timeout_at(deadline.end,raft.with_state_machine(move|sm|Box::pin(async move{
  sm.current_read_core().run(move|inner|{
   let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   let slots=RecoveryRoleSlots::decode(&need(&view,Family::State,&snapshot_admin_role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;let role=&if slots.ordinary.is_some(){slots.root_ordinary().map_err(err)?}else{slots.current.as_ref().filter(|v|v.usage==RecoveryVersionUse::Ordinary).ok_or_else(||err("root original ordinary role missing"))?}.record;
   let now=require_clock(clock.as_ref(),deadline,Some(first))?;
   let f=if released_floor{read_released_floor_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership)?}else{
    let raw=need(&view,Family::State,&meta_protocol::receipt_archive_model::root_backup::root_backup_key(selected.generation).map_err(err)?)?;
    let(_,backup)=meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::decode(&raw).map_err(err)?;
    let completed=backup.completed.ok_or_else(||err("current original root backup completion absent"))?;
    read_root_backup_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership,completed.proof.applied(),None)?
   };
   if let Some(peer)=peer.as_ref(){require_peer(&f,&placement,&local,peer)?;}else{
    let member=f.group.replica_nodes.iter().find(|n|n.voter&&n.placement==placement).ok_or_else(||err("current original local voter absent"))?;
    if member.process_incarnation!=local.process_incarnation||member.peer_certificate_sha256!=local.certificate_sha256{return Err(err("current original local recovery identity differs"))}
   }
   let proof=if let Some(floor)=&f.floor{floor.backup.clone()}else{f.completed.as_ref().ok_or_else(||err("current completed root backup absent"))?.proof.clone()};
   if proof.original_refs().0.content_sha256!=expected_manifest{return Err(err("current original backup manifest differs"))}
   inner.db.check_healthy().map_err(err)?;
   let max_witness_bytes=f.captured_archive()?.scopes.iter().map(|scope|meta_protocol::receipt_archive_model::index_pages::OriginalReadWitness::maximum_stream_bytes(meta_protocol::immutable_index_pages::PathReadLimits{max_page_reads:meta_protocol::authenticated_index::DEPTH+1,max_total_bytes:(meta_protocol::authenticated_index::DEPTH as u64+1)*scope.limits.max_object_bytes.min(meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64)})).collect::<Result<Vec<_>,_>>().map_err(err)?.into_iter().max().ok_or_else(||err("empty captured witness scope roster"))?;
   let retained_through=f.floor.as_ref().map_or(proof.minimum_retained_through(),|floor|floor.minimum_retained_through());
   Ok(RootBackupSessionFacts{route:f.route.clone(),captured_archive:f.captured_archive()?.clone(),grants:f.local_grant_identities(&placement)?,proof,expires_at:f.expires_at,
     required_horizon:f.required_horizon,max_archive_object:f.max_archive_object,max_witness_bytes,retained_through})
  }).await
 }))).await.map_err(err)?.map_err(err)?
}

/// Provider read counting independent of the provider's own version, deadline
/// and range enforcement; never allocate declared payload length in RAM.
/// Sequential verification code reads many small frame headers; bounded
/// read-ahead coalesces them into fewer exact authorized provider ranges while
/// charging every fetched provider byte to the same cumulative cap.
const PROVIDER_READ_AHEAD:usize=64*1024;
struct BoundedReader{inner:Box<dyn RootRecoveryBackupReader>,size:u64,pos:u64,total:u64,cap:u64,pending:Vec<u8>}
impl Read for BoundedReader{
 fn read(&mut self,out:&mut[u8])->io::Result<usize>{
  if self.pos>self.size{return Err(err("root recovery provider read beyond original object"))}
  if out.is_empty(){return Ok(0)}
  let len=out.len().min(usize::try_from(self.size-self.pos).unwrap_or(usize::MAX));
  if len==0{let cap=out.len().min(1);return self.inner.read(&mut out[..cap]).and_then(|n|if n==0{Ok(0)}else{Err(err("root recovery provider trailing bytes"))})}
  let take=self.pending.len().min(len);
  if take>0{
   out[..take].copy_from_slice(&self.pending[..take]);self.pending.drain(..take);self.pos+=take as u64;
  }
  if take==len{return Ok(len)}
  let want=len-take;
  if self.total.checked_add(want as u64).is_none_or(|v|v>self.cap){return Err(err("root recovery cumulative provider byte bound"))}
  let remaining=usize::try_from(self.size-self.pos).unwrap_or(usize::MAX);
  let desired=want.max(PROVIDER_READ_AHEAD).min(remaining);
  let fetch=desired.min(usize::try_from(self.cap.saturating_sub(self.total)).unwrap_or(usize::MAX));
  if fetch<want{return Err(err("root recovery cumulative provider byte bound"))}
  let mut buffer=vec![0u8;fetch];let mut got=0usize;
  while got<fetch{
   let n=self.inner.read(&mut buffer[got..])?;
   if n==0{break}
   if n>fetch-got{return Err(err("root recovery provider read length mismatch"))}
   got+=n;
  }
  if got<want{return Err(err("root recovery provider read ended before exact object"))}
  self.total=self.total.checked_add(got as u64).ok_or_else(||err("root recovery cumulative provider byte bound"))?;
  if self.total>self.cap{return Err(err("root recovery cumulative provider byte bound"))}
  out[take..len].copy_from_slice(&buffer[..want]);
  if got>want{self.pending=buffer[want..got].to_vec();}
  self.pos+=want as u64;Ok(len)
 }
}
impl Seek for BoundedReader{
 fn seek(&mut self,pos:SeekFrom)->io::Result<u64>{
  let next=match pos{SeekFrom::Start(v)=>Some(i128::from(v)),SeekFrom::End(n)=>i128::from(self.size).checked_add(i128::from(n)),SeekFrom::Current(n)=>i128::from(self.pos).checked_add(i128::from(n))}.ok_or_else(||err("root recovery provider seek overflow"))?;
  let next=u64::try_from(next).map_err(err)?;
  if next>self.size||self.inner.seek(SeekFrom::Start(next))?!=next{return Err(err("root recovery provider seek outside exact object"))}
  self.pending.clear();self.pos=next;Ok(next)
 }
}
// Delegate the existing one archive verifier to the SAME fixed root recovery
// provider session. No separate provider or scope authority.
struct Session<'a>(&'a mut dyn RootRecoveryArchiveSession);
use meta_protocol::immutable_index_pages::PathReadLimits;
use meta_protocol::receipt_archive_model::{index_pages::{WitnessedArchiveReader,OriginalReadUse,WitnessProofBuilder,WitnessProofSource},captured_roster::CapturedArchiveScope,transfer::SlotKind,safety::FixedRetentionEvidence as CoverageRetention};
impl WitnessedArchiveReader for Session<'_>{
 fn new_witness(&mut self,r:[u8;32],b:PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{self.0.new_witness(r,b)}
 fn read_exact(&mut self,o:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{self.0.read_exact(o,usage,witness)}
}
impl OriginalCoverageReader for Session<'_>{
 fn fixed_retention_witnessed(&mut self,o:&ImmutableObjectRef,required:InstantValue,witness:&dyn WitnessProofSource)->Result<CoverageRetention,CodecError>{self.0.fixed_retention_witnessed(o,required,witness)}
 fn read_known_custody(&mut self,scope:&CapturedArchiveScope,sequence:u64,kind:SlotKind,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.0.read_known_custody(scope,sequence,kind,o)}
 fn fixed_retention_known_custody(&mut self,scope:&CapturedArchiveScope,sequence:u64,kind:SlotKind,o:&ImmutableObjectRef,required:InstantValue)->Result<CoverageRetention,CodecError>{self.0.fixed_retention_known_custody(scope,sequence,kind,o,required)}
}
impl snapshot_proof::AuthorizedSnapshotArchiveReader for Session<'_>{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{self.0.require_current_scope(route,root,manifest,applied)}
}
fn require_backup_rows(source:&mut BoundedReader,manifest:&SnapshotManifest,facts:&RootCaptureFacts,limits:SnapshotLimits)->io::Result<()>{
 use std::collections::BTreeSet;use meta_protocol::scope_recovery_slots::RecoveryAttemptIdentity;
 let captured=facts.captured_archive()?;let mut archive_rows=BTreeSet::new();let mut history=false;let mut root=false;let mut backup_idle=false;let mut roles=BTreeSet::new();let mut grants=BTreeSet::new();
 source.seek(SeekFrom::Start(0))?;
 read_snapshot(source,manifest,&facts.route.cluster_incarnation,&facts.route.group_id,limits,
 |f,k,v|state_model::validate_relative_record(f==SnapshotFamily::Auxiliary,k,v,facts.verify_max_receipt,facts.verify_max_anchors).map(|r|r.required_features),|f,k,v|{
  let rec=state_model::validate_relative_record(f==SnapshotFamily::Auxiliary,k,v,facts.verify_max_receipt,facts.verify_max_anchors).map_err(err)?;
  let expected_scope=facts.group_recovery.as_ref().map(|r|&r.scopes).or(facts.advance_recovery.as_ref().map(|r|&r.scopes)).and_then(|r|r.iter().find(|s|s.route.scope_id==rec.scope_id));
  if facts.group_recovery.is_some()||facts.advance_recovery.is_some(){if expected_scope.is_none(){return Err(err("pending group recovery capture contains unselected scope"))}}else if rec.scope_id!=ROOT_DIRECTORY_SCOPE{return Err(err("initial root recovery capture contains other scope"))}
  let original=captured.scope(&rec.scope_id).map_err(err)?;
  let expected_row=match &rec.value{RelativeValue::Route{..}=>Some((1,original.route_raw_sha256)),RelativeValue::ReceiptBudget(_)=>Some((2,original.budget_raw_sha256)),RelativeValue::ArchiveRoot(_)=>Some((3,original.root_raw_sha256)),RelativeValue::ArchiveRetention(_)=>Some((4,original.policy_raw_sha256)),RelativeValue::ArchiveTransfer(_)=>Some((5,original.transfer_raw_sha256)),_=>None};
  if let Some((kind,digest))=expected_row{if sha(v)!=digest||!archive_rows.insert((rec.scope_id.clone(),kind)){return Err(err("captured exact original archive root/route/policy/budget/namespace proof differs from immutable snapshot"))}}
  match rec.value{
   RelativeValue::Directory(row)=>if matches!(row.value,root_directory_model::DirectoryRelativeValue::GenesisHistory(_)){if history||sha(v)!=facts.history_sha{return Err(err("root recovery backup history differs from actual selected root history"))}history=true},
   RelativeValue::SnapshotArchiveAdminRole(c)=>{
    let expected=expected_scope.map_or(facts.role_sha256,|s|s.role_sha256);
    let version=match &facts.purpose{
       meta_protocol::receipt_archive_model::root_backup::BackupPurpose::FloorAdvance(p)=>c.pending_floor(&meta_protocol::floor_advance::FloorAdvanceAttempt{created:p.created,pending_sha256:p.pending_sha256}).map_err(err)?,
       meta_protocol::receipt_archive_model::root_backup::BackupPurpose::ScopeRecovery(p)=>{let a=RecoveryAttemptIdentity{pending_scope_id:p.pending_scope_id.clone(),created:p.pending_created};if let Ok(v)=c.pending_for(&a){v}else if rec.scope_id==ROOT_DIRECTORY_SCOPE{c.current.as_ref().filter(|v|v.usage==RecoveryVersionUse::Ordinary&&c.pending.is_none()).ok_or_else(||err("original root role missing in scope capture"))?}else{return Err(err("pending scope role missing"))}},
       meta_protocol::receipt_archive_model::root_backup::BackupPurpose::InitialRoot=>c.current.as_ref().filter(|v|v.usage==RecoveryVersionUse::Ordinary&&c.pending.is_none()).ok_or_else(||err("initial root role missing in capture"))?,
    };
    if version.record_sha256().map_err(err)?!=expected||!roles.insert(rec.scope_id){return Err(err("root/scope recovery backup role differs from exact selected roster"))}
   },
   RelativeValue::SnapshotInstallGrant(c)=>{
    let any=c.current.as_ref().or(c.pending.as_ref()).ok_or_else(||err("empty recovery grant cell in capture"))?;let n=any.record.target.node_id;
    let expected=facts.scope_grants.iter().find(|g|g.identity.route.scope_id==rec.scope_id&&g.target.node_id==n).ok_or_else(||err("original scoped voter grant not selected"))?;
    let version=if let Some(r)=&facts.advance_recovery{let p=&r.roster.purpose;c.pending_floor(&meta_protocol::floor_advance::FloorAdvanceAttempt{created:p.created,pending_sha256:p.pending_sha256}).map_err(err)?}else if let Some(r)=&facts.group_recovery{let a=RecoveryAttemptIdentity{pending_scope_id:r.roster.purpose.pending_scope_id.clone(),created:r.roster.purpose.pending_created};if let Ok(v)=c.pending_for(&a){v}else if rec.scope_id==ROOT_DIRECTORY_SCOPE{let v=c.current.as_ref().ok_or_else(||err("original root grant not captured"))?;if v.usage!=RecoveryVersionUse::Ordinary{return Err(err("old qualified grant reused for newer capture"))}v}else{return Err(err("pending recovery grant not captured"))}}else{let v=c.current.as_ref().ok_or_else(||err("initial root grant absent"))?;if c.pending.is_some()||v.usage!=RecoveryVersionUse::Ordinary{return Err(err("initial root capture contains staged grant"))}v};
    if version.record.target!=expected.target||version.record_sha256().map_err(err)?!=expected.identity.sha256||!grants.insert((rec.scope_id,n)){return Err(err("root recovery backup grant differs from exact selected voter grant"))}
   },
   RelativeValue::ArchiveRoot(r) if rec.scope_id==ROOT_DIRECTORY_SCOPE=>{if root||r!=original.root{return Err(err("root recovery backup archive root differs from current"))}root=true},
   RelativeValue::RootBackup(v)=>{if backup_idle||v.attempt.is_some(){return Err(err("root backup capture cannot self-reference its own pending attempt"))}backup_idle=true},
   _=>(),
  }Ok(())
 })?;
 let scope_count=facts.group_recovery.as_ref().map(|r|r.scopes.len()).or(facts.advance_recovery.as_ref().map(|r|r.scopes.len())).unwrap_or(1);if !history||!root||!backup_idle||roles.len()!=scope_count||grants.len()!=facts.scope_grants.len()||archive_rows.len()!=scope_count.checked_mul(5).ok_or_else(||err("scope archive proof count overflow"))?||captured.scopes.len()!=scope_count{return Err(err("recovery backup lacks exact complete original role/history/grant roster"))}Ok(())
}
#[allow(clippy::too_many_arguments)]
fn verify_root_backup_session(facts:&RootCaptureFacts,placement:&GroupPlacementIdentity,peer:&VerifiedPeer,backup:&VerifiedBackupCoverage,manifest:&SnapshotManifest,manifest_bytes:&[u8],authority:&dyn SnapshotArchiveAuthority,limits:SnapshotLimits,clock:&dyn TrustedReadClock,deadline:ReadDeadline)->io::Result<(InstantValue,InstantValue)>{
 let grants=facts.local_grant_identities(placement)?;
  let now=require_clock(clock,deadline,Some(facts.observed_at))?;
  let until=backup.required_horizon();
  if until<facts.required_horizon{return Err(err("root recovery backup protection below actual committed policy"))}
  backup.require(&placement.cluster_incarnation,&placement.group_id,facts.ready_at.index,until,now).map_err(err)?;
  let mut session=authority.open_root_recovery(placement,peer,manifest,deadline)?;
  if session.local_grants()?!=grants{return Err(err("root recovery provider session local grant differs"))}
  let (manifest_ref,content_ref)=backup.original_refs();
  let bound=u64::try_from(meta_protocol::storage_model::max_encoded_envelope_bytes(limits.max_manifest_bytes).map_err(err)?).map_err(err)?;
  manifest_ref.validate(bound).map_err(err)?;content_ref.validate(limits.max_stream_bytes).map_err(err)?;
  let original_manifest=session.read_backup_manifest(manifest_ref).map_err(err)?;
  if original_manifest.as_slice()!=manifest_bytes{return Err(err("root recovery exact immutable manifest provider bytes differ"))}
  let first=session.fixed_retention_backup(manifest_ref,until).map_err(err)?;
  let second=session.fixed_retention_backup(content_ref,until).map_err(err)?;
  let current=require_clock(clock,deadline,Some(now))?;
  if first.observed_at<now||second.observed_at<now{return Err(err("root recovery retention observation stale before this session"))}
  let cap=manifest.content.bytes.checked_mul(4).ok_or_else(||err("root recovery cumulative backup byte overflow"))?;
  let reader=session.open_exact_backup(content_ref,cap,deadline)?;
  let mut source=BoundedReader{inner:reader,size:manifest.content.bytes,pos:0,total:0,cap,pending:Vec::new()};
  let verified=VerifiedBackupCoverage::verify(manifest_bytes,&placement.cluster_incarnation,&placement.group_id,manifest_ref.clone(),first,&original_manifest,content_ref.clone(),second,&mut source,until,current,limits,facts.verify_max_receipt,facts.verify_max_anchors)?;
  if verified.minimum_retained_through()<backup.minimum_retained_through(){return Err(err("root recovery provider COMPLIANCE horizon regressed"))}
  let max_hot=limits.max_records.min(snapshot_proof::MAX_HOT_PROOF_ROWS);
  let page_reads=max_hot.checked_mul(257).ok_or_else(||err("root recovery archive proof count overflow"))?;
  let page_bytes=page_reads.checked_mul(meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64).ok_or_else(||err("root recovery archive proof bytes overflow"))?;
  let scope_count=facts.group_recovery.as_ref().map(|r|r.scopes.len()).or(facts.advance_recovery.as_ref().map(|r|r.scopes.len())).unwrap_or(1);let budget=SnapshotArchiveBudget{max_scopes:scope_count,max_hot_records:max_hot,max_hot_bytes:limits.max_stream_bytes,max_page_reads:page_reads,max_page_bytes:page_bytes};
  let mut proof=snapshot_proof::verify_hot_archive_disjoint(&mut source,manifest_bytes,&placement.cluster_incarnation,&placement.group_id,limits,facts.verify_max_receipt,facts.verify_max_anchors,budget,&mut Session(session.as_mut()))?;
  if let Some(r)=&facts.advance_recovery{proof.require_route_roster(r.scopes.iter().map(|s|&s.route)).map_err(err)?;}else if let Some(r)=&facts.group_recovery{proof.require_route_roster(r.scopes.iter().map(|s|&s.route)).map_err(err)?;}else{proof.require_route_roster(std::iter::once(&facts.route)).map_err(err)?;}
  let mut coverage_clock=current;let reachable=proof.verify_captured_reachable_retention(&mut Session(session.as_mut()),until,current,meta_protocol::receipt_archive_model::index_pages::coverage::CoverageBudget{max_pages:usize::try_from(page_reads).map_err(err)?,max_page_bytes:page_bytes,max_retention_calls:usize::try_from(page_reads.checked_mul(2).ok_or_else(||err("coverage retention count overflow"))?).map_err(err)?,max_logical_receipt_bytes:limits.max_stream_bytes},&mut||{coverage_clock=require_clock(clock,deadline,Some(coverage_clock)).map_err(|_|CodecError::Inconsistent)?;Ok(coverage_clock)},facts.captured_archive()?).map_err(err)?;
  require_backup_rows(&mut source,manifest,facts,limits)?;
  // Proof is consumed at this actual qualification boundary, not used to
  // publish a selector. Same existing verifier rechecks original scope.
  proof.consume_for_selector(manifest_bytes,limits,&mut Session(session.as_mut())).map_err(err)?;
  if session.local_grants()?!=grants{return Err(err("root recovery grant changed during provider proof"))}
  let now=require_clock(clock,deadline,Some(coverage_clock))?;
  let provider_now=session.current_clock()?;if provider_now.nano%1000!=0||provider_now<current{return Err(err("root recovery provider session clock regressed"))}deadline.check(provider_now,Some(current)).map_err(|_|err("root recovery provider session deadline"))?;
  Ok::<_,io::Error>((now.max(provider_now),reachable.map_or(verified.minimum_retained_through(),|v|verified.minimum_retained_through().min(v))))

}
/// Actual local voter proof; caller supplies authenticated peer context and
/// this process's own trusted identity, never a request-declared credential.
pub(crate) struct QualifiedRecoveryAck{pub ack:RootGenesisRecoveryAck,pub observed:InstantValue,pub expires:InstantValue}
async fn qualify_recovery_common(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,local:LocalRootRecoveryIdentity,peer:VerifiedPeer,
 backup:VerifiedBackupCoverage,manifest_bytes:Vec<u8>,authority:Arc<dyn SnapshotArchiveAuthority>,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<(RootCaptureFacts,RootCaptureFacts,VerifiedBackupCoverage,[u8;32],(InstantValue,InstantValue))>{
 let manifest_sha=sha(&manifest_bytes);let manifest=SnapshotManifest::decode(&manifest_bytes,limits).map_err(err)?;
 backup.require_selected_manifest(&manifest_bytes,limits).map_err(err)?;
 let facts=pinned(raft,placement.clone(),local.clone(),peer.clone(),BackupReadTarget::Captured(backup.applied()),limits,clock.clone(),deadline,None).await?;
 let durable=facts.completed.as_ref().ok_or_else(||err("actual original root backup has no durable completion"))?;if durable.proof!=backup{return Err(err("requested root backup differs from actual durable original completed proof"))}
 let selected_backup=backup.clone();let selected_facts=facts.clone();let selected_placement=placement.clone();let selected_peer=peer.clone();let external_clock=clock.clone();
 let permit=tokio::time::timeout_at(deadline.end,authority.provider_io_permits().acquire_owned()).await.map_err(err)?.map_err(err)?;
 let verified_at=tokio::time::timeout_at(deadline.end,tokio::task::spawn_blocking(move||{
  let _permit=permit;
  verify_root_backup_session(&selected_facts,&selected_placement,&selected_peer,&selected_backup,&manifest,&manifest_bytes,authority.as_ref(),limits,external_clock.as_ref(),deadline)
 })).await.map_err(err)?.map_err(err)??;
 let final_facts=pinned(raft,placement.clone(),local.clone(),peer,BackupReadTarget::Captured(backup.applied()),limits,clock.clone(),deadline,Some(verified_at.0)).await?;
 Ok((facts,final_facts,backup,manifest_sha,verified_at))

}

pub(crate) async fn qualify_root_recovery(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,local:LocalRootRecoveryIdentity,peer:VerifiedPeer,backup:VerifiedBackupCoverage,manifest_bytes:Vec<u8>,authority:Arc<dyn SnapshotArchiveAuthority>,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<QualifiedRecoveryAck>{
 let(facts,final_facts,backup,manifest_sha,verified)=qualify_recovery_common(raft,placement.clone(),local.clone(),peer,backup,manifest_bytes,authority,limits,clock.clone(),deadline).await?;
 finish_root_recovery_ack(&facts,&final_facts,&placement,local,&backup,manifest_sha,verified,clock.as_ref(),deadline)
}
pub(crate) struct QualifiedScopeRecoveryAck{pub ack:meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck,pub observed:InstantValue,pub expires:InstantValue}
pub(crate) async fn qualify_scope_recovery(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,local:LocalRootRecoveryIdentity,peer:VerifiedPeer,backup:VerifiedBackupCoverage,manifest_bytes:Vec<u8>,authority:Arc<dyn SnapshotArchiveAuthority>,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<QualifiedScopeRecoveryAck>{
 let(facts,final_facts,backup,_,verified)=qualify_recovery_common(raft,placement.clone(),local.clone(),peer,backup,manifest_bytes,authority,limits,clock.clone(),deadline).await?;
 finish_scope_recovery_ack(&facts,&final_facts,&placement,local,&backup,verified,clock.as_ref(),deadline)
}
#[allow(clippy::too_many_arguments)]
fn finish_scope_recovery_ack(facts:&RootCaptureFacts,final_facts:&RootCaptureFacts,placement:&GroupPlacementIdentity,local:LocalRootRecoveryIdentity,backup:&VerifiedBackupCoverage,verified:(InstantValue,InstantValue),clock:&dyn TrustedReadClock,deadline:ReadDeadline)->io::Result<QualifiedScopeRecoveryAck>{
 if !facts.same_authority(final_facts)||final_facts.required_horizon>backup.required_horizon(){return Err(err("scope recovery selected authority changed after immutable proof"))}let now=require_clock(clock,deadline,Some(final_facts.observed_at))?;if now>=final_facts.expires_at{return Err(err("scope recovery local grant expired before acknowledgement"))}
 let (voters,scopes)=if let Some(r)=&final_facts.group_recovery{(&r.roster.voters,&r.scopes)}else if let Some(r)=&final_facts.advance_recovery{(&r.roster.voters,&r.scopes)}else{return Err(err("scope or maintenance exact pending roster absent"))};let durable=final_facts.completed.as_ref().ok_or_else(||err("scope recovery exact completed backup absent"))?;if durable.purpose!=final_facts.purpose||!durable.completed_at.at_or_before(final_facts.applied){return Err(err("scope recovery completion purpose or local progress changed"))}
 let voter=voters.iter().find(|v|&v.target==placement).ok_or_else(||err("local exact voter grant roster absent"))?;let count=u16::try_from(scopes.len()).map_err(err)?;
 Ok(QualifiedScopeRecoveryAck{observed:now,expires:final_facts.expires_at,ack:meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck{node_id:placement.node_id,storage_generation:placement.storage_generation,process_incarnation:local.process_incarnation,peer_certificate_sha256:local.certificate_sha256,local_applied:final_facts.applied,complete_grant_roster_sha256:voter.grant_roster_sha256,complete_grant_roster_count:count,immutable_backup_sha256:backup.commitment().map_err(err)?,retained_through:verified.1}})
}

#[allow(clippy::too_many_arguments)]
fn finish_root_recovery_ack(facts:&RootCaptureFacts,final_facts:&RootCaptureFacts,placement:&GroupPlacementIdentity,local:LocalRootRecoveryIdentity,backup:&VerifiedBackupCoverage,manifest_sha:[u8;32],verified_at:(InstantValue,InstantValue),clock:&dyn TrustedReadClock,deadline:ReadDeadline)->io::Result<QualifiedRecoveryAck>{
 if facts.purpose!=meta_protocol::receipt_archive_model::root_backup::BackupPurpose::InitialRoot||final_facts.purpose!=facts.purpose||!facts.same_authority(final_facts)||final_facts.required_horizon>backup.required_horizon(){return Err(err("root recovery current authority changed after original provider verification"))}
 let now=require_clock(clock,deadline,Some(final_facts.observed_at))?;
 if now>=final_facts.expires_at{return Err(err("root recovery exact local grant expired before acknowledgement"))}
 let grant=final_facts.grant(placement)?;
 Ok(QualifiedRecoveryAck{observed:now,expires:final_facts.expires_at,ack:RootGenesisRecoveryAck{node_id:placement.node_id,storage_generation:placement.storage_generation,process_incarnation:local.process_incarnation,peer_certificate_sha256:local.certificate_sha256,ready_at:final_facts.ready_at,local_applied:final_facts.applied,grant_issued_at:grant.issued,grant_sha256:grant.identity.sha256,role_sha256:final_facts.role_sha256,recoverable_snapshot_applied:backup.applied(),snapshot_manifest_sha256:manifest_sha,immutable_archive_proof_sha256:backup.commitment().map_err(err)?,retained_through:verified_at.1}})
}

#[cfg(test)]
pub(crate) mod tests{
 use super::*;
 use meta_protocol::snapshot_install_grant;
 use meta_protocol::{command_model::{TypedCommand,TypedResponse},root_directory_model::{RootActorEnrollment,RootActorRole,ReplicaNode,FEATURE_ROOT_DIRECTORY},root_genesis::{RootGenesisBody,RootGenesisAppliedAck,RootGenesisReadyMark,RootGenesisReadyProof},receipt_archive_model::{control::{ArchiveAction,ArchiveControlCommand,ArchiveControlOutcome},root_backup::{RootBackupTransfer,RootBackupAction,BackupSlotKind,provider_claim_id},transfer::{ProviderIdentity,ProviderAdmission},safety::FixedRetentionEvidence},state_model::ReceiptBudget,storage_model::{PersistedStoredMembership,PersistedMembership}};
 use meta_storage::{BatchLimits,GroupDirectory,GroupDb};
 use openraft::{storage::RaftStateMachine,impls::{Membership,BasicNode},type_config::alias::StoredMembershipOf};
 use std::{collections::{BTreeMap,BTreeSet},fs,path::PathBuf,sync::{atomic::{AtomicU64,Ordering},Arc}};
 fn t(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
 fn fixture_time(base:InstantValue,seconds:i64)->InstantValue{InstantValue{epoch_second:base.epoch_second.checked_add(seconds).unwrap(),nano:base.nano}}
 static TEST:AtomicU64=AtomicU64::new(1);
 struct Temp(PathBuf);impl Drop for Temp{fn drop(&mut self){fs::remove_dir_all(&self.0).unwrap();}}
 fn fresh()->Temp{let path=std::env::temp_dir().join(format!("meta-root-backup-test-{}-{}",std::process::id(),TEST.fetch_add(1,Ordering::Relaxed)));let mut b=fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;b.mode(0o700);}b.create(&path).unwrap();Temp(fs::canonicalize(path).unwrap())}
 fn insert(records:&mut Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>,family:SnapshotFamily,key:Vec<u8>,value:Vec<u8>){records.push((family,key[9..].to_vec(),value));}
 fn ready_fixture(places:&[GroupPlacementIdentity],membership_limits:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits,base:InstantValue,operator_pin:[u8;32],max_groups:u64,signed_manifest_sha256:[u8;32])->(Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>,StoredMembershipOf<MetaConfig>,MetaScopeRoute,ArchiveActor,meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence,Vec<openraft::type_config::alias::EntryOf<MetaConfig>>){
  let place=&places[0];assert_eq!(place.node_id,1);assert!([1,3,5].contains(&places.len()));assert!(places.windows(2).all(|w|w[0].node_id<w[1].node_id));
  let t=move |n|fixture_time(base,n);
  let initial=PersistedLogId{term:0,node_id:place.node_id,index:0};
  let nodes=places.iter().enumerate().map(|(i,p)|ReplicaNode{
   placement:p.clone(),voter:true,failure_domain:format!("fixture-zone-{}",p.node_id),
   peer_endpoint:if i==0{"fixture-root".into()}else{format!("fixture-root-{}",p.node_id)},
   peer_certificate_sha256:if i==0{[4;32]}else{[20+i as u8;32]},
   process_incarnation:if i==0{b"fixture-node-inc".to_vec()}else{format!("fixture-node-inc-{}",p.node_id).into_bytes()},
  }).collect::<Vec<_>>();
  let group=GroupDescriptor{cluster_incarnation:place.cluster_incarnation.clone(),group_id:place.group_id.clone(),replica_nodes:nodes,
   voter_configs:vec![places.iter().map(|p|p.node_id).collect()],membership_log_id:initial,minimum_distinct_voter_domains:1,capability_set:snapshot.supported_features};
  let enrollment=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:place.cluster_incarnation.clone(),certificate_sha256:[7;32],role:RootActorRole::Administrator,logical_id:"root-admin".into(),process_incarnation:"admin-inc".into(),worker_admission_domain_id:None,root_authority_epoch:1,registry_authority_epoch:1,active:true,allowed_scopes:vec![ROOT_DIRECTORY_SCOPE.to_vec()]};
  let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:if snapshot.max_records>=4096{64}else{8},max_bytes:if snapshot.max_records>=4096{1024*1024}else{65536},used_count:0,used_bytes:0,reserved_count:0,reserved_bytes:0};
  let directory=DirectoryBudget{max_groups,max_scopes:if snapshot.max_records>=4096{8}else{2},max_transfers:1,max_actors:if snapshot.max_records>=4096{16}else{3},max_bytes:128*1024,groups:0,scopes:0,transfers:0,actors:0,bytes:0,reserved_group_bytes:0};
  // Test fixture signs enough original unreleased capacity for its
  // maximum test fixture 6MiB entry and complete current scope/voter
  // recovery reserve. This is only a bound, not a disk allocation.
  let repair_entries=directory.max_scopes.checked_mul(places.len()as u64+1).and_then(|v|v.checked_add(21)).and_then(|v|v.checked_add(max_groups.checked_sub(1)?.checked_mul(2)?)).unwrap();
  let max_encoded=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:6*1024*1024,max_command_bytes:6*1024*1024-256,membership:membership_limits,supported_features:snapshot.supported_features}.max_encoded_entry_bytes().unwrap()as u64;
  let signed_log_bytes=repair_entries.checked_mul(max_encoded.checked_add(8).unwrap()).and_then(|v|v.checked_mul(2)).and_then(u64::checked_next_power_of_two).unwrap();
  let body=RootGenesisBody{operator_signer_sha256:operator_pin,group:group.clone(),admin:enrollment.clone(),directory_budget:directory.clone(),receipt_budget:budget.clone(),max_group_records:snapshot.max_records,max_group_bytes:snapshot.max_stream_bytes,unreleased_max_log_entries:1024,unreleased_max_log_bytes:signed_log_bytes,clock:t(2),
   archive_namespace:meta_protocol::receipt_archive_model::transfer::ArchiveNamespace{provider:meta_protocol::immutable_root_ref::ObjectProvider::S3,scope_sha256:[9;32],key_prefix:"fixture/root".into()},min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:1024*1024,max_leaf_bytes:8192};
  let dir_route=body.route(1).unwrap();let route=dir_route.binding().unwrap();let g=1;let mut records=Vec::new();
  let process=root_directory_model::RootActorProcess::for_actor(&enrollment).unwrap();
  let rows=[(root_directory_model::group_key(g,&route.group_id).unwrap(),group.encode(1).unwrap()),(root_directory_model::scope_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),dir_route.encode().unwrap()),(root_directory_model::actor_enrollment_key(g,[7;32]).unwrap(),enrollment.encode(1).unwrap()),(process.key(g).unwrap(),process.encode(1).unwrap())];
  let bytes=rows.iter().map(|(k,v)|(k.len()+v.len()) as u64).sum();for(k,v)in rows{insert(&mut records,SnapshotFamily::State,k,v);}
  let directory=DirectoryBudget{groups:1,scopes:1,actors:1,bytes,..directory};
  insert(&mut records,SnapshotFamily::State,root_directory_model::directory_budget_key(g).unwrap(),directory.encode(1).unwrap());
  insert(&mut records,SnapshotFamily::State,state_model::route_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),state_model::encode_route(&route,1,1).unwrap());
  insert(&mut records,SnapshotFamily::State,state_model::clock_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),state_model::encode_clock(t(2),2).unwrap());
  insert(&mut records,SnapshotFamily::State,state_model::receipt_budget_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),budget.encode(1).unwrap());
  let archive=body.archive().unwrap();let evidence=archive.empty_evidence(&budget).unwrap();let lim=archive.retention.limits(&budget).unwrap();
  for(k,v)in[(state_model::archive_root_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),archive.root.encode(1,lim).unwrap()),(state_model::archive_retention_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),archive.retention.encode(1).unwrap()),(state_model::archive_transfer_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),archive.transfer.encode(1,lim.max_object_bytes).unwrap()),(state_model::archive_safety_key(g,ROOT_DIRECTORY_SCOPE).unwrap(),archive.barrier.encode(1,lim.max_object_bytes).unwrap()),(meta_protocol::receipt_archive_model::root_backup::root_backup_key(g).unwrap(),RootBackupTransfer::empty().encode(1).unwrap())]{insert(&mut records,SnapshotFamily::State,k,v);}
  insert(&mut records,SnapshotFamily::State,meta_protocol::execution_owner_model::token_key(g).unwrap(),meta_protocol::execution_owner_model::ExecutionTokenHighwater::initial().encode(1).unwrap());
  let actor=ArchiveActor{execution_id:meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID.into(),owner_id:enrollment.logical_id.clone(),owner_incarnation:enrollment.process_incarnation.clone(),fencing_token:1};
  let cap=meta_state_machine::root_genesis_apply::initial_capacity(&body,1,1,apply,snapshot).unwrap();
  insert(&mut records,SnapshotFamily::State,meta_protocol::root_scope_model::group_capacity_key(g).unwrap(),cap.encode(1).unwrap());
  let m=PersistedStoredMembership{log_id:Some(initial),membership:PersistedMembership{configs:group.voter_configs.clone(),nodes:group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}};
  let genesis=PersistedLogId{term:1,node_id:place.node_id,index:1};let ready=PersistedLogId{term:1,node_id:place.node_id,index:2};
  let marker=RootGenesisCommitment{operator_signer_sha256:operator_pin,signed_manifest_sha256,root_genesis_sha256:body.digest().unwrap(),initial_membership_sha256:sha(&m.encode(membership_limits).unwrap()),unreleased_max_log_entries:body.unreleased_max_log_entries,unreleased_max_log_bytes:body.unreleased_max_log_bytes,committed_at:Some(genesis),ready:None,retention_released:None};
  let proof=RootGenesisReadyProof{acks:group.replica_nodes.iter().map(|node|RootGenesisAppliedAck{
   node_id:node.placement.node_id,storage_generation:node.placement.storage_generation,process_incarnation:node.process_incarnation.clone(),
   peer_certificate_sha256:node.peer_certificate_sha256,signed_manifest_sha256:marker.signed_manifest_sha256,
   root_genesis_sha256:marker.root_genesis_sha256,initial_membership_sha256:marker.initial_membership_sha256,genesis_applied:genesis,local_applied:genesis,
  }).collect()};
  let history=RootGenesisHistory{marker:RootGenesisCommitment{ready:Some(RootGenesisReadyMark{proof_sha256:proof.digest().unwrap(),ready_at:ready}),..marker},canonical_genesis:body.canonical_bytes().unwrap(),canonical_ready:Some(proof.canonical_bytes().unwrap()),canonical_release:None};
  insert(&mut records,SnapshotFamily::State,root_genesis::root_genesis_history_key(g).unwrap(),history.encode().unwrap());
  records.sort_by(|a,b|(a.0,&a.1).cmp(&(b.0,&b.1)));
  let membership=Membership::new(vec![places.iter().map(|p|p.node_id).collect::<BTreeSet<_>>()],
      group.replica_nodes.iter().map(|n|(n.placement.node_id,BasicNode{addr:n.peer_endpoint.clone()})).collect::<BTreeMap<_,_>>()).unwrap();
  // The controlled Ready setup has the corresponding exact original log
  // prefix; later real Raft startup can retain the actual matching entries.
  let entries=vec![
    openraft::type_config::alias::EntryOf::<MetaConfig>{log_id:crate::codec::log_to_library(initial),payload:openraft::entry::EntryPayload::Membership(membership.clone())},
    openraft::type_config::alias::EntryOf::<MetaConfig>{log_id:crate::codec::log_to_library(genesis),payload:openraft::entry::EntryPayload::Normal(TypedCommand::RootGenesis(root_genesis::RootGenesisCommand::from_body(&body).unwrap()))},
    openraft::type_config::alias::EntryOf::<MetaConfig>{log_id:crate::codec::log_to_library(ready),payload:openraft::entry::EntryPayload::Normal(TypedCommand::RootGenesisReady(root_genesis::RootGenesisReadyCommand::from_proof(&proof).unwrap()))},
  ];
  (records,StoredMembershipOf::<MetaConfig>::new(Some(crate::codec::log_to_library(initial)),membership),route,actor,evidence,entries)
 }
 fn fixture_root_credential(view:&meta_storage::ReadView<'_>,generation:u64)->io::Result<[u8;32]>{let raw=need(view,Family::State,&snapshot_admin_role::role_key(generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?;let cell=RecoveryRoleSlots::decode(&raw).map_err(err)?;let selected=if cell.ordinary.is_some(){cell.root_ordinary().map_err(err)?}else{cell.current.as_ref().filter(|v|v.usage==RecoveryVersionUse::Ordinary).ok_or_else(||err("fixture current original root role absent"))?};Ok(selected.record.credential_sha256)}
 async fn facts(sm:&StateMachine,placement:&GroupPlacementIdentity,now:InstantValue,m:MembershipLimits)->io::Result<RootCaptureFacts>{
  let placement=placement.clone();sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_root_capture_authority(inner,&view,&selected,&placement,fixture_root_credential(&view,selected.generation)?,now,m)}).await
 }
 async fn facts_completed(sm:&StateMachine,placement:&GroupPlacementIdentity,now:InstantValue,m:MembershipLimits)->io::Result<RootCaptureFacts>{
  let placement=placement.clone();sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;let raw=need(&view,Family::State,&meta_protocol::receipt_archive_model::root_backup::root_backup_key(selected.generation).map_err(err)?)?;let(_,backup)=meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::decode(&raw).map_err(err)?;let complete=backup.completed.ok_or_else(||err("fixture original completed backup absent"))?;read_root_backup_authority(inner,&view,&selected,&placement,fixture_root_credential(&view,selected.generation)?,now,m,complete.proof.applied(),None)}).await
 }
 use meta_protocol::receipt_archive_model::index_pages::{ReadNext,write_witness_header,write_witness_ancestor};
 struct NativeFixtureWitnessBuilder{root:[u8;32],count:usize,raw:Vec<u8>,seen:u64,budget:PathReadLimits,terminal:bool}
 struct NativeFixtureWitnessSource(Vec<u8>);
 impl WitnessProofSource for NativeFixtureWitnessSource{fn len(&self)->u64{self.0.len()as u64}fn sha256(&self)->[u8;32]{sha(&self.0)}fn open_reader(&self)->Result<Box<dyn std::io::Read+Send>,CodecError>{Ok(Box::new(io::Cursor::new(self.0.clone())))}}
 impl WitnessProofBuilder for NativeFixtureWitnessBuilder{
  fn append(&mut self,bytes:&[u8],next:ReadNext)->Result<(),CodecError>{if self.terminal||self.count>=self.budget.max_page_reads||self.seen.checked_add(bytes.len()as u64).is_none_or(|n|n>self.budget.max_total_bytes){return Err(CodecError::Bounds)}write_witness_ancestor(bytes,&next,&mut self.raw)?;self.count+=1;self.seen+=bytes.len()as u64;self.terminal=matches!(next,ReadNext::Receipt);Ok(())}
  fn source(&self)->Result<Box<dyn WitnessProofSource>,CodecError>{let mut raw=Vec::new();write_witness_header(self.root,self.count,&mut raw)?;raw.extend(&self.raw);Ok(Box::new(NativeFixtureWitnessSource(raw)))}
 }
 #[derive(Clone)]struct FixtureRecoveryProvider{facts:RootCaptureFacts,placement:GroupPlacementIdentity,peer:VerifiedPeer,manifest:Vec<u8>,content:Vec<u8>,proof:VerifiedBackupCoverage,known_objects:Vec<(ImmutableObjectRef,Vec<u8>,CoverageRetention)>,observed_retention:Option<InstantValue>,permits:Arc<tokio::sync::Semaphore>}
 struct FixtureClock(InstantValue);impl TrustedReadClock for FixtureClock{fn now(&self)->io::Result<InstantValue>{Ok(self.0)}}
 impl SnapshotArchiveAuthority for FixtureRecoveryProvider{
 fn open_receipt_admission(&self,_:&meta_protocol::state_model::GroupPlacementIdentity,_:crate::state_machine::ReceiptAdmissionSelection,_:crate::state_machine::read_deadline::ReadDeadline,_:std::sync::Arc<crate::state_machine::ReceiptAdmissionObservationClock>)->std::io::Result<Box<dyn meta_protocol::receipt_archive_model::index_pages::WitnessedArchiveReader+Send>>{Err(std::io::Error::other("fixture has no current original cold receipt provider"))}
  fn provider_io_permits(&self)->Arc<tokio::sync::Semaphore>{self.permits.clone()}
  fn open(&self,_:&GroupPlacementIdentity,_:&VerifiedPeer,_:&SnapshotManifest,_:ReadDeadline)->io::Result<Box<dyn SnapshotArchiveSession>>{Err(err("fixture only root recovery"))}
  fn open_floor_recovery(&self,target:&GroupPlacementIdentity,local:&LocalRootRecoveryIdentity,floor:&meta_protocol::group_recovery_floor::GroupRecoveryFloor,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{
   if target!=&self.placement||self.facts.floor.as_ref()!=Some(floor)||self.proof!=floor.backup||!self.facts.group.replica_nodes.iter().any(|n|n.placement==*target&&n.voter&&n.process_incarnation==local.process_incarnation&&n.peer_certificate_sha256==local.certificate_sha256){return Err(err("fixture original selected floor session mismatch"))}
   deadline.check(self.facts.observed_at,None).map_err(|_|err("fixture original floor deadline"))?;Ok(Box::new(self.clone()))
  }

  fn open_root_recovery(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,_:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{
   if target!=&self.placement||peer.placement!=self.peer.placement||peer.process_incarnation!=self.peer.process_incarnation||manifest.last_applied!=Some(self.proof.applied()){return Err(err("fixture original provider session identity mismatch"))}Ok(Box::new(self.clone()))
  }
 }
 impl WitnessedArchiveReader for FixtureRecoveryProvider{
  fn new_witness(&mut self,root:[u8;32],budget:PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{Ok(Box::new(NativeFixtureWitnessBuilder{root,count:0,raw:Vec::new(),seen:0,budget,terminal:false}))}
  fn read_exact(&mut self,o:&ImmutableObjectRef,usage:OriginalReadUse,w:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{let scope=self.facts.captured_archive().map_err(|_|CodecError::Inconsistent)?.scopes.iter().find(|s|s.require_original_read_source(w,o,usage,meta_protocol::immutable_index_pages::PathReadLimits{max_page_reads:257,max_total_bytes:257*meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64}).is_ok()).ok_or(CodecError::Inconsistent)?;let _=scope;let (_,bytes,_)=self.known_objects.iter().find(|(r,_,_)|r==o).ok_or(CodecError::Inconsistent)?;let OriginalReadUse::Range{offset,length}=usage else{return Err(CodecError::Inconsistent)};let begin=usize::try_from(offset).map_err(|_|CodecError::Bounds)?;let end=usize::try_from(offset.checked_add(length).ok_or(CodecError::Bounds)?).map_err(|_|CodecError::Bounds)?;Ok(bytes.get(begin..end).ok_or(CodecError::Bounds)?.to_vec())}
 }
 impl snapshot_proof::AuthorizedSnapshotArchiveReader for FixtureRecoveryProvider{
  fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{if self.facts.captured_archive().ok().and_then(|v|v.scope(&route.scope_id).ok()).is_none_or(|s|s.route!=*route||s.root!=*root)||manifest!=sha(&self.manifest)||applied!=self.proof.applied(){return Err(CodecError::Inconsistent)}Ok(())}
 }
 impl SnapshotArchiveSession for FixtureRecoveryProvider{
  fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>{self.facts.local_grant_identities(&self.placement)}
  fn current_clock(&mut self)->io::Result<InstantValue>{Ok(self.facts.observed_at)}
  fn local_clock(&self)->Arc<dyn TrustedReadClock>{Arc::new(FixtureClock(self.facts.observed_at))}
 }
 impl OriginalCoverageReader for FixtureRecoveryProvider{
  fn fixed_retention_witnessed(&mut self,o:&ImmutableObjectRef,required:InstantValue,w:&dyn WitnessProofSource)->Result<CoverageRetention,CodecError>{self.facts.captured_archive().map_err(|_|CodecError::Inconsistent)?.scopes.iter().find(|s|s.require_original_read_source(w,o,OriginalReadUse::FixedRetention,meta_protocol::immutable_index_pages::PathReadLimits{max_page_reads:257,max_total_bytes:257*meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64}).is_ok()).ok_or(CodecError::Inconsistent)?;let(_,_,e)=self.known_objects.iter().find(|(r,_,_)|r==o).ok_or(CodecError::Inconsistent)?;e.require(o,required,self.facts.observed_at,i64::MAX as u64)?;Ok(e.clone())}
  fn read_known_custody(&mut self,s:&CapturedArchiveScope,sequence:u64,kind:SlotKind,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{let actual=self.facts.captured_archive().map_err(|_|CodecError::Inconsistent)?.scope(&s.route.scope_id)?;if actual!=s{return Err(CodecError::Inconsistent)}s.require_custody_target(sequence,kind,o,OriginalReadUse::Range{offset:0,length:o.size_bytes as u64})?;let(_,bytes,_)=self.known_objects.iter().find(|(r,_,_)|r==o).ok_or(CodecError::Inconsistent)?;Ok(bytes.clone())}
  fn fixed_retention_known_custody(&mut self,s:&CapturedArchiveScope,sequence:u64,kind:SlotKind,o:&ImmutableObjectRef,required:InstantValue)->Result<CoverageRetention,CodecError>{let actual=self.facts.captured_archive().map_err(|_|CodecError::Inconsistent)?.scope(&s.route.scope_id)?;if actual!=s{return Err(CodecError::Inconsistent)}s.require_custody_target(sequence,kind,o,OriginalReadUse::FixedRetention)?;let(_,_,e)=self.known_objects.iter().find(|(r,_,_)|r==o).ok_or(CodecError::Inconsistent)?;e.require(o,required,self.facts.observed_at,i64::MAX as u64)?;Ok(e.clone())}
 }
 impl RootRecoveryArchiveSession for FixtureRecoveryProvider{
  fn read_backup_manifest(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{if o!=self.proof.original_refs().0{return Err(CodecError::Inconsistent)}Ok(self.manifest.clone())}
  fn fixed_retention_backup(&mut self,o:&ImmutableObjectRef,required:InstantValue)->Result<CoverageRetention,CodecError>{if o!=self.proof.original_refs().0&&o!=self.proof.original_refs().1{return Err(CodecError::Inconsistent)}CoverageRetention::from_provider_observation(o,self.facts.observed_at,required,self.observed_retention.unwrap_or(self.proof.minimum_retained_through()),i64::MAX as u64)}
  fn open_exact_backup(&mut self,o:&ImmutableObjectRef,max:u64,_:ReadDeadline)->io::Result<Box<dyn RootRecoveryBackupReader>>{if o!=self.proof.original_refs().1||max<(self.content.len() as u64){return Err(err("fixture original content mismatch"))}Ok(Box::new(io::Cursor::new(self.content.clone())))}
 }
 #[test]fn root_backup_reader_exact_cumulative_bound_and_no_extra_seek(){
  let mut r=BoundedReader{inner:Box::new(io::Cursor::new(vec![1,2,3])),size:3,pos:0,total:0,cap:6,pending:Vec::new()};
  let mut out=Vec::new();r.read_to_end(&mut out).unwrap();assert_eq!(out,[1,2,3]);r.seek(SeekFrom::Start(0)).unwrap();out.clear();r.read_to_end(&mut out).unwrap();r.seek(SeekFrom::Start(0)).unwrap();assert!(r.read(&mut [0;1]).is_err());assert!(r.seek(SeekFrom::Start(4)).is_err());
  let mut extra=BoundedReader{inner:Box::new(io::Cursor::new(vec![1,2,3,4])),size:3,pos:0,total:0,cap:6,pending:Vec::new()};assert!(extra.read_to_end(&mut Vec::new()).is_err());
 }
 struct CountingBackupReader{inner:io::Cursor<Vec<u8>>,reads:std::sync::Arc<std::sync::atomic::AtomicUsize>}
 impl Read for CountingBackupReader{
  fn read(&mut self,out:&mut[u8])->io::Result<usize>{
   if !out.is_empty(){self.reads.fetch_add(1,std::sync::atomic::Ordering::Relaxed);}
   self.inner.read(out)
  }
 }
 impl Seek for CountingBackupReader{
  fn seek(&mut self,pos:SeekFrom)->io::Result<u64>{self.inner.seek(pos)}
 }
 #[test]fn root_backup_reader_coalesces_small_sequential_provider_ranges_within_bound(){
  use std::sync::{Arc,atomic::{AtomicUsize,Ordering}};
  let data:Vec<u8>=(0..9000u32).map(|v|(v%251) as u8).collect();
  let reads=Arc::new(AtomicUsize::new(0));
  let mut r=BoundedReader{inner:Box::new(CountingBackupReader{inner:io::Cursor::new(data.clone()),reads:reads.clone()}),
   size:data.len() as u64,pos:0,total:0,cap:(data.len() as u64)*2,pending:Vec::new()};
  let mut position=0usize;
  while position<data.len(){
   let width=(data.len()-position).min(if position%2==0{9}else{28});
   let mut out=vec![0u8;width];assert_eq!(r.read(&mut out).unwrap(),width);
   assert_eq!(&out[..],&data[position..position+width]);position+=width;
  }
  assert_eq!(reads.load(Ordering::Relaxed),1);
  assert_eq!(r.total,data.len() as u64);
  r.seek(SeekFrom::Start(100)).unwrap();
  let mut small=[0u8;5];assert_eq!(r.read(&mut small).unwrap(),5);assert_eq!(&small[..],&data[100..105]);
  assert_eq!(reads.load(Ordering::Relaxed),2);
  let mut rest=Vec::new();r.read_to_end(&mut rest).unwrap();
  assert_eq!(&rest[..],&data[105..]);
  assert_eq!(r.read(&mut [0u8;4]).unwrap(),0);
 }

 pub(crate) struct QualifiedRootFixture{
  pub(crate) route:MetaScopeRoute,pub(crate) actor:meta_protocol::receipt_archive_model::transfer::ArchiveAuthority,
  pub(crate) evidence:meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence,
  pub(crate) floor:meta_protocol::group_recovery_floor::GroupRecoveryFloor,
  pub(crate) next_index:u64,pub(crate) peer:VerifiedPeer,pub(crate) local:LocalRootRecoveryIdentity,pub(crate) active_scopes:Vec<MetaScopeRoute>,pub(crate) base:InstantValue,original_provider:FixtureRecoveryProvider,
 }
 /// The fixture's immutable provider bytes and one permit owner never change.
 /// Only a new observation from the actual selected released floor may update
 /// the provider session between the explicit stale-negative and positive cases.
 pub(crate) struct FixtureFloorObservation{
  provider:std::sync::Mutex<FixtureRecoveryProvider>,
 }
 impl FixtureFloorObservation{
  pub(crate) async fn refresh(&self,sm:&StateMachine,place:&GroupPlacementIdentity,now:InstantValue,member:MembershipLimits){
   let credential=self.provider.lock().unwrap().facts.credential;
   let p=place.clone();
   let actual=sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,credential,now,member)}).await.unwrap();
   let mut original=self.provider.lock().unwrap();
   assert_eq!(actual.observed_at,now);
   assert!(actual.observed_at>original.facts.observed_at);
   assert!(original.facts.same_authority(&actual));
   assert_eq!(actual.floor.as_ref().unwrap().backup,original.proof);
   original.facts=actual;
  }
 }
 impl SnapshotArchiveAuthority for FixtureFloorObservation{
 fn open_receipt_admission(&self,_:&meta_protocol::state_model::GroupPlacementIdentity,_:crate::state_machine::ReceiptAdmissionSelection,_:crate::state_machine::read_deadline::ReadDeadline,_:std::sync::Arc<crate::state_machine::ReceiptAdmissionObservationClock>)->std::io::Result<Box<dyn meta_protocol::receipt_archive_model::index_pages::WitnessedArchiveReader+Send>>{Err(std::io::Error::other("fixture has no current original cold receipt provider"))}
  fn provider_io_permits(&self)->Arc<tokio::sync::Semaphore>{self.provider.lock().unwrap().provider_io_permits()}
  fn open(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,deadline:ReadDeadline)->io::Result<Box<dyn SnapshotArchiveSession>>{self.provider.lock().unwrap().open(target,peer,manifest,deadline)}
  fn open_floor_recovery(&self,target:&GroupPlacementIdentity,local:&LocalRootRecoveryIdentity,floor:&meta_protocol::group_recovery_floor::GroupRecoveryFloor,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{self.provider.lock().unwrap().open_floor_recovery(target,local,floor,deadline)}
  fn open_root_recovery(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{self.provider.lock().unwrap().open_root_recovery(target,peer,manifest,deadline)}
 }
 impl QualifiedRootFixture{
  pub(crate) fn qualification_refreshable_floor_observation(&self)->Arc<FixtureFloorObservation>{Arc::new(FixtureFloorObservation{provider:std::sync::Mutex::new(self.original_provider.clone())})}
  pub(crate) fn qualification_archive_authority(&self)->Arc<dyn SnapshotArchiveAuthority>{Arc::new(self.original_provider.clone())}
 }
 /// Same controlled original Ready fixture, actual typed provider admission,
 /// immutable exact fixture bytes and real Stage14 proof. No forged release.
 pub(crate) async fn qualify_initial_root(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits)->QualifiedRootFixture{
  qualify_initial_root_replicated(db,sm,place,&mut [],member,apply,snapshot).await.0
 }
 #[inline(never)]
 pub(crate) fn apply_replicated<'a>(states:&'a [&'a StateMachine],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,index:u64,command:TypedCommand)->::std::pin::Pin<Box<dyn ::std::future::Future<Output=TypedResponse>+Send+'a>>{Box::pin(async move{
  let apply=super::super::snapshot_admin_qualification::apply;
  if let Some(last)=entries.last(){assert_eq!(last.log_id.index+1,index);}
  let response=apply(states[0],index,command.clone()).await;
  for state in &states[1..]{assert_eq!(apply(state,index,command.clone()).await,response);}
  entries.push(openraft::type_config::alias::EntryOf::<MetaConfig>{log_id:super::super::snapshot_admin_qualification::id(index),payload:openraft::entry::EntryPayload::Normal(command)});
  response
 })}
 /// Controlled Ready prefix only; all later typed control/backup/release
 /// entries execute on every independently owned actual physical DB.
 pub(crate) async fn qualify_initial_root_replicated(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,
     copies:&mut [(GroupPlacementIdentity,&mut StateMachine)],member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits)
     ->(QualifiedRootFixture,Vec<openraft::type_config::alias::EntryOf<MetaConfig>>){
  qualify_initial_root_replicated_at(db,sm,place,copies,member,apply,snapshot,t(0)).await
 }
 /// Real clock-relative fixture for actual post-qualification Raft reads.
 /// The supplied origin is test-only and never enters a production clock.
 #[allow(clippy::too_many_arguments)]
 pub(crate) async fn qualify_initial_root_replicated_at(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,
     copies:&mut [(GroupPlacementIdentity,&mut StateMachine)],member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits,base:InstantValue)
     ->(QualifiedRootFixture,Vec<openraft::type_config::alias::EntryOf<MetaConfig>>){
  qualify_initial_root_replicated_at_with_signer(db,sm,place,copies,member,apply,snapshot,base,[17;32],1).await
 }
 /// Explicit signer and directory bound only for controlled Ready fixtures
 /// whose following root group action independently verifies real Ed25519.
 #[allow(clippy::too_many_arguments)]
 pub(crate) async fn qualify_initial_root_replicated_at_with_signer(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,
     copies:&mut [(GroupPlacementIdentity,&mut StateMachine)],member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits,base:InstantValue,operator_pin:[u8;32],max_groups:u64)
     ->(QualifiedRootFixture,Vec<openraft::type_config::alias::EntryOf<MetaConfig>>){
  let future=qualify_initial_root_with_manifest(db,sm,place,copies,member,apply,snapshot,base,operator_pin,max_groups,[8;32],false);assert!(std::mem::size_of_val(&future)<=64);future.await
 }
 pub(crate) fn fixture_genesis_body(place:&GroupPlacementIdentity,member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits,base:InstantValue,operator_pin:[u8;32])->RootGenesisBody{
  fixture_genesis_body_for_places(&[place.clone()],member,apply,snapshot,base,operator_pin)
 }
 pub(crate) fn fixture_genesis_body_for_places(places:&[GroupPlacementIdentity],member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits,base:InstantValue,operator_pin:[u8;32])->RootGenesisBody{
  let(_,_,_,_,_,entries)=ready_fixture(places,member,apply,snapshot,base,operator_pin,1,[8;32]);
  let openraft::entry::EntryPayload::Normal(TypedCommand::RootGenesis(command))=&entries[1].payload else{panic!("canonical fixture genesis")};command.body().unwrap()
 }
 #[allow(clippy::too_many_arguments)]
 #[inline(never)]
 pub(crate) fn qualify_initial_root_with_manifest<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],member:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits,base:InstantValue,operator_pin:[u8;32],max_groups:u64,signed_manifest_sha256:[u8;32],real_signed_start:bool)
     ->::std::pin::Pin<Box<dyn ::std::future::Future<Output=(QualifiedRootFixture,Vec<openraft::type_config::alias::EntryOf<MetaConfig>>)>+Send+'a>>{Box::pin(async move{
  assert!(operator_pin!=[0;32]&&max_groups>=1);
  assert!(sm.current_read_core().run(|inner|Ok(inner.entry_limits.max_entry_payload_bytes<=6*1024*1024)).await.unwrap(),"actual fixture entry capacity exceeds signed sizing bound");
  assert_eq!(place.node_id,1);let t=move |n|fixture_time(base,n);
  let places=std::iter::once(place.clone()).chain(copies.iter().map(|(p,_)|p.clone())).collect::<Vec<_>>();
  let(records,membership,route,actor,evidence,mut entries)=ready_fixture(&places,member,apply,snapshot,base,operator_pin,max_groups,signed_manifest_sha256);
  if real_signed_start{
   // This branch is only the actual signed-fresh physical owner constructed
   // by the test through create_new_root. No seed snapshot or marker write.
   for entry in &entries[..3]{
    sm.apply(futures_util::stream::iter([Ok((entry.clone(),None))])).await.unwrap();
    for(_,copy)in copies.iter_mut(){copy.apply(futures_util::stream::iter([Ok((entry.clone(),None))])).await.unwrap();}
   }
   assert_eq!(sm.applied_state().await.unwrap().0,Some(super::super::snapshot_admin_qualification::id(2)));
   assert_eq!(sm.applied_state().await.unwrap().1,membership);
  }else{
   let ready=sm.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(2)),membership.clone(),records.clone()).await.unwrap();sm.install_snapshot(&ready.meta,ready.snapshot).await.unwrap();
   for (_,copy) in copies.iter_mut(){let ready=copy.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(2)),membership.clone(),records.clone()).await.unwrap();copy.install_snapshot(&ready.meta,ready.snapshot).await.unwrap();}
  }
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();
  for (state,p) in states.iter().zip(&places){assert!(facts(state,p,t(3),member).await.is_err());}
  let apply_command=apply_replicated;
  let extra=(places.len()-1) as u64;
  let i=|base:u64|base+extra;
  use meta_protocol::{root_actor_command::{RootActorIntent,RootActorChange,RootActorCommand},root_recovery_anchor::{RootRecoveryAnchorIntent,RootRecoveryAnchorAction,RootRecoveryAnchorCommand}};
  let provider=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:place.cluster_incarnation.clone(),certificate_sha256:[5;32],role:RootActorRole::BackupProvider,logical_id:"backup-provider".into(),process_incarnation:"provider-inc".into(),worker_admission_domain_id:None,root_authority_epoch:1,registry_authority_epoch:1,active:true,allowed_scopes:vec![ROOT_DIRECTORY_SCOPE.to_vec()]};
  let intent=RootActorIntent{operation_id:b"enroll-provider".to_vec(),administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:t(200),change:RootActorChange::Enroll(provider)};
  let cmd=RootActorCommand{route:route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:t(3),activation_version:1,archive_evidence:Some(evidence.clone())};
  assert!(matches!(apply_command(&states,&mut entries,3,TypedCommand::RootActor(cmd)).await,TypedResponse::RootActor(_)));
  let intent=RootRecoveryAnchorIntent{operation_id:b"acquire-root".to_vec(),administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:t(200),lease_millis:300_000,action:RootRecoveryAnchorAction::Acquire};
  let cmd=RootRecoveryAnchorCommand::from_intent(&intent,route.clone(),t(3),1,Some(evidence.clone())).unwrap();
  let result=apply_command(&states,&mut entries,4,TypedCommand::RootRecoveryAnchor(cmd)).await;
  assert!(matches!(result,TypedResponse::RootRecoveryAnchor(ref r) if r.anchor.execution_id==actor.execution_id&&r.anchor.fencing_token==actor.fencing_token));
  use meta_protocol::snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,AdminOutcome,GrantIntent,GrantAction,GrantSnapshotInstallCommand,INSTALL,RETENTION};
  let command=TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(RoleIntent{route:route.clone(),issuer_credential:[7;32],expected_role:None,deadline:t(200),action:RoleAction::Issue{actor:actor.clone(),capabilities:INSTALL|RETENTION,expires_at:t(200)}},t(3),1).unwrap());
  let role_sha=match apply_command(&states,&mut entries,5,command).await{TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=>record_sha256,r=>panic!("actual replicated root role {r:?}")};
  for (offset,target) in places.iter().enumerate(){
   let grant=GrantIntent{route:route.clone(),target:target.clone(),actor:actor.clone(),credential:[7;32],expected_role:role_sha,expected_grant:None,deadline:t(200),action:GrantAction::Issue{maximum_target:PersistedLogId{term:1,node_id:1,index:40+extra},expires_at:t(200)}};
   let response=apply_command(&states,&mut entries,6+offset as u64,TypedCommand::SnapshotInstallGrant(GrantSnapshotInstallCommand::new(grant,t(3),1).unwrap())).await;
   assert!(matches!(response,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{..},..}),"{response:?}");
  }
  let initial=facts(sm,place,t(4),member).await.unwrap();assert_eq!(initial.applied.index,i(6));assert!(initial.completed.is_none());
  let local=LocalRootRecoveryIdentity{process_incarnation:b"fixture-node-inc".to_vec(),certificate_sha256:[4;32]};
  let peer=VerifiedPeer{placement:place.clone(),process_incarnation:local.process_incarnation.clone(),role:PeerRole::Voter,membership_log_id:initial.group.membership_log_id};
  assert!(require_peer(&initial,place,&local,&peer).is_ok());let mut wrong=local.clone();wrong.certificate_sha256=[9;32];assert!(require_peer(&initial,place,&wrong,&peer).is_err());
  let original_actor=meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor,credential_sha256:[7;32],scoped_role_sha256:initial.role_sha256};
  // Canonical artifact fixture from actual selected state, not production
  // root recovery capture/SDK qualification; provider versions below synthetic.
  drop(states);
  let (manifest,content)={let records=sm.qualification_records().await.unwrap();let membership=sm.applied_state().await.unwrap().1;let mut portable=sm.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(i(6))),membership,records).await.unwrap();let m=portable.snapshot.manifest().to_vec();let mut content=Vec::new();portable.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();(m,content)};
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let budget_key=state_model::receipt_budget_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let policy_key=state_model::archive_retention_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let root_key=state_model::archive_root_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let backup_key=meta_protocol::receipt_archive_model::root_backup::root_backup_key(g).unwrap();let transfer_key=state_model::archive_transfer_key(g,ROOT_DIRECTORY_SCOPE).unwrap();
  // Actual qualified current original role/grants expire at t(200).
  // A long configured new floor operation cannot reserve any target when
  // its following complete authorization window would end after them.
  let before_backup=db.read(Family::State,&backup_key).unwrap().unwrap();
  let window=super::super::read_deadline::RecoveryMaintenanceWindow::new(std::time::Duration::from_secs(120)).unwrap();
  let deadline=ReadDeadline::start_recovery(t(4),t(124),window.cap()).unwrap();
  let bad=super::super::RootBackupPlan::new(initial.clone(),1,&manifest,sha(&content),snapshot,window,deadline).err().unwrap();
  assert_eq!(bad.to_string(),"original new floor grant roster cannot cover next complete maintenance window");
  let window=super::super::read_deadline::RecoveryMaintenanceWindow::new(std::time::Duration::from_secs(30)).unwrap();
  let deadline=ReadDeadline::start_recovery(t(4),t(34),window.cap()).unwrap();
  assert!(super::super::RootBackupPlan::new(initial.clone(),1,&manifest,sha(&content),snapshot,window,deadline).is_ok());
  assert_eq!(db.read(Family::State,&backup_key).unwrap().unwrap(),before_backup);
  let control=|actor:&meta_protocol::receipt_archive_model::transfer::ArchiveAuthority,action|{let(_,budget)=ReceiptBudget::decode(&db.read(Family::State,&budget_key).unwrap().unwrap()).unwrap();let p=db.read(Family::State,&policy_key).unwrap().unwrap();let(_,policy)=ArchiveRetentionPolicy::decode(&p).unwrap();let lim=policy.limits(&budget).unwrap();let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),lim).unwrap();TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,t(4),root.commitment(lim).unwrap(),sha(&p),actor,&ArchiveAction::RootBackup(action),lim).unwrap())};
  let updated=|r|assert!(matches!(r,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Updated{..},..}),"{r:?}");
  let rejected=|r|assert!(matches!(r,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}),"{r:?}");
  updated(apply_command(&states,&mut entries,i(7),control(&original_actor,RootBackupAction::Begin{purpose:meta_protocol::receipt_archive_model::root_backup::BackupPurpose::InitialRoot,manifest:manifest.clone(),content_sha256:sha(&content),required_through:t(100)})).await);
  let(_,backup)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();let attempt=backup.attempt.unwrap();assert_eq!(attempt.sequence,1);
  let object=|v:&meta_protocol::immutable_root_ref::ImmutableObjectTarget,version:&str|ImmutableObjectRef{provider:v.provider,scope_sha256:v.scope_sha256,object_key:v.object_key.clone(),version_id:version.into(),size_bytes:v.size_bytes,content_sha256:v.content_sha256};
  let m=object(attempt.manifest.target(),"exact-root-manifest-v1");let d=object(attempt.content.target(),"exact-root-content-v1");
  updated(apply_command(&states,&mut entries,i(8),control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Manifest,absolute_deadline:t(100)})).await);
  rejected(apply_command(&states,&mut entries,i(9),control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Manifest,absolute_deadline:t(100)})).await);
  rejected(apply_command(&states,&mut entries,i(10),control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Content,absolute_deadline:t(100)})).await);
  let (_,active)=meta_protocol::receipt_archive_model::transfer::ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),1024*1024).unwrap();
  let provider_raw=db.read(Family::State,&root_directory_model::actor_enrollment_key(g,[5;32]).unwrap()).unwrap().unwrap();
  let(pr,provider)=RootActorEnrollment::decode(&provider_raw).unwrap();let process=root_directory_model::RootActorProcess::for_actor(&provider).unwrap();
  let process_raw=db.read(Family::State,&process.key(g).unwrap()).unwrap().unwrap();
  let provider=ProviderIdentity{certificate_sha256:[5;32],enrollment_revision:pr,enrollment_sha256:sha(&provider_raw),process_sha256:sha(&process_raw)};
  let log=|index|PersistedLogId{term:1,node_id:1,index};
  let claim=|kind,start,admit|{let(_,current)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();ProviderAdmission{start_log:log(start),admitted_log:log(admit),provider:provider.clone(),claim_id:provider_claim_id(&active,current.attempt.as_ref().unwrap(),1,kind,log(start),&provider).unwrap()}};
  let admission=|kind,c:&ProviderAdmission|RootBackupAction::ProviderAdmit{sequence:1,kind,start_log:c.start_log,provider_certificate_sha256:c.provider.certificate_sha256,provider_enrollment_revision:c.provider.enrollment_revision,claim_id:c.claim_id};
  let mc=claim(BackupSlotKind::Manifest,i(8),i(12));
  let ack=|kind,c:&ProviderAdmission,original|RootBackupAction::Acknowledge{sequence:1,kind,claim:c.clone(),original};
  rejected(apply_command(&states,&mut entries,i(11),control(&original_actor,ack(BackupSlotKind::Manifest,&mc,m.clone()))).await);
  updated(apply_command(&states,&mut entries,i(12),control(&original_actor,admission(BackupSlotKind::Manifest,&mc))).await);
  rejected(apply_command(&states,&mut entries,i(13),control(&original_actor,admission(BackupSlotKind::Manifest,&mc))).await);
  let mut wrong=original_actor.clone();wrong.credential_sha256=[8;32];
  rejected(apply_command(&states,&mut entries,i(14),control(&wrong,ack(BackupSlotKind::Manifest,&mc,m.clone()))).await);
  updated(apply_command(&states,&mut entries,i(15),control(&original_actor,ack(BackupSlotKind::Manifest,&mc,m.clone()))).await);
  let retention=|o:&ImmutableObjectRef|FixedRetentionEvidence::from_provider_observation(o,t(4),t(100),t(200),i64::MAX as u64).unwrap();
  let confirm=|kind,o:&ImmutableObjectRef|RootBackupAction::Confirm{sequence:1,kind,original:o.clone(),observed_sha256:o.content_sha256,retention:retention(o)};
  updated(apply_command(&states,&mut entries,i(16),control(&original_actor,confirm(BackupSlotKind::Manifest,&m))).await);
  updated(apply_command(&states,&mut entries,i(17),control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Content,absolute_deadline:t(100)})).await);
  let dc=claim(BackupSlotKind::Content,i(17),i(18));
  updated(apply_command(&states,&mut entries,i(18),control(&original_actor,admission(BackupSlotKind::Content,&dc))).await);
  rejected(apply_command(&states,&mut entries,i(19),control(&original_actor,admission(BackupSlotKind::Content,&dc))).await);
  updated(apply_command(&states,&mut entries,i(20),control(&original_actor,ack(BackupSlotKind::Content,&dc,d.clone()))).await);
  updated(apply_command(&states,&mut entries,i(21),control(&original_actor,confirm(BackupSlotKind::Content,&d))).await);
  let mr=retention(&m);let dr=retention(&d);
  let proof=VerifiedBackupCoverage::verify(&manifest,&route.cluster_incarnation,&route.group_id,m,mr,&manifest,d,dr,content.as_slice(),t(100),t(4),snapshot,32768,8).unwrap();
  updated(apply_command(&states,&mut entries,i(22),control(&original_actor,RootBackupAction::Finish{sequence:1,manifest:manifest.clone(),proof:proof.clone()})).await);
  let(_,state)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();assert_eq!(state.completed.unwrap().proof,proof);
  let(_,transfer)=meta_protocol::receipt_archive_model::transfer::ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),1024*1024).unwrap();assert!(transfer.active.is_idle());assert_eq!(transfer.highwater,1);
  let current=facts_completed(sm,place,t(4),member).await.unwrap();assert_eq!(current.completed.as_ref().unwrap().proof,proof);
  let m=SnapshotManifest::decode(&manifest,snapshot).unwrap();let mut input=BoundedReader{inner:Box::new(io::Cursor::new(content.clone())),size:content.len() as u64,pos:0,total:0,cap:content.len() as u64,pending:Vec::new()};require_backup_rows(&mut input,&m,&current,snapshot).unwrap();
  // Explicit local fixture provider owns only the exact immutable refs and
  // bytes. The production private verification + final acknowledgement code
  // above is reused; no fabricated release marker or selector write.
  let clock=FixtureClock(t(4));let deadline=ReadDeadline::start_recovery(t(4),t(20),std::time::Duration::from_secs(60)).unwrap();
  let mut acks=Vec::with_capacity(states.len());
  for (state,p) in states.iter().zip(&places){
   let local_facts=facts_completed(state,p,t(4),member).await.unwrap();
   let node=local_facts.group.replica_nodes.iter().find(|node|node.placement==*p).unwrap();
   let local_identity=LocalRootRecoveryIdentity{process_incarnation:node.process_incarnation.clone(),certificate_sha256:node.peer_certificate_sha256};
   let provider=FixtureRecoveryProvider{facts:local_facts.clone(),placement:p.clone(),peer:peer.clone(),manifest:manifest.clone(),content:content.clone(),proof:proof.clone(),known_objects:Vec::new(),observed_retention:None,permits:Arc::new(tokio::sync::Semaphore::new(1))};
   let verified=verify_root_backup_session(&local_facts,p,&peer,&proof,&m,&manifest,&provider,snapshot,&clock,deadline).unwrap();
   let final_facts=facts_completed(state,p,t(4),member).await.unwrap();
   let qualified=finish_root_recovery_ack(&local_facts,&final_facts,p,local_identity,&proof,sha(&manifest),verified,&clock,deadline).unwrap();
   acks.push(qualified.ack);
  }
  use meta_protocol::root_genesis::{RootGenesisRetentionProof,RootGenesisRetentionCommand,RootRetentionRejection};
  let completed=current.completed.as_ref().unwrap().completed_at;assert_eq!(completed.index,i(22));
  let root_release_proof=RootGenesisRetentionProof{completed_at:completed,backup:proof.clone(),acks};
  let mut wrong=root_release_proof.clone();wrong.acks[0].grant_sha256=[11;32];
  let cmd=|p:&RootGenesisRetentionProof|TypedCommand::RootGenesisRetention(RootGenesisRetentionCommand::from_proof(p,t(4)).unwrap());
  assert!(matches!(apply_command(&states,&mut entries,i(23),cmd(&wrong)).await,TypedResponse::RootRetentionRejected{reason:RootRetentionRejection::StaleProof,..}));
  let mut wrong_peer=root_release_proof.clone();wrong_peer.acks[0].peer_certificate_sha256=[12;32];
  assert!(matches!(apply_command(&states,&mut entries,i(24),cmd(&wrong_peer)).await,TypedResponse::RootRetentionRejected{reason:RootRetentionRejection::StaleProof,..}));
  let p=place.clone();assert!(sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(4),member)}).await.is_err());
  let marker=db.read(Family::HardState,root_genesis::ROOT_GENESIS_KEY).unwrap().unwrap();
  assert!(RootGenesisCommitment::decode(&marker).unwrap().retention_released.is_none());
  use openraft::RaftSnapshotBuilder;
  drop(states);
  {let mut denied_builder=sm.get_snapshot_builder().await;assert!(denied_builder.build_snapshot().await.is_err());}
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();

  assert!(matches!(apply_command(&states,&mut entries,i(25),cmd(&root_release_proof)).await,TypedResponse::ControlApplied{applied_revision} if applied_revision==i(25)));
  assert!(matches!(apply_command(&states,&mut entries,i(26),cmd(&root_release_proof)).await,TypedResponse::ControlApplied{applied_revision} if applied_revision==i(25)));
  let marker=RootGenesisCommitment::decode(&db.read(Family::HardState,root_genesis::ROOT_GENESIS_KEY).unwrap().unwrap()).unwrap();
  assert_eq!(marker.retention_released.unwrap().released_at.index,i(25));
  let floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&db.read(Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(g).unwrap()).unwrap().unwrap()).unwrap();
  assert_eq!(floor.backup.applied(),proof.applied());
  // Actual selected floor and actual verified backup, conservative shorter
  // all-voter qualification horizon (as reachable cold pages may require).
  // Test only the local physical admission predicate; no DB write, marker,
  // release, or synthetic proof is installed.
  {
   let view=db.read_view().unwrap();let crate::recovery_floor_guard::Gate::Proven(mut cut)=crate::recovery_floor_guard::selected(&view,Some(place),member).unwrap() else{panic!("actual selected proven floor absent")};
   assert_eq!(cut.floor,floor);assert!(cut.floor.backup.minimum_retained_through()>t(100));
   let original=cut.floor.clone();
   cut.floor.retained_through=t(100);cut.floor.max_archive_protection_millis=20_000;cut.floor.validate().unwrap();
   assert!(cut.require_purge_time(t(80)).is_ok());assert!(cut.require_purge_time(InstantValue{epoch_second:80,nano:1000}).is_err());assert!(cut.require_purge_time(t(99)).is_err());
   assert!(cut.require_time(t(99)).is_ok());assert!(cut.require_time(t(100)).is_err());assert!(cut.require_time(t(150)).is_err());
   cut.floor=original;cut.floor.authorization_valid_through=t(100);cut.floor.validate().unwrap();assert!(cut.require_time(t(99)).is_ok());assert!(cut.require_time(t(100)).is_err());
   cut.floor.invalidated_at=Some(PersistedLogId{index:cut.floor.recorded_at.index+1,..cut.floor.recorded_at});cut.floor.validate().unwrap();assert!(cut.require_time(t(99)).is_err());assert!(cut.require_purge_time(t(79)).is_err());assert!(!cut.permits_purge(cut.floor.floor()).unwrap());assert!(!cut.permits_publish(cut.floor.floor()));
  }

  let p=place.clone();let released=sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(4),member)}).await.unwrap();
  assert_eq!(released.floor.as_ref(),Some(&floor));

  assert!(facts(sm,place,t(5),member).await.is_err());assert!(RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap().1.completed.is_some());
  drop(states);
  let applied=sm.applied_state().await.unwrap();
  assert_eq!(applied.0,Some(super::super::snapshot_admin_qualification::id(i(26))));
  assert!(floor.permits_purge(proof.applied()).unwrap());assert!(!floor.permits_purge(PersistedLogId{term:1,node_id:1,index:proof.applied().index+1}).unwrap());
  let expected=sm.qualification_records().await.unwrap();
  for (_,state) in copies.iter_mut(){assert_eq!(state.applied_state().await.unwrap(),applied);assert_eq!(state.qualification_records().await.unwrap(),expected);}
  let original_provider=FixtureRecoveryProvider{facts:released,placement:place.clone(),peer:peer.clone(),manifest,content,proof,known_objects:Vec::new(),observed_retention:None,permits:Arc::new(tokio::sync::Semaphore::new(1))};
  (QualifiedRootFixture{active_scopes:vec![route.clone()],route,actor:original_actor,evidence,floor,next_index:i(27),peer,local,base,original_provider},entries)
 })}
 #[allow(clippy::too_many_arguments)]
 pub(crate) async fn begin_scope(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,root:&mut QualifiedRootFixture,spec:meta_protocol::root_scope_model::RootScopeSpec,operation_id:Vec<u8>)->meta_protocol::root_scope_model::ScopeRecoveryPending{
  let mut copies=[];let mut entries=Vec::new();let future=begin_scope_replicated(db,sm,place,&mut copies,&mut entries,root,spec,operation_id);assert!(std::mem::size_of_val(&future)<=64);future.await
 }
 #[allow(clippy::too_many_arguments)]
 #[inline(never)]
 pub(crate) fn begin_scope_replicated<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,
     copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,
     root:&'a mut QualifiedRootFixture,spec:meta_protocol::root_scope_model::RootScopeSpec,operation_id:Vec<u8>)->::std::pin::Pin<Box<dyn ::std::future::Future<Output=meta_protocol::root_scope_model::ScopeRecoveryPending>+Send+'a>>{
  begin_scope_replicated_log_first(db,sm,place,copies,entries,root,spec,operation_id,None)
 }
 /// Physical source-pending fixture: the exact same original typed command
 /// must already be durably appended/committed before Apply selects it.
 /// No state-first repair or retained-prefix bypass is permitted.
 #[inline(never)]
 fn apply_scope_fixture<'a>(states:&'a [&'a StateMachine],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,index:u64,command:TypedCommand,
  store:Option<&'a mut crate::store_adapter::StoreAdapter<MetaConfig,crate::store_adapter::CanonicalLogCodec>>)->::std::pin::Pin<Box<dyn ::std::future::Future<Output=TypedResponse>+Send+'a>>{Box::pin(async move{
  use openraft::{storage::{RaftLogStorage,IOFlushed},type_config::{alias::EntryOf,TypeConfigExt}};
  let id=super::super::snapshot_admin_qualification::id(index);
  if let Some(store)=store{
   assert_eq!(states.len(),1,"one physical fixture log owner");
   let entry=EntryOf::<MetaConfig>{log_id:id,payload:openraft::entry::EntryPayload::Normal(command.clone())};
   let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();store.append(vec![entry],IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();store.save_committed(Some(id)).await.unwrap();
  }
  let response=apply_replicated(states,entries,index,command).await;assert_eq!(entries.last().unwrap().log_id,id);response
 })}
 #[allow(clippy::too_many_arguments)]
 #[inline(never)]
 fn begin_scope_replicated_log_first<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,
     copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,
     root:&'a mut QualifiedRootFixture,spec:meta_protocol::root_scope_model::RootScopeSpec,operation_id:Vec<u8>,
     mut store:Option<&'a mut crate::store_adapter::StoreAdapter<MetaConfig,crate::store_adapter::CanonicalLogCodec>>)->::std::pin::Pin<Box<dyn ::std::future::Future<Output=meta_protocol::root_scope_model::ScopeRecoveryPending>+Send+'a>>{Box::pin(async move{
  let base=root.base;let t=move |n|fixture_time(base,n);
  use meta_protocol::{root_scope_model::{RootScopeIntent,RootScopeCommand,scope_recovery_pending_key},snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,AdminOutcome,GrantIntent,GrantAction,GrantSnapshotInstallCommand},scope_recovery_slots::{RecoveryAttemptIdentity,RecoveryRoleSlots,RecoveryGrantSlots}};
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let scope=spec.policy.scope_id().to_vec();let mut next=sm.applied_state().await.unwrap().0.unwrap().index+1;
  let places=std::iter::once(place.clone()).chain(copies.iter().map(|(p,_)|p.clone())).collect::<Vec<_>>();
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();
  let intent=RootScopeIntent{operation_id,administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:t(200),spec};
  let cmd=TypedCommand::RootScope(RootScopeCommand::from_intent(&intent,root.route.clone(),t(4),1,Some(root.evidence.clone())).unwrap());
  let result=apply_scope_fixture(&states,entries,next,cmd,store.as_deref_mut()).await;assert!(matches!(&result,TypedResponse::RootScope(_)),"actual scope provision {result:?}");
  let meta_protocol::floor_advance::GroupRecoveryPending::ScopeProvision(pending)=meta_protocol::floor_advance::GroupRecoveryPending::decode(&db.read(Family::State,&scope_recovery_pending_key(g).unwrap()).unwrap().unwrap()).unwrap()else{panic!("wrong selected pending kind")};assert_eq!(pending.route.scope_id,scope);assert_eq!(pending.created.index,next);next+=1;
  let created=root_directory_model::ScopeRoute::decode(&db.read(Family::State,&root_directory_model::scope_key(g,&scope).unwrap()).unwrap().unwrap()).unwrap();assert!(!created.permits_ordinary(&pending.route).unwrap());
  assert_eq!(meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&db.read(Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(g).unwrap()).unwrap().unwrap()).unwrap(),root.floor);
  let attempt=RecoveryAttemptIdentity{pending_scope_id:scope.clone(),created:pending.created};
  for route in root.active_scopes.iter().chain(std::iter::once(&pending.route)){
   let role=if route.scope_id==ROOT_DIRECTORY_SCOPE{root.actor.scoped_role_sha256}else{
    let role_intent=RoleIntent{route:route.clone(),issuer_credential:[7;32],expected_role:None,deadline:t(200),action:RoleAction::IssueRecovery{attempt:attempt.clone(),actor:root.actor.actor.clone(),expires_at:t(200)}};
    let sha=match apply_scope_fixture(&states,entries,next,TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(role_intent,t(4),1).unwrap()),store.as_deref_mut()).await{TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=>record_sha256,r=>panic!("actual scoped role {r:?}")};next+=1;sha
   };
   for target in &places{
    let grant=GrantIntent{route:route.clone(),target:target.clone(),actor:root.actor.actor.clone(),credential:[7;32],expected_role:role,expected_grant:None,deadline:t(200),action:GrantAction::IssueRecovery{attempt:attempt.clone(),maximum_target:PersistedLogId{term:1,node_id:1,index:10_000},expires_at:t(200)}};
    assert!(matches!(apply_scope_fixture(&states,entries,next,TypedCommand::SnapshotInstallGrant(GrantSnapshotInstallCommand::new(grant,t(4),1).unwrap()),store.as_deref_mut()).await,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{..},..}));next+=1;
   }
  }
  let root_old_grant=RecoveryGrantSlots::decode(&db.read(Family::State,&snapshot_install_grant::grant_key(g,ROOT_DIRECTORY_SCOPE,place.node_id).unwrap()).unwrap().unwrap()).unwrap();assert!(root_old_grant.current.is_some());
  let staged=RecoveryRoleSlots::decode(&db.read(Family::State,&snapshot_admin_role::role_key(g,&scope).unwrap()).unwrap().unwrap()).unwrap();assert!(staged.current.is_none());assert!(staged.pending_for(&attempt).is_ok());root.next_index=next;pending
 })}
 pub(crate) async fn finish_scope(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,member:MembershipLimits,snapshot:SnapshotLimits,root:&mut QualifiedRootFixture,pending:meta_protocol::root_scope_model::ScopeRecoveryPending)->MetaScopeRoute{
  let mut copies=[];let mut entries=Vec::new();let future=finish_scope_replicated(db,sm,place,&mut copies,&mut entries,member,snapshot,root,pending);assert!(std::mem::size_of_val(&future)<=64);future.await
 }
 #[allow(clippy::too_many_arguments)]
 #[inline(never)]
 pub(crate) fn finish_scope_replicated<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,
     copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,
     member:MembershipLimits,snapshot:SnapshotLimits,root:&'a mut QualifiedRootFixture,pending:meta_protocol::root_scope_model::ScopeRecoveryPending)->::std::pin::Pin<Box<dyn ::std::future::Future<Output=MetaScopeRoute>+Send+'a>>{Box::pin(async move{
  let base=root.base;let t=move |n|fixture_time(base,n);
  use meta_protocol::{root_scope_model::scope_recovery_pending_key,scope_recovery_release::{ScopeRecoveryReleaseProof,ScopeRecoveryReleaseCommand},scope_recovery_slots::RecoveryRoleSlots,root_genesis::RootRetentionRejection};
  let (proof2,complete_log,acks,mut next,manifest2,content2)=finish_group_backup_fixture(db,sm,place,copies,entries,member,snapshot,root,t(4),t(20),t(100),t(200),root.active_scopes.len()+1,&[]).await;
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();let apply_command=apply_replicated;
  let proof=ScopeRecoveryReleaseProof{pending:pending.clone(),completed_at:complete_log,backup:proof2.clone(),acks};let mut bad=proof.clone();bad.acks[0].complete_grant_roster_sha256=[99;32];let cmd=|v:&ScopeRecoveryReleaseProof|TypedCommand::ScopeRecoveryRelease(ScopeRecoveryReleaseCommand::from_proof(v,t(4)).unwrap());
  assert!(matches!(apply_command(&states,entries,next,cmd(&bad)).await,TypedResponse::RootRetentionRejected{reason:RootRetentionRejection::StaleProof,..}));next+=1;assert!(db.read(Family::State,&scope_recovery_pending_key(g).unwrap()).unwrap().is_some());
  assert!(matches!(apply_command(&states,entries,next,cmd(&proof)).await,TypedResponse::ControlApplied{applied_revision} if applied_revision==next));
  let active=root_directory_model::ScopeRoute::decode(&db.read(Family::State,&root_directory_model::scope_key(g,pending.route.scope_id.as_slice()).unwrap()).unwrap().unwrap()).unwrap();assert!(active.permits_ordinary(&pending.route).unwrap());assert!(db.read(Family::State,&scope_recovery_pending_key(g).unwrap()).unwrap().is_none());
  let new_floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&db.read(Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(g).unwrap()).unwrap().unwrap()).unwrap();assert_eq!(new_floor.floor(),proof2.applied());assert_eq!(new_floor.qualification_scope.as_deref(),Some(pending.route.scope_id.as_slice()));assert!(new_floor.floor().index>root.floor.floor().index);assert_eq!(new_floor.captured_archive.scopes.len(),root.active_scopes.len()+1);
  let promoted=RecoveryRoleSlots::decode(&db.read(Family::State,&snapshot_admin_role::role_key(g,pending.route.scope_id.as_slice()).unwrap()).unwrap().unwrap()).unwrap();assert!(promoted.pending.is_none());assert!(promoted.current_for_floor(new_floor.floor()).is_ok());assert!(promoted.current_for_floor(root.floor.floor()).is_err());
  let p=place.clone();let released=sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(4),member)}).await.unwrap();assert_eq!(released.local_grant_identities(place).unwrap().len(),root.active_scopes.len()+1);assert_eq!(released.floor.as_ref(),Some(&new_floor));root.floor=new_floor;root.active_scopes.push(pending.route.clone());root.next_index=next+1;root.original_provider=FixtureRecoveryProvider{facts:released,placement:place.clone(),peer:root.peer.clone(),manifest:manifest2,content:content2,proof:proof2,known_objects:Vec::new(),observed_retention:None,permits:Arc::new(tokio::sync::Semaphore::new(1))};
  drop(states);let actual=sm.applied_state().await.unwrap();let records=sm.qualification_records().await.unwrap();
  for (_,copy) in copies.iter_mut(){assert_eq!(copy.applied_state().await.unwrap(),actual);assert_eq!(copy.qualification_records().await.unwrap(),records);}
  pending.route

 })}
 #[allow(clippy::too_many_arguments)]
 #[inline(never)]
 fn finish_group_backup_fixture<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,
   copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,member:MembershipLimits,snapshot:SnapshotLimits,root:&'a QualifiedRootFixture,
   now:InstantValue,deadline_at:InstantValue,required:InstantValue,retained:InstantValue,expected_count:usize,known_objects:&'a [(ImmutableObjectRef,Vec<u8>,CoverageRetention)])
   ->::std::pin::Pin<Box<dyn ::std::future::Future<Output=(VerifiedBackupCoverage,PersistedLogId,Vec<meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck>,u64,Vec<u8>,Vec<u8>)>+Send+'a>>{Box::pin(async move{
  let route=root.route.clone();let original_actor=root.actor.clone();let peer=root.peer.clone();let apply_command=apply_replicated;
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let budget_key=state_model::receipt_budget_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let policy_key=state_model::archive_retention_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let root_key=state_model::archive_root_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let backup_key=meta_protocol::receipt_archive_model::root_backup::root_backup_key(g).unwrap();let transfer_key=state_model::archive_transfer_key(g,ROOT_DIRECTORY_SCOPE).unwrap();
  let control=|actor:&meta_protocol::receipt_archive_model::transfer::ArchiveAuthority,action|{let(_,budget)=ReceiptBudget::decode(&db.read(Family::State,&budget_key).unwrap().unwrap()).unwrap();let p=db.read(Family::State,&policy_key).unwrap().unwrap();let(_,policy)=ArchiveRetentionPolicy::decode(&p).unwrap();let lim=policy.limits(&budget).unwrap();let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),lim).unwrap();TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,now,root.commitment(lim).unwrap(),sha(&p),actor,&ArchiveAction::RootBackup(action),lim).unwrap())};
  let updated=|r|assert!(matches!(r,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Updated{..},..}),"{r:?}");
  let object=|v:&meta_protocol::immutable_root_ref::ImmutableObjectTarget,version:&str|ImmutableObjectRef{provider:v.provider,scope_sha256:v.scope_sha256,object_key:v.object_key.clone(),version_id:version.into(),size_bytes:v.size_bytes,content_sha256:v.content_sha256};
  let retention=|o:&ImmutableObjectRef|FixedRetentionEvidence::from_provider_observation(o,now,required,retained,i64::MAX as u64).unwrap();
  let clock=FixtureClock(now);let deadline=ReadDeadline::start_recovery(now,deadline_at,std::time::Duration::from_secs(60)).unwrap();
  let pending_facts=facts(sm,place,now,member).await.unwrap();assert_eq!(pending_facts.local_grant_identities(place).unwrap().len(),expected_count);let captured=pending_facts.applied.index;
  let (manifest2,content2)={let records=sm.qualification_records().await.unwrap();let membership=sm.applied_state().await.unwrap().1;let mut portable=sm.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(captured)),membership,records).await.unwrap();let m=portable.snapshot.manifest().to_vec();let mut content=Vec::new();portable.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();(m,content)};
  let places=std::iter::once(place.clone()).chain(copies.iter().map(|(p,_)|p.clone())).collect::<Vec<_>>();
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();
  for (state,p) in states.iter().zip(&places){
   let actual=facts(state,p,now,member).await.unwrap();
   assert_eq!(actual.applied,pending_facts.applied);assert_eq!(actual.local_grant_identities(p).unwrap().len(),expected_count);
  }
  updated(apply_command(&states,entries,captured+1,control(&original_actor,RootBackupAction::Begin{purpose:pending_facts.purpose.clone(),manifest:manifest2.clone(),content_sha256:sha(&content2),required_through:required})).await);
  let(_,backup2)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();let a=backup2.attempt.unwrap();let sequence=a.sequence;assert_eq!(a.captured_archive.scopes.len(),expected_count);
  let m2=object(a.manifest.target(),&format!("exact-root-manifest-v{sequence}"));let d2=object(a.content.target(),&format!("exact-root-content-v{sequence}"));
  let mut next=captured+2;for (kind,original) in [(BackupSlotKind::Manifest,&m2),(BackupSlotKind::Content,&d2)]{
   updated(apply_command(&states,entries,next,control(&original_actor,RootBackupAction::Start{sequence,kind,absolute_deadline:deadline_at})).await);let start=PersistedLogId{term:1,node_id:1,index:next};next+=1;
   let(_,transfer)=meta_protocol::receipt_archive_model::transfer::ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),1024*1024).unwrap();
   let provider_key=root_directory_model::actor_enrollment_key(g,[5;32]).unwrap();let raw=db.read(Family::State,&provider_key).unwrap().unwrap();let(pr,enrollment)=RootActorEnrollment::decode(&raw).unwrap();let process=root_directory_model::RootActorProcess::for_actor(&enrollment).unwrap();let process_raw=db.read(Family::State,&process.key(g).unwrap()).unwrap().unwrap();
   let provider=ProviderIdentity{certificate_sha256:[5;32],enrollment_revision:pr,enrollment_sha256:sha(&raw),process_sha256:sha(&process_raw)};let(_,current)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();let claim_id=provider_claim_id(&transfer,current.attempt.as_ref().unwrap(),sequence,kind,start,&provider).unwrap();let admission=ProviderAdmission{start_log:start,admitted_log:PersistedLogId{term:1,node_id:1,index:next},provider:provider.clone(),claim_id};
   updated(apply_command(&states,entries,next,control(&original_actor,RootBackupAction::ProviderAdmit{sequence,kind,start_log:start,provider_certificate_sha256:[5;32],provider_enrollment_revision:pr,claim_id})).await);next+=1;
   updated(apply_command(&states,entries,next,control(&original_actor,RootBackupAction::Acknowledge{sequence,kind,claim:admission,original:original.clone()})).await);next+=1;
   updated(apply_command(&states,entries,next,control(&original_actor,RootBackupAction::Confirm{sequence,kind,original:original.clone(),observed_sha256:original.content_sha256,retention:retention(original)})).await);next+=1;
  }
  let proof2=VerifiedBackupCoverage::verify(&manifest2,&route.cluster_incarnation,&route.group_id,m2.clone(),retention(&m2),&manifest2,d2.clone(),retention(&d2),content2.as_slice(),required,now,snapshot,32768,8).unwrap();
  updated(apply_command(&states,entries,next,control(&original_actor,RootBackupAction::Finish{sequence,manifest:manifest2.clone(),proof:proof2.clone()})).await);let complete_log=PersistedLogId{term:1,node_id:1,index:next};next+=1;
  let completed_facts=facts_completed(sm,place,now,member).await.unwrap();assert_eq!(completed_facts.completed.as_ref().unwrap().completed_at,complete_log);let parsed=SnapshotManifest::decode(&manifest2,snapshot).unwrap();
  let mut acks=Vec::with_capacity(states.len());
  for (state,p) in states.iter().zip(&places){
   let local_facts=facts_completed(state,p,now,member).await.unwrap();
   assert_eq!(local_facts.completed.as_ref().unwrap().completed_at,complete_log);
   let node=local_facts.group.replica_nodes.iter().find(|node|node.placement==*p).unwrap();
   let local=LocalRootRecoveryIdentity{process_incarnation:node.process_incarnation.clone(),certificate_sha256:node.peer_certificate_sha256};
   if p==place{assert_eq!(local.process_incarnation,root.local.process_incarnation);assert_eq!(local.certificate_sha256,root.local.certificate_sha256);}
   let provider=FixtureRecoveryProvider{facts:local_facts.clone(),placement:p.clone(),peer:peer.clone(),manifest:manifest2.clone(),content:content2.clone(),proof:proof2.clone(),known_objects:known_objects.to_vec(),observed_retention:None,permits:Arc::new(tokio::sync::Semaphore::new(1))};
   let verified=verify_root_backup_session(&local_facts,p,&peer,&proof2,&parsed,&manifest2,&provider,snapshot,&clock,deadline).unwrap();
   let final_facts=facts_completed(state,p,now,member).await.unwrap();
   let ack=finish_scope_recovery_ack(&local_facts,&final_facts,p,local,&proof2,verified,&clock,deadline).unwrap();
   assert_eq!(ack.ack.complete_grant_roster_count as usize,expected_count);acks.push(ack.ack);
  }
  (proof2,complete_log,acks,next,manifest2,content2)
 })}
 #[allow(clippy::too_many_arguments)]
 pub(crate) async fn qualify_floor_advance_fixture(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,member:MembershipLimits,snapshot:SnapshotLimits,root:&mut QualifiedRootFixture,now:InstantValue,required:InstantValue,retained:InstantValue,role_expiry:InstantValue,known_objects:&[(ImmutableObjectRef,Vec<u8>,CoverageRetention)])->VerifiedBackupCoverage{
  qualify_floor_advance_replicated(db,sm,place,&mut [],&mut Vec::new(),member,snapshot,root,now,required,retained,role_expiry,known_objects).await
 }
 #[allow(clippy::too_many_arguments)]
 #[inline(never)]
 pub(crate) fn qualify_floor_advance_replicated<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<MetaConfig>>,member:MembershipLimits,snapshot:SnapshotLimits,root:&'a mut QualifiedRootFixture,now:InstantValue,required:InstantValue,retained:InstantValue,role_expiry:InstantValue,known_objects:&'a [(ImmutableObjectRef,Vec<u8>,CoverageRetention)])->::std::pin::Pin<Box<dyn ::std::future::Future<Output=VerifiedBackupCoverage>+Send+'a>>{Box::pin(async move{

  use meta_protocol::{floor_advance::{FloorAdvanceAction,FloorAdvanceCommand,FloorAdvanceAttempt,GroupRecoveryPending,PriorRecoveryFloor,FloorAdvanceReleaseProof},group_recovery_floor::{GroupRecoveryFloor,group_recovery_floor_key},root_scope_model::scope_recovery_pending_key,snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,GrantIntent,GrantAction,GrantSnapshotInstallCommand,AdminOutcome}};
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let prior_raw=db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap();let old=GroupRecoveryFloor::decode(&prior_raw).unwrap();
  let mut next=sm.applied_state().await.unwrap().0.unwrap().index+1;let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();let places=std::iter::once(place.clone()).chain(copies.iter().map(|(p,_)|p.clone())).collect::<Vec<_>>();
  let cmd=TypedCommand::FloorAdvance(FloorAdvanceCommand::new(root.route.clone(),now,&root.actor,&FloorAdvanceAction::Begin{expected_prior:PriorRecoveryFloor::from_selected(&old,&prior_raw).unwrap()}).unwrap());
  assert!(matches!(apply_replicated(&states,entries,next,cmd).await,TypedResponse::ControlApplied{applied_revision} if applied_revision==next));next+=1;
  let raw=db.read(Family::State,&scope_recovery_pending_key(g).unwrap()).unwrap().unwrap();let GroupRecoveryPending::FloorAdvance(pending)=GroupRecoveryPending::decode(&raw).unwrap()else{panic!("actual maintenance pending missing")};let attempt=FloorAdvanceAttempt::from_pending(&pending).unwrap();
  for route in &root.active_scopes{
   let i=RoleIntent{route:route.clone(),issuer_credential:root.actor.credential_sha256,expected_role:None,deadline:role_expiry,action:RoleAction::IssueFloorAdvance{attempt:attempt.clone(),actor:root.actor.actor.clone(),expires_at:role_expiry}};
   let r=apply_replicated(&states,entries,next,TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(i,now,1).unwrap())).await;let TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=r else{panic!("actual pending maintenance role {r:?}")};next+=1;
   for target in &places{let i=GrantIntent{route:route.clone(),target:target.clone(),actor:root.actor.actor.clone(),credential:root.actor.credential_sha256,expected_role:record_sha256,expected_grant:None,deadline:role_expiry,action:GrantAction::IssueFloorAdvance{attempt:attempt.clone(),maximum_target:PersistedLogId{term:1,node_id:1,index:10_000},expires_at:role_expiry}};
   let r=apply_replicated(&states,entries,next,TypedCommand::SnapshotInstallGrant(GrantSnapshotInstallCommand::new(i,now,1).unwrap())).await;assert!(matches!(r,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{..},..}),"actual pending maintenance grant {r:?}");next+=1;}
  }
  assert_eq!(db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap(),prior_raw);
  drop(states);
  // The real multi-voter recovery workflow owns one bounded original deadline,
  // not the five-second ordinary read gate or a one-second fixture constant.
  // Preserve every selected wall bound of the original current root owner.
  let anchor_key=state_model::anchor_key(g,ROOT_DIRECTORY_SCOPE,meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID).unwrap();
  let(_,anchor)=state_model::AnchorState::decode(&db.read(Family::State,&anchor_key).unwrap().unwrap()).unwrap();
  assert_eq!(anchor.anchor.fencing_token,root.actor.actor.fencing_token);
  let deadline_at=meta_protocol::state_model::plus_millis(now,60_000).unwrap().min(anchor.anchor.expires_at).min(role_expiry).min(required);
  assert!(deadline_at>now);
  let (backup,completed_at,acks,next,manifest,content)=finish_group_backup_fixture(db,sm,place,copies,entries,member,snapshot,root,now,deadline_at,required,retained,root.active_scopes.len(),known_objects).await;
  let states=std::iter::once(&*sm).chain(copies.iter().map(|(_,s)|&**s)).collect::<Vec<_>>();let proof=FloorAdvanceReleaseProof{pending,completed_at,backup:backup.clone(),acks};let mut bad=proof.clone();bad.acks[0].complete_grant_roster_sha256=[99;32];let command=|p|TypedCommand::FloorAdvance(FloorAdvanceCommand::new(root.route.clone(),now,&root.actor,&FloorAdvanceAction::Release(p)).unwrap());
  assert!(matches!(apply_replicated(&states,entries,next,command(bad)).await,TypedResponse::RootRetentionRejected{..}));assert_eq!(db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap(),prior_raw);
  assert!(matches!(apply_replicated(&states,entries,next+1,command(proof)).await,TypedResponse::ControlApplied{applied_revision} if applied_revision==next+1));
  let new_floor=GroupRecoveryFloor::decode(&db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap()).unwrap();assert!(new_floor.advanced_from.is_some());assert_eq!(new_floor.floor(),backup.applied());assert!(new_floor.floor().index>old.floor().index);
  assert!(db.read(Family::State,&scope_recovery_pending_key(g).unwrap()).unwrap().is_none());
  let p=place.clone();let credential=root.actor.credential_sha256;let released=sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,credential,now,member)}).await.unwrap();
  assert_eq!(released.floor.as_ref(),Some(&new_floor));root.floor=new_floor;root.next_index=next+2;
  root.original_provider=FixtureRecoveryProvider{facts:released,placement:place.clone(),peer:root.peer.clone(),manifest,content,proof:backup.clone(),known_objects:known_objects.to_vec(),observed_retention:None,permits:Arc::new(tokio::sync::Semaphore::new(1))};drop(states);let applied=sm.applied_state().await.unwrap();let expected=sm.qualification_records().await.unwrap();for(_,copy)in copies.iter_mut(){assert_eq!(copy.applied_state().await.unwrap(),applied);assert_eq!(copy.qualification_records().await.unwrap(),expected);}backup
 })}
 #[tokio::test(flavor="multi_thread",worker_threads=2)]
 async fn actual_root_backup_three_physical_voters_and_exact_log_prefix(){
  use crate::{codec::MetaConfig,store_adapter::{CanonicalLogCodec,StoreAdapter,StoreLimits,StartupRelation}};
  use openraft::storage::{RaftLogStorage,IOFlushed};
  use openraft::type_config::TypeConfigExt;
  let guards=[fresh(),fresh(),fresh()];
  let place=|node_id|GroupPlacementIdentity{cluster_incarnation:b"actual-three-voter-root-qualification".to_vec(),group_id:b"root".to_vec(),node_id,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|4|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
  let batch=BatchLimits::new(512,4096,3*1024*1024,64*1024*1024).unwrap();
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership:member,supported_features:features};
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:4*1024*1024};
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:512,max_stream_bytes:16*1024*1024,max_key_bytes:2039,max_value_bytes:3*1024*1024};
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:4*1024*1024,artifact_files:16,artifact_bytes:64*1024*1024,max_inactive_records:1024,max_inactive_bytes:32*1024*1024,gc_records:16,gc_bytes:4*1024*1024,uniqueness_records:512,uniqueness_bytes:16*1024*1024};
  let permits=Arc::new(tokio::sync::Semaphore::new(4));
  let mut owners=Vec::new();
  for (i,guard) in guards.iter().enumerate(){let dir=GroupDirectory::new(&guard.0,std::ffi::OsStr::new("db")).unwrap();
   owners.push(StateMachine::create_new(&dir,&place(i as u64+1),batch,entry,apply,snapshot,runtime,permits.clone(),Arc::new(rustls::crypto::aws_lc_rs::default_provider())).await.unwrap());}
  let (db1,mut sm1)=owners.remove(0);let(db2,mut sm2)=owners.remove(0);let(db3,mut sm3)=owners.remove(0);
  let (mut root,mut entries)={let mut copies=[(place(2),&mut sm2),(place(3),&mut sm3)];
   qualify_initial_root_replicated(&db1,&mut sm1,&place(1),&mut copies,member,apply,snapshot).await};
  assert_eq!(root.next_index,29);assert_eq!(entries.len(),29);assert_eq!(root.floor.floor().index,8);
  use meta_protocol::{root_scope_model::{RootScopeSpec,RegistryProvisionPolicy},coordinator_model::CoordinatorRegistryBudget,receipt_archive_model::transfer::ArchiveNamespace,immutable_root_ref::ObjectProvider};
  let spec=RootScopeSpec{policy:RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget{max_lease_ms:60000,max_members:2,max_retired:4,max_credentials:6,max_bytes:65536,members:0,retired:0,credentials:0,bytes:0}),receipt_budget:ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0,reserved_count:0,reserved_bytes:0},archive_namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[19;32],key_prefix:"fixture/coordinator".into()},min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:1024*1024,max_leaf_bytes:8192};
  let previous_floor=root.floor.floor();
  {
   let mut copies=[(place(2),&mut sm2),(place(3),&mut sm3)];
   let pending=begin_scope_replicated(&db1,&mut sm1,&place(1),&mut copies,&mut entries,&mut root,spec,b"create-original-coordinator".to_vec()).await;
   let scope=finish_scope_replicated(&db1,&mut sm1,&place(1),&mut copies,&mut entries,member,snapshot,&mut root,pending).await;
   assert_eq!(scope.scope_id,meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE);
  }
  assert!(root.floor.floor().index>previous_floor.index);assert_eq!(root.next_index as usize,entries.len());
  let limits=StoreLimits{batch,max_entries:128,max_bytes:32*1024*1024,page_entries:8,page_bytes:4*1024*1024,recovery_timeout:std::time::Duration::from_secs(60)};
  for (db,state) in [(db1,sm1),(db2,sm2),(db3,sm3)]{
   let mut logs=StoreAdapter::<MetaConfig,_>::open(db,CanonicalLogCodec::new(entry),limits,permits.clone()).await.unwrap();
   let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();
   logs.append(entries.clone(),IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();
   let prior=entries.last().unwrap().log_id;
   logs.save_vote(&openraft::impls::Vote::new_committed(prior.leader_id.term,prior.leader_id.node_id)).await.unwrap();
   logs.save_committed(Some(prior)).await.unwrap();
   assert_eq!(logs.verify_startup_state(&state).await.unwrap(),StartupRelation::LocalConsistent);
  }
 }

 #[tokio::test]
 async fn actual_new_floor_reservation_rejects_short_current_owner_with_long_pending_grants(){
  let future=short_current_owner_proof();assert!(std::mem::size_of_val(&future)<=64);future.await
 }
 #[inline(never)]
 fn short_current_owner_proof()->::std::pin::Pin<Box<dyn ::std::future::Future<Output=()>+Send>>{Box::pin(async move{
  use meta_protocol::{floor_advance::{FloorAdvanceAction,FloorAdvanceCommand,FloorAdvanceAttempt,GroupRecoveryPending,PriorRecoveryFloor},group_recovery_floor::group_recovery_floor_key,root_scope_model::scope_recovery_pending_key,snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,GrantIntent,GrantAction,GrantSnapshotInstallCommand,AdminOutcome}};
  let temp=fresh();let dir=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
  let place=GroupPlacementIdentity{cluster_incarnation:b"root-new-floor-owner-window".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|4|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership:member,supported_features:features};
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:4*1024*1024};
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:512,max_stream_bytes:16*1024*1024,max_key_bytes:2039,max_value_bytes:3*1024*1024};
  // Same production selector bound for the exact two scopes signed by
  // this small controlled root fixture. The old32MiB batch cannot even
  // cover one original scoped grant; keep that lower bound explicit.
  let required=super::super::qualification_grant_batch_bytes(snapshot,512,4096,3*1024*1024,2,128*1024*1024).unwrap();
  let batch=BatchLimits::new(512,4096,3*1024*1024,required).unwrap();
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:4*1024*1024,artifact_files:16,artifact_bytes:64*1024*1024,max_inactive_records:1024,max_inactive_bytes:32*1024*1024,gc_records:16,gc_bytes:4*1024*1024,uniqueness_records:512,uniqueness_bytes:16*1024*1024};
  let crypto=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let permits=Arc::new(tokio::sync::Semaphore::new(2));
  let(db,mut sm)=StateMachine::create_new(&dir,&place,batch,entry,apply,snapshot,runtime,permits.clone(),crypto.clone()).await.unwrap();
  let(root,mut entries)=qualify_initial_root_replicated(&db,&mut sm,&place,&mut [],member,apply,snapshot).await;
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let prior=db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap();
  let mut next=root.next_index;let now=t(150);
  let cmd=TypedCommand::FloorAdvance(FloorAdvanceCommand::new(root.route.clone(),now,&root.actor,&FloorAdvanceAction::Begin{expected_prior:PriorRecoveryFloor::from_selected(&root.floor,&prior).unwrap()}).unwrap());
  assert!(matches!(apply_replicated(&[&sm],&mut entries,next,cmd).await,TypedResponse::ControlApplied{applied_revision} if applied_revision==next));next+=1;
  let pending_raw=db.read(Family::State,&scope_recovery_pending_key(g).unwrap()).unwrap().unwrap();
  let GroupRecoveryPending::FloorAdvance(pending)=GroupRecoveryPending::decode(&pending_raw).unwrap()else{panic!("actual maintenance pending missing")};
  let attempt=FloorAdvanceAttempt::from_pending(&pending).unwrap();
  let intent=RoleIntent{route:root.route.clone(),issuer_credential:root.actor.credential_sha256,expected_role:None,deadline:t(300),action:RoleAction::IssueFloorAdvance{attempt:attempt.clone(),actor:root.actor.actor.clone(),expires_at:t(300)}};
  let response=apply_replicated(&[&sm],&mut entries,next,TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(intent,now,1).unwrap())).await;
  let TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=response else{panic!("actual long pending role {response:?}")};next+=1;
  let grant=GrantIntent{route:root.route.clone(),target:place.clone(),actor:root.actor.actor.clone(),credential:root.actor.credential_sha256,expected_role:record_sha256,expected_grant:None,deadline:t(300),action:GrantAction::IssueFloorAdvance{attempt,maximum_target:PersistedLogId{term:1,node_id:1,index:10000},expires_at:t(300)}};
  assert!(matches!(apply_replicated(&[&sm],&mut entries,next,TypedCommand::SnapshotInstallGrant(GrantSnapshotInstallCommand::new(grant,now,1).unwrap())).await,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{..},..}));
  let selected=facts(&sm,&place,now,member).await.unwrap();assert_eq!(selected.expires_at,t(200));assert_eq!(selected.next_floor_authorization_until(),t(300));
  let backup_key=meta_protocol::receipt_archive_model::root_backup::root_backup_key(g).unwrap();
  let before=db.read(Family::State,&backup_key).unwrap().unwrap();
  let transfer_key=state_model::archive_transfer_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let transfer_before=db.read(Family::State,&transfer_key).unwrap().unwrap();
  let records=sm.qualification_records().await.unwrap();let membership=sm.applied_state().await.unwrap().1;let mut portable=sm.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(next)),membership,records).await.unwrap();
  let manifest=portable.snapshot.manifest().to_vec();let mut content=Vec::new();portable.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();
  let window=super::super::read_deadline::RecoveryMaintenanceWindow::new(std::time::Duration::from_secs(60)).unwrap();
  let requested=ReadDeadline::start_recovery(now,t(210),window.cap()).unwrap();assert!(window.require_next_authorization(selected.next_floor_authorization_until(),requested.absolute_deadline()).is_ok());
  assert_eq!(super::super::RootBackupPlan::new(selected.clone(),1,&manifest,sha(&content),snapshot,window,requested).err().unwrap().to_string(),"original current recovery owner cannot cover complete maintenance operation");
  let shorter=super::super::read_deadline::RecoveryMaintenanceWindow::new(std::time::Duration::from_secs(30)).unwrap();
  let deadline=ReadDeadline::start_recovery(now,t(180),shorter.cap()).unwrap();let plan=super::super::RootBackupPlan::new(selected,1,&manifest,sha(&content),snapshot,shorter,deadline).unwrap();
  assert!(plan.require_new_dispatch_deadline(shorter,deadline).is_ok());assert!(plan.require_new_dispatch_deadline(window,requested).is_err());
  assert_eq!(db.read(Family::State,&backup_key).unwrap().unwrap(),before);assert_eq!(db.read(Family::State,&transfer_key).unwrap().unwrap(),transfer_before);assert_eq!(db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap(),prior);
 })}
 #[tokio::test]
 async fn actual_source_pending_one_renew_reserved_and_unknown_never_replayed(){
  use crate::{store_adapter::{StoreAdapter,StoreLimits,CanonicalLogCodec,LogCodec},live_horizon::LiveHorizon,recovery_floor_guard::GroupRecoveryRuntime};
  use openraft::{storage::{RaftLogStorage,IOFlushed},type_config::{alias::EntryOf,TypeConfigExt}};
  use meta_protocol::root_recovery_anchor::{RootRecoveryAnchorIntent,RootRecoveryAnchorAction,RootRecoveryAnchorCommand};
  let temp=fresh();let dir=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
  let place=GroupPlacementIdentity{cluster_incarnation:b"source-pending-repair".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|4|8|32|64|128|meta_protocol::managed_format_model::MANAGED_SOURCE_FEATURES;
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:4*1024*1024+256,max_command_bytes:4*1024*1024,membership:member,supported_features:features};
  let batch=BatchLimits::new(4096,16384,entry.max_encoded_entry_bytes().unwrap(),128*1024*1024).unwrap();
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:meta_protocol::source_scope_policy::sql_roster_required_scan_bounds().unwrap().0,scan_bytes:8*1024*1024};
  // Use the exact complete signed source fixture envelope already
  // qualified by the real source/Coordinator/execution domain. The
  // previous16MiB group reservation was below the actual source policy
  // plus root's already reserved records/bytes, correctly Capacity.
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:8192,max_stream_bytes:super::super::execution_domain_native::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,max_key_bytes:16375,max_value_bytes:4*1024*1024};
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:8*1024*1024,artifact_files:32,artifact_bytes:256*1024*1024,max_inactive_records:16384,max_inactive_bytes:128*1024*1024,gc_records:16,gc_bytes:8*1024*1024,uniqueness_records:8192,uniqueness_bytes:usize::try_from(super::super::execution_domain_native::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES).unwrap()};
  let limits=StoreLimits{batch,max_entries:128,max_bytes:64*1024*1024,page_entries:16,page_bytes:8*1024*1024,recovery_timeout:std::time::Duration::from_secs(60)};
  let crypto=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let permits=Arc::new(tokio::sync::Semaphore::new(2));
  let(db,mut sm)=StateMachine::create_new(&dir,&place,batch,entry,apply,snapshot,runtime,permits.clone(),crypto.clone()).await.unwrap();
  let(mut root,mut entries)=Box::pin(qualify_initial_root_replicated(&db,&mut sm,&place,&mut [],member,apply,snapshot)).await;
  let spec=super::super::execution_domain_native::source_scope_fixture_spec();
  let meta_protocol::root_scope_model::RegistryProvisionPolicy::SecuritySourcePublication(policy)=&spec.policy else{panic!("source policy")};
  let min_remaining=u64::from(policy.initial_authority.pages)+4;
  let fixture_codec=CanonicalLogCodec::new(entry);
  let charged=entries.iter().map(|e|fixture_codec.log_key(e.log_id.index).len()+fixture_codec.encode_entry(e).unwrap().len()).sum::<usize>();
  assert!(entries.len()<=limits.max_entries&&charged<=limits.max_bytes,"actual original fixture append exceeds configured logical bound");
  let last=entries.last().unwrap().log_id;
  let mut store=StoreAdapter::<MetaConfig,_>::open(db.clone(),CanonicalLogCodec::new(entry),limits,permits.clone()).await.unwrap();
  let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();store.append(entries.clone(),IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();store.save_committed(Some(last)).await.unwrap();
  let pending=begin_scope_replicated_log_first(&db,&mut sm,&place,&mut [],&mut entries,&mut root,spec,b"source-pending".to_vec(),Some(&mut store)).await;
  assert_eq!(store.read_committed().await.unwrap(),Some(entries.last().unwrap().log_id));
  assert_eq!(sm.applied_state().await.unwrap().0,Some(entries.last().unwrap().log_id));
  let context=||GroupRecoveryRuntime{placement:place.clone(),clock:Arc::new(FixtureClock(t(5))),crypto:crypto.clone(),authority:root.qualification_archive_authority(),local:root.local.clone(),recovery_timeout:std::time::Duration::from_secs(60)};
  store.arm_live(&sm,LiveHorizon::new(10_000,100).unwrap(),context()).await.unwrap();
  let command=|op:&[u8]|TypedCommand::RootRecoveryAnchor(RootRecoveryAnchorCommand::from_intent(&RootRecoveryAnchorIntent{operation_id:op.to_vec(),administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:t(30),lease_millis:300_000,action:RootRecoveryAnchorAction::Renew{expected_token:root.actor.actor.fencing_token}},root.route.clone(),t(5),1,Some(root.evidence.clone())).unwrap());
  let original=command(b"source-renew");let other=command(b"other-renew");let reader=store.get_log_reader().await;
  let capacity=reader.root_control_capacity(&original,None).await.unwrap().unwrap();
  assert_eq!(capacity.fixture_source_import(),Some((min_remaining,true,Some("renew"))));capacity.require(entry.max_encoded_entry_bytes().unwrap(),true).unwrap();
  let index=root.next_index;let log=super::super::snapshot_admin_qualification::id(index);
  let actual=EntryOf::<MetaConfig>{log_id:log,payload:openraft::entry::EntryPayload::Normal(original.clone())};
  let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();store.append(vec![actual],IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();
  let denied=reader.root_control_capacity(&other,None).await.err().unwrap();assert!(denied.to_string().contains("unresolved retained outcome"),"{denied}");
  let response=apply_replicated(&[&sm],&mut Vec::new(),index,original.clone()).await;
  assert!(matches!(response,TypedResponse::RootRecoveryAnchor(_)));store.save_committed(Some(log)).await.unwrap();
  assert!(reader.root_control_capacity(&original,None).await.is_err());
  let denied=reader.root_control_capacity(&other,None).await.err().unwrap();assert!(denied.to_string().contains("already consumed"),"{denied}");
  assert_eq!(sm.applied_state().await.unwrap().0,Some(log));drop(reader);drop(store);drop(sm);drop(db);
  let db=GroupDb::open_existing(&dir,&super::super::physical_identity(&place).unwrap(),batch).unwrap();
  let mut sm=StateMachine::claim(db.clone(),batch,entry,apply,snapshot,runtime,permits.clone(),&place,crypto.clone()).await.unwrap();
  let mut store=StoreAdapter::<MetaConfig,_>::open(db,CanonicalLogCodec::new(entry),limits,permits).await.unwrap();
  store.arm_live(&sm,LiveHorizon::new(10_000,100).unwrap(),context()).await.unwrap();
  let reader=store.get_log_reader().await;assert!(reader.root_control_capacity(&original,None).await.is_err());
  let denied=reader.root_control_capacity(&other,None).await.err().unwrap();assert!(denied.to_string().contains("already consumed"),"{denied}");
  assert_eq!(sm.applied_state().await.unwrap().0,Some(log));
  assert!(pending.created.index<index);
 }
 #[tokio::test]
 async fn actual_prior_floor_cold_restart_near_expiry_preserves_original_horizon(){
  use crate::{store_adapter::{StoreAdapter,StoreLimits,CanonicalLogCodec,LogCodec},live_horizon::LiveHorizon,recovery_floor_guard::GroupRecoveryRuntime};
  use openraft::{storage::{RaftLogStorage,IOFlushed},type_config::TypeConfigExt};
  let temp=fresh();let dir=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
  let place=GroupPlacementIdentity{cluster_incarnation:b"root-floor-near-expiry".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|4|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership:member,supported_features:features};
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:4*1024*1024};
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:512,max_stream_bytes:16*1024*1024,max_key_bytes:2039,max_value_bytes:3*1024*1024};
  // Same production selector bound for the exact two scopes signed by
  // this small controlled root fixture. The old32MiB batch cannot even
  // cover one original scoped grant; keep that lower bound explicit.
  let required=super::super::qualification_grant_batch_bytes(snapshot,512,4096,3*1024*1024,2,128*1024*1024).unwrap();
  assert!(required>32*1024*1024);
  let batch=BatchLimits::new(512,4096,3*1024*1024,required).unwrap();
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:4*1024*1024,artifact_files:16,artifact_bytes:64*1024*1024,max_inactive_records:1024,max_inactive_bytes:32*1024*1024,gc_records:16,gc_bytes:4*1024*1024,uniqueness_records:512,uniqueness_bytes:16*1024*1024};
  let limits=StoreLimits{batch,max_entries:128,max_bytes:required/2,page_entries:8,page_bytes:3*1024*1024,recovery_timeout:std::time::Duration::from_secs(60)};
  let crypto=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let permits=Arc::new(tokio::sync::Semaphore::new(2));
  let(db,mut sm)=StateMachine::create_new(&dir,&place,batch,entry,apply,snapshot,runtime,permits.clone(),crypto.clone()).await.unwrap();
  let(root,entries)=Box::pin(qualify_initial_root_replicated(&db,&mut sm,&place,&mut [],member,apply,snapshot)).await;
  let fixture_codec=CanonicalLogCodec::new(entry);
  let charged=entries.iter().map(|e|fixture_codec.log_key(e.log_id.index).len()+fixture_codec.encode_entry(e).unwrap().len()).sum::<usize>();
  assert!(entries.len()<=limits.max_entries&&charged<=limits.max_bytes,"actual original fixture append exceeds configured logical bound");
  let last=entries.last().unwrap().log_id;let mut store=StoreAdapter::<MetaConfig,_>::open(db.clone(),CanonicalLogCodec::new(entry),limits,permits.clone()).await.unwrap();
  let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();store.append(entries,IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();store.save_committed(Some(last)).await.unwrap();
  let p=place.clone();let near=sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(170),member)}).await.unwrap();
  assert_eq!(near.required_horizon,root.floor.minimum_retained_through());assert_eq!(near.expires_at,root.floor.effective_deadline());
  // Actual persisted qualified floor approaches its finite original
  // WORM/authorization boundary. The complete configured future window
  // is due without invalidating the still-readable historical cut.
  let maintenance=super::super::read_deadline::RecoveryMaintenanceWindow::new(std::time::Duration::from_secs(120)).unwrap();
  assert!(maintenance.requires_refresh(t(170),root.floor.retained_through,root.floor.authorization_valid_through,root.floor.invalidated_at.is_some()).unwrap());
  let evidence=sm.current_read_core().run(|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;let applied=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("actual selected root renewal applied absent"))?;super::super::floor_maintenance_read::selected_renewal_evidence(inner,&view,&selected,applied)}).await.unwrap();
  assert_eq!(evidence,root.evidence);
  let p=place.clone();assert!(sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(200),member)}).await.is_err());
  // The controlled Ready fixture really installed its original log2
  // selection. A later qualified floor is not yet locally selected.
  let prior=sm.get_current_snapshot().await.unwrap().unwrap();
  assert_eq!(prior.meta.last_log_id,Some(super::super::snapshot_admin_qualification::id(2)));
  let prior_manifest=prior.snapshot.manifest().to_vec();assert_ne!(prior_manifest,root.original_provider.manifest);
  assert_eq!(db.read(Family::HardState,meta_protocol::state_model::SNAPSHOT_SELECTION_KEY).unwrap().unwrap(),prior_manifest);
  drop(prior);drop(store);drop(sm);drop(db);
  // Reopen the identical physical group before claiming its sole artifact
  // owner. A dropped artifact owner does not reset a live GroupDb latch.
  let db=GroupDb::open_existing(&dir,&super::super::physical_identity(&place).unwrap(),batch).unwrap();
  assert_eq!(db.read(Family::HardState,meta_protocol::state_model::SNAPSHOT_SELECTION_KEY).unwrap().unwrap(),prior_manifest);
  // Exact local artifact loss: keep the selected Ready artifact protected,
  // collect only the unselected later floor artifact, never its selector.
  let artifacts=meta_storage::ArtifactStore::open(&db,runtime.artifact_files,runtime.artifact_bytes).unwrap();
  artifacts.collect_unselected(&[prior_manifest.as_slice()],runtime.gc_records).unwrap();
  assert!(artifacts.open_selected(prior_manifest.clone(),snapshot.max_stream_bytes,|_,_|Ok(())).is_ok());
  assert_eq!(artifacts.open_selected(root.original_provider.manifest.clone(),snapshot.max_stream_bytes,|_,_|Ok(())).err().unwrap().kind(),io::ErrorKind::NotFound);drop(artifacts);drop(db);
  let mut provider=root.original_provider.clone();provider.facts=near.clone();
  // Exact same selected floor original provider reports lower protection.
  // Actual hydration must fail without publishing any candidate.
  let mut lowered=provider.clone();lowered.observed_retention=Some(t(199));
  let mut db=GroupDb::open_existing(&dir,&super::super::physical_identity(&place).unwrap(),batch).unwrap();
  let mut sm=StateMachine::claim(db.clone(),batch,entry,apply,snapshot,runtime,permits.clone(),&place,crypto.clone()).await.unwrap();
  let mut store=StoreAdapter::<MetaConfig,_>::open(db.clone(),CanonicalLogCodec::new(entry),limits,permits.clone()).await.unwrap();
  let context=|provider:FixtureRecoveryProvider|GroupRecoveryRuntime{placement:place.clone(),clock:Arc::new(FixtureClock(t(170))),crypto:crypto.clone(),authority:Arc::new(provider),local:root.local.clone(),recovery_timeout:std::time::Duration::from_secs(60)};
  store.arm_live(&sm,LiveHorizon::new(10_000,100).unwrap(),context(lowered)).await.unwrap();
  let deadline=ReadDeadline::start_recovery(t(170),t(180),std::time::Duration::from_secs(60)).unwrap();
  let plan=sm.plan_floor_hydration(deadline).await.unwrap().unwrap();assert!(plan.execute().await.is_err());
  let unchanged=sm.get_current_snapshot().await.unwrap().unwrap();assert_eq!(unchanged.meta.last_log_id,Some(super::super::snapshot_admin_qualification::id(2)));assert_eq!(unchanged.snapshot.manifest(),prior_manifest.as_slice());
  assert_eq!(db.read(Family::HardState,meta_protocol::state_model::SNAPSHOT_SELECTION_KEY).unwrap().unwrap(),prior_manifest);drop(unchanged);drop(store);drop(sm);drop(db);
  db=GroupDb::open_existing(&dir,&super::super::physical_identity(&place).unwrap(),batch).unwrap();
  let mut sm=StateMachine::claim(db.clone(),batch,entry,apply,snapshot,runtime,permits.clone(),&place,crypto.clone()).await.unwrap();
  let mut store=StoreAdapter::<MetaConfig,_>::open(db.clone(),CanonicalLogCodec::new(entry),limits,permits).await.unwrap();store.arm_live(&sm,LiveHorizon::new(10_000,100).unwrap(),context(provider)).await.unwrap();
  let plan=sm.plan_floor_hydration(ReadDeadline::start_recovery(t(170),t(180),std::time::Duration::from_secs(60)).unwrap()).await.unwrap().unwrap();let prepared=plan.execute().await.unwrap();sm.publish_floor_hydration(prepared).await.unwrap();
  assert_eq!(sm.applied_state().await.unwrap().0,Some(last));assert_eq!(sm.get_current_snapshot().await.unwrap().unwrap().meta.last_log_id,Some(crate::codec::log_to_library(root.floor.floor())));
  let historical=store.get_log_state().await.unwrap();assert!(store.purge(crate::codec::log_to_library(root.floor.floor())).await.is_err());let unchanged=store.get_log_state().await.unwrap();assert_eq!(unchanged.last_purged_log_id,historical.last_purged_log_id);assert_eq!(unchanged.last_log_id,historical.last_log_id);
 }
 #[tokio::test]
 async fn actual_invalidated_recovery_floor_reopens_prior_purged_prefix_without_new_purge(){
  use crate::{store_adapter::{StoreAdapter,StoreLimits,CanonicalLogCodec,LogCodec},live_horizon::LiveHorizon,recovery_floor_guard::GroupRecoveryRuntime};
  use openraft::{storage::{RaftLogStorage,IOFlushed},type_config::{alias::LogIdOf,TypeConfigExt}};
  use meta_protocol::{snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,AdminOutcome},group_recovery_floor::{GroupRecoveryFloor,group_recovery_floor_key}};
  let temp=fresh();let dir=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
  let place=GroupPlacementIdentity{cluster_incarnation:b"root-recovery-restart".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|4|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership:member,supported_features:features};
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:4*1024*1024};
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:512,max_stream_bytes:16*1024*1024,max_key_bytes:2039,max_value_bytes:3*1024*1024};
  // Same production selector bound for the exact two scopes signed by
  // this small controlled root fixture. The old32MiB batch cannot even
  // cover one original scoped grant; keep that lower bound explicit.
  let required=super::super::qualification_grant_batch_bytes(snapshot,512,4096,3*1024*1024,2,128*1024*1024).unwrap();
  assert!(required>32*1024*1024);
  let batch=BatchLimits::new(512,4096,3*1024*1024,required).unwrap();
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:4*1024*1024,artifact_files:16,artifact_bytes:64*1024*1024,max_inactive_records:1024,max_inactive_bytes:32*1024*1024,gc_records:16,gc_bytes:4*1024*1024,uniqueness_records:512,uniqueness_bytes:16*1024*1024};
  let limits=StoreLimits{batch,max_entries:128,max_bytes:required/2,page_entries:2,page_bytes:3*1024*1024,recovery_timeout:std::time::Duration::from_secs(60)};
  let crypto=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let permits=Arc::new(tokio::sync::Semaphore::new(2));
  let(db,mut sm)=StateMachine::create_new(&dir,&place,batch,entry,apply,snapshot,runtime,permits.clone(),crypto.clone()).await.unwrap();
  let(root,entries)=qualify_initial_root_replicated(&db,&mut sm,&place,&mut [],member,apply,snapshot).await;
  let fixture_codec=CanonicalLogCodec::new(entry);
  let charged=entries.iter().map(|e|fixture_codec.log_key(e.log_id.index).len()+fixture_codec.encode_entry(e).unwrap().len()).sum::<usize>();
  assert!(entries.len()<=limits.max_entries&&charged<=limits.max_bytes,"actual original fixture append exceeds configured logical bound");
  let mut store=StoreAdapter::<MetaConfig,_>::open(db.clone(),CanonicalLogCodec::new(entry),limits,permits.clone()).await.unwrap();
  let last=entries.last().unwrap().log_id;let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();store.append(entries.clone(),IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();store.save_committed(Some(last)).await.unwrap();
  let authority:Arc<dyn SnapshotArchiveAuthority>=Arc::new(root.original_provider.clone());
  let context=|time|GroupRecoveryRuntime{placement:place.clone(),clock:Arc::new(FixtureClock(time)),crypto:crypto.clone(),authority:authority.clone(),local:root.local.clone(),recovery_timeout:std::time::Duration::from_secs(60)};
  store.arm_live(&sm,LiveHorizon::new(10_000,100).unwrap(),context(t(4))).await.unwrap();
  let first:LogIdOf<MetaConfig>=entries.iter().find(|e|e.log_id.index==4).unwrap().log_id;
  let next:LogIdOf<MetaConfig>=entries.iter().find(|e|e.log_id.index==5).unwrap().log_id;
  assert!(crate::codec::log_from_library(&next).at_or_before(root.floor.floor()));
  // Real hydration of the exact original immutable fixture bytes via
  // the ordinary production selection owner; never a synthetic selector.
  let plan=sm.plan_floor_hydration(ReadDeadline::start_recovery(t(4),t(20),std::time::Duration::from_secs(60)).unwrap()).await.unwrap().unwrap();
  let prepared=plan.execute().await.unwrap();sm.publish_floor_hydration(prepared).await.unwrap();
  let mut outgoing=sm.get_current_snapshot().await.unwrap().unwrap().snapshot.prepare_transfer(snapshot.max_stream_bytes,16).unwrap();
  assert_eq!(outgoing.next_chunk().unwrap().unwrap().0,0);
  store.purge(first).await.unwrap();
  let command=TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(RoleIntent{route:root.route.clone(),issuer_credential:[7;32],expected_role:Some(root.actor.scoped_role_sha256),deadline:t(90),action:RoleAction::Revoke},t(5),1).unwrap());
  let revoke_id=super::super::snapshot_admin_qualification::id(root.next_index);let revoke=openraft::type_config::alias::EntryOf::<MetaConfig>{log_id:revoke_id,payload:openraft::entry::EntryPayload::Normal(command.clone())};
  let(tx,rx)=MetaConfig::oneshot::<io::Result<()>>();store.append(vec![revoke],IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();store.save_committed(Some(revoke_id)).await.unwrap();
  let response=apply_replicated(&[&sm],&mut Vec::new(),root.next_index,command).await;
  assert!(matches!(response,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{..},..}));
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let floor=GroupRecoveryFloor::decode(&db.read(Family::State,&group_recovery_floor_key(g).unwrap()).unwrap().unwrap()).unwrap();assert_eq!(floor.invalidated_at,Some(crate::codec::log_from_library(&revoke_id)));
  assert!(store.purge(next).await.is_err());
  assert!(outgoing.next_chunk().is_err());drop(outgoing);
  drop(store);drop(sm);drop(db);
  let db=GroupDb::open_existing(&dir,&super::super::physical_identity(&place).unwrap(),batch).unwrap();
  let mut sm=StateMachine::claim(db.clone(),batch,entry,apply,snapshot,runtime,permits.clone(),&place,crypto.clone()).await.unwrap();
  let mut store=StoreAdapter::<MetaConfig,_>::open(db,CanonicalLogCodec::new(entry),limits,permits).await.unwrap();
  store.arm_live(&sm,LiveHorizon::new(10_000,100).unwrap(),context(t(201))).await.unwrap();
  assert_eq!(store.get_log_state().await.unwrap().last_purged_log_id,Some(first));
  assert_eq!(sm.applied_state().await.unwrap().0,Some(revoke_id));
  assert!(store.purge(next).await.is_err());assert!(sm.try_create_snapshot_builder(false).await.is_none());
  let historical=sm.get_current_snapshot().await.unwrap().unwrap();assert!(historical.snapshot.prepare_transfer(snapshot.max_stream_bytes,16).is_err());
 }
 #[tokio::test]
 async fn actual_root_backup_selected_original_role_grants_and_one_shot_stage(){
  // Controlled Ready domain fixture only. The separate signed fresh node
  // Genesis/Ready/real provider qualification is not replaced by this test.
  let temp=fresh();let dir=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
  let place=GroupPlacementIdentity{cluster_incarnation:b"root-recovery-fixture".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|4|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership:member,supported_features:features};
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:4*1024*1024};
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:512,max_stream_bytes:16*1024*1024,max_key_bytes:2039,max_value_bytes:3*1024*1024};
  // Same production selector bound for the exact two scopes signed by
  // this small controlled root fixture. The old32MiB batch cannot even
  // cover one original scoped grant; keep that lower bound explicit.
  let required=super::super::qualification_grant_batch_bytes(snapshot,512,4096,3*1024*1024,2,128*1024*1024).unwrap();
  assert!(required>32*1024*1024);
  let batch=BatchLimits::new(512,4096,3*1024*1024,required).unwrap();
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:4*1024*1024,artifact_files:16,artifact_bytes:64*1024*1024,max_inactive_records:1024,max_inactive_bytes:32*1024*1024,gc_records:16,gc_bytes:4*1024*1024,uniqueness_records:512,uniqueness_bytes:16*1024*1024};
  let(db,mut sm)=StateMachine::create_new(&dir,&place,batch,entry,apply,snapshot,runtime,Arc::new(tokio::sync::Semaphore::new(2)),Arc::new(rustls::crypto::aws_lc_rs::default_provider())).await.unwrap();
  let mut root=qualify_initial_root(&db,&mut sm,&place,member,apply,snapshot).await;
  use meta_protocol::{root_scope_model::{RootScopeSpec,RegistryProvisionPolicy},coordinator_model::CoordinatorRegistryBudget,receipt_archive_model::transfer::ArchiveNamespace,immutable_root_ref::ObjectProvider};
  let spec=RootScopeSpec{policy:RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget{max_lease_ms:60000,max_members:2,max_retired:4,max_credentials:6,max_bytes:65536,members:0,retired:0,credentials:0,bytes:0}),receipt_budget:ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0,reserved_count:0,reserved_bytes:0},archive_namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[19;32],key_prefix:"fixture/coordinator".into()},min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:1024*1024,max_leaf_bytes:8192};
  let pending=begin_scope(&db,&mut sm,&place,&mut root,spec,b"create-original-coordinator".to_vec()).await;
  let scope=finish_scope(&db,&mut sm,&place,member,snapshot,&mut root,pending).await;
  assert_eq!(scope.scope_id,meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE);
  // The fixture has a genuine root recovery anchor allocated by the same
  // global original token command. A canonical checksummed altered snapshot
  // with a matching reverse row but token beyond the selected counter must
  // never publish or advance applied state.
  let before=sm.applied_state().await.unwrap();let original=sm.qualification_records().await.unwrap();let mut forged=original.clone();
  let execution=meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID;
  let anchor_key=state_model::authoritative_anchor_key(1,execution).unwrap();
  let row=forged.iter_mut().find(|(family,key,_)|*family==SnapshotFamily::State&&key.as_slice()==&anchor_key[9..]).unwrap();
  let(revision,mut anchor)=AnchorState::decode(&row.2).unwrap();anchor.anchor.fencing_token=anchor.anchor.fencing_token.checked_add(1).unwrap();
  row.2=anchor.encode(revision).unwrap();
  let index_key=state_model::authoritative_owner_index_key(1,&anchor.anchor.owner_id,&anchor.anchor.owner_incarnation,execution).unwrap();
  let reverse=forged.iter_mut().find(|(family,key,_)|*family==SnapshotFamily::Auxiliary&&key.as_slice()==&index_key[9..]).unwrap();
  reverse.2=state_model::OwnerIndex{token:anchor.anchor.fencing_token,version:anchor.version}.encode(revision).unwrap();
  let next=super::super::snapshot_admin_qualification::id(before.0.unwrap().index+1);
  let denied=match sm.fixture_snapshot(Some(next),before.1.clone(),forged).await{
   Ok(s)=>sm.install_snapshot(&s.meta,s.snapshot).await.unwrap_err(),Err(e)=>e,
  };
  assert!(denied.to_string().contains("snapshot execution fencing token exceeds sole selected global highwater"),"{denied}");
  assert_eq!(sm.applied_state().await.unwrap(),before);assert_eq!(sm.qualification_records().await.unwrap(),original);
  drop(sm);drop(db);
 }
}
