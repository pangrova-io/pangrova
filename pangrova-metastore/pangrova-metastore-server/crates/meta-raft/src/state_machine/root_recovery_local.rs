//! Actual root-only initial recovery acknowledgement. The authenticated peer
//! requests evidence of this original voter's LOCAL applied grant, not a
//! linearizable read of a remote leader or permission to publish a snapshot.
//! Provider I/O occurs outside the serialized state gate; every selected
//! authority fact is independently rechecked afterward.
use super::{StateMachine,SnapshotArchiveAuthority,SnapshotArchiveSession,SnapshotGrantIdentity,apply_core::{Inner,Selected},current_anchor_read::TrustedReadClock,read_deadline::ReadDeadline};
use crate::{codec::{MetaConfig,log_from_library},peer::{VerifiedPeer,PeerRole}};
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},state_model::{self,AnchorState,GroupPlacementIdentity,RelativeValue},storage_model::{PersistedLogId,MembershipLimits,CodecError},root_directory_model::{self,ROOT_DIRECTORY_SCOPE,DirectoryBudget,GroupDescriptor},root_genesis::{self,RootGenesisCommitment,RootGenesisHistory,RootGenesisRecoveryAck},snapshot_admin_role::{self,SnapshotArchiveAdminRole},snapshot_install_grant::SnapshotInstallGrant,snapshot_model::{SnapshotLimits,SnapshotManifest,SnapshotFamily,read_snapshot},receipt_archive_model::{ArchiveRoot,transfer::ArchiveActor,retention::ArchiveRetentionPolicy,backup_proof::VerifiedBackupCoverage,index_pages::coverage::OriginalCoverageReader,snapshot_proof::{self,SnapshotArchiveBudget}},immutable_root_ref::ImmutableObjectRef};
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
 fn open_exact_backup(&mut self,object:&ImmutableObjectRef,max_total_read_bytes:u64,deadline:ReadDeadline)->io::Result<Box<dyn RootRecoveryBackupReader>>;
}
/// Actual local host TLS identity; only the service supplies verified own
/// certificate digest/process, never a peer-controlled request field.
#[derive(Clone,Debug)]
pub struct LocalRootRecoveryIdentity{pub process_incarnation:Vec<u8>,pub certificate_sha256:[u8;32]}
#[derive(Clone,Debug,Eq,PartialEq)]
struct GrantFact{identity:SnapshotGrantIdentity,issued:PersistedLogId,changed:PersistedLogId,target:GroupPlacementIdentity}
#[derive(Clone,Debug)]
pub(super) struct RootCaptureFacts{
 pub(super) route:MetaScopeRoute,pub(super) actor:ArchiveActor,pub(super) role_sha256:[u8;32],
 pub(super) applied:PersistedLogId,pub(super) expires_at:InstantValue,pub(super) observed_at:InstantValue,
 pub(super) ready_at:PersistedLogId,history_sha:[u8;32],pub(super) group:GroupDescriptor,root:ArchiveRoot,pub(super) credential:[u8;32],pub(super) completed:Option<meta_protocol::receipt_archive_model::root_backup::CompletedRootBackup>,
 scope_grants:Vec<GrantFact>,max_receipt:usize,max_anchors:usize,pub(super) required_horizon:InstantValue,
 pub(super) archive_root_sha256:[u8;32],pub(super) policy_sha256:[u8;32],max_archive_object:u64,max_leaf:usize,
 pub(super) floor:Option<meta_protocol::group_recovery_floor::GroupRecoveryFloor>,
 pub(super) transfer:meta_protocol::receipt_archive_model::transfer::ArchiveTransferState,pub(super) backup:meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer,
}
impl RootCaptureFacts{
 pub(super) fn same_authority(&self,next:&Self)->bool{
  self.route==next.route&&self.actor==next.actor&&self.role_sha256==next.role_sha256&&self.credential==next.credential&&self.ready_at==next.ready_at&&self.history_sha==next.history_sha&&self.group==next.group&&self.root==next.root&&self.archive_root_sha256==next.archive_root_sha256&&self.policy_sha256==next.policy_sha256&&self.max_archive_object==next.max_archive_object&&self.max_leaf==next.max_leaf&&self.max_receipt==next.max_receipt&&self.max_anchors==next.max_anchors&&self.completed==next.completed&&self.transfer==next.transfer&&self.backup==next.backup&&self.floor==next.floor&&self.scope_grants==next.scope_grants&&self.applied.at_or_before(next.applied)&&self.observed_at<=next.observed_at
 }
 pub(super) fn archive_limits(&self)->meta_protocol::receipt_archive_model::ArchiveLimits{meta_protocol::receipt_archive_model::ArchiveLimits{max_object_bytes:self.max_archive_object,max_receipt_payload:self.max_receipt,max_roster_anchors:self.max_anchors,max_leaf_bytes:self.max_leaf}}
 pub(super) fn local_grant_identity(&self,placement:&GroupPlacementIdentity)->io::Result<SnapshotGrantIdentity>{Ok(self.grant(placement)?.identity.clone())}
 pub(super) fn can_continue_original_capture(&self,attempt:&meta_protocol::receipt_archive_model::root_backup::RootBackupAttempt)->bool{
  let authority=meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor:self.actor.clone(),credential_sha256:self.credential,scoped_role_sha256:self.role_sha256};
  attempt.holder==authority&&self.scope_grants.iter().all(|g|g.issued.at_or_before(attempt.capture.applied)&&g.changed.at_or_before(attempt.capture.applied))&&
    self.required_horizon<=attempt.capture.required_through
 }
 fn grant(&self,placement:&GroupPlacementIdentity)->io::Result<&GrantFact>{self.scope_grants.iter().find(|v|&v.target==placement).ok_or_else(||err("local original recovery grant not present"))}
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
/// Current selected recovery actor may claim/verify a frozen known ACK
/// after the original capture grants expired or were rebound. This grants
/// no new START, old snapshot installation or release of that capture.
pub(super) fn read_known_ack_recovery_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,
 membership_limits:MembershipLimits,target:PersistedLogId,sequence:u64)->io::Result<RootCaptureFacts>{
 read_root_authority(inner,view,selected,placement,credential,now,membership_limits,Some(target),Some(sequence),false,true)
}
fn read_root_authority(inner:&Inner,view:&ReadView<'_>,selected:&Selected,placement:&GroupPlacementIdentity,credential:[u8;32],now:InstantValue,membership_limits:MembershipLimits,target:Option<PersistedLogId>,expected_sequence:Option<u64>,released_floor:bool,known_ack_recovery:bool)->io::Result<RootCaptureFacts>{
 inner.db.require_identity(&super::physical_identity(placement)?).map_err(err)?;
 let actual=inner.entry_limits.membership;
 if (membership_limits.max_configs,membership_limits.max_voters_per_config,membership_limits.max_nodes,membership_limits.max_endpoint_bytes,membership_limits.max_payload_bytes)!=(actual.max_configs,actual.max_voters_per_config,actual.max_nodes,actual.max_endpoint_bytes,actual.max_payload_bytes){return Err(err("root recovery membership bounds differ from actual owner"))}
 let applied=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("root recovery has no local applied state"))?;
 let target=target.unwrap_or(applied);
 let marker=RootGenesisCommitment::decode(&need(view,Family::HardState,root_genesis::ROOT_GENESIS_KEY)?).map_err(err)?;
 let ready=marker.ready.as_ref().ok_or_else(||err("root Ready not applied locally"))?;
 if marker.retention_released.is_some()!=released_floor||!ready.ready_at.at_or_before(applied)||!ready.ready_at.at_or_before(target){return Err(err("root recovery not in original Ready/unreleased stage"))}
 let history_raw=need(view,Family::State,&root_genesis::root_genesis_history_key(selected.generation).map_err(err)?)?;
 let history=RootGenesisHistory::decode(&history_raw).map_err(err)?;history.require_applied(applied).map_err(err)?;
 if history.marker!=marker{return Err(err("root recovery local marker/history differ"))}
 let original=root_genesis::RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
 let scope=ROOT_DIRECTORY_SCOPE;
 let (r,route,_)=state_model::decode_route(&need(view,Family::State,&state_model::route_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 if route.scope_id!=scope||route.group_id!=placement.group_id||route.cluster_incarnation!=placement.cluster_incarnation{return Err(err("root recovery local route mismatch"))}
 let (r,clock_floor)=state_model::decode_clock(&need(view,Family::State,&state_model::clock_key(selected.generation,scope).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 let (r,budget)=DirectoryBudget::decode(&need(view,Family::State,&root_directory_model::directory_budget_key(selected.generation).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 if !released_floor&&(budget.scopes!=1||budget.groups!=1||budget.transfers!=0){return Err(err("initial root recovery must contain sole original root scope and roster"))}
 let role_raw=need(view,Family::State,&snapshot_admin_role::role_key(selected.generation,scope).map_err(err)?)?;
 let role=SnapshotArchiveAdminRole::decode(&role_raw).map_err(err)?;
 let (r,anchor)=AnchorState::decode(&need(view,Family::State,&state_model::anchor_key(selected.generation,scope,&role.actor.execution_id).map_err(err)?)?).map_err(err)?;prior(r,applied)?;
 let mut preimages=meta_state_machine::AdminPreimages::default();
 let Some((role,role_sha256,facts))=meta_state_machine::require_current_admin(view,selected.generation,&route,&role.actor,&anchor,credential,snapshot_admin_role::INSTALL|snapshot_admin_role::RETENTION,applied,membership_limits,clock_floor,now,&mut preimages)?else{return Err(err("original root recovery current local role unavailable"))};
 if (!released_floor&&facts.group!=original.group)||facts.group.require_current_membership(&crate::codec::stored_from_library(&selected.applied.1),applied).is_err()||facts.root.stable_scope_id!=scope||!facts.root.permits_ordinary(&route).map_err(err)?{return Err(err("initial root recovery membership or route changed before release"))}
 let mut expires_at=role.expires_at.min(anchor.anchor.expires_at);
 let mut scope_grants=Vec::new();
 let authority=meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor:role.actor.clone(),credential_sha256:credential,scoped_role_sha256:role_sha256};
 let mut grant_rows=Vec::new();
 let grants_ok=if released_floor||known_ack_recovery{meta_state_machine::require_floor_read_grants(view,selected.generation,applied,&route,now,clock_floor,&authority,&anchor,&role,&facts,ready.ready_at,&mut grant_rows)?}else{meta_state_machine::require_capture_grants(view,selected.generation,applied,&route,now,clock_floor,&authority,&anchor,&role,&facts,ready.ready_at,target,&mut grant_rows)?};
 if !grants_ok{return Err(err("root recovery exact current all-voter grant unavailable"))}
 for ((_,raw),member) in grant_rows.into_iter().zip(facts.group.replica_nodes.iter().filter(|n|n.voter)){
  let grant=SnapshotInstallGrant::decode(&raw).map_err(err)?;
  expires_at=expires_at.min(grant.expires_at);
  scope_grants.push(GrantFact{identity:SnapshotGrantIdentity{route:route.clone(),actor:role.actor.clone(),credential_sha256:credential,revision:grant.last_change_log.index,sha256:sha(&raw)},issued:grant.issued_log,changed:grant.last_change_log,target:member.placement.clone()});
 }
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
 if backup.completed.as_ref().is_some_and(|b|!b.completed_at.at_or_before(applied)){return Err(err("original root backup completion not durable"))}
 if !released_floor{match (expected_sequence,backup.attempt.as_ref()){
  (None,None)=>(),
  (Some(sequence),Some(attempt)) if attempt.sequence==sequence&&attempt.capture.applied==target&&(attempt.holder==authority||known_ack_recovery&&attempt.holder.actor.execution_id==authority.actor.execution_id&&attempt.holder.actor.fencing_token<authority.actor.fencing_token)=>(),
  _=>return Err(err("original root backup attempt is not exact current holder/capture")),
 }}
 let completed=backup.completed.clone();
 let required_horizon=policy.required_archive_horizon(now).map_err(err)?;
 let floor=if released_floor{
  let release=marker.retention_released.as_ref().ok_or_else(||err("root retention release absent"))?;
  let floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&need(view,Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(selected.generation).map_err(err)?)?).map_err(err)?;
  floor.require_applied(applied).map_err(err)?;
  let original_proof=root_genesis::RootGenesisRetentionProof::decode(history.canonical_release.as_deref().ok_or_else(||err("root original release proof absent"))?).map_err(err)?;
  if floor.recorded_at!=release.released_at||floor.proof_sha256!=release.proof_sha256||floor.backup!=original_proof.backup||floor.membership!=original.group.membership_log_id||floor.cluster_incarnation!=route.cluster_incarnation||floor.group_id!=route.group_id||floor.backup.minimum_retained_through()<required_horizon{return Err(err("exact released original recoverable floor absent or below current retention horizon"))}
  Some(floor)
 }else{None};
 Ok(RootCaptureFacts{route,actor:role.actor,role_sha256,applied,expires_at,observed_at:now,ready_at:ready.ready_at,history_sha:sha(&history_raw),group:facts.group,root,credential,completed,scope_grants,max_receipt:budget.max_receipt_payload as usize,max_anchors:budget.max_roster_anchors as usize,required_horizon,archive_root_sha256,policy_sha256,max_archive_object:limits.max_object_bytes,max_leaf:limits.max_leaf_bytes,floor,transfer,backup})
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
   let role=SnapshotArchiveAdminRole::decode(&need(&view,Family::State,&snapshot_admin_role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;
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
 pub route:MetaScopeRoute,pub root:ArchiveRoot,pub grant:SnapshotGrantIdentity,pub proof:VerifiedBackupCoverage,
 pub expires_at:InstantValue,pub required_horizon:InstantValue,pub max_archive_object:u64,
}
pub(crate) async fn root_backup_session_cut(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,
 local:LocalRootRecoveryIdentity,peer:Option<VerifiedPeer>,expected_manifest:[u8;32],released_floor:bool,
 limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<RootBackupSessionFacts>{
 let first=require_clock(clock.as_ref(),deadline,None)?;
 tokio::time::timeout_at(deadline.end,raft.with_state_machine(move|sm|Box::pin(async move{
  sm.current_read_core().run(move|inner|{
   let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   let role=SnapshotArchiveAdminRole::decode(&need(&view,Family::State,&snapshot_admin_role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;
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
   if proof.original_refs().0.content_sha256!=expected_manifest||f.root.count!=0{return Err(err("current original backup manifest / root-only closure differs"))}
   inner.db.check_healthy().map_err(err)?;
   Ok(RootBackupSessionFacts{route:f.route.clone(),root:f.root.clone(),grant:f.local_grant_identity(&placement)?,proof,expires_at:f.expires_at,
     required_horizon:f.required_horizon,max_archive_object:f.max_archive_object})
  }).await
 }))).await.map_err(err)?.map_err(err)?
}

/// Provider read counting independent of the provider's own version, deadline
/// and range enforcement; never allocate declared payload length in RAM.
struct BoundedReader{inner:Box<dyn RootRecoveryBackupReader>,size:u64,pos:u64,total:u64,cap:u64}
impl Read for BoundedReader{
 fn read(&mut self,out:&mut[u8])->io::Result<usize>{
  if self.pos>self.size{return Err(err("root recovery provider read beyond original object"))}
  let len=out.len().min(usize::try_from(self.size-self.pos).unwrap_or(usize::MAX));
  if len==0{let cap=out.len().min(1);return self.inner.read(&mut out[..cap]).and_then(|n|if n==0{Ok(0)}else{Err(err("root recovery provider trailing bytes"))})}
  if self.total.checked_add(len as u64).is_none_or(|v|v>self.cap){return Err(err("root recovery cumulative provider byte bound"))}
  let n=self.inner.read(&mut out[..len])?;
  if n>len{return Err(err("root recovery provider read length mismatch"))}
  self.total+=n as u64;self.pos+=n as u64;Ok(n)
 }
}
impl Seek for BoundedReader{
 fn seek(&mut self,pos:SeekFrom)->io::Result<u64>{
  let next=match pos{SeekFrom::Start(v)=>Some(i128::from(v)),SeekFrom::End(n)=>i128::from(self.size).checked_add(i128::from(n)),SeekFrom::Current(n)=>i128::from(self.pos).checked_add(i128::from(n))}.ok_or_else(||err("root recovery provider seek overflow"))?;
  let next=u64::try_from(next).map_err(err)?;
  if next>self.size||self.inner.seek(SeekFrom::Start(next))?!=next{return Err(err("root recovery provider seek outside exact object"))}self.pos=next;Ok(next)
 }
}
// Delegate the existing one archive verifier to the SAME fixed root recovery
// provider session. No separate provider or scope authority.
struct Session<'a>(&'a mut dyn RootRecoveryArchiveSession);
impl meta_protocol::immutable_index_pages::OriginalIndexReader for Session<'_>{
 fn read_original(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.0.read_original(o)}
}
impl snapshot_proof::AuthorizedSnapshotArchiveReader for Session<'_>{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{self.0.require_current_scope(route,root,manifest,applied)}
}
fn require_backup_rows(source:&mut BoundedReader,manifest:&SnapshotManifest,facts:&RootCaptureFacts,limits:SnapshotLimits)->io::Result<()>{
 let mut history=false;let mut role=false;let mut root=false;let mut backup_idle=false;let mut grants=0usize;
 source.seek(SeekFrom::Start(0))?;
 read_snapshot(source,manifest,&facts.route.cluster_incarnation,&facts.route.group_id,limits,
 |f,k,v|state_model::validate_relative_record(f==SnapshotFamily::Auxiliary,k,v,facts.max_receipt,facts.max_anchors).map(|r|r.required_features),|f,k,v|{
  let rec=state_model::validate_relative_record(f==SnapshotFamily::Auxiliary,k,v,facts.max_receipt,facts.max_anchors).map_err(err)?;
  if rec.scope_id!=ROOT_DIRECTORY_SCOPE{return Err(err("initial root recovery capture contains other scope"))}
  match rec.value{
   RelativeValue::Directory(row)=>if matches!(row.value,root_directory_model::DirectoryRelativeValue::GenesisHistory(_)){if history||sha(v)!=facts.history_sha{return Err(err("root recovery backup history differs from actual local Ready"))}history=true},
   RelativeValue::SnapshotArchiveAdminRole(_)=>{if role||sha(v)!=facts.role_sha256{return Err(err("root recovery backup role differs from local current role"))}role=true},
   RelativeValue::SnapshotInstallGrant(g)=>{let expected=facts.grant(&g.target)?;if sha(v)!=expected.identity.sha256{return Err(err("root recovery backup grant differs from actual current local grant"))}grants=grants.checked_add(1).ok_or_else(||err("root recovery grant roster overflow"))?;},
   RelativeValue::ArchiveRoot(r)=>{if root||r!=facts.root{return Err(err("root recovery backup archive root differs from current"))}root=true},
   RelativeValue::RootBackup(v)=>{if backup_idle||v.attempt.is_some(){return Err(err("root backup capture cannot self-reference its own pending attempt"))}backup_idle=true},
   _=>(),
  }Ok(())
 })?;
 if !history||!role||!root||!backup_idle||grants!=facts.scope_grants.len(){return Err(err("root recovery backup lacks exact complete original role/Ready/grant roster"))}Ok(())
}
#[allow(clippy::too_many_arguments)]
fn verify_root_backup_session(facts:&RootCaptureFacts,placement:&GroupPlacementIdentity,peer:&VerifiedPeer,backup:&VerifiedBackupCoverage,manifest:&SnapshotManifest,manifest_bytes:&[u8],authority:&dyn SnapshotArchiveAuthority,limits:SnapshotLimits,clock:&dyn TrustedReadClock,deadline:ReadDeadline)->io::Result<(InstantValue,InstantValue)>{
 let grant=facts.local_grant_identity(placement)?;let archive_limits=facts.archive_limits();
  let now=require_clock(clock,deadline,Some(facts.observed_at))?;
  let until=backup.required_horizon();
  if until<facts.required_horizon{return Err(err("root recovery backup protection below actual committed policy"))}
  backup.require(&placement.cluster_incarnation,&placement.group_id,facts.ready_at.index,until,now).map_err(err)?;
  let mut session=authority.open_root_recovery(placement,peer,manifest,deadline)?;
  if session.local_grants()?.as_slice()!=[grant.clone()]{return Err(err("root recovery provider session local grant differs"))}
  let (manifest_ref,content_ref)=backup.original_refs();
  let bound=u64::try_from(meta_protocol::storage_model::max_encoded_envelope_bytes(limits.max_manifest_bytes).map_err(err)?).map_err(err)?;
  manifest_ref.validate(bound).map_err(err)?;content_ref.validate(limits.max_stream_bytes).map_err(err)?;
  let original_manifest=session.read_original(manifest_ref).map_err(err)?;
  if original_manifest.as_slice()!=manifest_bytes{return Err(err("root recovery exact immutable manifest provider bytes differ"))}
  let first=session.fixed_retention(manifest_ref,until).map_err(err)?;
  let second=session.fixed_retention(content_ref,until).map_err(err)?;
  let current=require_clock(clock,deadline,Some(now))?;
  if first.observed_at<now||second.observed_at<now{return Err(err("root recovery retention observation stale before this session"))}
  let cap=manifest.content.bytes.checked_mul(4).ok_or_else(||err("root recovery cumulative backup byte overflow"))?;
  let reader=session.open_exact_backup(content_ref,cap,deadline)?;
  let mut source=BoundedReader{inner:reader,size:manifest.content.bytes,pos:0,total:0,cap};
  let verified=VerifiedBackupCoverage::verify(manifest_bytes,&placement.cluster_incarnation,&placement.group_id,manifest_ref.clone(),first,&original_manifest,content_ref.clone(),second,&mut source,until,current,limits,archive_limits.max_receipt_payload,archive_limits.max_roster_anchors)?;
  if verified.minimum_retained_through()<backup.minimum_retained_through(){return Err(err("root recovery provider COMPLIANCE horizon regressed"))}
  let max_hot=limits.max_records.min(snapshot_proof::MAX_HOT_PROOF_ROWS);
  let page_reads=max_hot.checked_mul(257).ok_or_else(||err("root recovery archive proof count overflow"))?;
  let page_bytes=page_reads.checked_mul(meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64).ok_or_else(||err("root recovery archive proof bytes overflow"))?;
  let budget=SnapshotArchiveBudget{max_scopes:1,max_hot_records:max_hot,max_hot_bytes:limits.max_stream_bytes,max_page_reads:page_reads,max_page_bytes:page_bytes};
  let proof=snapshot_proof::verify_hot_archive_disjoint(&mut source,manifest_bytes,&placement.cluster_incarnation,&placement.group_id,limits,archive_limits.max_receipt_payload,archive_limits.max_roster_anchors,budget,&mut Session(session.as_mut()))?;
  proof.require_route_roster(std::iter::once(&facts.route)).map_err(err)?;
  require_backup_rows(&mut source,manifest,facts,limits)?;
  // Proof is consumed at this actual qualification boundary, not used to
  // publish a selector. Same existing verifier rechecks original scope.
  proof.consume_for_selector(manifest_bytes,limits,&mut Session(session.as_mut())).map_err(err)?;
  if session.local_grants()?.as_slice()!=[grant.clone()]{return Err(err("root recovery grant changed during provider proof"))}
  let now=require_clock(clock,deadline,Some(current))?;
  let provider_now=session.current_clock()?;if provider_now.nano%1000!=0||provider_now<current{return Err(err("root recovery provider session clock regressed"))}deadline.check(provider_now,Some(current)).map_err(|_|err("root recovery provider session deadline"))?;
  Ok::<_,io::Error>((now.max(provider_now),verified.minimum_retained_through()))

}
/// Actual local voter proof; caller supplies authenticated peer context and
/// this process's own trusted identity, never a request-declared credential.
pub(crate) struct QualifiedRecoveryAck{pub ack:RootGenesisRecoveryAck,pub observed:InstantValue,pub expires:InstantValue}
pub(crate) async fn qualify_root_recovery(raft:&Raft<MetaConfig,StateMachine>,placement:GroupPlacementIdentity,local:LocalRootRecoveryIdentity,peer:VerifiedPeer,
 backup:VerifiedBackupCoverage,manifest_bytes:Vec<u8>,authority:Arc<dyn SnapshotArchiveAuthority>,limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)->io::Result<QualifiedRecoveryAck>{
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
 finish_root_recovery_ack(&facts,&final_facts,&placement,local,&backup,manifest_sha,verified_at,clock.as_ref(),deadline)

}

#[allow(clippy::too_many_arguments)]
fn finish_root_recovery_ack(facts:&RootCaptureFacts,final_facts:&RootCaptureFacts,placement:&GroupPlacementIdentity,local:LocalRootRecoveryIdentity,backup:&VerifiedBackupCoverage,manifest_sha:[u8;32],verified_at:(InstantValue,InstantValue),clock:&dyn TrustedReadClock,deadline:ReadDeadline)->io::Result<QualifiedRecoveryAck>{
 if !facts.same_authority(final_facts)||final_facts.required_horizon>backup.required_horizon(){return Err(err("root recovery current authority changed after original provider verification"))}
 let now=require_clock(clock,deadline,Some(final_facts.observed_at))?;
 if now>=final_facts.expires_at{return Err(err("root recovery exact local grant expired before acknowledgement"))}
 let grant=final_facts.grant(placement)?;
 Ok(QualifiedRecoveryAck{observed:now,expires:final_facts.expires_at,ack:RootGenesisRecoveryAck{node_id:placement.node_id,storage_generation:placement.storage_generation,process_incarnation:local.process_incarnation,peer_certificate_sha256:local.certificate_sha256,ready_at:final_facts.ready_at,local_applied:final_facts.applied,grant_issued_at:grant.issued,grant_sha256:grant.identity.sha256,role_sha256:final_facts.role_sha256,recoverable_snapshot_applied:backup.applied(),snapshot_manifest_sha256:manifest_sha,immutable_archive_proof_sha256:backup.commitment().map_err(err)?,retained_through:verified_at.1}})
}

#[cfg(test)]
mod tests{
 use super::*;
 use meta_protocol::snapshot_install_grant;
 use meta_protocol::{command_model::{TypedCommand,TypedResponse},root_directory_model::{RootActorEnrollment,RootActorRole,ReplicaNode,FEATURE_ROOT_DIRECTORY},root_genesis::{RootGenesisBody,RootGenesisAppliedAck,RootGenesisReadyMark,RootGenesisReadyProof},receipt_archive_model::{control::{ArchiveAction,ArchiveControlCommand,ArchiveControlOutcome},root_backup::{RootBackupTransfer,RootBackupAction,BackupSlotKind,ProviderIdentity,ProviderAdmission,provider_claim_id},safety::FixedRetentionEvidence},state_model::ReceiptBudget,storage_model::{PersistedStoredMembership,PersistedMembership}};
 use meta_storage::{BatchLimits,GroupDirectory};
 use openraft::{storage::RaftStateMachine,impls::{Membership,BasicNode},type_config::alias::StoredMembershipOf};
 use std::{collections::{BTreeMap,BTreeSet},fs,path::PathBuf,sync::{atomic::{AtomicU64,Ordering},Arc}};
 fn t(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
 static TEST:AtomicU64=AtomicU64::new(1);
 struct Temp(PathBuf);impl Drop for Temp{fn drop(&mut self){fs::remove_dir_all(&self.0).unwrap();}}
 fn fresh()->Temp{let path=std::env::temp_dir().join(format!("meta-root-backup-test-{}-{}",std::process::id(),TEST.fetch_add(1,Ordering::Relaxed)));let mut b=fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;b.mode(0o700);}b.create(&path).unwrap();Temp(fs::canonicalize(path).unwrap())}
 fn insert(records:&mut Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>,family:SnapshotFamily,key:Vec<u8>,value:Vec<u8>){records.push((family,key[9..].to_vec(),value));}
 fn ready_fixture(place:&GroupPlacementIdentity,membership_limits:MembershipLimits,apply:super::super::ApplyLimits,snapshot:SnapshotLimits)->(Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>,StoredMembershipOf<MetaConfig>,MetaScopeRoute,ArchiveActor,meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence){
  let initial=PersistedLogId{term:0,node_id:place.node_id,index:0};
  let group=GroupDescriptor{cluster_incarnation:place.cluster_incarnation.clone(),group_id:place.group_id.clone(),replica_nodes:vec![ReplicaNode{placement:place.clone(),voter:true,failure_domain:"fixture-zone".into(),peer_endpoint:"fixture-root".into(),peer_certificate_sha256:[4;32],process_incarnation:b"fixture-node-inc".to_vec()}],voter_configs:vec![vec![place.node_id]],membership_log_id:initial,minimum_distinct_voter_domains:1,capability_set:1|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT};
  let enrollment=RootActorEnrollment{cluster_incarnation:place.cluster_incarnation.clone(),certificate_sha256:[7;32],role:RootActorRole::Administrator,logical_id:"root-admin".into(),process_incarnation:"admin-inc".into(),worker_admission_domain_id:None,root_authority_epoch:1,registry_authority_epoch:1,active:true,allowed_scopes:vec![ROOT_DIRECTORY_SCOPE.to_vec()]};
  let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
  let directory=DirectoryBudget{max_groups:1,max_scopes:1,max_transfers:1,max_actors:2,max_bytes:128*1024,groups:0,scopes:0,transfers:0,actors:0,bytes:0};
  let body=RootGenesisBody{group:group.clone(),admin:enrollment.clone(),directory_budget:directory.clone(),receipt_budget:budget.clone(),max_group_records:256,max_group_bytes:4*1024*1024,unreleased_max_log_entries:1024,unreleased_max_log_bytes:64*1024*1024,clock:t(2),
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
  let actor=ArchiveActor{execution_id:meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID.into(),owner_id:enrollment.logical_id.clone(),owner_incarnation:enrollment.process_incarnation.clone(),fencing_token:1};
  let cap=meta_state_machine::root_genesis_apply::initial_capacity(&body,1,1,apply,snapshot).unwrap();
  insert(&mut records,SnapshotFamily::State,meta_protocol::root_scope_model::group_capacity_key(g).unwrap(),cap.encode(1).unwrap());
  let m=PersistedStoredMembership{log_id:Some(initial),membership:PersistedMembership{configs:group.voter_configs.clone(),nodes:group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}};
  let genesis=PersistedLogId{term:1,node_id:place.node_id,index:1};let ready=PersistedLogId{term:1,node_id:place.node_id,index:2};
  let marker=RootGenesisCommitment{signed_manifest_sha256:[8;32],root_genesis_sha256:body.digest().unwrap(),initial_membership_sha256:sha(&m.encode(membership_limits).unwrap()),unreleased_max_log_entries:body.unreleased_max_log_entries,unreleased_max_log_bytes:body.unreleased_max_log_bytes,committed_at:Some(genesis),ready:None,retention_released:None};
  let proof=RootGenesisReadyProof{acks:vec![RootGenesisAppliedAck{node_id:place.node_id,storage_generation:place.storage_generation,process_incarnation:group.replica_nodes[0].process_incarnation.clone(),peer_certificate_sha256:[4;32],signed_manifest_sha256:marker.signed_manifest_sha256,root_genesis_sha256:marker.root_genesis_sha256,initial_membership_sha256:marker.initial_membership_sha256,genesis_applied:genesis,local_applied:genesis}]};
  let history=RootGenesisHistory{marker:RootGenesisCommitment{ready:Some(RootGenesisReadyMark{proof_sha256:proof.digest().unwrap(),ready_at:ready}),..marker},canonical_genesis:body.canonical_bytes().unwrap(),canonical_ready:Some(proof.canonical_bytes().unwrap()),canonical_release:None};
  insert(&mut records,SnapshotFamily::State,root_genesis::root_genesis_history_key(g).unwrap(),history.encode().unwrap());
  records.sort_by(|a,b|(a.0,&a.1).cmp(&(b.0,&b.1)));
  let membership=Membership::new(vec![BTreeSet::from([place.node_id])],BTreeMap::from([(place.node_id,BasicNode{addr:"fixture-root".into()})])).unwrap();
  (records,StoredMembershipOf::<MetaConfig>::new(Some(crate::codec::log_to_library(initial)),membership),route,actor,evidence)
 }
 async fn facts(sm:&StateMachine,placement:&GroupPlacementIdentity,now:InstantValue,m:MembershipLimits)->io::Result<RootCaptureFacts>{
  let placement=placement.clone();sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_root_capture_authority(inner,&view,&selected,&placement,[7;32],now,m)}).await
 }
 struct FixtureRecoveryClock;
 impl TrustedReadClock for FixtureRecoveryClock{fn now(&self)->io::Result<InstantValue>{Ok(t(4))}}
 #[derive(Clone)]struct FixtureRecoveryProvider{facts:RootCaptureFacts,placement:GroupPlacementIdentity,peer:VerifiedPeer,manifest:Vec<u8>,content:Vec<u8>,proof:VerifiedBackupCoverage}
 struct FixtureClock(InstantValue);impl TrustedReadClock for FixtureClock{fn now(&self)->io::Result<InstantValue>{Ok(self.0)}}
 impl SnapshotArchiveAuthority for FixtureRecoveryProvider{
  fn provider_io_permits(&self)->Arc<tokio::sync::Semaphore>{static POOL:std::sync::OnceLock<Arc<tokio::sync::Semaphore>>=std::sync::OnceLock::new();POOL.get_or_init(||Arc::new(tokio::sync::Semaphore::new(2))).clone()}
  fn open(&self,_:&GroupPlacementIdentity,_:&VerifiedPeer,_:&SnapshotManifest,_:ReadDeadline)->io::Result<Box<dyn SnapshotArchiveSession>>{Err(err("fixture only root recovery"))}
  fn open_floor_recovery(&self,_:&GroupPlacementIdentity,_:&LocalRootRecoveryIdentity,_:&meta_protocol::group_recovery_floor::GroupRecoveryFloor,_:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{Err(err("controlled root fixture does not hydrate a released floor"))}

  fn open_root_recovery(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,_:ReadDeadline)->io::Result<Box<dyn RootRecoveryArchiveSession>>{
   if target!=&self.placement||peer.placement!=self.peer.placement||peer.process_incarnation!=self.peer.process_incarnation||manifest.last_applied!=Some(self.proof.applied()){return Err(err("fixture original provider session identity mismatch"))}Ok(Box::new(self.clone()))
  }
 }
 impl meta_protocol::immutable_index_pages::OriginalIndexReader for FixtureRecoveryProvider{
  fn read_original(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{if o!=self.proof.original_refs().0{return Err(CodecError::Inconsistent)}Ok(self.manifest.clone())}
 }
 impl snapshot_proof::AuthorizedSnapshotArchiveReader for FixtureRecoveryProvider{
  fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{if route!=&self.facts.route||root!=&self.facts.root||manifest!=sha(&self.manifest)||applied!=self.proof.applied(){return Err(CodecError::Inconsistent)}Ok(())}
 }
 impl SnapshotArchiveSession for FixtureRecoveryProvider{
  fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>{Ok(vec![self.facts.grant(&self.placement)?.identity.clone()])}
  fn current_clock(&mut self)->io::Result<InstantValue>{Ok(t(4))}
  fn local_clock(&self)->Arc<dyn TrustedReadClock>{Arc::new(FixtureRecoveryClock)}
 }
 impl OriginalCoverageReader for FixtureRecoveryProvider{
  fn fixed_retention(&mut self,o:&ImmutableObjectRef,required:InstantValue)->Result<FixedRetentionEvidence,CodecError>{if o!=self.proof.original_refs().0&&o!=self.proof.original_refs().1{return Err(CodecError::Inconsistent)}FixedRetentionEvidence::from_provider_observation(o,t(4),required,t(200),i64::MAX as u64)}
 }
 impl RootRecoveryArchiveSession for FixtureRecoveryProvider{
  fn open_exact_backup(&mut self,o:&ImmutableObjectRef,max:u64,_:ReadDeadline)->io::Result<Box<dyn RootRecoveryBackupReader>>{if o!=self.proof.original_refs().1||max<(self.content.len() as u64){return Err(err("fixture original content mismatch"))}Ok(Box::new(io::Cursor::new(self.content.clone())))}
 }
 #[test]fn root_backup_reader_exact_cumulative_bound_and_no_extra_seek(){
  let mut r=BoundedReader{inner:Box::new(io::Cursor::new(vec![1,2,3])),size:3,pos:0,total:0,cap:6};
  let mut out=Vec::new();r.read_to_end(&mut out).unwrap();assert_eq!(out,[1,2,3]);r.seek(SeekFrom::Start(0)).unwrap();out.clear();r.read_to_end(&mut out).unwrap();r.seek(SeekFrom::Start(0)).unwrap();assert!(r.read(&mut [0;1]).is_err());assert!(r.seek(SeekFrom::Start(4)).is_err());
  let mut extra=BoundedReader{inner:Box::new(io::Cursor::new(vec![1,2,3,4])),size:3,pos:0,total:0,cap:6};assert!(extra.read_to_end(&mut Vec::new()).is_err());
 }
 #[tokio::test]
 async fn actual_root_backup_selected_original_role_grants_and_one_shot_stage(){
  // Controlled Ready domain fixture only. The separate signed fresh node
  // Genesis/Ready/real provider qualification is not replaced by this test.
  let temp=fresh();let dir=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
  let place=GroupPlacementIdentity{cluster_incarnation:b"root-recovery-fixture".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
  let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let features=1|8|FEATURE_ROOT_DIRECTORY|snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT;
  let batch=BatchLimits::new(512,4096,3*1024*1024,32*1024*1024).unwrap();
  let entry=meta_protocol::entry_model::EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership:member,supported_features:features};
  let apply=super::super::ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:1024*1024};
  let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:256,max_stream_bytes:4*1024*1024,max_key_bytes:2039,max_value_bytes:512*1024};
  let runtime=super::super::SnapshotRuntimeLimits{stage_records:16,stage_bytes:1024*1024,artifact_files:16,artifact_bytes:16*1024*1024,max_inactive_records:512,max_inactive_bytes:8*1024*1024,gc_records:16,gc_bytes:1024*1024,uniqueness_records:512,uniqueness_bytes:4*1024*1024};
  let(db,mut sm)=StateMachine::create_new(&dir,&place,batch,entry,apply,snapshot,runtime,Arc::new(tokio::sync::Semaphore::new(2))).await.unwrap();
  let(records,membership,route,actor,evidence)=ready_fixture(&place,member,apply,snapshot);
  let ready=sm.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(2)),membership,records).await.unwrap();sm.install_snapshot(&ready.meta,ready.snapshot).await.unwrap();
  assert!(facts(&sm,&place,t(3),member).await.is_err());
  let apply_command=super::super::snapshot_admin_qualification::apply;
  use meta_protocol::{root_actor_command::{RootActorIntent,RootActorChange,RootActorCommand},root_recovery_anchor::{RootRecoveryAnchorIntent,RootRecoveryAnchorAction,RootRecoveryAnchorCommand}};
  let provider=RootActorEnrollment{cluster_incarnation:place.cluster_incarnation.clone(),certificate_sha256:[5;32],role:RootActorRole::BackupProvider,logical_id:"backup-provider".into(),process_incarnation:"provider-inc".into(),worker_admission_domain_id:None,root_authority_epoch:1,registry_authority_epoch:1,active:true,allowed_scopes:vec![ROOT_DIRECTORY_SCOPE.to_vec()]};
  let intent=RootActorIntent{operation_id:b"enroll-provider".to_vec(),administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:t(200),change:RootActorChange::Enroll(provider)};
  let cmd=RootActorCommand{route:route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:t(3),activation_version:1,archive_evidence:Some(evidence.clone())};
  assert!(matches!(apply_command(&sm,3,TypedCommand::RootActor(cmd)).await,TypedResponse::RootActor(_)));
  let intent=RootRecoveryAnchorIntent{operation_id:b"acquire-root".to_vec(),administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:t(200),lease_millis:300_000,action:RootRecoveryAnchorAction::Acquire};
  let cmd=RootRecoveryAnchorCommand::from_intent(&intent,route.clone(),t(3),1,Some(evidence)).unwrap();
  let result=apply_command(&sm,4,TypedCommand::RootRecoveryAnchor(cmd)).await;
  assert!(matches!(result,TypedResponse::RootRecoveryAnchor(ref r) if r.anchor.execution_id==actor.execution_id&&r.anchor.fencing_token==actor.fencing_token));
  let(_,last)=super::super::snapshot_admin_qualification::issue(&sm,&[(route.clone(),actor.clone())],&place,5,t(3),t(200),40).await;assert_eq!(last,6);
  let initial=facts(&sm,&place,t(4),member).await.unwrap();assert_eq!(initial.applied.index,6);assert!(initial.completed.is_none());
  let local=LocalRootRecoveryIdentity{process_incarnation:b"fixture-node-inc".to_vec(),certificate_sha256:[4;32]};
  let peer=VerifiedPeer{placement:place.clone(),process_incarnation:local.process_incarnation.clone(),role:PeerRole::Voter,membership_log_id:initial.group.membership_log_id};
  assert!(require_peer(&initial,&place,&local,&peer).is_ok());let mut wrong=local.clone();wrong.certificate_sha256=[9;32];assert!(require_peer(&initial,&place,&wrong,&peer).is_err());
  let original_actor=meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor,credential_sha256:[7;32],scoped_role_sha256:initial.role_sha256};
  // Canonical artifact fixture from actual selected state, not production
  // root recovery capture/SDK qualification; provider versions below synthetic.
  let (manifest,content)={let records=sm.qualification_records().await.unwrap();let membership=sm.applied_state().await.unwrap().1;let mut portable=sm.fixture_snapshot(Some(super::super::snapshot_admin_qualification::id(6)),membership,records).await.unwrap();let m=portable.snapshot.manifest().to_vec();let mut content=Vec::new();portable.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();(m,content)};
  let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
  let budget_key=state_model::receipt_budget_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let policy_key=state_model::archive_retention_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let root_key=state_model::archive_root_key(g,ROOT_DIRECTORY_SCOPE).unwrap();let backup_key=meta_protocol::receipt_archive_model::root_backup::root_backup_key(g).unwrap();let transfer_key=state_model::archive_transfer_key(g,ROOT_DIRECTORY_SCOPE).unwrap();
  let control=|actor:&meta_protocol::receipt_archive_model::transfer::ArchiveAuthority,action|{let(_,budget)=ReceiptBudget::decode(&db.read(Family::State,&budget_key).unwrap().unwrap()).unwrap();let p=db.read(Family::State,&policy_key).unwrap().unwrap();let(_,policy)=ArchiveRetentionPolicy::decode(&p).unwrap();let lim=policy.limits(&budget).unwrap();let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),lim).unwrap();TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,t(4),root.commitment(lim).unwrap(),sha(&p),actor,&ArchiveAction::RootBackup(action),lim).unwrap())};
  let updated=|r|assert!(matches!(r,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Updated{..},..}),"{r:?}");
  let rejected=|r|assert!(matches!(r,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}),"{r:?}");
  updated(apply_command(&sm,7,control(&original_actor,RootBackupAction::Begin{manifest:manifest.clone(),content_sha256:sha(&content),required_through:t(100)})).await);
  let(_,backup)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();let attempt=backup.attempt.unwrap();assert_eq!(attempt.sequence,1);
  let object=|v:&meta_protocol::immutable_root_ref::ImmutableObjectTarget,version:&str|ImmutableObjectRef{provider:v.provider,scope_sha256:v.scope_sha256,object_key:v.object_key.clone(),version_id:version.into(),size_bytes:v.size_bytes,content_sha256:v.content_sha256};
  let m=object(attempt.manifest.target(),"exact-root-manifest-v1");let d=object(attempt.content.target(),"exact-root-content-v1");
  updated(apply_command(&sm,8,control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Manifest,absolute_deadline:t(50)})).await);
  rejected(apply_command(&sm,9,control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Manifest,absolute_deadline:t(50)})).await);
  rejected(apply_command(&sm,10,control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Content,absolute_deadline:t(50)})).await);
  let (_,active)=meta_protocol::receipt_archive_model::transfer::ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),1024*1024).unwrap();
  let provider_raw=db.read(Family::State,&root_directory_model::actor_enrollment_key(g,[5;32]).unwrap()).unwrap().unwrap();
  let(pr,provider)=RootActorEnrollment::decode(&provider_raw).unwrap();let process=root_directory_model::RootActorProcess::for_actor(&provider).unwrap();
  let process_raw=db.read(Family::State,&process.key(g).unwrap()).unwrap().unwrap();
  let provider=ProviderIdentity{certificate_sha256:[5;32],enrollment_revision:pr,enrollment_sha256:sha(&provider_raw),process_sha256:sha(&process_raw)};
  let log=|index|PersistedLogId{term:1,node_id:1,index};
  let claim=|kind,start,admit|ProviderAdmission{start_log:log(start),admitted_log:log(admit),provider:provider.clone(),claim_id:provider_claim_id(&active,1,kind,log(start),&provider).unwrap()};
  let admission=|kind,c:&ProviderAdmission|RootBackupAction::ProviderAdmit{sequence:1,kind,start_log:c.start_log,provider_certificate_sha256:c.provider.certificate_sha256,provider_enrollment_revision:c.provider.enrollment_revision,claim_id:c.claim_id};
  let mc=claim(BackupSlotKind::Manifest,8,12);
  let ack=|kind,c:&ProviderAdmission,original|RootBackupAction::Acknowledge{sequence:1,kind,claim:c.clone(),original};
  rejected(apply_command(&sm,11,control(&original_actor,ack(BackupSlotKind::Manifest,&mc,m.clone()))).await);
  updated(apply_command(&sm,12,control(&original_actor,admission(BackupSlotKind::Manifest,&mc))).await);
  rejected(apply_command(&sm,13,control(&original_actor,admission(BackupSlotKind::Manifest,&mc))).await);
  let mut wrong=original_actor.clone();wrong.credential_sha256=[8;32];
  rejected(apply_command(&sm,14,control(&wrong,ack(BackupSlotKind::Manifest,&mc,m.clone()))).await);
  updated(apply_command(&sm,15,control(&original_actor,ack(BackupSlotKind::Manifest,&mc,m.clone()))).await);
  let retention=|o:&ImmutableObjectRef|FixedRetentionEvidence::from_provider_observation(o,t(4),t(100),t(200),i64::MAX as u64).unwrap();
  let confirm=|kind,o:&ImmutableObjectRef|RootBackupAction::Confirm{sequence:1,kind,original:o.clone(),observed_sha256:o.content_sha256,retention:retention(o)};
  updated(apply_command(&sm,16,control(&original_actor,confirm(BackupSlotKind::Manifest,&m))).await);
  updated(apply_command(&sm,17,control(&original_actor,RootBackupAction::Start{sequence:1,kind:BackupSlotKind::Content,absolute_deadline:t(50)})).await);
  let dc=claim(BackupSlotKind::Content,17,18);
  updated(apply_command(&sm,18,control(&original_actor,admission(BackupSlotKind::Content,&dc))).await);
  rejected(apply_command(&sm,19,control(&original_actor,admission(BackupSlotKind::Content,&dc))).await);
  updated(apply_command(&sm,20,control(&original_actor,ack(BackupSlotKind::Content,&dc,d.clone()))).await);
  updated(apply_command(&sm,21,control(&original_actor,confirm(BackupSlotKind::Content,&d))).await);
  let mr=retention(&m);let dr=retention(&d);
  let proof=VerifiedBackupCoverage::verify(&manifest,&route.cluster_incarnation,&route.group_id,m,mr,&manifest,d,dr,content.as_slice(),t(100),t(4),snapshot,32768,8).unwrap();
  updated(apply_command(&sm,22,control(&original_actor,RootBackupAction::Finish{sequence:1,manifest:manifest.clone(),proof:proof.clone()})).await);
  let(_,state)=RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap();assert_eq!(state.completed.unwrap().proof,proof);
  let(_,transfer)=meta_protocol::receipt_archive_model::transfer::ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),1024*1024).unwrap();assert!(transfer.active.is_idle());assert_eq!(transfer.highwater,1);
  let current=facts(&sm,&place,t(4),member).await.unwrap();assert_eq!(current.completed.as_ref().unwrap().proof,proof);
  let m=SnapshotManifest::decode(&manifest,snapshot).unwrap();let mut input=BoundedReader{inner:Box::new(io::Cursor::new(content.clone())),size:content.len() as u64,pos:0,total:0,cap:content.len() as u64};require_backup_rows(&mut input,&m,&current,snapshot).unwrap();
  // Explicit local fixture provider owns only the exact immutable refs and
  // bytes. The production private verification + final acknowledgement code
  // above is reused; no fabricated release marker or selector write.
  let clock=FixtureClock(t(4));let deadline=ReadDeadline::start(t(4),t(20)).unwrap();
  let provider=FixtureRecoveryProvider{facts:current.clone(),placement:place.clone(),peer:peer.clone(),manifest:manifest.clone(),content:content.clone(),proof:proof.clone()};
  let verified=verify_root_backup_session(&current,&place,&peer,&proof,&m,&manifest,&provider,snapshot,&clock,deadline).unwrap();
  let final_facts=facts(&sm,&place,t(4),member).await.unwrap();let qualified=finish_root_recovery_ack(&current,&final_facts,&place,local,&proof,sha(&manifest),verified,&clock,deadline).unwrap();
  use meta_protocol::root_genesis::{RootGenesisRetentionProof,RootGenesisRetentionCommand,RootRetentionRejection};
  let completed=current.completed.as_ref().unwrap().completed_at;assert_eq!(completed.index,22);
  let retention=RootGenesisRetentionProof{completed_at:completed,backup:proof.clone(),acks:vec![qualified.ack]};
  let mut wrong=retention.clone();wrong.acks[0].grant_sha256=[11;32];
  let cmd=|p:&RootGenesisRetentionProof|TypedCommand::RootGenesisRetention(RootGenesisRetentionCommand::from_proof(p,t(4)).unwrap());
  assert!(matches!(apply_command(&sm,23,cmd(&wrong)).await,TypedResponse::RootRetentionRejected{reason:RootRetentionRejection::StaleProof,..}));
  let mut wrong_peer=retention.clone();wrong_peer.acks[0].peer_certificate_sha256=[12;32];
  assert!(matches!(apply_command(&sm,24,cmd(&wrong_peer)).await,TypedResponse::RootRetentionRejected{reason:RootRetentionRejection::StaleProof,..}));
  let p=place.clone();assert!(sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(4),member)}).await.is_err());
  let marker=db.read(Family::HardState,root_genesis::ROOT_GENESIS_KEY).unwrap().unwrap();
  assert!(RootGenesisCommitment::decode(&marker).unwrap().retention_released.is_none());
  use openraft::RaftSnapshotBuilder;
  {let mut denied_builder=sm.get_snapshot_builder().await;assert!(denied_builder.build_snapshot().await.is_err());}

  assert!(matches!(apply_command(&sm,25,cmd(&retention)).await,TypedResponse::ControlApplied{applied_revision:25}));
  assert!(matches!(apply_command(&sm,26,cmd(&retention)).await,TypedResponse::ControlApplied{applied_revision:25}));
  let marker=RootGenesisCommitment::decode(&db.read(Family::HardState,root_genesis::ROOT_GENESIS_KEY).unwrap().unwrap()).unwrap();
  assert_eq!(marker.retention_released.unwrap().released_at.index,25);
  let floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&db.read(Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(g).unwrap()).unwrap().unwrap()).unwrap();
  assert_eq!(floor.backup.applied(),proof.applied());
  let p=place.clone();let released=sm.current_read_core().run(move|inner|{let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;read_released_floor_authority(inner,&view,&selected,&p,[7;32],t(4),member)}).await.unwrap();
  assert_eq!(released.floor.as_ref(),Some(&floor));

  assert!(facts(&sm,&place,t(5),member).await.is_err());assert!(RootBackupTransfer::decode(&db.read(Family::State,&backup_key).unwrap().unwrap()).unwrap().1.completed.is_some());
  assert_eq!(sm.applied_state().await.unwrap().0,Some(super::super::snapshot_admin_qualification::id(26)));
  assert!(floor.permits_purge(proof.applied()).unwrap());assert!(!floor.permits_purge(PersistedLogId{term:1,node_id:1,index:proof.applied().index+1}).unwrap());
  // Genuine selected-membership interleaving on this same actual physical
  // released root. Prepare old Proven floor tombstone/publication batches,
  // apply a new actual full membership LogId, then enter the physical mutex.
  // The old selected generation/floor bytes remain exactly unchanged.
  use crate::recovery_floor_guard::{self,Gate};
  use meta_storage::{AtomicBatch,CommitOutcome};
  use openraft::{entry::RaftEntry,type_config::alias::EntryOf};
  let old_floor_key=meta_protocol::group_recovery_floor::group_recovery_floor_key(g).unwrap();
  let old_floor=db.read(Family::State,&old_floor_key).unwrap();
  let old_selector=db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap();
  let old_snapshot=db.read(Family::HardState,state_model::SNAPSHOT_SELECTION_KEY).unwrap();
  let key=meta_protocol::storage_model::log_key(proof.applied().index);
  let end=meta_protocol::storage_model::log_key(proof.applied().index+1);
  let raw=crate::codec::encode_entry(&EntryOf::<MetaConfig>::new_blank(crate::codec::log_to_library(proof.applied())),entry).unwrap();
  let mut physical=AtomicBatch::new(batch);physical.put(Family::RaftLog,&key,&raw).unwrap();assert_eq!(db.commit(physical).unwrap(),CommitOutcome::Applied);
  let view=db.read_view().unwrap();let Gate::Proven(cut)=recovery_floor_guard::selected(&view,Some(&place),member).unwrap()else{panic!("actual prior recovery floor not Proven")};drop(view);
  let mut purge=AtomicBatch::new(batch);purge.delete_log_range(&key,&end).unwrap();cut.compare(&mut purge).unwrap();
  let mut publish=AtomicBatch::new(batch);publish.compare(Family::HardState,state_model::SNAPSHOT_SELECTION_KEY,old_snapshot.as_deref()).unwrap();
  publish.put(Family::HardState,state_model::SNAPSHOT_SELECTION_KEY,&manifest).unwrap();cut.compare(&mut publish).unwrap();
  let current_membership=sm.applied_state().await.unwrap().1.membership().clone();
  let advanced=EntryOf::<MetaConfig>::new_membership(super::super::snapshot_admin_qualification::id(27),current_membership);
  sm.apply(futures_util::stream::iter([Ok((advanced,None))])).await.unwrap();
  assert_eq!(db.read(Family::State,&old_floor_key).unwrap(),old_floor);
  assert_eq!(db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap(),old_selector);
  assert_eq!(db.commit_checked(purge,||panic!("stale membership purge reached pre-WAL callback")).unwrap(),CommitOutcome::CompareFailed);
  assert_eq!(db.commit_checked(publish,||panic!("stale membership publication reached pre-WAL callback")).unwrap(),CommitOutcome::CompareFailed);
  assert_eq!(db.read(Family::RaftLog,&key).unwrap(),Some(raw));
  assert_eq!(db.read(Family::HardState,state_model::SNAPSHOT_SELECTION_KEY).unwrap(),old_snapshot);
  let view=db.read_view().unwrap();assert!(matches!(recovery_floor_guard::selected(&view,Some(&place),member).unwrap(),Gate::Historical(_)));drop(view);
  drop(sm);drop(db);
 }
}
