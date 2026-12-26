//! Exactly one next action from a fully authorized current root ReadIndex.
//! No user-supplied authority, separate durable state or remote I/O.
use crate::replica::{
    authority::selection::decode_scope,
    read::deadline::{ReadDeadline, RecoveryMaintenanceWindow},
    read::with_verified_view,
    root::control::load_root_actor,
    TrustedReadClock,
};
use crate::ActualRaft;
use meta_protocol::{
    command::TypedCommand,
    group::floor::advance::{
        FloorAdvanceAction, FloorAdvanceAttempt, FloorAdvanceCommand, GroupRecoveryPending,
        PriorRecoveryFloor,
    },
    group::floor::GroupRecoveryFloor,
    receipt::archive::transfer::ArchiveAuthority,
    root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    root::scope::scope_recovery_pending_key,
    scope::recovery::slots::{RecoveryGrantSlots, RecoveryRoleSlots, RecoveryVersionUse},
    snapshot::grant,
    snapshot::role::{
        self, GrantAction, GrantIntent, GrantSnapshotInstallCommand, RoleAction, RoleIntent,
        ScopedAdminRoleCommand, INSTALL, RETENTION,
    },
    state::{self, AnchorState},
    storage::PersistedLogId,
};
use meta_storage::Family;
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
/// Local construction is permitted only for the exact selected empty root.
/// This helper accepts no external proof or arbitrary provider address.
fn renewal_evidence(
    archive: &meta_protocol::receipt::archive::ArchiveRoot,
    limits: meta_protocol::receipt::archive::ArchiveLimits,
) -> io::Result<meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence> {
    if archive.scope_id != ROOT_DIRECTORY_SCOPE || archive.count != 0 {
        return Err(err(
            "root maintenance renewal requires actual immutable archive nonmembership evidence",
        ));
    }
    archive.empty_admission_evidence(limits).map_err(err)
}
pub(in crate::replica) fn selected_renewal_evidence(
    inner: &crate::replica::apply::Inner,
    view: &meta_storage::ReadView<'_>,
    selected: &crate::replica::apply::Selected,
    applied: PersistedLogId,
) -> io::Result<meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence> {
    let (archive, limits) =
        crate::replica::root::control::archive_cut(inner, view, selected, applied)?;
    renewal_evidence(&archive, limits)
}
pub(crate) enum NextFloorMaintenance {
    NoFloor,
    NotDue,
    Ready,
    Submit(TypedCommand),
}
pub(crate) async fn next(
    raft: &ActualRaft,
    credential: [u8; 32],
    force: bool,
    window: RecoveryMaintenanceWindow,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> io::Result<NextFloorMaintenance> {
    let cut=with_verified_view(raft,deadline,clock,move|inner,view,selected,cluster,group,applied,now|{
  let g=selected.generation;
  let need=|family,key:&[u8]|view.read(family,key).map_err(err)?.ok_or_else(||err("exact maintenance state absent"));
  let Some(d)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Err(err("current root route absent"))};
  let route=d.binding().map_err(err)?;
  let actor=load_root_actor(inner,view,selected,cluster,group,applied,now,&route,credential,RootActorRole::Administrator)?.map_err(|e|err(format!("current maintenance administrator denied: {e:?}")))?;
  let marker=RootGenesisCommitment::decode(&need(Family::HardState,ROOT_GENESIS_KEY)?).map_err(err)?;
  if marker.retention_released.is_none(){return Ok(Ok(NextFloorMaintenance::NoFloor))}
  let fr=need(Family::State,&meta_protocol::group::floor::group_recovery_floor_key(g).map_err(err)?)?;
  let floor=GroupRecoveryFloor::decode(&fr).map_err(err)?;floor.require_applied(applied).map_err(err)?;
  let pending_raw=view.read(Family::State,&scope_recovery_pending_key(g).map_err(err)?).map_err(err)?;
  let pending=pending_raw.as_deref().map(GroupRecoveryPending::decode).transpose().map_err(err)?;
  if matches!(pending,Some(GroupRecoveryPending::ScopeProvision(_))){return Ok(Ok(NextFloorMaintenance::Ready))}
  let root_role_key=role::role_key(g,ROOT_DIRECTORY_SCOPE).map_err(err)?;
  let roles=RecoveryRoleSlots::decode(&need(Family::State,&root_role_key)?).map_err(err)?;
  let original=if roles.ordinary.is_some(){roles.root_ordinary().map_err(err)?}else{roles.current.as_ref().filter(|v|v.usage==RecoveryVersionUse::Ordinary).ok_or_else(||err("current original root maintenance role absent"))?};
  let anchor_key=state::authoritative_anchor_key(g,&original.record.actor.execution_id).map_err(err)?;
  let(ar,anchor)=AnchorState::decode(&need(Family::State,&anchor_key)?).map_err(err)?;if ar>applied.index{return inner.corrupt("future root maintenance anchor")}
  let(cr,clock_floor)=state::decode_clock(&need(Family::State,&state::clock_key(g,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;if cr>applied.index{return inner.corrupt("future root maintenance clock")}
  let (role,role_sha,facts)=meta_state_machine::snapshot::require_current_admin(view,g,&route,&original.record.actor,&anchor,credential,INSTALL|RETENTION,applied,inner.entry_limits.membership,clock_floor,now,&mut meta_state_machine::snapshot::AdminPreimages::default())?.ok_or_else(||err("current root maintenance role unavailable; explicit signed recovery required"))?;
  let owner=ArchiveAuthority{actor:role.actor,credential_sha256:credential,scoped_role_sha256:role_sha};
  let absolute=deadline.absolute_deadline();
  let renew_before=window.due_before(now).map_err(|_|err("root maintenance renewal horizon"))?;
  // Physical immutable custody and current authorization are separate
  // finite cutoffs; neither a long WORM nor a still-live credential
  // permits delaying the next complete operation past the other.
  let due=force||window.requires_refresh(now,floor.retained_through,floor.authorization_valid_through,floor.invalidated_at.is_some()).map_err(|_|err("root maintenance custody horizon"))?;
  let new_floor_window=window.extend(absolute).map_err(|_|err("root maintenance next authorization horizon"))?;
  let renew_role=roles.ordinary.is_some()&&original.record.expires_at<=if due{new_floor_window}else{renew_before};
  if pending.is_none()&&!due&&!renew_role{return Ok(Ok(NextFloorMaintenance::NotDue))}

  if anchor.anchor.expires_at<=if due&&pending.is_none(){new_floor_window}else{renew_before}{
   // Only the actual still-live root anchor may be renewed. Bind operation
   // identity to the actual selected previous anchor version, never guess.
   use sha2::{Digest,Sha256};
   use meta_protocol::root::anchor::{RootRecoveryAnchorAction,RootRecoveryAnchorCommand,RootRecoveryAnchorIntent,MAX_ROOT_RECOVERY_LEASE_MILLIS};
   let mut hash=Sha256::new();hash.update(b"PANGROVA-META-FLOOR-ANCHOR-RENEW-V1\0");hash.update(credential);hash.update(anchor.version.to_be_bytes());
   let intent=RootRecoveryAnchorIntent{operation_id:hash.finalize().to_vec(),administrator_certificate:credential,administrator_revision:actor.enrollment_revision,absolute_deadline:absolute,lease_millis:MAX_ROOT_RECOVERY_LEASE_MILLIS,action:RootRecoveryAnchorAction::Renew{expected_token:owner.actor.fencing_token}};
   let evidence=selected_renewal_evidence(inner,view,selected,applied)?;
   let command=RootRecoveryAnchorCommand::from_intent(&intent,route,now,actor.activation_version,Some(evidence)).map_err(err)?;
   return Ok(Ok(NextFloorMaintenance::Submit(TypedCommand::RootRecoveryAnchor(command))))
  }
  // After first promotion the root ordinary role is separate from all
  // current recovery-qualified slots. Refresh it without rotating old floor.
  if pending.is_none()&&renew_role{
   let intent=RoleIntent{route,issuer_credential:credential,expected_role:Some(role_sha),deadline:absolute,action:RoleAction::Issue{actor:owner.actor,capabilities:INSTALL|RETENTION,expires_at:anchor.anchor.expires_at}};
   return Ok(Ok(NextFloorMaintenance::Submit(TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(intent,now,actor.activation_version).map_err(err)?))))
  }
  let Some(GroupRecoveryPending::FloorAdvance(pending))=pending else{
   if !due{return Ok(Ok(NextFloorMaintenance::NotDue))}
   let command=FloorAdvanceCommand::new(route,now,&owner,&FloorAdvanceAction::Begin{expected_prior:PriorRecoveryFloor::from_selected(&floor,&fr).map_err(err)?}).map_err(err)?;
   return Ok(Ok(NextFloorMaintenance::Submit(TypedCommand::FloorAdvance(command))))
  };
  if pending.issuer!=owner||pending.prior.require_selected(&floor,&fr).is_err(){return Err(err("maintenance pending is held after authority/floor change; exact explicit cancel or signed recovery required"))}
  let attempt=FloorAdvanceAttempt::from_pending(&pending).map_err(err)?;
  let routes=meta_state_machine::recovery::floor::read_floor_scope_routes(view,g,applied,&route,now)?.ok_or_else(||err("current complete active scope roster unavailable"))?;
  let expires=anchor.anchor.expires_at;
  window.require_next_authorization(expires,absolute).map_err(|_|err("current pending recovery anchor cannot cover next complete maintenance window"))?;
  let max_index=pending.created.index.checked_add(marker.unreleased_max_log_entries).ok_or_else(||err("maintenance maximum target index overflow"))?;
  let maximum=PersistedLogId{term:applied.term,node_id:applied.node_id,index:max_index};
  // Each iteration returns a single missing exact slot, after reselecting
  // all state. Existing pending slots are not renewed/overwritten after START.
  for target_route in routes{
   let key=role::role_key(g,&target_route.scope_id).map_err(err)?;
   let cell=view.read(Family::State,&key).map_err(err)?.map(|r|RecoveryRoleSlots::decode(&r)).transpose().map_err(err)?;
   let existing=cell.as_ref().and_then(|c|c.pending.as_ref());
   let Some(existing)=existing else{
    let intent=RoleIntent{route:target_route,issuer_credential:credential,expected_role:None,deadline:absolute,action:RoleAction::IssueFloorAdvance{attempt:attempt.clone(),actor:owner.actor.clone(),expires_at:expires}};
    return Ok(Ok(NextFloorMaintenance::Submit(TypedCommand::SnapshotArchiveAdminRole(ScopedAdminRoleCommand::new(intent,now,1).map_err(err)?))))
   };
   if existing.usage!=RecoveryVersionUse::PendingAdvance(attempt.clone())||!existing.record.active||existing.record.actor!=owner.actor||existing.record.credential_sha256!=credential||existing.record.expires_at<=now||!existing.record.issued_at.at_or_before(applied){return Err(err("existing exact pending maintenance role is stale; no silent rotation"))}
   let role_sha=existing.record_sha256().map_err(err)?;
   for member in facts.group.replica_nodes.iter().filter(|n|n.voter){
    let key=grant::grant_key(g,&target_route.scope_id,member.placement.node_id).map_err(err)?;
    let cell=view.read(Family::State,&key).map_err(err)?.map(|r|RecoveryGrantSlots::decode(&r)).transpose().map_err(err)?;
    let old=cell.as_ref().and_then(|c|c.pending.as_ref());
    if let Some(v)=old{
     if v.usage!=RecoveryVersionUse::PendingAdvance(attempt.clone())||!v.record.active||v.record.route!=target_route||v.record.target!=member.placement||v.record.actor!=owner.actor||v.record.credential_sha256!=credential||v.record.original_authority_sha256!=role_sha||v.record.expires_at<=now||!v.record.issued_log.at_or_before(applied)||!applied.at_or_before(v.record.maximum_target_log){return Err(err("existing exact pending maintenance grant is stale; no silent rotation"))}
     continue
    }
    let intent=GrantIntent{route:target_route.clone(),target:member.placement.clone(),actor:owner.actor.clone(),credential,expected_role:role_sha,expected_grant:None,deadline:absolute,action:GrantAction::IssueFloorAdvance{attempt:attempt.clone(),maximum_target:maximum,expires_at:existing.record.expires_at}};
    return Ok(Ok(NextFloorMaintenance::Submit(TypedCommand::SnapshotInstallGrant(GrantSnapshotInstallCommand::new(intent,now,1).map_err(err)?))))
   }
  }
  Ok(Ok(NextFloorMaintenance::Ready))
 }).await.map_err(|e|err(format!("current floor maintenance ReadIndex unavailable: {e:?}")))?;
    Ok(cut.value)
}

#[cfg(test)]
mod renewal_tests {
    use super::*;
    #[test]
    fn original_root_renewal_refuses_nonempty_local_shortcut() {
        use meta_protocol::receipt::archive::{ArchiveLimits, ArchiveRoot};
        let limits = ArchiveLimits {
            max_object_bytes: 1024 * 1024,
            max_receipt_payload: 32768,
            max_roster_anchors: 4,
            max_leaf_bytes: 65536,
        };
        let mut root = ArchiveRoot::empty(ROOT_DIRECTORY_SCOPE.to_vec()).unwrap();
        assert!(renewal_evidence(&root, limits).is_ok());
        // Deliberately malformed claimed nonempty root: never turn even this
        // unqualified nonempty cut into an inferred local empty proof.
        root.count = 1;
        assert!(renewal_evidence(&root, limits).is_err());
    }
}
