//! Exact read-only selected root administrator's role/grant slot observation.
//! No role is minted, no missing observation proves an earlier proposal can
//! never commit, and a pending recovery attempt must be named exactly.
use crate::replica::{
    authority::selection::{decode_group, decode_scope, exact_membership},
    read::deadline::ReadDeadline,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
    root::control::load_root_actor,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    group::floor::advance::{FloorAdvanceAttempt, GroupRecoveryPending},
    root::directory::{self, RootActorRole, RouteState},
    root::scope::scope_recovery_pending_key,
    scope::recovery::slots::{
        RecoveryAttemptIdentity, RecoveryGrantSlots, RecoveryRoleSlots, RecoveryVersionUse,
    },
    snapshot::grant,
    snapshot::role,
    state::GroupPlacementIdentity,
    storage::PersistedLogId,
};
use meta_storage::Family;
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootSnapshotPendingAttempt {
    Scope(RecoveryAttemptIdentity),
    Floor(FloorAdvanceAttempt),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootSnapshotSlot {
    Role,
    Grant(GroupPlacementIdentity),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootSnapshotVersionDetails {
    Role {
        capabilities: u8,
    },
    Grant {
        target: GroupPlacementIdentity,
        maximum_target: PersistedLogId,
        role_sha256: [u8; 32],
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootSnapshotSlotVersion {
    pub sha256: [u8; 32],
    pub issued: PersistedLogId,
    pub changed: PersistedLogId,
    pub expires_at: InstantValue,
    pub active: bool,
    pub credential: [u8; 32],
    pub usage: RecoveryVersionUse,
    pub details: RootSnapshotVersionDetails,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootSnapshotSlotObservation {
    pub route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub slot: RootSnapshotSlot,
    pub current: Option<RootSnapshotSlotVersion>,
    pub pending: Option<RootSnapshotSlotVersion>,
    pub ordinary_scoped: Option<RootSnapshotSlotVersion>,
    pub scoped_archive: Option<meta_state_machine::snapshot::ScopedArchiveSelection>,
}
pub(crate) async fn read_slot(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    target: MetaScopeRoute,
    slot: RootSnapshotSlot,
    expected_attempt: Option<RootSnapshotPendingAttempt>,
    include_archive_selection: bool,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<RootSnapshotSlotObservation, ReadFailure> {
    let cut=with_verified_view(root,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=load_root_actor(inner,view,selected,cluster,group,applied,observed,&root_route,certificate,RootActorRole::Administrator)?{return Ok(Err(e))}
  if target.cluster_incarnation!=root_route.cluster_incarnation||target.group_id!=root_route.group_id{return Ok(Err(ReadFailure::StaleRoute))}
  let Some(route)=decode_scope(inner,view,selected,&target.scope_id,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};if route.binding().map_err(err)?!=target||route.transfer_id.is_some()||!matches!(route.state,RouteState::Active|RouteState::Provisioning){return Ok(Err(ReadFailure::StaleRoute))}
  if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&target)?{return Ok(Err(e))}
  let Some(descriptor)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};if let Err(e)=exact_membership(selected,&descriptor,cluster,group,applied){return Ok(Err(e))}
  let pending_key=scope_recovery_pending_key(selected.generation).map_err(err)?;let pending=view.read(Family::State,&pending_key).map_err(err)?.map(|raw|GroupRecoveryPending::decode(&raw)).transpose().map_err(err)?;
  let attempt=match &pending{None=>None,Some(GroupRecoveryPending::ScopeProvision(p))=>{
   if !p.created.at_or_before(applied)||p.membership!=descriptor.membership_log_id{return Ok(Err(ReadFailure::StaleRoute))}
   let Some(pd)=decode_scope(inner,view,selected,&p.route.scope_id,cluster,applied)?else{return inner.corrupt("pending recovery scope absent from directory")};
   let key=directory::group_key(selected.generation,group).map_err(err)?;let Some(raw)=view.read(Family::State,&key).map_err(err)?else{return inner.corrupt("pending recovery group absent")};
   if p.require_route(&pd,&descriptor,&raw,applied).is_err(){return Ok(Err(ReadFailure::StaleRoute))}
   Some(RootSnapshotPendingAttempt::Scope(RecoveryAttemptIdentity{pending_scope_id:p.route.scope_id.clone(),created:p.created}))
  },Some(GroupRecoveryPending::FloorAdvance(p))=>{
   if !p.created.at_or_before(applied)||p.membership!=descriptor.membership_log_id||p.route!=root_route{return Ok(Err(ReadFailure::StaleRoute))}
   Some(RootSnapshotPendingAttempt::Floor(FloorAdvanceAttempt::from_pending(p).map_err(err)?))
  }};
  if attempt!=expected_attempt{return Ok(Err(ReadFailure::StaleRoute))}
  if route.state==RouteState::Provisioning&&!matches!(&pending,Some(GroupRecoveryPending::ScopeProvision(p)) if p.route==target){return Ok(Err(ReadFailure::StaleRoute))}
  let g=selected.generation;
  // Ordinary historical slot reads do not need a live floor. An explicit
  // selection for a new archive issuer has a separate current-use bound.
  let (scoped_archive,expires)=if include_archive_selection{
   if slot!=RootSnapshotSlot::Role||route.state!=RouteState::Active||
      !meta_protocol::receipt::archive::safety::terminal_archive_scope(&target.scope_id){
    return Ok(Err(ReadFailure::PermissionDenied))
   }
   let until=match crate::replica::authority::selection::require_live_ordinary_floor(inner,view,observed)?{
    Ok((_,until))=>until,Err(e)=>return Ok(Err(e)),
   };
   let Some(selection)=meta_state_machine::snapshot::observe_scoped_archive_selection(
    view,g,&target,certificate,applied,observed,inner.entry_limits.membership)?else{return Ok(Err(ReadFailure::PermissionDenied))};
   (Some(selection),Some(until))
  }else{(None,None)};
  let (current,pending_version,ordinary_scoped)=match &slot{
   RootSnapshotSlot::Role=>{
    let Some(raw)=view.read(Family::State,&role::role_key(g,&target.scope_id).map_err(err)?).map_err(err)?else{if include_archive_selection{return Ok(Err(ReadFailure::Unavailable))}
     return Ok(Ok((RootSnapshotSlotObservation{route:target,applied,observed,slot,current:None,pending:None,ordinary_scoped:None,scoped_archive:None},None)))};let cell=RecoveryRoleSlots::decode(&raw).map_err(err)?;if !cell.revision.at_or_before(applied){return inner.corrupt("root snapshot role cell future")}
    let decode=|v:meta_protocol::scope::recovery::slots::RecoveryVersion<role::SnapshotArchiveAdminRole>|->io::Result<RootSnapshotSlotVersion>{let sha256=v.record_sha256().map_err(err)?;let r=v.record;if r.route!=target||!r.last_change.at_or_before(applied){return inner.corrupt("snapshot role identity/revision mismatch")}Ok(RootSnapshotSlotVersion{sha256,issued:r.issued_at,changed:r.last_change,expires_at:r.expires_at,active:r.active,credential:r.credential_sha256,usage:v.usage,details:RootSnapshotVersionDetails::Role{capabilities:r.capabilities}})};
    (cell.current.map(&decode).transpose()?,cell.pending.map(&decode).transpose()?,cell.ordinary.map(&decode).transpose()?)
   },RootSnapshotSlot::Grant(placement)=>{
    if !descriptor.replica_nodes.iter().any(|n|n.voter&&n.placement==*placement){return Ok(Err(ReadFailure::StaleRoute))}
    let Some(raw)=view.read(Family::State,&grant::grant_key(g,&target.scope_id,placement.node_id).map_err(err)?).map_err(err)?else{if include_archive_selection{return Ok(Err(ReadFailure::Unavailable))}
     return Ok(Ok((RootSnapshotSlotObservation{route:target,applied,observed,slot,current:None,pending:None,ordinary_scoped:None,scoped_archive:None},None)))};let cell=RecoveryGrantSlots::decode(&raw).map_err(err)?;if !cell.revision.at_or_before(applied){return inner.corrupt("root snapshot grant cell future")}
    let decode=|v:meta_protocol::scope::recovery::slots::RecoveryVersion<grant::SnapshotInstallGrant>|->io::Result<RootSnapshotSlotVersion>{let sha256=v.record_sha256().map_err(err)?;let r=v.record;if r.route!=target||r.target.node_id!=placement.node_id||r.target.cluster_incarnation!=target.cluster_incarnation||r.target.group_id!=target.group_id||!r.last_change_log.at_or_before(applied){return inner.corrupt("snapshot grant identity/revision mismatch")}Ok(RootSnapshotSlotVersion{sha256,issued:r.issued_log,changed:r.last_change_log,expires_at:r.expires_at,active:r.active,credential:r.credential_sha256,usage:v.usage,details:RootSnapshotVersionDetails::Grant{target:r.target,maximum_target:r.maximum_target_log,role_sha256:r.original_authority_sha256}})};
    (cell.current.map(&decode).transpose()?,cell.pending.map(&decode).transpose()?,cell.ordinary.map(&decode).transpose()?)
   },
  };
  if pending_version.as_ref().is_some_and(|v|match &v.usage{RecoveryVersionUse::Pending(a)=>attempt.as_ref()!=Some(&RootSnapshotPendingAttempt::Scope(a.clone())),RecoveryVersionUse::PendingAdvance(a)=>attempt.as_ref()!=Some(&RootSnapshotPendingAttempt::Floor(a.clone())),_=>true}){return inner.corrupt("snapshot slot pending attempt mismatch")}
  Ok(Ok((RootSnapshotSlotObservation{route:target,applied,observed,slot,current,pending:pending_version,ordinary_scoped,scoped_archive},expires)))
 }).await?;
    let (value, expires) = cut.value;
    if let Some(until) = expires {
        crate::replica::read::check_publication(deadline, clock.as_ref(), cut.observed, until)?
    }
    Ok(value)
}
