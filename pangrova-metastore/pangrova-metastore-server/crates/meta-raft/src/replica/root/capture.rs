//! Existing original root ReadIndex and exact local role/grant recheck,
//! followed by the same physical SnapshotOwner capture without selection.
use crate::replica::{
    read::deadline::{ReadDeadline, RecoveryMaintenanceWindow},
    read::with_verified_view,
    RootRecoveryCapture, TrustedReadClock,
};
use crate::ActualRaft;
use meta_protocol::state::GroupPlacementIdentity;
use std::{io, sync::Arc};
pub(crate) async fn capture_ready_root(
    raft: &ActualRaft,
    placement: &GroupPlacementIdentity,
    credential: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    window: RecoveryMaintenanceWindow,
    deadline: ReadDeadline,
    chunk: usize,
) -> io::Result<RootRecoveryCapture> {
    let local = placement.clone();
    let observed = with_verified_view(
        raft,
        deadline,
        clock.clone(),
        move |inner, view, selected, _, _, _, now| {
            let facts = crate::replica::root::recovery::read_root_capture_authority(
                inner,
                view,
                selected,
                &local,
                credential,
                now,
                inner.entry_limits.membership,
            )?;
            Ok(Ok(facts))
        },
    )
    .await
    .map_err(|e| {
        io::Error::other(format!(
            "actual root recovery ReadIndex authority unavailable: {e:?}"
        ))
    })?;
    let local = placement.clone();
    let retained_clock = clock.clone();
    let result = tokio::time::timeout_at(
        deadline.end,
        raft.with_state_machine(move |sm| {
            Box::pin(async move {
                sm.capture_root_recovery(
                    local,
                    credential,
                    observed.value,
                    retained_clock,
                    window,
                    deadline,
                    chunk,
                )
                .await
            })
        }),
    )
    .await
    .map_err(|_| io::Error::other("actual root recovery capture deadline"))?
    .map_err(|e| io::Error::other(e.to_string()))??;
    let now = clock.now()?;
    deadline
        .check(now, None)
        .map_err(|_| io::Error::other("root recovery capture reply deadline"))?;
    if now >= result.expires_at() {
        return Err(io::Error::other(
            "root recovery capture authority expired before reply",
        ));
    }
    Ok(result)
}

/// Actual durable status for explicit restart. A completed backup or released
/// floor is never replaced with a new captured operation.
#[derive(Clone)]
pub enum RootBackupRecoveryStatus {
    Idle,
    Active(crate::replica::RootBackupPlan),
    Completed {
        completed: meta_protocol::receipt::archive::backup::CompletedRootBackup,
        route: meta_protocol::command::MetaScopeRoute,
        group: meta_protocol::root::directory::GroupDescriptor,
        ready: meta_protocol::storage::PersistedLogId,
        expires: meta_protocol::command::InstantValue,
        floor_authorization: meta_protocol::command::InstantValue,
        pending: Option<meta_protocol::group::floor::advance::GroupRecoveryPending>,
        owner: meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    },
    Released(meta_protocol::storage::PersistedLogId),
}
pub(crate) async fn recovery_status(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    credential: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
    limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<RootBackupRecoveryStatus> {
    use meta_protocol::{
        receipt::archive::backup::{root_backup_key, RootBackupTransfer},
        root::directory::ROOT_DIRECTORY_SCOPE,
        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
        state,
    };
    use meta_storage::Family;
    let cut=with_verified_view(raft,deadline,clock,move|inner,view,selected,_,_,applied,now|{
  let need=|family,key:&[u8]|view.read(family,key).map_err(io::Error::other)?.ok_or_else(||io::Error::other("original root backup status state absent"));
  let marker=RootGenesisCommitment::decode(&need(Family::HardState,ROOT_GENESIS_KEY)?).map_err(io::Error::other)?;
  let pending=view.read(Family::State,&meta_protocol::root::scope::scope_recovery_pending_key(selected.generation).map_err(io::Error::other)?).map_err(io::Error::other)?.map(|raw|meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw).map_err(io::Error::other)).transpose()?;
  let floor=if let Some(release)=&marker.retention_released{
   if !release.released_at.at_or_before(applied){return inner.corrupt("root release beyond actual applied state")}
   let floor=meta_protocol::group::floor::GroupRecoveryFloor::decode(&need(Family::State,&meta_protocol::group::floor::group_recovery_floor_key(selected.generation).map_err(io::Error::other)?)?).map_err(io::Error::other)?;
   floor.require_applied(applied).map_err(io::Error::other)?;Some(floor)
  }else{if pending.is_some(){return inner.corrupt("scope pending before actual root release")}None};
  let ready=marker.ready.ok_or_else(||io::Error::other("original root Ready not applied"))?.ready_at;
  let (r,backup)=RootBackupTransfer::decode(&need(Family::State,&root_backup_key(selected.generation).map_err(io::Error::other)?)?).map_err(io::Error::other)?;
  backup.require_applied(r,applied).map_err(io::Error::other)?;
  if let Some(attempt)=&backup.attempt{
   let facts=crate::replica::root::recovery::read_known_ack_recovery_authority(inner,view,selected,&placement,credential,now,limits.membership,attempt.capture.applied,attempt.sequence)?;
   let qualified=facts.can_continue_original_capture(attempt);
   let facts=if qualified{crate::replica::root::recovery::read_root_backup_authority(inner,view,selected,&placement,credential,now,limits.membership,attempt.capture.applied,Some(attempt.sequence))?}else{facts};
   let(_,route,activation)=state::decode_route(&need(Family::State,&state::route_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(io::Error::other)?)?).map_err(io::Error::other)?;
   if route!=facts.route{return inner.corrupt("root active backup exact route differs")}
   return Ok(Ok(RootBackupRecoveryStatus::Active(crate::replica::RootBackupPlan::resume(facts,activation,limits,qualified)?)))
  }
  if let Some(completed)=backup.completed{
   use meta_protocol::receipt::archive::backup::BackupPurpose;
   let current=match (&completed.purpose,&pending,&floor){
    (BackupPurpose::InitialRoot,None,None)=>true,
    (BackupPurpose::ScopeRecovery(p),Some(meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(actual)),Some(_))=>p.pending_scope_id==actual.route.scope_id&&p.pending_created==actual.created,
    (BackupPurpose::FloorAdvance(p),Some(meta_protocol::group::floor::advance::GroupRecoveryPending::FloorAdvance(actual)),Some(_))=>p.created==actual.created&&p.prior==actual.prior,
    _=>false,
   };
   if current{
    let f=crate::replica::root::recovery::read_root_backup_authority(inner,view,selected,&placement,credential,now,limits.membership,completed.proof.applied(),None)?;
    let floor_authorization=f.next_floor_authorization_until();
    return Ok(Ok(RootBackupRecoveryStatus::Completed{completed,route:f.route,group:f.group,ready,expires:f.expires_at,floor_authorization,pending,owner:meta_protocol::receipt::archive::transfer::ArchiveAuthority{actor:f.actor,credential_sha256:credential,scoped_role_sha256:f.role_sha256}}))
   }
   if floor.as_ref().is_none_or(|f|f.backup!=completed.proof){return inner.corrupt("completed backup is neither current pending purpose nor exact prior proven floor")}
  }
  if let Some(floor)=floor{if pending.is_none(){return Ok(Ok(RootBackupRecoveryStatus::Released(floor.recorded_at)))}}
  // Current pending scope begins the next exact backup only after actual
  // capture-side role/grant validation. Never reuse or erase prior floor.
  Ok(Ok(RootBackupRecoveryStatus::Idle))
 }).await.map_err(|e|io::Error::other(format!("actual original root backup status unavailable: {e:?}")))?;
    Ok(cut.value)
}
