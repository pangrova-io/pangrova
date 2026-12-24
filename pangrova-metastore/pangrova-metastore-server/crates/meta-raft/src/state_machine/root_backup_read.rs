//! Actual dedicated provider reverse authorization in one fresh root
//! ReadIndex and one selected state view. The provider's TLS leaf comes from
//! the actual ingress; caller fields are exact claims, not grants.
use std::{io,sync::Arc};
use meta_protocol::{
    command_model::{InstantValue,MetaScopeRoute},state_model::GroupPlacementIdentity,
    root_directory_model::{RootActorRole,ROOT_DIRECTORY_SCOPE},snapshot_admin_role::{self,SnapshotArchiveAdminRole},
    storage_model::PersistedLogId,immutable_root_ref::{ImmutableObjectRef,ImmutableObjectTarget},
    receipt_archive_model::{control::{ArchiveAction,ArchiveControlCommand},root_backup::{BackupSlotKind,BackupDispatch,ProviderIdentity,ProviderAdmission,RootBackupTransfer,RootBackupAction,provider_claim_id},transfer::{ArchiveAuthority,SlotPhase}},
};
use meta_storage::{Family,ReadView};
use super::{StateMachine,apply_core::Selected,root_control_read::{CurrentRootActor,load_root_actor},root_recovery_local::{RootCaptureFacts,read_root_backup_authority,read_released_floor_authority},
    current_anchor_read::{with_verified_view,TrustedReadClock,ReadFailure},read_deadline::ReadDeadline};
use crate::codec::MetaConfig;
type ActualRaft=openraft::Raft<MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct BackupSlotClaim{
 pub route:MetaScopeRoute,pub sequence:u64,pub kind:BackupSlotKind,pub target:ImmutableObjectTarget,
 pub owner:ArchiveAuthority,pub absolute_deadline:InstantValue,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct BackupStartedClaim{pub slot:BackupSlotClaim,pub started_at:PersistedLogId}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct BackupVerifyClaim{
 pub started:BackupStartedClaim,pub acknowledged_at:PersistedLogId,pub original:ImmutableObjectRef,
 pub required_through:InstantValue,pub admission:ProviderAdmission,pub current_owner:ArchiveAuthority,pub absolute_deadline:InstantValue,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct BackupRangeClaim{
 pub route:MetaScopeRoute,pub manifest_sha256:[u8;32],pub original:ImmutableObjectRef,
 pub absolute_deadline:InstantValue,pub offset:u64,pub length:u64,pub required_through:InstantValue,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum BackupAuthorityClaim{
 Preflight{slot:BackupSlotClaim,expected_applied:PersistedLogId},
 Preview(BackupStartedClaim),Verify(BackupVerifyClaim),Read(BackupRangeClaim),
}
impl BackupAuthorityClaim{
 pub fn route(&self)->&MetaScopeRoute{match self{Self::Preflight{slot,..}=>&slot.route,Self::Preview(v)=>&v.slot.route,Self::Verify(v)=>&v.started.slot.route,Self::Read(v)=>&v.route}}
 pub fn absolute_deadline(&self)->InstantValue{match self{Self::Preflight{slot,..}=>slot.absolute_deadline,Self::Preview(v)=>v.slot.absolute_deadline,Self::Verify(v)=>v.absolute_deadline,Self::Read(v)=>v.absolute_deadline}}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct BackupAuthorityObservation{
 pub applied:PersistedLogId,pub expires_at:InstantValue,pub provider:ProviderIdentity,
 pub provider_logical_id:String,pub provider_process_incarnation:String,pub preview_claim_id:Option<[u8;32]>,
}
pub(crate) struct AuthorizedBackupOperation{pub observation:BackupAuthorityObservation,pub(crate) admission:Option<ArchiveControlCommand>}
fn provider(a:&CurrentRootActor)->ProviderIdentity{ProviderIdentity{certificate_sha256:a.enrollment.certificate_sha256,enrollment_revision:a.enrollment_revision,enrollment_sha256:a.enrollment_sha256,process_sha256:a.permanent_process_sha256}}
fn actual_owner(f:&RootCaptureFacts)->ArchiveAuthority{ArchiveAuthority{actor:f.actor.clone(),credential_sha256:f.credential,scoped_role_sha256:f.role_sha256}}
fn load_backup(view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId)->io::Result<(u64,RootBackupTransfer)>{
 let raw=view.read(Family::State,&meta_protocol::receipt_archive_model::root_backup::root_backup_key(selected.generation).map_err(err)?).map_err(err)?.ok_or_else(||err("original root backup state absent"))?;
 let(rev,backup)=RootBackupTransfer::decode(&raw).map_err(err)?;backup.require_applied(rev,applied).map_err(err)?;Ok((rev,backup))
}
fn role_credential(view:&ReadView<'_>,selected:&Selected)->io::Result<[u8;32]>{
 let key=snapshot_admin_role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?;
 let raw=view.read(Family::State,&key).map_err(err)?.ok_or_else(||err("original root backup role absent"))?;
 Ok(SnapshotArchiveAdminRole::decode(&raw).map_err(err)?.credential_sha256)
}
fn require_start<'a>(facts:&'a RootCaptureFacts,started:&BackupStartedClaim)->io::Result<&'a meta_protocol::receipt_archive_model::root_backup::RootBackupSlot>{
 let a=facts.backup.attempt.as_ref().ok_or_else(||err("original root backup attempt absent"))?;
 if a.sequence!=started.slot.sequence||facts.route!=started.slot.route{return Err(err("original root backup route/sequence changed"))}
 let slot=match started.slot.kind{BackupSlotKind::Manifest=>&a.manifest,BackupSlotKind::Content=>&a.content};
 if slot.target()!=&started.slot.target||match &slot.slot.phase{
  SlotPhase::Started(starter)|SlotPhase::Acknowledged(starter,_)|SlotPhase::Verified(starter,_,_)=>starter!=&started.slot.owner,
  SlotPhase::Reserved=>true,
 }{return Err(err("original root backup target or original starter changed"))}
 let start=match &slot.dispatch{BackupDispatch::Started{start_log}=>*start_log,BackupDispatch::ProviderAdmitted(v)=>v.start_log,BackupDispatch::Unstarted=>return Err(err("original root backup slot has not STARTED"))};
 if start!=started.started_at||slot.started_deadline!=Some(started.slot.absolute_deadline){return Err(err("original root backup START full identity/deadline changed"))}Ok(slot)
}
pub(crate) async fn read_current_backup_authority(raft:&ActualRaft,local:GroupPlacementIdentity,claim:BackupAuthorityClaim,
 provider_certificate:[u8;32],original_peer_certificate:[u8;32],snapshot:meta_protocol::snapshot_model::SnapshotLimits,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
 ->Result<AuthorizedBackupOperation,ReadFailure>{
 if claim.route().scope_id!=ROOT_DIRECTORY_SCOPE||claim.route().cluster_incarnation!=local.cluster_incarnation||
    claim.route().group_id!=local.group_id||claim.absolute_deadline()!=deadline.absolute||provider_certificate==original_peer_certificate||original_peer_certificate==[0;32]{return Err(ReadFailure::PermissionDenied)}
 let cut=with_verified_view(raft,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let route=claim.route();
  let provider_actor=match load_root_actor(inner,view,selected,cluster,group,applied,observed,route,provider_certificate,RootActorRole::BackupProvider)?{
   Ok(v)=>v,Err(e)=>return Ok(Err(e)),
  };
  if provider_actor.enrollment.allowed_scopes.as_slice()!=[ROOT_DIRECTORY_SCOPE.to_vec()]{return Ok(Err(ReadFailure::PermissionDenied))}
  let provider=provider(&provider_actor);
  let(backup_revision,backup)=load_backup(view,selected,applied)?;
  if let Some(attempt)=&backup.attempt{attempt.capture.require_manifest(&attempt.canonical_manifest,snapshot,&cluster,&group).map_err(err)?;}
  // Explicit manifest selection, not historical root release status. The
  // previous proven floor remains readable while a new scope backup proceeds.
  let released=if let BackupAuthorityClaim::Read(read)=&claim{
   let raw=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(err)?.ok_or_else(||err("original root marker absent"))?;
   let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
   if marker.retention_released.is_some(){
    let key=meta_protocol::group_recovery_floor::group_recovery_floor_key(selected.generation).map_err(err)?;
    let raw=view.read(Family::State,&key).map_err(err)?.ok_or_else(||err("original proven floor absent"))?;
    let floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&raw).map_err(err)?;floor.require_applied(applied).map_err(err)?;
    floor.backup.original_refs().0.content_sha256==read.manifest_sha256
   }else{false}
  }else{false};

  let(target,seq,credential)=match &claim{
    BackupAuthorityClaim::Preflight{expected_applied,..}=>(*expected_applied,None,original_peer_certificate),
    BackupAuthorityClaim::Preview(v)=>{let Some(a)=backup.attempt.as_ref()else{return Ok(Err(ReadFailure::PermissionDenied))};(a.capture.applied,Some(v.slot.sequence),original_peer_certificate)},
    BackupAuthorityClaim::Verify(v)=>{let Some(a)=backup.attempt.as_ref()else{return Ok(Err(ReadFailure::PermissionDenied))};(a.capture.applied,Some(v.started.slot.sequence),original_peer_certificate)},
    BackupAuthorityClaim::Read(read)=>{
      let(target,sequence)=if released{(applied,None)}else if let Some(a)=backup.attempt.as_ref(){
        if read.manifest_sha256!=a.capture.manifest_sha256||!matches!(a.manifest.slot.phase,SlotPhase::Verified(..))||!matches!(a.content.slot.phase,SlotPhase::Verified(..)){return Ok(Err(ReadFailure::PermissionDenied))}
        (a.capture.applied,Some(a.sequence))
      }else{let Some(b)=backup.completed.as_ref()else{return Ok(Err(ReadFailure::PermissionDenied))};if b.proof.original_refs().0.content_sha256!=read.manifest_sha256{return Ok(Err(ReadFailure::PermissionDenied))}(b.proof.applied(),None)};
      (target,sequence,role_credential(view,selected)?)
    },
  };
  let facts=if released{read_released_floor_authority(inner,view,selected,&local,credential,observed,inner.entry_limits.membership)?}
    else if matches!(&claim,BackupAuthorityClaim::Verify(_)){
     super::root_recovery_local::read_known_ack_recovery_authority(inner,view,selected,&local,credential,observed,inner.entry_limits.membership,target,seq.ok_or_else(||err("known ACK sequence absent"))?)?
    }else{read_root_backup_authority(inner,view,selected,&local,credential,observed,inner.entry_limits.membership,target,seq)?};
  if facts.route!=*route||facts.backup!=backup||facts.applied!=applied{return inner.corrupt("provider root selected cut inconsistent")}
  let expires_at=facts.expires_at.min(claim.absolute_deadline());
  if expires_at<=observed{return Ok(Err(ReadFailure::DeadlineExceeded))}
  let owner=actual_owner(&facts);let mut preview_claim_id=None;let mut admission=None;
  match &claim{
   BackupAuthorityClaim::Preflight{slot,expected_applied}=>{
    if slot.owner!=owner||!expected_applied.at_or_before(applied)||slot.target.content_sha256==[0;32]{return Ok(Err(ReadFailure::PermissionDenied))}
    let maximum=match slot.kind{BackupSlotKind::Manifest=>snapshot.max_manifest_bytes as u64,BackupSlotKind::Content=>snapshot.max_stream_bytes};
    slot.target.validate(maximum).map_err(err)?;
    facts.transfer.require_next_root_backup_target(slot.sequence,slot.kind,&slot.target,facts.archive_limits().max_object_bytes).map_err(err)?;
   },
   BackupAuthorityClaim::Preview(v)=>{
    if v.slot.owner!=owner{return Ok(Err(ReadFailure::PermissionDenied))}
    let slot=require_start(&facts,v)?;
    if !matches!(slot.slot.phase,SlotPhase::Started(_))||!matches!(slot.dispatch,BackupDispatch::Started{..}){return Ok(Err(ReadFailure::PermissionDenied))}
    let claim_id=provider_claim_id(&facts.transfer,v.slot.sequence,v.slot.kind,v.started_at,&provider).map_err(err)?;
    let action=ArchiveAction::RootBackup(RootBackupAction::ProviderAdmit{sequence:v.slot.sequence,kind:v.slot.kind,start_log:v.started_at,
        provider_certificate_sha256:provider.certificate_sha256,provider_enrollment_revision:provider.enrollment_revision,claim_id});
    admission=Some(ArchiveControlCommand::new(route.clone(),provider_actor.activation_version,observed,
        facts.archive_root_sha256,facts.policy_sha256,&owner,&action,facts.archive_limits()).map_err(err)?);
    preview_claim_id=Some(claim_id);
   },
   BackupAuthorityClaim::Verify(v)=>{
    if v.current_owner!=owner||facts.backup.attempt.as_ref().is_none_or(|a|a.holder!=owner){return Ok(Err(ReadFailure::PermissionDenied))}
    let slot=require_start(&facts,&v.started)?;
    let BackupDispatch::ProviderAdmitted(admitted)=&slot.dispatch else{return Ok(Err(ReadFailure::PermissionDenied))};
    let original=match &slot.slot.phase{SlotPhase::Acknowledged(_,o)|SlotPhase::Verified(_,o,_)=>o,_=>return Ok(Err(ReadFailure::PermissionDenied))};
    let Some(a)=facts.backup.attempt.as_ref()else{return Ok(Err(ReadFailure::PermissionDenied))};
    // Exact full ACK LogId is bound by durable slot owner; never infer from
    // current HEAD, another member, or latest receipt.
    if admitted!=&v.admission||original!=&v.original||
      slot.acknowledged_at!=Some(v.acknowledged_at)||!admitted.admitted_log.at_or_before(v.acknowledged_at)||admitted.admitted_log.index>=v.acknowledged_at.index||
      v.acknowledged_at.index>backup_revision||!v.acknowledged_at.at_or_before(applied)||v.required_through!=a.capture.required_through{
      return Ok(Err(ReadFailure::PermissionDenied))
    }
   },
   BackupAuthorityClaim::Read(v)=>{
    let (manifest_sha,manifest_ref,content_ref,retained)=if released{
      let Some(floor)=facts.floor.as_ref()else{return Ok(Err(ReadFailure::PermissionDenied))};
      let(m,c)=floor.backup.original_refs();(m.content_sha256,m,c,floor.backup.minimum_retained_through())
    }else if let Some(a)=facts.backup.attempt.as_ref(){
      // Exact both-Verified original slots before Finish, no partial/unknown
      // object authorization. All original full IDs were verified by canonical
      // RootBackupTransfer.require_applied and the current selected owner.
      let(SlotPhase::Verified(_,m,mr),SlotPhase::Verified(_,c,cr))=(&a.manifest.slot.phase,&a.content.slot.phase)else{return Ok(Err(ReadFailure::PermissionDenied))};
      (a.capture.manifest_sha256,m,c,mr.retained_through.min(cr.retained_through))
    }else{
      let Some(b)=facts.completed.as_ref()else{return Ok(Err(ReadFailure::PermissionDenied))};let(m,c)=b.proof.original_refs();
      (m.content_sha256,m,c,b.proof.minimum_retained_through())
    };
    if !facts.group.replica_nodes.iter().any(|n|n.voter&&n.peer_certificate_sha256==original_peer_certificate)||
     v.manifest_sha256!=manifest_sha||(v.original!=*manifest_ref&&v.original!=*content_ref)||
     v.required_through<facts.required_horizon||v.required_through>retained||
     v.length==0||v.offset.checked_add(v.length).is_none_or(|end|end>v.original.size_bytes as u64){
      return Ok(Err(ReadFailure::PermissionDenied))
    }
   },
  }
  Ok(Ok(AuthorizedBackupOperation{observation:BackupAuthorityObservation{applied,expires_at,provider,
      provider_logical_id:provider_actor.enrollment.logical_id,provider_process_incarnation:provider_actor.enrollment.process_incarnation,preview_claim_id},admission}))
 }).await?;
 Ok(cut.value)
}
