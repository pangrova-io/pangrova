//! Original root-only backup attempt, staged by the one existing ArchiveControl
//! and selected ApplyCore. No provider I/O, alternate commit or raw setter.
use std::io;
use meta_storage::{AtomicBatch,Family,ReadView};
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute,TypedResponse},root_directory_model::{self,ROOT_DIRECTORY_SCOPE,DirectoryBudget},root_genesis::{self,RootGenesisCommitment,RootGenesisHistory,RootGenesisBody},snapshot_admin_role::{SnapshotArchiveAdminRole,RootAdminFacts},snapshot_install_grant::{self,SnapshotInstallGrant},snapshot_model::SnapshotLimits,storage_model::PersistedLogId,state_model::{self,AnchorState},receipt_archive_model::{control::{ArchiveControlRejection,ArchiveControlOutcome},retention::ArchiveRetentionPolicy,transfer::{ArchiveAuthority,ArchiveTransferState},root_backup::{RootBackupAction,RootBackupTransfer,BackupCapture,root_backup_key}}};
use sha2::{Digest,Sha256};
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn sha(v:&[u8])->[u8;32]{Sha256::digest(v).into()}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(err)?.ok_or_else(||err("original root backup control state absent"))}
fn prior(rev:u64,applied:PersistedLogId)->io::Result<()>{if rev>applied.index{return Err(err("root backup original control revision exceeds applied"))}Ok(())}
pub(crate) fn stage(view:&ReadView<'_>,generation:u64,previous:PersistedLogId,applied:PersistedLogId,route:&MetaScopeRoute,clock:InstantValue,floor:InstantValue,
 policy:&ArchiveRetentionPolicy,transfer:&ArchiveTransferState,actor:&ArchiveAuthority,anchor:Option<&AnchorState>,admin:Option<&(SnapshotArchiveAdminRole,RootAdminFacts)>,admin_preimages:&mut super::AdminPreimages,
 action:&RootBackupAction,original:&[(&Vec<u8>,&Vec<u8>)],transfer_key:&[u8],clock_key:&[u8],anchor_raw:Option<(&Vec<u8>,&Vec<u8>)>,batch:&mut AtomicBatch,snapshot:SnapshotLimits,max_archive_object:u64)->io::Result<TypedResponse>{
 use ArchiveControlRejection::*;
 let revision=applied.index;let sequence=transfer.highwater;
 let denied=|reason|Ok(TypedResponse::ArchiveControl{applied_revision:revision,sequence,outcome:ArchiveControlOutcome::NotAdmitted(reason)});
 if route.scope_id!=ROOT_DIRECTORY_SCOPE||transfer.scope_id!=ROOT_DIRECTORY_SCOPE{return denied(StaleRoute)}
 let marker_raw=need(view,Family::HardState,root_genesis::ROOT_GENESIS_KEY)?;let marker=RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
 let Some(ready)=marker.ready.as_ref()else{return denied(ActorOrTransferUnavailable)};
 if marker.retention_released.is_some()||!ready.ready_at.at_or_before(previous){return denied(ActorOrTransferUnavailable)}
 let history_key=root_genesis::root_genesis_history_key(generation).map_err(err)?;
 let history_raw=need(view,Family::State,&history_key)?;let history=RootGenesisHistory::decode(&history_raw).map_err(err)?;history.require_applied(previous).map_err(err)?;
 if history.marker!=marker{return Err(err("root backup exact local marker/history mismatch"))}
 let body=RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
 let directory_key=root_directory_model::directory_budget_key(generation).map_err(err)?;let directory_raw=need(view,Family::State,&directory_key)?;
 let(rev,directory)=DirectoryBudget::decode(&directory_raw).map_err(err)?;prior(rev,previous)?;
 if directory.scopes!=1||directory.groups!=1||directory.transfers!=0{return denied(RetentionNotSafe)}
 let key=root_backup_key(generation).map_err(err)?;let raw=need(view,Family::State,&key)?;
 let(rev,current)=RootBackupTransfer::decode(&raw).map_err(err)?;prior(rev,previous)?;current.require_owner(transfer).map_err(err)?;current.require_applied(rev,previous).map_err(err)?;
 if !action.is_ack(){let Some((_,facts))=admin else{return denied(ActorOrTransferUnavailable)};if facts.group!=body.group||facts.root.stable_scope_id!=ROOT_DIRECTORY_SCOPE||facts.target.binding().map_err(err)?!=*route{return denied(ActorOrTransferUnavailable)}}
 let mut transfer_write=None;let mut selected_grants=Vec::new();
 let next=match action{
  RootBackupAction::Begin{manifest,content_sha256,required_through}=>{
   let Some(anchor)=anchor else{return denied(ActorOrTransferUnavailable)};let Some((role,facts))=admin else{return denied(ActorOrTransferUnavailable)};
   let capture=match BackupCapture::from_manifest(manifest,*content_sha256,*required_through,snapshot,&route.cluster_incarnation,&route.group_id){Ok(v)=>v,Err(_)=>return denied(InvalidProof)};
   if !capture.applied.at_or_before(previous)||!ready.ready_at.at_or_before(capture.applied)||capture.applied.index<=ready.ready_at.index||*required_through<policy.required_archive_horizon(clock).map_err(err)?{return denied(RetentionNotSafe)}
   // Every actual original voter already has a current committed local root
   // grant valid for the captured full LogId. Later peer evidence independently
   // verifies the exact immutable provider stream and local apply.
   if !require_capture_grants(view,generation,previous,route,clock,floor,actor,anchor,role,facts,ready.ready_at,capture.applied,&mut selected_grants)?{return denied(ActorOrTransferUnavailable)}
   match current.begin(transfer,actor.clone(),anchor,clock,capture,manifest.clone(),max_archive_object){Ok((n,t))=>{transfer_write=Some(t);Ok(n)},Err(e)=>Err(e)}
  },
  RootBackupAction::Claim{sequence}=>match anchor{Some(a)=>current.claim(transfer,actor.clone(),a,clock,*sequence),None=>return denied(ActorOrTransferUnavailable)},
  RootBackupAction::Start{sequence,kind,absolute_deadline}=>{let (Some(a),Some((role,facts)))=(anchor,admin)else{return denied(ActorOrTransferUnavailable)};if *absolute_deadline>role.expires_at{return denied(ActorOrTransferUnavailable)}let Some(attempt)=current.attempt.as_ref()else{return denied(ActorOrTransferUnavailable)};if !require_capture_grants(view,generation,previous,route,clock,floor,actor,a,role,facts,ready.ready_at,attempt.capture.applied,&mut selected_grants)?{return denied(ActorOrTransferUnavailable)}current.start(transfer,actor,a,clock,*sequence,*kind,*absolute_deadline,applied)},
  RootBackupAction::ProviderAdmit{sequence,kind,start_log,provider_certificate_sha256,provider_enrollment_revision,claim_id}=>{
   let Some(a)=anchor else{return denied(ActorOrTransferUnavailable)};
   let Some((role,facts))=admin else{return denied(ActorOrTransferUnavailable)};
   let Some(attempt)=current.attempt.as_ref()else{return denied(ActorOrTransferUnavailable)};
   if !require_capture_grants(view,generation,previous,route,clock,floor,actor,a,role,facts,ready.ready_at,attempt.capture.applied,&mut selected_grants)?{return denied(ActorOrTransferUnavailable)}
   let provider_key=root_directory_model::actor_enrollment_key(generation,*provider_certificate_sha256).map_err(err)?;
   let Some(provider_raw)=view.read(Family::State,&provider_key).map_err(err)?else{return denied(ActorOrTransferUnavailable)};
   let(pr,provider)=root_directory_model::RootActorEnrollment::decode(&provider_raw).map_err(err)?;prior(pr,previous)?;
   if provider.certificate_sha256!=*provider_certificate_sha256{return Err(err("root backup provider credential key mismatch"))}
   if !provider.active||provider.role!=root_directory_model::RootActorRole::BackupProvider||provider.cluster_incarnation!=route.cluster_incarnation||provider.root_authority_epoch!=route.authority_epoch||provider.registry_authority_epoch!=route.authority_epoch||pr!=*provider_enrollment_revision||provider.allowed_scopes.as_slice()!=[ROOT_DIRECTORY_SCOPE.to_vec()]{return denied(ActorOrTransferUnavailable)}
   let process=root_directory_model::RootActorProcess::for_actor(&provider).map_err(err)?;let process_key=process.key(generation).map_err(err)?;
   let process_raw=need(view,Family::State,&process_key)?;let(rev,actual)=root_directory_model::RootActorProcess::decode(&process_raw).map_err(err)?;prior(rev,previous)?;
   if actual!=process{return Err(err("root backup provider current permanent process index mismatch"))}
   let provider=meta_protocol::receipt_archive_model::root_backup::ProviderIdentity{certificate_sha256:*provider_certificate_sha256,enrollment_revision:pr,enrollment_sha256:sha(&provider_raw),process_sha256:sha(&process_raw)};
   // Actual fixed host verifies the real mTLS BackupProvider identity and
   // permits physical PUT only for the same first-known CAS request. The
   // durable stage itself never returns replay success for an admission.
   selected_grants.push((provider_key,provider_raw));selected_grants.push((process_key,process_raw));
   current.admit_provider(transfer,actor,a,clock,*sequence,*kind,*start_log,provider,*claim_id,applied)
  },
  RootBackupAction::Acknowledge{sequence,kind,claim,original}=>current.acknowledge(transfer,actor,*sequence,*kind,claim,original.clone(),applied),
  RootBackupAction::Confirm{sequence,kind,original,observed_sha256,retention}=>match anchor{Some(a)=>current.confirm(transfer,actor,a,clock,*sequence,*kind,original,*observed_sha256,retention.clone(),applied),None=>return denied(ActorOrTransferUnavailable)},
  RootBackupAction::Finish{sequence,manifest,proof}=>{let (Some(a),Some((role,facts)))=(anchor,admin)else{return denied(ActorOrTransferUnavailable)};let Some(attempt)=current.attempt.as_ref()else{return denied(ActorOrTransferUnavailable)};if !require_capture_grants(view,generation,previous,route,clock,floor,actor,a,role,facts,ready.ready_at,attempt.capture.applied,&mut selected_grants)?{return denied(ActorOrTransferUnavailable)}match current.finish(transfer,actor,a,clock,*sequence,manifest,proof.clone(),applied,snapshot,&route.group_id,max_archive_object){Ok((n,t))=>{transfer_write=Some(t);Ok(n)},Err(e)=>Err(e)}},
 };
 let next=match next{Ok(v)=>v,Err(_)=>return denied(UnknownHeld)};
 let next_bytes=next.encode(revision).map_err(err)?;
 let next_sequence=transfer_write.as_ref().map_or(sequence,|v|v.highwater);
 for(k,v)in original{batch.compare(Family::State,k,Some(v)).map_err(err)?}
 batch.compare(Family::HardState,root_genesis::ROOT_GENESIS_KEY,Some(&marker_raw)).map_err(err)?;
 for(k,v)in[(&history_key,&history_raw),(&directory_key,&directory_raw),(&key,&raw)]{batch.compare(Family::State,k,Some(v)).map_err(err)?;}
 if let Some((k,v))=anchor_raw{batch.compare(Family::State,k,Some(v)).map_err(err)?}
 for(k,v)in selected_grants{batch.compare(Family::State,&k,Some(&v)).map_err(err)?;}
 // No independent commit: original state/role/grant/transfer/progress and
 // original one-shot START/ACK proof are all one sync ApplyCore transaction.
 std::mem::take(admin_preimages).stage(batch)?;
 if let Some(t)=transfer_write{batch.put(Family::State,transfer_key,&t.encode(revision,max_archive_object).map_err(err)?).map_err(err)?;}
 batch.put(Family::State,&key,&next_bytes).map_err(err)?;
 batch.put(Family::State,clock_key,&state_model::encode_clock(clock,revision).map_err(err)?).map_err(err)?;
 Ok(TypedResponse::ArchiveControl{applied_revision:revision,sequence:next_sequence,outcome:ArchiveControlOutcome::Updated{state_sha256:sha(&next_bytes)}})
}

#[allow(clippy::too_many_arguments)]
pub fn require_capture_grants(view:&ReadView<'_>,generation:u64,previous:PersistedLogId,route:&MetaScopeRoute,clock:InstantValue,floor:InstantValue,actor:&ArchiveAuthority,anchor:&AnchorState,role:&SnapshotArchiveAdminRole,facts:&RootAdminFacts,ready_at:PersistedLogId,captured:PersistedLogId,selected:&mut Vec<(Vec<u8>,Vec<u8>)>)->io::Result<bool>{
 require_grants(view,generation,previous,route,clock,floor,actor,anchor,role,facts,ready_at,captured,true,selected)
}
#[allow(clippy::too_many_arguments)]
pub fn require_floor_read_grants(view:&ReadView<'_>,generation:u64,previous:PersistedLogId,route:&MetaScopeRoute,clock:InstantValue,floor:InstantValue,actor:&ArchiveAuthority,anchor:&AnchorState,role:&SnapshotArchiveAdminRole,facts:&RootAdminFacts,ready_at:PersistedLogId,selected:&mut Vec<(Vec<u8>,Vec<u8>)>)->io::Result<bool>{
 require_grants(view,generation,previous,route,clock,floor,actor,anchor,role,facts,ready_at,previous,false,selected)
}
#[allow(clippy::too_many_arguments)]
fn require_grants(view:&ReadView<'_>,generation:u64,previous:PersistedLogId,route:&MetaScopeRoute,clock:InstantValue,floor:InstantValue,actor:&ArchiveAuthority,anchor:&AnchorState,role:&SnapshotArchiveAdminRole,facts:&RootAdminFacts,ready_at:PersistedLogId,captured:PersistedLogId,initial:bool,selected:&mut Vec<(Vec<u8>,Vec<u8>)>)->io::Result<bool>{
 for node in &facts.group.replica_nodes{
  if !node.voter{if initial{return Ok(false)}continue}
  let k=snapshot_install_grant::grant_key(generation,ROOT_DIRECTORY_SCOPE,node.placement.node_id).map_err(err)?;
  let Some(v)=view.read(Family::State,&k).map_err(err)?else{return Ok(false)};
  let grant=SnapshotInstallGrant::decode(&v).map_err(err)?;
  if grant.issued_log.index<=ready_at.index||!ready_at.at_or_before(grant.issued_log)||!role.issued_at.at_or_before(grant.issued_log)||(initial&&!grant.last_change_log.at_or_before(captured))||grant.original_authority_sha256!=actor.scoped_role_sha256||role.actor!=actor.actor||grant.require_current(route,&node.placement,&actor.actor,actor.credential_sha256,anchor,previous,captured,floor,clock).is_err(){return Ok(false)}
  selected.push((k,v));
 }Ok(true)
}
