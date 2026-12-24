//! Single selected-view archive control transition stage. No provider calls,
//! no standalone transaction/commit, no separate metadata owner. Actual
//! authenticated original role ingress must be wired before serving.
use std::io;
use meta_storage::{AtomicBatch,Family,ReadView,StateFamily,ScanStart};
use meta_protocol::{storage_model::PersistedLogId,command_model::TypedResponse,receipt_archive_model::{ArchiveRoot,control::{ArchiveControlCommand,ArchiveAction,ArchiveControlOutcome,ArchiveControlRejection},retention::{ArchiveRetentionPolicy,advance_verified_watermark,advance_terminal_watermark,MAX_TERMINAL_HOT_RECEIPTS,MAX_TERMINAL_HOT_BYTES},transfer::ArchiveTransferState,safety::{ArchiveSafetyBarrier,VerifiedRetentionBarrier,ArchiveRecoveryBarrierIdentity}},state_model::{self,AnchorState,ReceiptBudget,decode_operation_receipt,OperationReceipt},snapshot_model::SnapshotLimits};
use sha2::{Digest,Sha256};
use super::archive_apply::{VerifiedRetirement,StagedRetirement,RetirementRejection,stage_terminal_retirement};
fn err(s:&'static str)->io::Error{io::Error::new(io::ErrorKind::InvalidData,s)}
fn ioerr(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn sha(bytes:&[u8])->[u8;32]{Sha256::digest(bytes).into()}
fn prior(revision:u64,previous:u64)->io::Result<()>{if revision>previous{return Err(err("archive control current value exceeds original applied boundary"))}Ok(())}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(ioerr)?.ok_or_else(||err("provisioned archive scope missing exact control state"))}
fn response(revision:u64,sequence:u64,outcome:ArchiveControlOutcome)->TypedResponse{TypedResponse::ArchiveControl{applied_revision:revision,sequence,outcome}}
fn deny(revision:u64,sequence:u64,reason:ArchiveControlRejection)->TypedResponse{response(revision,sequence,ArchiveControlOutcome::NotAdmitted(reason))}
fn retirement_reason(v:RetirementRejection)->ArchiveControlRejection{use ArchiveControlRejection as C;use RetirementRejection as R;match v{R::StaleRoute=>C::StaleRoute,R::StaleRoot=>C::StaleRoot,R::StalePolicy=>C::StalePolicy,R::ActorOrTransferUnavailable=>C::ActorOrTransferUnavailable,R::HotReceiptUnknown=>C::HotReceiptUnknown,R::RetentionNotSafe=>C::RetentionNotSafe,R::InvalidProof=>C::InvalidProof}}

pub fn stage_archive_control(view:&ReadView<'_>,generation:u64,previous_id:Option<PersistedLogId>,applied:PersistedLogId,command:&ArchiveControlCommand,batch:&mut AtomicBatch,apply_limits:super::typed_apply::ApplyLimits,snapshot_limits:SnapshotLimits)->io::Result<TypedResponse>{
 use ArchiveControlRejection::*;
 let previous_id=previous_id.ok_or_else(||err("archive control requires explicit provisioned original generation"))?;let previous=previous_id.index;let revision=applied.index;if previous.checked_add(1)!=Some(revision)||!previous_id.at_or_before(applied){return Err(err("archive control must share exact contiguous applied index"))}
 let scope=&command.route.scope_id;let route_key=state_model::route_key(generation,scope).map_err(ioerr)?;
 let Some(route_raw)=view.read(Family::State,&route_key).map_err(ioerr)? else{return Ok(deny(revision,0,StaleRoute))};
 let (route_rev,route,activation)=state_model::decode_route(&route_raw).map_err(ioerr)?;prior(route_rev,previous)?;
 if route.scope_id!=*scope{return Err(err("archive control route key identity mismatch"))}if route!=command.route||activation!=command.activation_version{return Ok(deny(revision,0,StaleRoute))}
 let clock_key=state_model::clock_key(generation,scope).map_err(ioerr)?;let clock_raw=need(view,Family::State,&clock_key)?;let(clock_rev,stored_clock)=state_model::decode_clock(&clock_raw).map_err(ioerr)?;prior(clock_rev,previous)?;
 if command.observed_at.validate().is_err()||command.observed_at.nano%1000!=0||command.observed_at<stored_clock{return Ok(deny(revision,0,ActorOrTransferUnavailable))}let clock=command.observed_at;
 let budget_key=state_model::receipt_budget_key(generation,scope).map_err(ioerr)?;let budget_raw=need(view,Family::State,&budget_key)?;let(budget_rev,budget)=ReceiptBudget::decode(&budget_raw).map_err(ioerr)?;prior(budget_rev,previous)?;
 let policy_key=state_model::archive_retention_key(generation,scope).map_err(ioerr)?;let policy_raw=need(view,Family::State,&policy_key)?;let(policy_rev,policy)=ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;prior(policy_rev,previous)?;
 if policy.scope_id!=*scope||policy.safe_before>stored_clock{return Err(err("archive committed policy scope/clock mismatch"))}let limits=policy.limits(&budget).map_err(ioerr)?;
 let root_key=state_model::archive_root_key(generation,scope).map_err(ioerr)?;let root_raw=need(view,Family::State,&root_key)?;let(root_rev,root)=ArchiveRoot::decode(&root_raw,limits).map_err(ioerr)?;prior(root_rev,previous)?;
 if root.scope_id!=*scope{return Err(err("archive root scope mismatch"))}let commitment=root.commitment(limits).map_err(ioerr)?;
 let transfer_key=state_model::archive_transfer_key(generation,scope).map_err(ioerr)?;let transfer_raw=need(view,Family::State,&transfer_key)?;let(transfer_rev,transfer)=ArchiveTransferState::decode(&transfer_raw,limits.max_object_bytes).map_err(ioerr)?;prior(transfer_rev,previous)?;
 if transfer.scope_id!=*scope||transfer.cluster_incarnation!=route.cluster_incarnation||transfer.active.receipt().is_some_and(|a|a.root_commitment!=commitment){return Err(err("archive current transfer identity differs from selected root"))}
 let safety_key=state_model::archive_safety_key(generation,scope).map_err(ioerr)?;let safety_raw=need(view,Family::State,&safety_key)?;let(safety_rev,safety)=ArchiveSafetyBarrier::decode(&safety_raw,limits.max_object_bytes).map_err(ioerr)?;prior(safety_rev,previous)?;
 if safety.scope_id!=*scope{return Err(err("archive safety barrier scope mismatch"))}
 let sequence=transfer.highwater;let (actor,action)=match command.decode_for_policy(limits){Ok(v)=>v,Err(_)=>return Ok(deny(revision,sequence,InvalidProof))};
 if command.expected_root!=commitment{return Ok(deny(revision,sequence,StaleRoot))}
 // Late actual original ACK may survive a separately advanced retention
 // watermark or expired/rebound owner. It still requires same selected root,
 // scope, frozen sequence and exact original authenticated starter.
 let original_ack=matches!(&action,ArchiveAction::Acknowledge{..}|ArchiveAction::RootBackup(meta_protocol::receipt_archive_model::root_backup::RootBackupAction::Acknowledge{..}));
 if !original_ack&&command.expected_policy_sha256!=sha(&policy_raw){return Ok(deny(revision,sequence,StalePolicy))}
 if scope.as_slice()==meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE&&!matches!(&action,ArchiveAction::RootBackup(_)){
  let raw=need(view,Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY)?;
  let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
  if marker.retention_released.is_none(){return Ok(deny(revision,sequence,RetentionNotSafe))}
 }
 if let ArchiveAction::Retire{sequence,leaf,path,index}=&action{
  return Ok(match stage_terminal_retirement(view,generation,previous_id,applied,VerifiedRetirement{route:&route,activation_version:activation,observed_at:clock,actor:&actor,transfer_sequence:*sequence,expected_root:commitment,expected_policy_sha256:command.expected_policy_sha256,old_path:path,leaf,new_index_object:index.clone()},batch,snapshot_limits.membership)?{
   StagedRetirement::Applied(plan)=>response(revision,*sequence,ArchiveControlOutcome::Retired{root_commitment:plan.root.next.commitment(limits).map_err(ioerr)?,receipt_sha256:plan.root.exact_hot_receipt_sha256}),
   StagedRetirement::NotAdmitted(reason)=>deny(revision,*sequence,retirement_reason(reason)),
  });
 }
 // All non-ACK actions need current selected original anchor. For ACK the
 // actual ingress separately authenticates the frozen original starter;
 // never infer ACK from a later provider HEAD or reissue PUT.
 let anchor_key=state_model::anchor_key(generation,scope,&actor.actor.execution_id).map_err(ioerr)?;
 let anchor_raw=if original_ack{None}else{match view.read(Family::State,&anchor_key).map_err(ioerr)?{Some(v)=>Some(v),None=>return Ok(deny(revision,sequence,ActorOrTransferUnavailable))}};
 let anchor=match &anchor_raw{None=>None,Some(raw)=>{let(rev,a)=AnchorState::decode(raw).map_err(ioerr)?;prior(rev,previous)?;if a.anchor.execution_id!=actor.actor.execution_id{return Err(err("archive anchor key identity mismatch"))}if actor.require_current(&a,clock).is_err(){return Ok(deny(revision,sequence,ActorOrTransferUnavailable))}Some(a)}};
 let mut admin_preimages=super::AdminPreimages::default();
 let admin=if !original_ack{
  let a=anchor.as_ref().ok_or_else(||err("archive current scoped admin actor missing"))?;
  let caps=if matches!(&action,ArchiveAction::RootBackup(_)){meta_protocol::snapshot_admin_role::RETENTION|meta_protocol::snapshot_admin_role::INSTALL}else{meta_protocol::snapshot_admin_role::RETENTION};
  let Some((role,role_sha,facts))=super::require_current_admin(view,generation,&route,&actor.actor,a,actor.credential_sha256,caps,previous_id,snapshot_limits.membership,stored_clock,clock,&mut admin_preimages)? else{return Ok(deny(revision,sequence,ActorOrTransferUnavailable))};
  if role_sha!=actor.scoped_role_sha256{return Ok(deny(revision,sequence,ActorOrTransferUnavailable))}
  Some((role,facts))
 }else{None};
 if let ArchiveAction::RootBackup(action)=&action{
  return super::root_backup_apply::stage(view,generation,previous_id,applied,&route,clock,stored_clock,&policy,&transfer,&actor,anchor.as_ref(),admin.as_ref(),&mut admin_preimages,action,
    &[(&route_key,&route_raw),(&clock_key,&clock_raw),(&budget_key,&budget_raw),(&policy_key,&policy_raw),(&root_key,&root_raw),(&transfer_key,&transfer_raw),(&safety_key,&safety_raw)],
    &transfer_key,&clock_key,anchor_raw.as_ref().map(|r|(&anchor_key,r)),batch,snapshot_limits,limits.max_object_bytes);
 }
 // Late exact original ACK and explicit recovery claim remain allowed to
 // preserve UNKNOWN even if the retention actor/barrier is unavailable.
 // No new external I/O/VERIFY/watermark is admitted without current safety.
 let verified=if matches!(&action,ArchiveAction::Acknowledge{..}|ArchiveAction::ClaimRecovery{..}|ArchiveAction::IssueSafetyBarrier{..}|ArchiveAction::RebindRecoveryBarrier{..}){None}else{match safety.require_current(&actor,&root,&policy,sha(&route_raw),&route.cluster_incarnation,&route.group_id,previous_id,clock,limits){Ok(v)=>Some(v),Err(_)=>return Ok(deny(revision,sequence,RetentionNotSafe))}};
 // The first admitted issuer covers only the complete current single-Raft
 // terminal receipt roster, which has no external hold/drain/UNKNOWN owner.
 // This background command never scans other scopes or truncates a roster.
 if let Some(backup)=match &action{ArchiveAction::IssueSafetyBarrier{backup}|ArchiveAction::RebindRecoveryBarrier{backup,..}=>Some(backup),_=>None}{
  if budget.used_count>MAX_TERMINAL_HOT_RECEIPTS||budget.used_bytes>MAX_TERMINAL_HOT_BYTES{return Ok(deny(revision,sequence,RetentionNotSafe))}
  let Some(selected)=view.read(Family::HardState,state_model::SNAPSHOT_SELECTION_KEY).map_err(ioerr)? else{return Ok(deny(revision,sequence,RetentionNotSafe))};
  let until=backup.required_horizon();let backup_id=backup.applied();
  // Explicit active recovery, never ordinary issuer with active exception.
  // Exact previous committed barrier and fenced current holder. Unknown
  // STARTED slots cannot be rebound or replayed until original ACK appears.
  let mut rebound=None;let mut recovered_hot=None;let mut recovery_binding=None;
  match &action{
   ArchiveAction::IssueSafetyBarrier{..}=>if !transfer.active.is_idle(){return Ok(deny(revision,sequence,UnknownHeld))},
   ArchiveAction::RebindRecoveryBarrier{sequence:s,prior_barrier_sha256,receipt,index,..}=>{
    let Some(old)=safety.verified.as_ref()else{return Ok(deny(revision,sequence,RetentionNotSafe))};
    let Some(active)=transfer.active.receipt()else{return Ok(deny(revision,sequence,UnknownHeld))};
    if *s!=active.sequence||*prior_barrier_sha256!=sha(&safety_raw)||old.current_covered_root!=commitment||old.route_sha256!=sha(&route_raw)
     ||!old.issued_at.at_or_before(previous_id)||!old.backup.applied().at_or_before(previous_id)||backup_id.index<transfer_rev||until<old.required_archive_through{return Ok(deny(revision,sequence,RetentionNotSafe))}
    let key=state_model::receipt_key(generation,scope,&active.operation_id).map_err(ioerr)?;
    let Some(raw)=view.read(Family::Auxiliary,&key).map_err(ioerr)? else{return Ok(deny(revision,sequence,HotReceiptUnknown))};
    let original=decode_operation_receipt(&raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(ioerr)?;
    if original.operation_id().map_err(ioerr)?!=active.operation_id||original.applied_revision().map_err(ioerr)?>policy.safe_through_revision||original.absolute_deadline().map_err(ioerr)?>=policy.safe_before{return Ok(deny(revision,sequence,RetentionNotSafe))}
    let a=anchor.as_ref().ok_or_else(||err("archive recovery missing current anchor"))?;
    let next=match transfer.rebind_recovery(&actor,&old.actor,a,clock,stored_clock,*s,&root,&raw,until,receipt.as_ref(),index.as_ref(),limits){Ok(v)=>v,Err(_)=>return Ok(deny(revision,sequence,UnknownHeld))};
    let raw_next=next.encode(revision,limits.max_object_bytes).map_err(ioerr)?;
    recovery_binding=Some(ArchiveRecoveryBarrierIdentity{sequence:*s,prior_actor:old.actor.clone(),prior_barrier_sha256:*prior_barrier_sha256,prior_transfer_revision:transfer_rev,prior_transfer_sha256:sha(&transfer_raw),rebound_transfer_sha256:sha(&raw_next)});
    recovered_hot=Some((key,raw));rebound=Some(raw_next);
   },
   _=>return Err(err("nonissuer entered explicit archive safety planner")),
  }
  if !backup_id.at_or_before(previous_id)||backup_id.index==0||backup_id.index<policy.safe_through_revision
   ||backup.require_selected_manifest(&selected,snapshot_limits).is_err()
   ||until<policy.required_archive_horizon(clock).map_err(ioerr)?
   ||backup.require(&route.cluster_incarnation,&route.group_id,backup_id.index,until,clock).is_err()
   ||root.min_retained_through.is_some_and(|m|m<until){return Ok(deny(revision,sequence,RetentionNotSafe))}
  let mut digest=Sha256::new();digest.update(b"PANGROVA-TERMINAL-RECEIPT-ROSTER-V1\0");digest.update((scope.len() as u64).to_be_bytes());digest.update(scope);
  digest.update(previous_id.term.to_be_bytes());digest.update(previous_id.node_id.to_be_bytes());digest.update(previous_id.index.to_be_bytes());
  let(start,end)=state_model::receipt_range(generation,scope).map_err(ioerr)?;
  let mut cursor=view.state_cursor(StateFamily::Auxiliary,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
  let(mut count,mut bytes)=(0u64,0u64);
  loop{
   let page=cursor.next_page(apply_limits.scan_records,apply_limits.scan_bytes).map_err(ioerr)?;
   if page.records.is_empty()&&page.has_more{return Err(err("terminal roster cursor made no progress"))}
   for row in page.records{
    let receipt=decode_operation_receipt(&row.value,limits.max_receipt_payload,limits.max_roster_anchors).map_err(ioerr)?;
    match &receipt{OperationReceipt::Renewal(_)|OperationReceipt::Worker(_)=>{},OperationReceipt::RootActor(_)|OperationReceipt::RootScope(_)|OperationReceipt::CoordinatorMembership(_)|OperationReceipt::RootRecoveryAnchor(_)=>return Ok(deny(revision,sequence,RetentionNotSafe))}
    let operation=receipt.operation_id().map_err(ioerr)?;
    if state_model::receipt_key(generation,scope,operation).map_err(ioerr)?!=row.key||receipt.applied_revision().map_err(ioerr)?>previous
     ||receipt.encode(limits.max_receipt_payload).map_err(ioerr)?!=row.value{return Err(err("terminal issuer exact receipt identity mismatch"))}
    let size=state_model::operation_receipt_storage_bytes(scope,&receipt,limits.max_receipt_payload).map_err(ioerr)?;
    count=count.checked_add(1).ok_or_else(||err("terminal issuer count overflow"))?;
    bytes=bytes.checked_add(size).ok_or_else(||err("terminal issuer bytes overflow"))?;
    if count>budget.used_count||bytes>budget.used_bytes{return Err(err("terminal issuer roster exceeds committed counter"))}
    let relative=row.key.get(9..).ok_or_else(||err("terminal issuer malformed receipt key"))?;
    digest.update((relative.len() as u64).to_be_bytes());digest.update(relative);
    digest.update((row.value.len() as u64).to_be_bytes());digest.update(&row.value);
   }
   if !page.has_more{break}
  }
  if count!=budget.used_count||bytes!=budget.used_bytes{return Err(err("terminal issuer incomplete committed receipt roster"))}
  let roster:[u8;32]=digest.finalize().into();
  let mut drain=Sha256::new();drain.update(b"PANGROVA-TERMINAL-DRAIN-V1\0");drain.update(rebound.as_ref().unwrap_or(&transfer_raw));let drain:[u8;32]=drain.finalize().into();
  let mut unknown=Sha256::new();unknown.update(b"PANGROVA-TERMINAL-UNKNOWN-V1\0");unknown.update(roster);unknown.update(drain);let unknown=unknown.finalize().into();
  let epoch=safety.epoch.checked_add(1).ok_or_else(||err("archive safety epoch exhausted"))?;
  let maximum=advance_terminal_watermark(&policy,previous,clock).map_err(ioerr)?;
  let next=ArchiveSafetyBarrier{scope_id:scope.clone(),epoch,verified:Some(VerifiedRetentionBarrier{actor:actor.clone(),issued_at:applied,route_sha256:sha(&route_raw),hot_roster_count:count,hot_roster_bytes:bytes,original_verified_root:commitment,current_covered_root:commitment,safe_through_revision:backup_id.index,safe_before:maximum.safe_before,required_archive_through:until,backup:backup.clone(),hold_epoch:epoch,hold_root_sha256:roster,drain_frontier_sha256:drain,unknown_frontier_sha256:unknown,recovery:recovery_binding})};
  let raw=next.encode(revision,limits.max_object_bytes).map_err(ioerr)?;
  for(key,old)in [(&route_key,&route_raw),(&clock_key,&clock_raw),(&budget_key,&budget_raw),(&policy_key,&policy_raw),(&root_key,&root_raw),(&transfer_key,&transfer_raw),(&safety_key,&safety_raw)]{batch.compare(Family::State,key,Some(old)).map_err(ioerr)?;}
  batch.compare(Family::State,&anchor_key,anchor_raw.as_deref()).map_err(ioerr)?;
  admin_preimages.stage(batch)?;
  batch.compare(Family::HardState,state_model::SNAPSHOT_SELECTION_KEY,Some(&selected)).map_err(ioerr)?;
  if let Some((key,raw))=&recovered_hot{batch.compare(Family::Auxiliary,key,Some(raw)).map_err(ioerr)?;}
  if let Some(new_transfer)=&rebound{batch.put(Family::State,&transfer_key,new_transfer).map_err(ioerr)?;}
  batch.put(Family::State,&safety_key,&raw).map_err(ioerr)?;
  batch.put(Family::State,&clock_key,&state_model::encode_clock(clock,revision).map_err(ioerr)?).map_err(ioerr)?;
  return Ok(response(revision,sequence,ArchiveControlOutcome::Updated{state_sha256:sha(&raw)}))
 }
 let mut hot:Option<(Vec<u8>,Vec<u8>)>=None;
 let mut next_policy=None;
 let exact_active=|s:u64|transfer.active.receipt().is_some_and(|a|a.sequence==s);
 let next=match action{
  ArchiveAction::AdvanceWatermark=>{next_policy=Some(match advance_verified_watermark(&policy,&safety,&actor,&root,&budget,sha(&route_raw),&route.cluster_incarnation,&route.group_id,previous_id,clock){Ok(v)=>v,Err(_)=>return Ok(deny(revision,sequence,RetentionNotSafe))});Ok(transfer.clone())},
  ArchiveAction::Begin{operation_id,target}=>{
   if !transfer.active.is_idle(){return Ok(deny(revision,sequence,UnknownHeld))}
   let key=state_model::receipt_key(generation,scope,&operation_id).map_err(ioerr)?;let Some(raw)=view.read(Family::Auxiliary,&key).map_err(ioerr)? else{return Ok(deny(revision,sequence,HotReceiptUnknown))};
   let r=decode_operation_receipt(&raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(ioerr)?;if matches!(&r,OperationReceipt::RootActor(_)|OperationReceipt::RootScope(_)|OperationReceipt::CoordinatorMembership(_)|OperationReceipt::RootRecoveryAnchor(_)){return Ok(deny(revision,sequence,RetentionNotSafe))}let rr=r.applied_revision().map_err(ioerr)?;prior(rr,previous)?;if r.operation_id().map_err(ioerr)?!=operation_id{return Err(err("archive begin hot receipt key mismatch"))}
   if rr>policy.safe_through_revision||r.absolute_deadline().map_err(ioerr)?>=policy.safe_before{return Ok(deny(revision,sequence,RetentionNotSafe))}
   let n=transfer.begin(actor,anchor.as_ref().ok_or_else(||err("archive begin missing selected anchor"))?,clock,&root,&raw,target,limits);hot=Some((key,raw));n
  }
  ArchiveAction::ClaimRecovery{sequence:s} if exact_active(s)=>transfer.claim_recovery(actor,anchor.as_ref().ok_or_else(||err("archive recovery missing selected anchor"))?,clock,limits.max_object_bytes),
  ArchiveAction::Start{sequence:s,kind} if exact_active(s)=>transfer.start(&actor,anchor.as_ref().ok_or_else(||err("archive start missing selected anchor"))?,clock,kind,limits.max_object_bytes),
  ArchiveAction::Acknowledge{sequence:s,kind,original} if exact_active(s)=>transfer.acknowledge(&actor,kind,original,limits.max_object_bytes),
  ArchiveAction::Confirm{sequence:s,kind,original,observed_sha256,retention} if exact_active(s)=>transfer.confirm(&actor,anchor.as_ref().ok_or_else(||err("archive confirm missing selected anchor"))?,clock,kind,&original,observed_sha256,retention,verified.ok_or_else(||err("archive confirm missing current safety barrier"))?.required_archive_through,limits.max_object_bytes),
  ArchiveAction::ReserveIndex{sequence:s,leaf,path,target} if exact_active(s)=>transfer.reserve_index(&actor,anchor.as_ref().ok_or_else(||err("archive index missing selected anchor"))?,clock,&root,&path,&leaf,target,limits),
  _=>return Ok(deny(revision,sequence,ActorOrTransferUnavailable)),
 };
 let next=match next{Ok(v)=>v,Err(_)=>return Ok(deny(revision,sequence,ActorOrTransferUnavailable))};
 let next_bytes=next.encode(revision,limits.max_object_bytes).map_err(ioerr)?;let policy_bytes=next_policy.map(|p|p.encode(revision)).transpose().map_err(ioerr)?;
 for (key,raw) in [(&route_key,&route_raw),(&clock_key,&clock_raw),(&budget_key,&budget_raw),(&policy_key,&policy_raw),(&root_key,&root_raw),(&transfer_key,&transfer_raw),(&safety_key,&safety_raw)]{batch.compare(Family::State,key,Some(raw)).map_err(ioerr)?;}
 if let Some(raw)=&anchor_raw{batch.compare(Family::State,&anchor_key,Some(raw)).map_err(ioerr)?}if let Some((key,raw))=&hot{batch.compare(Family::Auxiliary,key,Some(raw)).map_err(ioerr)?;}
 admin_preimages.stage(batch)?;
 batch.put(Family::State,&clock_key,&state_model::encode_clock(clock,revision).map_err(ioerr)?).map_err(ioerr)?;
 if let Some(raw)=policy_bytes{batch.put(Family::State,&policy_key,&raw).map_err(ioerr)?;Ok(response(revision,next.highwater,ArchiveControlOutcome::Updated{state_sha256:sha(&raw)}))}
 else{batch.put(Family::State,&transfer_key,&next_bytes).map_err(ioerr)?;Ok(response(revision,next.highwater,ArchiveControlOutcome::Updated{state_sha256:sha(&next_bytes)}))}
}
