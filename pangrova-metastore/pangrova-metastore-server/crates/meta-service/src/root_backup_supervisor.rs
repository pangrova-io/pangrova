//! Actual first root recovery backup lifecycle. The only physical writer is
//! the existing admitted Java provider SDK. Every phase uses the same actual
//! root proposal owner, immutable original references, and one operation
//! deadline. A lost PUT response never results in a new START/PUT for that
//! attempt; only an explicit committed abandon may consume its sequence and
//! authorize a fresh capture under a new immutable sequence.
use std::{io::{self,Read,Cursor},sync::{Arc,atomic::{AtomicBool,Ordering}},time::Duration};
use meta_protocol::{rpc as wire,command_model::InstantValue,storage_model::PersistedLogId,
 snapshot_model::SnapshotLimits,immutable_root_ref::{ImmutableObjectRef,ObjectProvider},
 receipt_archive_model::{backup_proof::VerifiedBackupCoverage,control::ArchiveControlOutcome,
 root_backup::{BackupSlotKind,RootBackupAction,BackupPurpose},transfer::{ProviderAdmission,ProviderDispatch,TransferSlot,OriginalProviderSlotKind},safety::FixedRetentionEvidence,transfer::{ArchiveAuthority,SlotPhase}},
 root_genesis::RootGenesisRetentionProof,scope_recovery_release::ScopeRecoveryReleaseProof,floor_advance::{GroupRecoveryPending,FloorAdvanceReleaseProof}};
use meta_raft::{node::{RunningGroup,BackupSlotClaim},state_machine::{LocalRootRecoveryIdentity,RootBackupPlan,RootRecoveryCapture,RootRecoveryAuthority,
 TrustedReadClock,RootBackupRecoveryStatus,read_deadline::{ReadDeadline,RecoveryMaintenanceWindow}}};
use tokio::sync::{Semaphore,OwnedSemaphorePermit};
use super::{backup_provider_client::{BackupProviderClient,SealedBackupSource},peer::network::RootRecoveryPeerClient,
 codec::{wire_time,time,wire_log},backup_authority_service::{reference,admission,wire_admission},
 backup_archive_authority::{wire_route,wire_ref}};
const CHUNK:usize=1024*1024;
struct CancelWitness(Arc<AtomicBool>);
impl Drop for CancelWitness{fn drop(&mut self){self.0.store(true,Ordering::Release)}}
/// Every physical spool reader, including a stream producer that outlives
/// cancellation, owns its permit and observes the original bounded turn.
fn witness_guard(permit:Arc<OwnedSemaphorePermit>,cancel:Arc<AtomicBool>,clock:Arc<dyn TrustedReadClock>,deadline:ReadDeadline)
 ->Arc<dyn Fn()->io::Result<()>+Send+Sync>{
 Arc::new(move||{
  let _permit=&permit;
  if cancel.load(Ordering::Acquire){return Err(err("archive witness cancelled"))}
  deadline.check(clock.now()?,None).map_err(|_|err("archive witness deadline"))
 })
}
fn err(s:impl std::fmt::Display)->io::Error{io::Error::other(s.to_string())}
fn required<T>(v:Option<T>)->io::Result<T>{v.ok_or_else(||err("incomplete original provider response"))}
fn wire_owner(v:&ArchiveAuthority)->wire::MetaBackupOwner{wire::MetaBackupOwner{execution_id:v.actor.execution_id.clone(),owner_id:v.actor.owner_id.clone(),
 owner_incarnation:v.actor.owner_incarnation.clone(),fencing_token:Some(v.actor.fencing_token),certificate_sha256:v.credential_sha256.to_vec(),scoped_role_sha256:v.scoped_role_sha256.to_vec()}}
fn wire_slot(v:&BackupSlotClaim)->wire::MetaBackupSlotClaim{wire::MetaBackupSlotClaim{route:Some(wire_route(&v.route)),sequence:Some(v.sequence),
 slot:match v.kind{OriginalProviderSlotKind::BackupManifest=>1,OriginalProviderSlotKind::BackupContent=>2,OriginalProviderSlotKind::Receipt=>3,OriginalProviderSlotKind::Index=>4},archive_operation_id:v.archive_operation_id.clone().unwrap_or_default(),target:Some(wire::MetaBackupObjectTarget{
 provider:match v.target.provider{ObjectProvider::S3=>1,ObjectProvider::Oss=>2},provider_scope_sha256:v.target.scope_sha256.to_vec(),object_key:v.target.object_key.clone(),
 size_bytes:Some(v.target.size_bytes),content_sha256:v.target.content_sha256.to_vec()}),owner:Some(wire_owner(&v.owner)),absolute_deadline:Some(wire_time(v.absolute_deadline)),required_through:Some(wire_time(v.required_through))}}
pub struct RootBackupSupervisor{root:Arc<RunningGroup>,upload:BackupProviderClient,read:BackupProviderClient,network:Arc<dyn RootRecoveryPeerClient>,
 authority:Arc<dyn RootRecoveryAuthority>,local:LocalRootRecoveryIdentity,clock:Arc<dyn TrustedReadClock>,limits:SnapshotLimits,
 io:Arc<Semaphore>,workflow:RootMaintenanceAdmission,window:RecoveryMaintenanceWindow,ack_timeout:Duration,provider_certificate:[u8;32],spool:Arc<super::witness_spool::WitnessSpoolPool>}
#[derive(Debug)]
pub struct RootBackupRunResult{pub released_at:PersistedLogId,pub floor_hydration:io::Result<bool>}
struct KnownSlot{original:ImmutableObjectRef,retention:FixedRetentionEvidence}
enum ActiveResume{Abandon,Resume(Option<RootRecoveryCapture>)}
impl RootBackupSupervisor{
 #[allow(clippy::too_many_arguments)]
 pub fn new(root:Arc<RunningGroup>,upload:BackupProviderClient,read:BackupProviderClient,
  authority:Arc<dyn RootRecoveryAuthority>,local:LocalRootRecoveryIdentity,limits:SnapshotLimits,
  ack_timeout:Duration,recovery_cap:Duration,spool:Arc<super::witness_spool::WitnessSpoolPool>)->io::Result<Self>{
  // Administrator and voter use different mTLS identities with the same
  // actual group, selected provider, network factory and trusted clock.
  let resolver=upload.resolver();
  if !Arc::ptr_eq(resolver,read.resolver())||!Arc::ptr_eq(&resolver.root()?,&root){
   return Err(err("original provider supervisor owner differs"))
  }
  let network=resolver.network.clone();let clock=resolver.clock.clone();let provider_certificate=resolver.certificate;
  let io=authority.provider_io_permits();if io.is_closed()||ack_timeout.is_zero()||provider_certificate==[0;32]{return Err(err("invalid original backup host admission"))}
  let window=RecoveryMaintenanceWindow::new(recovery_cap).map_err(|_|err("invalid configured complete root recovery window"))?;
  Ok(Self{root,upload,read,network,authority,local,clock,limits,io,workflow:RootMaintenanceAdmission::default(),window,ack_timeout,provider_certificate,spool})
 }
 async fn permit(&self,deadline:ReadDeadline)->io::Result<OwnedSemaphorePermit>{
  tokio::time::timeout_at(deadline.monotonic_end(),self.io.clone().acquire_owned()).await.map_err(err)?.map_err(err)
 }
 async fn commit(&self,plan:&RootBackupPlan,action:RootBackupAction,deadline:ReadDeadline)->io::Result<PersistedLogId>{
  let result=self.root.submit_root_backup_action(plan,action,self.clock.clone(),deadline).await?;
  match result.outcome{ArchiveControlOutcome::Updated{..}=>Ok(result.id),other=>Err(err(format!("original backup action not admitted: {other:?}")))}
 }
 fn ack_deadline(&self)->io::Result<ReadDeadline>{
  let now=self.clock.now()?;let n=u64::from(now.nano)+u64::from(self.ack_timeout.subsec_nanos());
  let seconds=self.ack_timeout.as_secs().checked_add(n/1_000_000_000).and_then(|n|i64::try_from(n).ok()).ok_or_else(||err("original ACK deadline overflow"))?;
  let absolute=InstantValue{epoch_second:now.epoch_second.checked_add(seconds).ok_or_else(||err("original ACK deadline overflow"))?,nano:(n%1_000_000_000) as u32};
  ReadDeadline::start_recovery(now,absolute,self.ack_timeout).map_err(|_|err("original ACK persistence deadline"))
 }
 async fn write_slot(&self,plan:&RootBackupPlan,kind:BackupSlotKind,source:SealedBackupSource,deadline:ReadDeadline)->io::Result<KnownSlot>{
  plan.require_new_dispatch_deadline(self.window,deadline)?;
  let slot=plan.slot(kind,deadline)?;let sequence=slot.sequence;
  // Repeat exact read-only bucket qualification for the actual still
  // Reserved slot, including after host restart; never dispatch unknown.
  let expected_applied=plan.active().map_or(plan.applied(),|attempt|attempt.capture.applied);
  self.preflight_slot(&slot,expected_applied,deadline).await?;
  let started_at=self.commit(plan,RootBackupAction::Start{sequence,kind,absolute_deadline:slot.absolute_deadline},deadline).await?;
  let started=wire::MetaBackupStartedClaim{claim:Some(wire_slot(&slot)),started_at:Some(wire_log(started_at))};
  let permit=self.permit(deadline).await?;
  let ack=self.upload.put_once(started.clone(),source,deadline,permit).await?;
  // No role read, provider call, HEAD or retry before durable ACK. A valid
  // exact original response may outlive the old owner. Give *only* ACK
  // preservation its independent local bounded deadline, never new I/O.
  let original=reference(ack.original).map_err(err)?;let admitted:ProviderAdmission=admission(ack.admission).map_err(err)?;
  let acknowledged_at=self.commit(plan,RootBackupAction::Acknowledge{sequence,kind,claim:admitted.clone(),original:original.clone()},self.ack_deadline()?).await?;
  self.verify_slot(plan,kind,started,acknowledged_at,original,admitted,deadline).await
 }
 async fn verify_slot(&self,plan:&RootBackupPlan,kind:BackupSlotKind,started:wire::MetaBackupStartedClaim,acknowledged_at:PersistedLogId,
  original:ImmutableObjectRef,admitted:ProviderAdmission,deadline:ReadDeadline)->io::Result<KnownSlot>{
  let sequence=plan.sequence();
  let retention=self.verify_original(started,acknowledged_at,&original,plan.capture().required_through,admitted,&plan.owner(),deadline).await?;
  self.commit(plan,RootBackupAction::Confirm{sequence,kind,original:original.clone(),observed_sha256:original.content_sha256,retention:retention.clone()},deadline).await?;
  Ok(KnownSlot{original,retention})
 }
 async fn preflight_slot(&self,slot:&BackupSlotClaim,applied:PersistedLogId,deadline:ReadDeadline)->io::Result<()>{
  let _permit=self.permit(deadline).await?;
  self.upload.preflight(wire::MetaBackupPreflightRequest{claim:Some(wire_slot(slot)),expected_applied:Some(wire_log(applied))},deadline).await?;
  Ok(())
 }
 #[allow(clippy::too_many_arguments)]
 async fn verify_original(&self,started:wire::MetaBackupStartedClaim,acknowledged_at:PersistedLogId,
  original:&ImmutableObjectRef,horizon:InstantValue,admitted:ProviderAdmission,owner:&ArchiveAuthority,deadline:ReadDeadline)->io::Result<FixedRetentionEvidence>{
  let verify=wire::MetaBackupVerifyRequest{started:Some(started),acknowledged_at:Some(wire_log(acknowledged_at)),original:Some(wire_ref(original)),
   required_through:Some(wire_time(horizon)),admission:Some(wire_admission(admitted)),current_owner:Some(wire_owner(owner)),
   absolute_deadline:Some(wire_time(deadline.absolute_deadline()))};
  let permit=self.permit(deadline).await?;let verified=self.upload.verify_known(verify,deadline).await?;drop(permit);
  let observed=time(required(verified.observed_at)?).map_err(err)?;let retained=time(required(verified.retained_through)?).map_err(err)?;
  FixedRetentionEvidence::from_provider_observation(original,observed,horizon,retained,i64::MAX as u64).map_err(err)
 }
 /// One periodic host tick; only the actual elected leader may start or
 /// resume any write. A follower may hydrate its exact already-proven local
 /// floor through the same original authority and physical selector.
 pub async fn maintenance_tick(&self,credential:[u8;32])->io::Result<()>{
  let _owner=self.workflow.enter()?;let cap=self.window.cap();
  let now=self.clock.now()?;let millis=i64::try_from(cap.as_millis()).map_err(err)?;
  let absolute=meta_protocol::state_model::plus_millis(now,millis).map_err(err)?;
  let deadline=ReadDeadline::start_recovery(now,absolute,cap).map_err(|_|err("root maintenance deadline"))?;
  if self.root.is_local_leader().await{
   let result=self.run_owned(credential,deadline).await?;result.floor_hydration?;
   self.retire_terminal_receipt(credential,deadline).await?;
  }else{self.root.hydrate_current_recovery_floor(deadline).await?;}
  Ok(())
 }
 /// Explicit durable restart dispatcher. A lost write is never retried.
 /// Already-completed/released evidence is consumed through the same owner.
 pub async fn run(&self,credential:[u8;32],deadline:ReadDeadline)->io::Result<RootBackupRunResult>{
  let _owner=self.workflow.enter()?;
  let deadline=self.window.constrain(deadline,self.clock.now()?).map_err(|_|err("manual root recovery deadline exceeds current configured cap"))?;
  self.run_owned(credential,deadline).await
 }
 async fn run_owned(&self,credential:[u8;32],deadline:ReadDeadline)->io::Result<RootBackupRunResult>{
  // Election observation is only bounded read-only discovery. The actual
  // fresh root status/proposal still verifies leadership and current role.
  while !self.root.is_local_leader().await{
   deadline.check(self.clock.now()?,None).map_err(|_|err("actual local root leadership unavailable"))?;
   tokio::time::sleep(deadline.remaining_monotonic().min(Duration::from_millis(50))).await;
  }
  let mut abandoned_sequence=None;
  loop{
   let status=self.root.root_backup_recovery_status(credential,self.clock.clone(),deadline).await?;
   if matches!(&status,RootBackupRecoveryStatus::Idle|RootBackupRecoveryStatus::Released(_)){self.maintain_archive_coverage(credential,deadline).await?;}
   match self.root.root_backup_recovery_status(credential,self.clock.clone(),deadline).await?{
    RootBackupRecoveryStatus::Idle=>{if !self.root.prepare_floor_maintenance(credential,self.clock.clone(),self.window,deadline).await?{return Err(err("pending recovery not ready"))}return self.run_capture(credential,deadline).await},
    RootBackupRecoveryStatus::Released(id)=>{return if self.root.prepare_floor_maintenance(credential,self.clock.clone(),self.window,deadline).await?{self.run_capture(credential,deadline).await}else{Ok(RootBackupRunResult{released_at:id,floor_hydration:self.root.hydrate_current_recovery_floor(deadline).await})}},
    RootBackupRecoveryStatus::Completed{completed,route,group,ready,expires,floor_authorization,pending,owner}=>{
     let deadline=deadline.shorten_recovery_to(self.clock.now()?,expires).map_err(|_|err("completed root backup recovery deadline"))?;
     let original=completed.proof.original_refs().0;
     let size=u64::try_from(original.size_bytes).map_err(err)?;
     if size==0||size>CHUNK as u64{return Err(err("completed exact original manifest bound"))}
     let claim=wire::MetaBackupReadClaim{route:Some(wire_route(&route)),canonical_snapshot_manifest_sha256:original.content_sha256.to_vec(),
      original:Some(wire_ref(original)),absolute_deadline:Some(wire_time(deadline.absolute_deadline())),offset:Some(0),length:Some(size),
      required_through:Some(wire_time(completed.proof.minimum_retained_through())),captured_archive_member:None};
     let permit=self.permit(deadline).await?;let manifest=self.read.read_range(claim,deadline).await?.0;drop(permit);
     completed.proof.require_selected_manifest(&manifest,self.limits).map_err(err)?;
     return self.release_completed(completed.completed_at,completed.proof,completed.purpose,&manifest,&group,ready,floor_authorization,pending,owner,deadline).await
    }
    RootBackupRecoveryStatus::Active(mut plan)=>{
     // Retain the original full deadline for any still Reserved slot.
     let operation_deadline=deadline;
     let deadline=deadline.shorten_recovery_to(self.clock.now()?,plan.expires_at()).map_err(|_|err("active root backup recovery deadline"))?;
     if plan.needs_claim(){
      self.commit(&plan,RootBackupAction::Claim{sequence:plan.sequence()},deadline).await?;
      plan=self.active_status(credential,plan.sequence(),deadline).await?;
     }
     match self.active_resume(&plan,deadline).await?{
      ActiveResume::Abandon=>{
       let sequence=plan.active().ok_or_else(||err("actual active root backup absent"))?.sequence;
       if abandoned_sequence==Some(sequence){return Err(err("new root backup attempt became unresumable after explicit abandon"))}
       let action={let a=plan.active().ok_or_else(||err("actual active root backup absent"))?;
        RootBackupAction::Abandon{sequence:a.sequence,reserved_at:a.reserved_at,manifest_sha256:a.capture.manifest_sha256,content_sha256:a.capture.content_sha256}};
       // Explicit committed abandon tied to the exact attempt/fence/revision;
       // it consumes the old sequence without touching any floor, then the
       // fresh capture below uses a new immutable sequence and object keys.
       self.commit(&plan,action,deadline).await?;
       abandoned_sequence=Some(sequence);
       continue
      }
      ActiveResume::Resume(mut content_capture)=>{
       let manifest=self.resume_slot(&plan,BackupSlotKind::Manifest,operation_deadline,deadline,&mut content_capture).await?;
       // Refresh the exact durable attempt after any manifest transition.
       plan=self.active_status(credential,plan.sequence(),deadline).await?;
       let content=self.resume_slot(&plan,BackupSlotKind::Content,operation_deadline,deadline,&mut content_capture).await?;
       plan=self.active_status(credential,plan.sequence(),deadline).await?;
       if !plan.release_qualified(){return Err(err("known immutable ACK preserved; original capture no longer qualifies release, explicit safe abandon/reseed required"))}
       return self.finish_and_release(plan,manifest,content,deadline).await
      }
     }
    }
   }
  }
 }
 async fn active_resume(&self,plan:&RootBackupPlan,deadline:ReadDeadline)->io::Result<ActiveResume>{
  if plan.needs_claim(){return Err(err("active root backup requires exact holder claim before resume or abandon"))}
  let a=plan.active().ok_or_else(||err("actual active root backup absent"))?;
  let settled=|slot:&TransferSlot|matches!(slot.phase,SlotPhase::Acknowledged(..)|SlotPhase::Verified(..));
  let both_settled=settled(&a.manifest)&&settled(&a.content);
  if !plan.release_qualified(){
   if both_settled{return Err(err("known immutable ACK preserved; original capture no longer qualifies release, explicit safe abandon/reseed required"))}
   return Ok(ActiveResume::Abandon)
  }
  // A durable START whose immutable provider ACK never committed may already
  // have reached provider admission/PUT. Never replay that PUT; abandon the
  // exact unresumable attempt and re-capture under a fresh sequence.
  if matches!(a.manifest.phase,SlotPhase::Started(_))||matches!(a.content.phase,SlotPhase::Started(_)){
   return Ok(ActiveResume::Abandon)
  }
  if matches!(a.content.phase,SlotPhase::Reserved){
   // Absent node-local artifact after leader failover is an explicit
   // committed abandon + re-capture decision. Existing corrupt/partial bytes
   // are still validated by open_selected and fail closed.
   let Some(capture)=self.root.reopen_root_backup_capture(plan.clone(),self.clock.clone(),deadline,CHUNK).await? else{return Ok(ActiveResume::Abandon)};
   return Ok(ActiveResume::Resume(Some(capture)))
  }
  Ok(ActiveResume::Resume(None))
 }
 async fn active_status(&self,credential:[u8;32],sequence:u64,deadline:ReadDeadline)->io::Result<RootBackupPlan>{
  match self.root.root_backup_recovery_status(credential,self.clock.clone(),deadline).await?{
   RootBackupRecoveryStatus::Active(plan) if plan.sequence()==sequence&&!plan.needs_claim()=>Ok(plan),
   _=>Err(err("actual active root backup owner changed; no new provider I/O")),
  }
 }
 async fn resume_slot(&self,plan:&RootBackupPlan,kind:BackupSlotKind,operation_deadline:ReadDeadline,deadline:ReadDeadline,content_capture:&mut Option<RootRecoveryCapture>)->io::Result<KnownSlot>{
  let a=plan.active().ok_or_else(||err("actual active root backup absent"))?;
  let slot:&TransferSlot=match kind{BackupSlotKind::Manifest=>&a.manifest,BackupSlotKind::Content=>&a.content};
  match &slot.phase{
   SlotPhase::Reserved=>{
    if !plan.release_qualified(){return Err(err("old capture no longer eligible to START; explicit safe abandon/reseed required"))}
    plan.require_new_dispatch_deadline(self.window,operation_deadline)?;
    let deadline=operation_deadline;
    let source=match kind{
     BackupSlotKind::Manifest=>SealedBackupSource::Manifest(Cursor::new(plan.manifest().to_vec())),
     BackupSlotKind::Content=>{
      let capture=content_capture.take().ok_or_else(||err("original local capture was not preselected for exact content START"))?;
      if capture.plan().sequence()!=plan.sequence()||capture.plan().capture()!=plan.capture(){return Err(err("preselected local capture does not match current exact attempt"))}
      SealedBackupSource::Capture(capture)
     },
    };
    self.write_slot(plan,kind,source,deadline).await
   }
   SlotPhase::Started(_)=>Err(err("original START has unknown immutable ACK; held, never replay PUT")),
   SlotPhase::Acknowledged(starter,original)=>{
    let ProviderDispatch::ProviderAdmitted(admitted)=&slot.dispatch else{return Err(err("durable original ACK lacks exact provider admission"))};
    let mut claim=plan.slot(kind,deadline)?;claim.owner=starter.clone();claim.absolute_deadline=required(slot.started_deadline)?;
    let started=wire::MetaBackupStartedClaim{claim:Some(wire_slot(&claim)),started_at:Some(wire_log(admitted.start_log))};
    self.verify_slot(plan,kind,started,required(slot.acknowledged_at)?,original.clone(),admitted.clone(),deadline).await
   }
   SlotPhase::Verified(_,original,retention)=>Ok(KnownSlot{original:original.clone(),retention:retention.clone()}),
  }
 }

 async fn run_capture(&self,admin_credential:[u8;32],deadline:ReadDeadline)->io::Result<RootBackupRunResult>{
  let capture=self.root.capture_root_backup(admin_credential,self.clock.clone(),self.window,deadline,CHUNK).await?;
  let plan=capture.plan().clone();plan.require_new_dispatch_deadline(self.window,deadline)?;
  // Preflight both exact deterministic next targets before reservation.
  for kind in [BackupSlotKind::Manifest,BackupSlotKind::Content]{
   let slot=plan.slot(kind,deadline)?;let permit=self.permit(deadline).await?;
   self.upload.preflight(wire::MetaBackupPreflightRequest{claim:Some(wire_slot(&slot)),expected_applied:Some(wire_log(plan.applied()))},deadline).await?;
   drop(permit);
  }
  self.commit(&plan,RootBackupAction::Begin{purpose:plan.capture().purpose.clone(),manifest:plan.manifest().to_vec(),content_sha256:plan.capture().content_sha256,required_through:plan.capture().required_through},deadline).await?;
  let manifest=self.write_slot(&plan,BackupSlotKind::Manifest,SealedBackupSource::Manifest(Cursor::new(plan.manifest().to_vec())),deadline).await?;
  let content=self.write_slot(&plan,BackupSlotKind::Content,SealedBackupSource::Capture(capture),deadline).await?;
  self.finish_and_release(plan,manifest,content,deadline).await
 }
 async fn finish_and_release(&self,plan:RootBackupPlan,manifest:KnownSlot,content:KnownSlot,deadline:ReadDeadline)->io::Result<RootBackupRunResult>{
  // Both slots are now actual exact current durable VERIFIED. Read again
  // from the original immutable provider, not captured local bytes, to
  // construct the sole canonical VerifiedBackupCoverage prior to Finish.
  let permit=self.permit(deadline).await?;let read=self.read.clone();let p=plan.clone();let clock=self.clock.clone();let limits=self.limits;
  let rt=tokio::runtime::Handle::current();
  let proof=tokio::task::spawn_blocking(move||{
   let _permit=permit;
   let horizon=manifest.retention.retained_through.min(content.retention.retained_through);
   let bytes=read_object(&read,&rt,&p,&manifest.original,horizon,deadline)?;
   let mut reader=OriginalReader{client:read,rt,plan:p.clone(),object:content.original.clone(),position:0,horizon,deadline};
   let now=clock.now()?;deadline.check(now,None).map_err(|_|err("root backup proof deadline"))?;
   let proof=VerifiedBackupCoverage::verify(p.manifest(),&p.route().cluster_incarnation,&p.route().group_id,manifest.original,manifest.retention,&bytes,
    content.original,content.retention,&mut reader,p.capture().required_through,now,limits,p.verification_limits().0,p.verification_limits().1)?;
   deadline.check(clock.now()?,Some(now)).map_err(|_|err("root backup proof deadline"))?;Ok::<_,io::Error>(proof)
  }).await.map_err(err)??;
  let completed=self.commit(&plan,RootBackupAction::Finish{sequence:plan.sequence(),manifest:plan.manifest().to_vec(),proof:proof.clone()},deadline).await?;
  // Resolve the exact completed typed purpose under a fresh root ReadIndex,
  // not a historical root release marker (which persists forever).
  let status=self.root.root_backup_recovery_status(plan.owner().credential_sha256,self.clock.clone(),deadline).await?;
  let RootBackupRecoveryStatus::Completed{completed:durable,group,ready,floor_authorization,pending,owner,..}=status else{return Err(err("current completed backup no longer selected"))};
  if durable.completed_at!=completed||durable.proof!=proof||durable.purpose!=plan.capture().purpose{return Err(err("completed original backup/purpose differs from actual selected"))}
  self.release_completed(completed,proof,durable.purpose,plan.manifest(),&group,ready,floor_authorization,pending,owner,deadline).await
 }
 async fn release_completed(&self,completed:PersistedLogId,proof:VerifiedBackupCoverage,purpose:BackupPurpose,manifest:&[u8],group:&meta_protocol::root_directory_model::GroupDescriptor,
  ready:PersistedLogId,floor_authorization:InstantValue,pending:Option<GroupRecoveryPending>,owner:ArchiveAuthority,deadline:ReadDeadline)->io::Result<RootBackupRunResult>{
  let original_retained=proof.minimum_retained_through();
  let check_next=|ack_min:InstantValue|->io::Result<()>{
   let now=self.clock.now()?;deadline.check(now,None).map_err(|_|err("original floor release deadline"))?;
   let due=self.window.due_before(now).map_err(|_|err("new floor continuity horizon overflow"))?;
   if floor_authorization<=due||original_retained.min(ack_min)<=due{return Err(err("completed backup cannot authorize/protect next complete recovery window; original immutable custody retained"))}Ok(())
  };
  check_next(original_retained)?;
  let release=match (purpose,pending){
   (BackupPurpose::InitialRoot,None)=>{
    let mut acks=Vec::new();
    for member in group.replica_nodes.iter().filter(|m|m.voter){
     let ack=if member.placement==*self.root.placement(){
      self.root.qualify_local_root_recovery(self.local.clone(),completed,&proof,manifest.to_vec(),self.authority.clone(),self.clock.clone(),deadline).await?
     }else{self.network.recover(member,group.membership_log_id,ready,completed,&proof,manifest,deadline).await?};acks.push(ack);
    }
    acks.sort_by_key(|a|a.node_id);check_next(acks.iter().map(|a|a.retained_through).min().ok_or_else(||err("empty actual voter proof"))?)?;
    self.root.declare_root_recovery_retention(RootGenesisRetentionProof{completed_at:completed,backup:proof,acks},self.clock.clone(),deadline).await?
   },
   (BackupPurpose::ScopeRecovery(p),Some(GroupRecoveryPending::ScopeProvision(pending))) if p.pending_scope_id==pending.route.scope_id&&p.pending_created==pending.created=>{
    let mut acks=Vec::new();
    for member in group.replica_nodes.iter().filter(|m|m.voter){
     let ack=if member.placement==*self.root.placement(){
      self.root.qualify_local_scope_recovery(self.local.clone(),completed,&proof,manifest.to_vec(),self.authority.clone(),self.clock.clone(),deadline).await?
     }else{self.network.recover_scope(member,group.membership_log_id,completed,&proof,manifest,deadline).await?};acks.push(ack);
    }
    acks.sort_by_key(|a|a.node_id);check_next(acks.iter().map(|a|a.retained_through).min().ok_or_else(||err("empty actual voter proof"))?)?;
    self.root.declare_scope_recovery(ScopeRecoveryReleaseProof{pending,completed_at:completed,backup:proof,acks},self.clock.clone(),deadline).await?
   },
   (BackupPurpose::FloorAdvance(p),Some(GroupRecoveryPending::FloorAdvance(pending))) if p.created==pending.created&&p.prior==pending.prior=>{
    let mut acks=Vec::new();
    for member in group.replica_nodes.iter().filter(|m|m.voter){
     let ack=if member.placement==*self.root.placement(){
      self.root.qualify_local_scope_recovery(self.local.clone(),completed,&proof,manifest.to_vec(),self.authority.clone(),self.clock.clone(),deadline).await?
     }else{self.network.recover_scope(member,group.membership_log_id,completed,&proof,manifest,deadline).await?};acks.push(ack);
    }
    acks.sort_by_key(|a|a.node_id);check_next(acks.iter().map(|a|a.retained_through).min().ok_or_else(||err("empty actual voter proof"))?)?;
    self.root.declare_floor_advance(FloorAdvanceReleaseProof{pending,completed_at:completed,backup:proof,acks},owner,self.clock.clone(),deadline).await?
   },
   _=>return Err(err("original completed backup purpose and current selected pending scope differ")),
  };
  let floor_hydration=self.root.hydrate_current_recovery_floor(deadline).await;
  Ok(RootBackupRunResult{released_at:release,floor_hydration})
 }

}
fn read_claim(p:&RootBackupPlan,object:&ImmutableObjectRef,offset:u64,length:u64,horizon:InstantValue,deadline:ReadDeadline)->wire::MetaBackupReadClaim{
 wire::MetaBackupReadClaim{route:Some(wire_route(p.route())),canonical_snapshot_manifest_sha256:p.capture().manifest_sha256.to_vec(),original:Some(wire_ref(object)),
 absolute_deadline:Some(wire_time(deadline.absolute_deadline())),offset:Some(offset),length:Some(length),required_through:Some(wire_time(horizon)),captured_archive_member:None}
}
fn read_object(client:&BackupProviderClient,rt:&tokio::runtime::Handle,p:&RootBackupPlan,object:&ImmutableObjectRef,
 horizon:InstantValue,deadline:ReadDeadline)->io::Result<Vec<u8>>{
 let size=u64::try_from(object.size_bytes).map_err(err)?;
 if size==0||size>CHUNK as u64{return Err(err("original manifest read bound"))}
 Ok(rt.block_on(client.read_range(read_claim(p,object,0,size,horizon,deadline),deadline))?.0)
}
struct OriginalReader{client:BackupProviderClient,rt:tokio::runtime::Handle,plan:RootBackupPlan,object:ImmutableObjectRef,
 position:u64,horizon:InstantValue,deadline:ReadDeadline}
impl Read for OriginalReader{
 fn read(&mut self,out:&mut[u8])->io::Result<usize>{
  let size=u64::try_from(self.object.size_bytes).map_err(err)?;if self.position>size{return Err(err("exact original backup read position"))}
  let len=(out.len().min(CHUNK) as u64).min(size-self.position);if len==0{return Ok(0)}
  let(data,_,_)=self.rt.block_on(self.client.read_range(read_claim(&self.plan,&self.object,self.position,len,self.horizon,self.deadline),self.deadline))?;
  if data.len() as u64!=len{return Err(err("exact original backup range length"))}
  out[..data.len()].copy_from_slice(&data);self.position+=len;Ok(data.len())
 }
}

mod coverage_maintenance;
mod receipt_retirement;

mod continuity_admission;
use continuity_admission::RootMaintenanceAdmission;
