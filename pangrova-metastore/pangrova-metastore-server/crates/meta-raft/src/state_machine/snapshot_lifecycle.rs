//! Same-DB inactive generation snapshot lifecycle. The existing log adapter
//! retains the same GroupDb Arc; only the canonical state selector moves.
//! No in-place active state overwrite and no alternate DB.
use crate::codec::{MetaConfig,log_from_library,log_to_library,stored_from_library,decode_stored_membership};
use std::{collections::{BTreeMap,BTreeSet}, io, sync::Arc};
use sha2::Digest;
use meta_protocol::watch_model::{self,WatchWatermark,WatchEvent,WatchClosure,WatchRelativeValue,FEATURE_WATCH_JOURNAL};
use meta_storage::{AtomicBatch,CommitOutcome,Family,GroupDb,GroupDirectory,StorageIdentity,ReadView,ScanStart,StateFamily};
use meta_protocol::{
    snapshot_model::{SnapshotContent,SnapshotFamily,SnapshotLimits,SnapshotManifest,SnapshotWriter,read_snapshot},
    state_model::{self,GroupPlacementIdentity,ReceiptBudget,RelativeValue,ValidatedRelativeRecord,ACTIVE_GENERATION_KEY,GENERATION_HIGH_WATER_KEY,
        LAST_APPLIED_KEY,APPLIED_MEMBERSHIP_KEY,SNAPSHOT_SELECTION_KEY},
    worker_model::{self,WorkerRelativeValue,WorkerRegistrationRecord,WorkerLeaseRecord,WorkerRetiredIdentity,WorkerRegistryBudget,WorkerLifecycle},
    receipt_archive_model::{ArchiveRoot,retention::{ArchiveRetentionPolicy,FEATURE_ARCHIVE,advance_terminal_watermark},transfer::ArchiveTransferState,safety::ArchiveSafetyBarrier},
    storage_model::{CodecError,max_encoded_envelope_bytes,STORAGE_FORMAT},
};
use openraft::{
    OptionalSend,RaftSnapshotBuilder,
    storage::{RaftStateMachine,EntryResponder},
    type_config::alias::{SnapshotMetaOf,SnapshotOf,StoredMembershipOf,LogIdOf},
};
use futures_util::Stream;
use tokio::sync::Semaphore;
use meta_state_machine::{WorkerSnapshotProof,require_member,require_retired_relationship};
use super::apply_core::{ApplyCore,Inner};
use meta_storage::{ArtifactStore,SnapshotData as PhysicalSnapshot,StagingFile};
use super::snapshot_install_data::{SnapshotData,Provenance,SnapshotGrantIdentity,FinalGrantCheck};
use meta_protocol::snapshot_install_grant::{self,FEATURE_SNAPSHOT_INSTALL_GRANT};
use meta_protocol::scope_recovery_slots::{RecoveryRoleSlots,RecoveryGrantSlots,RecoveryVersionUse};
use meta_state_machine::ApplyLimits;
use crate::recovery_floor_guard::{self,Gate as RecoveryGate,GroupRecoveryRuntime};
use super::{root_recovery_local::{RootCaptureFacts,RootRecoveryArchiveSession,read_released_floor_authority},read_deadline::ReadDeadline};
use meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage;

struct FloorArtifact{
    facts:RootCaptureFacts,grants:Vec<SnapshotGrantIdentity>,session:Option<std::sync::Mutex<Box<dyn RootRecoveryArchiveSession>>>,deadline:ReadDeadline,
    last_observed:meta_protocol::command_model::InstantValue,
}
struct CapturedSnapshot{data:PhysicalSnapshot,floor:Option<FloorArtifact>,already_selected:bool}
enum CapturePlan{
    Floor{context:GroupRecoveryRuntime,facts:RootCaptureFacts,apply:ApplyLimits},
    Held,
}
pub(crate) struct FloorHydrationPlan{owner:Arc<SnapshotOwner>,context:GroupRecoveryRuntime,facts:RootCaptureFacts,apply:ApplyLimits,deadline:ReadDeadline}
pub(crate) struct PreparedFloorArtifact{owner:Arc<SnapshotOwner>,capture:CapturedSnapshot}
impl FloorHydrationPlan{
    pub(crate) async fn execute(self)->io::Result<PreparedFloorArtifact>{
        let Self{owner,context,facts,apply,deadline}=self;
        let permit=tokio::time::timeout_at(deadline.end,context.authority.provider_io_permits().acquire_owned()).await.map_err(ioerr)?.map_err(ioerr)?;
        tokio::time::timeout_at(deadline.end,tokio::task::spawn_blocking(move||{
            let _permit=permit;
            let mut capture=owner.hydrate_floor(context,facts,apply,deadline)?;
            let floor=capture.floor.as_mut().ok_or_else(||err("actual floor hydration proof missing"))?;
            let mut session=floor.session.take().ok_or_else(||err("floor provider session already consumed"))?.into_inner().map_err(|_|err("floor provider session poisoned"))?;
            if session.local_grants()?!=floor.grants{return Err(err("floor current provider role changed before selection"))}
            let now=session.current_clock()?;
            if now.nano%1000!=0||now>=floor.facts.expires_at||floor.deadline.check(now,Some(floor.last_observed)).is_err(){return Err(err("floor provider authority expired before selection"))}
            floor.last_observed=now;drop(session);
            Ok(PreparedFloorArtifact{owner,capture})
        })).await.map_err(ioerr)?.map_err(ioerr)?
    }
}


fn err(s:&'static str)->io::Error{io::Error::new(io::ErrorKind::InvalidData,s)}
fn ioerr(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

#[derive(Clone,Copy)]
pub struct SnapshotRuntimeLimits {
    pub stage_records:usize,
    pub stage_bytes:usize,
    pub artifact_files:usize,
    pub artifact_bytes:u64,
    pub max_inactive_records:u64,
    pub max_inactive_bytes:u64,
    pub gc_records:usize,
    pub gc_bytes:usize,
    pub uniqueness_records:usize,
    pub uniqueness_bytes:usize,
}
enum NewGroupMarker{
 Root(meta_protocol::root_genesis::RootGenesisCommitment),
 Target(meta_protocol::group_provision_model::GroupBootstrapMarker),
 #[cfg(test)] Diagnostic,
}
struct SnapshotOwner{
    crypto:Arc<rustls::crypto::CryptoProvider>,
    artifacts:ArtifactStore,
    cluster:Vec<u8>,
    group:Vec<u8>,
    placement:GroupPlacementIdentity,
    grant_scope_capacity:usize,
    limits:SnapshotLimits,
    runtime:SnapshotRuntimeLimits,
}
impl SnapshotOwner {
    fn relative(&self,generation:u64,key:&[u8])->io::Result<Vec<u8>>{
        let prefix=state_model::generation_prefix(generation).map_err(ioerr)?;
        let relative=key.strip_prefix(prefix.as_slice()).ok_or_else(||err("state cursor outside selected generation"))?;
        Ok(relative.to_vec())
    }

    fn typed(&self,manifest:&SnapshotManifest,family:SnapshotFamily,key:&[u8],value:&[u8],apply:ApplyLimits)
        ->Result<ValidatedRelativeRecord,CodecError>{
        let rec=state_model::validate_relative_record(family==SnapshotFamily::Auxiliary,key,value,
            apply.max_receipt_bytes,apply.max_anchors)?;
        if manifest.last_applied.is_none_or(|id|rec.revision>id.index){return Err(CodecError::Inconsistent)}
        if let RelativeValue::Watch(w)=&rec.value{
            let id=manifest.last_applied.ok_or(CodecError::Inconsistent)?;
            match &w.value{WatchRelativeValue::Event(e)=>if !e.position.log.at_or_before(id){return Err(CodecError::Inconsistent)},WatchRelativeValue::Watermark(m)=>m.require_applied(id)?}
        }
        if let RelativeValue::SnapshotInstallGrant(cell)=&rec.value{
            if manifest.last_applied.is_none_or(|id|!cell.revision.at_or_before(id)){return Err(CodecError::Inconsistent)}
            for v in cell.current.iter().chain(cell.pending.iter()).chain(cell.ordinary.iter()){let grant=&v.record;if grant.target.cluster_incarnation!=self.cluster||grant.target.group_id!=self.group{return Err(CodecError::Inconsistent)}}
        }
        if let RelativeValue::Directory(directory)=&rec.value{
            if let meta_protocol::root_directory_model::DirectoryRelativeValue::GenesisHistory(history)=&directory.value{
                history.require_applied(manifest.last_applied.ok_or(CodecError::Inconsistent)?)?;
            }
        }
        if let RelativeValue::SnapshotArchiveAdminRole(cell)=&rec.value{if manifest.last_applied.is_none_or(|id|!cell.revision.at_or_before(id)){return Err(CodecError::Inconsistent)}}
        if let RelativeValue::Route{binding,..}=&rec.value {
            if binding.cluster_incarnation!=self.cluster||binding.group_id!=self.group{return Err(CodecError::Inconsistent)}
        }
        Ok(rec)
    }

    fn get(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{
        view.read(family,key).map_err(ioerr)?.ok_or_else(||err("snapshot generation missing exact referenced record"))
    }

    fn worker_pool_actor(view:&ReadView<'_>,generation:u64,identity:&worker_model::WorkerIdentity)->io::Result<meta_protocol::root_directory_model::RootActorEnrollment>{
        use meta_protocol::root_directory_model::{self,RootActorEnrollment,RootActorProcess};
        let process_key=RootActorProcess::worker_identity_key(generation,identity).map_err(ioerr)?;
        let(_,process)=RootActorProcess::decode(&Self::get(view,Family::State,&process_key)?).map_err(ioerr)?;
        let actor_key=root_directory_model::actor_enrollment_key(generation,process.certificate_sha256).map_err(ioerr)?;
        let(_,actor)=RootActorEnrollment::decode(&Self::get(view,Family::State,&actor_key)?).map_err(ioerr)?;
        if process.key(generation).map_err(ioerr)?!=process_key||RootActorProcess::for_actor(&actor).map_err(ioerr)?!=process{return Err(err("snapshot worker permanent root process mismatch"))}
        Ok(actor)
    }

    fn recovery_version_closure(&self,view:&ReadView<'_>,g:u64,manifest:&SnapshotManifest,route:&meta_protocol::command_model::MetaScopeRoute,usage:&RecoveryVersionUse)->io::Result<()> {
        use meta_protocol::{root_directory_model::{self,ScopeRoute,RouteState},root_scope_model::scope_recovery_pending_key,floor_advance::{GroupRecoveryPending,FloorAdvanceAttempt},scope_recovery_release::{scope_recovery_qualified_key,ScopeRecoveryQualified},group_recovery_floor::{group_recovery_floor_key,GroupRecoveryFloor}};
        let prior=manifest.last_applied.ok_or_else(||err("recovery version missing full applied boundary"))?;
        match usage{RecoveryVersionUse::Ordinary|RecoveryVersionUse::RootOrdinary=>{if route.scope_id!=root_directory_model::ROOT_DIRECTORY_SCOPE{return Err(err("ordinary root role/grant cannot authorize a non-root scope"))}Ok(())},RecoveryVersionUse::ScopedOrdinary(witness)=>{
            let q=ScopeRecoveryQualified::decode(&Self::get(view,Family::State,&scope_recovery_qualified_key(g,&route.scope_id).map_err(ioerr)?)?).map_err(ioerr)?;let r=ScopeRoute::decode(&Self::get(view,Family::State,&root_directory_model::scope_key(g,&route.scope_id).map_err(ioerr)?)?).map_err(ioerr)?;let(_,policy)=ArchiveRetentionPolicy::decode(&Self::get(view,Family::State,&state_model::archive_retention_key(g,&route.scope_id).map_err(ioerr)?)?).map_err(ioerr)?;let(_,budget)=ReceiptBudget::decode(&Self::get(view,Family::State,&state_model::receipt_budget_key(g,&route.scope_id).map_err(ioerr)?)?).map_err(ioerr)?;witness.require_current(&q,&r,&policy,&budget,prior).map_err(ioerr)
        },RecoveryVersionUse::Pending(attempt)=>{
            let raw=Self::get(view,Family::State,&scope_recovery_pending_key(g).map_err(ioerr)?)?;let GroupRecoveryPending::ScopeProvision(p)=GroupRecoveryPending::decode(&raw).map_err(ioerr)? else{return Err(err("snapshot scope pending role/grant has wrong pending kind"))};
            if p.route.scope_id!=attempt.pending_scope_id||p.created!=attempt.created||p.route.group_id!=route.group_id||p.route.cluster_incarnation!=route.cluster_incarnation||!p.created.at_or_before(prior){return Err(err("snapshot pending grant/role does not match original pending scope"))}
            let r=ScopeRoute::decode(&Self::get(view,Family::State,&root_directory_model::scope_key(g,&attempt.pending_scope_id).map_err(ioerr)?)?).map_err(ioerr)?;if r.state!=RouteState::Provisioning||r.binding().map_err(ioerr)?!=p.route{return Err(err("snapshot pending recovery scope not provisioning"))}Ok(())
        },RecoveryVersionUse::PendingAdvance(attempt)=>{
            let raw=Self::get(view,Family::State,&scope_recovery_pending_key(g).map_err(ioerr)?)?;let GroupRecoveryPending::FloorAdvance(p)=GroupRecoveryPending::decode(&raw).map_err(ioerr)? else{return Err(err("snapshot pending maintenance role/grant wrong pending kind"))};
            if FloorAdvanceAttempt::from_pending(&p).map_err(ioerr)?!=*attempt||!p.created.at_or_before(prior)||p.route.group_id!=route.group_id||p.route.cluster_incarnation!=route.cluster_incarnation{return Err(err("snapshot pending maintenance role/grant wrong exact attempt"))}
            let r=ScopeRoute::decode(&Self::get(view,Family::State,&root_directory_model::scope_key(g,&route.scope_id).map_err(ioerr)?)?).map_err(ioerr)?;if !r.permits_ordinary(route).map_err(ioerr)?{return Err(err("snapshot pending maintenance role/grant wrong active target"))}Ok(())
        },RecoveryVersionUse::QualifiedAdvance{attempt,floor,activation,proof_sha256}=>{
            let f=GroupRecoveryFloor::decode(&Self::get(view,Family::State,&group_recovery_floor_key(g).map_err(ioerr)?)?).map_err(ioerr)?;f.require_applied(prior).map_err(ioerr)?;
            if f.advanced_from.as_ref().is_none_or(|v|v.attempt!=*attempt)||f.floor()!=*floor||f.recorded_at!=*activation||f.proof_sha256!=*proof_sha256||f.group_id!=route.group_id||f.cluster_incarnation!=route.cluster_incarnation{return Err(err("snapshot qualified maintenance role/grant wrong floor"))}
            let r=ScopeRoute::decode(&Self::get(view,Family::State,&root_directory_model::scope_key(g,&route.scope_id).map_err(ioerr)?)?).map_err(ioerr)?;if !r.permits_ordinary(route).map_err(ioerr)?{return Err(err("snapshot qualified maintenance role/grant wrong active target"))}Ok(())
        },RecoveryVersionUse::Qualified{attempt,floor,activation,proof_sha256}=>{
            let f=GroupRecoveryFloor::decode(&Self::get(view,Family::State,&group_recovery_floor_key(g).map_err(ioerr)?)?).map_err(ioerr)?;f.require_applied(prior).map_err(ioerr)?;if f.floor()!=*floor||f.recorded_at!=*activation||f.proof_sha256!=*proof_sha256||f.group_id!=route.group_id||f.cluster_incarnation!=route.cluster_incarnation{return Err(err("snapshot qualified role/grant not bound exact current recovery floor"))}
            let q=ScopeRecoveryQualified::decode(&Self::get(view,Family::State,&scope_recovery_qualified_key(g,&attempt.pending_scope_id).map_err(ioerr)?)?).map_err(ioerr)?;if q.created!=attempt.created||q.floor_applied!=*floor||q.activated!=*activation||q.proof_sha256!=*proof_sha256||q.membership!=f.membership{return Err(err("snapshot qualified recovery version differs from exact activation witness"))}
            let r=ScopeRoute::decode(&Self::get(view,Family::State,&root_directory_model::scope_key(g,&attempt.pending_scope_id).map_err(ioerr)?)?).map_err(ioerr)?;q.require_route(&r,prior).map_err(ioerr)
        }}
    }

    fn cross_check(&self,view:&ReadView<'_>,generation:u64,manifest:&SnapshotManifest,
        rec:&ValidatedRelativeRecord,apply:ApplyLimits)->io::Result<()>{
        let scope=&rec.scope_id;
        super::authority_snapshot::closure(view,generation,manifest,rec,self.crypto.as_ref())?;
        for (key,kind) in [
            (state_model::route_key(generation,scope).map_err(ioerr)?,1u8),
            (state_model::clock_key(generation,scope).map_err(ioerr)?,5u8),
            (state_model::receipt_budget_key(generation,scope).map_err(ioerr)?,6u8),
        ]{
            let raw=Self::get(view,Family::State,&key)?;
            let relative=self.relative(generation,&key)?;
            let required=self.typed(manifest,SnapshotFamily::State,&relative,&raw,apply).map_err(ioerr)?;
            if required.scope_id!=*scope||relative.first()!=Some(&kind){return Err(err("snapshot original route/clock/budget scope mismatch"))}
            if let RelativeValue::ReceiptBudget(budget)=required.value{
                apply.require_committed_budget(&budget)?;
                if scope.as_slice()==worker_model::WORKER_REGISTRY_SCOPE{
                    worker_model::require_full_worker_receipt_policy(&budget).map_err(ioerr)?;
                }
            }
        }
        if scope.as_slice()==worker_model::WORKER_REGISTRY_SCOPE{
            let key=worker_model::worker_budget_key(generation,scope).map_err(ioerr)?;
            let raw=Self::get(view,Family::State,&key)?;
            let relative=self.relative(generation,&key)?;
            let v=self.typed(manifest,SnapshotFamily::State,&relative,&raw,apply).map_err(ioerr)?;
            if !matches!(&v.value,RelativeValue::Worker(worker) if matches!(&worker.value,WorkerRelativeValue::Budget(_))){
                return Err(err("canonical worker route lacks exact committed registry budget"));
            }
            let watch_key=watch_model::watermark_key(generation,scope).map_err(ioerr)?;
            let watch_raw=Self::get(view,Family::State,&watch_key)?;
            let watch=WatchWatermark::decode(&watch_raw).map_err(ioerr)?;
            watch.require_applied(manifest.last_applied.ok_or_else(||err("worker journal missing applied boundary"))?).map_err(ioerr)?;
        }
        if let RelativeValue::SnapshotArchiveAdminRole(cell)=&rec.value{
            let route_key=state_model::route_key(generation,scope).map_err(ioerr)?;let(_,route,_)=state_model::decode_route(&Self::get(view,Family::State,&route_key)?).map_err(ioerr)?;
            for version in cell.current.iter().chain(cell.pending.iter()).chain(cell.ordinary.iter()){
                let role=&version.record;if role.active&&role.route!=route{return Err(err("snapshot active admin role must be invalidated on original scope route change"))}
                self.recovery_version_closure(view,generation,manifest,&route,&version.usage)?;
                if role.actor.execution_id!=meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID{return Err(err("snapshot archive role lacks exact reserved root anchor"))}let owner_scope=meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE;
                let key=state_model::anchor_key(generation,owner_scope,&role.actor.execution_id).map_err(ioerr)?;let(_,a)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
                if a.anchor.fencing_token<role.actor.fencing_token||(a.anchor.fencing_token==role.actor.fencing_token&&(a.anchor.owner_id!=role.actor.owner_id||a.anchor.owner_incarnation!=role.actor.owner_incarnation)){return Err(err("snapshot admin role actor highwater missing"))}
            }
        }
        if let RelativeValue::SnapshotInstallGrant(cell)=&rec.value{
            let route_key=state_model::route_key(generation,scope).map_err(ioerr)?;let(_,route,_)=state_model::decode_route(&Self::get(view,Family::State,&route_key)?).map_err(ioerr)?;
            for version in cell.current.iter().chain(cell.pending.iter()).chain(cell.ordinary.iter()){
                let grant=&version.record;if grant.active&&route!=grant.route{return Err(err("snapshot active install grant must be invalidated on original scope route change"))}self.recovery_version_closure(view,generation,manifest,&route,&version.usage)?;
                if grant.actor.execution_id!=meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID{return Err(err("snapshot install grant lacks exact reserved root anchor"))}let owner_scope=meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE;
                let anchor_key=state_model::anchor_key(generation,owner_scope,&grant.actor.execution_id).map_err(ioerr)?;let(_,anchor)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&anchor_key)?).map_err(ioerr)?;
                if anchor.anchor.execution_id!=grant.actor.execution_id||anchor.anchor.fencing_token<grant.actor.fencing_token||(anchor.anchor.fencing_token==grant.actor.fencing_token&&(anchor.anchor.owner_id!=grant.actor.owner_id||anchor.anchor.owner_incarnation!=grant.actor.owner_incarnation)){return Err(err("snapshot grant original actor highwater missing"))}
            }
        }
        if matches!(&rec.value,RelativeValue::Route{..}){
        // Every provisioned logical scope has one explicit current archive
        // root, retention policy and bounded pending transfer (no fallback).
        // Decode each against the exact durable original receipt limits.
        let key=state_model::receipt_budget_key(generation,scope).map_err(ioerr)?;
        let (_,budget)=ReceiptBudget::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
        let key=state_model::archive_retention_key(generation,scope).map_err(ioerr)?;
        let policy_raw=Self::get(view,Family::State,&key)?;let (_,policy)=ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;
        let limits=policy.limits(&budget).map_err(ioerr)?;
        let key=state_model::archive_root_key(generation,scope).map_err(ioerr)?;
        let (_,root)=ArchiveRoot::decode(&Self::get(view,Family::State,&key)?,limits).map_err(ioerr)?;
        let key=state_model::archive_transfer_key(generation,scope).map_err(ioerr)?;
        let (transfer_revision,transfer)=ArchiveTransferState::decode(&Self::get(view,Family::State,&key)?,limits.max_object_bytes).map_err(ioerr)?;
        let key=state_model::archive_safety_key(generation,scope).map_err(ioerr)?;
        let (_,barrier)=ArchiveSafetyBarrier::decode(&Self::get(view,Family::State,&key)?,limits.max_object_bytes).map_err(ioerr)?;
        if barrier.scope_id!=*scope{return Err(err("archive safety barrier scope mismatch"))}

        let key=state_model::clock_key(generation,scope).map_err(ioerr)?;
        let (_,clock)=state_model::decode_clock(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
        let applied=manifest.last_applied.ok_or_else(||err("archive scope without explicit applied boundary"))?;
        barrier.coverage.require_applied(applied).map_err(ioerr)?;
        transfer.require_applied(transfer_revision,applied).map_err(ioerr)?;
        let (_,archive_route,_)=state_model::decode_route(&Self::get(view,Family::State,&state_model::route_key(generation,scope).map_err(ioerr)?)?).map_err(ioerr)?;
        transfer.require_current_route(&archive_route).map_err(ioerr)?;
        if let Some(active)=transfer.active.receipt(){
            let mut evidence=meta_state_machine::AdminPreimages::default();
            meta_state_machine::require_original_provider_slot_custody(view,generation,applied,&archive_route,&active.receipt,&mut evidence)?;
            if let Some(index)=&active.index{meta_state_machine::require_original_provider_slot_custody(view,generation,applied,&archive_route,index,&mut evidence)?;}
        }
        if (!meta_protocol::receipt_archive_model::safety::terminal_archive_scope(scope)||self.limits.supported_features&meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY==0)
            &&(barrier.coverage.progress.is_some()||barrier.coverage.completed.is_some()||barrier.coverage.last_cancelled.is_some()){return Err(err("snapshot coverage unsupported for original scope capability"))}

        if let Some(progress)=&barrier.coverage.progress{
            let (_,route,_)=state_model::decode_route(&Self::get(view,Family::State,&state_model::route_key(generation,scope).map_err(ioerr)?)?).map_err(ioerr)?;
            if progress.identity.route!=route||progress.identity.policy!=<[u8;32]>::from(sha2::Sha256::digest(&policy_raw)){return Err(err("snapshot current coverage cursor route/policy differs"))}
            progress.require_selected(&root,&transfer,applied,limits).map_err(ioerr)?;
        }
        if scope.as_slice()==meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE{
            use meta_protocol::receipt_archive_model::root_backup::{RootBackupTransfer,root_backup_key};
            let (r,backup)=RootBackupTransfer::decode(&Self::get(view,Family::State,&root_backup_key(generation).map_err(ioerr)?)?).map_err(ioerr)?;
            if r>applied.index{return Err(err("root backup revision beyond exact applied boundary"))}
            backup.require_owner(&transfer).map_err(ioerr)?;backup.require_applied(r,applied).map_err(ioerr)?;
            let history=meta_protocol::root_genesis::RootGenesisHistory::decode(&Self::get(view,Family::State,&meta_protocol::root_genesis::root_genesis_history_key(generation).map_err(ioerr)?)?).map_err(ioerr)?;
            if let Some(a)=&backup.attempt{
                let mut evidence=meta_state_machine::AdminPreimages::default();
                for slot in [&a.manifest,&a.content]{meta_state_machine::require_original_provider_slot_custody(view,generation,applied,&archive_route,slot,&mut evidence)?;}
                use meta_protocol::{receipt_archive_model::root_backup::BackupPurpose,floor_advance::{GroupRecoveryPending,FloorAdvanceAttempt}};
                match &a.capture.purpose{
                  BackupPurpose::InitialRoot=>if history.marker.retention_released.is_some(){return Err(err("initial root backup remains unresolved after root release"))},
                  BackupPurpose::ScopeRecovery(p)=>{
                    if history.marker.retention_released.is_none(){return Err(err("scoped recovery predates original root release"))}
                    let raw=Self::get(view,Family::State,&meta_protocol::root_scope_model::scope_recovery_pending_key(generation).map_err(ioerr)?)?;
                    let GroupRecoveryPending::ScopeProvision(pending)=GroupRecoveryPending::decode(&raw).map_err(ioerr)? else{return Err(err("root backup wrong scope-pending kind"))};
                    if pending.route.scope_id!=p.pending_scope_id||pending.created!=p.pending_created||<[u8;32]>::from(sha2::Sha256::digest(&raw))!=p.pending_sha256{return Err(err("root backup exact original scope-pending identity differs"))}
                  },
                  BackupPurpose::FloorAdvance(p)=>{
                    if history.marker.retention_released.is_none(){return Err(err("floor advancement predates original root release"))}
                    let raw=Self::get(view,Family::State,&meta_protocol::root_scope_model::scope_recovery_pending_key(generation).map_err(ioerr)?)?;
                    let GroupRecoveryPending::FloorAdvance(pending)=GroupRecoveryPending::decode(&raw).map_err(ioerr)?else{return Err(err("root backup wrong maintenance-pending kind"))};
                    let attempt=FloorAdvanceAttempt::from_pending(&pending).map_err(ioerr)?;
                    if attempt.created!=p.created||attempt.pending_sha256!=p.pending_sha256||pending.prior!=p.prior{return Err(err("root backup exact maintenance-pending identity differs"))}
                  },
                }
                a.capture.require_manifest(&a.canonical_manifest,self.limits,&self.cluster,&self.group).map_err(ioerr)?;
                if !a.capture.applied.at_or_before(applied)||a.capture.applied.index>=r{return Err(err("root backup capture must precede original reservation"))}
                let key=state_model::authoritative_anchor_key(generation,&a.holder.actor.execution_id).map_err(ioerr)?;
                let (_,original)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
                if original.anchor.fencing_token<a.holder.actor.fencing_token||(original.anchor.fencing_token==a.holder.actor.fencing_token&&(original.anchor.owner_id!=a.holder.actor.owner_id||original.anchor.owner_incarnation!=a.holder.actor.owner_incarnation)){return Err(err("root backup original holder highwater missing"))}
            }
            if let Some(c)=&backup.completed{
                if !c.completed_at.at_or_before(applied){return Err(err("root backup completion beyond exact applied boundary"))}
                c.proof.require(&self.cluster,&self.group,c.proof.applied().index,c.proof.required_horizon(),clock).map_err(ioerr)?;
            }
        }else if transfer.active.backup_sequence().is_some(){return Err(err("nonroot scope claims root backup reservation"))}

        if policy.scope_id!=*scope||root.scope_id!=*scope||transfer.scope_id!=*scope||transfer.cluster_incarnation!=self.cluster
            ||policy.safe_through_revision>applied.index||policy.safe_before>clock{return Err(err("archive scope/root/retention identity mismatch"))}
        // Initial explicit zero watermark has no admitted receipt before it;
        // a positive watermark must obey durable minimum replay window.
        if policy.safe_through_revision>0{advance_terminal_watermark(&policy,applied.index,clock).map_err(ioerr)?;}
        if let Some(v)=&barrier.verified{
            let route_raw=Self::get(view,Family::State,&state_model::route_key(generation,scope).map_err(ioerr)?)?;
            if v.route_sha256!=<sha2::Sha256 as sha2::Digest>::digest(&route_raw).as_slice()||!v.issued_at.at_or_before(applied)||v.current_covered_root!=root.commitment(limits).map_err(ioerr)?||!v.backup.applied().at_or_before(applied)||v.safe_before>clock{return Err(err("archive safety barrier exact current root/backup boundary mismatch"))}
            v.backup.require(&self.cluster,&self.group,v.safe_through_revision,v.required_archive_through,clock).map_err(ioerr)?;
            if let Some(r)=&v.recovery{
                if r.sequence>transfer.highwater{return Err(err("archive recovery barrier exceeds original transfer highwater"));}
                if let Some(active)=transfer.active.receipt(){if active.sequence==r.sequence&&(active.actor.actor.execution_id!=v.actor.actor.execution_id||active.actor.actor.fencing_token<v.actor.actor.fencing_token||(active.actor.actor.fencing_token==v.actor.actor.fencing_token&&active.actor!=v.actor)){return Err(err("archive recovery barrier current held actor lineage mismatch"));}}
                if transfer_revision==v.issued_at.index{
                    let raw=Self::get(view,Family::State,&state_model::archive_transfer_key(generation,scope).map_err(ioerr)?)?;
                    if r.rebound_transfer_sha256!=<sha2::Sha256 as sha2::Digest>::digest(&raw).as_slice(){return Err(err("archive recovery barrier exact staged transfer mismatch"));}
                }
            }
            let key=state_model::authoritative_anchor_key(generation,&v.actor.actor.execution_id).map_err(ioerr)?;
            let (_,actor)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
            if actor.anchor.execution_id!=v.actor.actor.execution_id||actor.anchor.fencing_token<v.actor.actor.fencing_token||(actor.anchor.fencing_token==v.actor.actor.fencing_token&&(actor.anchor.owner_id!=v.actor.actor.owner_id||actor.anchor.owner_incarnation!=v.actor.actor.owner_incarnation)){return Err(err("archive safety barrier original actor highwater missing"))}
        }
        if let Some(active)=transfer.active.receipt(){
            if active.root_commitment!=root.commitment(limits).map_err(ioerr)?{return Err(err("pending archive transfer differs from selected root"))}
            let key=state_model::receipt_key(generation,scope,&active.operation_id).map_err(ioerr)?;
            let raw=Self::get(view,Family::Auxiliary,&key)?;
            if active.receipt.target.content_sha256!=active.receipt_sha256||active.receipt.target.size_bytes!=i64::try_from(raw.len()).map_err(ioerr)?
                ||<[u8;32]>::from(sha2::Sha256::digest(&raw))!=active.receipt_sha256{return Err(err("pending archive transfer lacks exact retained hot receipt"))}
            let key=state_model::authoritative_anchor_key(generation,&active.actor.actor.execution_id).map_err(ioerr)?;
            let (_,a)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
            if a.anchor.execution_id!=active.actor.actor.execution_id||a.anchor.fencing_token<active.actor.actor.fencing_token
                ||(a.anchor.fencing_token==active.actor.actor.fencing_token&&(a.anchor.owner_id!=active.actor.actor.owner_id||a.anchor.owner_incarnation!=active.actor.actor.owner_incarnation)){
                return Err(err("pending archive transfer lacks original execution actor highwater"));
            }
        }
        }
        match &rec.value {
            RelativeValue::Anchor(anchor)=>{
                let a=&anchor.anchor;
                let key=state_model::authoritative_owner_index_key(generation,&a.owner_id,&a.owner_incarnation,&a.execution_id).map_err(ioerr)?;
                let raw=Self::get(view,Family::Auxiliary,&key)?;
                let relative=self.relative(generation,&key)?;
                let v=self.typed(manifest,SnapshotFamily::Auxiliary,&relative,&raw,apply).map_err(ioerr)?;
                match v.value{
                    RelativeValue::OwnerIndex{index,..} if index.token==a.fencing_token&&index.version==anchor.version
                        &&v.revision==rec.revision=>(),
                    _=>return Err(err("snapshot anchor has no exact owner index")),
                }
                if let Some((parent,_historical_token))=&anchor.quality_parent {
                    // Original FK requires parent existence. Historical token
                    // can differ after parent reclaim; never rewrite it.
                    let key=state_model::authoritative_anchor_key(generation,parent).map_err(ioerr)?;
                    let raw=Self::get(view,Family::State,&key)?;
                    let relative=self.relative(generation,&key)?;
                    let v=self.typed(manifest,SnapshotFamily::State,&relative,&raw,apply).map_err(ioerr)?;
                    if !matches!(v.value,RelativeValue::Anchor(_)){return Err(err("snapshot quality parent closure missing"))}
                }
            }
            RelativeValue::OwnerIndex{owner_id,owner_incarnation,execution_id,index}=>{
                let key=state_model::authoritative_anchor_key(generation,execution_id).map_err(ioerr)?;
                let raw=Self::get(view,Family::State,&key)?;
                let relative=self.relative(generation,&key)?;
                let v=self.typed(manifest,SnapshotFamily::State,&relative,&raw,apply).map_err(ioerr)?;
                match v.value{
                    RelativeValue::Anchor(a) if &a.anchor.owner_id==owner_id&&&a.anchor.owner_incarnation==owner_incarnation
                        &&index.token==a.anchor.fencing_token&&index.version==a.version&&v.revision==rec.revision=>(),
                    _=>return Err(err("snapshot owner index has no exact primary anchor")),
                }
            }
            RelativeValue::Worker(worker)=>{
                let scope=&worker.scope_id;
                let identity=match &worker.value{
                    WorkerRelativeValue::Registration(v)=>Some(&v.fence.identity),
                    WorkerRelativeValue::Lease(v)=>Some(&v.fence.identity),
                    WorkerRelativeValue::Retired(v)=>Some(&v.fence.identity),
                    WorkerRelativeValue::Budget(_)=>None,
                };
                if let Some(identity)=identity{
                    let key=worker_model::registration_key(generation,scope,identity).map_err(ioerr)?;
                    let registration=WorkerRegistrationRecord::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
                    let key=worker_model::lease_key(generation,scope,identity).map_err(ioerr)?;
                    let lease=WorkerLeaseRecord::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
                    let current=require_member(registration,lease)?;
                    let key=state_model::clock_key(generation,scope).map_err(ioerr)?;
                    let raw=Self::get(view,Family::State,&key)?;
                    let (_,floor)=state_model::decode_clock(&raw).map_err(ioerr)?;
                    if current.registered_at>floor{return Err(err("worker registration time exceeds exact committed scope clock floor"))}
                    if current.fence.identity.worker_id!=identity.worker_id{return Err(err("worker logical key differs from exact primary"))}
                    let key=worker_model::retired_identity_key(generation,scope,&current.fence.identity).map_err(ioerr)?;
                    let terminal=view.read(Family::Auxiliary,&key).map_err(ioerr)?;
                    match (&current.lifecycle,terminal){
                        (WorkerLifecycle::Retired,Some(raw))=>{
                            let retired=WorkerRetiredIdentity::decode(&raw).map_err(ioerr)?;
                            if retired.fence!=current.fence{return Err(err("current retired worker tombstone differs from exact current fence"))}
                            require_retired_relationship(&current,&retired)?;
                        }
                        (WorkerLifecycle::Retired,None)|(_,Some(_))=>return Err(err("worker terminal tombstone closure differs from current lifecycle")),
                        _=>(),
                    }
                    if let WorkerRelativeValue::Retired(retired)=&worker.value{require_retired_relationship(&current,retired)?;}
                }
            }
            _=>(),
        }
        Ok(())
    }

    fn scan<W:io::Write>(&self,view:&ReadView<'_>,generation:u64,manifest:&SnapshotManifest,
        apply:ApplyLimits,sink:W,allow_partial_reopen:bool)->io::Result<(W,SnapshotContent)>{
        let(start,end)=state_model::generation_range(generation).map_err(ioerr)?;
        let mut writer=SnapshotWriter::new(sink,self.limits);
        if let Some(raw)=view.read(Family::HardState,meta_protocol::group_provision_model::GROUP_BOOTSTRAP_KEY).map_err(ioerr)?{
            if !allow_partial_reopen||view.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?.is_some()||view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.is_some(){return Err(err("nonroot target bootstrap cannot publish snapshot before original recovery qualification"))}
            let marker=meta_protocol::group_provision_model::GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
            let body=marker.body().map_err(ioerr)?;
            if body.target_group_id!=self.group||body.root_route.cluster_incarnation!=self.cluster||body.capability_set&!self.limits.supported_features!=0||body.max_group_records>self.limits.max_records||body.max_group_bytes>self.limits.max_stream_bytes{return Err(err("nonroot target immutable body differs from actual placement limits"))}
            let cap_key=meta_protocol::root_scope_model::group_capacity_key(generation).map_err(ioerr)?;
            let cap_raw=view.read(Family::State,&cap_key).map_err(ioerr)?;
            match (marker.committed_at,cap_raw.as_ref()){
                (None,None)=>{if manifest.membership.log_id.is_some(){marker.require_initial_membership(&manifest.membership,self.limits.membership).map_err(ioerr)?;}},
                (Some(at),Some(raw))=>{
                    if manifest.last_applied.is_none_or(|v|!at.at_or_before(v)){return Err(err("nonroot target committed proof exceeds selected applied"))}
                    marker.require_initial_membership(&manifest.membership,self.limits.membership).map_err(ioerr)?;
                    let(r,cap)=meta_protocol::root_scope_model::GroupScopeCapacity::decode(raw).map_err(ioerr)?;
                    let empty=meta_protocol::root_scope_model::GroupScopeCapacity{max_records:body.max_group_records,max_bytes:body.max_group_bytes,reserved_records:0,reserved_bytes:0,reserved_hot_receipts:0};
                    let expected=empty.admit(1,u64::try_from(cap_key.len().checked_add(raw.len()).ok_or_else(||err("target capacity bound overflow"))?).map_err(ioerr)?,0).map_err(ioerr)?;
                    if r!=at.index||expected.as_ref()!=Some(&cap){return Err(err("nonroot target initial capacity differs from exact immutable body"))}
                }
                _=>return Err(err("nonroot target marker/capacity cardinality mismatch")),
            }
            for (family,physical) in [(SnapshotFamily::State,StateFamily::State),(SnapshotFamily::Auxiliary,StateFamily::Auxiliary)]{
                let mut cursor=view.state_cursor(physical,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
                let page=cursor.next_page(2,apply.scan_bytes).map_err(ioerr)?;
                if page.has_more||page.records.len()!=usize::from(family==SnapshotFamily::State&&cap_raw.is_some()){return Err(err("nonroot target bootstrap generation contains unqualified business state"))}
                for row in page.records{
                    if row.key!=cap_key||cap_raw.as_ref()!=Some(&row.value){return Err(err("unexpected nonroot target selected row"))}
                    let relative=self.relative(generation,&row.key)?;
                    let record=self.typed(manifest,family,&relative,&row.value,apply).map_err(ioerr)?;
                    writer.push(family,&relative,&row.value,&mut|_,_,_|Ok(record.required_features))?;
                }
            }
            return writer.finish()
        }
        // Original execution_anchor execution_id is globally unique; V362
        // additionally gives each non-null quality_parent_id at most one
        // child. Prove exact (not probabilistic) uniqueness across the
        // bounded whole generation, even across logical scope prefixes.
        let mut executions=BTreeSet::new();let mut parents=BTreeSet::new();let mut tokens=BTreeSet::new();
        let token_key=meta_protocol::execution_owner_model::token_key(generation).map_err(ioerr)?;
        let global_token=view.read(Family::State,&token_key).map_err(ioerr)?.map(|raw|{
            let (revision,highwater)=meta_protocol::execution_owner_model::ExecutionTokenHighwater::decode(&raw).map_err(ioerr)?;
            if revision==0||manifest.last_applied.is_none_or(|id|revision>id.index){return Err(err("global execution fencing counter exceeds exact selected applied"))}
            Ok::<_,io::Error>(highwater)
        }).transpose()?;
        let mut budgets:BTreeMap<Vec<u8>,(ReceiptBudget,u64,u64)>=BTreeMap::new();
        let mut grant_slots:BTreeMap<Vec<u8>,usize>=BTreeMap::new();
        let mut workers=WorkerSnapshotProof::new(self.runtime.uniqueness_records,self.runtime.uniqueness_bytes)?;
        let worker_scope=worker_model::WORKER_REGISTRY_SCOPE;
        let worker_budget_key=worker_model::worker_budget_key(generation,worker_scope).map_err(ioerr)?;
        if let Some(raw)=view.read(Family::State,&worker_budget_key).map_err(ioerr)?{
            let (_,budget)=WorkerRegistryBudget::decode(&raw).map_err(ioerr)?;
            workers.budget(worker_scope,budget)?;
        }

        let load_watch=|scope:&[u8]|->io::Result<Option<WatchClosure>>{
        let watch_key=watch_model::watermark_key(generation,scope).map_err(ioerr)?;
        let watch_raw=view.read(Family::State,&watch_key).map_err(ioerr)?;
        Ok(if let Some(raw)=watch_raw{
            let watermark=WatchWatermark::decode(&raw).map_err(ioerr)?;
            watermark.require_applied(manifest.last_applied.ok_or_else(||err("watch journal missing full applied identity"))?).map_err(ioerr)?;
            if watermark.max_events>self.limits.max_records||watermark.max_bytes>self.limits.max_stream_bytes{return Err(err("watch policy exceeds complete snapshot capacity"))}
            let mut closure=WatchClosure::new(scope,watermark).map_err(ioerr)?;
            let (lo,hi)=watch_model::event_range(generation,scope).map_err(ioerr)?;
            let mut cursor=view.state_cursor(StateFamily::Auxiliary,ScanStart::Inclusive(&lo),Some(&hi)).map_err(ioerr)?;
            loop{
                let page=cursor.next_page(apply.scan_records,apply.scan_bytes).map_err(ioerr)?;
                if page.records.is_empty()&&page.has_more{return Err(err("watch closure cursor made no progress"))}
                for row in page.records{
                    let relative=self.relative(generation,&row.key)?;
                    let event=WatchEvent::decode(&row.value).map_err(ioerr)?;
                    if watch_model::event_key(generation,scope,event.position.sequence).map_err(ioerr)?!=row.key{return Err(err("watch event key differs from canonical event"))}
                    self.typed(manifest,SnapshotFamily::Auxiliary,&relative,&row.value,apply).map_err(ioerr)?;
                    if let watch_model::WatchChange::WorkerTransportFenced{lease,certificate_sha256,..}=&event.change{
                        let actor_key=meta_protocol::root_directory_model::actor_enrollment_key(generation,*certificate_sha256).map_err(ioerr)?;
                        let process_key=meta_protocol::root_directory_model::RootActorProcess::worker_identity_key(generation,&lease.fence.identity).map_err(ioerr)?;
                        let actor=view.read(Family::State,&actor_key).map_err(ioerr)?.ok_or_else(||err("transport-fenced watch event lacks durable root enrollment"))?;
                        let process=view.read(Family::State,&process_key).map_err(ioerr)?.ok_or_else(||err("transport-fenced watch event lacks permanent process identity"))?;
                        event.require_worker_transport_revocation(&actor,&process).map_err(ioerr)?;
                    }
                    closure.event(&event).map_err(|_|err("watch retained events are not dense"))?;
                }
                if !page.has_more{break}
            }
            closure.finish_events().map_err(|_|err("watch retained event coverage differs from watermark"))?;
            Some(closure)
        }else{None})
        };
        let mut watch=load_watch(worker_scope)?;
        let source_scope=meta_protocol::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE;
        let mut catalog_watch=load_watch(source_scope)?;
        // This first typed state machine can only grow original receipts;
        // nonreceipt state is preserved/renewed with fixed canonical lengths.
        // Commit scope maxima must collectively fit the group's local
        // snapshot capability before serving. Local capacity is not a Raft
        // business limit; an undersized voter refuses placement.
        let mut future_records=0u64;let mut future_bytes=0u64;let mut future_hot=0u64;
        let mut authority=super::authority_snapshot::Accounting::load(view,generation)?;
        let mut execution=super::execution_owner_snapshot::ExecutionAccounting::load(view,generation)?;
        let mut journal=if let Some(applied)=manifest.last_applied.filter(|id|id.index>0){super::query_journal_snapshot::QueryJournalSnapshot::load(view,generation,applied,self.crypto.as_ref(),allow_partial_reopen,apply.scan_records,apply.scan_bytes)?}else{None};
        let mut source=super::source_generation_snapshot::SourceGeneration::load(view,generation,manifest,self.crypto.as_ref(),allow_partial_reopen)?;
        if source.is_some()!=catalog_watch.is_some(){return Err(err("source scope and original catalog watch watermark cardinality mismatch"))}

        let mut unique_records=0usize;let mut unique_bytes=0usize;
        for (family,storage_family) in [(SnapshotFamily::State,StateFamily::State),
            (SnapshotFamily::Auxiliary,StateFamily::Auxiliary)]{
            let mut cursor=view.state_cursor(storage_family,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
            loop{
                let page=cursor.next_page(apply.scan_records,apply.scan_bytes).map_err(ioerr)?;
                if page.records.is_empty()&&page.has_more{return Err(err("snapshot cursor made no progress"))}
                for row in page.records {
                    let key=self.relative(generation,&row.key)?;
                    let rec=self.typed(manifest,family,&key,&row.value,apply).map_err(ioerr)?;
                    self.cross_check(view,generation,manifest,&rec,apply)?;
                    if let RelativeValue::Anchor(anchor)=&rec.value{
                        // Root recovery and ordinary executions consume ONE
                        // global fence sequence. Both positive range and exact
                        // uniqueness must survive restart/import; a reverse
                        // index match alone does not prove token uniqueness.
                        let highwater=global_token.ok_or_else(||err("execution anchor lacks sole selected global fencing counter"))?;
                        highwater.require_issued(anchor.anchor.fencing_token).map_err(|_|err("snapshot execution fencing token exceeds sole selected global highwater"))?;
                        unique_records=unique_records.checked_add(1).ok_or_else(||err("snapshot token uniqueness count overflow"))?;
                        unique_bytes=unique_bytes.checked_add(std::mem::size_of::<u64>()).ok_or_else(||err("snapshot token uniqueness bytes overflow"))?;
                        if unique_records>self.runtime.uniqueness_records||unique_bytes>self.runtime.uniqueness_bytes{return Err(err("snapshot exact global token uniqueness proof capacity exhausted"))}
                        highwater.require_unique_current(anchor.anchor.fencing_token,&mut tokens).map_err(|_|err("snapshot duplicate globally issued execution fencing token"))?;
                        for(id,set)in std::iter::once((&anchor.anchor.execution_id,&mut executions))
                            .chain(anchor.quality_parent.as_ref().map(|(parent,_)|(parent,&mut parents))) {
                            unique_records=unique_records.checked_add(1).ok_or_else(||err("snapshot uniqueness count overflow"))?;
                            unique_bytes=unique_bytes.checked_add(id.len()).ok_or_else(||err("snapshot uniqueness byte overflow"))?;
                            if unique_records>self.runtime.uniqueness_records||unique_bytes>self.runtime.uniqueness_bytes{
                                return Err(err("snapshot exact uniqueness proof capacity exhausted"))
                            }
                            if !set.insert(id.clone()){return Err(err("snapshot duplicate execution id or quality parent"))}
                        }
                    }
                    let authority_owned=authority.record(generation,&rec.value,row.key.len(),row.value.len())?;
                    execution.record(view,generation,manifest,&rec,row.key.len(),row.value.len(),apply.scan_records,apply.scan_bytes)?;
                    if let RelativeValue::QueryJournal(record)=&rec.value{journal.as_mut().ok_or_else(||err("journal row without selected original scope"))?.observe(record)?;}
                    if let RelativeValue::SourceAuthority(record)=&rec.value{
                        source.as_mut().ok_or_else(||err("source authority row without selected original scope"))?.observe(record,&key,&row.value,catalog_watch.as_mut().ok_or_else(||err("source watch absent"))?)?;
                    }
                    if let RelativeValue::SourceScope(_)=&rec.value{if source.is_none(){return Err(err("source scope row without selected policy"))}}
                    let execution_owned=rec.scope_id==meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE&&(matches!(&rec.value,RelativeValue::Anchor(_)|RelativeValue::OwnerIndex{..}|RelativeValue::TaskWindow(_))||matches!(&rec.value,RelativeValue::ExecutionOwner(r) if !matches!(r.value,meta_protocol::execution_owner_model::ExecutionRelativeValue::Budget(_))));

                    if !authority_owned && !execution_owned && !super::source_generation_snapshot::owns(&rec) && !matches!(&rec.value,RelativeValue::Receipt(_)|RelativeValue::QueryJournal(meta_protocol::query_journal_acceptance::JournalRelativeRecord{value:meta_protocol::query_journal_acceptance::JournalRelativeValue::Primary(_)|meta_protocol::query_journal_acceptance::JournalRelativeValue::Idempotency(_),..}))
                        && !matches!(&rec.value,RelativeValue::SnapshotInstallGrant(_)|RelativeValue::SnapshotArchiveAdminRole(_))
                        && !matches!(&rec.value,RelativeValue::Directory(row) if matches!(&row.value,meta_protocol::root_directory_model::DirectoryRelativeValue::ScopeRecoveryQualified(_)))
                        && !matches!(&rec.value,RelativeValue::Watch(w) if matches!(&w.value,WatchRelativeValue::Event(_)))
                        && !matches!(&rec.value,RelativeValue::Worker(worker) if !matches!(&worker.value,WorkerRelativeValue::Budget(_))){
                        future_records=future_records.checked_add(1).ok_or_else(||err("snapshot future record count overflow"))?;
                        let value_bound=match &rec.value{
                            RelativeValue::Directory(row) if matches!(&row.value,meta_protocol::root_directory_model::DirectoryRelativeValue::GenesisHistory(_))=>match &row.value{meta_protocol::root_directory_model::DirectoryRelativeValue::GenesisHistory(history)=>history.max_encoded_bytes().map_err(ioerr)?,_=>unreachable!()},
                            RelativeValue::QueryJournal(_)=>max_encoded_envelope_bytes(meta_protocol::query_journal_provider::MAX_JOURNAL_PROVIDER_POLICY_BYTES).map_err(ioerr)?,
                            RelativeValue::ArchiveRoot(_)=>max_encoded_envelope_bytes(meta_protocol::immutable_root_ref::MAX_ROOT_REF_BYTES+256).map_err(ioerr)?,
                            RelativeValue::ArchiveRetention(_)=>max_encoded_envelope_bytes(512).map_err(ioerr)?,
                            RelativeValue::ArchiveTransfer(_)=>max_encoded_envelope_bytes(64*1024).map_err(ioerr)?,
                            RelativeValue::ArchiveSafety(_)=>max_encoded_envelope_bytes(if self.limits.supported_features&meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY!=0{meta_protocol::receipt_archive_model::safety::MAX_BARRIER_BYTES}else{32*1024}).map_err(ioerr)?,
                            RelativeValue::Directory(row) if matches!(&row.value,meta_protocol::root_directory_model::DirectoryRelativeValue::GroupRecoveryFloor(_))=>meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().map_err(ioerr)?,
                            RelativeValue::RootBackup(_)=>meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes().map_err(ioerr)?,
                            RelativeValue::Watch(w) if matches!(&w.value,WatchRelativeValue::Watermark(_))=>max_encoded_envelope_bytes(128).map_err(ioerr)?,
                            _=>row.value.len(),
                        };
                        let stored=row.key.len().checked_add(value_bound).ok_or_else(||err("snapshot future record byte overflow"))?;
                        future_bytes=future_bytes.checked_add(u64::try_from(stored).map_err(ioerr)?).ok_or_else(||err("snapshot future byte overflow"))?;
                    }
                    match &rec.value{
                        RelativeValue::ReceiptBudget(budget)=>{
                            // Bounded count and actual scope bytes are included
                            // in the same full-generation proof budget.
                            unique_records=unique_records.checked_add(1).ok_or_else(||err("snapshot budget scope count overflow"))?;
                            unique_bytes=unique_bytes.checked_add(rec.scope_id.len()).ok_or_else(||err("snapshot budget scope byte overflow"))?;
                            if unique_records>self.runtime.uniqueness_records||unique_bytes>self.runtime.uniqueness_bytes{
                                return Err(err("snapshot budget proof capacity exhausted"))
                            }
                            apply.require_committed_budget(budget)?;
                            future_hot=future_hot.checked_add(budget.max_count).ok_or_else(||err("committed hot proof roster overflow"))?;
                            if future_hot>meta_protocol::receipt_archive_model::snapshot_proof::MAX_HOT_PROOF_ROWS{return Err(err("complete group hot proof roster exceeds qualification capacity"))}
                            future_records=future_records.checked_add(budget.max_count).ok_or_else(||err("committed scope quota record sum overflow"))?;
                            future_bytes=future_bytes.checked_add(budget.max_bytes).ok_or_else(||err("committed scope quota byte sum overflow"))?;
                            if self.limits.supported_features&meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY!=0{
                                let (records,bytes)=meta_protocol::snapshot_install_grant::scope_recovery_capacity(&rec.scope_id).map_err(ioerr)?;
                                future_records=future_records.checked_add(records).ok_or_else(||err("scoped admin future grant records overflow"))?;
                                future_bytes=future_bytes.checked_add(bytes).ok_or_else(||err("complete future admin grant bytes overflow"))?;
                                if rec.scope_id!=meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE{let key=meta_protocol::scope_recovery_release::scope_recovery_qualified_key(generation,&rec.scope_id).map_err(ioerr)?;let max=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::max_encoded_bytes().map_err(ioerr)?;future_records=future_records.checked_add(1).ok_or_else(||err("scope qualification future count overflow"))?;future_bytes=future_bytes.checked_add(u64::try_from(key.len().checked_add(max).ok_or_else(||err("scope qualification future bytes overflow"))?).map_err(ioerr)?).ok_or_else(||err("scope qualification future bytes overflow"))?;}

                            }
                            if budgets.len()>=self.grant_scope_capacity{return Err(err("complete scoped snapshot grant roster exceeds selector capacity"))}
                            if budgets.insert(rec.scope_id.clone(),(*budget,0,0)).is_some(){
                                return Err(err("duplicate committed scope receipt budget"))
                            }
                        }
                        RelativeValue::Receipt(receipt)=>{
                            let (budget,count,bytes)=budgets.get_mut(&rec.scope_id).ok_or_else(||err("receipt has no exact committed scope budget"))?;
                            // State family precedes auxiliary. Decode/encode
                            // against committed limits in addition to hard
                            // local capability; exact physical storage bytes.
                            let actual=state_model::decode_operation_receipt(&row.value,budget.max_receipt_payload as usize,budget.max_roster_anchors as usize).map_err(ioerr)?;
                            if &actual!=receipt{return Err(err("receipt differs under committed scope policy"))}
                            if let state_model::OperationReceipt::Worker(r)=receipt{
                                let actor=Self::worker_pool_actor(view,generation,&r.identity)?;
                                r.require_qualified_pool(actor.qualified_worker_pool_id.as_deref()).map_err(|_|err("snapshot Worker receipt differs from immutable root-qualified pool"))?;
                            }
                            let amount=state_model::operation_receipt_storage_bytes(&rec.scope_id,receipt,budget.max_receipt_payload as usize).map_err(ioerr)?;
                            if u64::try_from(row.key.len().checked_add(row.value.len()).ok_or_else(||err("receipt occupancy overflow"))?).map_err(ioerr)?!=amount{
                                return Err(err("receipt stored bytes differ from canonical occupancy"))
                            }
                            *count=count.checked_add(1).ok_or_else(||err("receipt count overflow"))?;
                            *bytes=bytes.checked_add(amount).ok_or_else(||err("receipt bytes overflow"))?;
                            if *count>budget.max_count||*bytes>budget.max_bytes{return Err(err("snapshot scope receipt capacity exceeded"))}
                        }
                        RelativeValue::Worker(worker)=>{
                            let scope=&worker.scope_id;
                            let amount=worker.storage_bytes;
                            match &worker.value{
                                WorkerRelativeValue::Registration(v)=>{
                                    if !meta_state_machine::verify_inventory(&v.registration.capability_inventory)?{return Err(err("snapshot Worker original capability inventory invalid"))}
                                    let key=worker_model::lease_key(generation,scope,&v.fence.identity).map_err(ioerr)?;
                                    let lease=WorkerLeaseRecord::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
                                    let current=require_member(v.clone(),lease)?;
                                    let actor=Self::worker_pool_actor(view,generation,&current.fence.identity)?;
                                    if actor.qualified_worker_pool_id!=current.qualified_worker_pool_id{return Err(err("snapshot worker immutable pool/root process mismatch"))}
                                    workers.registration(scope,&current,amount)?;
                                }
                                WorkerRelativeValue::Lease(lease)=>{workers.lease(scope,amount)?;let process_key=meta_protocol::root_directory_model::RootActorProcess::worker_identity_key(generation,&lease.fence.identity).map_err(ioerr)?;let raw_process=view.read(Family::State,&process_key).map_err(ioerr)?.ok_or_else(||err("current worker lease lacks permanent root identity"))?;let(_,process)=meta_protocol::root_directory_model::RootActorProcess::decode(&raw_process).map_err(ioerr)?;let actor_key=meta_protocol::root_directory_model::actor_enrollment_key(generation,process.certificate_sha256).map_err(ioerr)?;let raw_actor=view.read(Family::State,&actor_key).map_err(ioerr)?.ok_or_else(||err("current worker lease lacks exact root enrollment"))?;watch.as_mut().ok_or_else(||err("worker lease lacks exact durable watch journal"))?.current_worker_lease(lease,&raw_actor,&raw_process).map_err(|_|err("worker transport fence/current lease watch closure invalid"))?;},
                                WorkerRelativeValue::Retired(_)=>workers.retired(scope,amount)?,
                                WorkerRelativeValue::Budget(_)=>(),
                            }
                        }
                        RelativeValue::SnapshotInstallGrant(_)=>{
                            let count=grant_slots.entry(rec.scope_id.clone()).or_default();*count=count.checked_add(1).ok_or_else(||err("snapshot install grant slots overflow"))?;
                            if *count>meta_protocol::snapshot_install_grant::MAX_SCOPE_GRANT_SLOTS{return Err(err("snapshot original install grant slots exceed bounded scope policy"))}
                        }
                        RelativeValue::Watch(w)=>match &w.value{
                            WatchRelativeValue::Event(_)=>if (w.scope_id==worker_scope&&watch.is_none())||(w.scope_id==source_scope&&catalog_watch.is_none()){return Err(err("watch event lacks original watermark"))},
                            WatchRelativeValue::Watermark(watermark)=>{future_records=future_records.checked_add(watermark.max_events).ok_or_else(||err("watch future record overflow"))?;future_bytes=future_bytes.checked_add(watermark.max_bytes).ok_or_else(||err("watch future byte overflow"))?;}
                        },
                        _=>(),
                    }
                    writer.push(family,&key,&row.value,&mut |_,_,_|Ok(rec.required_features))?;
                }
                if !page.has_more{break}
            }
        }
        if let Some(watch)=watch{watch.finish().map_err(ioerr)?;}
        if let Some(watch)=catalog_watch{watch.finish().map_err(ioerr)?;}
        if let Some(b)=execution.finish()?{
            future_records=future_records.checked_add(b.future_records().map_err(ioerr)?).ok_or_else(||err("execution future records overflow"))?;
            future_bytes=future_bytes.checked_add(b.max_bytes).ok_or_else(||err("execution future bytes overflow"))?;
        }
        if let Some(source)=source{
            let (n,b)=source.finish()?;let (fixed_n,fixed_b)=super::source_generation_snapshot::future_fixed(generation)?;
            future_records=future_records.checked_add(n).and_then(|v|v.checked_add(fixed_n)).ok_or_else(||err("source future records overflow"))?;
            future_bytes=future_bytes.checked_add(b).and_then(|v|v.checked_add(fixed_b)).ok_or_else(||err("source future bytes overflow"))?;
        }
        let (worker_records,worker_bytes)=workers.finish()?;
        let (authority_records,authority_bytes)=authority.finish()?;
        future_records=future_records.checked_add(authority_records).ok_or_else(||err("authority capacity count overflow"))?;
        future_bytes=future_bytes.checked_add(authority_bytes).ok_or_else(||err("authority capacity bytes overflow"))?;
        future_records=future_records.checked_add(worker_records).ok_or_else(||err("worker record capacity sum overflow"))?;
        future_bytes=future_bytes.checked_add(worker_bytes).ok_or_else(||err("worker byte capacity sum overflow"))?;
        if let Some(raw)=view.read(Family::State,&meta_protocol::root_scope_model::group_capacity_key(generation).map_err(ioerr)?).map_err(ioerr)?{
            let(_,cap)=meta_protocol::root_scope_model::GroupScopeCapacity::decode(&raw).map_err(ioerr)?;
            if future_records>cap.reserved_records||future_bytes>cap.reserved_bytes||future_hot!=cap.reserved_hot_receipts||cap.max_records>self.limits.max_records||cap.max_bytes>self.limits.max_stream_bytes{return Err(err("actual complete group snapshot maxima exceed signed committed reservation"))}
        }
        if future_records>self.limits.max_records||future_bytes>self.limits.max_stream_bytes{
            return Err(err("local snapshot capability cannot cover complete committed scope receipt budgets"))
        }
        let journal_reserved=journal.map(|v|v.finish()).transpose()?.unwrap_or_default();
        for(scope, (budget,count,bytes))in budgets{
            let expected=if scope==meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE{journal_reserved}else{super::query_journal_snapshot::QueryJournalReservedReceipts::default()};
            if budget.reserved_count!=expected.count||budget.reserved_bytes!=expected.bytes{return Err(err("snapshot scope receipt future reserve differs from exact records"))}
            if budget.used_count!=count||budget.used_bytes!=bytes{return Err(err("snapshot scope receipt counter differs from exact records"))}
        }
        writer.finish()
    }

    fn validate_artifact<R:io::Read>(&self,source:R,manifest_bytes:&[u8],apply:ApplyLimits)->io::Result<SnapshotManifest>{
        let m=SnapshotManifest::decode(manifest_bytes,self.limits).map_err(ioerr)?;
        read_snapshot(source,&m,&self.cluster,&self.group,self.limits,
            |f,k,v|self.typed(&m,f,k,v,apply).map(|r|r.required_features),|_,_,_|Ok(()))?;
        Ok(m)
    }

    fn library_meta(&self,m:&SnapshotManifest)->io::Result<SnapshotMetaOf<MetaConfig>>{
        let membership=m.membership.encode(self.limits.membership).map_err(ioerr)?;
        Ok(SnapshotMetaOf::<MetaConfig>{
            last_log_id:m.last_applied.map(log_to_library),
            last_membership:decode_stored_membership(&membership,self.limits.membership).map_err(ioerr)?,
        })
    }

    fn collect_artifacts(&self,inner:&Inner)->io::Result<usize>{
        inner.db.check_healthy().map_err(ioerr)?;
        let selected=inner.db.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
        // Verify exact current selected artifact before treating any other
        // names as unselected. Live handles retain a lease independently.
        let current=self.selected_snapshot(inner)?;
        if selected.is_some()!=current.is_some(){return inner.corrupt("snapshot selection changed during artifact GC")}
        let view=inner.db.read_view().map_err(ioerr)?;let state=inner.selected(&view)?;
        let mut active=None;
        if view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.is_some(){
            let key=meta_protocol::receipt_archive_model::root_backup::root_backup_key(state.generation).map_err(ioerr)?;
            // A fresh not-yet-Genesis root may have no root backup row. It
            // cannot own any durable active capture yet.
            if let Some(raw)=view.read(Family::State,&key).map_err(ioerr)?{
                let(revision,backup)=meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::decode(&raw).map_err(ioerr)?;
                let applied=state.applied.0.as_ref().map(log_from_library).ok_or_else(||err("root backup artifact custody lacks applied boundary"))?;
                backup.require_applied(revision,applied).map_err(ioerr)?;
                if let Some(attempt)=backup.attempt{
                    attempt.capture.require_manifest(&attempt.canonical_manifest,self.limits,&self.cluster,&self.group).map_err(ioerr)?;
                    active=Some(attempt.canonical_manifest);
                }
            }else{
                let raw=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.ok_or_else(||err("root marker changed during GC"))?;
                let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                if marker.committed_at.is_some(){return inner.corrupt("committed root lacks exact backup custody before artifact GC")}
            }
        }
        let protected=selected.as_deref().into_iter().chain(active.as_deref()).collect::<Vec<_>>();
        self.artifacts.collect_unselected(&protected,self.runtime.gc_records)
    }

    fn capture(&self,inner:&Inner)->io::Result<PhysicalSnapshot>{
        self.collect_artifacts(inner)?;
        let view=inner.db.read_view().map_err(ioerr)?;
        let selected=inner.selected(&view)?;
        let mut manifest=SnapshotManifest{cluster_incarnation:self.cluster.clone(),group_id:self.group.clone(),
            last_applied:selected.applied.0.as_ref().map(log_from_library),
            membership:stored_from_library(&selected.applied.1),
            content:SnapshotContent{records:0,bytes:0,sha256:[0;32],required_features:0}};
        let mut stage=self.artifacts.new_stage(self.limits.max_stream_bytes)?;
        let (_,content)=self.scan(&view,selected.generation,&manifest,inner.apply_limits,stage.writer(),false)?;
        manifest.content=content;
        let raw=manifest.encode(self.limits).map_err(ioerr)?;
        drop(view);
        self.artifacts.seal(stage,raw,self.limits.max_stream_bytes,|file,m|{
            self.validate_artifact(file,m,inner.apply_limits).map(|_|())
        })
    }

    // This is a physical metadata read within the existing state owner.
    // No provider access while its gate is held.
    fn floor_facts(&self,inner:&Inner,context:&GroupRecoveryRuntime)->io::Result<Option<RootCaptureFacts>>{
        let view=inner.db.read_view().map_err(ioerr)?;
        let selected=inner.selected(&view)?;
        let cut=match recovery_floor_guard::selected(&view,Some(&context.placement),self.limits.membership)?{
            RecoveryGate::Proven(cut) if cut.pending.is_none()=>cut,
            RecoveryGate::Held|RecoveryGate::Historical(_)|RecoveryGate::Proven(_)=>return Ok(None),
            RecoveryGate::Diagnostic=>return Err(err("live snapshot lacks durable recovery authority")),
        };
        let now=context.clock.now()?;cut.require_time(now)?;
        let role_key=meta_protocol::snapshot_admin_role::role_key(selected.generation,meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
        let cell=RecoveryRoleSlots::decode(&Self::get(&view,Family::State,&role_key)?).map_err(ioerr)?;let role=&cell.current.as_ref().ok_or_else(||err("root ordinary recovery role absent"))?.record;
        let facts=read_released_floor_authority(inner,&view,&selected,&context.placement,role.credential_sha256,now,self.limits.membership)?;
        if facts.floor.as_ref()!=Some(&cut.floor)||!facts.group.replica_nodes.iter().any(|n|n.voter&&n.placement==context.placement&&
            n.process_incarnation==context.local.process_incarnation&&n.peer_certificate_sha256==context.local.certificate_sha256){
            return Err(err("current floor and actual local voter identity differ"))
        }
        Ok(Some(facts))
    }
    fn plan_capture(&self,inner:&Inner,force:bool)->io::Result<CapturePlan>{
        if let Some(context)=inner.live_recovery.get(){
            let Some(facts)=self.floor_facts(inner,context)?else{return Ok(CapturePlan::Held)};
            let floor=facts.floor.as_ref().ok_or_else(||err("actual floor absent"))?;
            if !force&&inner.db.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?.as_ref()
                .is_some_and(|raw|floor.backup.require_selected_manifest(raw,self.limits).is_ok()){
                return Ok(CapturePlan::Held)
            }
            self.collect_artifacts(inner)?;
            return Ok(CapturePlan::Floor{context:context.clone(),facts,apply:inner.apply_limits})
        }
        Err(err("floor hydration requires actual live recovery context"))
    }
    // Actual current floor provider I/O, outside the serialized apply gate.
    // Reuse an already sealed local exact artifact only after full immutable
    // digest/length/canonical verification. Absent file alone allows one
    // authorized original provider hydration; corrupt file is not overwritten.
    fn hydrate_floor(&self,context:GroupRecoveryRuntime,facts:RootCaptureFacts,apply:ApplyLimits,deadline:ReadDeadline)->io::Result<CapturedSnapshot>{
        use std::io::{Read,Seek,SeekFrom,Write};
        let floor=facts.floor.as_ref().ok_or_else(||err("actual recovery floor absent"))?;
        let now=context.clock.now()?;
        let deadline=deadline.shorten_recovery_to(now,facts.expires_at).map_err(|_|err("actual floor recovery deadline"))?;
        let grants=facts.local_grant_identities(&context.placement)?;
        let mut session=context.authority.open_floor_recovery(&context.placement,&context.local,floor,deadline)?;
        if session.local_grants()?!=grants{return Err(err("current floor provider session local grant differs"))}
        let (manifest_ref,content_ref)=floor.backup.original_refs();
        let manifest_bound=u64::try_from(max_encoded_envelope_bytes(self.limits.max_manifest_bytes).map_err(ioerr)?).map_err(ioerr)?;
        manifest_ref.validate(manifest_bound).map_err(ioerr)?;content_ref.validate(self.limits.max_stream_bytes).map_err(ioerr)?;
        let manifest=session.read_backup_manifest(manifest_ref).map_err(ioerr)?;
        floor.backup.require_selected_manifest(&manifest,self.limits).map_err(ioerr)?;
        let required=floor.minimum_retained_through();
        if required<facts.required_horizon{return Err(err("original floor retention below current policy"))}
        let m_retention=session.fixed_retention_backup(manifest_ref,required).map_err(ioerr)?;
        let c_retention=session.fixed_retention_backup(content_ref,required).map_err(ioerr)?;
        let observed=context.clock.now()?;
        deadline.check(observed,Some(now)).map_err(|_|err("floor provider retention observation deadline"))?;
        if m_retention.observed_at<now||c_retention.observed_at<now{return Err(err("floor provider retention observation stale before current session"))}
        let archive=facts.archive_limits();
        let verify=|file:&mut std::fs::File,raw:&[u8]|->io::Result<()>{
            if raw!=manifest.as_slice(){return Err(err("local immutable floor manifest differs"))}
            file.seek(SeekFrom::Start(0))?;self.validate_artifact(&mut *file,raw,apply)?;
            file.seek(SeekFrom::Start(0))?;
            let proof=VerifiedBackupCoverage::verify(raw,&self.cluster,&self.group,manifest_ref.clone(),m_retention.clone(),raw,
                content_ref.clone(),c_retention.clone(),&mut *file,required,observed,self.limits,archive.max_receipt_payload,archive.max_roster_anchors)?;
            if proof.applied()!=floor.floor()||proof.original_refs()!=floor.backup.original_refs()||
                proof.minimum_retained_through()<floor.minimum_retained_through(){return Err(err("rehydrated original floor proof differs"))}
            Ok(())
        };
        let data=match self.artifacts.open_selected(manifest.clone(),self.limits.max_stream_bytes,verify){
            Ok(data)=>data,
            Err(e) if e.kind()==io::ErrorKind::NotFound=>{
                let bytes=u64::try_from(content_ref.size_bytes).map_err(ioerr)?;
                let cap=bytes.checked_add(1).ok_or_else(||err("floor exact content read bound overflow"))?;
                let mut reader=session.open_exact_backup(content_ref,cap,deadline)?;
                let mut stage=self.artifacts.new_stage(bytes)?;
                let mut remaining=bytes;let mut buf=[0u8;65536];
                while remaining>0{
                    deadline.check(context.clock.now()?,Some(observed)).map_err(|_|err("floor content recovery deadline"))?;
                    let n=remaining.min(buf.len() as u64) as usize;
                    reader.read_exact(&mut buf[..n])?;stage.writer().write_all(&buf[..n])?;remaining-=n as u64;
                }
                if reader.read(&mut buf[..1])?!=0{return Err(err("floor original exact content has trailing bytes"))}
                self.artifacts.seal(stage,manifest.clone(),self.limits.max_stream_bytes,verify)?
            },
            Err(e)=>return Err(e),
        };
        if session.local_grants()?!=grants{return Err(err("floor provider grant changed during exact recovery"))}
        let completed=context.clock.now()?;let provider_now=session.current_clock()?;
        if completed>=facts.expires_at||provider_now.nano%1000!=0||provider_now<observed||deadline.check(completed,Some(observed)).is_err()||
            deadline.check(provider_now,Some(observed)).is_err(){return Err(err("floor actual provider recovery no longer live"))}
        Ok(CapturedSnapshot{data,floor:Some(FloorArtifact{facts,grants,session:Some(std::sync::Mutex::new(session)),deadline,last_observed:completed.max(provider_now)}),already_selected:false})
    }
    fn selected_snapshot(&self,inner:&Inner)->io::Result<Option<SnapshotOf<MetaConfig,SnapshotData>>>{
        let raw=inner.db.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
        raw.map(|manifest|{
            let parsed=SnapshotManifest::decode(&manifest,self.limits).map_err(ioerr)?;
            let data=self.artifacts.open_selected(manifest,self.limits.max_stream_bytes,|file,m|{
                self.validate_artifact(file,m,inner.apply_limits).map(|_|())
            })?;
            Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta:self.library_meta(&parsed)?,snapshot:SnapshotData::local(data,inner.db.clone(),inner.live_recovery.get(),self.limits)})
        }).transpose()
    }

    fn select_built(&self,inner:&Inner,capture:CapturedSnapshot)->io::Result<SnapshotOf<MetaConfig,SnapshotData>>{
        let CapturedSnapshot{data,floor,already_selected}=capture;
        if already_selected{
            let context=inner.live_recovery.get().ok_or_else(||err("selected physical floor context missing"))?;
            let facts=self.floor_facts(inner,context)?.ok_or_else(||err("selected physical floor no longer qualified"))?;
            facts.floor.as_ref().ok_or_else(||err("selected current floor absent"))?.backup.require_selected_manifest(data.manifest(),self.limits).map_err(ioerr)?;
            if inner.db.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?.as_deref()!=Some(data.manifest()){
                return Err(err("selected physical floor was superseded"))
            }
            let manifest=SnapshotManifest::decode(data.manifest(),self.limits).map_err(ioerr)?;
            return Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta:self.library_meta(&manifest)?,snapshot:SnapshotData::local(data,inner.db.clone(),inner.live_recovery.get(),self.limits)})
        }
        let proof_cut=if let Some(captured)=&floor{
            if captured.session.is_some(){return Err(err("provider session cannot enter physical snapshot selector"))}
            let context=inner.live_recovery.get().ok_or_else(||err("floor snapshot context missing"))?;
            let facts=self.floor_facts(inner,context)?.ok_or_else(||err("current recovery floor no longer selectable"))?;
            if !captured.facts.same_authority(&facts){return Err(err("current floor original role/authority changed after hydration"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let RecoveryGate::Proven(cut)=recovery_floor_guard::selected(&view,Some(&context.placement),self.limits.membership)? else{return Err(err("current floor CAS unavailable"))};
            if !cut.permits_publish(facts.floor.as_ref().ok_or_else(||err("current floor missing"))?.floor()){return Err(err("new floor publication prohibited during scope recovery"))}
            cut.floor.backup.require_selected_manifest(data.manifest(),self.limits).map_err(ioerr)?;
            Some(cut)
        }else{
            let view=inner.db.read_view().map_err(ioerr)?;
            if inner.live_recovery.get().is_some()||!matches!(recovery_floor_guard::selected(&view,None,self.limits.membership)?,RecoveryGate::Diagnostic){
                return Err(err("unqualified local capture cannot select a physical recovery floor"))
            }None
        };
        let raw=data.manifest();
        let manifest=SnapshotManifest::decode(raw,self.limits).map_err(ioerr)?;
        let previous=inner.db.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
        let mut publish=true;
        if let Some(old)=&previous{
            let old_manifest=SnapshotManifest::decode(old,self.limits).map_err(ioerr)?;
            match (old_manifest.last_applied,manifest.last_applied){
                (Some(a),Some(b)) if a.index>b.index=>publish=false,
                (Some(_),None)=>publish=false,
                (Some(a),Some(b)) if a.index==b.index=>{
                    if old!=raw{return inner.corrupt("same applied snapshot boundary has inconsistent manifest")}
                    publish=false;
                }
                (None,None)=>{
                    if old!=raw{return inner.corrupt("same empty snapshot boundary has inconsistent manifest")}
                    publish=false;
                }
                _=>(),
            }
        }
        if publish{
            let mut batch=AtomicBatch::new(inner.limits);
            batch.compare(Family::HardState,SNAPSHOT_SELECTION_KEY,previous.as_deref()).map_err(ioerr)?;
            batch.put(Family::HardState,SNAPSHOT_SELECTION_KEY,raw).map_err(ioerr)?;
            let outcome=if let (Some(cut),Some(captured))=(&proof_cut,&floor){
                cut.compare(&mut batch)?;
                let clock=&inner.live_recovery.get().ok_or_else(||err("floor selection clock missing"))?.clock;
                inner.db.commit_checked(batch,||{
                    let now=clock.now().map_err(|_|meta_storage::GroupError::CommitAdmissionRejected)?;
                    cut.require_time(now).map_err(|_|meta_storage::GroupError::CommitAdmissionRejected)?;
                    if now>=captured.facts.expires_at||captured.deadline.check(now,Some(captured.last_observed)).is_err(){return Err(meta_storage::GroupError::CommitAdmissionRejected)}
                    Ok(())
                }).map_err(ioerr)?
            }else{inner.db.commit(batch).map_err(ioerr)?};
            if outcome!=CommitOutcome::Applied{return inner.corrupt("snapshot selection concurrently changed")}
        }
        Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta:self.library_meta(&manifest)?,snapshot:SnapshotData::local(data,inner.db.clone(),inner.live_recovery.get(),self.limits)})
    }

    fn flush_stage(&self,inner:&Inner,batch:&mut AtomicBatch,count:&mut usize,bytes:&mut usize)->io::Result<()>{
        if *count==0{return Ok(())}
        let pending=std::mem::replace(batch,AtomicBatch::new(inner.limits));
        if inner.db.commit(pending).map_err(ioerr)?!=CommitOutcome::Applied{return inner.corrupt("inactive snapshot generation unexpectedly occupied")}
        *count=0;*bytes=0;Ok(())
    }


    fn inactive_ranges(&self,active:u64)->io::Result<[(Vec<u8>,Vec<u8>);2]>{
        let(start,end)=state_model::generation_range(active).map_err(ioerr)?;
        Ok([(vec![1],start),(end,vec![2])])
    }

    /// Every state/aux record belongs to exactly one canonical generation.
    /// Do not silently ignore unknown old-format key prefixes.
    fn namespace_check(&self,view:&ReadView<'_>,apply:ApplyLimits)->io::Result<()>{
        for family in [StateFamily::State,StateFamily::Auxiliary]{
            let mut before=view.state_cursor(family,ScanStart::Beginning,Some(&[1])).map_err(ioerr)?;
            if !before.next_page(1,apply.scan_bytes).map_err(ioerr)?.records.is_empty(){
                return Err(err("unknown state generation key version"))
            }
            let mut after=view.state_cursor(family,ScanStart::Inclusive(&[2]),None).map_err(ioerr)?;
            if !after.next_page(1,apply.scan_bytes).map_err(ioerr)?.records.is_empty(){
                return Err(err("unknown state generation key version"))
            }
        }
        Ok(())
    }

    fn retired_record(&self,active:u64,high:u64,family:SnapshotFamily,key:&[u8],value:&[u8],apply:ApplyLimits)->io::Result<()>{
        let(generation,relative)=state_model::split_generation_key(key).map_err(ioerr)?;
        if generation==active||generation>high{return Err(err("inactive generation range violates durable selector/highwater"))}
        // Old interrupted generation may legitimately be partial; each cell
        // was canonical, but never reinterpret it as the current state.
        state_model::validate_relative_record(family==SnapshotFamily::Auxiliary,relative,value,
            apply.max_receipt_bytes,apply.max_anchors).map_err(ioerr)?;
        Ok(())
    }

    fn inactive_usage(&self,view:&ReadView<'_>,active:u64,high:u64,apply:ApplyLimits)->io::Result<(u64,u64)>{
        self.namespace_check(view,apply)?;
        let mut records=0u64;let mut bytes=0u64;
        for(family,physical)in[(SnapshotFamily::State,StateFamily::State),(SnapshotFamily::Auxiliary,StateFamily::Auxiliary)]{
            for(start,end)in self.inactive_ranges(active)?{
                let mut c=view.state_cursor(physical,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
                loop{
                    let page=c.next_page(apply.scan_records,apply.scan_bytes).map_err(ioerr)?;
                    if page.records.is_empty()&&page.has_more{return Err(err("inactive generation scan made no progress"))}
                    for row in page.records{
                        self.retired_record(active,high,family,&row.key,&row.value,apply)?;
                        records=records.checked_add(1).ok_or_else(||err("inactive count overflow"))?;
                        let len=row.key.len().checked_add(row.value.len()).ok_or_else(||err("inactive byte overflow"))?;
                        bytes=bytes.checked_add(u64::try_from(len).map_err(|_|err("inactive byte overflow"))?)
                            .ok_or_else(||err("inactive byte overflow"))?;
                        if records>self.runtime.max_inactive_records||bytes>self.runtime.max_inactive_bytes{
                            return Err(err("inactive generation quota exhausted; no allocation"))
                        }
                    }
                    if !page.has_more{break}
                }
            }
        }
        Ok((records,bytes))
    }

    /// Called only under the single state owner's serialization gate.
    /// Once zero old views have been observed after durable selector commit,
    /// newly created views can only observe the current selector. Never
    /// reclaim from an uncertain physical outcome or a pinned old view.
    fn collect_retired(&self,inner:&Inner)->io::Result<usize>{
        if !inner.db.read_views_drained().map_err(ioerr)?{return Ok(0)}
        let view=inner.db.read_view().map_err(ioerr)?;
        let selected=inner.selected(&view)?;
        let high_raw=Self::get(&view,Family::HardState,GENERATION_HIGH_WATER_KEY)?;
        let high=state_model::decode_active_generation(&high_raw).map_err(ioerr)?;
        if high<selected.generation{return inner.corrupt("invalid high water during retired generation collection")}
        self.namespace_check(&view,inner.apply_limits)?;
        let mut batch=AtomicBatch::new(inner.limits);
        batch.compare(Family::HardState,ACTIVE_GENERATION_KEY,Some(&selected.selector_raw)).map_err(ioerr)?;
        batch.compare(Family::HardState,GENERATION_HIGH_WATER_KEY,Some(&high_raw)).map_err(ioerr)?;
        let mut count=0usize;let mut bytes=0usize;
        'families:for (family,physical,cf) in [(SnapshotFamily::State,StateFamily::State,Family::State),
            (SnapshotFamily::Auxiliary,StateFamily::Auxiliary,Family::Auxiliary)]{
            for(start,end)in self.inactive_ranges(selected.generation)?{
                let mut c=view.state_cursor(physical,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
                loop{
                    let page=c.next_page(inner.apply_limits.scan_records,inner.apply_limits.scan_bytes).map_err(ioerr)?;
                    if page.records.is_empty()&&page.has_more{return Err(err("retired generation collector made no progress"))}
                    for row in page.records{
                        self.retired_record(selected.generation,high,family,&row.key,&row.value,inner.apply_limits)?;
                        let amount=row.key.len().checked_mul(2).and_then(|n|n.checked_add(row.value.len()))
                            .ok_or_else(||err("retired generation collector byte overflow"))?;
                        if amount>self.runtime.gc_bytes{return Err(err("retired record exceeds collector batch"))}
                        if count>=self.runtime.gc_records||bytes.checked_add(amount).is_none_or(|n|n>self.runtime.gc_bytes){break 'families}
                        batch.compare(cf,&row.key,Some(&row.value)).map_err(ioerr)?;
                        batch.delete(cf,&row.key).map_err(ioerr)?;
                        count+=1;bytes+=amount;
                    }
                    if !page.has_more{break}
                }
            }
        }
        drop(view);
        if count>0&&inner.db.commit(batch).map_err(ioerr)?!=CommitOutcome::Applied{
            return inner.corrupt("retired generation selector/record CAS failed")
        }
        Ok(count)
    }
    #[cfg(test)]
    fn require_empty_archive_fixture(&self,view:&ReadView<'_>,generation:u64,apply:ApplyLimits)->io::Result<()>{
        let(lo,hi)=state_model::generation_range(generation).map_err(ioerr)?;
        let mut cursor=view.state_cursor(StateFamily::State,ScanStart::Inclusive(&lo),Some(&hi)).map_err(ioerr)?;
        loop{
            let page=cursor.next_page(apply.scan_records,apply.scan_bytes).map_err(ioerr)?;
            if page.records.is_empty()&&page.has_more{return Err(err("fixture scan did not advance"))}
            for row in page.records{let relative=self.relative(generation,&row.key)?;
                let record=state_model::validate_relative_record(false,&relative,&row.value,apply.max_receipt_bytes,apply.max_anchors).map_err(ioerr)?;
                if matches!(record.value,RelativeValue::ArchiveRoot(ref root) if root.count!=0){return Err(err("controlled fixture cannot seed nonempty external archive"))}
            }
            if !page.has_more{break}
        }Ok(())
    }
    fn stage_install_grants(&self,view:&ReadView<'_>,selected:&super::apply_core::Selected,manifest:&SnapshotManifest,grants:&[SnapshotGrantIdentity],now:meta_protocol::command_model::InstantValue,batch:&mut AtomicBatch)->io::Result<Option<meta_protocol::command_model::InstantValue>>{
        if grants.len()>self.grant_scope_capacity{return Err(err("snapshot install grant roster exceeds physical selector bound"))}
        // A zero-scope manifest requires no original business role grant;
        // peer transport membership was still independently authenticated.
        if grants.is_empty(){return Ok(None)}
        let mut minimum:Option<meta_protocol::command_model::InstantValue>=None;
        let mut admin_preimages=meta_state_machine::AdminPreimages::default();
        let prior=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("snapshot install requires existing co-located grant authority"))?;
        let incoming=manifest.last_applied.ok_or_else(||err("snapshot install grant requires exact incoming full LogId"))?;
        for identity in grants{
            let scope=&identity.route.scope_id;
            let route_key=state_model::route_key(selected.generation,scope).map_err(ioerr)?;
            let route_raw=Self::get(view,Family::State,&route_key)?;
            let(route_rev,route,_)=state_model::decode_route(&route_raw).map_err(ioerr)?;
            let grant_key=snapshot_install_grant::grant_key(selected.generation,scope,self.placement.node_id).map_err(ioerr)?;
            let grant_raw=Self::get(view,Family::State,&grant_key)?;
            let cell=RecoveryGrantSlots::decode(&grant_raw).map_err(ioerr)?;let mut exact=None;for v in cell.current.iter().chain(cell.ordinary.iter()){if v.record.last_change_log.index==identity.revision&&v.record_sha256().map_err(ioerr)?==identity.sha256{if exact.replace(v).is_some(){return Err(err("ambiguous exact snapshot grant identity"))}}}let version=exact.ok_or_else(||err("snapshot exact selected grant absent"))?;match &version.usage{RecoveryVersionUse::Ordinary|RecoveryVersionUse::RootOrdinary if route.scope_id==meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE=>(),RecoveryVersionUse::ScopedOrdinary(_) if route.scope_id!=meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE=>(),RecoveryVersionUse::Qualified{floor,..}|RecoveryVersionUse::QualifiedAdvance{floor,..} if *floor==incoming=>(),_=>return Err(err("snapshot grant use does not authorize exact ordinary or recovery target"))}let grant=&version.record;
            if identity.actor.execution_id!=meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID{return Err(err("snapshot exact grant actor not reserved root anchor"))}let owner_scope=meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE;let anchor_key=state_model::anchor_key(selected.generation,owner_scope,&identity.actor.execution_id).map_err(ioerr)?;
            let anchor_raw=Self::get(view,Family::State,&anchor_key)?;
            let(anchor_rev,anchor)=meta_protocol::state_model::AnchorState::decode(&anchor_raw).map_err(ioerr)?;
            let clock_key=state_model::clock_key(selected.generation,scope).map_err(ioerr)?;
            let clock_raw=Self::get(view,Family::State,&clock_key)?;
            let(clock_rev,clock_floor)=state_model::decode_clock(&clock_raw).map_err(ioerr)?;
            if route!=identity.route||route_rev>prior.index||anchor_rev>prior.index||clock_rev>prior.index
                ||grant.last_change_log.index!=identity.revision||version.record_sha256().map_err(ioerr)?!=identity.sha256{
                return Err(err("snapshot exact co-located original grant preimage changed"))
            }
            let selected_role=match &version.usage{RecoveryVersionUse::Ordinary|RecoveryVersionUse::RootOrdinary=>meta_state_machine::require_current_admin(view,selected.generation,&route,&identity.actor,&anchor,identity.credential_sha256,meta_protocol::snapshot_admin_role::INSTALL,prior,self.limits.membership,clock_floor,now,&mut admin_preimages)?.map(|(r,h,_)|(r,h)),RecoveryVersionUse::ScopedOrdinary(_)=>meta_state_machine::require_current_scoped_admin(view,selected.generation,&route,&identity.actor,&anchor,identity.credential_sha256,meta_protocol::snapshot_admin_role::INSTALL,prior,self.limits.membership,clock_floor,now,&mut admin_preimages,true)?.map(|(r,h,_)|(r,h)),RecoveryVersionUse::Qualified{..}|RecoveryVersionUse::QualifiedAdvance{..}=>meta_state_machine::require_qualified_recovery_admin(view,selected.generation,&route,&identity.actor,&anchor,identity.credential_sha256,prior,incoming,self.limits.membership,clock_floor,now,&mut admin_preimages)?,_=>None};let Some((role,role_sha))=selected_role else{return Err(err("snapshot current original co-located admin role unavailable"))};
            if role_sha!=grant.original_authority_sha256{return Err(err("snapshot grant original authority role was revoked or superseded"))}
            grant.require_current(&route,&self.placement,&identity.actor,identity.credential_sha256,&anchor,prior,incoming,clock_floor,now).map_err(ioerr)?;
            let expires=grant.expires_at.min(anchor.anchor.expires_at).min(role.expires_at);minimum=Some(minimum.map_or(expires,|d|d.min(expires)));
            for(key,raw)in[(&route_key,&route_raw),(&grant_key,&grant_raw),(&anchor_key,&anchor_raw),(&clock_key,&clock_raw)]{
                admin_preimages.add_selected_state(key.clone(),raw.clone())?;
            }
        }
        admin_preimages.stage(batch)?;
        Ok(minimum)
    }
    fn selected_root_history(&self,view:&ReadView<'_>,selected:&super::apply_core::Selected)->io::Result<Option<(Vec<u8>,meta_protocol::root_genesis::RootGenesisHistory)>>{
        use meta_protocol::root_genesis::{ROOT_GENESIS_KEY,RootGenesisCommitment,RootGenesisHistory,root_genesis_history_key};
        let key=root_genesis_history_key(selected.generation).map_err(ioerr)?;
        let raw=view.read(Family::HardState,ROOT_GENESIS_KEY).map_err(ioerr)?;
        let history=view.read(Family::State,&key).map_err(ioerr)?;
        match (raw,history){
            (None,None)=>Ok(None),
            (Some(raw),Some(history))=>{
                let marker=RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                let h=RootGenesisHistory::decode(&history).map_err(ioerr)?;
                let id=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("root snapshot missing actual selected applied identity"))?;
                h.require_applied(id).map_err(ioerr)?;
                if marker!=h.marker{return Err(err("selected root snapshot history differs from exact local signed marker"))}
                Ok(Some((raw,h)))
            },
            (Some(_),None)=>Err(err("pending or missing original root history cannot install a snapshot")),
            (None,Some(_))=>Err(err("root history cannot select a non-root physical owner")),
        }
    }
    fn stage_root_history(&self,view:&ReadView<'_>,selected:&super::apply_core::Selected,next:u64,manifest:&SnapshotManifest,authorized:bool,batch:&mut AtomicBatch)->io::Result<()>{
        use meta_protocol::root_genesis::{ROOT_GENESIS_KEY,RootGenesisHistory,root_genesis_history_key};
        let old=self.selected_root_history(view,selected)?;
        let key=root_genesis_history_key(next).map_err(ioerr)?;
        let incoming=view.read(Family::State,&key).map_err(ioerr)?;
        match (old,incoming){
            (None,None)=>Ok(()),
            (Some((raw,old)),Some(incoming)) if authorized=>{
                let h=RootGenesisHistory::decode(&incoming).map_err(ioerr)?;
                if h.canonical_genesis!=old.canonical_genesis{return Err(err("incoming root history changed original signed body"))}
                let id=manifest.last_applied.ok_or_else(||err("incoming root history requires complete full applied identity"))?;
                h.require_applied(id).map_err(ioerr)?;
                let marker=if h==old&&old.marker.ready.is_some(){old.marker.clone()}else{h.recover_local_marker(&old.marker,id).map_err(ioerr)?};
                batch.compare(Family::HardState,ROOT_GENESIS_KEY,Some(&raw)).map_err(ioerr)?;
                if marker!=old.marker{batch.put(Family::HardState,ROOT_GENESIS_KEY,&marker.encode().map_err(ioerr)?).map_err(ioerr)?;}
                Ok(())
            },
            _=>Err(err("incoming root history lacks exact original committed owner/current authorization")),
        }
    }
    /// Controlled domain-state test only, never root bootstrap evidence. A
    /// fresh empty owner may install a complete canonical Ready fixture and
    /// its exact matching marker in the same selector; later fixtures cannot
    /// change either history or marker. No production ingress can call this.
    #[cfg(test)]
    fn stage_fixture_root_history(&self,view:&ReadView<'_>,selected:&super::apply_core::Selected,next:u64,manifest:&SnapshotManifest,apply:ApplyLimits,batch:&mut AtomicBatch)->io::Result<()>{
        use meta_protocol::root_genesis::{ROOT_GENESIS_KEY,RootGenesisHistory,root_genesis_history_key};
        let old=self.selected_root_history(view,selected)?;
        let incoming=view.read(Family::State,&root_genesis_history_key(next).map_err(ioerr)?).map_err(ioerr)?;
        match (old,incoming){
            (None,None)=>Ok(()),
            (Some((raw,old)),Some(wire))=>{let h=RootGenesisHistory::decode(&wire).map_err(ioerr)?;if h!=old{return Err(err("controlled fixture cannot alter original root history"))}batch.compare(Family::HardState,ROOT_GENESIS_KEY,Some(&raw)).map_err(ioerr)?;Ok(())},
            (None,Some(wire))=>{
                if selected.applied.0.is_some(){return Err(err("controlled root fixture requires pristine local owner"))}
                let (lo,hi)=state_model::generation_range(selected.generation).map_err(ioerr)?;
                for family in [StateFamily::State,StateFamily::Auxiliary]{let mut cursor=view.state_cursor(family,ScanStart::Inclusive(&lo),Some(&hi)).map_err(ioerr)?;let page=cursor.next_page(1,apply.scan_bytes).map_err(ioerr)?;if !page.records.is_empty()||page.has_more{return Err(err("controlled root fixture requires empty selected state"));}}
                let h=RootGenesisHistory::decode(&wire).map_err(ioerr)?;
                h.require_applied(manifest.last_applied.ok_or_else(||err("controlled root fixture requires exact full applied identity"))?).map_err(ioerr)?;
                if h.marker.ready.is_none()||h.marker.retention_released.is_some(){return Err(err("controlled root fixture may seed Ready only, not retention release"))}
                batch.compare(Family::HardState,ROOT_GENESIS_KEY,None).map_err(ioerr)?;batch.put(Family::HardState,ROOT_GENESIS_KEY,&h.marker.encode().map_err(ioerr)?).map_err(ioerr)?;Ok(())
            },
            _=>Err(err("controlled root fixture cannot remove original history")),
        }
    }
    fn install(&self,inner:&Inner,expected:&SnapshotMetaOf<MetaConfig>,data:SnapshotData)->io::Result<()>{
        let(mut data,provenance)=data.into_parts();
        if matches!(&provenance,Provenance::IncomingPending(_)){return Err(err("unqualified external snapshot proof cannot enter selector"))}
        if let Some(horizon)=inner.live.get(){
            if let Some(id)=expected.last_log_id.as_ref(){horizon.check_id(id)?;}
            if let Some(id)=expected.last_membership.log_id().as_ref(){horizon.check_id(id)?;}
        }
        let raw=data.manifest().to_vec();
        // Complete content/metadata validation before allocation or selection.
        let manifest=self.validate_artifact(data.read_handle()?,&raw,inner.apply_limits)?;
        if self.library_meta(&manifest)?!=*expected{return Err(err("snapshot library metadata differs from canonical manifest"))}
        let view=inner.db.read_view().map_err(ioerr)?;
        let old=inner.selected(&view)?;
        let root_history=self.selected_root_history(&view,&old)?;
        if matches!(&provenance,Provenance::Incoming(_))&&root_history.as_ref().is_some_and(|(_,h)|h.marker.ready.is_none()){return Err(err("root Ready has not been applied locally"))}
        let incoming=manifest.last_applied.map(log_to_library);
        if let Provenance::LocalCaptured(owner)=&provenance{if !owner.same_instance(&inner.db)||incoming!=old.applied.0{return Err(err("local capture cannot install another owner or applied boundary"))}}
        #[cfg(test)] if let Provenance::Fixture(owner)=&provenance{if !owner.same_instance(&inner.db){return Err(err("test fixture belongs to another original owner"))}}
        if let Some(current)=old.applied.0.as_ref(){
            let Some(next)=incoming.as_ref()else{return Err(err("snapshot would regress applied boundary"))};
            if next.index()<current.index()||next<current||(next.index()==current.index()&&next!=current){
                return Err(err("snapshot would regress or conflict with applied boundary"))
            }
        }
        if incoming==old.applied.0 {
            if self.library_meta(&manifest)?.last_membership!=old.applied.1{return Err(err("same applied snapshot membership conflict"))}
            let (_,existing)=self.scan(&view,old.generation,&manifest,inner.apply_limits,io::sink(),false)?;
            if existing!=manifest.content{return Err(err("same applied snapshot state content conflict"))}
            let selected_raw=view.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
            if selected_raw.as_deref()==Some(raw.as_slice()){
                let mut final_check=if let Provenance::Incoming(check)=provenance{
                    let mut no_mutation=AtomicBatch::new(inner.limits);
                    let deadline=self.stage_install_grants(&view,&old,&manifest,&check.grants,check.observed_at,&mut no_mutation)?;
                    Some((check,deadline))
                }else{None};
                drop(view);
                let selected=self.selected_snapshot(inner)?.ok_or_else(||err("exact replay missing selected artifact"))?;
                if selected.snapshot.manifest()!=raw.as_slice()||selected.meta!=*expected{
                    return inner.corrupt("exact snapshot replay disagrees with selected artifact")
                }
                if let Some((check,deadline))=&mut final_check{check.require_live(*deadline)?;}
                // Original exact durable snapshot installation replay. Never
                // allocate another generation or rewrite state on lost ACK.
                return Ok(())
            }
        }
        if let Provenance::Incoming(check)=&provenance{
            // External proof already consumed outside this state gate.
            // Reject stale local role/grant before allocation; compare the
            // exact same selected authority in the final physical CAS.
            let mut no_mutation=AtomicBatch::new(inner.limits);
            self.stage_install_grants(&view,&old,&manifest,&check.grants,check.observed_at,&mut no_mutation)?;
        }
        drop(view);
        if matches!(&provenance,Provenance::LocalCaptured(_)){return Err(err("local capture is not exact already-selected snapshot replay"))}
        self.collect_retired(inner)?;
        self.collect_artifacts(inner)?;
        let view=inner.db.read_view().map_err(ioerr)?;
        let old=inner.selected(&view)?;
        let high_raw=Self::get(&view,Family::HardState,GENERATION_HIGH_WATER_KEY)?;
        let high=state_model::decode_active_generation(&high_raw).map_err(ioerr)?;
        if high<old.generation{return inner.corrupt("generation high water precedes active generation")}
        // High-water is a never-reused identity, not a lifetime allocation
        // quota. Bound ACTUAL retained inactive rows and bytes instead.
        let(retired_records,retired_bytes)=self.inactive_usage(&view,old.generation,high,inner.apply_limits)?;
        let mut old_manifest=manifest.clone();
        old_manifest.last_applied=old.applied.0.as_ref().map(log_from_library);
        old_manifest.membership=stored_from_library(&old.applied.1);
        let(_,old_content)=self.scan(&view,old.generation,&old_manifest,inner.apply_limits,io::sink(),false)?;
        if retired_records.checked_add(old_content.records.max(manifest.content.records)).is_none_or(|n|n>self.runtime.max_inactive_records)
            ||retired_bytes.checked_add(old_content.bytes.max(manifest.content.bytes)).is_none_or(|n|n>self.runtime.max_inactive_bytes){
            return Err(err("snapshot inactive generation capacity insufficient; preserve old state"))
        }
        let next=high.checked_add(1).ok_or_else(||err("snapshot generation identity exhausted"))?;
        let next_raw=state_model::encode_active_generation(next).map_err(ioerr)?;
        let previous_snapshot=view.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
        // Confirm both inactive generation ranges are empty; never reuse an
        // interrupted or uncertain generation id.
        let (start,end)=state_model::generation_range(next).map_err(ioerr)?;
        for family in [StateFamily::State,StateFamily::Auxiliary]{
            let mut c=view.state_cursor(family,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
            if !c.next_page(1,inner.apply_limits.scan_bytes).map_err(ioerr)?.records.is_empty(){
                return inner.corrupt("unallocated generation already has records")
            }
        }
        drop(view);
        let mut allocation=AtomicBatch::new(inner.limits);
        allocation.compare(Family::HardState,GENERATION_HIGH_WATER_KEY,Some(&high_raw)).map_err(ioerr)?;
        allocation.compare(Family::HardState,ACTIVE_GENERATION_KEY,Some(&old.selector_raw)).map_err(ioerr)?;
        allocation.put(Family::HardState,GENERATION_HIGH_WATER_KEY,&next_raw).map_err(ioerr)?;
        if inner.db.commit(allocation).map_err(ioerr)?!=CommitOutcome::Applied{return inner.corrupt("generation allocation changed")}

        // The incoming local transport already sealed the exact artifact
        // under THIS store's live immutable lease. Reuse after original
        // full validation; a distinct actual replica needs one bounded copy.
        let mut data=if self.artifacts.owns(&data)?{data}else{
            let mut local_stage=self.artifacts.new_stage(manifest.content.bytes)?;
            {
                use std::io::Read;
                let cap=manifest.content.bytes.checked_add(1).ok_or_else(||err("snapshot transport bound overflow"))?;
                let copied=io::copy(&mut data.read_handle()?.take(cap),local_stage.writer())?;
                if copied!=manifest.content.bytes{return Err(err("incoming snapshot file length differs from manifest"))}
            }
            self.artifacts.seal(local_stage,raw.clone(),self.limits.max_stream_bytes,|file,m|{
                self.validate_artifact(file,m,inner.apply_limits).map(|_|())
            })?
        };

        let prefix=state_model::generation_prefix(next).map_err(ioerr)?;
        let mut stage_batch=AtomicBatch::new(inner.limits);let mut count=0usize;let mut bytes=0usize;
        read_snapshot(data.read_handle()?,&manifest,&self.cluster,&self.group,self.limits,
            |f,k,v|self.typed(&manifest,f,k,v,inner.apply_limits).map(|r|r.required_features),
            |family,relative,value|{
                let mut key=prefix.clone();key.extend(relative);
                let amount=key.len().checked_mul(2).and_then(|n|n.checked_add(value.len())).ok_or_else(||err("snapshot stage byte overflow"))?;
                if amount>self.runtime.stage_bytes{return Err(err("snapshot record exceeds stage batch"))}
                if count>=self.runtime.stage_records||bytes.checked_add(amount).is_none_or(|n|n>self.runtime.stage_bytes){
                    self.flush_stage(inner,&mut stage_batch,&mut count,&mut bytes)?;
                }
                let cf=match family{SnapshotFamily::State=>Family::State,SnapshotFamily::Auxiliary=>Family::Auxiliary};
                stage_batch.compare(cf,&key,None).map_err(ioerr)?;
                stage_batch.put(cf,&key,value).map_err(ioerr)?;
                count+=1;bytes+=amount;Ok(())
            })?;
        self.flush_stage(inner,&mut stage_batch,&mut count,&mut bytes)?;

        // Full independently re-read staged generation: exact hash/count,
        // every typed value and original local reference closure.
        let view=inner.db.read_view().map_err(ioerr)?;
        let(_,actual)=self.scan(&view,next,&manifest,inner.apply_limits,io::sink(),false)?;
        if actual!=manifest.content{return inner.corrupt("staged generation differs from canonical content")}
        // The sole selected-state owner consumes the original proof after
        // complete staging/readback, checks exact current co-located durable
        // grant/route/anchor/clock, and adds their CAS to the selector batch.
        let mut select=AtomicBatch::new(inner.limits);
        let mut final_check:Option<(FinalGrantCheck,Option<meta_protocol::command_model::InstantValue>)>=match provenance{
            Provenance::Incoming(check)=>{let deadline=self.stage_install_grants(&view,&old,&manifest,&check.grants,check.observed_at,&mut select)?;self.stage_root_history(&view,&old,next,&manifest,true,&mut select)?;Some((check,deadline))},
            Provenance::IncomingPending(_)=>return Err(err("unqualified external snapshot proof cannot activate a generation")),
            Provenance::LocalCaptured(_)=>return Err(err("local snapshot cannot activate a new generation")),
            #[cfg(test)] Provenance::Fixture(_)=>{self.require_empty_archive_fixture(&view,next,inner.apply_limits)?;self.stage_fixture_root_history(&view,&old,next,&manifest,inner.apply_limits,&mut select)?;None},
        };
        drop(view);
        // SnapshotData was validated and immutable durable file published by
        // the one local artifact owner; no remote path or alternate authority.
        for (key,value) in [
            (ACTIVE_GENERATION_KEY,Some(old.selector_raw.as_slice())),
            (GENERATION_HIGH_WATER_KEY,Some(next_raw.as_slice())),
            (LAST_APPLIED_KEY,old.applied_raw.as_deref()),
            (APPLIED_MEMBERSHIP_KEY,Some(old.membership_raw.as_slice())),
            (SNAPSHOT_SELECTION_KEY,previous_snapshot.as_deref()),
        ]{select.compare(Family::HardState,key,value).map_err(ioerr)?}
        select.put(Family::HardState,ACTIVE_GENERATION_KEY,&next_raw).map_err(ioerr)?;
        if let Some(id)=manifest.last_applied{
            select.put(Family::HardState,LAST_APPLIED_KEY,&id.encode().map_err(ioerr)?).map_err(ioerr)?;
        }else{select.delete(Family::HardState,LAST_APPLIED_KEY).map_err(ioerr)?;}
        select.put(Family::HardState,APPLIED_MEMBERSHIP_KEY,&manifest.membership.encode(self.limits.membership).map_err(ioerr)?).map_err(ioerr)?;
        select.put(Family::HardState,SNAPSHOT_SELECTION_KEY,&raw).map_err(ioerr)?;
        // The physical original writer owns the final deadline sample after
        // mutex/CAS and native WriteBatch construction, just before sync WAL.
        // This callback only samples the already-authenticated local clock;
        // no provider/network/role mint or storage mutation inside it.
        match inner.db.commit_checked(select,||{
            if let Some((check,deadline))=&mut final_check{check.require_live(*deadline).map_err(|_|meta_storage::GroupError::CommitAdmissionRejected)?;}
            Ok(())
        }){
            Ok(CommitOutcome::Applied)=>(),
            Ok(CommitOutcome::CompareFailed)=>return inner.corrupt("snapshot selector CAS failed"),
            Err(meta_storage::GroupError::CommitAdmissionRejected)=>return Err(err("snapshot original grant expired before physical selector commit")),
            Err(e)=>return Err(ioerr(e)),
        }
        // Previously active generation remains inaccessible to ordinary
        // reads. Later bounded reader-drain owner performs safe reclamation.
        Ok(())
    }
}

#[derive(Clone)]
pub struct RootBackupPlan{
 facts:super::root_recovery_local::RootCaptureFacts,activation_version:u64,
 capture:meta_protocol::receipt_archive_model::root_backup::BackupCapture,
 manifest:Vec<u8>,sequence:u64,release_qualified:bool,
}
impl RootBackupPlan{
 pub(super) fn new(facts:super::root_recovery_local::RootCaptureFacts,activation_version:u64,raw:&[u8],sha:[u8;32],limits:SnapshotLimits,
  window:super::read_deadline::RecoveryMaintenanceWindow,deadline:super::read_deadline::ReadDeadline)->io::Result<Self>{
  let deadline=deadline.absolute_deadline();
  window.require_current_authorization(facts.expires_at,deadline).map_err(|_|err("original current recovery owner cannot cover complete maintenance operation"))?;
  window.require_next_authorization(facts.next_floor_authorization_until(),deadline).map_err(|_|err("original new floor grant roster cannot cover next complete maintenance window"))?;
  let required=window.protection_target(facts.required_horizon,facts.observed_at,deadline).map_err(|_|err("root backup protection horizon outside original bounded operation"))?;
  let capture=meta_protocol::receipt_archive_model::root_backup::BackupCapture::from_manifest(facts.purpose.clone(),raw,sha,required,limits,&facts.route.cluster_incarnation,&facts.route.group_id).map_err(ioerr)?;
  let(sequence,_)=capture.preview_target(&facts.transfer,meta_protocol::receipt_archive_model::root_backup::BackupSlotKind::Manifest,facts.archive_limits().max_object_bytes).map_err(ioerr)?;
  Ok(Self{facts,activation_version,capture,manifest:raw.to_vec(),sequence,release_qualified:true})
 }
 pub(super) fn resume(facts:super::root_recovery_local::RootCaptureFacts,activation_version:u64,limits:SnapshotLimits,release_qualified:bool)->io::Result<Self>{
  let a=facts.backup.attempt.as_ref().ok_or_else(||err("original backup active attempt absent"))?;
  a.capture.require_manifest(&a.canonical_manifest,limits,&facts.route.cluster_incarnation,&facts.route.group_id).map_err(ioerr)?;
  let capture=a.capture.clone();let manifest=a.canonical_manifest.clone();let sequence=a.sequence;
  Ok(Self{facts,activation_version,capture,manifest,sequence,release_qualified})
 }
 pub fn active(&self)->Option<&meta_protocol::receipt_archive_model::root_backup::RootBackupAttempt>{self.facts.backup.attempt.as_deref()}
 pub fn release_qualified(&self)->bool{self.release_qualified}
 pub fn needs_claim(&self)->bool{self.active().is_some_and(|a|a.holder!=self.owner())}
 pub fn slot(&self,kind:meta_protocol::receipt_archive_model::root_backup::BackupSlotKind,deadline:super::read_deadline::ReadDeadline)->io::Result<crate::node::BackupSlotClaim>{
  let(sequence,target)=if let Some(a)=self.active(){(a.sequence,match kind{
    meta_protocol::receipt_archive_model::root_backup::BackupSlotKind::Manifest=>a.manifest.target().clone(),
    meta_protocol::receipt_archive_model::root_backup::BackupSlotKind::Content=>a.content.target().clone()})}
  else{self.capture.preview_target(&self.facts.transfer,kind,self.facts.archive_limits().max_object_bytes).map_err(ioerr)?};
  if sequence!=self.sequence{return Err(err("root backup canonical sequence differs"))}
  Ok(crate::node::BackupSlotClaim{route:self.facts.route.clone(),sequence,kind:kind.into(),archive_operation_id:None,target,owner:self.owner(),absolute_deadline:deadline.absolute_deadline(),required_through:self.capture.required_through})
 }
 pub fn owner(&self)->meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{meta_protocol::receipt_archive_model::transfer::ArchiveAuthority{actor:self.facts.actor.clone(),credential_sha256:self.facts.credential,scoped_role_sha256:self.facts.role_sha256}}
 pub fn manifest(&self)->&[u8]{&self.manifest}
 pub fn capture(&self)->&meta_protocol::receipt_archive_model::root_backup::BackupCapture{&self.capture}
 pub fn sequence(&self)->u64{self.sequence}
 pub fn group(&self)->&meta_protocol::root_directory_model::GroupDescriptor{&self.facts.group}
 pub fn expires_at(&self)->meta_protocol::command_model::InstantValue{self.facts.expires_at}
 pub fn require_new_dispatch_deadline(&self,window:super::read_deadline::RecoveryMaintenanceWindow,deadline:super::read_deadline::ReadDeadline)->io::Result<()>{
  window.require_current_authorization(self.facts.expires_at,deadline.absolute_deadline()).map_err(|_|err("original current recovery owner cannot cover complete maintenance operation"))?;
  window.require_next_authorization(self.facts.next_floor_authorization_until(),deadline.absolute_deadline()).map_err(|_|err("original new floor grant roster cannot cover next complete maintenance window"))
 }
 pub fn applied(&self)->meta_protocol::storage_model::PersistedLogId{self.facts.applied}
 pub fn ready_at(&self)->meta_protocol::storage_model::PersistedLogId{self.facts.ready_at}
 pub fn route(&self)->&meta_protocol::command_model::MetaScopeRoute{&self.facts.route}
 pub fn archive_limits(&self)->meta_protocol::receipt_archive_model::ArchiveLimits{self.facts.archive_limits()}
 pub fn verification_limits(&self)->(usize,usize){self.facts.verification_limits()}
 pub(crate) fn command(&self,action:&meta_protocol::receipt_archive_model::root_backup::RootBackupAction,now:meta_protocol::command_model::InstantValue)->io::Result<meta_protocol::command_model::TypedCommand>{
  use meta_protocol::receipt_archive_model::control::{ArchiveAction,ArchiveControlCommand};
  Ok(meta_protocol::command_model::TypedCommand::ArchiveControl(ArchiveControlCommand::new(self.facts.route.clone(),self.activation_version,now,
    self.facts.archive_root_sha256,self.facts.policy_sha256,&self.owner(),&ArchiveAction::RootBackup(action.clone()),self.facts.archive_limits()).map_err(ioerr)?))
 }
}
pub struct RootRecoveryCapture{source:meta_storage::SnapshotTransferSource,plan:RootBackupPlan,buffer:std::io::Cursor<Vec<u8>>}
impl RootRecoveryCapture{
 pub fn plan(&self)->&RootBackupPlan{&self.plan}
 pub fn expires_at(&self)->meta_protocol::command_model::InstantValue{self.plan.expires_at()}
}
impl io::Read for RootRecoveryCapture{
 fn read(&mut self,out:&mut[u8])->io::Result<usize>{
  if out.is_empty(){return Ok(0)}
  if self.buffer.position()==self.buffer.get_ref().len() as u64{
   let Some((_,chunk))=self.source.next_chunk()?else{return Ok(0)};self.buffer=std::io::Cursor::new(chunk);
  }
  self.buffer.read(out)
 }
}

pub struct StateMachine{
    core:ApplyCore,
    snapshots:Arc<SnapshotOwner>,
}
pub struct SnapshotBuilder{
    core:ApplyCore,
    snapshots:Arc<SnapshotOwner>,
    captured:Option<io::Result<CapturedSnapshot>>,
}
impl RaftSnapshotBuilder<MetaConfig> for SnapshotBuilder {
    type SnapshotData=SnapshotData;
    async fn build_snapshot(&mut self)->io::Result<SnapshotOf<MetaConfig,SnapshotData>>{
        let data=self.captured.take().ok_or_else(||err("snapshot builder already consumed"))??;
        if data.floor.is_some(){return Err(err("external floor hydration cannot run inside Raft snapshot builder"))}
        let owner=self.snapshots.clone();
        self.core.run(move|inner|owner.select_built(inner,data)).await
    }
}
pub(crate) fn physical_identity(placement:&GroupPlacementIdentity)->io::Result<StorageIdentity>{
    let bytes=placement.encode().map_err(ioerr)?;
    let bound=bytes.len().checked_add(STORAGE_FORMAT.len()).ok_or_else(||err("placement identity size overflow"))?;
    StorageIdentity::new(&bytes,STORAGE_FORMAT,bound).map_err(ioerr)
}
fn grant_scope_capacity(batch:meta_storage::BatchLimits,snapshot:SnapshotLimits)->io::Result<usize>{
    let key=snapshot.max_key_bytes.checked_add(9).ok_or_else(||err("snapshot grant key bound overflow"))?;
    let value=state_model::max_state_value_bytes().map_err(ioerr)?;
    let manifest=max_encoded_envelope_bytes(snapshot.max_manifest_bytes).map_err(ioerr)?;
    let base=key.checked_add(manifest.max(snapshot.max_value_bytes)).and_then(|n|n.checked_mul(10)).and_then(|n|n.checked_add(key.checked_add(meta_protocol::root_genesis::RootGenesisCommitment::max_encoded_bytes().ok()?)?.checked_mul(2)?)).ok_or_else(||err("snapshot selector base bound overflow"))?;
    let per_scope=key.checked_add(value).and_then(|n|n.checked_mul(9)).and_then(|n|n.checked_add(key.checked_add(snapshot.max_value_bytes)?)).ok_or_else(||err("snapshot grant compare byte overflow"))?;
    let mut result=0;
    for n in 1usize..=4096{
        let entries=n.checked_mul(10).and_then(|v|v.checked_add(12)).ok_or_else(||err("snapshot grant compare entries overflow"))?;
        let total=per_scope.checked_mul(n).and_then(|v|v.checked_add(base)).ok_or_else(||err("snapshot grant compare total overflow"))?;
        if !batch.covers(entries,key,value.max(manifest).max(snapshot.max_value_bytes),total){break}result=n;
    }
    if result==0{return Err(err("physical selector cannot cover one original scoped snapshot grant"))}Ok(result)
}
#[cfg(test)]
pub(crate) fn qualification_grant_batch_bytes(snapshot:SnapshotLimits,entries:usize,key:usize,value:usize,scopes:usize,ceiling:usize)->io::Result<usize>{
    // Derive the smallest actual complete selector bound with the production
    // checker itself: no duplicate physical accounting formula or weaker test
    // configuration. This is a read-only bounded search, not a data allocation.
    let covers=|total|meta_storage::BatchLimits::new(entries,key,value,total).ok()
        .and_then(|b|grant_scope_capacity(b,snapshot).ok()).is_some_and(|n|n>=scopes);
    if scopes==0||!covers(ceiling){return Err(err("fixture selector cannot cover signed scope roster"))}
    let(mut lower,mut upper)=(1,ceiling);
    while lower<upper{let middle=lower+(upper-lower)/2;if covers(middle){upper=middle}else{lower=middle+1}}
    Ok(lower)
}
/// Smallest actual scan byte bound for the existing fully qualified root
/// fixture, without weakening any production configuration check.
#[cfg(test)]
pub(crate) fn qualification_min_scan_bytes(batch:meta_storage::BatchLimits,
    entry:meta_protocol::entry_model::EntryLimits,apply:ApplyLimits,snapshot:SnapshotLimits,
    runtime:SnapshotRuntimeLimits,ceiling:usize)->io::Result<usize>{
    let covers=|n|require_configuration(batch,entry,ApplyLimits{scan_bytes:n,..apply},snapshot,runtime);
    let(mut lower,mut upper)=(apply.scan_bytes,ceiling);
    if lower>upper{return Err(err("invalid original fixture scan byte search"))}
    covers(upper)?;
    while lower<upper{let mid=lower+(upper-lower)/2;if covers(mid).is_ok(){upper=mid}else{lower=mid+1}}
    covers(lower)?;
    if lower>apply.scan_bytes&&covers(lower-1).is_ok(){return Err(err("original scan byte search was not minimal"))}
    Ok(lower)
}
fn require_configuration(batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
    apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits)->io::Result<()>{
    apply.require_physical(batch,entry.membership.max_payload_bytes)?;
    let worker_enabled=entry.supported_features&worker_model::FEATURE_WORKER_REGISTRY!=0;
    let source_enabled=entry.supported_features&meta_protocol::source_acl_model::FEATURE_SOURCE_PUBLICATION!=0;
    meta_protocol::managed_format_model::require_source_feature_pair(entry.supported_features).map_err(ioerr)?;
    meta_protocol::managed_format_model::require_source_feature_pair(snapshot.supported_features).map_err(ioerr)?;
    if (worker_enabled||source_enabled)!=(entry.supported_features&FEATURE_WATCH_JOURNAL!=0){return Err(err("Worker/source domains and mandatory watch feature must activate together"))}
    if entry.supported_features&(FEATURE_ARCHIVE|FEATURE_SNAPSHOT_INSTALL_GRANT)!=(FEATURE_ARCHIVE|FEATURE_SNAPSHOT_INSTALL_GRANT){return Err(err("current scope requires archive and original snapshot-install grant features"))}
    grant_scope_capacity(batch,snapshot)?;
    let normal_overhead=if worker_enabled{worker_model::MAX_WORKER_STATIC_PAYLOAD.checked_add(128*1024).ok_or_else(||err("archive worker entry bound overflow"))?}else{128*1024};
    let root_enabled=entry.supported_features&meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY!=0;
    let coverage_command=if root_enabled{meta_protocol::receipt_archive_model::control::minimum_coverage_command_bytes(apply.max_receipt_bytes).map_err(ioerr)?}else{0};
    let min_command=meta_protocol::receipt_archive_model::control::MIN_ARCHIVE_COMMAND_BYTES.max(coverage_command).max(normal_overhead.checked_add(apply.max_receipt_bytes).ok_or_else(||err("archive command receipt bound overflow"))?);
    let min_payload=min_command.checked_add(37).ok_or_else(||err("archive entry payload overflow"))?;
    let encoded=entry.max_encoded_entry_bytes().map_err(ioerr)?;
    if entry.max_command_bytes<min_command||entry.max_entry_payload_bytes<min_payload||!batch.covers(1,8,encoded,encoded.checked_add(8).ok_or_else(||err("archive encoded entry overflow"))?){return Err(err("configured physical entry cannot cover canonical archive path/receipt command"))}

    if worker_enabled{
        meta_state_machine::WorkerApplyLimits{max_receipt_payload:apply.max_receipt_bytes}
            .require_physical(batch,entry.membership.max_payload_bytes)?;
    }
        if runtime.max_inactive_records<snapshot.max_records||runtime.max_inactive_bytes<snapshot.max_stream_bytes
            ||runtime.stage_records==0||runtime.stage_bytes==0||runtime.gc_records==0||runtime.gc_bytes==0
            ||runtime.uniqueness_records==0||runtime.uniqueness_bytes==0{return Err(err("invalid local snapshot owner contract"))}
        let a=entry.membership;let b=snapshot.membership;
        if a.max_configs!=b.max_configs||a.max_voters_per_config!=b.max_voters_per_config
            ||a.max_nodes!=b.max_nodes||a.max_endpoint_bytes!=b.max_endpoint_bytes
            ||a.max_payload_bytes!=b.max_payload_bytes||entry.supported_features!=snapshot.supported_features{
            return Err(err("snapshot and actual entry canonical limits disagree"))
        }
        let key=snapshot.max_key_bytes.checked_add(9).ok_or_else(||err("snapshot key bound overflow"))?;
        let mut min_value=state_model::max_state_value_bytes().map_err(ioerr)?
            .max(max_encoded_envelope_bytes(apply.max_receipt_bytes).map_err(ioerr)?);
        min_value=min_value.max(max_encoded_envelope_bytes(64*1024).map_err(ioerr)?);
        if worker_enabled{min_value=min_value.max(max_encoded_envelope_bytes(worker_model::MAX_WORKER_STATIC_PAYLOAD).map_err(ioerr)?);}
        if root_enabled{min_value=min_value.max(meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes().map_err(ioerr)?).max(meta_protocol::group_provision_model::GroupProvisionWitness::max_encoded_bytes().map_err(ioerr)?).max(max_encoded_envelope_bytes(meta_protocol::receipt_archive_model::safety::MAX_BARRIER_BYTES).map_err(ioerr)?);}
        if source_enabled{min_value=min_value.max(meta_protocol::source_scope_policy::max_source_value_bytes().map_err(ioerr)?);}
        if entry.supported_features&meta_protocol::task_window_model::FEATURE_TASK_WINDOW!=0{min_value=min_value.max(meta_protocol::task_window_model::TaskWindowRoot::max_encoded_bytes().map_err(ioerr)?).max(meta_protocol::task_window_model::TaskWindowSlot::max_encoded_bytes().map_err(ioerr)?);}
        let min_key=state_model::max_state_key_bytes().max(if worker_enabled{worker_model::max_worker_key_bytes()}else{0}).max(if source_enabled{meta_protocol::source_scope_policy::max_source_key_bytes()}else{0}).max(meta_protocol::execution_owner_model::max_window_key_bytes());
        let min_record=min_key.checked_add(min_value).ok_or_else(||err("snapshot record bound overflow"))?;
        let min_mutation=min_key.checked_mul(2).and_then(|n|n.checked_add(min_value))
            .ok_or_else(||err("snapshot mutation bound overflow"))?;
        if snapshot.max_records==0||key<min_key||snapshot.max_value_bytes<min_value
            ||snapshot.max_stream_bytes<u64::try_from(min_record).map_err(ioerr)?||apply.scan_bytes<min_record
            ||snapshot.max_manifest_bytes<SnapshotManifest::max_manifest_payload_bytes(entry.membership.max_payload_bytes).map_err(ioerr)?
            ||runtime.stage_bytes<min_mutation||runtime.gc_bytes<min_mutation
            ||u64::try_from(runtime.uniqueness_records).map_err(ioerr)?<snapshot.max_records
            ||u64::try_from(runtime.uniqueness_bytes).map_err(ioerr)?<snapshot.max_stream_bytes
            ||runtime.artifact_files<3||snapshot.max_stream_bytes.checked_mul(3).is_none_or(|n|n>runtime.artifact_bytes){
            return Err(err("snapshot configuration cannot cover canonical admitted state and complete uniqueness proof"))
        }
        let entries=runtime.stage_records.checked_mul(2).ok_or_else(||err("snapshot stage entries overflow"))?;
        let max_manifest=max_encoded_envelope_bytes(snapshot.max_manifest_bytes).map_err(ioerr)?;
        let select_bytes=key.checked_add(max_manifest.max(snapshot.max_value_bytes)).and_then(|v|v.checked_mul(10)).and_then(|v|v.checked_add(key.checked_add(meta_protocol::root_genesis::RootGenesisCommitment::max_encoded_bytes().ok()?)?.checked_mul(2)?))
            .ok_or_else(||err("snapshot selector budget overflow"))?;
        let target_marker=meta_protocol::group_provision_model::GroupBootstrapMarker::max_encoded_bytes().map_err(ioerr)?;
        let floor_bound=meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().map_err(ioerr)?;
        let membership=max_encoded_envelope_bytes(snapshot.membership.max_payload_bytes).map_err(ioerr)?;
        let floor_publish_bytes=key.checked_mul(6).and_then(|v|v.checked_add(max_manifest.checked_mul(2)?)).and_then(|v|v.checked_add(floor_bound)).and_then(|v|v.checked_add(snapshot.max_value_bytes)).and_then(|v|v.checked_add(membership)).and_then(|v|v.checked_add(target_marker)).ok_or_else(||err("floor selector publication bound overflow"))?;
        if !batch.covers(6,key,max_manifest.max(snapshot.max_value_bytes).max(membership).max(target_marker).max(floor_bound),floor_publish_bytes){return Err(err("physical batch cannot cover exact floor publication and target marker"))}
        let gc_entries=runtime.gc_records.checked_mul(2).and_then(|n|n.checked_add(2)).ok_or_else(||err("GC operation bound overflow"))?;
        let gc_total=runtime.gc_bytes.checked_add(key.checked_add(max_manifest).and_then(|v|v.checked_mul(2)).ok_or_else(||err("GC selector bound overflow"))?).ok_or_else(||err("GC byte bound overflow"))?;
        if !batch.covers(entries,key,snapshot.max_value_bytes,runtime.stage_bytes)
            || !batch.covers(gc_entries,key,max_manifest.max(snapshot.max_value_bytes),gc_total)
            || !batch.covers(12,key,max_manifest.max(snapshot.max_value_bytes),select_bytes){
            return Err(err("physical batch does not cover snapshot stage/selector limits"))
        }
    Ok(())
}
/// The one actual local private artifact owner. Network input staging never
/// holds the Raft state-machine gate and cannot select a state generation.
#[derive(Clone)]
pub(crate) struct SnapshotReceiver{
    owner:Arc<SnapshotOwner>,core:ApplyCore,db:GroupDb,apply:ApplyLimits,permits:Arc<Semaphore>,max_chunk:u64,
}
pub(crate) struct SnapshotReceive{
    receiver:SnapshotReceiver,stage:StagingFile,manifest:Vec<u8>,bytes:u64,received:u64,
    expected_sha:[u8;32],digest:sha2::Sha256,
}
struct HashRead<R>{reader:R,digest:sha2::Sha256}
impl<R:io::Read> io::Read for HashRead<R>{
    fn read(&mut self,buf:&mut [u8])->io::Result<usize>{
        use sha2::Digest;
        let n=self.reader.read(buf)?;self.digest.update(&buf[..n]);Ok(n)
    }
}
impl SnapshotReceiver{
    pub(crate) fn db_for_startup(&self)->GroupDb{self.db.clone()}
    #[cfg(test)] pub(crate) fn qualification_storage_permits(&self)->Arc<Semaphore>{self.permits.clone()}
    pub(crate) fn transport_bounds(&self)->(SnapshotLimits,u64){(self.owner.limits,self.max_chunk)}
    pub(crate) fn same_owner(&self,other:&Self)->bool{
        Arc::ptr_eq(&self.owner,&other.owner)&&self.db.same_instance(&other.db)
    }
    async fn allocate(&self,bytes:u64,deadline:&mut super::read_deadline::SnapshotStreamDeadline)->io::Result<StagingFile>{
        let db=self.db.clone();let owner=self.owner.clone();
        let permit=deadline.acquire(self.permits.clone()).await?;let mut worker=(*deadline).clone();
        let (stage,observed)=tokio::task::spawn_blocking(move||{
            let _permit=permit;
            let stage=(||{worker.check()?;db.check_healthy().map_err(ioerr)?;
                owner.artifacts.collect_abandoned_stages()?;owner.artifacts.new_stage(bytes)})();
            // StorageFull has a single selected-aware GC recovery path.
            // Retain the last clock sample even on that recoverable error.
            (worker.check().and(stage),worker)
        }).await.map_err(ioerr)?;
        *deadline=observed;deadline.check()?;stage
    }
    pub(crate) async fn begin(&self,expected:&SnapshotMetaOf<MetaConfig>,manifest:Vec<u8>,bytes:u64,sha:[u8;32],deadline:&mut super::read_deadline::SnapshotStreamDeadline)
        ->io::Result<SnapshotReceive>{
        use sha2::Digest;
        deadline.check()?;
        let owner=self.owner.clone();
        let decoded=SnapshotManifest::decode(&manifest,owner.limits).map_err(ioerr)?;
        if decoded.cluster_incarnation!=owner.cluster||decoded.group_id!=owner.group||
            decoded.content.bytes!=bytes||owner.library_meta(&decoded)?!=*expected{
            return Err(err("peer snapshot header differs from exact canonical manifest and scope"))
        }
        if bytes>owner.limits.max_stream_bytes{return Err(err("peer snapshot exceeds exact artifact bound"))}
        let stage=match self.allocate(bytes,deadline).await{
            Ok(stage)=>stage,
            Err(e) if e.kind()==io::ErrorKind::StorageFull=>{
                // A complete but unselected sealed transfer can be abandoned
                // after network cancellation. Only the original selected-aware
                // state owner may collect immutable artifacts. Do this once
                // under its gate on actual quota pressure, never on every RPC.
                let selected_owner=self.owner.clone();
                self.core.run_snapshot_stream(deadline,move|inner|selected_owner.collect_artifacts(inner)).await?;
                self.allocate(bytes,deadline).await?
            },
            Err(e)=>return Err(e),
        };
        deadline.check()?;Ok(SnapshotReceive{receiver:self.clone(),stage,manifest,bytes,received:0,expected_sha:sha,digest:sha2::Sha256::new()})
    }
}
impl SnapshotReceive{
    pub(crate) async fn chunk(mut self,offset:u64,data:Vec<u8>,deadline:&mut super::read_deadline::SnapshotStreamDeadline)->io::Result<Self>{
        use std::io::Write;use sha2::Digest;deadline.check()?;
        let count=u64::try_from(data.len()).map_err(ioerr)?;
        if count==0||count>self.receiver.max_chunk||offset!=self.received||
            self.received.checked_add(count).is_none_or(|v|v>self.bytes){
            return Err(err("peer snapshot chunk violates exact offset or byte bound"))
        }
        let permit=deadline.acquire(self.receiver.permits.clone()).await?;let mut worker=(*deadline).clone();
        let (next,observed)=tokio::task::spawn_blocking(move||{
            let _permit=permit;worker.check()?;self.receiver.db.check_healthy().map_err(ioerr)?;
            self.stage.writer().write_all(&data)?;self.digest.update(&data);self.received+=count;worker.check()?;Ok::<_,io::Error>((self,worker))
        }).await.map_err(ioerr)??;
        *deadline=observed;deadline.check()?;Ok(next)
    }
    pub(crate) fn receiver(&self)->&SnapshotReceiver{&self.receiver}
    pub(crate) async fn finish(self,target:meta_protocol::state_model::GroupPlacementIdentity,peer:crate::peer::VerifiedPeer,authority:Arc<dyn super::SnapshotInstallAuthority>,finalization:&mut super::read_deadline::SnapshotStreamDeadline)->io::Result<SnapshotData>{
        use sha2::Digest;
        if self.received!=self.bytes||<[u8;32]>::from(self.digest.finalize())!=self.expected_sha{
            return Err(err("peer snapshot incomplete or raw artifact digest mismatch"))
        }
        let permit=finalization.acquire(self.receiver.permits.clone()).await?;
        // The blocking operation owns its permit and stage until physical
        // completion; do not time out the join and start another operation.
        let mut worker=(*finalization).clone();
        let (sealed,receiver,owner,observed)=tokio::task::spawn_blocking(move||{
            let _permit=permit;worker.check()?;let receiver=self.receiver;receiver.db.check_healthy().map_err(ioerr)?;
            let owner=receiver.owner.clone();
            let sealed=owner.artifacts.seal(self.stage,self.manifest,owner.limits.max_stream_bytes,|file,manifest|{
                // Raw transport digest != canonical domain-separated content
                // digest. Verify both against actual disk bytes in one scan.
                let mut reader=HashRead{reader:file,digest:sha2::Sha256::new()};
                owner.validate_artifact(&mut reader,manifest,receiver.apply)?;
                if <[u8;32]>::from(reader.digest.finalize())!=self.expected_sha{return Err(err("sealed raw snapshot artifact digest mismatch"))}
                Ok(())
            })?;
            worker.check()?;Ok::<_,io::Error>((sealed,receiver,owner,worker))
        }).await.map_err(ioerr)??;
        *finalization=observed;
        // External provider verification cannot hold a consensus storage
        // permit while reverse root ReadIndex itself needs that pool.
        finalization.check()?;
        let provider_permit=finalization.acquire(authority.provider_io_permits()).await?;
        let limits=owner.limits;let deadline=finalization.deadline();let mut worker=(*finalization).clone();
        let (data,observed)=tokio::task::spawn_blocking(move||{
            let _permit=provider_permit;worker.check()?;
            let budget=meta_protocol::receipt_archive_model::snapshot_proof::SnapshotArchiveBudget{max_scopes:owner.grant_scope_capacity,max_hot_records:owner.limits.max_records.min(meta_protocol::receipt_archive_model::snapshot_proof::MAX_HOT_PROOF_ROWS),max_hot_bytes:owner.limits.max_stream_bytes,max_page_reads:owner.limits.max_records.min(meta_protocol::receipt_archive_model::snapshot_proof::MAX_HOT_PROOF_ROWS).checked_mul(257).ok_or_else(||err("snapshot proof global I/O bound overflow"))?,max_page_bytes:owner.limits.max_records.min(meta_protocol::receipt_archive_model::snapshot_proof::MAX_HOT_PROOF_ROWS).checked_mul(257).and_then(|n|n.checked_mul(meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64)).ok_or_else(||err("snapshot proof global bytes overflow"))?};
            let data=SnapshotData::incoming(sealed,&target,&peer,authority.as_ref(),owner.limits,receiver.apply.max_receipt_bytes,receiver.apply.max_anchors,budget,deadline)?;
            worker.check()?;Ok::<_,io::Error>((data,worker))
        }).await.map_err(ioerr)??;
        *finalization=observed;
        // This completes all remote proof and current authority before
        // PeerIngress invokes actual Raft::install_full_snapshot, never
        // inside the upstream serialized state worker callback.
        finalization.check()?;
        data.qualify_for_install(limits,finalization).await
    }
}
/// Retains only a private same-owner startup progress capability across Raft::build.
#[derive(Clone)]
pub(crate) struct StartupStateReader(ApplyCore);
impl StartupStateReader{
    pub(crate) async fn receipt_provider_authority(&self,expected:GroupDb)->io::Result<(Arc<dyn super::ReceiptAdmissionAuthority>,Arc<dyn super::TrustedReadClock>)>{
      self.0.run(move|inner|{
        if !inner.db.same_instance(&expected){return Err(err("receipt provider physical state owner changed"))}
        let runtime=inner.live_recovery.get().ok_or_else(||err("current original receipt provider authority unavailable"))?;
        let admission: Arc<dyn super::ReceiptAdmissionAuthority> = runtime.authority.clone();
        Ok((admission, runtime.clock.clone()))
      }).await
    }

    /// Same actual state owner, no commit and no external effects. The
    /// projected log is derived exclusively from the committed local
    /// leader vote and exact already-applied physical tail. The subsequent
    /// log-capacity cut independently compares every observed identity.
    pub(crate) async fn receipt_capacity_credit(&self,expected:GroupDb,command:meta_protocol::command_model::TypedCommand,deadline:ReadDeadline)->io::Result<Option<super::receipt_archive_provider_read::ReceiptCapacityCredit>>{
        self.0.run(move|inner|{
            use meta_protocol::{command_model::TypedCommand,storage_model::{PersistedLogId,PersistedVote,VOTE_KEY,LAST_KEY}};
            let TypedCommand::ArchiveControl(c)=&command else{return Ok(None)};
            if !c.is_receipt_work_control(inner.entry_limits.max_command_bytes).map_err(ioerr)?{return Ok(None)}
            if !inner.db.same_instance(&expected){return Err(err("receipt capacity state and log owners differ"))}
            let runtime=inner.live_recovery.get().ok_or_else(||err("receipt capacity lacks current actual recovery clock"))?;
            let sample=runtime.clock.now()?;
            let check=||deadline.check(runtime.clock.now()?,Some(sample)).map_err(|_|io::Error::new(io::ErrorKind::TimedOut,"receipt capacity preview deadline"));
            check()?;
            let view=inner.db.read_view().map_err(ioerr)?;let selected=inner.selected(&view)?;
            let Some(applied)=selected.applied.0.as_ref().map(log_from_library)else{return Ok(None)};
            let Some(vote_raw)=view.read(Family::HardState,VOTE_KEY).map_err(ioerr)?else{return Ok(None)};
            let vote=PersistedVote::decode(&vote_raw).map_err(ioerr)?;
            let Some(tail_raw)=view.read(Family::HardState,LAST_KEY).map_err(ioerr)?else{return Ok(None)};
            let tail=PersistedLogId::decode(&tail_raw).map_err(ioerr)?;
            if !vote.committed||vote.node_id!=inner.placement.node_id||tail!=applied{return Ok(None)}
            let next=PersistedLogId{term:vote.term,node_id:vote.node_id,index:tail.index.checked_add(1).ok_or_else(||err("receipt capacity prospective index overflow"))?};
            if !applied.at_or_before(next){return Ok(None)}
            let mut batch=AtomicBatch::new(inner.limits);
            batch.compare(Family::HardState,ACTIVE_GENERATION_KEY,Some(&selected.selector_raw)).map_err(ioerr)?;
            batch.compare(Family::HardState,LAST_APPLIED_KEY,selected.applied_raw.as_deref()).map_err(ioerr)?;
            batch.compare(Family::HardState,APPLIED_MEMBERSHIP_KEY,Some(&selected.membership_raw)).map_err(ioerr)?;
            if !meta_state_machine::preview_receipt_archive_control(&view,selected.generation,applied,next,c,&mut batch,inner.apply_limits,inner.snapshot_limits,inner.entry_limits.max_command_bytes,&check)?{return Ok(None)}
            // Include the actual normal-entry bookkeeping in the same
            // bounded in-memory batch. The batch is dropped, never committed.
            batch.put(Family::HardState,LAST_APPLIED_KEY,&next.encode().map_err(ioerr)?).map_err(ioerr)?;
            batch.put(Family::HardState,APPLIED_MEMBERSHIP_KEY,&selected.membership_raw).map_err(ioerr)?;
            check()?;
            Ok(Some(super::receipt_archive_provider_read::ReceiptCapacityCredit{command_sha256:sha2::Sha256::digest(command.encode_payload(inner.entry_limits.max_command_bytes).map_err(ioerr)?).into(),selector_raw:selected.selector_raw,membership_raw:selected.membership_raw,applied,vote}))
        }).await
    }
    /// Last local ordinary-effect admission under the existing proposal gate.
    /// No provider, network lookup, ReadIndex or new authority is reachable.
    pub(crate) async fn require_current_ordinary_floor(&self,expected:GroupDb)->io::Result<()>{
        self.0.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("ordinary proposal state and log owners differ"))}
            let context=inner.live_recovery.get().ok_or_else(||err("ordinary proposal lacks actual live recovery context"))?;
            let view=inner.db.read_view().map_err(ioerr)?;let now=context.clock.now()?;
            super::authority_read::require_live_ordinary_floor(inner,&view,now)?.map(|_|()).map_err(|_|io::Error::new(io::ErrorKind::PermissionDenied,"ordinary proposal current recovery floor unavailable"))
        }).await
    }

    pub(crate) async fn target_bootstrap_marker(&self,expected:GroupDb)->io::Result<Option<meta_protocol::group_provision_model::GroupBootstrapMarker>>{
        self.0.run(move|inner|{
            use meta_protocol::group_provision_model::{GROUP_BOOTSTRAP_KEY,GroupBootstrapMarker};
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let Some(raw)=view.read(Family::HardState,GROUP_BOOTSTRAP_KEY).map_err(ioerr)? else{return Ok(None)};
            if view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.is_some(){return inner.corrupt("root and target markers coexist")}
            let marker=GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
            if marker.committed_at.is_some_and(|id|selected.applied.0.as_ref().map(log_from_library).is_none_or(|a|!id.at_or_before(a))){return inner.corrupt("target marker beyond selected actual applied")}
            Ok(Some(marker))
        }).await
    }

    // Only capacity classification for a narrowly authenticated revoke.
    // This does not authorize the mutation: Apply repeats actual actor,
    // expected row revision and current root policy as before.
    pub(crate) async fn qualified_backup_provider_for_revoke(&self,expected:GroupDb,certificate:[u8;32],revision:u64)->io::Result<bool>{
        self.0.run(move|inner|{
            use meta_protocol::root_directory_model::{self,RootActorEnrollment,RootActorRole};
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let Some(applied)=selected.applied.0.as_ref().map(log_from_library)else{return Ok(false)};
            let key=root_directory_model::actor_enrollment_key(selected.generation,certificate).map_err(ioerr)?;
            let Some(raw)=view.read(Family::State,&key).map_err(ioerr)?else{return Ok(false)};
            let(rev,actor)=RootActorEnrollment::decode(&raw).map_err(ioerr)?;
            if rev>applied.index||actor.certificate_sha256!=certificate{return inner.corrupt("root revoke classification original actor key/revision mismatch")}
            Ok(rev==revision&&actor.active&&actor.role==RootActorRole::BackupProvider)
        }).await
    }
    pub(crate) async fn applied_for(&self,expected:GroupDb)->io::Result<Option<LogIdOf<MetaConfig>>>{
        self.0.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            Ok(inner.selected(&view)?.applied.0)
        }).await
    }
    pub(crate) async fn membership_for(&self,expected:GroupDb)->io::Result<meta_protocol::storage_model::PersistedStoredMembership>{
        self.0.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            Ok(stored_from_library(&inner.selected(&view)?.applied.1))
        }).await
    }
    pub(crate) async fn require_snapshot_ingress(&self,expected:GroupDb,deadline:&mut super::read_deadline::SnapshotStreamDeadline)->io::Result<()>{
        self.0.run_snapshot_stream(deadline,move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            if let Some(raw)=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?{
                let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                if marker.ready.is_none(){return Err(err("initial root without locally applied Ready cannot import ordinary snapshot"))}
            }
            Ok(())
        }).await
    }
    pub(crate) async fn current_root_descriptor(&self,expected:GroupDb,placement:meta_protocol::state_model::GroupPlacementIdentity)
        ->io::Result<meta_protocol::root_directory_model::GroupDescriptor>{
        self.0.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let (descriptor,marker,_)=super::authority_read::local_root_selected_cut(inner,&placement.cluster_incarnation,&placement.group_id)?;
            if marker.ready.is_none(){return Err(err("root initial all-voter Ready proof not committed"))}
            Ok(descriptor)
        }).await
    }
    pub(crate) async fn root_readiness_pending(&self,expected:GroupDb)->io::Result<bool>{
        self.0.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let history=view.read(Family::State,&meta_protocol::root_genesis::root_genesis_history_key(selected.generation).map_err(ioerr)?).map_err(ioerr)?;
            let Some(raw)=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)? else{
                if history.is_some(){return inner.corrupt("selected root history cannot lack same physical marker")}
                return Ok(false)
            };
            let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
            let applied=selected.applied.0.as_ref().map(log_from_library);
            match (marker.committed_at,history){
                (None,None)=>{},
                (Some(_),Some(bytes))=>{
                    let h=meta_protocol::root_genesis::RootGenesisHistory::decode(&bytes).map_err(ioerr)?;
                    let id=applied.ok_or_else(||err("root history lacks applied boundary"))?;
                    h.require_applied(id).map_err(ioerr)?;
                    if h.marker!=marker{return inner.corrupt("selected root history differs from original physical marker")}
                },
                _=>return inner.corrupt("root history/marker commitment inconsistent"),
            }
            if marker.committed_at.is_some_and(|id|applied.is_none_or(|a|!id.at_or_before(a)))||
                marker.ready.as_ref().is_some_and(|ready|applied.is_none_or(|a|!ready.ready_at.at_or_before(a)))||
                marker.retention_released.as_ref().is_some_and(|release|applied.is_none_or(|a|!release.released_at.at_or_before(a))){
                return inner.corrupt("root marker beyond actual applied frontier")
            }
            Ok(marker.ready.is_none())
        }).await
    }
    pub(crate) async fn root_genesis_marker(&self,expected:GroupDb)->io::Result<meta_protocol::root_genesis::RootGenesisCommitment>{
        self.0.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let raw=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?
                .ok_or_else(||err("original signed root marker absent"))?;
            let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
            if let Some(id)=marker.committed_at{
                let Some(applied)=selected.applied.0.as_ref().map(log_from_library)else{return inner.corrupt("consumed root marker absent applied boundary")};
                if !id.at_or_before(applied)||marker.ready.as_ref().is_some_and(|ready|!ready.ready_at.at_or_before(applied))||marker.retention_released.as_ref().is_some_and(|release|!release.released_at.at_or_before(applied)){return inner.corrupt("consumed root marker beyond actual applied boundary")}
            }
            Ok(marker)
        }).await
    }
}
impl StateMachine{
    pub(crate) async fn reopen_root_backup_capture(&self,placement:meta_protocol::state_model::GroupPlacementIdentity,plan:RootBackupPlan,clock:Arc<dyn super::TrustedReadClock>,deadline:super::read_deadline::ReadDeadline,chunk:usize)->io::Result<Option<RootRecoveryCapture>>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            if !plan.release_qualified()||plan.needs_claim(){return Err(err("old backup capture no longer qualifies new physical START"))}
            let view=inner.db.read_view().map_err(ioerr)?;let selected=inner.selected(&view)?;
            let now=clock.now()?;deadline.check(now,None).map_err(|_|err("root backup recovery deadline"))?;
            let current=super::root_recovery_local::read_root_backup_authority(inner,&view,&selected,&placement,plan.facts.credential,now,owner.limits.membership,plan.capture.applied,Some(plan.sequence))?;
            if current.backup!=plan.facts.backup||!current.can_continue_original_capture(plan.active().ok_or_else(||err("active backup absent"))?){return Err(err("exact original active backup changed before local reopen"))}
            // Exact canonical persisted manifest only. Missing on a new
            // leader is an explicit unavailable retained capture, not
            // permission to capture newer FSM bytes for the old target.
            // Corrupt, partial or unverified local bytes remain an error.
            if owner.artifacts.selected_missing(&plan.manifest)?{return Ok(None)}
            let physical=owner.artifacts.open_selected(plan.manifest.clone(),owner.limits.max_stream_bytes,|file,raw|owner.validate_artifact(file,raw,inner.apply_limits).map(|_|()))?;
            let source=meta_storage::SnapshotTransferSource::prepare(physical,owner.limits.max_stream_bytes,chunk)?;
            if source.artifact_sha256()!=plan.capture.content_sha256||source.artifact_bytes()!=plan.capture.content_bytes{return Err(err("exact original local capture digest differs"))}
            Ok(Some(RootRecoveryCapture{source,plan,buffer:std::io::Cursor::new(Vec::new())}))
        }).await
    }
    pub(super) async fn capture_root_recovery(&self,placement:meta_protocol::state_model::GroupPlacementIdentity,credential:[u8;32],
        original:super::root_recovery_local::RootCaptureFacts,clock:Arc<dyn super::TrustedReadClock>,window:super::read_deadline::RecoveryMaintenanceWindow,deadline:super::read_deadline::ReadDeadline,
        chunk:usize)->io::Result<RootRecoveryCapture>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            let view=inner.db.read_view().map_err(ioerr)?;let selected=inner.selected(&view)?;
            let now=clock.now()?;
            deadline.check(now,Some(original.observed_at)).map_err(|_|err("root recovery capture deadline or clock regression"))?;
            let facts=super::root_recovery_local::read_root_capture_authority(inner,&view,&selected,&placement,credential,now,owner.limits.membership)?;
            if facts.applied!=original.applied||!original.same_authority(&facts){
                return Err(err("actual root recovery capture authority or exact applied frontier changed; obtain fresh barrier"))
            }
            // Refuse an insufficient selected owner before physical capture
            // as well as before the durable reservation and provider preflight.
            window.require_current_authorization(facts.expires_at,deadline.absolute_deadline()).map_err(|_|err("original current recovery owner cannot cover complete maintenance operation"))?;
            window.require_next_authorization(facts.next_floor_authorization_until(),deadline.absolute_deadline()).map_err(|_|err("original new floor grant roster cannot cover next complete maintenance window"))?;
            drop(view);
            // Same original physical capture method, same ApplyCore gate.
            // Deliberately never call select_built or any Raft purge.
            let physical=owner.capture(inner)?;
            let completed=clock.now()?;
            deadline.check(completed,Some(facts.observed_at)).map_err(|_|err("root recovery capture completed outside exact authority deadline"))?;
            if completed>=facts.expires_at{return Err(err("root recovery capture authority expired"))}
            let manifest=SnapshotManifest::decode(physical.manifest(),owner.limits).map_err(ioerr)?;
            if manifest.last_applied!=Some(facts.applied){return inner.corrupt("root recovery artifact differs from captured applied frontier")}
            let source=meta_storage::SnapshotTransferSource::prepare(physical,owner.limits.max_stream_bytes,chunk)?;
            let raw=inner.db.read_view().map_err(ioerr)?.read(Family::State,&meta_protocol::state_model::route_key(selected.generation,meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE).map_err(ioerr)?).map_err(ioerr)?.ok_or_else(||err("original root capture selected route absent"))?;
            let(_,route,activation_version)=meta_protocol::state_model::decode_route(&raw).map_err(ioerr)?;
            if route!=facts.route{return inner.corrupt("root capture exact activated route differs")}
            let plan=RootBackupPlan::new(facts,activation_version,source.manifest(),source.artifact_sha256(),owner.limits,window,deadline)?;
            Ok(RootRecoveryCapture{source,plan,buffer:std::io::Cursor::new(Vec::new())})
        }).await
    }
    pub(crate) async fn snapshot_receiver(&self,max_chunk:u64)->io::Result<SnapshotReceiver>{
        if max_chunk==0||max_chunk>self.snapshots.limits.max_stream_bytes{return Err(err("invalid live snapshot chunk limit"))}
        let (db,apply)=self.core.run(|inner|Ok((inner.db.clone(),inner.apply_limits))).await?;
        Ok(SnapshotReceiver{owner:self.snapshots.clone(),core:self.core.clone(),db,apply,permits:self.core.host_permits(),max_chunk})
    }
    pub(crate) fn startup_reader(&self)->StartupStateReader{StartupStateReader(self.core.clone())}
    pub(crate) async fn arm_live(&self,expected:GroupDb,horizon:crate::live_horizon::LiveHorizon,
        recovery:crate::recovery_floor_guard::GroupRecoveryRuntime)->io::Result<()>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;let selected=inner.selected(&view)?;
            if let Some(id)=selected.applied.0.as_ref(){horizon.check_id(id)?;}
            if let Some(id)=selected.applied.1.log_id().as_ref(){horizon.check_id(id)?;}
            drop(view);
            if let Some(snapshot)=owner.selected_snapshot(inner)?{
                if let Some(id)=snapshot.meta.last_log_id.as_ref(){horizon.check_id(id)?;}
                if let Some(id)=snapshot.meta.last_membership.log_id().as_ref(){horizon.check_id(id)?;}
            }
            if recovery.placement!=owner.placement||recovery.recovery_timeout.is_zero()||!Arc::ptr_eq(&owner.crypto,&recovery.crypto){return Err(err("live state recovery context differs from actual placement"))}
            inner.live_recovery.set(recovery).map_err(|_|err("live state recovery context already armed"))?;
            inner.live.set(horizon).map_err(|_|err("live Raft state horizon already armed"))
        }).await
    }
    pub async fn claim(db:GroupDb,batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,
        placement:&GroupPlacementIdentity,crypto:Arc<rustls::crypto::CryptoProvider>)->io::Result<Self>{
        let identity=physical_identity(placement)?;
        db.require_identity(&identity).map_err(ioerr)?;
        require_configuration(batch,entry,apply,snapshot,runtime)?;
        let snapshots=Arc::new(SnapshotOwner{crypto:crypto.clone(),artifacts:ArtifactStore::open(&db,runtime.artifact_files,runtime.artifact_bytes)?,
            cluster:placement.cluster_incarnation.clone(),group:placement.group_id.clone(),placement:placement.clone(),grant_scope_capacity:grant_scope_capacity(batch,snapshot)?,limits:snapshot,runtime});
        let core=ApplyCore::claim(db,batch,entry,apply,snapshot,permits,placement.clone(),crypto.clone())?;
        let owner=snapshots.clone();
        core.run(move|inner|{
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let high=state_model::decode_active_generation(&SnapshotOwner::get(&view,Family::HardState,GENERATION_HIGH_WATER_KEY)?).map_err(ioerr)?;
            if high<selected.generation{return inner.corrupt("generation high water precedes active generation")}
            let active_manifest=SnapshotManifest{cluster_incarnation:owner.cluster.clone(),group_id:owner.group.clone(),
                last_applied:selected.applied.0.as_ref().map(log_from_library),
                membership:stored_from_library(&selected.applied.1),
                content:SnapshotContent{records:0,bytes:0,sha256:[0;32],required_features:0}};
            owner.namespace_check(&view,inner.apply_limits).map_err(|e|{inner.db.quarantine();e})?;
            owner.scan(&view,selected.generation,&active_manifest,inner.apply_limits,io::sink(),true)
                .map_err(|e|{inner.db.quarantine();e})?;
            drop(view);
            if let Some(snapshot)=owner.selected_snapshot(inner).map_err(|e|{inner.db.quarantine();e})?{
                let active=selected.applied.0;
                if let Some(id)=snapshot.meta.last_log_id {
                    if active.is_none_or(|a|id.index()>a.index()||(id.index()==a.index()&&id!=a)){
                        return inner.corrupt("selected snapshot exceeds active applied boundary")
                    }
                }
            }
            Ok(())
        }).await?;
        Ok(Self{core,snapshots})
    }

    /// The only production fresh-root path requires the exact verified
    /// signed initial enrollment. The pending commitment and initial local
    /// generation are published atomically before any Raft task runs.
    pub(crate) async fn create_new_root(directory:&GroupDirectory,placement:&GroupPlacementIdentity,
        batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,
        verified:&meta_protocol::bootstrap_model::VerifiedRootBootstrap,actual_leaf:[u8;32],actual_process_incarnation:&[u8],
        now:meta_protocol::command_model::InstantValue,crypto:Arc<rustls::crypto::CryptoProvider>)->io::Result<(GroupDb,Self)>{
        use meta_protocol::root_genesis::RootGenesisCommitment;
        use sha2::{Digest,Sha256};
        verified.require_current(now).map_err(ioerr)?;
        verified.require_process(placement,actual_leaf,actual_process_incarnation).map_err(ioerr)?;
        if entry.supported_features&meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY==0{return Err(err("fresh root requires original committed root feature"))}
        let expected=verified.manifest().expected_membership(entry.membership).map_err(ioerr)?;
        let initial_membership_sha256=Sha256::digest(expected.encode(entry.membership).map_err(ioerr)?).into();
        let marker=RootGenesisCommitment{operator_signer_sha256:verified.signer_sha256(),signed_manifest_sha256:verified.body_sha256(),
            root_genesis_sha256:verified.manifest().root_genesis_sha256,initial_membership_sha256,unreleased_max_log_entries:verified.manifest().unreleased_max_log_entries,unreleased_max_log_bytes:verified.manifest().unreleased_max_log_bytes,committed_at:None,ready:None,retention_released:None};
        Self::create_with_marker(directory,placement,batch,entry,apply,snapshot,runtime,permits,NewGroupMarker::Root(marker),crypto).await
    }

    /// Test-only true physical fixture, not a production unsigned creation
    /// path. Other production groups require their own exact root placement/
    /// verified transfer authorization before they can be created.
    #[cfg(test)]
    pub(crate) async fn create_new(directory:&GroupDirectory,placement:&GroupPlacementIdentity,
        batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,crypto:Arc<rustls::crypto::CryptoProvider>)->io::Result<(GroupDb,Self)>{
        Self::create_with_marker(directory,placement,batch,entry,apply,snapshot,runtime,permits,NewGroupMarker::Diagnostic,crypto).await
    }

    /// Fresh nonroot physical creation only with the independently qualified
    /// current root pending witness and exact original enrolled voter.
    pub(crate) async fn create_new_target(directory:&GroupDirectory,placement:&GroupPlacementIdentity,
        batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,
        verified:&meta_protocol::group_provision_model::VerifiedPendingGroupBootstrap,actual_leaf:[u8;32],actual_process_incarnation:&[u8],
        now:meta_protocol::command_model::InstantValue,crypto:Arc<rustls::crypto::CryptoProvider>)->io::Result<(GroupDb,Self)>{
        let p=verified.pending();let marker=verified.marker();let body=marker.body().map_err(ioerr)?;
        let manifest=&p.original.manifest;
        let node=manifest.descriptor.require_peer(placement.node_id,placement.storage_generation,actual_leaf).map_err(ioerr)?;
        let not_before=p.refreshed.as_ref().map_or(manifest.not_before,|(_,r)|r.not_before);
        if now<not_before||now>=p.expires_at()||node.placement!=*placement||!node.voter||node.process_incarnation!=actual_process_incarnation||
            body.target_group_id!=placement.group_id||body.root_route.cluster_incarnation!=placement.cluster_incarnation||
            marker.committed_at.is_some()||body.max_group_records>snapshot.max_records||body.max_group_bytes>snapshot.max_stream_bytes||
            body.capability_set&!entry.supported_features!=0||body.capability_set&!snapshot.supported_features!=0{
            return Err(err("fresh target must match exact current original signed physical qualification"))
        }
        marker.require_initial_membership(&manifest.expected_membership(entry.membership).map_err(ioerr)?,entry.membership).map_err(ioerr)?;
        Self::create_with_marker(directory,placement,batch,entry,apply,snapshot,runtime,permits,NewGroupMarker::Target(marker.clone()),crypto).await
    }
    async fn create_with_marker(directory:&GroupDirectory,placement:&GroupPlacementIdentity,
        batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,
        marker:NewGroupMarker,crypto:Arc<rustls::crypto::CryptoProvider>)->io::Result<(GroupDb,Self)>{
        use meta_protocol::root_genesis::ROOT_GENESIS_KEY;
        // Exclusive creation only. A crash before atomic provisioning leaves
        // an invalid unopened DB, never an automatic repair or empty fallback.
        require_configuration(batch,entry,apply,snapshot,runtime)?;
        let identity=physical_identity(placement)?;
        let generation=state_model::encode_active_generation(1).map_err(ioerr)?;
        let initial=stored_from_library(&StoredMembershipOf::<MetaConfig>::default()).encode(entry.membership).map_err(ioerr)?;
        let mut provision=AtomicBatch::new(batch);
        for key in [ACTIVE_GENERATION_KEY,GENERATION_HIGH_WATER_KEY,LAST_APPLIED_KEY,APPLIED_MEMBERSHIP_KEY,SNAPSHOT_SELECTION_KEY,ROOT_GENESIS_KEY,meta_protocol::group_provision_model::GROUP_BOOTSTRAP_KEY]{
            provision.compare(Family::HardState,key,None).map_err(ioerr)?;
        }
        provision.put(Family::HardState,ACTIVE_GENERATION_KEY,&generation).map_err(ioerr)?;
        provision.put(Family::HardState,GENERATION_HIGH_WATER_KEY,&generation).map_err(ioerr)?;
        provision.put(Family::HardState,APPLIED_MEMBERSHIP_KEY,&initial).map_err(ioerr)?;
        match marker{
            NewGroupMarker::Root(marker)=>provision.put(Family::HardState,ROOT_GENESIS_KEY,&marker.encode().map_err(ioerr)?).map_err(ioerr)?,
            NewGroupMarker::Target(marker)=>provision.put(Family::HardState,meta_protocol::group_provision_model::GROUP_BOOTSTRAP_KEY,&marker.encode().map_err(ioerr)?).map_err(ioerr)?,
            #[cfg(test)] NewGroupMarker::Diagnostic=>(),
        }
        let owned=directory.clone();let permit=permits.clone().acquire_owned().await.map_err(ioerr)?;
        let db=tokio::task::spawn_blocking(move||{
            let _permit=permit;
            let db=GroupDb::create_new(&owned,&identity,batch).map_err(ioerr)?;
            if db.commit(provision).map_err(ioerr)?!=CommitOutcome::Applied{
                db.quarantine();return Err(err("new group bootstrap metadata unexpectedly exists"))
            }
            Ok(db)
        }).await.map_err(ioerr)??;
        let sm=Self::claim(db.clone(),batch,entry,apply,snapshot,runtime,permits,placement,crypto).await?;
        Ok((db,sm))
    }
    /// One bounded owned maintenance action. Service scheduling remains
    /// with the actual placement supervisor; no background alternate writer.
    pub async fn collect_retired(&self)->io::Result<usize>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            let rows=owner.collect_retired(inner)?;
            owner.collect_artifacts(inner)?;
            Ok(rows)
        }).await
    }
    #[cfg(test)]
    pub(crate) async fn fixture_snapshot(&self,last_applied:Option<LogIdOf<MetaConfig>>,
        membership:StoredMembershipOf<MetaConfig>,records:Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>)
        ->io::Result<SnapshotOf<MetaConfig,SnapshotData>>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            let mut manifest=SnapshotManifest{cluster_incarnation:owner.cluster.clone(),group_id:owner.group.clone(),
                last_applied:last_applied.as_ref().map(log_from_library),membership:stored_from_library(&membership),
                content:SnapshotContent{records:0,bytes:0,sha256:[0;32],required_features:0}};
            let mut stage=owner.artifacts.new_stage(owner.limits.max_stream_bytes)?;
            let mut writer=SnapshotWriter::new(stage.writer(),owner.limits);
            for (family,key,value) in records{
                writer.push(family,&key,&value,&mut |f,k,v|owner.typed(&manifest,f,k,v,inner.apply_limits).map(|r|r.required_features))?;
            }
            let(_,content)=writer.finish()?;manifest.content=content;
            let meta=owner.library_meta(&manifest)?;
            let data=owner.artifacts.seal(stage,manifest.encode(owner.limits).map_err(ioerr)?,owner.limits.max_stream_bytes,|file,m|{
                owner.validate_artifact(file,m,inner.apply_limits).map(|_|())
            })?;
            Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta,snapshot:SnapshotData::fixture(data,inner.db.clone())})
        }).await
    }
    #[cfg(test)]
    pub(crate) fn qualification_crypto(&self)->Arc<rustls::crypto::CryptoProvider>{self.snapshots.crypto.clone()}
    #[cfg(test)]
    pub(crate) fn qualification_placement(&self)->GroupPlacementIdentity{self.snapshots.placement.clone()}
    #[cfg(test)]
    pub(crate) async fn qualification_records(&self)->io::Result<Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            // The complete source/owner fixtures are explicitly bounded at the same 64 MiB
            // physical stream and uniqueness capacity; this test-only scanner still
            // enforces the selected product snapshot limits and typed scan.
            if owner.limits.max_stream_bytes>super::execution_domain_native::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES{return Err(err("fixture snapshot byte bound"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let mut manifest=SnapshotManifest{cluster_incarnation:owner.cluster.clone(),group_id:owner.group.clone(),
                last_applied:selected.applied.0.as_ref().map(log_from_library),
                membership:stored_from_library(&selected.applied.1),
                content:SnapshotContent{records:0,bytes:0,sha256:[0;32],required_features:0}};
            let(bytes,content)=owner.scan(&view,selected.generation,&manifest,inner.apply_limits,Vec::new(),false)?;
            manifest.content=content;
            let mut records=Vec::new();
            read_snapshot(bytes.as_slice(),&manifest,&owner.cluster,&owner.group,owner.limits,
                |f,k,v|owner.typed(&manifest,f,k,v,inner.apply_limits).map(|r|r.required_features),
                |f,k,v|{records.push((f,k.to_vec(),v.to_vec()));Ok(())})?;
            Ok(records)
        }).await
    }
    /// Called by host outside the OpenRaft state-worker. The first actual
    /// with_state_machine call only obtains a local immutable plan.
    pub(crate) async fn plan_floor_hydration(&self,deadline:ReadDeadline)->io::Result<Option<FloorHydrationPlan>>{
        let owner=self.snapshots.clone();
        let plan=self.core.run(move|inner|{
            if inner.live_recovery.get().is_none(){return Err(err("floor hydration requires actual running host owner"))}
            owner.plan_capture(inner,false)
        }).await?;
        match plan{
            CapturePlan::Floor{context,facts,apply}=>{
                let configured=tokio::time::Instant::now().checked_add(context.recovery_timeout).ok_or_else(||err("configured live recovery deadline overflow"))?;
                let deadline=ReadDeadline{end:deadline.end.min(configured),..deadline};
                Ok(Some(FloorHydrationPlan{owner:self.snapshots.clone(),context,facts,apply,deadline}))
            },
            CapturePlan::Held=>Ok(None),
        }
    }
    pub(crate) async fn publish_floor_hydration(&self,prepared:PreparedFloorArtifact)->io::Result<()>{
        if !Arc::ptr_eq(&self.snapshots,&prepared.owner){return Err(err("floor artifact belongs to another actual state owner"))}
        let PreparedFloorArtifact{owner,capture}=prepared;
        self.core.run(move|inner|owner.select_built(inner,capture).map(|_|())).await
    }
    async fn builder(&self,_force:bool)->io::Result<Option<SnapshotBuilder>>{
        let owner=self.snapshots.clone();
        let capture=self.core.run(move|inner|{
            if let Some(context)=inner.live_recovery.get(){
                let Some(facts)=owner.floor_facts(inner,context)?else{return Ok(None)};
                let Some(floor)=facts.floor.as_ref()else{return Ok(None)};
                let Some(current)=owner.selected_snapshot(inner)?else{return Ok(None)};
                if floor.backup.require_selected_manifest(current.snapshot.manifest(),owner.limits).is_err(){return Ok(None)}
                let (data,_)=current.snapshot.into_parts();
                return Ok(Some(CapturedSnapshot{data,floor:None,already_selected:true}))
            }
            let view=inner.db.read_view().map_err(ioerr)?;
            match recovery_floor_guard::selected(&view,None,owner.limits.membership)?{
                RecoveryGate::Diagnostic=>{drop(view);Ok(Some(CapturedSnapshot{data:owner.capture(inner)?,floor:None,already_selected:false}))},
                _=>Ok(None),
            }
        }).await?;
        Ok(capture.map(|data|SnapshotBuilder{core:self.core.clone(),snapshots:self.snapshots.clone(),captured:Some(Ok(data))}))
    }
}
impl RaftStateMachine<MetaConfig> for StateMachine{
    type SnapshotData=SnapshotData;
    type SnapshotBuilder=SnapshotBuilder;
    async fn applied_state(&mut self)->io::Result<(Option<LogIdOf<MetaConfig>>,StoredMembershipOf<MetaConfig>)>{
        self.core.applied_state().await
    }
    // Keep the one actual ApplyCore stream future off the upstream
    // caller's suspended stack. No extra task, stream buffering or owner;
    // each durable response is still sent by the same core.
    #[inline(never)]
    fn apply<Strm>(&mut self,entries:Strm)->impl std::future::Future<Output=io::Result<()>>+Send
    where Strm:Stream<Item=Result<EntryResponder<MetaConfig>,io::Error>>+Unpin+OptionalSend{
        // A non-async producer constructs the box before returning. Using
        // async { Box::pin(...).await } would retain its construction
        // temporary in the enclosing caller's poll stack.
        Box::pin(self.core.apply(entries))
    }
    async fn try_create_snapshot_builder(&mut self,force:bool)->Option<Self::SnapshotBuilder>{
        match self.builder(force).await{
            Ok(builder)=>builder,
            // Actual provider/floor currently unavailable must not create a
            // fake selected snapshot. Keep logs retained until legitimate
            // recovery qualification; a forced request returns exact error.
            Err(error)=>if force{Some(SnapshotBuilder{core:self.core.clone(),snapshots:self.snapshots.clone(),captured:Some(Err(error))})}else{None},
        }
    }
    async fn get_snapshot_builder(&mut self)->Self::SnapshotBuilder{
        match self.builder(true).await{
            Ok(Some(builder))=>builder,
            Ok(None)=>SnapshotBuilder{core:self.core.clone(),snapshots:self.snapshots.clone(),captured:Some(Err(err("actual group recovery floor not qualified for snapshot selection")))},
            Err(error)=>SnapshotBuilder{core:self.core.clone(),snapshots:self.snapshots.clone(),captured:Some(Err(error))},
        }
    }
    async fn install_snapshot(&mut self,meta:&SnapshotMetaOf<MetaConfig>,data:Self::SnapshotData)->io::Result<()>{
        let owner=self.snapshots.clone();let meta=meta.clone();
        self.core.run(move|inner|owner.install(inner,&meta,data)).await
    }
    async fn get_current_snapshot(&mut self)->io::Result<Option<SnapshotOf<MetaConfig,Self::SnapshotData>>>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|owner.selected_snapshot(inner)).await
    }
}

impl StateMachine{
    pub(super) fn current_read_core(&self)->ApplyCore{self.core.clone()}
    pub(super) fn current_group_identity(&self)->(Vec<u8>,Vec<u8>){(self.snapshots.cluster.clone(),self.snapshots.group.clone())}
}
