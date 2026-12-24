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
use meta_storage::{ArtifactStore,SnapshotData,StagingFile};
use meta_state_machine::ApplyLimits;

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
struct SnapshotOwner{
    artifacts:ArtifactStore,
    cluster:Vec<u8>,
    group:Vec<u8>,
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
        if let RelativeValue::Route{binding,..}=&rec.value {
            if binding.cluster_incarnation!=self.cluster||binding.group_id!=self.group{return Err(CodecError::Inconsistent)}
        }
        Ok(rec)
    }

    fn get(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{
        view.read(family,key).map_err(ioerr)?.ok_or_else(||err("snapshot generation missing exact referenced record"))
    }

    fn cross_check(&self,view:&ReadView<'_>,generation:u64,manifest:&SnapshotManifest,
        rec:&ValidatedRelativeRecord,apply:ApplyLimits)->io::Result<()>{
        let scope=&rec.scope_id;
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
                if scope.as_slice()==worker_model::WORKER_REGISTRY_SCOPE&&budget.max_receipt_payload<184{
                    return Err(err("committed worker receipt policy cannot admit mandatory outcomes"));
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
        if matches!(&rec.value,RelativeValue::Route{..}){
        // Every provisioned logical scope has one explicit current archive
        // root, retention policy and bounded pending transfer (no fallback).
        // Decode each against the exact durable original receipt limits.
        let key=state_model::receipt_budget_key(generation,scope).map_err(ioerr)?;
        let (_,budget)=ReceiptBudget::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
        let key=state_model::archive_retention_key(generation,scope).map_err(ioerr)?;
        let (_,policy)=ArchiveRetentionPolicy::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
        let limits=policy.limits(&budget).map_err(ioerr)?;
        let key=state_model::archive_root_key(generation,scope).map_err(ioerr)?;
        let (_,root)=ArchiveRoot::decode(&Self::get(view,Family::State,&key)?,limits).map_err(ioerr)?;
        let key=state_model::archive_transfer_key(generation,scope).map_err(ioerr)?;
        let (_,transfer)=ArchiveTransferState::decode(&Self::get(view,Family::State,&key)?,limits.max_object_bytes).map_err(ioerr)?;
        let key=state_model::archive_safety_key(generation,scope).map_err(ioerr)?;
        let (_,barrier)=ArchiveSafetyBarrier::decode(&Self::get(view,Family::State,&key)?,limits.max_object_bytes).map_err(ioerr)?;
        if barrier.scope_id!=*scope{return Err(err("archive safety barrier scope mismatch"))}

        let key=state_model::clock_key(generation,scope).map_err(ioerr)?;
        let (_,clock)=state_model::decode_clock(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
        let applied=manifest.last_applied.ok_or_else(||err("archive scope without explicit applied boundary"))?;
        if policy.scope_id!=*scope||root.scope_id!=*scope||transfer.scope_id!=*scope||transfer.cluster_incarnation!=self.cluster
            ||policy.safe_through_revision>applied.index||policy.safe_before>clock{return Err(err("archive scope/root/retention identity mismatch"))}
        // Initial explicit zero watermark has no admitted receipt before it;
        // a positive watermark must obey durable minimum replay window.
        if policy.safe_through_revision>0{advance_terminal_watermark(&policy,applied.index,clock).map_err(ioerr)?;}
        if let Some(v)=&barrier.verified{
            let route_raw=Self::get(view,Family::State,&state_model::route_key(generation,scope).map_err(ioerr)?)?;
            if v.route_sha256!=<sha2::Sha256 as sha2::Digest>::digest(&route_raw).as_slice()||!v.issued_at.at_or_before(applied)||v.current_covered_root!=root.commitment(limits).map_err(ioerr)?||!v.backup.applied().at_or_before(applied)||v.safe_before>clock{return Err(err("archive safety barrier exact current root/backup boundary mismatch"))}
            v.backup.require(&self.cluster,&self.group,v.safe_through_revision,v.required_archive_through,clock).map_err(ioerr)?;
            let key=state_model::anchor_key(generation,scope,&v.actor.execution_id).map_err(ioerr)?;
            let (_,actor)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
            if actor.anchor.execution_id!=v.actor.execution_id||actor.anchor.fencing_token<v.actor.fencing_token||(actor.anchor.fencing_token==v.actor.fencing_token&&(actor.anchor.owner_id!=v.actor.owner_id||actor.anchor.owner_incarnation!=v.actor.owner_incarnation)){return Err(err("archive safety barrier original actor highwater missing"))}
        }
        if let Some(active)=&transfer.active{
            if active.root_commitment!=root.commitment(limits).map_err(ioerr)?{return Err(err("pending archive transfer differs from selected root"))}
            let key=state_model::receipt_key(generation,scope,&active.operation_id).map_err(ioerr)?;
            let raw=Self::get(view,Family::Auxiliary,&key)?;
            if active.receipt.target.content_sha256!=active.receipt_sha256||active.receipt.target.size_bytes!=i64::try_from(raw.len()).map_err(ioerr)?
                ||<[u8;32]>::from(sha2::Sha256::digest(&raw))!=active.receipt_sha256{return Err(err("pending archive transfer lacks exact retained hot receipt"))}
            let key=state_model::anchor_key(generation,scope,&active.actor.execution_id).map_err(ioerr)?;
            let (_,a)=meta_protocol::state_model::AnchorState::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
            if a.anchor.execution_id!=active.actor.execution_id||a.anchor.fencing_token<active.actor.fencing_token
                ||(a.anchor.fencing_token==active.actor.fencing_token&&(a.anchor.owner_id!=active.actor.owner_id||a.anchor.owner_incarnation!=active.actor.owner_incarnation)){
                return Err(err("pending archive transfer lacks original execution actor highwater"));
            }
        }
        }
        match &rec.value {
            RelativeValue::Anchor(anchor)=>{
                let a=&anchor.anchor;
                let key=state_model::owner_index_key(generation,scope,&a.owner_id,&a.owner_incarnation,&a.execution_id).map_err(ioerr)?;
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
                    let key=state_model::anchor_key(generation,scope,parent).map_err(ioerr)?;
                    let raw=Self::get(view,Family::State,&key)?;
                    let relative=self.relative(generation,&key)?;
                    let v=self.typed(manifest,SnapshotFamily::State,&relative,&raw,apply).map_err(ioerr)?;
                    if !matches!(v.value,RelativeValue::Anchor(_)){return Err(err("snapshot quality parent closure missing"))}
                }
            }
            RelativeValue::OwnerIndex{owner_id,owner_incarnation,execution_id,index}=>{
                let key=state_model::anchor_key(generation,scope,execution_id).map_err(ioerr)?;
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
        apply:ApplyLimits,sink:W)->io::Result<(W,SnapshotContent)>{
        let(start,end)=state_model::generation_range(generation).map_err(ioerr)?;
        let mut writer=SnapshotWriter::new(sink,self.limits);
        // Original execution_anchor execution_id is globally unique; V362
        // additionally gives each non-null quality_parent_id at most one
        // child. Prove exact (not probabilistic) uniqueness across the
        // bounded whole generation, even across logical scope prefixes.
        let mut executions=BTreeSet::new();let mut parents=BTreeSet::new();
        let mut budgets:BTreeMap<Vec<u8>,(ReceiptBudget,u64,u64)>=BTreeMap::new();
        let mut workers=WorkerSnapshotProof::new(self.runtime.uniqueness_records,self.runtime.uniqueness_bytes)?;
        let worker_scope=worker_model::WORKER_REGISTRY_SCOPE;
        let worker_budget_key=worker_model::worker_budget_key(generation,worker_scope).map_err(ioerr)?;
        if let Some(raw)=view.read(Family::State,&worker_budget_key).map_err(ioerr)?{
            let (_,budget)=WorkerRegistryBudget::decode(&raw).map_err(ioerr)?;
            workers.budget(worker_scope,budget)?;
        }

        let watch_key=watch_model::watermark_key(generation,worker_scope).map_err(ioerr)?;
        let watch_raw=view.read(Family::State,&watch_key).map_err(ioerr)?;
        let mut watch=if let Some(raw)=watch_raw{
            let watermark=WatchWatermark::decode(&raw).map_err(ioerr)?;
            watermark.require_applied(manifest.last_applied.ok_or_else(||err("watch journal missing full applied identity"))?).map_err(ioerr)?;
            if watermark.max_events>self.limits.max_records||watermark.max_bytes>self.limits.max_stream_bytes{return Err(err("watch policy exceeds complete snapshot capacity"))}
            let mut closure=WatchClosure::new(worker_scope,watermark).map_err(ioerr)?;
            let (lo,hi)=watch_model::event_range(generation,worker_scope).map_err(ioerr)?;
            let mut cursor=view.state_cursor(StateFamily::Auxiliary,ScanStart::Inclusive(&lo),Some(&hi)).map_err(ioerr)?;
            loop{
                let page=cursor.next_page(apply.scan_records,apply.scan_bytes).map_err(ioerr)?;
                if page.records.is_empty()&&page.has_more{return Err(err("watch closure cursor made no progress"))}
                for row in page.records{
                    let relative=self.relative(generation,&row.key)?;
                    let event=WatchEvent::decode(&row.value).map_err(ioerr)?;
                    if watch_model::event_key(generation,worker_scope,event.position.sequence).map_err(ioerr)?!=row.key{return Err(err("watch event key differs from canonical event"))}
                    self.typed(manifest,SnapshotFamily::Auxiliary,&relative,&row.value,apply).map_err(ioerr)?;
                    closure.event(&event).map_err(ioerr)?;
                }
                if !page.has_more{break}
            }
            closure.finish_events().map_err(ioerr)?;
            Some(closure)
        }else{None};
        // This first typed state machine can only grow original receipts;
        // nonreceipt state is preserved/renewed with fixed canonical lengths.
        // Commit scope maxima must collectively fit the group's local
        // snapshot capability before serving. Local capacity is not a Raft
        // business limit; an undersized voter refuses placement.
        let mut future_records=0u64;let mut future_bytes=0u64;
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
                    if !matches!(&rec.value,RelativeValue::Receipt(_))
                        && !matches!(&rec.value,RelativeValue::Watch(w) if matches!(&w.value,WatchRelativeValue::Event(_)))
                        && !matches!(&rec.value,RelativeValue::Worker(worker) if !matches!(&worker.value,WorkerRelativeValue::Budget(_))){
                        future_records=future_records.checked_add(1).ok_or_else(||err("snapshot future record count overflow"))?;
                        let value_bound=match &rec.value{
                            RelativeValue::ArchiveRoot(_)=>max_encoded_envelope_bytes(meta_protocol::immutable_root_ref::MAX_ROOT_REF_BYTES+256).map_err(ioerr)?,
                            RelativeValue::ArchiveRetention(_)=>max_encoded_envelope_bytes(512).map_err(ioerr)?,
                            RelativeValue::ArchiveTransfer(_)=>max_encoded_envelope_bytes(64*1024).map_err(ioerr)?,
                            RelativeValue::ArchiveSafety(_)=>max_encoded_envelope_bytes(32*1024).map_err(ioerr)?,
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
                            future_records=future_records.checked_add(budget.max_count).ok_or_else(||err("committed scope quota record sum overflow"))?;
                            future_bytes=future_bytes.checked_add(budget.max_bytes).ok_or_else(||err("committed scope quota byte sum overflow"))?;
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
                                    let key=worker_model::lease_key(generation,scope,&v.fence.identity).map_err(ioerr)?;
                                    let lease=WorkerLeaseRecord::decode(&Self::get(view,Family::State,&key)?).map_err(ioerr)?;
                                    let current=require_member(v.clone(),lease)?;
                                    workers.registration(scope,&current,amount)?;
                                }
                                WorkerRelativeValue::Lease(lease)=>{workers.lease(scope,amount)?;watch.as_mut().ok_or_else(||err("worker lease lacks exact durable watch journal"))?.current_lease(lease).map_err(ioerr)?;},
                                WorkerRelativeValue::Retired(_)=>workers.retired(scope,amount)?,
                                WorkerRelativeValue::Budget(_)=>(),
                            }
                        }
                        RelativeValue::Watch(w)=>match &w.value{
                            WatchRelativeValue::Event(_)=>if watch.is_none(){return Err(err("watch event lacks original watermark"))},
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
        let (worker_records,worker_bytes)=workers.finish()?;
        future_records=future_records.checked_add(worker_records).ok_or_else(||err("worker record capacity sum overflow"))?;
        future_bytes=future_bytes.checked_add(worker_bytes).ok_or_else(||err("worker byte capacity sum overflow"))?;
        if future_records>self.limits.max_records||future_bytes>self.limits.max_stream_bytes{
            return Err(err("local snapshot capability cannot cover complete committed scope receipt budgets"))
        }
        for(_, (budget,count,bytes))in budgets{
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
        self.artifacts.collect_unselected(selected.as_deref(),self.runtime.gc_records)
    }

    fn capture(&self,inner:&Inner)->io::Result<SnapshotData>{
        self.collect_artifacts(inner)?;
        let view=inner.db.read_view().map_err(ioerr)?;
        let selected=inner.selected(&view)?;
        let mut manifest=SnapshotManifest{cluster_incarnation:self.cluster.clone(),group_id:self.group.clone(),
            last_applied:selected.applied.0.as_ref().map(log_from_library),
            membership:stored_from_library(&selected.applied.1),
            content:SnapshotContent{records:0,bytes:0,sha256:[0;32],required_features:0}};
        let mut stage=self.artifacts.new_stage(self.limits.max_stream_bytes)?;
        let (_,content)=self.scan(&view,selected.generation,&manifest,inner.apply_limits,stage.writer())?;
        manifest.content=content;
        let raw=manifest.encode(self.limits).map_err(ioerr)?;
        drop(view);
        self.artifacts.seal(stage,raw,self.limits.max_stream_bytes,|file,m|{
            self.validate_artifact(file,m,inner.apply_limits).map(|_|())
        })
    }

    fn selected_snapshot(&self,inner:&Inner)->io::Result<Option<SnapshotOf<MetaConfig,SnapshotData>>>{
        let raw=inner.db.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
        raw.map(|manifest|{
            let parsed=SnapshotManifest::decode(&manifest,self.limits).map_err(ioerr)?;
            let data=self.artifacts.open_selected(manifest,self.limits.max_stream_bytes,|file,m|{
                self.validate_artifact(file,m,inner.apply_limits).map(|_|())
            })?;
            Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta:self.library_meta(&parsed)?,snapshot:data})
        }).transpose()
    }

    fn select_built(&self,inner:&Inner,data:SnapshotData)->io::Result<SnapshotOf<MetaConfig,SnapshotData>>{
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
            if inner.db.commit(batch).map_err(ioerr)?!=CommitOutcome::Applied{return inner.corrupt("snapshot selection concurrently changed")}
        }
        Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta:self.library_meta(&manifest)?,snapshot:data})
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
    fn install(&self,inner:&Inner,expected:&SnapshotMetaOf<MetaConfig>,mut data:SnapshotData)->io::Result<()>{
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
        let incoming=manifest.last_applied.map(log_to_library);
        if let Some(current)=old.applied.0.as_ref(){
            let Some(next)=incoming.as_ref()else{return Err(err("snapshot would regress applied boundary"))};
            if next.index()<current.index()||next<current||(next.index()==current.index()&&next!=current){
                return Err(err("snapshot would regress or conflict with applied boundary"))
            }
        }
        if incoming==old.applied.0 {
            if self.library_meta(&manifest)?.last_membership!=old.applied.1{return Err(err("same applied snapshot membership conflict"))}
            let (_,existing)=self.scan(&view,old.generation,&manifest,inner.apply_limits,io::sink())?;
            if existing!=manifest.content{return Err(err("same applied snapshot state content conflict"))}
            let selected_raw=view.read(Family::HardState,SNAPSHOT_SELECTION_KEY).map_err(ioerr)?;
            if selected_raw.as_deref()==Some(raw.as_slice()){
                drop(view);
                let selected=self.selected_snapshot(inner)?.ok_or_else(||err("exact replay missing selected artifact"))?;
                if selected.snapshot.manifest()!=raw.as_slice()||selected.meta!=*expected{
                    return inner.corrupt("exact snapshot replay disagrees with selected artifact")
                }
                // Original exact durable snapshot installation replay. Never
                // allocate another generation or rewrite state on lost ACK.
                return Ok(())
            }
        }
        drop(view);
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
        let(_,old_content)=self.scan(&view,old.generation,&old_manifest,inner.apply_limits,io::sink())?;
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
        let(_,actual)=self.scan(&view,next,&manifest,inner.apply_limits,io::sink())?;
        if actual!=manifest.content{return inner.corrupt("staged generation differs from canonical content")}
        drop(view);
        // SnapshotData was validated and immutable durable file published by
        // the one local artifact owner; no remote path or alternate authority.
        let mut select=AtomicBatch::new(inner.limits);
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
        if inner.db.commit(select).map_err(ioerr)?!=CommitOutcome::Applied{return inner.corrupt("snapshot selector CAS failed")}
        // Previously active generation remains inaccessible to ordinary
        // reads. Later bounded reader-drain owner performs safe reclamation.
        Ok(())
    }
}

pub struct StateMachine{
    core:ApplyCore,
    snapshots:Arc<SnapshotOwner>,
}
pub struct SnapshotBuilder{
    core:ApplyCore,
    snapshots:Arc<SnapshotOwner>,
    captured:Option<io::Result<SnapshotData>>,
}
impl RaftSnapshotBuilder<MetaConfig> for SnapshotBuilder {
    type SnapshotData=SnapshotData;
    async fn build_snapshot(&mut self)->io::Result<SnapshotOf<MetaConfig,SnapshotData>>{
        let data=self.captured.take().ok_or_else(||err("snapshot builder already consumed"))??;
        let owner=self.snapshots.clone();
        self.core.run(move|inner|owner.select_built(inner,data)).await
    }
}
pub(crate) fn physical_identity(placement:&GroupPlacementIdentity)->io::Result<StorageIdentity>{
    let bytes=placement.encode().map_err(ioerr)?;
    let bound=bytes.len().checked_add(STORAGE_FORMAT.len()).ok_or_else(||err("placement identity size overflow"))?;
    StorageIdentity::new(&bytes,STORAGE_FORMAT,bound).map_err(ioerr)
}
fn require_configuration(batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
    apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits)->io::Result<()>{
    apply.require_physical(batch,entry.membership.max_payload_bytes)?;
    let worker_enabled=entry.supported_features&worker_model::FEATURE_WORKER_REGISTRY!=0;
    if worker_enabled!=(entry.supported_features&FEATURE_WATCH_JOURNAL!=0){return Err(err("worker and mandatory watch feature must activate together"))}
    if entry.supported_features&FEATURE_ARCHIVE==0{return Err(err("current scope state requires archive feature8"))}
    let normal_overhead=if worker_enabled{worker_model::MAX_WORKER_STATIC_PAYLOAD.checked_add(128*1024).ok_or_else(||err("archive worker entry bound overflow"))?}else{128*1024};
    let min_command=meta_protocol::receipt_archive_model::control::MIN_ARCHIVE_COMMAND_BYTES.max(normal_overhead.checked_add(apply.max_receipt_bytes).ok_or_else(||err("archive command receipt bound overflow"))?);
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
        let min_key=state_model::max_state_key_bytes().max(if worker_enabled{worker_model::max_worker_key_bytes()}else{0});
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
        let select_bytes=key.checked_add(max_manifest.max(snapshot.max_value_bytes)).and_then(|v|v.checked_mul(10))
            .ok_or_else(||err("snapshot selector budget overflow"))?;
        let gc_entries=runtime.gc_records.checked_mul(2).and_then(|n|n.checked_add(2)).ok_or_else(||err("GC operation bound overflow"))?;
        let gc_total=runtime.gc_bytes.checked_add(key.checked_add(max_manifest).and_then(|v|v.checked_mul(2)).ok_or_else(||err("GC selector bound overflow"))?).ok_or_else(||err("GC byte bound overflow"))?;
        if !batch.covers(entries,key,snapshot.max_value_bytes,runtime.stage_bytes)
            || !batch.covers(gc_entries,key,max_manifest.max(snapshot.max_value_bytes),gc_total)
            || !batch.covers(10,key,max_manifest.max(snapshot.max_value_bytes),select_bytes){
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
    pub(crate) fn transport_bounds(&self)->(SnapshotLimits,u64){(self.owner.limits,self.max_chunk)}
    pub(crate) fn same_owner(&self,other:&Self)->bool{
        Arc::ptr_eq(&self.owner,&other.owner)&&self.db.same_instance(&other.db)
    }
    async fn allocate(&self,bytes:u64)->io::Result<StagingFile>{
        let db=self.db.clone();let owner=self.owner.clone();
        let permit=self.permits.clone().acquire_owned().await.map_err(ioerr)?;
        tokio::task::spawn_blocking(move||{let _permit=permit;db.check_healthy().map_err(ioerr)?;
            owner.artifacts.collect_abandoned_stages()?;owner.artifacts.new_stage(bytes)}).await.map_err(ioerr)?
    }
    pub(crate) async fn begin(&self,expected:&SnapshotMetaOf<MetaConfig>,manifest:Vec<u8>,bytes:u64,sha:[u8;32])
        ->io::Result<SnapshotReceive>{
        use sha2::Digest;
        let owner=self.owner.clone();
        let decoded=SnapshotManifest::decode(&manifest,owner.limits).map_err(ioerr)?;
        if decoded.cluster_incarnation!=owner.cluster||decoded.group_id!=owner.group||
            decoded.content.bytes!=bytes||owner.library_meta(&decoded)?!=*expected{
            return Err(err("peer snapshot header differs from exact canonical manifest and scope"))
        }
        if bytes>owner.limits.max_stream_bytes{return Err(err("peer snapshot exceeds exact artifact bound"))}
        let stage=match self.allocate(bytes).await{
            Ok(stage)=>stage,
            Err(e) if e.kind()==io::ErrorKind::StorageFull=>{
                // A complete but unselected sealed transfer can be abandoned
                // after network cancellation. Only the original selected-aware
                // state owner may collect immutable artifacts. Do this once
                // under its gate on actual quota pressure, never on every RPC.
                let selected_owner=self.owner.clone();
                self.core.run(move|inner|selected_owner.collect_artifacts(inner)).await?;
                self.allocate(bytes).await?
            },
            Err(e)=>return Err(e),
        };
        Ok(SnapshotReceive{receiver:self.clone(),stage,manifest,bytes,received:0,expected_sha:sha,digest:sha2::Sha256::new()})
    }
}
impl SnapshotReceive{
    pub(crate) async fn chunk(mut self,offset:u64,data:Vec<u8>)->io::Result<Self>{
        use std::io::Write;use sha2::Digest;
        let count=u64::try_from(data.len()).map_err(ioerr)?;
        if count==0||count>self.receiver.max_chunk||offset!=self.received||
            self.received.checked_add(count).is_none_or(|v|v>self.bytes){
            return Err(err("peer snapshot chunk violates exact offset or byte bound"))
        }
        let permit=self.receiver.permits.clone().acquire_owned().await.map_err(ioerr)?;
        tokio::task::spawn_blocking(move||{
            let _permit=permit;self.receiver.db.check_healthy().map_err(ioerr)?;
            self.stage.writer().write_all(&data)?;self.digest.update(&data);self.received+=count;Ok(self)
        }).await.map_err(ioerr)?
    }
    pub(crate) fn receiver(&self)->&SnapshotReceiver{&self.receiver}
    pub(crate) async fn finish(self)->io::Result<SnapshotData>{
        use sha2::Digest;
        if self.received!=self.bytes||<[u8;32]>::from(self.digest.finalize())!=self.expected_sha{
            return Err(err("peer snapshot incomplete or raw artifact digest mismatch"))
        }
        let permit=self.receiver.permits.clone().acquire_owned().await.map_err(ioerr)?;
        tokio::task::spawn_blocking(move||{
            let _permit=permit;let receiver=self.receiver;receiver.db.check_healthy().map_err(ioerr)?;
            let owner=receiver.owner.clone();
            owner.artifacts.seal(self.stage,self.manifest,owner.limits.max_stream_bytes,|file,manifest|{
                // Raw transport digest != canonical domain-separated content
                // digest. Verify both against actual disk bytes in one scan.
                let mut reader=HashRead{reader:file,digest:sha2::Sha256::new()};
                owner.validate_artifact(&mut reader,manifest,receiver.apply)?;
                if <[u8;32]>::from(reader.digest.finalize())!=self.expected_sha{return Err(err("sealed raw snapshot artifact digest mismatch"))}
                Ok(())
            })
        }).await.map_err(ioerr)?
    }
}
/// Retains only a private same-owner startup progress capability across Raft::build.
pub(crate) struct StartupStateReader(ApplyCore);
impl StartupStateReader{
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
}

impl StateMachine{
    pub(crate) async fn snapshot_receiver(&self,max_chunk:u64)->io::Result<SnapshotReceiver>{
        if max_chunk==0||max_chunk>self.snapshots.limits.max_stream_bytes{return Err(err("invalid live snapshot chunk limit"))}
        let (db,apply)=self.core.run(|inner|Ok((inner.db.clone(),inner.apply_limits))).await?;
        Ok(SnapshotReceiver{owner:self.snapshots.clone(),core:self.core.clone(),db,apply,permits:self.core.host_permits(),max_chunk})
    }
    pub(crate) fn startup_reader(&self)->StartupStateReader{StartupStateReader(self.core.clone())}
    pub(crate) async fn arm_live(&self,expected:GroupDb,horizon:crate::live_horizon::LiveHorizon)->io::Result<()>{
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
            inner.live.set(horizon).map_err(|_|err("live Raft state horizon already armed"))
        }).await
    }
    pub async fn claim(db:GroupDb,batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,
        placement:&GroupPlacementIdentity)->io::Result<Self>{
        let identity=physical_identity(placement)?;
        db.require_identity(&identity).map_err(ioerr)?;
        require_configuration(batch,entry,apply,snapshot,runtime)?;
        let snapshots=Arc::new(SnapshotOwner{artifacts:ArtifactStore::open(&db,runtime.artifact_files,runtime.artifact_bytes)?,
            cluster:placement.cluster_incarnation.clone(),group:placement.group_id.clone(),limits:snapshot,runtime});
        let core=ApplyCore::claim(db,batch,entry,apply,snapshot,permits)?;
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
            owner.scan(&view,selected.generation,&active_manifest,inner.apply_limits,io::sink())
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

    /// Only the authorized new-group placement path can create this state.
    /// Existing/malformed groups never enter this function through claim/open.
    pub async fn create_new(directory:&GroupDirectory,placement:&GroupPlacementIdentity,
        batch:meta_storage::BatchLimits,entry:meta_protocol::entry_model::EntryLimits,
        apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,permits:Arc<Semaphore>,
         )->io::Result<(GroupDb,Self)>{
        // create_new is exclusive, fails if directory already exists. It
        // publishes only physical identity first; incomplete provisioning
        // remains fail-closed on normal open, never repaired by fallback.
        require_configuration(batch,entry,apply,snapshot,runtime)?;
        let identity=physical_identity(placement)?;
        let db=GroupDb::create_new(directory,&identity,batch).map_err(ioerr)?;
        let generation=state_model::encode_active_generation(1).map_err(ioerr)?;
        let initial=stored_from_library(&StoredMembershipOf::<MetaConfig>::default()).encode(entry.membership).map_err(ioerr)?;
        let mut provision=AtomicBatch::new(batch);
        for key in [ACTIVE_GENERATION_KEY,GENERATION_HIGH_WATER_KEY,LAST_APPLIED_KEY,APPLIED_MEMBERSHIP_KEY,SNAPSHOT_SELECTION_KEY]{
            provision.compare(Family::HardState,key,None).map_err(ioerr)?;
        }
        provision.put(Family::HardState,ACTIVE_GENERATION_KEY,&generation).map_err(ioerr)?;
        provision.put(Family::HardState,GENERATION_HIGH_WATER_KEY,&generation).map_err(ioerr)?;
        provision.put(Family::HardState,APPLIED_MEMBERSHIP_KEY,&initial).map_err(ioerr)?;
        if db.commit(provision).map_err(ioerr)?!=CommitOutcome::Applied{
            db.quarantine();return Err(err("new group bootstrap metadata unexpectedly exists"))
        }
        let sm=Self::claim(db.clone(),batch,entry,apply,snapshot,runtime,permits,placement).await?;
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
            Ok(SnapshotOf::<MetaConfig,SnapshotData>{meta,snapshot:data})
        }).await
    }
    #[cfg(test)]
    pub(crate) async fn qualification_records(&self)->io::Result<Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|{
            if owner.limits.max_stream_bytes>16*1024*1024{return Err(err("fixture snapshot byte bound"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            let selected=inner.selected(&view)?;
            let mut manifest=SnapshotManifest{cluster_incarnation:owner.cluster.clone(),group_id:owner.group.clone(),
                last_applied:selected.applied.0.as_ref().map(log_from_library),
                membership:stored_from_library(&selected.applied.1),
                content:SnapshotContent{records:0,bytes:0,sha256:[0;32],required_features:0}};
            let(bytes,content)=owner.scan(&view,selected.generation,&manifest,inner.apply_limits,Vec::new())?;
            manifest.content=content;
            let mut records=Vec::new();
            read_snapshot(bytes.as_slice(),&manifest,&owner.cluster,&owner.group,owner.limits,
                |f,k,v|owner.typed(&manifest,f,k,v,inner.apply_limits).map(|r|r.required_features),
                |f,k,v|{records.push((f,k.to_vec(),v.to_vec()));Ok(())})?;
            Ok(records)
        }).await
    }
    async fn builder(&self)->SnapshotBuilder{
        let owner=self.snapshots.clone();
        let captured=self.core.run(move|inner|owner.capture(inner)).await;
        SnapshotBuilder{core:self.core.clone(),snapshots:self.snapshots.clone(),captured:Some(captured)}
    }
}
impl RaftStateMachine<MetaConfig> for StateMachine{
    type SnapshotData=SnapshotData;
    type SnapshotBuilder=SnapshotBuilder;
    async fn applied_state(&mut self)->io::Result<(Option<LogIdOf<MetaConfig>>,StoredMembershipOf<MetaConfig>)>{
        self.core.applied_state().await
    }
    async fn apply<Strm>(&mut self,entries:Strm)->io::Result<()>
    where Strm:Stream<Item=Result<EntryResponder<MetaConfig>,io::Error>>+Unpin+OptionalSend{
        self.core.apply(entries).await
    }
    async fn try_create_snapshot_builder(&mut self,_force:bool)->Option<Self::SnapshotBuilder>{Some(self.builder().await)}
    async fn get_snapshot_builder(&mut self)->Self::SnapshotBuilder{self.builder().await}
    async fn install_snapshot(&mut self,meta:&SnapshotMetaOf<MetaConfig>,data:Self::SnapshotData)->io::Result<()>{
        let owner=self.snapshots.clone();let meta=meta.clone();
        self.core.run(move|inner|owner.install(inner,&meta,data)).await
    }
    async fn get_current_snapshot(&mut self)->io::Result<Option<SnapshotOf<MetaConfig,Self::SnapshotData>>>{
        let owner=self.snapshots.clone();
        self.core.run(move|inner|owner.selected_snapshot(inner)).await
    }
}

#[cfg(test)]
impl StateMachine{
    pub(super) fn read_qualification_core(&self)->ApplyCore{self.core.clone()}
}
