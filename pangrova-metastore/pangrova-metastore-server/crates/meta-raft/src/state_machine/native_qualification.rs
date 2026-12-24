//! Actual native GroupDb + concrete RaftStateMachine directed tests.
//! Fixture data is created only as a canonical snapshot and installed through
//! the real generation selector. Test-only corruption is explicit and local.
use crate::codec::MetaConfig;
use std::{fs,path::PathBuf,sync::{Arc,atomic::{AtomicU64,Ordering}}};
use meta_storage::{AtomicBatch,BatchLimits,Family,GroupDb,GroupDirectory};
use meta_protocol::{
    command_model::{AnchorReceipt,InstantValue,MetaScopeRoute,RenewOwnedIntent,RenewOwnedCommand,TypedCommand,FEATURE_RENEW_OWNED},
    entry_model::EntryLimits,
    snapshot_model::{SnapshotFamily,SnapshotLimits},
    state_model::{self,AnchorState,GroupPlacementIdentity,OwnerIndex,ReceiptBudget,ACTIVE_GENERATION_KEY,GENERATION_HIGH_WATER_KEY},
    storage_model::MembershipLimits,
};
use openraft::{entry::EntryPayload,storage::RaftStateMachine,type_config::alias::{EntryOf,LogIdOf,StoredMembershipOf},
    impls::leader_id_adv::LeaderId};
use tokio::sync::Semaphore;
use super::{StateMachine,SnapshotRuntimeLimits,ApplyLimits,physical_identity};

static ID:AtomicU64=AtomicU64::new(1);
struct Fixture {
    root:PathBuf,
    dir:GroupDirectory,
    placement:GroupPlacementIdentity,
    batch:BatchLimits,
    entry:EntryLimits,
    apply:ApplyLimits,
    snapshot:SnapshotLimits,
    runtime:SnapshotRuntimeLimits,
}
impl Fixture{
    fn new()->Self{
        let path=std::env::temp_dir().join(format!("meta-native-state-test-{}-{}",std::process::id(),ID.fetch_add(1,Ordering::Relaxed)));
        let mut dir=fs::DirBuilder::new();
        #[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;dir.mode(0o700);}
        dir.create(&path).unwrap();let root=fs::canonicalize(path).unwrap();
        let dir=GroupDirectory::new(&root,std::ffi::OsStr::new("db")).unwrap();
        let membership=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
        Self{root,dir,placement:GroupPlacementIdentity{cluster_incarnation:b"actual-native-test".to_vec(),group_id:b"control-group".to_vec(),node_id:1,storage_generation:1},
            batch:BatchLimits::new(256,2048,3*1024*1024,8*1024*1024).unwrap(),
            entry:EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership,supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|meta_protocol::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT},
            apply:ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:128*1024},
            snapshot:SnapshotLimits{membership,supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|meta_protocol::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT,max_manifest_bytes:8192,max_records:64,
                max_stream_bytes:1024*1024,max_key_bytes:2039,max_value_bytes:131072},
            runtime:SnapshotRuntimeLimits{stage_records:16,stage_bytes:128*1024,artifact_files:16,artifact_bytes:8*1024*1024,
                max_inactive_records:128,max_inactive_bytes:2*1024*1024,gc_records:16,gc_bytes:128*1024,
                uniqueness_records:128,uniqueness_bytes:1024*1024},
        }
    }
    fn require_root_fixture_capacity(&mut self){
        // The root feature admits the original canonical backup attempt
        // in State. Derive actual fixture bounds from that model, never
        // weaken StateMachine::require_configuration.
        let value=meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes().unwrap()
            .max(meta_protocol::state_model::max_state_value_bytes().unwrap())
            .max(meta_protocol::storage_model::max_encoded_envelope_bytes(self.apply.max_receipt_bytes).unwrap());
        let key=meta_protocol::state_model::max_state_key_bytes();
        let record=key.checked_add(value).unwrap();let mutation=record.checked_add(key).unwrap();
        self.snapshot.max_value_bytes=self.snapshot.max_value_bytes.max(value);
        self.apply.scan_bytes=self.apply.scan_bytes.max(record);
        self.runtime.stage_bytes=self.runtime.stage_bytes.max(mutation);
        self.runtime.gc_bytes=self.runtime.gc_bytes.max(mutation);
        let configured_key=self.snapshot.max_key_bytes.checked_add(9).unwrap();
        let total=configured_key.checked_add(self.snapshot.max_value_bytes).unwrap().checked_mul(16).unwrap().max(8*1024*1024);
        self.batch=BatchLimits::new(512,configured_key.max(4096),self.snapshot.max_value_bytes.max(3*1024*1024),total).unwrap();
    }
    async fn create(&self)->(GroupDb,StateMachine){
        StateMachine::create_new(&self.dir,&self.placement,self.batch,self.entry,self.apply,self.snapshot,self.runtime,
            Arc::new(Semaphore::new(2))).await.unwrap()
    }
    async fn reopen(&self)->(GroupDb,std::io::Result<StateMachine>){
        let db=GroupDb::open_existing(&self.dir,&physical_identity(&self.placement).unwrap(),self.batch).unwrap();
        let result=StateMachine::claim(db.clone(),self.batch,self.entry,self.apply,self.snapshot,self.runtime,
            Arc::new(Semaphore::new(2)),&self.placement).await;
        (db,result)
    }
    fn id(index:u64)->LogIdOf<MetaConfig>{openraft::LogId::new(LeaderId{term:1,node_id:1},index)}
    fn records(&self,revision:u64,duplicate_parent:bool)->Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>{
        let scope=b"original-owner-scope";let generation=1;
        let instant=|epoch_second|InstantValue{epoch_second,nano:0};
        let route=MetaScopeRoute{cluster_incarnation:self.placement.cluster_incarnation.clone(),group_id:self.placement.group_id.clone(),
            scope_id:scope.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
        let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
        let mut records=vec![
            (SnapshotFamily::State,state_model::route_key(generation,scope).unwrap(),state_model::encode_route(&route,1,revision).unwrap()),
            (SnapshotFamily::State,state_model::clock_key(generation,scope).unwrap(),state_model::encode_clock(instant(2),revision).unwrap()),
            (SnapshotFamily::State,state_model::receipt_budget_key(generation,scope).unwrap(),
                budget.encode(revision).unwrap())];
        records.extend(super::archive_fixture::records(&route,instant(2),&budget,revision));
        let mut ids=vec![("parent",None),("child-a",Some(("parent".to_owned(),5)))];
        if duplicate_parent{ids.push(("child-b",Some(("parent".to_owned(),5))));}
        for(id,parent)in ids{
            let anchor=AnchorState{anchor:AnchorReceipt{execution_id:id.into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),
                fencing_token:6,acquired_at:instant(1),expires_at:instant(100)},version:1,recovery_drain_state:0,
                coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:parent};
            records.push((SnapshotFamily::State,state_model::anchor_key(generation,scope,id).unwrap(),anchor.encode(revision).unwrap()));
            records.push((SnapshotFamily::Auxiliary,state_model::owner_index_key(generation,scope,"owner","inc",id).unwrap(),
                OwnerIndex{token:6,version:1}.encode(revision).unwrap()));
        }
        records.sort_by(|a,b|(a.0,a.1.as_slice()).cmp(&(b.0,b.1.as_slice())));
        for(_,k,_)in &mut records{*k=state_model::split_generation_key(k).unwrap().1.to_vec()}
        records
    }
    async fn install(&self,sm:&mut StateMachine,revision:u64,duplicate:bool)->std::io::Result<()>{
        let snap=sm.fixture_snapshot(Some(Self::id(revision)),StoredMembershipOf::<MetaConfig>::default(),self.records(revision,duplicate)).await?;
        sm.install_snapshot(&snap.meta,snap.snapshot).await
    }
}
impl Drop for Fixture{
    fn drop(&mut self){
        // Exact fresh test root only, actual DB/handle locals drop first.
        fs::remove_dir_all(&self.root).unwrap();
    }
}

#[tokio::test]
async fn original_quality_parent_unique_rejects_invalid_snapshot_before_selector(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    f.install(&mut sm,0,false).await.unwrap();
    let before=sm.qualification_records().await.unwrap();
    let selector=db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap();
    let result=f.install(&mut sm,1,true).await;
    assert!(result.is_err());
    assert_eq!(db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap(),selector);
    assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::id(0)));
    assert_eq!(sm.qualification_records().await.unwrap(),before);
    assert_eq!(sm.get_current_snapshot().await.unwrap().unwrap().meta.last_log_id,Some(Fixture::id(0)));
    drop(sm);drop(db);
}

#[tokio::test]
async fn reopen_missing_reverse_owner_index_refuses_before_serving(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    f.install(&mut sm,0,false).await.unwrap();
    let raw=db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap();
    let generation=state_model::decode_active_generation(&raw).unwrap();
    let key=state_model::owner_index_key(generation,b"original-owner-scope","owner","inc","parent").unwrap();
    let mut damage=AtomicBatch::new(f.batch);
    damage.delete(Family::Auxiliary,&key).unwrap();
    db.commit(damage).unwrap(); // explicit test-only simulated inconsistent durable state
    drop(sm);drop(db);
    let(db,result)=f.reopen().await;
    assert!(result.is_err());
    assert!(db.check_healthy().is_err()); // active closure violation quarantines exact handle
    drop(db);
}

#[tokio::test]
async fn actual_stream_gap_never_skips_committed_effect(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    let e=EntryOf::<MetaConfig>{log_id:Fixture::id(0),payload:EntryPayload::Blank};
    sm.apply(futures_util::stream::iter([Ok((e,None))])).await.unwrap();
    let e=EntryOf::<MetaConfig>{log_id:Fixture::id(2),payload:EntryPayload::Blank};
    assert!(sm.apply(futures_util::stream::iter([Ok((e,None))])).await.is_err());
    assert!(db.check_healthy().is_err());
    drop(sm);drop(db);
    let(db,reopened)=f.reopen().await;
    let mut sm=reopened.unwrap();
    assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::id(0)));
    drop(sm);drop(db);
}

#[tokio::test]
async fn retired_generation_waits_for_actual_old_pinned_view(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    f.install(&mut sm,0,false).await.unwrap();
    let old=db.read_view().unwrap();
    let raw=old.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap();
    let generation=state_model::decode_active_generation(&raw).unwrap();
    let key=state_model::anchor_key(generation,b"original-owner-scope","parent").unwrap();
    assert!(old.read(Family::State,&key).unwrap().is_some());
    f.install(&mut sm,1,false).await.unwrap();
    assert_eq!(sm.collect_retired().await.unwrap(),0);
    assert!(old.read(Family::State,&key).unwrap().is_some());
    drop(old);
    assert!(sm.collect_retired().await.unwrap()>0);
    assert!(db.read(Family::State,&key).unwrap().is_none());
    assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::id(1)));
    drop(sm);drop(db);
}

#[tokio::test]
async fn exact_snapshot_install_replay_does_not_allocate_next_generation(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    f.install(&mut sm,0,false).await.unwrap();
    let selector=db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap();
    let high=db.read(Family::HardState,GENERATION_HIGH_WATER_KEY).unwrap();
    let before=sm.qualification_records().await.unwrap();
    f.install(&mut sm,0,false).await.unwrap();
    assert_eq!(db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap(),selector);
    assert_eq!(db.read(Family::HardState,GENERATION_HIGH_WATER_KEY).unwrap(),high);
    assert_eq!(sm.qualification_records().await.unwrap(),before);
    drop(sm);drop(db);
}

#[tokio::test]
async fn mismatched_scope_receipt_occupancy_refuses_snapshot_without_selector_change(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    f.install(&mut sm,0,false).await.unwrap();
    let selector=db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap();
    let before=sm.qualification_records().await.unwrap();
    let relative=state_model::receipt_budget_key(1,b"original-owner-scope").unwrap()[9..].to_vec();
    let mut bad=f.records(1,false);
    let record=bad.iter_mut().find(|(family,key,_)|*family==SnapshotFamily::State&&key==&relative).unwrap();
    let (_,mut budget)=ReceiptBudget::decode(&record.2).unwrap();
    budget.used_count=1;budget.used_bytes=100;record.2=budget.encode(1).unwrap();
    let snap=sm.fixture_snapshot(Some(Fixture::id(1)),StoredMembershipOf::<MetaConfig>::default(),bad).await.unwrap();
    assert!(sm.install_snapshot(&snap.meta,snap.snapshot).await.is_err());
    assert_eq!(db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap(),selector);
    assert_eq!(sm.qualification_records().await.unwrap(),before);
    drop(sm);drop(db);
}

#[tokio::test]
async fn unobserved_committed_receipt_reopens_and_exact_replay_does_not_extend(){
    let f=Fixture::new();let(db,mut sm)=f.create().await;
    f.install(&mut sm,0,false).await.unwrap();
    let instant=|epoch_second|InstantValue{epoch_second,nano:0};
    let route=MetaScopeRoute{cluster_incarnation:f.placement.cluster_incarnation.clone(),group_id:f.placement.group_id.clone(),
        scope_id:b"original-owner-scope".to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
    let intent=RenewOwnedIntent{scope_id:route.scope_id.clone(),operation_id:b"renew-op".to_vec(),
        owner_id:"owner".into(),owner_incarnation:"inc".into(),lease_millis:30_000,absolute_deadline:instant(90)};
    let archive_evidence=Some(super::archive_fixture::evidence(&route,instant(2),&ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0}));
    let cmd=RenewOwnedCommand{archive_evidence,route,intent_sha256:intent.digest().unwrap(),intent,observed_at:instant(10),activation_version:1};
    let first=EntryOf::<MetaConfig>{log_id:Fixture::id(1),payload:EntryPayload::Normal(TypedCommand::RenewOwned(cmd.clone()))};
    // Genuine follower-style apply without a waiting client; this test does
    // not claim an actual network ACK was lost.
    sm.apply(futures_util::stream::iter([Ok((first,None))])).await.unwrap();
    let committed=sm.qualification_records().await.unwrap();
    let budget_key=state_model::receipt_budget_key(1,b"original-owner-scope").unwrap()[9..].to_vec();
    let(_,budget)=ReceiptBudget::decode(&committed.iter().find(|(family,key,_)|*family==SnapshotFamily::State&&key==&budget_key).unwrap().2).unwrap();
    assert_eq!(budget.used_count,1);
    let receipt_key=state_model::receipt_key(1,b"original-owner-scope",b"renew-op").unwrap()[9..].to_vec();
    let raw=&committed.iter().find(|(family,key,_)|*family==SnapshotFamily::Auxiliary&&key==&receipt_key).unwrap().2;
    let receipt=state_model::decode_receipt(raw,budget.max_receipt_payload as usize,budget.max_roster_anchors as usize).unwrap();
    assert_eq!(receipt.absolute_deadline,instant(90));
    assert_eq!(budget.used_bytes,u64::try_from(receipt_key.len()+9+raw.len()).unwrap());
    drop(sm);drop(db);
    let(db,reopened)=f.reopen().await;let mut sm=reopened.unwrap();
    assert_eq!(sm.qualification_records().await.unwrap(),committed);
    let replay=EntryOf::<MetaConfig>{log_id:Fixture::id(2),payload:EntryPayload::Normal(TypedCommand::RenewOwned(cmd))};
    sm.apply(futures_util::stream::iter([Ok((replay,None))])).await.unwrap();
    assert_eq!(sm.qualification_records().await.unwrap(),committed);
    assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::id(2)));
    drop(sm);drop(db);
}

#[tokio::test]
async fn actual_archive_higher_fence_rebind_holds_unknown_until_exact_ack(){
    use meta_protocol::{immutable_root_ref::{ImmutableObjectTarget,ImmutableObjectRef},receipt_archive_model::{ArchiveRoot,control::{ArchiveAction,ArchiveControlCommand,ArchiveControlOutcome},safety::FixedRetentionEvidence,retention::{ArchiveRetentionPolicy,ArchiveAdmissionEvidence},transfer::{ArchiveActor,ArchiveAuthority,ArchiveTransferState,SlotKind}}};
    use sha2::{Digest,Sha256};
    use super::snapshot_admin_qualification as admin;
    let mut f=Fixture::new();f.entry.supported_features|=meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY;f.snapshot.supported_features=f.entry.supported_features;
    f.snapshot.max_records=256;f.snapshot.max_stream_bytes=4*1024*1024;f.runtime.max_inactive_records=512;f.runtime.max_inactive_bytes=8*1024*1024;f.runtime.uniqueness_records=512;f.runtime.uniqueness_bytes=4*1024*1024;f.runtime.artifact_bytes=16*1024*1024;f.require_root_fixture_capacity();
    let(db,mut sm)=f.create().await;
    let scope=b"original-owner-scope";
    let t=|epoch_second|InstantValue{epoch_second,nano:0};let route=MetaScopeRoute{cluster_incarnation:f.placement.cluster_incarnation.clone(),group_id:f.placement.group_id.clone(),scope_id:scope.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
    let actor=ArchiveActor{execution_id:"parent".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fencing_token:6};
    let seed=admin::seed(f.records(2,false),&[f.placement.clone()],route.clone(),actor.clone(),2,t(2),t(100)).unwrap();
    let snapshot=sm.fixture_snapshot(Some(Fixture::id(2)),seed.membership,seed.records).await.unwrap();sm.install_snapshot(&snapshot.meta,snapshot.snapshot).await.unwrap();
    let(_,last)=admin::issue(&sm,&seed.routes,&f.placement,3,t(3),t(90),40).await;assert_eq!(last,6);
    let role=admin::role_from_records(&sm.qualification_records().await.unwrap(),scope);
    let actor=ArchiveAuthority{actor,credential_sha256:[7;32],scoped_role_sha256:Sha256::digest(role.encode().unwrap()).into()};
    let g=state_model::decode_active_generation(&db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
    let old_budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
    let evidence=super::archive_fixture::evidence(&route,t(2),&old_budget);
    let renew=|op:&[u8],observed,deadline,evidence:Option<ArchiveAdmissionEvidence>|{let intent=RenewOwnedIntent{scope_id:scope.to_vec(),operation_id:op.to_vec(),owner_id:"owner".into(),owner_incarnation:"inc".into(),lease_millis:300_000,absolute_deadline:t(deadline)};TypedCommand::RenewOwned(RenewOwnedCommand{route:route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:t(observed),activation_version:1,archive_evidence:evidence})};
    let apply=|sm:&StateMachine,index,cmd|{let core=sm.current_read_core();async move{core.qualification_apply_one(EntryOf::<MetaConfig>{log_id:Fixture::id(index),payload:EntryPayload::Normal(cmd)}).await.unwrap()}};
    let original=apply(&sm,7,renew(b"old",10,20,Some(evidence.clone()))).await;assert!(matches!(&original,meta_protocol::command_model::TypedResponse::RenewOwned{..}));
    let unknown=apply(&sm,8,renew(b"never",11,50,None)).await;assert!(matches!(unknown,meta_protocol::command_model::TypedResponse::ArchiveUnavailable{..}));
    let hot_key=state_model::receipt_key(g,scope,b"old").unwrap();let budget_key=state_model::receipt_budget_key(g,scope).unwrap();let root_key=state_model::archive_root_key(g,scope).unwrap();let policy_key=state_model::archive_retention_key(g,scope).unwrap();
    let raw=db.read(Family::Auxiliary,&hot_key).unwrap().unwrap();
    // Explicit current normal mutation advances the actual committed clock;
    // a live actor or elapsed clock alone still cannot advance retention.
    let later=apply(&sm,9,renew(b"later",30,80,Some(evidence.clone()))).await;assert!(matches!(later,meta_protocol::command_model::TypedResponse::RenewOwned{..}));
    let (_,budget)=ReceiptBudget::decode(&db.read(Family::State,&budget_key).unwrap().unwrap()).unwrap();assert_eq!(budget.used_count,2);
    let control=| action,observed|{let p=db.read(Family::State,&policy_key).unwrap().unwrap();let(_,policy)=ArchiveRetentionPolicy::decode(&p).unwrap();let lim=policy.limits(&budget).unwrap();let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),lim).unwrap();TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,t(observed),root.commitment(lim).unwrap(),Sha256::digest(&p).into(),&actor,&action,lim).unwrap())};
    let updated=|v|assert!(matches!(v,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Updated{..},..}));
    // Actual current trusted fixture time advances an idle scope before the
    // hot-window cutoff, no additional normal operation or receipt required.
    let denied=apply(&sm,10,control(ArchiveAction::AdvanceWatermark,30)).await;
    assert!(matches!(denied,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));
    // Genuine controlled snapshot installation fixture of externally verified
    // backup/hold/drain proof; no public setter or production claim. Original
    // provider SDK compliance is tested separately, here exact synthetic refs.

    // Actual same state-machine canonical selected backup stream and full
    // typed manifest validation; physical provider version/retention facts
    // remain explicitly synthetic here, actual SDK tests separate.
    use std::io::Read;use openraft::RaftSnapshotBuilder;
    // Release the real consumed builder and captured snapshot owner before
    // the later deliberate independent RocksDB reopen.
    let (manifest_bytes,content_bytes)={
        let mut builder=sm.get_snapshot_builder().await;
        let mut backup=builder.build_snapshot().await.unwrap();
        let manifest=backup.snapshot.manifest().to_vec();
        let mut content=Vec::new();
        backup.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();
        (manifest,content)
    };
    let backup_ref=|key:&str,bytes:&[u8]|ImmutableObjectRef{provider:meta_protocol::immutable_root_ref::ObjectProvider::S3,scope_sha256:[9;32],object_key:key.into(),version_id:"exact-backup-fixture".into(),size_bytes:bytes.len() as i64,content_sha256:Sha256::digest(bytes).into()};
    let manifest_ref=backup_ref("fixture/backup-manifest",&manifest_bytes);let content_ref=backup_ref("fixture/backup-content",&content_bytes);
    let manifest_retention=FixedRetentionEvidence::from_provider_observation(&manifest_ref,t(30),t(200),t(300),i64::MAX as u64).unwrap();
    let content_retention=FixedRetentionEvidence::from_provider_observation(&content_ref,t(30),t(200),t(300),i64::MAX as u64).unwrap();
    let backup=meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage::verify(&manifest_bytes,&route.cluster_incarnation,&route.group_id,manifest_ref,manifest_retention,&manifest_bytes,content_ref,content_retention,content_bytes.as_slice(),t(200),t(30),f.snapshot,32768,8).unwrap();
    updated(apply(&sm,11,control(ArchiveAction::IssueSafetyBarrier{backup},30)).await);
    let transfer_key=state_model::archive_transfer_key(g,scope).unwrap();
    updated(apply(&sm,12,control(ArchiveAction::AdvanceWatermark,30)).await);
    let (_,policy)=ArchiveRetentionPolicy::decode(&db.read(Family::State,&policy_key).unwrap().unwrap()).unwrap();assert_eq!(policy.safe_before,t(29));assert_eq!(policy.safe_through_revision,10);let limits=policy.limits(&budget).unwrap();
    let (_,transfer)=ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),limits.max_object_bytes).unwrap();
    let expected_target=|state:&ArchiveTransferState,kind:SlotKind,bytes:&[u8]|ImmutableObjectTarget{provider:state.namespace.provider,scope_sha256:state.namespace.scope_sha256,object_key:state.next_key(kind).unwrap(),size_bytes:bytes.len() as i64,content_sha256:Sha256::digest(bytes).into()};
    let object=|target:&ImmutableObjectTarget,version:&str|ImmutableObjectRef{provider:target.provider,scope_sha256:target.scope_sha256,object_key:target.object_key.clone(),version_id:version.into(),size_bytes:target.size_bytes,content_sha256:target.content_sha256};
    let chunk_target=expected_target(&transfer,SlotKind::Receipt,&raw);let chunk=object(&chunk_target,"original-chunk-fixture-version");
    updated(apply(&sm,13,control(ArchiveAction::Begin{operation_id:b"old".to_vec(),target:chunk_target},30)).await);
    updated(apply(&sm,14,control(ArchiveAction::Start{sequence:1,kind:SlotKind::Receipt},30)).await);
    let unknown_start=apply(&sm,15,control(ArchiveAction::Start{sequence:1,kind:SlotKind::Receipt},30)).await;assert!(matches!(unknown_start,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));
    assert_eq!(db.read(Family::Auxiliary,&hot_key).unwrap(),Some(raw.clone()));
    // The acquisition/replacement transition itself is not yet implemented
    // in Meta: provision only its exact canonical resulting anchor/index in a
    // controlled test snapshot. All later recovery transitions are real typed
    // ApplyCore commands. No raw store mutation or product acquisition claim.
    use meta_protocol::snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,AdminOutcome,INSTALL,RETENTION};
    use meta_protocol::command_model::TypedResponse;
    use meta_protocol::receipt_archive_model::safety::ArchiveSafetyBarrier;
    use meta_protocol::receipt_archive_model::transfer::SlotPhase;
    let mut records=sm.qualification_records().await.unwrap();
    let akey=state_model::anchor_key(1,scope,"parent").unwrap();let ikey=state_model::owner_index_key(1,scope,"owner","inc","parent").unwrap();
    let row=records.iter_mut().find(|(family,key,_)|*family==SnapshotFamily::State&&key.as_slice()==&akey[9..]).unwrap();
    let(_,mut claimed)=AnchorState::decode(&row.2).unwrap();claimed.anchor.fencing_token=7;claimed.version+=1;row.2=claimed.encode(16).unwrap();
    let row=records.iter_mut().find(|(family,key,_)|*family==SnapshotFamily::Auxiliary&&key.as_slice()==&ikey[9..]).unwrap();row.2=OwnerIndex{token:7,version:claimed.version}.encode(16).unwrap();
    let membership=sm.applied_state().await.unwrap().1;
    let controlled=sm.fixture_snapshot(Some(Fixture::id(16)),membership,records).await.unwrap();sm.install_snapshot(&controlled.meta,controlled.snapshot).await.unwrap();
    let g=state_model::decode_active_generation(&db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
    let hot_key=state_model::receipt_key(g,scope,b"old").unwrap();let root_key=state_model::archive_root_key(g,scope).unwrap();let policy_key=state_model::archive_retention_key(g,scope).unwrap();let transfer_key=state_model::archive_transfer_key(g,scope).unwrap();let barrier_key=state_model::archive_safety_key(g,scope).unwrap();
    let mut holder=actor.actor.clone();holder.fencing_token=7;
    let role=ScopedAdminRoleCommand::new(RoleIntent{route:route.clone(),issuer_credential:[7;32],expected_role:Some(actor.scoped_role_sha256),deadline:t(80),action:RoleAction::Issue{actor:holder.clone(),capabilities:INSTALL|RETENTION,expires_at:t(90)}},t(31),1).unwrap();
    let role_sha=match apply(&sm,17,TypedCommand::SnapshotArchiveAdminRole(role)).await{TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=>record_sha256,r=>panic!("current replacement role not issued: {r:?}")};
    let holder=ArchiveAuthority{actor:holder,credential_sha256:[7;32],scoped_role_sha256:role_sha};
    let control=|authority:&ArchiveAuthority,action,observed|{let p=db.read(Family::State,&policy_key).unwrap().unwrap();let(_,policy)=ArchiveRetentionPolicy::decode(&p).unwrap();let lim=policy.limits(&budget).unwrap();let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),lim).unwrap();TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,t(observed),root.commitment(lim).unwrap(),Sha256::digest(&p).into(),authority,&action,lim).unwrap())};
    updated(apply(&sm,18,control(&holder,ArchiveAction::ClaimRecovery{sequence:1},31)).await);
    let before=db.read(Family::State,&transfer_key).unwrap().unwrap();let barrier=db.read(Family::State,&barrier_key).unwrap().unwrap();
    // Construct backup from the actual selected state machine artifact and
    // full exact synthetic version receipts; provider SDK qualification separate.
    async fn backup_for(sm:&mut StateMachine,route:&MetaScopeRoute,limits:meta_protocol::snapshot_model::SnapshotLimits)->meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage{
      let t=|epoch_second|InstantValue{epoch_second,nano:0};let mut builder=sm.get_snapshot_builder().await;let mut backup=builder.build_snapshot().await.unwrap();
      let manifest=backup.snapshot.manifest().to_vec();let mut content=Vec::new();backup.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();
      let object=|key:&str,bytes:&[u8]|ImmutableObjectRef{provider:meta_protocol::immutable_root_ref::ObjectProvider::S3,scope_sha256:[9;32],object_key:key.into(),version_id:"exact-recovery-backup".into(),size_bytes:bytes.len() as i64,content_sha256:Sha256::digest(bytes).into()};
      let mr=object("fixture/recovery-manifest",&manifest);let cr=object("fixture/recovery-content",&content);
      let retain=|o:&ImmutableObjectRef|FixedRetentionEvidence::from_provider_observation(o,t(31),t(200),t(300),i64::MAX as u64).unwrap();
      let mt=retain(&mr);let ct=retain(&cr);meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage::verify(&manifest,&route.cluster_incarnation,&route.group_id,mr,mt,&manifest,cr,ct,content.as_slice(),t(200),t(31),limits,32768,8).unwrap()
    }
    let blocked=ArchiveAction::RebindRecoveryBarrier{sequence:1,prior_barrier_sha256:Sha256::digest(&barrier).into(),backup:backup_for(&mut sm,&route,f.snapshot).await,receipt:None,index:None};
    assert!(matches!(apply(&sm,19,control(&holder,blocked,31)).await,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));
    assert_eq!(db.read(Family::State,&transfer_key).unwrap(),Some(before.clone()));assert_eq!(db.read(Family::State,&barrier_key).unwrap(),Some(barrier.clone()));
    let mut foreign=actor.clone();foreign.credential_sha256=[8;32];let ack=||ArchiveAction::Acknowledge{sequence:1,kind:SlotKind::Receipt,original:chunk.clone()};
    assert!(matches!(apply(&sm,20,control(&foreign,ack(),31)).await,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));
    updated(apply(&sm,21,control(&actor,ack(),31)).await);
    let next=ArchiveAction::RebindRecoveryBarrier{sequence:1,prior_barrier_sha256:Sha256::digest(&barrier).into(),backup:backup_for(&mut sm,&route,f.snapshot).await,receipt:None,index:None};
    updated(apply(&sm,22,control(&holder,next,31)).await);
    let transfer_raw=db.read(Family::State,&transfer_key).unwrap().unwrap();let(_,selected)=ArchiveTransferState::decode(&transfer_raw,limits.max_object_bytes).unwrap();
    assert!(matches!(&selected.active.receipt().unwrap().receipt.phase,SlotPhase::Acknowledged(starter,o) if starter==&actor&&o==&chunk));
    let(_,new)=ArchiveSafetyBarrier::decode(&db.read(Family::State,&barrier_key).unwrap().unwrap(),limits.max_object_bytes).unwrap();let verified=new.verified.unwrap();assert_eq!(verified.actor,holder);let proof=verified.recovery.unwrap();assert_eq!(proof.sequence,1);assert_eq!(proof.prior_actor,actor);assert_eq!(proof.rebound_transfer_sha256,<Sha256 as Digest>::digest(&transfer_raw).as_slice());
    assert_eq!(db.read(Family::Auxiliary,&hot_key).unwrap(),Some(raw.clone()));
    let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),limits).unwrap();assert_eq!(root.count,0);
    updated(apply(&sm,23,control(&holder,ArchiveAction::Confirm{sequence:1,kind:SlotKind::Receipt,original:chunk.clone(),observed_sha256:Sha256::digest(&raw).into(),retention:FixedRetentionEvidence::from_provider_observation(&chunk,t(31),t(200),t(300),limits.max_object_bytes).unwrap()},31)).await);
    let records=sm.qualification_records().await.unwrap();drop(sm);drop(db);let(db,reopened)=f.reopen().await;assert_eq!(reopened.unwrap().qualification_records().await.unwrap(),records);drop(db);
}

#[tokio::test]
async fn actual_archive_control_root_cas_and_hot_miss_fail_closed(){
    use meta_protocol::{immutable_root_ref::{ImmutableObjectTarget,ImmutableObjectRef},receipt_archive_model::{ArchiveRoot,ArchiveLeaf,ReceiptKind,control::{ArchiveAction,ArchiveControlCommand,ArchiveControlOutcome},safety::FixedRetentionEvidence,retention::{ArchiveRetentionPolicy,ArchiveAdmissionProof,ArchiveAdmissionEvidence},transfer::{ArchiveActor,ArchiveAuthority,ArchiveTransferState,SlotKind},index_pages::{read_path,prepare_page}},storage_model::CodecError};
    use sha2::{Digest,Sha256};
    use meta_protocol::immutable_index_pages::{OriginalIndexReader,PathReadLimits,MAX_PAGE_BYTES};
    struct Empty;impl OriginalIndexReader for Empty{fn read_original(&mut self,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{panic!("explicit empty selected archive has no physical index")}}
    struct Page(ImmutableObjectRef,Vec<u8>);impl OriginalIndexReader for Page{fn read_original(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{if &self.0!=o{return Err(CodecError::Inconsistent)}Ok(self.1.clone())}}
    use super::snapshot_admin_qualification as admin;
    let mut f=Fixture::new();f.entry.supported_features|=meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY;f.snapshot.supported_features=f.entry.supported_features;
    f.snapshot.max_records=256;f.snapshot.max_stream_bytes=4*1024*1024;f.runtime.max_inactive_records=512;f.runtime.max_inactive_bytes=8*1024*1024;f.runtime.uniqueness_records=512;f.runtime.uniqueness_bytes=4*1024*1024;f.runtime.artifact_bytes=16*1024*1024;f.require_root_fixture_capacity();
    let(db,mut sm)=f.create().await;
    let scope=b"original-owner-scope";
    let t=|epoch_second|InstantValue{epoch_second,nano:0};let route=MetaScopeRoute{cluster_incarnation:f.placement.cluster_incarnation.clone(),group_id:f.placement.group_id.clone(),scope_id:scope.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
    let actor=ArchiveActor{execution_id:"parent".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fencing_token:6};
    let seed=admin::seed(f.records(2,false),&[f.placement.clone()],route.clone(),actor.clone(),2,t(2),t(100)).unwrap();
    let snapshot=sm.fixture_snapshot(Some(Fixture::id(2)),seed.membership,seed.records).await.unwrap();sm.install_snapshot(&snapshot.meta,snapshot.snapshot).await.unwrap();
    let(_,last)=admin::issue(&sm,&seed.routes,&f.placement,3,t(3),t(90),40).await;assert_eq!(last,6);
    let role=admin::role_from_records(&sm.qualification_records().await.unwrap(),scope);
    let actor=ArchiveAuthority{actor,credential_sha256:[7;32],scoped_role_sha256:Sha256::digest(role.encode().unwrap()).into()};
    let g=state_model::decode_active_generation(&db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
    let old_budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
    let evidence=super::archive_fixture::evidence(&route,t(2),&old_budget);
    let renew=|op:&[u8],observed,deadline,evidence:Option<ArchiveAdmissionEvidence>|{let intent=RenewOwnedIntent{scope_id:scope.to_vec(),operation_id:op.to_vec(),owner_id:"owner".into(),owner_incarnation:"inc".into(),lease_millis:300_000,absolute_deadline:t(deadline)};TypedCommand::RenewOwned(RenewOwnedCommand{route:route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:t(observed),activation_version:1,archive_evidence:evidence})};
    let apply=|sm:&StateMachine,index,cmd|{let core=sm.current_read_core();async move{core.qualification_apply_one(EntryOf::<MetaConfig>{log_id:Fixture::id(index),payload:EntryPayload::Normal(cmd)}).await.unwrap()}};
    let original=apply(&sm,7,renew(b"old",10,20,Some(evidence.clone()))).await;assert!(matches!(&original,meta_protocol::command_model::TypedResponse::RenewOwned{..}));
    let unknown=apply(&sm,8,renew(b"never",11,50,None)).await;assert!(matches!(unknown,meta_protocol::command_model::TypedResponse::ArchiveUnavailable{..}));
    let hot_key=state_model::receipt_key(g,scope,b"old").unwrap();let budget_key=state_model::receipt_budget_key(g,scope).unwrap();let root_key=state_model::archive_root_key(g,scope).unwrap();let policy_key=state_model::archive_retention_key(g,scope).unwrap();
    let raw=db.read(Family::Auxiliary,&hot_key).unwrap().unwrap();
    // Explicit current normal mutation advances the actual committed clock;
    // a live actor or elapsed clock alone still cannot advance retention.
    let later=apply(&sm,9,renew(b"later",30,80,Some(evidence.clone()))).await;assert!(matches!(later,meta_protocol::command_model::TypedResponse::RenewOwned{..}));
    let (_,budget)=ReceiptBudget::decode(&db.read(Family::State,&budget_key).unwrap().unwrap()).unwrap();assert_eq!(budget.used_count,2);
    let control=| action,observed|{let p=db.read(Family::State,&policy_key).unwrap().unwrap();let(_,policy)=ArchiveRetentionPolicy::decode(&p).unwrap();let lim=policy.limits(&budget).unwrap();let(_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),lim).unwrap();TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,t(observed),root.commitment(lim).unwrap(),Sha256::digest(&p).into(),&actor,&action,lim).unwrap())};
    let updated=|v|assert!(matches!(v,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Updated{..},..}));
    // Actual current trusted fixture time advances an idle scope before the
    // hot-window cutoff, no additional normal operation or receipt required.
    let denied=apply(&sm,10,control(ArchiveAction::AdvanceWatermark,30)).await;
    assert!(matches!(denied,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));
    // Genuine controlled snapshot installation fixture of externally verified
    // backup/hold/drain proof; no public setter or production claim. Original
    // provider SDK compliance is tested separately, here exact synthetic refs.

    // Actual same state-machine canonical selected backup stream and full
    // typed manifest validation; physical provider version/retention facts
    // remain explicitly synthetic here, actual SDK tests separate.
    use std::io::Read;use openraft::RaftSnapshotBuilder;
    // Release the real consumed builder and captured snapshot owner before
    // the later deliberate independent RocksDB reopen.
    let (manifest_bytes,content_bytes)={
        let mut builder=sm.get_snapshot_builder().await;
        let mut backup=builder.build_snapshot().await.unwrap();
        let manifest=backup.snapshot.manifest().to_vec();
        let mut content=Vec::new();
        backup.snapshot.read_handle().unwrap().read_to_end(&mut content).unwrap();
        (manifest,content)
    };
    let backup_ref=|key:&str,bytes:&[u8]|ImmutableObjectRef{provider:meta_protocol::immutable_root_ref::ObjectProvider::S3,scope_sha256:[9;32],object_key:key.into(),version_id:"exact-backup-fixture".into(),size_bytes:bytes.len() as i64,content_sha256:Sha256::digest(bytes).into()};
    let manifest_ref=backup_ref("fixture/backup-manifest",&manifest_bytes);let content_ref=backup_ref("fixture/backup-content",&content_bytes);
    let manifest_retention=FixedRetentionEvidence::from_provider_observation(&manifest_ref,t(30),t(200),t(300),i64::MAX as u64).unwrap();
    let content_retention=FixedRetentionEvidence::from_provider_observation(&content_ref,t(30),t(200),t(300),i64::MAX as u64).unwrap();
    let backup=meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage::verify(&manifest_bytes,&route.cluster_incarnation,&route.group_id,manifest_ref,manifest_retention,&manifest_bytes,content_ref,content_retention,content_bytes.as_slice(),t(200),t(30),f.snapshot,32768,8).unwrap();
    updated(apply(&sm,11,control(ArchiveAction::IssueSafetyBarrier{backup},30)).await);
    let transfer_key=state_model::archive_transfer_key(g,scope).unwrap();
    updated(apply(&sm,12,control(ArchiveAction::AdvanceWatermark,30)).await);
    let (_,policy)=ArchiveRetentionPolicy::decode(&db.read(Family::State,&policy_key).unwrap().unwrap()).unwrap();assert_eq!(policy.safe_before,t(29));assert_eq!(policy.safe_through_revision,10);let limits=policy.limits(&budget).unwrap();
    let (_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),limits).unwrap();let (_,transfer)=ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),limits.max_object_bytes).unwrap();
    let expected_target=|state:&ArchiveTransferState,kind:SlotKind,bytes:&[u8]|ImmutableObjectTarget{provider:state.namespace.provider,scope_sha256:state.namespace.scope_sha256,object_key:state.next_key(kind).unwrap(),size_bytes:bytes.len() as i64,content_sha256:Sha256::digest(bytes).into()};
    let object=|target:&ImmutableObjectTarget,version:&str|ImmutableObjectRef{provider:target.provider,scope_sha256:target.scope_sha256,object_key:target.object_key.clone(),version_id:version.into(),size_bytes:target.size_bytes,content_sha256:target.content_sha256};
    let chunk_target=expected_target(&transfer,SlotKind::Receipt,&raw);let chunk=object(&chunk_target,"original-chunk-fixture-version");
    updated(apply(&sm,13,control(ArchiveAction::Begin{operation_id:b"old".to_vec(),target:chunk_target},30)).await);
    updated(apply(&sm,14,control(ArchiveAction::Start{sequence:1,kind:SlotKind::Receipt},30)).await);
    let unknown_start=apply(&sm,15,control(ArchiveAction::Start{sequence:1,kind:SlotKind::Receipt},30)).await;assert!(matches!(unknown_start,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));
    assert_eq!(db.read(Family::Auxiliary,&hot_key).unwrap(),Some(raw.clone()));
    // Synthetic exact provider identity/bytes only; real SDK transfer proof is
    // independently qualified by the original Java S3/OSS test.
    updated(apply(&sm,16,control(ArchiveAction::Acknowledge{sequence:1,kind:SlotKind::Receipt,original:chunk.clone()},30)).await);
    updated(apply(&sm,17,control(ArchiveAction::Confirm{sequence:1,kind:SlotKind::Receipt,original:chunk.clone(),observed_sha256:Sha256::digest(&raw).into(),retention:FixedRetentionEvidence::from_provider_observation(&chunk,t(30),t(200),t(300),limits.max_object_bytes).unwrap()},30)).await);
    let receipt=state_model::decode_operation_receipt(&raw,32768,8).unwrap();let leaf=ArchiveLeaf{scope_id:scope.to_vec(),operation_id:b"old".to_vec(),kind:ReceiptKind::RenewOwned,intent_sha256:receipt.intent_sha256().unwrap(),absolute_deadline:t(20),applied_revision:7,object:chunk,offset:0,length:raw.len() as u64,receipt_sha256:Sha256::digest(&raw).into()};
    let (_,transfer)=ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),limits.max_object_bytes).unwrap();
    let path=read_path(&root,&transfer,scope,b"old",&mut Empty,limits,PathReadLimits{max_page_reads:1,max_total_bytes:MAX_PAGE_BYTES as u64}).unwrap();let page=prepare_page(&root,&path,&leaf,limits).unwrap();
    let (_,transfer)=ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),limits.max_object_bytes).unwrap();let index_target=expected_target(&transfer,SlotKind::Index,&page);let index=object(&index_target,"original-index-fixture-version");
    let retire=||ArchiveAction::Retire{sequence:1,leaf:leaf.clone(),path:path.clone(),index:index.clone()};
    updated(apply(&sm,18,control(ArchiveAction::ReserveIndex{sequence:1,leaf:leaf.clone(),path:path.clone(),target:index_target},30)).await);
    updated(apply(&sm,19,control(ArchiveAction::Start{sequence:1,kind:SlotKind::Index},30)).await);
    updated(apply(&sm,20,control(ArchiveAction::Acknowledge{sequence:1,kind:SlotKind::Index,original:index.clone()},30)).await);
    let denied=apply(&sm,21,control(retire(),30)).await;assert!(matches!(denied,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(_),..}));assert_eq!(db.read(Family::Auxiliary,&hot_key).unwrap(),Some(raw.clone()));
    updated(apply(&sm,22,control(ArchiveAction::Confirm{sequence:1,kind:SlotKind::Index,original:index.clone(),observed_sha256:Sha256::digest(&page).into(),retention:FixedRetentionEvidence::from_provider_observation(&index,t(30),t(200),t(300),limits.max_object_bytes).unwrap()},30)).await);
    let finished=apply(&sm,23,control(retire(),30)).await;assert!(matches!(finished,meta_protocol::command_model::TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Retired{..},..}));assert_eq!(db.read(Family::Auxiliary,&hot_key).unwrap(),None);
    let (_,after)=ReceiptBudget::decode(&db.read(Family::State,&budget_key).unwrap().unwrap()).unwrap();assert_eq!(after.used_count,1);assert!(after.used_bytes>0);let (_,root)=ArchiveRoot::decode(&db.read(Family::State,&root_key).unwrap().unwrap(),limits).unwrap();assert_eq!(root.count,1);
    let (_,transfer)=ArchiveTransferState::decode(&db.read(Family::State,&transfer_key).unwrap().unwrap(),limits.max_object_bytes).unwrap();assert!(transfer.active.is_idle());assert_eq!(transfer.highwater,1);
    let stale=apply(&sm,24,renew(b"next",31,40,Some(evidence))).await;assert!(matches!(stale,meta_protocol::command_model::TypedResponse::ArchiveUnavailable{..}));
    let mut reader=Page(index,page);
    let archived=read_path(&root,&transfer,scope,b"old",&mut reader,limits,PathReadLimits{max_page_reads:2,max_total_bytes:MAX_PAGE_BYTES as u64}).unwrap();
    let archived_evidence=ArchiveAdmissionEvidence::from_proof(&ArchiveAdmissionProof{membership:archived.proof().unwrap(),archived_receipt_bytes:Some(raw.clone())},limits).unwrap();
    let view=db.read_view().unwrap();let recovered=meta_state_machine::decide_selected(&view,g,24,meta_state_machine::OperationIdentity{scope,operation:b"old",kind:ReceiptKind::RenewOwned,intent_sha256:receipt.intent_sha256().unwrap()},Some(&archived_evidence),None).unwrap();
    assert_eq!(recovered,meta_protocol::receipt_archive_model::retention::AdmissionDecision::ExactReplay(receipt));drop(view);
    let exact=read_path(&root,&transfer,scope,b"next",&mut reader,limits,PathReadLimits{max_page_reads:2,max_total_bytes:MAX_PAGE_BYTES as u64}).unwrap();let proof=ArchiveAdmissionEvidence::from_proof(&ArchiveAdmissionProof{membership:exact.proof().unwrap(),archived_receipt_bytes:None},limits).unwrap();
    let next=apply(&sm,25,renew(b"next",31,40,Some(proof))).await;assert!(matches!(next,meta_protocol::command_model::TypedResponse::RenewOwned{..}));
    let records=sm.qualification_records().await.unwrap();drop(sm);drop(db);let(db,reopened)=f.reopen().await;let sm=reopened.unwrap();assert_eq!(sm.qualification_records().await.unwrap(),records);drop(sm);drop(db);
}

#[tokio::test]
async fn actual_colocated_root_admin_issue_grant_and_revoke_prior_authority(){
    use super::snapshot_admin_qualification as admin;
    use meta_protocol::{snapshot_admin_role::{AdminOutcome,RoleIntent,RoleAction,ScopedAdminRoleCommand,GrantIntent,GrantAction,GrantSnapshotInstallCommand},snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT,root_directory_model::FEATURE_ROOT_DIRECTORY,receipt_archive_model::transfer::ArchiveActor,storage_model::PersistedLogId,command_model::TypedResponse};
    use sha2::{Digest,Sha256};
    let mut f=Fixture::new();f.entry.supported_features|=FEATURE_ROOT_DIRECTORY|FEATURE_SNAPSHOT_INSTALL_GRANT;f.snapshot.supported_features=f.entry.supported_features;
    f.snapshot.max_records=256;f.snapshot.max_stream_bytes=4*1024*1024;f.runtime.max_inactive_records=512;f.runtime.max_inactive_bytes=8*1024*1024;f.runtime.uniqueness_records=512;f.runtime.uniqueness_bytes=4*1024*1024;f.runtime.artifact_bytes=16*1024*1024;f.require_root_fixture_capacity();
    let(db,mut sm)=f.create().await;
    let route=MetaScopeRoute{cluster_incarnation:f.placement.cluster_incarnation.clone(),group_id:f.placement.group_id.clone(),scope_id:b"original-owner-scope".to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
    let actor=ArchiveActor{execution_id:"parent".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fencing_token:6};
    let seed=admin::seed(f.records(2,false),&[f.placement.clone()],route.clone(),actor.clone(),2,admin::t(2),admin::t(100)).unwrap();
    let snapshot=sm.fixture_snapshot(Some(Fixture::id(2)),seed.membership,seed.records).await.unwrap();sm.install_snapshot(&snapshot.meta,snapshot.snapshot).await.unwrap();
    let(grants,last)=admin::issue(&sm,&seed.routes,&f.placement,3,admin::t(3),admin::t(90),20).await;
    assert_eq!(last,6);assert_eq!(grants.len(),2);
    let rows=sm.qualification_records().await.unwrap();let role=admin::role_from_records(&rows,&route.scope_id);let original=admin::grant_from_records(&rows,&route.scope_id,f.placement.node_id);
    assert!(role.active&&original.active);let role_sha:[u8;32]=Sha256::digest(role.encode().unwrap()).into();assert_eq!(role_sha,original.original_authority_sha256);
    let revoke=ScopedAdminRoleCommand::new(RoleIntent{route:route.clone(),issuer_credential:[7;32],expected_role:Some(role_sha),deadline:admin::t(80),action:RoleAction::Revoke},admin::t(4),1).unwrap();
    assert!(matches!(admin::apply(&sm,7,TypedCommand::SnapshotArchiveAdminRole(revoke)).await,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{..},..}));
    let rows=sm.qualification_records().await.unwrap();let revoked=admin::role_from_records(&rows,&route.scope_id);assert!(!revoked.active);assert_eq!(revoked.epoch,2);assert_ne!(Sha256::digest(revoked.encode().unwrap()).as_slice(),&role_sha);
    let request=GrantSnapshotInstallCommand::new(GrantIntent{route:route.clone(),target:f.placement.clone(),actor,credential:[7;32],expected_role:role_sha,expected_grant:Some(Sha256::digest(original.encode().unwrap()).into()),deadline:admin::t(80),action:GrantAction::Issue{maximum_target:PersistedLogId{term:1,node_id:1,index:21},expires_at:admin::t(85)}},admin::t(5),1).unwrap();
    assert!(matches!(admin::apply(&sm,8,TypedCommand::SnapshotInstallGrant(request)).await,TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Denied,..}));
    assert_eq!(admin::grant_from_records(&sm.qualification_records().await.unwrap(),&route.scope_id,f.placement.node_id),original);
    // No raw grant rewrite, no old root role fallback; exact persisted state
    // remains readable but prior authorization is permanently invalidated.
    drop(sm);drop(db);
}
