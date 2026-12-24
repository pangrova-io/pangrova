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
            batch:BatchLimits::new(256,2048,65536,8*1024*1024).unwrap(),
            entry:EntryLimits{max_entry_payload_bytes:65536,max_command_bytes:32768,membership,supported_features:FEATURE_RENEW_OWNED},
            apply:ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:16,scan_bytes:128*1024},
            snapshot:SnapshotLimits{membership,supported_features:FEATURE_RENEW_OWNED,max_manifest_bytes:8192,max_records:64,
                max_stream_bytes:1024*1024,max_key_bytes:2039,max_value_bytes:65536},
            runtime:SnapshotRuntimeLimits{stage_records:16,stage_bytes:128*1024,artifact_files:16,artifact_bytes:8*1024*1024,
                max_inactive_records:128,max_inactive_bytes:2*1024*1024,gc_records:16,gc_bytes:128*1024,
                uniqueness_records:128,uniqueness_bytes:1024*1024},
        }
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
        let mut records=vec![
            (SnapshotFamily::State,state_model::route_key(generation,scope).unwrap(),state_model::encode_route(&route,1,revision).unwrap()),
            (SnapshotFamily::State,state_model::clock_key(generation,scope).unwrap(),state_model::encode_clock(instant(2),revision).unwrap()),
            (SnapshotFamily::State,state_model::receipt_budget_key(generation,scope).unwrap(),
                ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0}.encode(revision).unwrap())];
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
    let cmd=RenewOwnedCommand{route,intent_sha256:intent.digest().unwrap(),intent,observed_at:instant(10),activation_version:1};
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
