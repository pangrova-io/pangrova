//! Actual sole OpenRaft StateMachine + native GroupDb Worker lifecycle and
//! snapshot acceptance. These are ordinary linked qualification tests, not
//! an alternate owner or a read barrier implementation.
use std::{fs,path::PathBuf,sync::{Arc,atomic::{AtomicU64,Ordering}}};
use meta_storage::{BatchLimits,Family,GroupDb,GroupDirectory};
use meta_protocol::{
 command_model::{InstantValue,MetaScopeRoute,RenewOwnedIntent,RenewOwnedCommand,RenewalRejection,TypedCommand,TypedResponse,FEATURE_RENEW_OWNED},
 entry_model::EntryLimits,
 snapshot_model::{SnapshotFamily,SnapshotLimits},
 state_model::{self,GroupPlacementIdentity,OperationReceipt,ReceiptBudget,ACTIVE_GENERATION_KEY},
 storage_model::MembershipLimits,
 worker_model::{self,WorkerAction,WorkerCommand,WorkerIntent,WorkerFence,WorkerIdentity,WorkerRegistration,WorkerRegistrationRecord,
  WorkerLeaseRecord,WorkerLifecycle,WorkerMember,WorkerOutcome,WorkerReceipt,WorkerRegistryBudget,WorkerRetiredIdentity,RegisterMode,FEATURE_WORKER_REGISTRY},
};
use openraft::{entry::EntryPayload,storage::{RaftStateMachine,RaftSnapshotBuilder},type_config::alias::{EntryOf,LogIdOf,StoredMembershipOf},impls::leader_id_adv::LeaderId};
use tokio::sync::Semaphore;
use crate::codec::MetaConfig;
use super::{StateMachine,SnapshotRuntimeLimits,ApplyLimits,physical_identity};

static NEXT:AtomicU64=AtomicU64::new(1);
fn t(epoch_second:i64)->InstantValue{InstantValue{epoch_second,nano:0}}
struct Fixture{
 root:PathBuf,dir:GroupDirectory,placement:GroupPlacementIdentity,batch:BatchLimits,
 entry:EntryLimits,apply:ApplyLimits,snapshot:SnapshotLimits,runtime:SnapshotRuntimeLimits,
 route:MetaScopeRoute,max_receipts:u64,
}
fn worker(name:&str,n:u8)->WorkerIdentity{
 WorkerIdentity{worker_id:name.to_owned(),admission_domain_id:format!("00000000-0000-0000-0001-0000000000{n:02}"),
   incarnation_id:format!("00000000-0000-0000-0002-0000000000{n:02}")}
}
fn registration(id:WorkerIdentity)->WorkerRegistration{
 WorkerRegistration{identity:id,host:"worker.native.example".into(),http_port:8210,transport_port:8211,protocol_version:2,
 rack_id:None,data_locality:vec![],result_port:0,capability_inventory:vec![8,2],copy_tls_port:0,shuffle:None,cdc_ingest_supported:false,stage:None}
}
impl Fixture{
 fn new(max_receipts:u64)->Self{
  let path=std::env::temp_dir().join(format!("meta-worker-state-native-{}-{}",std::process::id(),NEXT.fetch_add(1,Ordering::Relaxed)));
  let mut b=fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;b.mode(0o700);}
  b.create(&path).unwrap();let root=fs::canonicalize(path).unwrap();let dir=GroupDirectory::new(&root,std::ffi::OsStr::new("db")).unwrap();
  let placement=GroupPlacementIdentity{cluster_incarnation:b"worker-state-native".to_vec(),group_id:b"actual-system-group".to_vec(),node_id:1,storage_generation:1};
  let route=MetaScopeRoute{cluster_incarnation:placement.cluster_incarnation.clone(),group_id:placement.group_id.clone(),
   scope_id:worker_model::WORKER_REGISTRY_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
  let membership=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
  let supported_features=FEATURE_RENEW_OWNED|FEATURE_WORKER_REGISTRY|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|meta_protocol::watch_model::FEATURE_WATCH_JOURNAL;
  // The physical value quota must include the canonical entry envelope,
  // not just the payload cap. Preserve the production admission check.
  let entry=EntryLimits{max_entry_payload_bytes:6*1024*1024,max_command_bytes:5*1024*1024,membership,supported_features};
  let encoded_entry=entry.max_encoded_entry_bytes().unwrap();
  let batch=BatchLimits::new(256,2048,encoded_entry,64*1024*1024).unwrap();
  assert!(batch.covers(1,8,encoded_entry,encoded_entry.checked_add(8).unwrap()));
  Self{root,dir,placement,route,max_receipts,batch,entry,
   apply:ApplyLimits{max_anchors:8,max_receipt_bytes:8192,scan_records:16,scan_bytes:8*1024*1024},
   snapshot:SnapshotLimits{membership,supported_features,max_manifest_bytes:8192,max_records:64,max_stream_bytes:16*1024*1024,max_key_bytes:2039,max_value_bytes:5*1024*1024},
   runtime:SnapshotRuntimeLimits{stage_records:16,stage_bytes:8*1024*1024,artifact_files:8,artifact_bytes:64*1024*1024,
    max_inactive_records:128,max_inactive_bytes:32*1024*1024,gc_records:16,gc_bytes:8*1024*1024,uniqueness_records:64,uniqueness_bytes:16*1024*1024}}
 }
 async fn create(&self)->(GroupDb,StateMachine){
  let(db,mut sm)=StateMachine::create_new(&self.dir,&self.placement,self.batch,self.entry,self.apply,self.snapshot,self.runtime,Arc::new(Semaphore::new(2))).await.unwrap();
  let scope=&self.route.scope_id;
  // Actual original snapshot install provisions exact zero-occupancy initial
  // route, clock, common receipt budget and Worker policy. No direct state put.
  let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:8192,max_count:self.max_receipts,max_bytes:1024*1024,used_count:0,used_bytes:0};
  let mut rows=vec![
   (SnapshotFamily::State,state_model::route_key(1,scope).unwrap(),state_model::encode_route(&self.route,1,0).unwrap()),
   (SnapshotFamily::State,state_model::clock_key(1,scope).unwrap(),state_model::encode_clock(t(1),0).unwrap()),
   (SnapshotFamily::State,state_model::receipt_budget_key(1,scope).unwrap(),budget.encode(0).unwrap()),
   (SnapshotFamily::State,worker_model::worker_budget_key(1,scope).unwrap(),WorkerRegistryBudget{max_lease_millis:60000,max_members:4,max_retired_identities:4,max_bytes:8*1024*1024,used_members:0,used_retired_identities:0,used_bytes:0}.encode(0).unwrap()),
  ];
  rows.extend(super::archive_fixture::records(&self.route,t(1),&budget,0));
  rows.push((SnapshotFamily::State,meta_protocol::watch_model::watermark_key(1,scope).unwrap(),meta_protocol::watch_model::WatchWatermark::initial(8).unwrap().encode().unwrap()));
  rows.sort_by(|a,b|(a.0,a.1.as_slice()).cmp(&(b.0,b.1.as_slice())));
  for(_,key,_)in &mut rows{*key=state_model::split_generation_key(key).unwrap().1.to_vec()}
  let snap=sm.fixture_snapshot(Some(Self::log_id(0)),StoredMembershipOf::<MetaConfig>::default(),rows).await.unwrap();
  sm.install_snapshot(&snap.meta,snap.snapshot).await.unwrap();(db,sm)
 }
 async fn reopen(&self)->(GroupDb,StateMachine){
  let db=GroupDb::open_existing(&self.dir,&physical_identity(&self.placement).unwrap(),self.batch).unwrap();
  let sm=StateMachine::claim(db.clone(),self.batch,self.entry,self.apply,self.snapshot,self.runtime,Arc::new(Semaphore::new(2)),&self.placement).await.unwrap();
  (db,sm)
 }
 fn log_id(index:u64)->LogIdOf<MetaConfig>{openraft::LogId::new(LeaderId{term:1,node_id:1},index)}
 fn command(&self,id:WorkerIdentity,op:u8,at:i64,action:WorkerAction)->WorkerCommand{
  let intent=WorkerIntent{scope_id:self.route.scope_id.clone(),operation_id:vec![op],identity:id,action,absolute_deadline:t(1000)};
  WorkerCommand{archive_evidence:Some(super::archive_fixture::evidence(&self.route,t(1),&ReceiptBudget{max_roster_anchors:8,max_receipt_payload:8192,max_count:self.max_receipts,max_bytes:1024*1024,used_count:0,used_bytes:0})),route:self.route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:t(at),activation_version:1}
 }
 fn initial(&self,id:WorkerIdentity,op:u8,at:i64)->WorkerCommand{
  self.command(id.clone(),op,at,WorkerAction::Register{mode:RegisterMode::Initial,expected:None,registration:registration(id),lease_millis:20000})
 }
 fn renew(&self,id:WorkerIdentity,op:u8,at:i64,expected:WorkerFence)->WorkerCommand{
  self.command(id,op,at,WorkerAction::Renew{expected,lease_millis:20000})
 }
 async fn apply(&self,sm:&mut StateMachine,index:u64,c:TypedCommand){
  let e=EntryOf::<MetaConfig>{log_id:Self::log_id(index),payload:EntryPayload::Normal(c)};
  sm.apply(futures_util::stream::iter([Ok((e,None))])).await.unwrap();
  assert_eq!(sm.applied_state().await.unwrap().0,Some(Self::log_id(index)));
 }
 async fn apply_and_response(&self,sm:&mut StateMachine,index:u64,c:TypedCommand)->TypedResponse{
  let e=EntryOf::<MetaConfig>{log_id:Self::log_id(index),payload:EntryPayload::Normal(c)};
  // Actual identical inner apply_one returns only after durable committed
  // GroupDb batch. This explicit test helper does not implement a second path.
  let result=sm.read_qualification_core().qualification_apply_one(e).await.unwrap();
  assert_eq!(sm.applied_state().await.unwrap().0,Some(Self::log_id(index)));result
 }
 fn generation(db:&GroupDb)->u64{state_model::decode_active_generation(&db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap()}
 fn raw_member(&self,db:&GroupDb,id:&WorkerIdentity)->(Vec<u8>,Vec<u8>){
  let g=Self::generation(db);let s=&self.route.scope_id;
  (db.read(Family::State,&worker_model::registration_key(g,s,id).unwrap()).unwrap().unwrap(),
   db.read(Family::State,&worker_model::lease_key(g,s,id).unwrap()).unwrap().unwrap())
 }
 fn member(&self,db:&GroupDb,id:&WorkerIdentity)->WorkerMember{
  let(a,b)=self.raw_member(db,id);WorkerMember::join_records(WorkerRegistrationRecord::decode(&a).unwrap(),WorkerLeaseRecord::decode(&b).unwrap()).unwrap()
 }
 fn receipt(&self,db:&GroupDb,op:u8)->Option<OperationReceipt>{
  let k=state_model::receipt_key(Self::generation(db),&self.route.scope_id,&[op]).unwrap();
  db.read(Family::Auxiliary,&k).unwrap().map(|b|state_model::decode_operation_receipt(&b,8192,8).unwrap())
 }
 fn worker_receipt(&self,db:&GroupDb,op:u8)->WorkerReceipt{
  let Some(OperationReceipt::Worker(r))=self.receipt(db,op) else{panic!("missing exact worker receipt")};r
 }
 fn renewal(&self,op:u8,at:i64)->RenewOwnedCommand{
  let intent=RenewOwnedIntent{scope_id:self.route.scope_id.clone(),operation_id:vec![op],owner_id:"original-coordinator".into(),
   owner_incarnation:"original-incarnation".into(),lease_millis:10000,absolute_deadline:t(1000)};
  RenewOwnedCommand{archive_evidence:Some(super::archive_fixture::evidence(&self.route,t(1),&ReceiptBudget{max_roster_anchors:8,max_receipt_payload:8192,max_count:self.max_receipts,max_bytes:1024*1024,used_count:0,used_bytes:0})),route:self.route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:t(at),activation_version:1}
 }
}
impl Drop for Fixture{fn drop(&mut self){fs::remove_dir_all(&self.root).unwrap();}}

#[tokio::test]
async fn actual_worker_lifecycle_common_receipt_conflicts_snapshot_reopen(){
 let f=Fixture::new(16);let(db,mut sm)=f.create().await;
 let id=worker("worker-a",1);let mut initial=f.initial(id.clone(),1,10);
 f.apply(&mut sm,1,TypedCommand::Worker(initial.clone())).await;
 let first=f.worker_receipt(&db,1);let m=f.member(&db,&id);
 let WorkerOutcome::Member{registration_revision,registration_record_sha256,registration_payload_sha256,..}=first.outcome.clone() else{panic!("membership receipt absent")};
 assert_ne!(registration_record_sha256,registration_payload_sha256);assert_eq!(registration_revision,m.registration_revision);
 let static_record=f.raw_member(&db,&id).0;
 first.canonical_bytes(8192).unwrap();
 initial.observed_at=t(11);assert_eq!(f.apply_and_response(&mut sm,2,TypedCommand::Worker(initial)).await,TypedResponse::Worker(first.clone()));
 assert_eq!(f.worker_receipt(&db,1),first);assert_eq!(f.member(&db,&id),m);
 let ready=f.command(id.clone(),2,12,WorkerAction::MarkReady{expected:m.fence.clone(),registration_revision,registration_record_sha256});
 f.apply(&mut sm,3,TypedCommand::Worker(ready)).await;
 assert_eq!(f.member(&db,&id).lifecycle,WorkerLifecycle::Ready);
 let renew=f.renew(id.clone(),3,13,m.fence.clone());f.apply(&mut sm,4,TypedCommand::Worker(renew)).await;
 assert_eq!(f.raw_member(&db,&id).0,static_record);
 let same=f.member(&db,&id);let conflict=f.renewal(3,14);let digest=conflict.intent_sha256;
 assert!(matches!(f.apply_and_response(&mut sm,5,TypedCommand::RenewOwned(conflict)).await,
  TypedResponse::Rejected{reason:RenewalRejection::Conflict,operation_id,intent_sha256,applied_revision:5} if operation_id==[3]&&intent_sha256==digest));
 assert_eq!(f.member(&db,&id),same);assert!(matches!(f.receipt(&db,3),Some(OperationReceipt::Worker(_))));
 // Reverse common operation collision: exact prior original owner renewal
 // receipt stays unchanged when a Worker later reuses its operation ID.
 f.apply(&mut sm,6,TypedCommand::RenewOwned(f.renewal(4,15))).await;
 let original=f.receipt(&db,4);assert!(matches!(original,Some(OperationReceipt::Renewal(_))));
 let conflict=f.renew(id.clone(),4,16,m.fence.clone());let digest=conflict.intent_sha256;
 assert!(matches!(f.apply_and_response(&mut sm,7,TypedCommand::Worker(conflict)).await,
  TypedResponse::Worker(WorkerReceipt{outcome:WorkerOutcome::Rejected(worker_model::WorkerRejection::Conflict),operation_id,intent_sha256,applied_revision:7,..}) if operation_id==[4]&&intent_sha256==digest));
 assert_eq!(f.receipt(&db,4),original);assert_eq!(f.member(&db,&id),same);
 let drain=f.command(id.clone(),5,17,WorkerAction::BeginDrain{expected:m.fence.clone()});f.apply(&mut sm,8,TypedCommand::Worker(drain)).await;
 assert_eq!(f.member(&db,&id).lifecycle,WorkerLifecycle::Draining);
 let terminal=f.command(id.clone(),6,18,WorkerAction::Unregister{expected:m.fence.clone()});f.apply(&mut sm,9,TypedCommand::Worker(terminal)).await;
 let retired=f.member(&db,&id);assert_eq!(retired.lifecycle,WorkerLifecycle::Retired);assert_eq!(retired.expires_at,same.expires_at);
 let key=worker_model::retired_identity_key(Fixture::generation(&db),&f.route.scope_id,&id).unwrap();
 let tomb=WorkerRetiredIdentity::decode(&db.read(Family::Auxiliary,&key).unwrap().unwrap()).unwrap();assert_eq!(tomb.fence,m.fence);
 let next=worker("worker-a",2);let replacement=f.command(next.clone(),7,19,WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(retired.fence.clone()),registration:registration(next.clone()),lease_millis:20000});
 f.apply(&mut sm,10,TypedCommand::Worker(replacement)).await;
 let installed=f.member(&db,&next);assert_eq!(installed.fence.generation,2);assert_eq!(installed.lifecycle,WorkerLifecycle::Registered);
 let records=sm.qualification_records().await.unwrap();
 let mut builder=sm.get_snapshot_builder().await;let snap=builder.build_snapshot().await.unwrap();drop(builder);
 assert_eq!(snap.meta.last_log_id,Some(Fixture::log_id(10)));
 sm.install_snapshot(&snap.meta,snap.snapshot).await.unwrap();
 assert_eq!(sm.qualification_records().await.unwrap(),records);
 drop(sm);drop(db);let(db,mut sm)=f.reopen().await;
 assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::log_id(10)));
 assert_eq!(f.member(&db,&next),installed);assert_eq!(sm.qualification_records().await.unwrap(),records);
 // Candidate snapshot omitting the required historical tombstone must fail
 // before changing current selector; no partial install is publishable.
 let selector=db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap();
 let mut malformed=records.clone();let bad_key=worker_model::retired_identity_key(1,&f.route.scope_id,&id).unwrap();
 malformed.retain(|(family,k,_)|*family!=SnapshotFamily::Auxiliary||k.as_slice()!=&bad_key[9..]);
 assert_eq!(malformed.len()+1,records.len());
 match sm.fixture_snapshot(Some(Fixture::log_id(11)),StoredMembershipOf::<MetaConfig>::default(),malformed).await {
  Err(_)=>(),Ok(bad)=>assert!(sm.install_snapshot(&bad.meta,bad.snapshot).await.is_err()),
 }
 assert_eq!(db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap(),selector);
 assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::log_id(10)));
 // Fully canonical pair and correct static digest, but registered_at lies
 // after the actual committed scope clock floor (19). This cannot be a
 // qualified imported Worker even though lease expiry remains later.
 let mut future=installed.clone();future.registered_at=t(20);
 let (static_future,lease_future)=future.split_records().unwrap();
 let rkey=worker_model::registration_key(1,&f.route.scope_id,&next).unwrap();
 let lkey=worker_model::lease_key(1,&f.route.scope_id,&next).unwrap();
 let mut future_rows=records.clone();let mut changed=0;
 for (family,key,value) in &mut future_rows{
  if *family==SnapshotFamily::State&&key.as_slice()==&rkey[9..]{*value=static_future.encode().unwrap();changed+=1;}
  if *family==SnapshotFamily::State&&key.as_slice()==&lkey[9..]{*value=lease_future.encode().unwrap();changed+=1;}
 }
 assert_eq!(changed,2);
 let future_failure=match sm.fixture_snapshot(Some(Fixture::log_id(11)),StoredMembershipOf::<MetaConfig>::default(),future_rows).await{
  Err(error)=>error,Ok(bad)=>sm.install_snapshot(&bad.meta,bad.snapshot).await.expect_err("future Worker snapshot must not publish"),
 };
 assert!(future_failure.to_string().contains("worker registration time exceeds exact committed scope clock floor"),
  "unexpected future worker snapshot failure: {future_failure}");
 assert_eq!(db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap(),selector);
 assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::log_id(10)));
 drop(sm);drop(db);
}

#[tokio::test]
async fn actual_worker_shared_receipt_full_preserves_current_lease_across_reopen(){
 let f=Fixture::new(1);let(db,mut sm)=f.create().await;let id=worker("worker-full",1);let c=f.initial(id.clone(),1,10);
 f.apply(&mut sm,1,TypedCommand::Worker(c.clone())).await;
 let ack=f.worker_receipt(&db,1);let m=f.member(&db,&id);
 let c2=f.renew(id.clone(),2,11,m.fence.clone());let digest=c2.intent_sha256;
 assert!(matches!(f.apply_and_response(&mut sm,2,TypedCommand::Worker(c2)).await,
  TypedResponse::Worker(WorkerReceipt{outcome:WorkerOutcome::NotAdmitted,operation_id,intent_sha256,applied_revision:2,..}) if operation_id==[2]&&intent_sha256==digest));
 assert!(f.receipt(&db,2).is_none());assert_eq!(f.member(&db,&id),m);
 assert_eq!(f.apply_and_response(&mut sm,3,TypedCommand::Worker(c)).await,TypedResponse::Worker(ack.clone()));assert_eq!(f.worker_receipt(&db,1),ack);assert_eq!(f.member(&db,&id),m);
 drop(sm);drop(db);let(db,mut sm)=f.reopen().await;assert_eq!(f.member(&db,&id),m);
 assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::log_id(3)));drop(sm);drop(db);
}

mod worker_watch_native_qualification;
mod worker_read_native_qualification;
