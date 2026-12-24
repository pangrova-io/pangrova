//! Actual sole StateMachine and GroupDb watch integration qualification.
//! No actor/transport or actual quorum ReadIndex is claimed by these tests;
//! the existing real ReadIndex suite separately qualifies that barrier.
use super::*;
use super::super::{worker_read::{WorkerReadSession,WorkerReadError,WorkerListLimits},read_deadline::ReadDeadline};
use meta_protocol::watch_model::{self,WatchWatermark,WatchEvent,FEATURE_WATCH_JOURNAL};
use crate::codec::log_from_library;

async fn watch_fixture(f:&mut Fixture,capacity:u64)->(GroupDb,StateMachine){
 f.entry.supported_features|=FEATURE_WATCH_JOURNAL;f.snapshot.supported_features|=FEATURE_WATCH_JOURNAL;
 let(db,mut sm)=StateMachine::create_new(&f.dir,&f.placement,f.batch,f.entry,f.apply,f.snapshot,f.runtime,Arc::new(Semaphore::new(2))).await.unwrap();
 let scope=&f.route.scope_id;
 let mut rows=vec![(SnapshotFamily::State,state_model::route_key(1,scope).unwrap(),state_model::encode_route(&f.route,1,0).unwrap()),
 (SnapshotFamily::State,state_model::clock_key(1,scope).unwrap(),state_model::encode_clock(t(1),0).unwrap()),
 (SnapshotFamily::State,state_model::receipt_budget_key(1,scope).unwrap(),ReceiptBudget{max_roster_anchors:8,max_receipt_payload:8192,max_count:f.max_receipts,max_bytes:1024*1024,used_count:0,used_bytes:0}.encode(0).unwrap()),
 (SnapshotFamily::State,worker_model::worker_budget_key(1,scope).unwrap(),WorkerRegistryBudget{max_lease_millis:60000,max_members:4,max_retired_identities:4,max_bytes:8*1024*1024,used_members:0,used_retired_identities:0,used_bytes:0}.encode(0).unwrap()),
 (SnapshotFamily::State,watch_model::watermark_key(1,scope).unwrap(),WatchWatermark::initial(capacity).unwrap().encode().unwrap())];
 let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:8192,max_count:f.max_receipts,max_bytes:1024*1024,used_count:0,used_bytes:0};
 rows.extend(super::super::archive_fixture::records(&f.route,t(1),&budget,0));
 rows.sort_by(|a,b|(a.0,a.1.as_slice()).cmp(&(b.0,b.1.as_slice())));for(_,key,_)in &mut rows{*key=state_model::split_generation_key(key).unwrap().1.to_vec()}
 let snap=sm.fixture_snapshot(Some(Fixture::log_id(0)),StoredMembershipOf::<MetaConfig>::default(),rows).await.unwrap();sm.install_snapshot(&snap.meta,snap.snapshot).await.unwrap();(db,sm)
}
fn watermark(f:&Fixture,db:&GroupDb)->WatchWatermark{WatchWatermark::decode(&db.read(Family::State,&watch_model::watermark_key(Fixture::generation(db),&f.route.scope_id).unwrap()).unwrap().unwrap()).unwrap()}
fn actual_read<'a,'db>(f:&Fixture,view:&'a meta_storage::ReadView<'db>,index:u64,now:InstantValue)->WorkerReadSession<'a,'db>{
 let mut clock=||Ok(now);WorkerReadSession::open_after_shared_read_index(view,&f.route,1,log_from_library(&Fixture::log_id(index)),now,ReadDeadline::start(now,t(1000)).unwrap(),&mut clock).unwrap()
}
#[tokio::test]
async fn actual_watch_complete_list_dense_pages_and_compaction_resync(){
 let mut f=Fixture::new(16);let(db,mut sm)=watch_fixture(&mut f,3).await;
 let a=worker("watch-a",1);let b=worker("watch-b",2);let original=f.initial(a.clone(),1,10);
 f.apply(&mut sm,1,TypedCommand::Worker(original.clone())).await;f.apply(&mut sm,2,TypedCommand::Worker(original)).await;
 f.apply(&mut sm,3,TypedCommand::Worker(f.initial(b.clone(),2,11))).await;
 let old=watermark(&f,&db);assert_eq!(old.count().unwrap(),2);assert_eq!(old.newest.unwrap().log.index,3);
 let now=t(15);let mut clock=||Ok(now);let view=db.read_view().unwrap();let read=actual_read(&f,&view,3,now);
 let mut list=read.list(WorkerListLimits{max_members:1,max_response_bytes:1<<20,scan_bytes:8<<20},&mut clock).unwrap();
 assert!(matches!(list.completed_watch_cursor(&mut clock),Err(WorkerReadError::ResyncRequired)));
 assert!(list.next_page(&mut clock).unwrap().has_more);assert!(matches!(list.completed_watch_cursor(&mut clock),Err(WorkerReadError::ResyncRequired)));
 assert!(!list.next_page(&mut clock).unwrap().has_more);let cursor=list.completed_watch_cursor(&mut clock).unwrap();assert_eq!(cursor.after,old.newest);drop(list);drop(read);drop(view);
 let af=f.member(&db,&a).fence;let bf=f.member(&db,&b).fence;
 f.apply(&mut sm,4,TypedCommand::Worker(f.command(a.clone(),3,12,WorkerAction::BeginDrain{expected:af.clone()}))).await;
 f.apply(&mut sm,5,TypedCommand::Worker(f.renew(b.clone(),4,13,bf))).await;
 f.apply(&mut sm,6,TypedCommand::Worker(f.command(a.clone(),5,14,WorkerAction::Unregister{expected:af}))).await;
 let w=watermark(&f,&db);assert_eq!(w.count().unwrap(),3);assert_eq!(w.compacted.unwrap().sequence,2);
 let view=db.read_view().unwrap();let read=actual_read(&f,&view,6,now);
 let first=read.watch_page(&cursor,1,1<<20,&mut clock).unwrap();assert!(first.has_more);assert_eq!(first.events[0].position.sequence,3);assert_eq!(first.next.applied.index,4);
 let second=read.watch_page(&first.next,1,1<<20,&mut clock).unwrap();assert!(second.has_more);assert_eq!(second.next.applied.index,5);
 let last=read.watch_page(&second.next,1,1<<20,&mut clock).unwrap();assert!(!last.has_more);assert_eq!(last.next.after,w.newest);assert_eq!(last.next.applied.index,6);
 let idle=read.watch_page(&last.next,1,1<<20,&mut clock).unwrap();assert!(idle.events.is_empty()&&!idle.has_more);drop(read);drop(view);
 f.apply(&mut sm,7,TypedCommand::Worker(f.initial(worker("watch-c",3),6,15))).await;
 let view=db.read_view().unwrap();let read=actual_read(&f,&view,7,t(16));let mut later=||Ok(t(16));assert!(matches!(read.watch_page(&cursor,1,1<<20,&mut later),Err(WorkerReadError::ResyncRequired)));
 let resumed=read.watch_page(&last.next,1,1<<20,&mut later).unwrap();assert_eq!(resumed.next.applied.index,7);assert!(!resumed.has_more);drop(read);drop(view);
 let records=sm.qualification_records().await.unwrap();let mut builder=sm.get_snapshot_builder().await;let snapshot=builder.build_snapshot().await.unwrap();drop(builder);sm.install_snapshot(&snapshot.meta,snapshot.snapshot).await.unwrap();assert_eq!(sm.qualification_records().await.unwrap(),records);
 drop(sm);drop(db);let(db,mut sm)=f.reopen().await;assert_eq!(sm.qualification_records().await.unwrap(),records);assert_eq!(watermark(&f,&db).newest.unwrap().log.index,7);
 let selector=db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap();let oldest=watch_model::event_key(1,&f.route.scope_id,4).unwrap();let mut missing=records.clone();missing.retain(|(family,key,_)|*family!=SnapshotFamily::Auxiliary||key.as_slice()!=&oldest[9..]);assert_eq!(missing.len()+1,records.len());
 match sm.fixture_snapshot(Some(Fixture::log_id(8)),StoredMembershipOf::<MetaConfig>::default(),missing).await{Err(_)=>(),Ok(bad)=>assert!(sm.install_snapshot(&bad.meta,bad.snapshot).await.is_err())}
 assert_eq!(db.read(Family::HardState,ACTIVE_GENERATION_KEY).unwrap(),selector);assert_eq!(sm.applied_state().await.unwrap().0,Some(Fixture::log_id(7)));drop(sm);drop(db);
}
#[tokio::test]
async fn actual_watch_replay_and_receipt_full_only_advance_applied_progress(){
 let mut f=Fixture::new(1);let(db,mut sm)=watch_fixture(&mut f,2).await;let id=worker("watch-full",1);let original=f.initial(id.clone(),1,10);
 f.apply(&mut sm,1,TypedCommand::Worker(original.clone())).await;let selected=watermark(&f,&db);let member=f.member(&db,&id);
 let view=db.read_view().unwrap();let now=t(15);let mut clock=||Ok(now);let read=actual_read(&f,&view,1,now);let mut list=read.list(WorkerListLimits{max_members:2,max_response_bytes:1<<20,scan_bytes:8<<20},&mut clock).unwrap();assert!(!list.next_page(&mut clock).unwrap().has_more);let cursor=list.completed_watch_cursor(&mut clock).unwrap();drop(list);drop(read);drop(view);
 let renew=f.renew(id.clone(),2,11,member.fence.clone());assert!(matches!(f.apply_and_response(&mut sm,2,TypedCommand::Worker(renew)).await,TypedResponse::Worker(WorkerReceipt{outcome:WorkerOutcome::NotAdmitted,..})));
 f.apply(&mut sm,3,TypedCommand::Worker(original)).await;assert_eq!(watermark(&f,&db),selected);assert_eq!(f.member(&db,&id),member);
 let view=db.read_view().unwrap();let read=actual_read(&f,&view,3,now);let page=read.watch_page(&cursor,2,1<<20,&mut clock).unwrap();assert!(page.events.is_empty()&&!page.has_more);assert_eq!(page.next.after,cursor.after);assert_eq!(page.next.applied.index,3);drop(read);drop(view);
 let value=WatchEvent::decode(&db.read(Family::Auxiliary,&watch_model::event_key(Fixture::generation(&db),&f.route.scope_id,1).unwrap()).unwrap().unwrap()).unwrap();assert_eq!(Some(value.position),selected.newest);drop(sm);drop(db);
}
