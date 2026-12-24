//! Qualification only: actual OpenRaft ReadIndex and the same native state
//! machine. Transport is in-process loopback between three actual Raft nodes;
//! this is not deployed peer transport or production actor authorization.
use super::{StateMachine,SnapshotData,ApplyLimits,SnapshotRuntimeLimits,read_deadline::{ReadDeadline,DeadlineFailure}};
use crate::{codec::{MetaConfig,log_from_library},store_adapter::{StoreAdapter,StoreLimits,CanonicalLogCodec}};
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue,AnchorReceipt,RenewOwnedIntent,RenewOwnedCommand,TypedCommand,TypedResponse,FEATURE_RENEW_OWNED},entry_model::EntryLimits,snapshot_model::{SnapshotFamily,SnapshotLimits},state_model::{self,AnchorState,OwnerIndex,ReceiptBudget,GroupPlacementIdentity},storage_model::{MembershipLimits}};
use meta_storage::{BatchLimits,Family,GroupDirectory};
use openraft::{Raft,ReadPolicy,RaftNetworkFactory,RaftNetworkV2,OptionalSend,Config,LogId,StoredMembership,impls::{BasicNode,Membership,leader_id_adv::LeaderId},storage::{RaftStateMachine,RaftLogStorage},network::RPCOption,raft::{AppendEntriesRequest,AppendResult,VoteRequest,VoteResponse,SnapshotResponse},errors::{RPCError,Unreachable,StreamingError,ReplicationClosed,RaftError,LinearizableReadError},type_config::alias::{VoteOf,SnapshotOf}};
use std::{collections::{BTreeMap,BTreeSet},sync::{Arc,Mutex,atomic::{AtomicBool,AtomicUsize,Ordering}},future::Future,io,path::PathBuf,time::{Duration,SystemTime,UNIX_EPOCH}};
use tokio::sync::Semaphore;
type Node=Raft<MetaConfig,StateMachine>;
fn error(v:impl std::fmt::Display)->io::Error{io::Error::other(v.to_string())}
fn now()->io::Result<InstantValue>{let d=SystemTime::now().duration_since(UNIX_EPOCH).map_err(error)?;Ok(InstantValue{epoch_second:i64::try_from(d.as_secs()).map_err(error)?,nano:d.subsec_micros()*1000})}
fn shift(t:InstantValue,secs:i64)->InstantValue{InstantValue{epoch_second:t.epoch_second.checked_add(secs).unwrap(),nano:t.nano}}
#[derive(Clone)]struct ReadRequest{route:MetaScopeRoute,execution_id:String,absolute_deadline:InstantValue,minimum_applied_revision:Option<u64>}
#[derive(Debug,Eq,PartialEq)]enum ReadFailure{PermissionDenied,StaleRoute,DeadlineExceeded,NoQuorum,Unavailable}
#[derive(Debug,Eq,PartialEq)]enum ReadOutcome{Observation{route:MetaScopeRoute,execution_id:String,applied_revision:u64,observed_at:InstantValue,live:Option<AnchorReceipt>},Unavailable(ReadFailure)}
// Only the qualification fixture creates this capability. Actual server must
// authenticate the original system actor and scope, not trust a caller field.
struct FixtureGrant{scope_id:Vec<u8>}
fn publish_checked(outcome:ReadOutcome,deadline:ReadDeadline)->ReadOutcome{
 let Ok(final_sample)=now()else{return ReadOutcome::Unavailable(ReadFailure::Unavailable)};
 let observed=match &outcome{ReadOutcome::Observation{observed_at,..}=>Some(*observed_at),_=>None};
 match deadline.check(final_sample,observed){Ok(())=>outcome,Err(DeadlineFailure::Exceeded)=>ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded),Err(DeadlineFailure::ClockRegressed)=>ReadOutcome::Unavailable(ReadFailure::Unavailable)}
}
async fn read_current(raft:&Node,request:ReadRequest,grant:Option<&FixtureGrant>,barriers:&AtomicUsize)->ReadOutcome{
 let Some(g)=grant else{return ReadOutcome::Unavailable(ReadFailure::PermissionDenied)};
 if g.scope_id!=request.route.scope_id{return ReadOutcome::Unavailable(ReadFailure::PermissionDenied)}
 let Ok(start)=now()else{return ReadOutcome::Unavailable(ReadFailure::Unavailable)};
 if start>=request.absolute_deadline{return ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded)}
 // Finite qualification bound; actual service uses its original absolute deadline.
 let Ok(deadline)=ReadDeadline::start(start,request.absolute_deadline)else{return ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded)};let cap=deadline.end;let bound=cap.saturating_duration_since(tokio::time::Instant::now());
 barriers.fetch_add(1,Ordering::SeqCst);
 let barrier=match tokio::time::timeout_at(cap,raft.ensure_linearizable(openraft::LinearizerOption::from(ReadPolicy::ReadIndex).with_wait_timeout(bound.min(Duration::from_millis(250))))).await{
  Ok(Ok(v))=>log_from_library(v.log_id()),Ok(Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))))=>return publish_checked(ReadOutcome::Unavailable(ReadFailure::NoQuorum),deadline),Ok(Err(_))=>return publish_checked(ReadOutcome::Unavailable(ReadFailure::Unavailable),deadline),Err(_)=>return ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded)};
 let gate=publish_checked(ReadOutcome::Unavailable(ReadFailure::NoQuorum),deadline);if gate!=ReadOutcome::Unavailable(ReadFailure::NoQuorum){return gate}
 let result=tokio::time::timeout_at(cap,raft.with_state_machine(move|sm|Box::pin(async move{
  let core=sm.read_qualification_core();
  core.run(move|inner|{
   inner.db.check_healthy().map_err(error)?;
   let view=inner.db.read_view().map_err(error)?;let selected=inner.selected(&view)?;
   let Some(applied)=selected.applied.0.as_ref().map(log_from_library)else{return Ok(ReadOutcome::Unavailable(ReadFailure::Unavailable))};
   // Exact producing leader and inclusive barrier; do not use cached metrics.
   if applied.term!=barrier.term||applied.node_id!=barrier.node_id||applied.index<barrier.index
       ||request.minimum_applied_revision.is_some_and(|v|applied.index<v)||applied.index==0{return Ok(ReadOutcome::Unavailable(ReadFailure::Unavailable))}
   let scope=&request.route.scope_id;let generation=selected.generation;
   let Some(route)=view.read(Family::State,&state_model::route_key(generation,scope).map_err(error)?).map_err(error)? else{return Ok(ReadOutcome::Unavailable(ReadFailure::StaleRoute))};
   let (rev,binding,_activation)=state_model::decode_route(&route).map_err(|e|{inner.db.quarantine();error(e)})?;
   if rev>applied.index{return inner.corrupt("read route beyond applied boundary")}
   if binding!=request.route{return Ok(ReadOutcome::Unavailable(ReadFailure::StaleRoute))}
   let Some(clock)=view.read(Family::State,&state_model::clock_key(generation,scope).map_err(error)?).map_err(error)?else{return inner.corrupt("read original route missing committed clock")};
   let(clock_rev,floor)=state_model::decode_clock(&clock).map_err(|e|{inner.db.quarantine();error(e)})?;
   if clock_rev>applied.index{return inner.corrupt("read clock exceeds applied boundary")}
   let observed=now()?;
   if observed<floor||observed<start{return Ok(ReadOutcome::Unavailable(ReadFailure::Unavailable))}
   if observed>=request.absolute_deadline{return Ok(ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded))}
   let bytes=view.read(Family::State,&state_model::anchor_key(generation,scope,&request.execution_id).map_err(error)?).map_err(error)?;
   let live=if let Some(bytes)=bytes{
    let (rev,a)=AnchorState::decode(&bytes).map_err(|e|{inner.db.quarantine();error(e)})?;
    if rev>applied.index||a.anchor.execution_id!=request.execution_id{return inner.corrupt("read anchor mismatches exact identity or revision")}
    if a.anchor.acquired_at>observed{return Ok(ReadOutcome::Unavailable(ReadFailure::Unavailable))}
    if a.anchor.expires_at>observed{Some(a.anchor)}else{None}
   }else{None};
   inner.db.check_healthy().map_err(error)?;
   Ok(ReadOutcome::Observation{route:binding,execution_id:request.execution_id,applied_revision:applied.index,observed_at:observed,live})
  }).await
 }))).await;
 let outcome=match result{Ok(Ok(Ok(v)))=>v,Err(_)=>ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded),_=>ReadOutcome::Unavailable(ReadFailure::Unavailable)};publish_checked(outcome,deadline)
}
type FixtureIngress=crate::node::PeerIngress<FixturePeerAuthority>;
#[derive(Clone)]
struct FixturePeerAuthority{voters:Arc<BTreeMap<u64,crate::peer::VerifiedPeer>>}
impl crate::peer::PeerAuthorizer for FixturePeerAuthority{
 type Context=crate::peer::VerifiedPeer;
 fn authorize<'a>(&'a self,context:&'a Self::Context,target:&'a GroupPlacementIdentity)->impl Future<Output=io::Result<crate::peer::VerifiedPeer>>+Send+'a{
  async move{
   if self.voters.get(&context.placement.node_id)!=Some(context)||context.placement.cluster_incarnation!=target.cluster_incarnation||
      context.placement.group_id!=target.group_id{return Err(io::Error::other("fixture peer authority denied"))}
   Ok(context.clone())
  }
 }
}
#[derive(Clone)]struct InProcess{
 nodes:Arc<Mutex<BTreeMap<u64,Arc<FixtureIngress>>>>,blocked:Arc<AtomicBool>,
 local:crate::peer::VerifiedPeer,guard:crate::peer::PeerFrameGuard,
}
struct Peer{net:InProcess,target:u64}
impl Peer{
 fn target(&self)->Result<Arc<FixtureIngress>,Unreachable<MetaConfig>>{
  if self.net.blocked.load(Ordering::SeqCst){return Err(Unreachable::new(&io::Error::other("fixture partition")))}
  self.net.nodes.lock().unwrap().get(&self.target).cloned().ok_or_else(||Unreachable::new(&io::Error::other("fixture peer absent")))
 }
}
impl RaftNetworkFactory<MetaConfig> for InProcess{type Network=Peer;async fn new_client(&mut self,target:u64,_:&BasicNode)->Peer{Peer{net:self.clone(),target}}}
impl RaftNetworkV2<MetaConfig> for Peer{
 type SnapshotData=SnapshotData;
 async fn append_entries(&mut self,rpc:AppendEntriesRequest<MetaConfig>,_:RPCOption)->Result<AppendResult<MetaConfig>,RPCError<MetaConfig>>{
  let reply=self.target().map_err(RPCError::Unreachable)?.append(&self.net.local,rpc.clone()).await.map_err(|e|RPCError::Unreachable(Unreachable::new(&e)))?;
  self.net.guard.validate_append_response(&rpc,&reply).map_err(|e|RPCError::Unreachable(Unreachable::new(&e)))?;Ok(reply)
 }
 async fn vote(&mut self,rpc:VoteRequest<MetaConfig>,_:RPCOption)->Result<VoteResponse<MetaConfig>,RPCError<MetaConfig>>{
  let reply=self.target().map_err(RPCError::Unreachable)?.vote(&self.net.local,rpc).await.map_err(|e|RPCError::Unreachable(Unreachable::new(&e)))?;
  self.net.guard.validate_vote_response(&reply).map_err(|e|RPCError::Unreachable(Unreachable::new(&e)))?;Ok(reply)
 }
 async fn pre_vote(&mut self,rpc:VoteRequest<MetaConfig>,_:RPCOption)->Result<VoteResponse<MetaConfig>,RPCError<MetaConfig>>{
  let reply=self.target().map_err(RPCError::Unreachable)?.pre_vote(&self.net.local,rpc).await.map_err(|e|RPCError::Unreachable(Unreachable::new(&e)))?;
  self.net.guard.validate_vote_response(&reply).map_err(|e|RPCError::Unreachable(Unreachable::new(&e)))?;Ok(reply)
 }
 async fn full_snapshot(&mut self,vote:VoteOf<MetaConfig>,snapshot:SnapshotOf<MetaConfig,Self::SnapshotData>,_:impl Future<Output=ReplicationClosed>+OptionalSend+'static,_:RPCOption)->Result<SnapshotResponse<MetaConfig>,StreamingError<MetaConfig>>{
  let target=self.target().map_err(StreamingError::Unreachable)?;
  let mut source=super::SnapshotTransferSource::prepare(snapshot.snapshot,2*1024*1024,65536).map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;
  let mut receive=target.begin_snapshot(&self.net.local,vote,snapshot.meta,source.manifest().to_vec(),source.artifact_bytes(),source.artifact_sha256())
      .await.map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;
  while let Some((offset,chunk))=source.next_chunk().map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?{
      receive=receive.write_chunk(offset,chunk).await.map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;
  }
  let reply=target.finish_snapshot(&self.net.local,receive).await.map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;
  self.net.guard.validate_snapshot_response(&reply).map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;Ok(reply)
 }
}
struct Root(PathBuf);
impl Drop for Root{fn drop(&mut self){let _=std::fs::remove_dir_all(&self.0);}}
fn private(path:&PathBuf){let mut b=std::fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;b.mode(0o700);}b.create(path).unwrap();}
fn initial_records(route:&MetaScopeRoute,t:InstantValue)->Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>{
 let scope=&route.scope_id;let g=1;
 let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
 let mut r=vec![
  (SnapshotFamily::State,state_model::route_key(g,scope).unwrap(),state_model::encode_route(route,1,0).unwrap()),
  (SnapshotFamily::State,state_model::clock_key(g,scope).unwrap(),state_model::encode_clock(shift(t,-5),0).unwrap()),
  (SnapshotFamily::State,state_model::receipt_budget_key(g,scope).unwrap(),budget.encode(0).unwrap())];
 r.extend(super::archive_fixture::records(route,shift(t,-5),&budget,0));
 for(id,expires)in [("live",shift(t,60)),("expired",shift(t,-1))]{
  let a=AnchorState{anchor:AnchorReceipt{execution_id:id.into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fencing_token:7,acquired_at:shift(t,-10),expires_at:expires},version:1,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None};
  r.push((SnapshotFamily::State,state_model::anchor_key(g,scope,id).unwrap(),a.encode(0).unwrap()));
  r.push((SnapshotFamily::Auxiliary,state_model::owner_index_key(g,scope,"owner","inc",id).unwrap(),OwnerIndex{token:7,version:1}.encode(0).unwrap()));
 }
 r.sort_by(|a,b|(a.0,a.1.as_slice()).cmp(&(b.0,b.1.as_slice())));
 for(_,key,_)in &mut r{*key=state_model::split_generation_key(key).unwrap().1.to_vec()}r
}
async fn make_node(root:&Root,node:u64,nodes:Arc<Mutex<BTreeMap<u64,Arc<FixtureIngress>>>>,blocked:Arc<AtomicBool>,authority:FixturePeerAuthority,route:&MetaScopeRoute,t:InstantValue,members:&Membership<u64,BasicNode>)->Arc<FixtureIngress>{
 let dir=root.0.join(format!("node-{node}"));private(&dir);let directory=GroupDirectory::new(&dir,std::ffi::OsStr::new("data")).unwrap();
 let placement=GroupPlacementIdentity{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),node_id:node,storage_generation:1};
 let membership=MembershipLimits{max_configs:4,max_voters_per_config:16,max_nodes:32,max_endpoint_bytes:256,max_payload_bytes:4096};
 let batch=BatchLimits::new(512,4096,3*1024*1024,32*1024*1024).unwrap();
 let entry=EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership,supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE};
 let apply=ApplyLimits{max_anchors:16,max_receipt_bytes:32768,scan_records:17,scan_bytes:1024*1024};
 let snapshot=SnapshotLimits{membership,supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE,max_manifest_bytes:65536,max_records:128,max_stream_bytes:2*1024*1024,max_key_bytes:2048,max_value_bytes:131072};
 let runtime=SnapshotRuntimeLimits{stage_records:16,stage_bytes:2*1024*1024,artifact_files:32,artifact_bytes:32*1024*1024,max_inactive_records:512,max_inactive_bytes:8*1024*1024,gc_records:16,gc_bytes:2*1024*1024,uniqueness_records:128,uniqueness_bytes:2*1024*1024};
 let permits=Arc::new(Semaphore::new(4));let(db,mut state)=StateMachine::create_new(&directory,&placement,batch,entry,apply,snapshot,runtime,permits.clone()).await.unwrap();
 // Exact verified recovery checkpoint common to these actual replicas. No raw state writes.
 let id=LogId::new(LeaderId{term:0,node_id:0},0);let m=StoredMembership::new(Some(id),members.clone());
 let seed=state.fixture_snapshot(Some(id),m,initial_records(route,t)).await.unwrap();state.install_snapshot(&seed.meta,seed.snapshot).await.unwrap();
 let log_limits=StoreLimits{batch,max_entries:128,max_bytes:8*1024*1024,page_entries:2,page_bytes:3*1024*1024,recovery_timeout:Duration::from_secs(60)};
 let codec=CanonicalLogCodec::new(entry);let mut logs=StoreAdapter::<MetaConfig,_>::open(db,codec,log_limits,permits).await.unwrap();
 // Restore exact log boundary of the same verified snapshot.
 logs.purge(id).await.unwrap();logs.save_committed(Some(id)).await.unwrap();
 let config=Arc::new(Config{cluster_name:"v17-readindex-qualification".into(),max_payload_entries:2,max_append_entries:Some(2),snapshot_max_chunk_size:65536,heartbeat_interval:50,election_timeout_min:150,election_timeout_max:300,..Default::default()}.validate().unwrap());
 let horizon=crate::live_horizon::LiveHorizon::new(1024,1024).unwrap();
 let local=authority.voters.get(&node).unwrap().clone();
 Arc::new(crate::node::PreparedGroup::prepare_owned(&placement,config,|guard,_|Ok(InProcess{nodes,blocked,local,guard}),logs,state,horizon).await.unwrap().run().bind_peer_authority(authority))
}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn actual_three_replica_readindex_same_state_and_partition(){
 let t=now().unwrap();let path=std::env::temp_dir().join(format!("pangrova-readindex-{}-{}",std::process::id(),SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));private(&path);let root=Root(std::fs::canonicalize(path).unwrap());
 let route=MetaScopeRoute{cluster_incarnation:b"read-index-fixture-cluster".to_vec(),group_id:b"read-index-fixture-group".to_vec(),scope_id:b"original-owner-scope".to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
 let nodes: BTreeMap<_,_>=(0..3u64).map(|id|(id,BasicNode{addr:format!("local-fixture-{id}")})).collect();
 let members=Membership::new(vec![BTreeSet::from([0,1,2])],nodes).unwrap();
 let authority=FixturePeerAuthority{voters:Arc::new((0..3u64).map(|id|(id,crate::peer::VerifiedPeer{
  placement:GroupPlacementIdentity{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),node_id:id,storage_generation:1},
  process_incarnation:format!("fixture-process-{id}").into_bytes(),role:crate::peer::PeerRole::Voter,membership_log_id:meta_protocol::storage_model::PersistedLogId{term:0,node_id:0,index:0}})).collect())};
 let nodes=Arc::new(Mutex::new(BTreeMap::new()));let blocked=Arc::new(AtomicBool::new(false));
 let mut running=Vec::new();for id in 0..3u64{let node=make_node(&root,id,nodes.clone(),blocked.clone(),authority.clone(),&route,t,&members).await;nodes.lock().unwrap().insert(id,node.clone());running.push(node);}
 for node in &running{node.wait_for_recovery(Duration::from_secs(15)).await.unwrap();}
 let copies:Vec<_>=running.iter().map(|node|node.qualification_raft()).collect();
 // Actual peer guard receives transport-authorized fixture identities; a
 // different group and a high vote are denied before either can reach Raft.
 let wrong={let mut p=authority.voters.get(&0).unwrap().clone();p.placement.group_id.push(1);p};
 let bad=VoteRequest::new(openraft::impls::Vote::new(2,0),None);
 assert!(running[1].vote(&wrong,bad).await.is_err());
 let extreme=VoteRequest::new(openraft::impls::Vote::new(u64::MAX,0),None);
 assert!(running[1].vote(authority.voters.get(&0).unwrap(),extreme).await.unwrap_err().to_string().contains("horizon exhausted"));
 let forged=VoteRequest::new(openraft::impls::Vote::new(2,2),None);
 assert!(running[1].vote(authority.voters.get(&0).unwrap(),forged).await.is_err());
 let leader=tokio::time::timeout(Duration::from_secs(15),async{loop{for node in &copies{if let Ok(Ok(_))=tokio::time::timeout(Duration::from_millis(300),node.ensure_linearizable(ReadPolicy::ReadIndex)).await{return node.clone()}}tokio::time::sleep(Duration::from_millis(50)).await;}}).await.expect("actual elected leader and fresh quorum");
 let grant=FixtureGrant{scope_id:route.scope_id.clone()};let calls=AtomicUsize::new(0);
 let req=|id:&str|ReadRequest{route:route.clone(),execution_id:id.into(),absolute_deadline:shift(now().unwrap(),5),minimum_applied_revision:Some(1)};
 assert_eq!(read_current(&leader,req("live"),None,&calls).await,ReadOutcome::Unavailable(ReadFailure::PermissionDenied));
 let wrong=FixtureGrant{scope_id:b"other".to_vec()};assert_eq!(read_current(&leader,req("live"),Some(&wrong),&calls).await,ReadOutcome::Unavailable(ReadFailure::PermissionDenied));assert_eq!(calls.load(Ordering::SeqCst),0);
 let live=read_current(&leader,req("live"),Some(&grant),&calls).await;assert!(matches!(live,ReadOutcome::Observation{live:Some(ref a),..} if a.fencing_token==7&&a.execution_id=="live"));
 for id in ["expired","absent"]{let result=read_current(&leader,req(id),Some(&grant),&calls).await;assert!(matches!(result,ReadOutcome::Observation{live:None,ref execution_id,..} if execution_id==id));}
 // Actual consensus client_write changes the same original live anchor;
 // subsequent fresh ReadIndex must observe the exact durable receipt.
 let accepted=now().unwrap();let intent=RenewOwnedIntent{scope_id:route.scope_id.clone(),operation_id:b"actual-readindex-renew".to_vec(),owner_id:"owner".into(),owner_incarnation:"inc".into(),lease_millis:120_000,absolute_deadline:shift(accepted,5)};
 let command=TypedCommand::RenewOwned(RenewOwnedCommand{archive_evidence:Some(super::archive_fixture::evidence(&route,shift(t,-5),&ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0})),route:route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:accepted,activation_version:1});
 let written=tokio::time::timeout(Duration::from_secs(5),leader.client_write(command)).await.unwrap().unwrap();
 let renewed=match written.response(){TypedResponse::RenewOwned{anchors,..}=>{assert_eq!(anchors.len(),1);anchors[0].clone()},v=>panic!("actual renewal did not commit: {v:?}")};
 assert_eq!(renewed.expires_at,shift(accepted,120));
 let mut after=req("live");after.minimum_applied_revision=Some(written.log_id().index);
 assert!(matches!(read_current(&leader,after,Some(&grant),&calls).await,ReadOutcome::Observation{live:Some(ref a),applied_revision,..} if a==&renewed&&applied_revision>=written.log_id().index));
 let mut stale=req("live");stale.route.owner_epoch+=1;assert_eq!(read_current(&leader,stale,Some(&grant),&calls).await,ReadOutcome::Unavailable(ReadFailure::StaleRoute));
 let mut future=req("live");future.minimum_applied_revision=Some(u64::MAX);assert_eq!(read_current(&leader,future,Some(&grant),&calls).await,ReadOutcome::Unavailable(ReadFailure::Unavailable));
 let mut expired=req("live");expired.absolute_deadline=shift(now().unwrap(),-1);assert_eq!(read_current(&leader,expired,Some(&grant),&calls).await,ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded));
 blocked.store(true,Ordering::SeqCst);let mut partition=req("live");partition.absolute_deadline=shift(now().unwrap(),1);
 assert!(matches!(read_current(&leader,partition,Some(&grant),&calls).await,ReadOutcome::Unavailable(ReadFailure::NoQuorum|ReadFailure::Unavailable|ReadFailure::DeadlineExceeded)));
 for node in &running{node.shutdown().await.unwrap();}nodes.lock().unwrap().clear();drop(leader);drop(copies);
}
