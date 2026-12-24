//! Qualification only: actual OpenRaft ReadIndex and the same native state
//! machine. Transport is in-process loopback between three actual Raft nodes;
//! this is not deployed peer transport or production actor authorization.
use super::{StateMachine,SnapshotData,ApplyLimits,SnapshotRuntimeLimits,read_deadline::ReadDeadline,current_anchor_read::{ReadRequest,ReadFailure,ReadOutcome,read_current_anchor,TrustedReadClock}};
use crate::{codec::{MetaConfig},store_adapter::{StoreAdapter,StoreLimits,CanonicalLogCodec}};
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue,AnchorReceipt,RenewOwnedIntent,RenewOwnedCommand,TypedCommand,TypedResponse,FEATURE_RENEW_OWNED},entry_model::EntryLimits,snapshot_model::{SnapshotFamily,SnapshotLimits},state_model::{self,AnchorState,OwnerIndex,ReceiptBudget,GroupPlacementIdentity},storage_model::{MembershipLimits}};
use meta_storage::{BatchLimits,GroupDirectory};
use openraft::{Raft,ReadPolicy,RaftNetworkFactory,RaftNetworkV2,OptionalSend,Config,LogId,StoredMembership,impls::{BasicNode,Membership,leader_id_adv::LeaderId},storage::{RaftStateMachine,RaftLogStorage,IOFlushed},entry::RaftEntry,type_config::TypeConfigExt,network::RPCOption,raft::{AppendEntriesRequest,AppendResult,VoteRequest,VoteResponse,SnapshotResponse},errors::{RPCError,Unreachable,StreamingError,ReplicationClosed},type_config::alias::{VoteOf,SnapshotOf,EntryOf}};
use std::{collections::{BTreeMap,BTreeSet},sync::{Arc,Mutex,atomic::{AtomicBool,AtomicUsize,Ordering}},future::Future,io,path::PathBuf,time::{Duration,SystemTime,UNIX_EPOCH}};
use tokio::sync::Semaphore;
type Node=Raft<MetaConfig,StateMachine>;
fn error(v:impl std::fmt::Display)->io::Error{io::Error::other(v.to_string())}
fn now()->io::Result<InstantValue>{let d=SystemTime::now().duration_since(UNIX_EPOCH).map_err(error)?;Ok(InstantValue{epoch_second:i64::try_from(d.as_secs()).map_err(error)?,nano:d.subsec_micros()*1000})}
fn shift(t:InstantValue,secs:i64)->InstantValue{InstantValue{epoch_second:t.epoch_second.checked_add(secs).unwrap(),nano:t.nano}}
// Only the qualification fixture creates this capability. Actual server must
// authenticate the original system actor and scope, not trust a caller field.
struct FixtureGrant{scope_id:Vec<u8>}
struct FixtureClock;
impl TrustedReadClock for FixtureClock{fn now(&self)->io::Result<InstantValue>{now()}}
async fn read_current(raft:&Node,request:ReadRequest,grant:Option<&FixtureGrant>,barriers:&AtomicUsize)->ReadOutcome{
 let Some(g)=grant else{return ReadOutcome::Unavailable(ReadFailure::PermissionDenied)};
 if g.scope_id!=request.route.scope_id{return ReadOutcome::Unavailable(ReadFailure::PermissionDenied)}
 let Ok(start)=now()else{return ReadOutcome::Unavailable(ReadFailure::Unavailable)};
 let Ok(deadline)=ReadDeadline::start(start,request.absolute_deadline)else{return ReadOutcome::Unavailable(ReadFailure::DeadlineExceeded)};
 barriers.fetch_add(1,Ordering::SeqCst);read_current_anchor(raft,request,deadline,Arc::new(FixtureClock)).await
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
  let mut source=snapshot.snapshot.prepare_transfer(2*1024*1024,65536).map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;
  let t=now().map_err(|e|StreamingError::Unreachable(Unreachable::new(&e)))?;
  let absolute=InstantValue{epoch_second:t.epoch_second+30,nano:t.nano};
  let deadline=crate::state_machine::read_deadline::ReadDeadline::start_recovery(t,absolute,std::time::Duration::from_secs(30)).unwrap();
  let mut receive=target.begin_snapshot(&self.net.local,vote,snapshot.meta,source.manifest().to_vec(),source.artifact_bytes(),source.artifact_sha256(),deadline,Arc::new(FixtureClock))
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

// This controlled group hosts THREE committed scope budgets, each with
// 32 stable-node grants + scoped admin role, plus root/registry authority
// rosters. The old 128-record/2MiB one-scope fixture quota was insufficient.
// Original production complete-capacity admission remains unchanged.
const FIXTURE_GROUP_RECORDS:u64=256;
const FIXTURE_GROUP_BYTES:u64=4*1024*1024;
fn authority_records(route:&MetaScopeRoute,t:InstantValue)->Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>{
 use meta_protocol::{coordinator_model as cm,root_directory_model as rd,storage_model::PersistedLogId};
 let g=1;let mut r=Vec::new();
 let mut local_routes=Vec::new();
 for scope in [rd::ROOT_DIRECTORY_SCOPE,cm::COORDINATOR_REGISTRY_SCOPE]{
  let mut b=route.clone();b.scope_id=scope.to_vec();
  let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
  r.extend([(SnapshotFamily::State,state_model::route_key(g,scope).unwrap(),state_model::encode_route(&b,1,1).unwrap()),(SnapshotFamily::State,state_model::clock_key(g,scope).unwrap(),state_model::encode_clock(shift(t,-5),1).unwrap()),(SnapshotFamily::State,state_model::receipt_budget_key(g,scope).unwrap(),budget.encode(1).unwrap())]);
  r.extend(super::archive_fixture::records(&b,shift(t,-5),&budget,1));local_routes.push(b);
 }
 let start=r.len();
 let desc=rd::GroupDescriptor{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),replica_nodes:(0..3u64).map(|n|rd::ReplicaNode{placement:GroupPlacementIdentity{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),node_id:n,storage_generation:1},voter:true,failure_domain:format!("zone-{n}"),peer_endpoint:format!("local-fixture-{n}"),peer_certificate_sha256:[(n+1) as u8;32],process_incarnation:format!("fixture-process-{n}").into_bytes()}).collect(),voter_configs:vec![vec![0,1,2]],membership_log_id:PersistedLogId{term:0,node_id:0,index:0},minimum_distinct_voter_domains:3,capability_set:FEATURE_RENEW_OWNED|cm::FEATURE_COORDINATOR|rd::FEATURE_ROOT_DIRECTORY|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|128};
 r.push((SnapshotFamily::State,rd::group_key(g,&route.group_id).unwrap(),desc.encode(1).unwrap()));
 for b in local_routes.iter().chain(std::iter::once(route)){
  let covering=if b.scope_id==rd::ROOT_DIRECTORY_SCOPE||b.scope_id==cm::COORDINATOR_REGISTRY_SCOPE{rd::CoverageRange::SingletonSystem}else{rd::CoverageRange::Bounded{lower:b"a".to_vec(),upper:b"z".to_vec()}};
  let row=rd::ScopeRoute{cluster_incarnation:b.cluster_incarnation.clone(),stable_scope_id:b.scope_id.clone(),parent_id:None,coverage:covering,home_group_id:b.group_id.clone(),owner_epoch:b.owner_epoch,directory_revision:b.directory_revision,authority_epoch:b.authority_epoch,state:rd::RouteState::Active,transfer_id:None};
  r.push((SnapshotFamily::State,rd::scope_key(g,&b.scope_id).unwrap(),row.encode().unwrap()));
 }
 for (cert,id,active) in [([11;32],"current-coordinator",true),([12;32],"terminal-coordinator",true),([13;32],"revoked-coordinator",false)]{
  let actor=rd::RootActorEnrollment{cluster_incarnation:route.cluster_incarnation.clone(),certificate_sha256:cert,role:rd::RootActorRole::Coordinator,logical_id:id.into(),process_incarnation:"instance".into(),worker_admission_domain_id:None,root_authority_epoch:1,registry_authority_epoch:1,active,allowed_scopes:vec![route.scope_id.clone()]};
  r.push((SnapshotFamily::State,rd::actor_enrollment_key(g,cert).unwrap(),actor.encode(1).unwrap()));
  let index=rd::RootActorProcess::for_actor(&actor).unwrap();r.push((SnapshotFamily::State,index.key(g).unwrap(),index.encode(1).unwrap()));
 }
 let admin=rd::RootActorEnrollment{cluster_incarnation:route.cluster_incarnation.clone(),certificate_sha256:[15;32],role:rd::RootActorRole::Administrator,logical_id:"fixture-admin".into(),process_incarnation:"fixture-admin-inc".into(),worker_admission_domain_id:None,root_authority_epoch:1,registry_authority_epoch:1,active:true,allowed_scopes:vec![rd::ROOT_DIRECTORY_SCOPE.to_vec()]};
 r.push((SnapshotFamily::State,rd::actor_enrollment_key(g,admin.certificate_sha256).unwrap(),admin.encode(1).unwrap()));let index=rd::RootActorProcess::for_actor(&admin).unwrap();r.push((SnapshotFamily::State,index.key(g).unwrap(),index.encode(1).unwrap()));
 let bytes=r[start..].iter().map(|x|(x.1.len()+x.2.len()) as u64).sum();
 let db=rd::DirectoryBudget{max_groups:3,max_scopes:8,max_transfers:8,max_actors:8,max_bytes:128*1024,groups:1,scopes:3,transfers:0,actors:4,bytes};
 r.push((SnapshotFamily::State,rd::directory_budget_key(g).unwrap(),db.encode(1).unwrap()));
 // Explicit fixture history seeds the canonical snapshot only. It does not
 // qualify the independent signed fresh-node Genesis/Ready transport.
 let initial=meta_protocol::root_genesis::RootGenesisBody{group:desc.clone(),admin,directory_budget:rd::DirectoryBudget{groups:0,scopes:0,transfers:0,actors:0,bytes:0,..db.clone()},receipt_budget:ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0},max_group_records:FIXTURE_GROUP_RECORDS,max_group_bytes:FIXTURE_GROUP_BYTES,unreleased_max_log_entries:128,unreleased_max_log_bytes:8*1024*1024,clock:shift(t,-5),archive_namespace:meta_protocol::receipt_archive_model::transfer::ArchiveNamespace{provider:meta_protocol::immutable_root_ref::ObjectProvider::S3,scope_sha256:[7;32],key_prefix:"fixture/archive".into()},min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:1024*1024,max_leaf_bytes:8192};
 let genesis=PersistedLogId{term:0,node_id:0,index:1};let release=PersistedLogId{term:0,node_id:0,index:2};
 let membership=meta_protocol::storage_model::PersistedStoredMembership{log_id:Some(desc.membership_log_id),membership:meta_protocol::storage_model::PersistedMembership{configs:desc.voter_configs.clone(),nodes:desc.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}};
 let limits=MembershipLimits{max_configs:4,max_voters_per_config:16,max_nodes:32,max_endpoint_bytes:256,max_payload_bytes:4096};
 let marker=meta_protocol::root_genesis::RootGenesisCommitment{signed_manifest_sha256:[23;32],root_genesis_sha256:initial.digest().unwrap(),initial_membership_sha256:<[u8;32]>::from(<sha2::Sha256 as sha2::Digest>::digest(membership.encode(limits).unwrap())),unreleased_max_log_entries:initial.unreleased_max_log_entries,unreleased_max_log_bytes:initial.unreleased_max_log_bytes,committed_at:Some(genesis),ready:None,retention_released:None};
 let proof=meta_protocol::root_genesis::RootGenesisReadyProof{acks:desc.replica_nodes.iter().map(|n|meta_protocol::root_genesis::RootGenesisAppliedAck{node_id:n.placement.node_id,storage_generation:n.placement.storage_generation,process_incarnation:n.process_incarnation.clone(),peer_certificate_sha256:n.peer_certificate_sha256,signed_manifest_sha256:marker.signed_manifest_sha256,root_genesis_sha256:marker.root_genesis_sha256,initial_membership_sha256:marker.initial_membership_sha256,genesis_applied:genesis,local_applied:genesis}).collect()};
 let history=meta_protocol::root_genesis::RootGenesisHistory{marker:meta_protocol::root_genesis::RootGenesisCommitment{ready:Some(meta_protocol::root_genesis::RootGenesisReadyMark{proof_sha256:proof.digest().unwrap(),ready_at:release}),..marker},canonical_genesis:initial.canonical_bytes().unwrap(),canonical_ready:Some(proof.canonical_bytes().unwrap()),canonical_release:None};
 r.push((SnapshotFamily::State,meta_protocol::root_genesis::root_genesis_history_key(g).unwrap(),history.encode().unwrap()));
 r.push((SnapshotFamily::State,meta_protocol::receipt_archive_model::root_backup::root_backup_key(g).unwrap(),meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::empty().encode(1).unwrap()));
 let start=r.len();
 let millis=|time:InstantValue|time.epoch_second*1000+i64::from(time.nano/1_000_000);
 for (cert,id,terminal) in [([11;32],"current-coordinator",false),([12;32],"terminal-coordinator",true)]{
  let identity=cm::CoordinatorIdentity{coordinator_id:id.into(),incarnation:"instance".into()};let fence=cm::CoordinatorFence{identity:identity.clone(),generation:1,token:1};
  let cell=cm::CoordinatorMembershipCell{member:cm::CoordinatorMember{registration:cm::CoordinatorRegistration{identity:identity.clone(),host:"localhost".into(),http_port:8080,capabilities:None},fence:fence.clone(),lifecycle:if terminal{cm::CoordinatorLifecycle::Retired}else{cm::CoordinatorLifecycle::Ready},registered_at_ms:millis(shift(t,-10)),last_heartbeat_ms:millis(shift(t,-6)),expires_at:shift(t,60),version:1,registration_revision:1,invalidation_watermark:Some(1),invalidation_qualified:true},enrollment:cm::CoordinatorEnrollment{cluster_incarnation:route.cluster_incarnation.clone(),authority_epoch:1,enrollment_revision:1,certificate_sha256:cert}};
  r.push((SnapshotFamily::State,cm::member_key(g,id).unwrap(),cell.encode(1).unwrap()));
  let c=cm::CoordinatorCredentialIndex{certificate_sha256:cert,fence:fence.clone(),retired:terminal};
  r.push((SnapshotFamily::Auxiliary,cm::credential_key(g,cert).unwrap(),c.encode(1).unwrap()));
  if terminal{let tomb=cm::RetiredCoordinatorIdentity{fence,certificate_sha256:cert,retired_revision:1};r.push((SnapshotFamily::Auxiliary,cm::retired_key(g,&identity).unwrap(),tomb.encode().unwrap()));}
 }
 let bytes=r[start..].iter().map(|x|(x.1.len()+x.2.len()) as u64).sum();
 let cb=cm::CoordinatorRegistryBudget{max_lease_ms:120000,max_members:4,max_retired:4,max_credentials:8,max_bytes:65536,members:2,retired:1,credentials:2,bytes};
 r.push((SnapshotFamily::State,cm::registry_budget_key(g).unwrap(),cb.encode(1).unwrap()));
 for(_,key,_)in &mut r{*key=state_model::split_generation_key(key).unwrap().1.to_vec()}r
}
async fn make_node(root:&Root,node:u64,nodes:Arc<Mutex<BTreeMap<u64,Arc<FixtureIngress>>>>,blocked:Arc<AtomicBool>,authority:FixturePeerAuthority,route:&MetaScopeRoute,t:InstantValue,members:&Membership<u64,BasicNode>)->Arc<FixtureIngress>{
 let dir=root.0.join(format!("node-{node}"));private(&dir);let directory=GroupDirectory::new(&dir,std::ffi::OsStr::new("data")).unwrap();
 let placement=GroupPlacementIdentity{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),node_id:node,storage_generation:1};
 let membership=MembershipLimits{max_configs:4,max_voters_per_config:16,max_nodes:32,max_endpoint_bytes:256,max_payload_bytes:4096};
 let batch=BatchLimits::new(512,4096,3*1024*1024,32*1024*1024).unwrap();
 let entry=EntryLimits{max_entry_payload_bytes:2*1024*1024+256,max_command_bytes:2*1024*1024,membership,supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|meta_protocol::coordinator_model::FEATURE_COORDINATOR|meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY|meta_protocol::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT};
 let apply=ApplyLimits{max_anchors:16,max_receipt_bytes:32768,scan_records:17,scan_bytes:1024*1024};
 let snapshot=SnapshotLimits{membership,supported_features:FEATURE_RENEW_OWNED|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE|meta_protocol::coordinator_model::FEATURE_COORDINATOR|meta_protocol::root_directory_model::FEATURE_ROOT_DIRECTORY|meta_protocol::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT,max_manifest_bytes:65536,max_records:FIXTURE_GROUP_RECORDS,max_stream_bytes:FIXTURE_GROUP_BYTES,max_key_bytes:2048,max_value_bytes:512*1024};
 let runtime=SnapshotRuntimeLimits{stage_records:16,stage_bytes:2*1024*1024,artifact_files:32,artifact_bytes:32*1024*1024,max_inactive_records:512,max_inactive_bytes:8*1024*1024,gc_records:16,gc_bytes:2*1024*1024,uniqueness_records:FIXTURE_GROUP_RECORDS as usize,uniqueness_bytes:FIXTURE_GROUP_BYTES as usize};
 // Reuse actual canonical maximum grant/role calculation, not a guessed
 // per-row count. Include all three committed receipt quotas and the
 // original bounded root/registry authority rosters. The complete actual
 // selected snapshot install below independently verifies all remaining
 // state/archive/history bytes and exact counters.
 let scope_reserve=[route.scope_id.as_slice(),meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE,
    meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE].into_iter()
    .map(|s|meta_protocol::snapshot_install_grant::scope_recovery_capacity(s).unwrap())
    .fold((0u64,0u64),|(count,bytes),(n,b)|(count+n,bytes+b));
 // Exact scope recovery reserve itself is 99 rows. Receipt budgets add
 // 24 rows; root+registry authority budgets add 51 rows (root permanent
 // process index consumes its own original actor slot).
 let mandatory_records=scope_reserve.0+3*8+35+16;
 let mandatory_bytes=scope_reserve.1+3*65536+128*1024+65536;
 assert_eq!(scope_reserve.0,99);assert!(mandatory_records>128);
 assert!(mandatory_records<snapshot.max_records&&mandatory_bytes<snapshot.max_stream_bytes);
 let permits=Arc::new(Semaphore::new(4));let(db,mut state)=StateMachine::create_new(&directory,&placement,batch,entry,apply,snapshot,runtime,permits.clone()).await.unwrap();
 // Exact verified recovery checkpoint common to these actual replicas. No raw state writes.
 let id=LogId::new(LeaderId{term:0,node_id:0},0);let m=StoredMembership::new(Some(id),members.clone());
 let id=LogId::new(LeaderId{term:0,node_id:0},2);let mut records=initial_records(route,t);records.extend(authority_records(route,t));records.sort_by(|a,b|(a.0,a.1.as_slice()).cmp(&(b.0,b.1.as_slice())));let history_key=meta_protocol::root_genesis::root_genesis_history_key(1).unwrap();
 let history=records.iter().find(|(family,key,_)|*family==SnapshotFamily::State&&key.as_slice()==&history_key[9..])
    .map(|(_,_,bytes)|meta_protocol::root_genesis::RootGenesisHistory::decode(bytes).unwrap()).expect("same exact controlled root history");
 let seed=state.fixture_snapshot(Some(id),m.clone(),records).await.unwrap();state.install_snapshot(&seed.meta,seed.snapshot).await.unwrap();
 let log_limits=StoreLimits{batch,max_entries:128,max_bytes:8*1024*1024,page_entries:2,page_bytes:3*1024*1024,recovery_timeout:Duration::from_secs(60)};
 let codec=CanonicalLogCodec::new(entry);let mut logs=StoreAdapter::<MetaConfig,_>::open(db,codec,log_limits,permits).await.unwrap();
 // Controlled root history is Ready but not retention-released. Preserve
 // exact physical entries 0..2 from that same canonical fixture. Purging
 // here would violate the actual root recovery retention barrier.
 let initial=history.marker.committed_at.expect("controlled genesis log id");
 let ready=history.marker.ready.as_ref().expect("controlled Ready log id").ready_at;
 let genesis=meta_protocol::root_genesis::RootGenesisCommand{canonical_body:history.canonical_genesis};
 let readiness=meta_protocol::root_genesis::RootGenesisReadyCommand{canonical_proof:history.canonical_ready.expect("controlled Ready proof")};
 let entries=[EntryOf::<MetaConfig>::new_membership(m.log_id().clone().unwrap(),members.clone()),
    EntryOf::<MetaConfig>::new_normal(crate::codec::log_to_library(initial),TypedCommand::RootGenesis(genesis)),
    EntryOf::<MetaConfig>::new_normal(crate::codec::log_to_library(ready),TypedCommand::RootGenesisReady(readiness))];
 let (tx,rx)=MetaConfig::oneshot::<io::Result<()>>();
 logs.append(entries,IOFlushed::signal(tx)).await.unwrap();rx.await.unwrap().unwrap();
 logs.save_committed(Some(id)).await.unwrap();
 assert!(logs.purge(id).await.is_err());
 let config=Arc::new(Config{cluster_name:"v17-readindex-qualification".into(),max_payload_entries:2,max_append_entries:Some(2),snapshot_max_chunk_size:65536,heartbeat_interval:50,election_timeout_min:150,election_timeout_max:300,..Default::default()}.validate().unwrap());
 let horizon=crate::live_horizon::LiveHorizon::new(1024,1024).unwrap();
 let local=authority.voters.get(&node).unwrap().clone();
 let expected=crate::codec::stored_from_library(&m);
 let archive=Arc::new(super::snapshot_install_qualification::DenySnapshotAuthority);
 let recovery=crate::node::GroupRecoveryRuntime{placement:placement.clone(),clock:Arc::new(FixtureClock),authority:archive.clone(),
   local:super::LocalRootRecoveryIdentity{process_incarnation:local.process_incarnation.clone(),certificate_sha256:[(node+1) as u8;32]},recovery_timeout:Duration::from_secs(30)};
 Arc::new(crate::node::PreparedGroup::prepare_owned(&placement,config,|guard,_|Ok(InProcess{nodes,blocked,local,guard}),logs,state,horizon,recovery).await.unwrap()
    .authorize_existing(&expected).unwrap().run().bind_peer_authority(authority,archive))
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
 // Actual same-co-located root, registry and target apply state. The same
 // read path performs each fresh quorum barrier, not the test-only grant.
 let auth=|id:&str,cert:[u8;32]|{let request=req(id);let deadline=super::read_deadline::ReadDeadline::start(now().unwrap(),request.absolute_deadline).unwrap();super::authority_read::read_authorized_current_anchor(&leader,&leader,&leader,request,cert,deadline,Arc::new(FixtureClock))};
 assert!(matches!(auth("live",[11;32]).await,ReadOutcome::Observation{live:Some(ref a),..} if a.fencing_token==7));
 assert!(matches!(auth("absent",[11;32]).await,ReadOutcome::Observation{live:None,..}));
 for cert in [[12;32],[13;32],[14;32]]{assert_eq!(auth("live",cert).await,ReadOutcome::Unavailable(ReadFailure::PermissionDenied));}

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
 blocked.store(true,Ordering::SeqCst);assert!(matches!(auth("live",[11;32]).await,ReadOutcome::Unavailable(ReadFailure::NoQuorum|ReadFailure::Unavailable|ReadFailure::DeadlineExceeded)));let mut partition=req("live");partition.absolute_deadline=shift(now().unwrap(),1);
 assert!(matches!(read_current(&leader,partition,Some(&grant),&calls).await,ReadOutcome::Unavailable(ReadFailure::NoQuorum|ReadFailure::Unavailable|ReadFailure::DeadlineExceeded)));
 for node in &running{node.shutdown().await.unwrap();}nodes.lock().unwrap().clear();drop(leader);drop(copies);
}
