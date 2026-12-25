//! Actual native single-voter ReadIndex and original controlled immutable
//! provider bytes. Each external range is independently checked by the same
//! real reverse authority. The Java SDK/mTLS provider gate is separate.
use super::*;
use meta_protocol::{receipt_archive_model::{ArchiveRoot,ArchiveLeaf,ReceiptKind,control::{ArchiveAction,ArchiveControlCommand,ArchiveControlOutcome},retention::ArchiveRetentionPolicy,transfer::{ArchiveAuthority,ArchiveTransferState,SlotKind,ProviderIdentity,ProviderAdmission},safety::FixedRetentionEvidence,index_pages::{self,WitnessedArchiveReader,WitnessProofBuilder,WitnessProofSource,OriginalReadWitness,OriginalReadUse,ReadNext}},immutable_index_pages::{PathReadLimits,OriginalIndexReader},immutable_root_ref::{ImmutableObjectRef,ImmutableObjectTarget},storage_model::{CodecError,PersistedLogId},state_model::{self,ReceiptBudget},snapshot_admin_role::{RoleIntent,RoleAction,ScopedAdminRoleCommand,AdminOutcome,INSTALL,RETENTION},scope_recovery_slots::ScopedArchiveAuthority,scope_recovery_release::{ScopeRecoveryQualified,scope_recovery_qualified_key}};
use meta_storage::Family;
use sha2::{Digest,Sha256};
use std::sync::{OnceLock,Weak};
type RootGroup=crate::node::RunningGroup;
fn sha(v:&[u8])->[u8;32]{Sha256::digest(v).into()}
#[derive(Clone)]
struct ProofBytes(Vec<u8>);
impl WitnessProofSource for ProofBytes{
 fn len(&self)->u64{self.0.len()as u64}fn sha256(&self)->[u8;32]{sha(&self.0)}
 fn open_reader(&self)->Result<Box<dyn io::Read+Send>,CodecError>{Ok(Box::new(io::Cursor::new(self.0.clone())))}
}
struct ProofBuilder{root:[u8;32],count:usize,raw:Vec<u8>,budget:PathReadLimits}
impl WitnessProofBuilder for ProofBuilder{
 fn append(&mut self,bytes:&[u8],next:ReadNext)->Result<(),CodecError>{if self.count>=self.budget.max_page_reads{return Err(CodecError::Bounds)}index_pages::write_witness_ancestor(bytes,&next,&mut self.raw)?;self.count+=1;Ok(())}
 fn source(&self)->Result<Box<dyn WitnessProofSource>,CodecError>{let mut bytes=Vec::new();index_pages::write_witness_header(self.root,self.count,&mut bytes)?;bytes.extend(&self.raw);Ok(Box::new(ProofBytes(bytes)))}
}
struct ActualClock(Mutex<InstantValue>);
impl TrustedReadClock for ActualClock{fn now(&self)->io::Result<InstantValue>{Ok(*self.0.lock().unwrap())}}
struct ActualColdProvider{
 root:OnceLock<Weak<RootGroup>>,placement:GroupPlacementIdentity,objects:Vec<(ImmutableObjectRef,Vec<u8>)>,permits:Arc<Semaphore>,reads:AtomicUsize,corrupt:AtomicBool,clock:Arc<ActualClock>,rollback_at:AtomicUsize,
}
/// Retain one same physical provider fixture. Session never accepts arbitrary
/// targets, and every exact read invokes actual selected reverse ReadIndex.
struct ActualColdAuthority(Arc<ActualColdProvider>);
impl super::super::SnapshotArchiveAuthority for ActualColdAuthority{
 fn provider_io_permits(&self)->Arc<Semaphore>{self.0.permits.clone()}
 fn open_receipt_admission(&self,target:&GroupPlacementIdentity,selected:super::super::ReceiptAdmissionSelection,deadline:ReadDeadline,clock:Arc<super::super::ReceiptAdmissionObservationClock>)->io::Result<Box<dyn WitnessedArchiveReader+Send>>{
  if target!=&self.0.placement{return Err(error("different physical cold owner"))}
  Ok(Box::new(ColdSession{owner:self.0.clone(),selected,deadline,clock,rt:tokio::runtime::Handle::current()}))
 }
 fn open(&self,_:&GroupPlacementIdentity,_:&crate::peer::VerifiedPeer,_:&meta_protocol::snapshot_model::SnapshotManifest,_:ReadDeadline)->io::Result<Box<dyn super::super::SnapshotArchiveSession>>{Err(error("no snapshot fallback in cold fixture"))}
 fn open_root_recovery(&self,_:&GroupPlacementIdentity,_:&crate::peer::VerifiedPeer,_:&meta_protocol::snapshot_model::SnapshotManifest,_:ReadDeadline)->io::Result<Box<dyn super::super::RootRecoveryArchiveSession>>{Err(error("no backup fallback in cold fixture"))}
 fn open_floor_recovery(&self,_:&GroupPlacementIdentity,_:&super::super::LocalRootRecoveryIdentity,_:&meta_protocol::group_recovery_floor::GroupRecoveryFloor,_:ReadDeadline)->io::Result<Box<dyn super::super::RootRecoveryArchiveSession>>{Err(error("no floor fallback in cold fixture"))}
}
struct ColdSession{owner:Arc<ActualColdProvider>,selected:super::super::ReceiptAdmissionSelection,deadline:ReadDeadline,clock:Arc<super::super::ReceiptAdmissionObservationClock>,rt:tokio::runtime::Handle}
impl WitnessedArchiveReader for ColdSession{
 fn new_witness(&mut self,root:[u8;32],budget:PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{if self.selected.archive.root_commitment()?!=root{return Err(CodecError::Inconsistent)}Ok(Box::new(ProofBuilder{root,count:0,raw:Vec::new(),budget}))}
 fn read_exact(&mut self,object:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{
  let OriginalReadUse::Range{offset,length}=usage else{return Err(CodecError::Inconsistent)};
  let root=self.owner.root.get().and_then(Weak::upgrade).ok_or(CodecError::Inconsistent)?;
  let intent=self.selected.request.intent.as_ref();let operation=intent.operation_id()?;let digest=intent.intent_sha256()?;
  let body=Arc::new(ProofBytes(intent.encode_body()?));let mut raw=Vec::new();use std::io::Read;
  witness.open_reader()?.take(OriginalReadWitness::maximum_stream_bytes(self.selected.path_budget())?).read_to_end(&mut raw).map_err(|_|CodecError::Inconsistent)?;
  let proof=Arc::new(ProofBytes(raw));if proof.len()!=witness.len()||proof.sha256()!=witness.sha256(){return Err(CodecError::Inconsistent)}
  let claim=super::super::ReceiptAdmissionRangeClaim{root_route:self.selected.root_route.clone(),scope_route:self.selected.request.route.clone(),purpose:intent.purpose(),kind:intent.purpose().kind(),operation_id:operation,intent_sha256:digest,user_certificate:self.selected.request.user_certificate,actor_sha256:self.selected.actor_sha256,original_deadline:intent.absolute_deadline(),root_commitment:self.selected.archive.root_commitment()?,expected_applied:self.selected.archive.applied,original:object.clone(),absolute_deadline:self.deadline.absolute_deadline(),required_through:self.selected.required_through().map_err(|_|CodecError::Inconsistent)?,offset,length,intent_length:body.len(),intent_body_sha256:body.sha256(),witness_length:proof.len(),witness_sha256:proof.sha256()};
  let verify=||self.rt.block_on(root.verify_receipt_admission_range(claim.clone(),body.clone(),proof.clone(),[5;32],[4;32],self.deadline,self.clock.clone())).map_err(|_|CodecError::Inconsistent);
  verify()?;
  let(_,bytes)=self.owner.objects.iter().find(|(r,_)|r==object).ok_or(CodecError::Inconsistent)?;let start=usize::try_from(offset).map_err(|_|CodecError::Bounds)?;let end=usize::try_from(offset.checked_add(length).ok_or(CodecError::Bounds)?).map_err(|_|CodecError::Bounds)?;
  let mut bytes=bytes.get(start..end).ok_or(CodecError::Bounds)?.to_vec();let number=self.owner.reads.fetch_add(1,Ordering::SeqCst)+1;
  if self.owner.corrupt.load(Ordering::SeqCst)&&!bytes.is_empty(){bytes[0]^=1}
  let rollback=self.owner.rollback_at.load(Ordering::SeqCst)==number;
  if rollback{let mut wall=self.owner.clock.0.lock().unwrap();*wall=shift(*wall,2);}
  verify()?;
  if rollback{let mut wall=self.owner.clock.0.lock().unwrap();*wall=shift(*wall,-1);}
  Ok(bytes)
 }
}
struct Empty;
impl OriginalIndexReader for Empty{fn read_original(&mut self,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{Err(CodecError::Inconsistent)}}
fn target(transfer:&ArchiveTransferState,kind:SlotKind,bytes:&[u8])->ImmutableObjectTarget{ImmutableObjectTarget{provider:transfer.namespace.provider,scope_sha256:transfer.namespace.scope_sha256,object_key:transfer.next_key(kind).unwrap(),size_bytes:bytes.len()as i64,content_sha256:sha(bytes)}}
fn object(target:&ImmutableObjectTarget,version:&str)->ImmutableObjectRef{ImmutableObjectRef{provider:target.provider,scope_sha256:target.scope_sha256,object_key:target.object_key.clone(),size_bytes:target.size_bytes,content_sha256:target.content_sha256,version_id:version.into()}}
fn updated(reply:TypedResponse){assert!(matches!(reply,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Updated{..},..}),"{reply:?}")}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn actual_cold_original_receipt_readindex_replay_absence_and_foreign_denial(){let future=boxed();assert!(std::mem::size_of_val(&future)<=64);future.await}
#[inline(never)]fn boxed()->std::pin::Pin<Box<dyn Future<Output=()>+Send>>{Box::pin(body())}
#[inline(never)]async fn body(){
 let wall=now().unwrap();let path=std::env::temp_dir().join(format!("pangrova-cold-admission-{}-{}",std::process::id(),SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));private(&path);let root_dir=Root(std::fs::canonicalize(path).unwrap());
 let place=GroupPlacementIdentity{cluster_incarnation:b"cold-admission-fixture-cluster".to_vec(),group_id:b"cold-admission-fixture-group".to_vec(),node_id:1,storage_generation:1};
 let crypto=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let(db,mut sm,permits)=make_physical(&root_dir,&place,crypto.clone()).await;
 let(_,entry,apply,snapshot,_)=fixture_limits();
 let(initial,mut entries)=root_fixture::qualify_initial_root_replicated_at(&db,&mut sm,&place,&mut [],entry.membership,apply,snapshot,shift(wall,-10)).await;
 let mut f=domain::qualify_execution_domain_replicated(&db,&mut sm,&place,&mut [],&mut entries,initial,entry.membership,snapshot,apply,&crypto).await;
 let base=f.root.base;let route=f.route.clone();let g=state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap();
 let get=|family,key:&[u8]|db.read(family,key).unwrap().unwrap();let scope=EXECUTION_OWNER_SCOPE;
 let budget=ReceiptBudget::decode(&get(Family::State,&state_model::receipt_budget_key(g,scope).unwrap())).unwrap().1;
 let policy_key=state_model::archive_retention_key(g,scope).unwrap();let root_key=state_model::archive_root_key(g,scope).unwrap();let transfer_key=state_model::archive_transfer_key(g,scope).unwrap();
 let p_raw=get(Family::State,&policy_key);let policy=ArchiveRetentionPolicy::decode(&p_raw).unwrap().1;let limits=policy.limits(&budget).unwrap();
 let q=ScopeRecoveryQualified::decode(&get(Family::State,&scope_recovery_qualified_key(g,scope).unwrap())).unwrap();let directory=meta_protocol::root_directory_model::ScopeRoute::decode(&get(Family::State,&root_directory_model::scope_key(g,scope).unwrap())).unwrap();
 let applied=PersistedLogId::decode(&get(Family::HardState,state_model::LAST_APPLIED_KEY)).unwrap();let witness=ScopedArchiveAuthority::from_selected(&q,&directory,&policy,&budget,applied).unwrap();
 let root_actor=f.root.actor.clone();let issue=ScopedAdminRoleCommand::new(RoleIntent{route:route.clone(),issuer_credential:root_actor.credential_sha256,expected_role:None,deadline:shift(base,200),action:RoleAction::IssueScopedArchive{actor:root_actor.actor.clone(),capabilities:INSTALL|RETENTION,expires_at:shift(base,200),witness,expected_policy_sha256:sha(&p_raw)}},shift(base,4),1).unwrap();
 let TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=apply_fixture(&sm,&[],&mut entries,&mut f,TypedCommand::SnapshotArchiveAdminRole(issue)).await else{panic!("actual scoped cold archive role")};
 let actor=ArchiveAuthority{actor:root_actor.actor,credential_sha256:root_actor.credential_sha256,scoped_role_sha256:record_sha256};
 let acquire=f.operation_replicated(&db,&sm,&[],&mut entries,b"cold-acquire","cold-anchor",ExecutionAction::AcquireFresh{lease_millis:60_000},4,100).await;assert!(matches!(acquire,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::Anchor{..})));
 let original=f.command(&db,b"cold-old","",ExecutionAction::RenewOwned{lease_millis:60_000},4,6);
 let TypedCommand::ExecutionOwner(c)=&original else{panic!("exact execution intent")};let old_intent=c.intent().unwrap();
 let TypedResponse::ExecutionOwner(old)=apply_fixture(&sm,&[],&mut entries,&mut f,original).await else{panic!("original terminal receipt")};assert!(matches!(&old.outcome,ExecutionOwnerOutcome::RenewedOwned{..}));
 let raw=get(Family::Auxiliary,&state_model::receipt_key(g,scope,b"cold-old").unwrap());
 let backup=root_fixture::qualify_floor_advance_replicated(&db,&mut sm,&place,&mut [],&mut entries,entry.membership,snapshot,&mut f.root,shift(base,8),shift(base,200),shift(base,300),shift(base,200),&[]).await;
 let control=|action|{
  let policy_raw=get(Family::State,&policy_key);let root=ArchiveRoot::decode(&get(Family::State,&root_key),limits).unwrap().1;
  TypedCommand::ArchiveControl(ArchiveControlCommand::new(route.clone(),1,shift(base,8),root.commitment(limits).unwrap(),sha(&policy_raw),&actor,&action,limits).unwrap())
 };
 for action in [ArchiveAction::IssueSafetyBarrier{backup},ArchiveAction::AdvanceWatermark]{let cmd=control(action);updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);}
 let transfer=||ArchiveTransferState::decode(&get(Family::State,&transfer_key),limits.max_object_bytes).unwrap().1;
 let receipt_target=target(&transfer(),SlotKind::Receipt,&raw);let receipt_object=object(&receipt_target,"original-cold-receipt-v1");let sequence=transfer().highwater+1;
 for action in [ArchiveAction::Begin{operation_id:b"cold-old".to_vec(),target:receipt_target},ArchiveAction::Start{sequence,kind:SlotKind::Receipt,absolute_deadline:shift(base,90)}]{let cmd=control(action);updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);}
 let provider_raw=get(Family::State,&root_directory_model::actor_enrollment_key(g,[5;32]).unwrap());let(rev,provider_actor)=RootActorEnrollment::decode(&provider_raw).unwrap();let process=root_directory_model::RootActorProcess::for_actor(&provider_actor).unwrap();let provider=ProviderIdentity{certificate_sha256:[5;32],enrollment_revision:rev,enrollment_sha256:sha(&provider_raw),process_sha256:sha(&get(Family::State,&process.key(g).unwrap()))};
 let retention=|o:&ImmutableObjectRef|FixedRetentionEvidence::from_provider_observation(o,shift(base,8),shift(base,200),shift(base,300),limits.max_object_bytes).unwrap();
 let first=transfer();let slot=&first.active.receipt().unwrap().receipt;let started=slot.start_log().unwrap();let claim_id=first.receipt_provider_claim_id(sequence,SlotKind::Receipt,started,&provider,limits.max_object_bytes).unwrap();
 let cmd=control(ArchiveAction::ProviderAdmit{sequence,kind:SlotKind::Receipt,start_log:started,provider:provider.clone(),claim_id});updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);
 let admitted=PersistedLogId::decode(&get(Family::HardState,state_model::LAST_APPLIED_KEY)).unwrap();let claim=ProviderAdmission{start_log:started,admitted_log:admitted,provider:provider.clone(),claim_id};
 for action in [ArchiveAction::Acknowledge{sequence,kind:SlotKind::Receipt,claim,original:receipt_object.clone()},ArchiveAction::Confirm{sequence,kind:SlotKind::Receipt,original:receipt_object.clone(),observed_sha256:sha(&raw),retention:retention(&receipt_object)}]{let cmd=control(action);updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);}
 let root=ArchiveRoot::decode(&get(Family::State,&root_key),limits).unwrap().1;let leaf=ArchiveLeaf{scope_id:scope.to_vec(),operation_id:b"cold-old".to_vec(),kind:ReceiptKind::ExecutionOwner,intent_sha256:old.intent_sha256,absolute_deadline:old.absolute_deadline,applied_revision:old.applied_revision,object:receipt_object.clone(),offset:0,length:raw.len()as u64,receipt_sha256:sha(&raw)};
 let path=index_pages::read_path(&root,&transfer(),scope,b"cold-old",&mut Empty,limits,PathReadLimits{max_page_reads:1,max_total_bytes:meta_protocol::immutable_index_pages::MAX_PAGE_BYTES as u64}).unwrap();let page=index_pages::prepare_page(&root,&path,&leaf,limits).unwrap();let index_target=target(&transfer(),SlotKind::Index,&page);let index_object=object(&index_target,"original-cold-index-v1");
 for action in [ArchiveAction::ReserveIndex{sequence,leaf:leaf.clone(),path:path.clone(),target:index_target},ArchiveAction::Start{sequence,kind:SlotKind::Index,absolute_deadline:shift(base,90)}]{let cmd=control(action);updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);}
 let next=transfer();let started=next.active.receipt().unwrap().index.as_ref().unwrap().start_log().unwrap();let claim_id=next.receipt_provider_claim_id(sequence,SlotKind::Index,started,&provider,limits.max_object_bytes).unwrap();
 let cmd=control(ArchiveAction::ProviderAdmit{sequence,kind:SlotKind::Index,start_log:started,provider:provider.clone(),claim_id});updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);
 let admitted=PersistedLogId::decode(&get(Family::HardState,state_model::LAST_APPLIED_KEY)).unwrap();let claim=ProviderAdmission{start_log:started,admitted_log:admitted,provider,claim_id};
 for action in [ArchiveAction::Acknowledge{sequence,kind:SlotKind::Index,claim,original:index_object.clone()},ArchiveAction::Confirm{sequence,kind:SlotKind::Index,original:index_object.clone(),observed_sha256:sha(&page),retention:retention(&index_object)}]{let cmd=control(action);updated(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await);}
 let cmd=control(ArchiveAction::Retire{sequence,leaf,path,index:index_object.clone()});assert!(matches!(apply_fixture(&sm,&[],&mut entries,&mut f,cmd).await,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::Retired{..},..}));
 assert!(db.read(Family::Auxiliary,&state_model::receipt_key(g,scope,b"cold-old").unwrap()).unwrap().is_none());
 let actual_clock=Arc::new(ActualClock(Mutex::new(now().unwrap())));let controlled=Arc::new(ActualColdProvider{root:OnceLock::new(),placement:place.clone(),objects:vec![(receipt_object,raw),(index_object,page)],permits:Arc::new(Semaphore::new(2)),reads:AtomicUsize::new(0),corrupt:AtomicBool::new(false),clock:actual_clock.clone(),rollback_at:AtomicUsize::new(usize::MAX)});
 let authority=FixturePeerAuthority{voters:Arc::new([(place.node_id,crate::peer::VerifiedPeer{placement:place.clone(),process_incarnation:b"fixture-node-inc".to_vec(),role:crate::peer::PeerRole::Voter,membership_log_id:PersistedLogId{term:0,node_id:1,index:0}})].into_iter().collect())};
 let nodes=Arc::new(Mutex::new(BTreeMap::new()));let blocked=Arc::new(AtomicBool::new(false));let running=make_node(place.clone(),db,sm,permits,nodes.clone(),blocked,authority,&entries,crypto,Arc::new(ActualColdAuthority(controlled.clone())),actual_clock.clone()).await;nodes.lock().unwrap().insert(place.node_id,running.clone());
 let group=running.qualification_group();assert!(controlled.root.set(Arc::downgrade(&group)).is_ok());running.wait_for_recovery(Duration::from_secs(15)).await.unwrap();
 let raft=running.qualification_raft();tokio::time::timeout(Duration::from_secs(15),async{loop{if raft.ensure_linearizable(ReadPolicy::ReadIndex).await.is_ok(){break}tokio::time::sleep(Duration::from_millis(25)).await;}}).await.unwrap();
 let deadline=||{let now=actual_clock.now().unwrap();ReadDeadline::start(now,shift(now,4)).unwrap()};let digest=old_intent.digest().unwrap();
 let current=group.resolve_execution_owner(route.clone(),old_intent.clone(),digest,f.certificate,deadline(),actual_clock.clone()).await.unwrap();assert!(matches!(current,super::super::ExecutionOperationStatus::Receipt(r) if r==old));
 assert_eq!(controlled.reads.load(Ordering::SeqCst),2);
 let before=controlled.reads.load(Ordering::SeqCst);assert!(group.resolve_execution_owner(route.clone(),old_intent.clone(),digest,[99;32],deadline(),actual_clock.clone()).await.is_err());assert_eq!(controlled.reads.load(Ordering::SeqCst),before);
 let mut new_intent=old_intent.clone();new_intent.operation_id=b"cold-new".to_vec();new_intent.absolute_deadline=shift(actual_clock.now().unwrap(),4);let new_digest=new_intent.digest().unwrap();
 let absent=group.resolve_execution_owner(route.clone(),new_intent.clone(),new_digest,f.certificate,deadline(),actual_clock.clone()).await.unwrap();assert!(matches!(absent,super::super::ExecutionOperationStatus::KnownMissing{..}));
 assert_eq!(controlled.reads.load(Ordering::SeqCst),before+1);
 controlled.corrupt.store(true,Ordering::SeqCst);assert!(group.resolve_execution_owner(route.clone(),old_intent.clone(),digest,f.certificate,deadline(),actual_clock.clone()).await.is_err());
 controlled.corrupt.store(false,Ordering::SeqCst);
 let before=controlled.reads.load(Ordering::SeqCst);controlled.rollback_at.store(before+1,Ordering::SeqCst);
 assert!(group.resolve_execution_owner(route.clone(),old_intent.clone(),digest,f.certificate,deadline(),actual_clock.clone()).await.is_err());
 assert_eq!(controlled.reads.load(Ordering::SeqCst),before+1,"rollback above initial but below latest original range forbids second SDK I/O");
 {let mut wall=actual_clock.0.lock().unwrap();*wall=shift(*wall,1);}
 let before=controlled.reads.load(Ordering::SeqCst);controlled.rollback_at.store(before+2,Ordering::SeqCst);
 assert!(group.resolve_execution_owner(route.clone(),old_intent.clone(),digest,f.certificate,deadline(),actual_clock.clone()).await.is_err());
 assert_eq!(controlled.reads.load(Ordering::SeqCst),before+2,"original range bytes never escape after latest final clock rollback");
 {let mut wall=actual_clock.0.lock().unwrap();*wall=shift(*wall,1);}
 controlled.rollback_at.store(usize::MAX,Ordering::SeqCst);
 // Carry the exact completed cold proof's own accumulated clock into
 // the sole actual proposal owner; a rollback above the initial sample
 // but below the final sample must fail before physical append.
 new_intent.absolute_deadline=shift(actual_clock.now().unwrap(),4);
 let request=super::super::ReceiptAdmissionRequest{route:route.clone(),user_certificate:f.certificate,intent:Arc::new(meta_protocol::receipt_admission_intent::ReceiptAdmissionIntent::Execution{intent:new_intent.clone(),resolve:false})};
 let original_deadline=deadline();
 let cold=group.cold_receipt_admission(request,original_deadline,actual_clock.clone()).await.unwrap();
 assert!(matches!(cold.decision,meta_protocol::receipt_archive_model::retention::AdmissionDecision::ProvenNewOperation));
 {let mut wall=actual_clock.0.lock().unwrap();*wall=shift(*wall,2);}
 let (bounded,accumulated,observed)=cold.finish_timing(original_deadline).unwrap();
 let command=meta_protocol::execution_owner_model::ExecutionOwnerCommand::from_intent(&new_intent,route.clone(),f.certificate,cold.selected.actor.enrollment_revision,observed,cold.selected.archive.activation_version,cold.evidence).unwrap();
 let physical_before=running.qualification_capacity().await.unwrap();
 {let mut wall=actual_clock.0.lock().unwrap();*wall=shift(*wall,-1);}
 assert!(group.submit_root_control_command(TypedCommand::ExecutionOwner(command),bounded,accumulated).await.is_err());
 assert_eq!(running.qualification_capacity().await.unwrap(),physical_before,"rollback after verified cold absence must not append a mutation");
 {let mut wall=actual_clock.0.lock().unwrap();*wall=shift(*wall,1);}
 new_intent.operation_id=b"cold-after-rollback-new".to_vec();new_intent.absolute_deadline=shift(actual_clock.now().unwrap(),4);let new_digest=new_intent.digest().unwrap();
 let result=group.mutate_execution_owner(route,new_intent,new_digest,f.certificate,deadline(),actual_clock.clone()).await.unwrap();assert!(matches!(result,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::RenewedOwned{..})));
 drop(group);drop(raft);running.shutdown().await.unwrap();nodes.lock().unwrap().clear();
}
