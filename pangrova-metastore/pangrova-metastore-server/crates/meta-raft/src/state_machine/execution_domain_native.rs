//! Actual physical StateMachine qualification: genuine Stage14 and each
//! original Stage16 scope, independently signed source bootstrap fixture,
//! actual selected catalog baseline, original root Coordinator actor,
//! and same global original execution owner. No unsigned authority rows.
use super::{StateMachine,ApplyLimits,SnapshotRuntimeLimits};
use super::root_recovery_local::tests::{self as root,QualifiedRootFixture};
use meta_storage::{GroupDb,Family,BatchLimits,GroupDirectory};
use meta_protocol::{
 command_model::{InstantValue,MetaScopeRoute,TypedCommand,TypedResponse},
 storage_model::{MembershipLimits,PersistedLogId},
 snapshot_model::{SnapshotLimits,SnapshotFamily},
 entry_model::EntryLimits,
 state_model::{self,ReceiptBudget,GroupPlacementIdentity,AnchorState,OwnerIndex},
 root_directory_model::{RootActorRole,RootActorEnrollment,EXECUTION_OWNER_SCOPE,SECURITY_SOURCE_PUBLICATION_SCOPE},
 root_actor_command::{RootActorIntent,RootActorChange,RootActorCommand},
 root_scope_model::{RootScopeSpec,RegistryProvisionPolicy},
 coordinator_model::{CoordinatorIdentity,CoordinatorRegistration,CoordinatorRegistryBudget,CoordinatorMembershipIntent,CoordinatorMembershipAction,CoordinatorMembershipCommand,CoordinatorFence,CoordinatorLifecycle,COORDINATOR_REGISTRY_SCOPE},
 coordinator_cache_baseline::CoordinatorCacheBaseline,
 execution_owner_model::{self,ExecutionOwnerBudget,ExecutionOwnerIntent,ExecutionAction,ExecutionOwnerCommand,ExecutionOwnerOutcome,ExecutionExpiryIndex,ExecutionProtection},
 receipt_archive_model::{ArchiveRoot,retention::{ArchiveRetentionPolicy,ArchiveAdmissionEvidence},transfer::ArchiveNamespace},
 immutable_root_ref::ObjectProvider,
 source_scope_policy::SourceScopePolicy,
 source_bootstrap_import::{SourceBootstrapImportPage,SourceBootstrapAction},
 source_bootstrap_receipt::SourceBootstrapEvidence,
 source_bootstrap_command::{SourceBootstrapIntent,SourceBootstrapCommand},
 source_publication_model::{SourceIntent,SourceAuthorityCommand,SourceOutcome},
 source_qualification_model::InstallCatalogConfigQualification,
};
use std::{sync::Arc,path::PathBuf,fs};
use openraft::storage::RaftStateMachine;
mod source_fixture_vectors;
fn hex(s:&str)->Vec<u8>{s.as_bytes().chunks_exact(2).map(|c|u8::from_str_radix(std::str::from_utf8(c).unwrap(),16).unwrap()).collect()}
fn generation(db:&GroupDb)->u64{state_model::decode_active_generation(&db.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).unwrap().unwrap()).unwrap()}
fn value(db:&GroupDb,f:Family,key:&[u8])->Vec<u8>{db.read(f,key).unwrap().unwrap()}
fn time(root:&QualifiedRootFixture,seconds:i64)->InstantValue{InstantValue{epoch_second:root.base.epoch_second+seconds,nano:root.base.nano}}
fn id(index:u64)->PersistedLogId{PersistedLogId{term:1,node_id:1,index}}
pub(crate) fn empty_evidence(db:&GroupDb,scope:&[u8])->ArchiveAdmissionEvidence{
 let g=generation(db);let (_,b)=ReceiptBudget::decode(&value(db,Family::State,&state_model::receipt_budget_key(g,scope).unwrap())).unwrap();
 let (_,p)=ArchiveRetentionPolicy::decode(&value(db,Family::State,&state_model::archive_retention_key(g,scope).unwrap())).unwrap();
 let l=p.limits(&b).unwrap();let(_,r)=ArchiveRoot::decode(&value(db,Family::State,&state_model::archive_root_key(g,scope).unwrap()),l).unwrap();r.empty_admission_evidence(l).unwrap()
}
/// Same complete physical snapshot envelope already used by the original
/// ReadIndex and streamed execution fixtures. The actual committed root
/// capacity + signed source policy lower bound is checked before provision.
pub(crate) const FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES:u64=64*1024*1024;
fn spec(policy:RegistryProvisionPolicy,prefix:&str,scope_hash:u8)->RootScopeSpec{
 RootScopeSpec{policy,receipt_budget:ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:32,max_bytes:1024*1024,used_count:0,used_bytes:0},
 archive_namespace:ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[scope_hash;32],key_prefix:prefix.into()},min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:1024*1024,max_leaf_bytes:8192}
}
/// Same genuine initial signed source policy used by the complete source
/// fixture, exposed only to the physical pending reservation test.
pub(crate) fn source_scope_fixture_spec()->RootScopeSpec{
 let(_,policy)=SourceScopePolicy::decode(&hex(source_fixture_vectors::POLICY)).unwrap();
 spec(RegistryProvisionPolicy::SecuritySourcePublication(policy),"fixture/source-archive",30)
}
async fn apply(sm:&StateMachine,root:&mut QualifiedRootFixture,command:TypedCommand)->TypedResponse{
 let mut entries=Vec::new();apply_replicated(sm,&[],&mut entries,root,command).await
}
async fn apply_replicated(sm:&StateMachine,copies:&[(GroupPlacementIdentity,&mut StateMachine)],entries:&mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,root:&mut QualifiedRootFixture,command:TypedCommand)->TypedResponse{
 let next=root.next_index;
 let mut states=vec![sm];states.extend(copies.iter().map(|(_,s)|&**s));
 let r=root::apply_replicated(&states,entries,next,command).await;root.next_index=next+1;r
}
/// RFC8032 public test seed; actual AWS-LC provider signs the exact new
/// original pending/cut bytes, never transplanting a signature from another
/// group/scope/commitment. No deployed key is involved.
pub(crate) fn fixture_sign(provider:&rustls::crypto::CryptoProvider,bytes:&[u8])->[u8;64]{
 let raw=hex("302e020100300506032b6570042204209d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
 let key=rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(raw));
 let signer=provider.key_provider.load_private_key(key).unwrap().choose_scheme(&[rustls::SignatureScheme::ED25519]).unwrap();
 signer.sign(bytes).unwrap().try_into().unwrap()
}
pub(crate) struct QualifiedExecutionFixture{pub root:QualifiedRootFixture,pub route:MetaScopeRoute,pub coordinator:CoordinatorFence,pub certificate:[u8;32],pub enrollment_revision:u64}
impl QualifiedExecutionFixture{
 pub(crate) fn command(&self,db:&GroupDb,op:&[u8],execution:&str,action:ExecutionAction,at:i64,deadline:i64)->TypedCommand{
  let intent=ExecutionOwnerIntent{operation_id:op.to_vec(),execution_id:execution.into(),owner:self.coordinator.clone(),absolute_deadline:time(&self.root,deadline),action};
  let command=ExecutionOwnerCommand::from_intent(&intent,self.route.clone(),self.certificate,self.enrollment_revision,time(&self.root,at),1,Some(empty_evidence(db,EXECUTION_OWNER_SCOPE))).unwrap();
  TypedCommand::ExecutionOwner(command)
 }
 pub(crate) async fn operation(&mut self,db:&GroupDb,sm:&StateMachine,op:&[u8],execution:&str,action:ExecutionAction,at:i64,deadline:i64)->TypedResponse{
  let command=self.command(db,op,execution,action,at,deadline);apply(sm,&mut self.root,command).await
 }
 pub(crate) async fn operation_replicated(&mut self,db:&GroupDb,sm:&StateMachine,copies:&[(GroupPlacementIdentity,&mut StateMachine)],entries:&mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,op:&[u8],execution:&str,action:ExecutionAction,at:i64,deadline:i64)->TypedResponse{
  let command=self.command(db,op,execution,action,at,deadline);apply_replicated(sm,copies,entries,&mut self.root,command).await
 }
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn qualify_execution_domain(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,root:QualifiedRootFixture,member:MembershipLimits,snapshot:SnapshotLimits,apply_limits:ApplyLimits,provider:&rustls::crypto::CryptoProvider)->QualifiedExecutionFixture{
 let mut entries=Vec::new();qualify_execution_domain_replicated(db,sm,place,&mut [],&mut entries,root,member,snapshot,apply_limits,provider).await
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn qualify_execution_domain_replicated(db:&GroupDb,sm:&mut StateMachine,place:&GroupPlacementIdentity,copies:&mut [(GroupPlacementIdentity,&mut StateMachine)],entries:&mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,root:QualifiedRootFixture,member:MembershipLimits,snapshot:SnapshotLimits,apply_limits:ApplyLimits,provider:&rustls::crypto::CryptoProvider)->QualifiedExecutionFixture{
 qualify_execution_domain_replicated_with_receipts(db,sm,place,copies,entries,root,member,snapshot,apply_limits,provider,32).await
}
#[allow(clippy::too_many_arguments)]
#[inline(never)]
pub(crate) fn qualify_execution_domain_replicated_with_receipts<'a,'b:'a>(db:&'a GroupDb,sm:&'a mut StateMachine,place:&'a GroupPlacementIdentity,copies:&'a mut [(GroupPlacementIdentity,&'b mut StateMachine)],entries:&'a mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,mut root:QualifiedRootFixture,member:MembershipLimits,snapshot:SnapshotLimits,apply_limits:ApplyLimits,provider:&'a rustls::crypto::CryptoProvider,receipt_count:u64)->::std::pin::Pin<Box<dyn ::std::future::Future<Output=QualifiedExecutionFixture>+Send+'a>>{Box::pin(async move{
 // Use the earlier independent actual typed source fixture bytes. The
 // original authority bodies are controlled fixture data, not cloud audit
 // evidence. Every current pending signature is freshly verified here.
 let (_,policy)=SourceScopePolicy::decode(&hex(source_fixture_vectors::POLICY)).unwrap();
 // The old 16 MiB fixture rejected the very first real source provision.
 // Prove the reason against the actual selected signed root reservation,
 // exact signed source domain/watch maxima and canonical recovery slots,
 // even before the remaining mandatory source proof/control rows.
 let g=generation(db);let(_,group_capacity)=meta_protocol::root_scope_model::GroupScopeCapacity::decode(&value(db,Family::State,&meta_protocol::root_scope_model::group_capacity_key(g).unwrap())).unwrap();
 let source_spec=spec(RegistryProvisionPolicy::SecuritySourcePublication(policy.clone()),"fixture/source-archive",30);
 let(_,recovery_bytes)=meta_protocol::snapshot_install_grant::scope_recovery_capacity(SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap();
 let source_lower_bound=group_capacity.reserved_bytes.checked_add(policy.maximum_bytes).and_then(|v|v.checked_add(policy.initial_watch().ok()?.max_bytes)).and_then(|v|v.checked_add(recovery_bytes)).and_then(|v|v.checked_add(source_spec.receipt_budget.max_bytes)).unwrap();
 assert!(source_lower_bound>16*1024*1024,"old physical stream bound must be insufficient: {source_lower_bound}");
 assert!(source_lower_bound<=group_capacity.max_bytes&&group_capacity.max_bytes<=snapshot.max_stream_bytes,"complete signed source capacity must fit the physical fixture");
 let mut page=SourceBootstrapImportPage::decode(&hex(source_fixture_vectors::PAGE)).unwrap();
 let (_,mut config)=InstallCatalogConfigQualification::decode(&hex(source_fixture_vectors::CONFIG)).unwrap();
 let pending=root::begin_scope_replicated(db,sm,place,copies,entries,&mut root,source_spec,b"create-source".to_vec()).await;
 let g=generation(db);let actor_raw=value(db,Family::State,&meta_protocol::root_directory_model::actor_enrollment_key(g,[7;32]).unwrap());
 let(_,actor)=RootActorEnrollment::decode(&actor_raw).unwrap();let process=meta_protocol::root_directory_model::RootActorProcess::for_actor(&actor).unwrap();
 let process_raw=value(db,Family::State,&process.key(g).unwrap());
 let transport_actor=meta_protocol::source_transport_model::SourceTransportActor::from_selected(&RootActorRole::Administrator,root.route.clone(),root.route.clone(),&pending.route,[7;32],&actor_raw,&process_raw,id(root.next_index-1)).unwrap();
 let mut command=SourceAuthorityCommand{transport_actor,route:pending.route.clone(),operation_id:b"catalog-config".to_vec(),absolute_deadline:time(&root,200),intent:SourceIntent::QualifyCatalogConfig(config.clone()),intent_sha256:[0;32],observed_at:time(&root,4),activation_version:1,archive_evidence:Some(empty_evidence(db,SECURITY_SOURCE_PUBLICATION_SCOPE))};
 config.administrator_certificate_sha256=[7;32];config.administrator_enrollment_revision=1;
 config.verify(&policy,provider).unwrap();command.intent=SourceIntent::QualifyCatalogConfig(config);command.intent_sha256=command.digest().unwrap();
 assert!(matches!(apply_replicated(sm,copies,entries,&mut root,TypedCommand::SourceAuthority(command)).await,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::CatalogConfigQualified{..})));
 page.pending=pending.clone();page.policy_sha256=policy.commitment().unwrap();page.signature=fixture_sign(provider,&page.canonical_signed_body().unwrap());
 page.verify(&pending,&policy,id(root.next_index-1),provider).unwrap();
 let intent=SourceBootstrapIntent{administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:time(&root,200),target_route:pending.route.clone(),action:SourceBootstrapAction::ImportPage(page.clone())};
 let cmd=SourceBootstrapCommand::from_intent(&intent,root.route.clone(),time(&root,4),1,Some(empty_evidence(db,SECURITY_SOURCE_PUBLICATION_SCOPE))).unwrap();
 assert!(matches!(apply_replicated(sm,copies,entries,&mut root,TypedCommand::SourceBootstrap(cmd)).await,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::BootstrapPage{..})));
 let mut evidence=SourceBootstrapEvidence{pending:pending.clone(),observed_cut:id(root.next_index-1),policy_sha256:policy.commitment().unwrap(),verified_original_authority:policy.initial_authority.clone(),signer_key:page.signer_key,signature:[1;64]};
 evidence.signature=fixture_sign(provider,&evidence.canonical_signed_body().unwrap());evidence.verify(&pending,&policy,id(root.next_index-1),provider).unwrap();
 let complete=SourceBootstrapIntent{action:SourceBootstrapAction::VerifyComplete(evidence),..intent};
 let cmd=SourceBootstrapCommand::from_intent(&complete,root.route.clone(),time(&root,4),1,Some(empty_evidence(db,SECURITY_SOURCE_PUBLICATION_SCOPE))).unwrap();
 assert!(matches!(apply_replicated(sm,copies,entries,&mut root,TypedCommand::SourceBootstrap(cmd)).await,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::BootstrapComplete{..})));
 let source=root::finish_scope_replicated(db,sm,place,copies,entries,member,snapshot,&mut root,pending).await;
 let pending=root::begin_scope_replicated(db,sm,place,copies,entries,&mut root,spec(RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget{max_lease_ms:60_000,max_members:4,max_retired:8,max_credentials:12,max_bytes:256*1024,members:0,retired:0,credentials:0,bytes:0}),"fixture/coord-archive",31),b"create-coordinator".to_vec()).await;
 let registry=root::finish_scope_replicated(db,sm,place,copies,entries,member,snapshot,&mut root,pending).await;
 let mut execution_spec=spec(RegistryProvisionPolicy::ExecutionOwner(ExecutionOwnerBudget{max_anchors:8,max_protections:16,max_windows:16,max_windows_per_execution:4,max_bytes:1024*1024,max_lease_millis:60_000,anchors:0,protections:0,windows:0,bytes:0}),"fixture/execution-archive",32);execution_spec.receipt_budget.max_count=receipt_count;
 let pending=root::begin_scope_replicated(db,sm,place,copies,entries,&mut root,execution_spec,b"create-execution".to_vec()).await;
 let route=root::finish_scope_replicated(db,sm,place,copies,entries,member,snapshot,&mut root,pending).await;
 let cert=[13;32];let identity=CoordinatorIdentity{coordinator_id:"execution-coordinator".into(),incarnation:"execution-inc".into()};
 let mut scopes=vec![registry.scope_id.clone(),source.scope_id.clone(),route.scope_id.clone()];scopes.sort();
 let enrollment=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:place.cluster_incarnation.clone(),certificate_sha256:cert,role:RootActorRole::Coordinator,logical_id:identity.coordinator_id.clone(),process_incarnation:identity.incarnation.clone(),worker_admission_domain_id:None,root_authority_epoch:root.route.authority_epoch,registry_authority_epoch:registry.authority_epoch,active:true,allowed_scopes:scopes};
 let intent=RootActorIntent{operation_id:b"enroll-execution-coordinator".to_vec(),administrator_certificate:[7;32],administrator_revision:1,absolute_deadline:time(&root,200),change:RootActorChange::Enroll(enrollment)};
 let cmd=RootActorCommand{route:root.route.clone(),intent_sha256:intent.digest().unwrap(),intent,observed_at:time(&root,4),activation_version:1,archive_evidence:Some(root.evidence.clone())};
 let enroll=match apply_replicated(sm,copies,entries,&mut root,TypedCommand::RootActor(cmd)).await{TypedResponse::RootActor(r)=>r,other=>panic!("actual root Coordinator enrollment {other:?}")};
 let registration=CoordinatorRegistration{identity,host:"coordinator".into(),http_port:9000,capabilities:None};
 let intent=CoordinatorMembershipIntent{operation_id:b"register-coordinator".to_vec(),certificate_sha256:cert,enrollment_revision:enroll.applied_revision,absolute_deadline:time(&root,200),action:CoordinatorMembershipAction::Register{registration:registration.clone(),expected:None,lease_millis:60_000}};
 let cmd=CoordinatorMembershipCommand::from_intent(&intent,registry.clone(),time(&root,4),1,Some(empty_evidence(db,COORDINATOR_REGISTRY_SCOPE))).unwrap();
 let registered=match apply_replicated(sm,copies,entries,&mut root,TypedCommand::CoordinatorMembership(cmd)).await{TypedResponse::CoordinatorMembership(r)=>r,other=>panic!("actual registered Coordinator {other:?}")};
 assert_eq!(registered.lifecycle,CoordinatorLifecycle::Registered);
 let applied=id(root.next_index-1);let g=generation(db);
 let roster={let view=db.read_view().unwrap();meta_state_machine::catalog_baseline_scan::scan_current_catalogs(&view,g,applied,apply_limits.scan_bytes,|descriptor,_|{assert_eq!(descriptor.name,"lake");Ok(())}).unwrap()};
 assert_eq!(roster.count,1);
 let wm=meta_protocol::watch_model::WatchWatermark::decode(&value(db,Family::State,&meta_protocol::watch_model::watermark_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap())).unwrap();
 let baseline=CoordinatorCacheBaseline{catalog_route:source,applied,generation:g,activation_version:1,newest:wm.newest,registration_revision:registered.static_revision,registration_sha256:registered.static_sha256,catalog_count:roster.count,catalog_roster_sha256:roster.digest};
 let intent=CoordinatorMembershipIntent{operation_id:b"mark-ready-coordinator".to_vec(),action:CoordinatorMembershipAction::MarkReady{expected:registered.fence.clone(),baseline},..intent};
 let cmd=CoordinatorMembershipCommand::from_intent(&intent,registry,time(&root,4),1,Some(empty_evidence(db,COORDINATOR_REGISTRY_SCOPE))).unwrap();
 let ready=match apply_replicated(sm,copies,entries,&mut root,TypedCommand::CoordinatorMembership(cmd)).await{TypedResponse::CoordinatorMembership(r)=>r,other=>panic!("actual qualified Coordinator {other:?}")};
 assert_eq!(ready.lifecycle,CoordinatorLifecycle::Ready);
 for(_,copy)in copies.iter(){assert_eq!(copy.qualification_records().await.unwrap(),sm.qualification_records().await.unwrap());}
 QualifiedExecutionFixture{root,route,coordinator:ready.fence,certificate:cert,enrollment_revision:enroll.applied_revision}
})}
struct Temp(PathBuf);impl Drop for Temp{fn drop(&mut self){fs::remove_dir_all(&self.0).unwrap();}}
#[tokio::test]
async fn actual_root_and_ordinary_global_tokens_and_authenticated_bulk_renewal(){
 let folder=std::env::temp_dir().join(format!("meta-v17-execution-native-{}",std::process::id()));let mut dir=fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;dir.mode(0o700);}dir.create(&folder).unwrap();let temp=Temp(fs::canonicalize(folder).unwrap());
 let directory=GroupDirectory::new(&temp.0,std::ffi::OsStr::new("db")).unwrap();
 let place=GroupPlacementIdentity{cluster_incarnation:b"actual-execution-fixture".to_vec(),group_id:b"root".to_vec(),node_id:1,storage_generation:1};
 let member=MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
 let features=1|4|8|32|64|128|256;
 let entry=EntryLimits{max_entry_payload_bytes:4*1024*1024+256,max_command_bytes:4*1024*1024,membership:member,supported_features:features};
 let batch=BatchLimits::new(4096,16384,entry.max_encoded_entry_bytes().unwrap(),128*1024*1024).unwrap();
 let apply_limits=ApplyLimits{max_anchors:8,max_receipt_bytes:32768,scan_records:32,scan_bytes:8*1024*1024};
 let snapshot=SnapshotLimits{membership:member,supported_features:features,max_manifest_bytes:8192,max_records:8192,max_stream_bytes:FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,max_key_bytes:16375,max_value_bytes:4*1024*1024};
 let runtime=SnapshotRuntimeLimits{stage_records:16,stage_bytes:8*1024*1024,artifact_files:32,artifact_bytes:256*1024*1024,max_inactive_records:16384,max_inactive_bytes:128*1024*1024,gc_records:16,gc_bytes:8*1024*1024,uniqueness_records:8192,uniqueness_bytes:usize::try_from(FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES).unwrap()};
 let provider=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let (db,mut sm)=StateMachine::create_new(&directory,&place,batch,entry,apply_limits,snapshot,runtime,Arc::new(tokio::sync::Semaphore::new(2)),provider.clone()).await.unwrap();
 let initial=root::qualify_initial_root(&db,&mut sm,&place,member,apply_limits,snapshot).await;
 let mut f=qualify_execution_domain(&db,&mut sm,&place,initial,member,snapshot,apply_limits,&provider).await;
 let acquire=match f.operation(&db,&sm,b"acquire", "ordinary-execution",ExecutionAction::AcquireFresh{lease_millis:20_000},4,30).await{TypedResponse::ExecutionOwner(r)=>r,other=>panic!("actual ordinary execution acquisition {other:?}")};
 let ExecutionOwnerOutcome::Anchor{anchor,..}=acquire.outcome else{panic!("actual anchor receipt")};assert!(anchor.fencing_token>f.root.actor.actor.fencing_token);
 let renewal=match f.operation(&db,&sm,b"renew", "",ExecutionAction::RenewOwned{lease_millis:20_000},5,20).await{TypedResponse::ExecutionOwner(r)=>r,other=>panic!("actual atomic renewal {other:?}")};
 assert!(matches!(&renewal.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.len()==1&&anchors[0].execution_id==anchor.execution_id&&anchors[0].fencing_token==anchor.fencing_token));
 assert_eq!(f.operation(&db,&sm,b"renew","",ExecutionAction::RenewOwned{lease_millis:20_000},6,20).await,TypedResponse::ExecutionOwner(renewal.clone()));
 // Canonical exact reverse and eligibility index are updated to match the
 // forged ordinary anchor. The only defect is global duplicate root token.
 let before=sm.applied_state().await.unwrap();let original=sm.qualification_records().await.unwrap();let mut forged=original.clone();
 let key=state_model::authoritative_anchor_key(1,&anchor.execution_id).unwrap();
 let row=forged.iter_mut().find(|(family,k,_)|*family==SnapshotFamily::State&&k.as_slice()==&key[9..]).unwrap();
 let(ar,mut primary)=AnchorState::decode(&row.2).unwrap();primary.anchor.fencing_token=f.root.actor.actor.fencing_token;row.2=primary.encode(ar).unwrap();
 let key=state_model::authoritative_owner_index_key(1,&primary.anchor.owner_id,&primary.anchor.owner_incarnation,&primary.anchor.execution_id).unwrap();
 let row=forged.iter_mut().find(|(family,k,_)|*family==SnapshotFamily::Auxiliary&&k.as_slice()==&key[9..]).unwrap();row.2=OwnerIndex{token:primary.anchor.fencing_token,version:primary.version}.encode(ar).unwrap();
 let key=execution_owner_model::protection_key(1,&primary.anchor.execution_id).unwrap();
 let (pr,protection)=ExecutionProtection::decode(&forged.iter().find(|(family,k,_)|*family==SnapshotFamily::State&&k.as_slice()==&key[9..]).unwrap().2).unwrap();
 let expected=ExecutionExpiryIndex::for_selected(&primary,ar,&protection,pr).unwrap().unwrap();
 let key=execution_owner_model::expiry_key(1,primary.anchor.expires_at,&primary.anchor.execution_id).unwrap();
 forged.iter_mut().find(|(family,k,_)|*family==SnapshotFamily::Auxiliary&&k.as_slice()==&key[9..]).unwrap().2=expected.encode().unwrap();
 let next=super::snapshot_admin_qualification::id(before.0.as_ref().unwrap().index+1);
 let denied=match sm.fixture_snapshot(Some(next),before.1.clone(),forged).await{Ok(s)=>sm.install_snapshot(&s.meta,s.snapshot).await.unwrap_err(),Err(e)=>e};
 assert!(denied.to_string().contains("snapshot duplicate globally issued execution fencing token"),"{denied}");assert_eq!(sm.applied_state().await.unwrap(),before);assert_eq!(sm.qualification_records().await.unwrap(),original);
 drop(sm);drop(db);
}
