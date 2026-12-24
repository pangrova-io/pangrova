//! Controlled canonical root directory bootstrap fixture only. Actual scoped
//! admin role and install grants are created by the one real TypedCommand
//! state-machine stream, never seeded directly.
use super::StateMachine;
use crate::codec::MetaConfig;
use meta_protocol::{command_model::{MetaScopeRoute,AnchorReceipt,InstantValue,TypedCommand,TypedResponse},state_model::{self,GroupPlacementIdentity,AnchorState,OwnerIndex,ReceiptBudget},snapshot_model::SnapshotFamily,storage_model::PersistedLogId,root_directory_model::{self,RootActorEnrollment,RootActorRole,GroupDescriptor,ReplicaNode,CoverageRange,ScopeRoute,RouteState,DirectoryBudget,ROOT_DIRECTORY_SCOPE,FEATURE_ROOT_DIRECTORY},snapshot_install_grant::{self,FEATURE_SNAPSHOT_INSTALL_GRANT,SnapshotInstallGrant},snapshot_admin_role::{self,RoleIntent,RoleAction,GrantIntent,GrantAction,ScopedAdminRoleCommand,GrantSnapshotInstallCommand,SnapshotArchiveAdminRole,AdminOutcome,INSTALL,RETENTION},receipt_archive_model::transfer::ArchiveActor};
use openraft::{entry::EntryPayload,type_config::alias::{EntryOf,LogIdOf,StoredMembershipOf},impls::{leader_id_adv::LeaderId,BasicNode,Membership}};
use std::{collections::{BTreeMap,BTreeSet},io};
use sha2::{Digest,Sha256};
pub type Records=Vec<(SnapshotFamily,Vec<u8>,Vec<u8>)>;
pub fn t(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
pub fn id(index:u64)->LogIdOf<MetaConfig>{openraft::LogId::new(LeaderId{term:1,node_id:1},index)}
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn row(records:&mut Records,k:Vec<u8>,v:Vec<u8>)->io::Result<()>{records.push((SnapshotFamily::State,state_model::split_generation_key(&k).map_err(err)?.1.to_vec(),v));Ok(())}
fn aux(records:&mut Records,k:Vec<u8>,v:Vec<u8>)->io::Result<()>{records.push((SnapshotFamily::Auxiliary,state_model::split_generation_key(&k).map_err(err)?.1.to_vec(),v));Ok(())}
pub struct AdminSeed{pub records:Records,pub membership:StoredMembershipOf<MetaConfig>,pub routes:Vec<(MetaScopeRoute,ArchiveActor)>}
pub fn seed(mut records:Records,targets:&[GroupPlacementIdentity],target_route:MetaScopeRoute,target_actor:ArchiveActor,baseline:u64,clock:InstantValue,anchor_expiry:InstantValue)->io::Result<AdminSeed>{
 let root=MetaScopeRoute{cluster_incarnation:target_route.cluster_incarnation.clone(),group_id:target_route.group_id.clone(),scope_id:ROOT_DIRECTORY_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
 let root_actor=ArchiveActor{execution_id:"root-admin-fixture".into(),owner_id:target_actor.owner_id.clone(),owner_incarnation:target_actor.owner_incarnation.clone(),fencing_token:target_actor.fencing_token};
 let budget=ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:8,max_bytes:65536,used_count:0,used_bytes:0};
 row(&mut records,state_model::route_key(1,&root.scope_id).map_err(err)?,state_model::encode_route(&root,1,baseline).map_err(err)?)?;
 row(&mut records,state_model::clock_key(1,&root.scope_id).map_err(err)?,state_model::encode_clock(clock,baseline).map_err(err)?)?;
 row(&mut records,state_model::receipt_budget_key(1,&root.scope_id).map_err(err)?,budget.encode(baseline).map_err(err)?)?;
 for(_,k,v)in super::archive_fixture::records(&root,clock,&budget,baseline){row(&mut records,k,v)?;}
 let a=AnchorState{anchor:AnchorReceipt{execution_id:root_actor.execution_id.clone(),owner_id:root_actor.owner_id.clone(),owner_incarnation:root_actor.owner_incarnation.clone(),fencing_token:root_actor.fencing_token,acquired_at:clock,expires_at:anchor_expiry},version:1,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None};
 row(&mut records,state_model::anchor_key(1,&root.scope_id,&root_actor.execution_id).map_err(err)?,a.encode(baseline).map_err(err)?)?;
 aux(&mut records,state_model::owner_index_key(1,&root.scope_id,&root_actor.owner_id,&root_actor.owner_incarnation,&root_actor.execution_id).map_err(err)?,OwnerIndex{token:root_actor.fencing_token,version:1}.encode(baseline).map_err(err)?)?;
 let root_dir=ScopeRoute{cluster_incarnation:root.cluster_incarnation.clone(),stable_scope_id:root.scope_id.clone(),parent_id:None,coverage:CoverageRange::SingletonSystem,home_group_id:root.group_id.clone(),owner_epoch:root.owner_epoch,directory_revision:root.directory_revision,authority_epoch:root.authority_epoch,state:RouteState::Active,transfer_id:None};
 let target_dir=ScopeRoute{cluster_incarnation:target_route.cluster_incarnation.clone(),stable_scope_id:target_route.scope_id.clone(),parent_id:None,coverage:CoverageRange::Bounded{lower:b"a".to_vec(),upper:b"z".to_vec()},home_group_id:target_route.group_id.clone(),owner_epoch:target_route.owner_epoch,directory_revision:target_route.directory_revision,authority_epoch:target_route.authority_epoch,state:RouteState::Active,transfer_id:None};
 if targets.is_empty()||baseline<2{return Err(err("fixture target roster or explicit Ready history absent"))}
 let mut placements=targets.to_vec();placements.sort_by_key(|p|p.node_id);let voter=placements[0].node_id;
 let replicas=placements.iter().map(|p|ReplicaNode{placement:p.clone(),voter:p.node_id==voter,failure_domain:format!("fixture-rack-{}",p.node_id),peer_endpoint:format!("fixture-node-{}",p.node_id),peer_certificate_sha256:{let h:[u8;32]=Sha256::digest(p.node_id.to_be_bytes()).into();h},process_incarnation:format!("fixture-inc-{}",p.node_id).into_bytes()}).collect::<Vec<_>>();
 let membership=Membership::new(vec![BTreeSet::from([voter])],replicas.iter().map(|r|(r.placement.node_id,BasicNode{addr:r.peer_endpoint.clone()})).collect::<BTreeMap<_,_>>()).map_err(err)?;
 let current_membership=if placements.len()==1{PersistedLogId{term:0,node_id:voter,index:0}}else{if baseline<3{return Err(err("fixture membership extension beyond Ready baseline"))}PersistedLogId{term:1,node_id:voter,index:3}};
 let group=GroupDescriptor{cluster_incarnation:root.cluster_incarnation.clone(),group_id:root.group_id.clone(),replica_nodes:replicas,voter_configs:vec![vec![voter]],membership_log_id:current_membership,minimum_distinct_voter_domains:1,capability_set:FEATURE_ROOT_DIRECTORY|FEATURE_SNAPSHOT_INSTALL_GRANT|meta_protocol::receipt_archive_model::retention::FEATURE_ARCHIVE};
 let mut allowed=vec![root.scope_id.clone(),target_route.scope_id.clone()];allowed.sort();
 let enrolled=RootActorEnrollment{cluster_incarnation:root.cluster_incarnation.clone(),certificate_sha256:[7;32],role:RootActorRole::Administrator,logical_id:target_actor.owner_id.clone(),process_incarnation:target_actor.owner_incarnation.clone(),worker_admission_domain_id:None,root_authority_epoch:root.authority_epoch,registry_authority_epoch:1,active:true,allowed_scopes:allowed};
 let bootstrap=RootActorEnrollment{certificate_sha256:[6;32],logical_id:"original-bootstrap-admin".into(),process_incarnation:"bootstrap-inc".into(),allowed_scopes:vec![ROOT_DIRECTORY_SCOPE.to_vec()],..enrolled.clone()};
 let bootstrap_process=root_directory_model::RootActorProcess::for_actor(&bootstrap).map_err(err)?;
 let process=root_directory_model::RootActorProcess::for_actor(&enrolled).map_err(err)?;
 let rows=[
 (root_directory_model::scope_key(1,&root.scope_id).map_err(err)?,root_dir.encode().map_err(err)?),
 (root_directory_model::scope_key(1,&target_route.scope_id).map_err(err)?,target_dir.encode().map_err(err)?),
 (root_directory_model::group_key(1,&root.group_id).map_err(err)?,group.encode(baseline).map_err(err)?),
 (root_directory_model::actor_enrollment_key(1,[7;32]).map_err(err)?,enrolled.encode(baseline).map_err(err)?),
 (process.key(1).map_err(err)?,process.encode(baseline).map_err(err)?),
 (root_directory_model::actor_enrollment_key(1,[6;32]).map_err(err)?,bootstrap.encode(baseline).map_err(err)?),
 (bootstrap_process.key(1).map_err(err)?,bootstrap_process.encode(baseline).map_err(err)?),
 ];
 let mut actual=0u64;for (k,v) in rows{actual+=u64::try_from(k.len()+v.len()).map_err(err)?;row(&mut records,k,v)?;}
 let directory_budget=DirectoryBudget{max_groups:4,max_scopes:8,max_transfers:2,max_actors:8,max_bytes:1024*1024,groups:1,scopes:2,transfers:0,actors:2,bytes:actual};
 row(&mut records,root_directory_model::directory_budget_key(1).map_err(err)?,directory_budget.encode(baseline).map_err(err)?)?;
 // Explicit synthetic canonical state fixture. Original root genesis + Ready
 // evidence itself remains a separate actual signed bootstrap test.
 use meta_protocol::root_genesis::{RootGenesisBody,RootGenesisCommitment,RootGenesisHistory,RootGenesisAppliedAck,RootGenesisReadyProof,RootGenesisReadyMark,root_genesis_history_key};
 let original_group=GroupDescriptor{replica_nodes:group.replica_nodes.iter().filter(|v|v.voter).cloned().collect(),membership_log_id:PersistedLogId{term:0,node_id:voter,index:0},..group.clone()};
 let original=RootGenesisBody{group:original_group.clone(),admin:bootstrap,directory_budget:DirectoryBudget{groups:0,scopes:0,transfers:0,actors:0,bytes:0,..directory_budget.clone()},receipt_budget:budget,max_group_records:256,max_group_bytes:4*1024*1024,unreleased_max_log_entries:1024,unreleased_max_log_bytes:64*1024*1024,clock,
 archive_namespace:super::archive_fixture::genesis(&root,clock).transfer.namespace,min_hot_replay_millis:1000,min_archive_protection_millis:60000,max_object_bytes:1024*1024,max_leaf_bytes:8192};
 let initial_membership=meta_protocol::storage_model::PersistedStoredMembership{log_id:Some(original_group.membership_log_id),membership:meta_protocol::storage_model::PersistedMembership{configs:original_group.voter_configs.clone(),nodes:original_group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}};
 let limits=meta_protocol::storage_model::MembershipLimits{max_configs:4,max_voters_per_config:10,max_nodes:20,max_endpoint_bytes:128,max_payload_bytes:4096};
 let genesis=PersistedLogId{term:1,node_id:voter,index:1};let ready=PersistedLogId{term:1,node_id:voter,index:2};
 let marker=RootGenesisCommitment{signed_manifest_sha256:[11;32],root_genesis_sha256:original.digest().map_err(err)?,initial_membership_sha256:Sha256::digest(initial_membership.encode(limits).map_err(err)?).into(),unreleased_max_log_entries:original.unreleased_max_log_entries,unreleased_max_log_bytes:original.unreleased_max_log_bytes,committed_at:Some(genesis),ready:None,retention_released:None};
 let proof=RootGenesisReadyProof{acks:original_group.replica_nodes.iter().map(|n|RootGenesisAppliedAck{node_id:n.placement.node_id,storage_generation:n.placement.storage_generation,process_incarnation:n.process_incarnation.clone(),peer_certificate_sha256:n.peer_certificate_sha256,signed_manifest_sha256:marker.signed_manifest_sha256,root_genesis_sha256:marker.root_genesis_sha256,initial_membership_sha256:marker.initial_membership_sha256,genesis_applied:genesis,local_applied:genesis}).collect()};
 let history=RootGenesisHistory{marker:RootGenesisCommitment{ready:Some(RootGenesisReadyMark{proof_sha256:proof.digest().map_err(err)?,ready_at:ready}),..marker},canonical_genesis:original.canonical_bytes().map_err(err)?,canonical_ready:Some(proof.canonical_bytes().map_err(err)?),canonical_release:None};
 row(&mut records,root_genesis_history_key(1).map_err(err)?,history.encode().map_err(err)?)?;
 row(&mut records,meta_protocol::receipt_archive_model::root_backup::root_backup_key(1).map_err(err)?,meta_protocol::receipt_archive_model::root_backup::RootBackupTransfer::empty().encode(baseline).map_err(err)?)?;

 records.sort_by(|a,b|(a.0,&a.1).cmp(&(b.0,&b.1)));
 let mut routes=vec![(root,root_actor),(target_route,target_actor)];routes.sort_by(|a,b|a.0.scope_id.cmp(&b.0.scope_id));
 Ok(AdminSeed{records,membership:StoredMembershipOf::<MetaConfig>::new(Some(crate::codec::log_to_library(current_membership)),membership),routes})
}
pub async fn apply(sm:&StateMachine,index:u64,command:TypedCommand)->TypedResponse{
 sm.current_read_core().qualification_apply_one(EntryOf::<MetaConfig>{log_id:id(index),payload:EntryPayload::Normal(command)}).await.unwrap()
}
pub async fn issue(sm:&StateMachine,routes:&[(MetaScopeRoute,ArchiveActor)],target:&GroupPlacementIdentity,start:u64,now:InstantValue,expires:InstantValue,ceiling:u64)->(Vec<super::SnapshotGrantIdentity>,u64){
 let mut index=start;let mut grants=Vec::new();
 for(route,actor)in routes{
  let cmd=ScopedAdminRoleCommand::new(RoleIntent{route:route.clone(),issuer_credential:[7;32],expected_role:None,deadline:expires,action:RoleAction::Issue{actor:actor.clone(),capabilities:INSTALL|RETENTION,expires_at:expires}},now,1).unwrap();
  let role_sha=match apply(sm,index,TypedCommand::SnapshotArchiveAdminRole(cmd)).await{TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=>record_sha256,v=>panic!("actual scope admin issue denied: {v:?}")};index+=1;
  let cmd=GrantSnapshotInstallCommand::new(GrantIntent{route:route.clone(),target:target.clone(),actor:actor.clone(),credential:[7;32],expected_role:role_sha,expected_grant:None,deadline:expires,action:GrantAction::Issue{maximum_target:PersistedLogId{term:1,node_id:1,index:ceiling},expires_at:expires}},now,1).unwrap();
  let sha=match apply(sm,index,TypedCommand::SnapshotInstallGrant(cmd)).await{TypedResponse::SnapshotAdmin{outcome:AdminOutcome::Updated{record_sha256,..},..}=>record_sha256,v=>panic!("actual snapshot grant issue denied: {v:?}")};
  grants.push(super::SnapshotGrantIdentity{route:route.clone(),actor:actor.clone(),credential_sha256:[7;32],revision:index,sha256:sha});index+=1;
 }
 (grants,index-1)
}
pub fn role_from_records(records:&Records,scope:&[u8])->SnapshotArchiveAdminRole{let key=snapshot_admin_role::role_key(1,scope).unwrap();let row=records.iter().find(|(f,k,_)|*f==SnapshotFamily::State&&k.as_slice()==&key[9..]).unwrap();SnapshotArchiveAdminRole::decode(&row.2).unwrap()}
pub fn grant_from_records(records:&Records,scope:&[u8],node:u64)->SnapshotInstallGrant{let key=snapshot_install_grant::grant_key(1,scope,node).unwrap();let row=records.iter().find(|(f,k,_)|*f==SnapshotFamily::State&&k.as_slice()==&key[9..]).unwrap();SnapshotInstallGrant::decode(&row.2).unwrap()}
