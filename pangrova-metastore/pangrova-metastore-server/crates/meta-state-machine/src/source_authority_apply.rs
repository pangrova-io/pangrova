//! Same original security/source authority and storage batch. No detached
//! ACL precheck, copied grants, external I/O or independent commit.
#[path="managed_format_apply.rs"]
mod managed_format_apply;
#[path="managed_iceberg_catalog_apply.rs"]
mod managed_iceberg_catalog_apply;
#[path="managed_native_policy_apply.rs"]
mod managed_native_policy_apply;
#[path="worker_execution_authority_read.rs"]
pub(crate) mod worker_execution_authority_read;
use meta_protocol::{
 command_model::{TypedResponse,MetaScopeRoute},
 root_directory_model::{self,ScopeRoute,RouteState,RootActorEnrollment,RootActorProcess,RootActorRole,GroupDescriptor,ROOT_DIRECTORY_SCOPE,SECURITY_SOURCE_PUBLICATION_SCOPE},
 source_acl_model::{AclCell,AclIdentity,CurrentAcl,TenantAuthority,TenantMembership,DirectRoleAssignments,RoleGrants,FileAclCheck,source_acl_prefix},
 source_publication_model::{self,SourceAuthorityCommand,SourceIntent,SourceAuthorityReceipt,SourceAuthorityRejection,SourceOutcome,SourceCell,
   CurrentSourceAccept,CurrentSourceRevoke,CurrentSqlMutation,CurrentQueryFreeze},
 source_subject_model::{self,SourceSubjectAttestation,CurrentSubjectIssuer},
 source_sql_session_model::{self as sql,SqlSessionCell,SqlSessionMutation,OriginalQueryAdmission,CurrentSessionIssuer},
 source_catalog_model::{self as catalog,CatalogCell,CatalogMutation,CurrentCatalogProof},
 source_domain_budget::{SourceDomainBudget,source_domain_budget_key},
 source_scope_policy::{SourceScopePolicy,source_scope_policy_key,MAX_SOURCE_SELECTED_RECORDS,MAX_SOURCE_SELECTED_BYTES},
 source_qualification_model::CurrentSourceQualification,
 source_prepare_model::CurrentSourcePrepare,
 source_stage_model::{CurrentStageWorker,StageWorker,SignedSourceQualification},
 source_stage_state::{CurrentSourceStage,CurrentSourceFrame,SourceStageAction},
 worker_model::{self,WorkerMember,WorkerRegistrationRecord,WorkerLeaseRecord,WORKER_REGISTRY_SCOPE},
 state_model::{self,AnchorState,ReceiptBudget,OperationReceipt},
 coordinator_model::{self,CoordinatorMembershipCell,CoordinatorCredentialIndex,VerifiedCoordinatorActor,CoordinatorPurpose,COORDINATOR_REGISTRY_SCOPE},
 receipt_archive_model::{ReceiptKind,retention::AdmissionDecision},
};
use meta_storage::{ReadView,AtomicBatch,Family,ScanStart,StateFamily};
use std::{io,collections::{BTreeMap,BTreeSet}};
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn prior(rev:u64,previous:u64)->io::Result<()>{if rev==0||rev>previous{return Err(err("source authority record revision outside pinned boundary"))}Ok(())}
#[path="query_journal_apply.rs"]
pub(crate) mod query_journal_apply;
#[path="source_file_apply.rs"]
mod source_file_apply;
struct Selected<'a,'b>{view:&'a ReadView<'b>,generation:u64,previous:u64,raw:BTreeMap<(Family,Vec<u8>),Option<Vec<u8>>>,bytes:usize,max_records:usize,max_bytes:usize,exhausted:bool,membership:meta_protocol::storage_model::PersistedStoredMembership,applied:meta_protocol::storage_model::PersistedLogId}
impl<'a,'b> Selected<'a,'b>{
 fn at_prior(view:&'a ReadView<'b>,generation:u64,prior:meta_protocol::storage_model::PersistedLogId,
  membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits)->Self{
  Self{view,generation,previous:prior.index,raw:BTreeMap::new(),bytes:0,max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
   max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),exhausted:false,membership,applied:prior}
 }

 fn get(&mut self,key:Vec<u8>)->io::Result<Option<Vec<u8>>>{self.get_family(Family::State,key)}
 fn get_family(&mut self,family:Family,key:Vec<u8>)->io::Result<Option<Vec<u8>>>{
  let index=(family,key.clone());
  if let Some(raw)=self.raw.get(&index){return Ok(raw.clone());}
  if self.exhausted||self.raw.len()>=self.max_records{self.exhausted=true;return Ok(None);}
  let raw=self.view.read(family,&key).map_err(err)?;
  self.bytes=self.bytes.checked_add(key.len()+raw.as_ref().map_or(0,Vec::len)).ok_or_else(||err("source authority read budget overflow"))?;
  if self.bytes>self.max_bytes{self.exhausted=true;return Ok(None);}
  self.raw.insert(index,raw.clone());Ok(raw)
 }
 fn acl(&mut self,id:AclIdentity)->io::Result<Option<AclCell>>{
  let Some(raw)=self.get(id.key(self.generation).map_err(err)?)?else{return Ok(None)};
  let(rev,cell)=AclCell::decode(&raw).map_err(err)?;prior(rev,self.previous)?;if cell.identity()!=id{return Err(err("selected ACL key/body mismatch"))}Ok(Some(cell))
 }
 fn source(&mut self,key:Vec<u8>)->io::Result<Option<SourceCell>>{
  let Some(raw)=self.get(key.clone())?else{return Ok(None)};
  let(rev,v)=SourceCell::decode(&raw).map_err(err)?;prior(rev,self.previous)?;if v.key(self.generation).map_err(err)?!=key{return Err(err("selected source key/body mismatch"))}Ok(Some(v))
 }
 fn catalog(&mut self,key:Vec<u8>)->io::Result<Option<CatalogCell>>{
  Ok(self.catalog_record(key)?.map(|(_,cell)|cell))
 }
 fn catalog_record(&mut self,key:Vec<u8>)->io::Result<Option<(u64,CatalogCell)>>{
  let Some(raw)=self.get(key.clone())?else{return Ok(None)};
  let(rev,v)=CatalogCell::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  if let CatalogCell::ConfigTransfer(t)=&v{t.require_at(self.applied).map_err(err)?;}if v.key(self.generation).map_err(err)?!=key{return Err(err("selected catalog key/body mismatch"))}Ok(Some((rev,v)))
 }
 fn session(&mut self,key:Vec<u8>)->io::Result<Option<SqlSessionCell>>{Ok(self.session_record(key)?.map(|(_,cell)|cell))}
 fn session_record(&mut self,key:Vec<u8>)->io::Result<Option<(u64,SqlSessionCell)>>{
  let Some(raw)=self.get(key.clone())?else{return Ok(None)};
  let(rev,v)=SqlSessionCell::decode(&raw).map_err(err)?;prior(rev,self.previous)?;if v.key(self.generation).map_err(err)?!=key{return Err(err("selected original SQL session key/body mismatch"))}Ok(Some((rev,v)))
 }
 fn active_route(&mut self,scope:&[u8])->io::Result<Option<(MetaScopeRoute,u64)>>{
  let Some(raw)=self.get(state_model::route_key(self.generation,scope).map_err(err)?)?else{return Ok(None)};
  let(rev,route,activation)=state_model::decode_route(&raw).map_err(err)?;prior(rev,self.previous)?;
  let Some(raw)=self.get(root_directory_model::scope_key(self.generation,scope).map_err(err)?)?else{return Ok(None)};
  let selected=ScopeRoute::decode(&raw).map_err(err)?;prior(selected.directory_revision,self.previous)?;
  if selected.binding().map_err(err)?!=route||route.scope_id!=scope||selected.state!=RouteState::Active||selected.transfer_id.is_some()
    ||!selected.permits_ordinary(&route).map_err(err)?{return Ok(None);}
  if scope!=ROOT_DIRECTORY_SCOPE{
   let key=meta_protocol::scope_recovery_release::scope_recovery_qualified_key(self.generation,scope).map_err(err)?;
   let Some(raw)=self.get(key)?else{return Ok(None)};
   let q=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::decode(&raw).map_err(err)?;
   prior(q.activated.index,self.previous)?;
   if q.require_route(&selected,self.applied).is_err(){return Ok(None)}
  }
  let Some(raw)=self.get(root_directory_model::group_key(self.generation,&route.group_id).map_err(err)?)?else{return Ok(None)};
  let(rev,group)=GroupDescriptor::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  let nodes:Vec<_>=group.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect();
  if group.cluster_incarnation!=route.cluster_incarnation||group.group_id!=route.group_id
    ||self.membership.log_id!=Some(group.membership_log_id)||!group.membership_log_id.at_or_before(self.applied)
    ||self.membership.membership.configs!=group.voter_configs||self.membership.membership.nodes!=nodes{return Ok(None);}
  Ok(Some((route,activation)))
 }
 fn actor_process(&mut self,actor:&RootActorEnrollment,enrollment_revision:u64)->io::Result<bool>{
  let expected=RootActorProcess::for_actor(actor).map_err(err)?;
  let Some(raw)=self.get(expected.key(self.generation).map_err(err)?)?else{return Ok(false)};
  let(rev,current)=RootActorProcess::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  Ok(current==expected&&if actor.active{rev==enrollment_revision}else{rev<enrollment_revision})
 }
 fn issuer(&mut self,cert:[u8;32])->io::Result<Option<(RootActorEnrollment,u64,MetaScopeRoute)>>{
  let Some((root,_))=self.active_route(ROOT_DIRECTORY_SCOPE)?else{return Ok(None)};
  let Some(raw)=self.get(root_directory_model::actor_enrollment_key(self.generation,cert).map_err(err)?)?else{return Ok(None)};
  let(rev,issuer)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  if issuer.certificate_sha256!=cert{return Err(err("actual authentication issuer credential key mismatch"));}
  if !issuer.active||issuer.role!=RootActorRole::AuthenticationIssuer||!self.actor_process(&issuer,rev)?{return Ok(None);}
  Ok(Some((issuer,rev,root)))
 }
 fn require_transport(&mut self,intent:&SourceIntent,proof:&meta_protocol::source_transport_model::SourceTransportActor,target:&MetaScopeRoute,prior_id:meta_protocol::storage_model::PersistedLogId)->io::Result<bool>{
  let(role,cert,expected_rev)=intent.transport_subject();
  self.require_transport_subject(&role,cert,expected_rev,proof,target,prior_id)
 }
 fn require_transport_subject(&mut self,role:&RootActorRole,cert:[u8;32],expected_rev:Option<u64>,proof:&meta_protocol::source_transport_model::SourceTransportActor,
  target:&MetaScopeRoute,prior_id:meta_protocol::storage_model::PersistedLogId)->io::Result<bool>{
  if proof.certificate_sha256!=cert||expected_rev.is_some_and(|r|r!=proof.enrollment_revision){return Ok(false)}
  let Some((root,_))=self.active_route(ROOT_DIRECTORY_SCOPE)?else{return Ok(false)};
  let scope=meta_protocol::source_transport_model::registry_scope(role).map_err(err)?;
  let Some((registry,_))=self.active_route(scope)?else{return Ok(false)};
  let Some(raw)=self.get(root_directory_model::actor_enrollment_key(self.generation,cert).map_err(err)?)?else{return Ok(false)};
  let(rev,actor)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  let expected=RootActorProcess::for_actor(&actor).map_err(err)?;
  let Some(process)=self.get(expected.key(self.generation).map_err(err)?)?else{return Ok(false)};
  Ok(proof.require_selected(role,&root,&registry,target,&raw,&process,prior_id).is_ok())
 }
 fn ddl_owner(&mut self,expected:&source_publication_model::DdlExecutionOwner,target:&MetaScopeRoute,clock:meta_protocol::command_model::InstantValue)->io::Result<Option<OwnedDdl>>{
  self.ddl_owner_purpose(expected,target,clock,CoordinatorPurpose::ExistingExecutionRead)
 }
 fn ddl_owner_purpose(&mut self,expected:&source_publication_model::DdlExecutionOwner,target:&MetaScopeRoute,clock:meta_protocol::command_model::InstantValue,purpose:CoordinatorPurpose)->io::Result<Option<OwnedDdl>>{
  let Some(member_expires_at)=self.coordinator_owner_purpose(expected.coordinator_certificate_sha256,expected.coordinator_enrollment_revision,&expected.owner_id,&expected.owner_incarnation,target,clock,purpose)?else{return Ok(None)};
  let Some((execution_route,_))=self.active_route(meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE)?else{return Ok(None)};
  let Some(anchor)=self.original_execution_anchor(&expected.execution_id,&expected.owner_id,&expected.owner_incarnation,expected.fence)?else{return Ok(None)};
  let owned=OwnedDdl{owner:expected.clone(),anchor,execution_route,member_expires_at};
  if owned.current().require(expected,target,clock).is_err(){return Ok(None)}Ok(Some(owned))
 }
 fn catalog_config_actor(&mut self,expected:&catalog::CatalogConfigActor,target:&MetaScopeRoute)->io::Result<bool>{
  let Some((root,_))=self.active_route(ROOT_DIRECTORY_SCOPE)?else{return Ok(false)};
  if root.group_id!=target.group_id{return Ok(false)}
  let Some(raw)=self.get(root_directory_model::actor_enrollment_key(self.generation,expected.certificate_sha256).map_err(err)?)?else{return Ok(false)};
  let(rev,actor)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  Ok(actor.active&&actor.role==RootActorRole::CatalogConfigProvider&&actor.certificate_sha256==expected.certificate_sha256&&rev==expected.enrollment_revision
   &&actor.cluster_incarnation==target.cluster_incarnation&&actor.root_authority_epoch==root.authority_epoch&&actor.registry_authority_epoch==target.authority_epoch
   &&actor.allowed_scopes==vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]&&self.actor_process(&actor,rev)?)
 }
 fn coordinator_owner(&mut self,cert:[u8;32],expected_revision:u64,owner:&str,incarnation:&str,target:&MetaScopeRoute,
    now:meta_protocol::command_model::InstantValue)->io::Result<bool>{
  Ok(self.coordinator_owner_purpose(cert,expected_revision,owner,incarnation,target,now,CoordinatorPurpose::ExistingExecutionRead)?.is_some())
 }
 fn coordinator_owner_purpose(&mut self,cert:[u8;32],expected_revision:u64,owner:&str,incarnation:&str,target:&MetaScopeRoute,
    now:meta_protocol::command_model::InstantValue,purpose:CoordinatorPurpose)->io::Result<Option<meta_protocol::command_model::InstantValue>>{
  let Some((root,_))=self.active_route(ROOT_DIRECTORY_SCOPE)?else{return Ok(None)};
  let Some((registry,_))=self.active_route(COORDINATOR_REGISTRY_SCOPE)?else{return Ok(None)};
  if root.group_id!=target.group_id||registry.group_id!=target.group_id{return Ok(None);}
  let Some(raw)=self.get(root_directory_model::actor_enrollment_key(self.generation,cert).map_err(err)?)?else{return Ok(None)};
  let(rev,actor)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  if !self.actor_process(&actor,rev)?||rev!=expected_revision||actor.logical_id!=owner||actor.process_incarnation!=incarnation||!actor.permits_coordinator_read(&root,&registry,target,cert){return Ok(None);}
  let Some(raw)=self.get(coordinator_model::member_key(self.generation,owner).map_err(err)?)?else{return Ok(None)};
  let(rev,member)=CoordinatorMembershipCell::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  let Some(raw)=self.get_family(Family::Auxiliary,coordinator_model::credential_key(self.generation,cert).map_err(err)?)?else{return Ok(None)};
  let(rev,index)=CoordinatorCredentialIndex::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  let Some(raw)=self.get(state_model::clock_key(self.generation,COORDINATOR_REGISTRY_SCOPE).map_err(err)?)?else{return Ok(None)};
  let(clock_rev,floor)=state_model::decode_clock(&raw).map_err(err)?;prior(clock_rev,self.previous)?;
  let identity=&member.member.fence.identity;
  let verified=VerifiedCoordinatorActor{fence:index.fence.clone(),membership_route:registry.clone(),authorized_route:target.clone()};
  if identity.coordinator_id!=owner||identity.incarnation!=incarnation||member.enrollment.enrollment_revision!=expected_revision
    ||now<floor||member.require_clock_floor(floor).is_err()||index.require_current(&member,&registry,cert).is_err()
    ||coordinator_model::check_actor(&member.member,&verified,&registry,target,now,purpose,None).is_err(){return Ok(None);}
  Ok(Some(member.member.expires_at))
 }
 fn original_execution_anchor(&mut self,execution:&str,owner:&str,incarnation:&str,fence:i64)->io::Result<Option<AnchorState>>{
  if state_model::execution_owner_scope(execution).map_err(err)?!=meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE{return Ok(None)}
  let Some(raw)=self.get(state_model::authoritative_anchor_key(self.generation,execution).map_err(err)?)?else{return Ok(None)};
  let(revision,anchor)=AnchorState::decode(&raw).map_err(err)?;prior(revision,self.previous)?;
  if anchor.anchor.execution_id!=execution||anchor.anchor.owner_id!=owner||anchor.anchor.owner_incarnation!=incarnation||anchor.anchor.fencing_token!=fence{return Ok(None)}
  let Some(raw)=self.get_family(Family::Auxiliary,state_model::authoritative_owner_index_key(self.generation,owner,incarnation,execution).map_err(err)?)?else{return Ok(None)};
  let(index_rev,index)=state_model::OwnerIndex::decode(&raw).map_err(err)?;prior(index_rev,self.previous)?;
  if index_rev!=revision||index.token!=fence||index.version!=anchor.version{return Err(err("global execution anchor/owner index mismatch"))}
  Ok(Some(anchor))
 }
 fn source_policy(&mut self)->io::Result<Option<SourceScopePolicy>>{
  let Some(raw)=self.get(source_scope_policy_key(self.generation).map_err(err)?)?else{return Ok(None)};
  let(rev,policy)=SourceScopePolicy::decode(&raw).map_err(err)?;prior(rev,self.previous)?;Ok(Some(policy))
 }
 fn qualification(&mut self,stable:[u8;32],provider:&rustls::crypto::CryptoProvider)->io::Result<Option<SignedSourceQualification>>{
  let Some(SourceCell::SourceQualification(evidence))=self.source(source_publication_model::original_source_qualification_key(self.generation,&stable).map_err(err)?)?else{return Ok(None)};
  let Some(policy)=self.source_policy()?else{return Ok(None)};
  let Ok(q)=evidence.verify(&policy,provider)else{return Ok(None)};
  if q.stable_scope_sha256!=stable{return Ok(None)}Ok(Some(q))
 }
 fn stage_worker(&mut self,expected:&StageWorker,stable_scope:[u8;32],target:&MetaScopeRoute,now:meta_protocol::command_model::InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<OwnedStageWorker>>{
  let Some((root,_))=self.active_route(ROOT_DIRECTORY_SCOPE)?else{return Ok(None)};
  let Some((registry,_))=self.active_route(WORKER_REGISTRY_SCOPE)?else{return Ok(None)};
  if root.group_id!=target.group_id||registry.group_id!=target.group_id||root.cluster_incarnation!=target.cluster_incarnation||registry.cluster_incarnation!=target.cluster_incarnation{return Ok(None)}
  let Some(raw)=self.get(root_directory_model::actor_enrollment_key(self.generation,expected.certificate_sha256).map_err(err)?)?else{return Ok(None)};
  let(enrollment_revision,enrollment)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(enrollment_revision,self.previous)?;
  if !self.actor_process(&enrollment,enrollment_revision)?{return Ok(None)}
  let Some(raw)=self.get(worker_model::registration_key(self.generation,WORKER_REGISTRY_SCOPE,&expected.fence.identity).map_err(err)?)?else{return Ok(None)};
  let registration=WorkerRegistrationRecord::decode(&raw).map_err(err)?;prior(registration.revision,self.previous)?;
  let Some(raw)=self.get(worker_model::lease_key(self.generation,WORKER_REGISTRY_SCOPE,&expected.fence.identity).map_err(err)?)?else{return Ok(None)};
  let lease=WorkerLeaseRecord::decode(&raw).map_err(err)?;prior(lease.revision,self.previous)?;
  let member=WorkerMember::join_records(registration,lease).map_err(err)?;
  let Some(raw)=self.get(state_model::clock_key(self.generation,WORKER_REGISTRY_SCOPE).map_err(err)?)?else{return Ok(None)};
  let(cr,floor)=state_model::decode_clock(&raw).map_err(err)?;prior(cr,self.previous)?;
  if floor>now||member.registered_at>floor{return Ok(None)}
  // This must be a real current typed source release installed by the
  // dedicated original signer. Absence is never inferred from telemetry,
  // root worker certificate, or the incoming request.
  let Some(qualification)=self.qualification(stable_scope,provider)?else{return Ok(None)};
  Ok(Some(OwnedStageWorker{root,registry,enrollment_revision,enrollment,member,qualification}))
 }
 fn subject(&mut self,query:&[u8])->io::Result<Option<SourceSubjectAttestation>>{
  let Some(raw)=self.get(source_subject_model::source_subject_key(self.generation,query).map_err(err)?)?else{return Ok(None)};
  let(rev,v)=SourceSubjectAttestation::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  if v.query_operation_id!=query{return Err(err("selected original subject key/body mismatch"))}Ok(Some(v))
 }
 fn admission(&mut self,query:&[u8])->io::Result<Option<OriginalQueryAdmission>>{
  Ok(self.admission_record(query)?.map(|(_,v)|v))
 }
 fn admission_record(&mut self,query:&[u8])->io::Result<Option<(u64,OriginalQueryAdmission)>>{
  let Some(raw)=self.get(sql::sql_query_admission_key(self.generation,query).map_err(err)?)?else{return Ok(None)};
  let(rev,v)=OriginalQueryAdmission::decode(&raw).map_err(err)?;prior(rev,self.previous)?;
  if v.query_operation_id!=query{return Err(err("selected original SQL admission key/body mismatch"))}Ok(Some((rev,v)))
 }
 fn compare(&self,batch:&mut AtomicBatch)->io::Result<()>{
  for ((family,key),raw) in &self.raw{batch.compare(*family,key,raw.as_deref()).map_err(err)?;}Ok(())
 }
}
struct OwnedDdl{owner:source_publication_model::DdlExecutionOwner,anchor:AnchorState,execution_route:MetaScopeRoute,member_expires_at:meta_protocol::command_model::InstantValue}
impl OwnedDdl{fn current(&self)->source_publication_model::CurrentDdlOwner<'_>{source_publication_model::CurrentDdlOwner{identity:&self.owner,anchor:&self.anchor,execution_route:&self.execution_route}}}
struct OwnedAcl{tenant:TenantAuthority,membership:TenantMembership,direct_roles:DirectRoleAssignments,grants:Vec<RoleGrants>}
impl OwnedAcl{
 fn refs(&self)->Vec<&RoleGrants>{self.grants.iter().collect()}
 fn view<'a>(&'a self,refs:&'a [&'a RoleGrants])->CurrentAcl<'a>{CurrentAcl{tenant:&self.tenant,membership:&self.membership,direct_roles:&self.direct_roles,role_grants:refs}}
}
fn load_acl(selected:&mut Selected<'_, '_>,tenant:&str,principal:&str)->io::Result<Option<OwnedAcl>>{
 let Some(AclCell::Tenant(t))=selected.acl(AclIdentity::Tenant(tenant.into()))?else{return Ok(None)};
 let Some(AclCell::Membership(m))=selected.acl(AclIdentity::Membership(tenant.into(),principal.into()))?else{return Ok(None)};
 let Some(AclCell::DirectRoles(d))=selected.acl(AclIdentity::DirectRoles(principal.into()))?else{return Ok(None)};
 let mut grants=Vec::with_capacity(d.roles.len());for r in &d.roles{
  let Some(AclCell::RoleGrants(g))=selected.acl(AclIdentity::RoleGrants(r.clone()))?else{return Ok(None)};grants.push(g);
 }Ok(Some(OwnedAcl{tenant:t,membership:m,direct_roles:d,grants}))
}
fn active_tenant_member(selected:&mut Selected<'_, '_>,tenant:&str,principal:&str)->io::Result<bool>{
 let Some(AclCell::Tenant(t))=selected.acl(AclIdentity::Tenant(tenant.into()))?else{return Ok(false)};
 let Some(AclCell::Membership(m))=selected.acl(AclIdentity::Membership(tenant.into(),principal.into()))?else{return Ok(false)};
 Ok(t.active&&t.tenant==tenant&&m.tenant==tenant&&m.principal==principal)
}
struct OwnedSubject{subject:SourceSubjectAttestation,admission:OriginalQueryAdmission,issuer:RootActorEnrollment,issuer_rev:u64,root:MetaScopeRoute}
impl OwnedSubject{
 fn current<'a>(&'a self,route:&'a MetaScopeRoute,clock:meta_protocol::command_model::InstantValue)->io::Result<CurrentSubjectIssuer<'a>>{
  Ok(CurrentSubjectIssuer{route,root_route:&self.root,enrollment:&self.issuer,enrollment_revision:self.issuer_rev,
   original_admission:self.admission.evidence().map_err(err)?,current_at:clock})
 }
}
fn load_subject(selected:&mut Selected<'_, '_>,query:&[u8])->io::Result<Option<OwnedSubject>>{
 let Some(subject)=selected.subject(query)?else{return Ok(None)};
 let Some(admission)=selected.admission(query)?else{return Ok(None)};
 let Some((issuer,issuer_rev,root))=selected.issuer(subject.issuer_certificate_sha256)?else{return Ok(None)};
 Ok(Some(OwnedSubject{subject,admission,issuer,issuer_rev,root}))
}
struct OwnedStageWorker{root:MetaScopeRoute,registry:MetaScopeRoute,enrollment_revision:u64,enrollment:RootActorEnrollment,member:WorkerMember,qualification:SignedSourceQualification}
impl OwnedStageWorker{
 fn current<'a>(&'a self,route:&'a MetaScopeRoute,clock:meta_protocol::command_model::InstantValue)->CurrentStageWorker<'a>{
  CurrentStageWorker{source_route:route,root_route:&self.root,worker_registry_route:&self.registry,selected_enrollment:&self.enrollment,
   enrollment_revision:self.enrollment_revision,selected_worker:&self.member,selected_signed_source_release:&self.qualification,current_at:clock}
 }
}
enum Change{Put(Vec<u8>,Vec<u8>),Delete(Vec<u8>)}
struct Mutation{changes:Vec<Change>,receipt:SourceAuthorityReceipt,entered_now:bool}
fn source_rows(g:u64,revision:u64,cells:Vec<SourceCell>)->io::Result<Vec<Change>>{
 cells.into_iter().map(|c|Ok(Change::Put(c.key(g).map_err(err)?,c.encode(revision).map_err(err)?))).collect()
}
fn session_rows(g:u64,revision:u64,cells:Vec<SqlSessionCell>)->io::Result<Vec<Change>>{
 cells.into_iter().map(|c|Ok(Change::Put(c.key(g).map_err(err)?,c.encode(revision).map_err(err)?))).collect()
}
fn catalog_rows(g:u64,revision:u64,cells:Vec<CatalogCell>)->io::Result<Vec<Change>>{
 cells.into_iter().map(|c|Ok(Change::Put(c.key(g).map_err(err)?,c.encode(revision).map_err(err)?))).collect()
}
fn gate(view:&ReadView<'_>,g:u64,prev:u64,cmd:&SourceAuthorityCommand,batch:&mut AtomicBatch)->io::Result<AdmissionDecision>{
 super::archive_admission_apply::decide_selected(view,g,prev,super::archive_admission_apply::OperationIdentity{
  scope:SECURITY_SOURCE_PUBLICATION_SCOPE,operation:&cmd.operation_id,kind:ReceiptKind::SourceAuthority,intent_sha256:cmd.intent_sha256},cmd.archive_evidence.as_ref(),Some(batch))
}
fn old_receipt(decision:&AdmissionDecision)->io::Result<Option<&SourceAuthorityReceipt>>{
 match decision{AdmissionDecision::ProvenNewOperation=>Ok(None),AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r))=>Ok(Some(r)),
  AdmissionDecision::ExactReplay(_)=>Err(err("source authority exact replay changed receipt kind")),_=>Ok(None)}
}
type ConfigQualification=meta_protocol::source_qualification_model::InstallCatalogConfigQualification;
fn selected_source_transport(selected:&mut Selected<'_,'_>,target:&MetaScopeRoute,intent:&SourceIntent,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 provider:&rustls::crypto::CryptoProvider)->io::Result<Option<(SourceScopePolicy,ConfigQualification)>>{
 let applied=selected.applied;
 if !selected.require_transport(intent,transport,target,applied)?{return Ok(None)}
 selected_source_policy(selected,target,now,provider)
}
fn selected_source_policy(selected:&mut Selected<'_,'_>,target:&MetaScopeRoute,now:meta_protocol::command_model::InstantValue,
 provider:&rustls::crypto::CryptoProvider)->io::Result<Option<(SourceScopePolicy,ConfigQualification)>>{
 let g=selected.generation;
 let Some((current,_))=selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)?else{return Ok(None)};
 if &current!=target{return Ok(None)}
 let Some(raw)=selected.get(state_model::clock_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?)?else{return Ok(None)};
 let(rev,floor)=state_model::decode_clock(&raw).map_err(err)?;prior(rev,selected.previous)?;
 if now<floor{return Ok(None)}
 let Some(policy)=selected.source_policy()?else{return Ok(None)};
 let Some(raw)=selected.get(meta_protocol::source_qualification_model::catalog_config_qualification_key(g).map_err(err)?)?else{return Ok(None)};
 let(rev,config)=ConfigQualification::decode(&raw).map_err(err)?;prior(rev,selected.previous)?;
 if config.verify(&policy,provider).is_err(){return Ok(None)}
 Ok(Some((policy,config)))
}
fn exact_catalog_subject(selected:&mut Selected<'_,'_>,i:&catalog::CatalogMutationIntent,policy:&SourceScopePolicy)->io::Result<Option<SourceSubjectAttestation>>{
 let Some(draft)=i.action.draft()else{return Ok(None)};
 if policy.catalog_config_provider.require_draft(draft).is_err(){return Ok(None)}
 let Some(subject)=selected.subject(&i.query_operation_id)?else{return Ok(None)};
 if i.owner.require_query(&i.query_operation_id).is_err()||subject.principal!=i.actor_principal||subject.tenant!=i.tenant||
 subject.commitment().map_err(err)?!=i.subject_attestation_sha256||subject.statement_sha256!=i.statement_sha256(&i.query_operation_id).map_err(err)?{return Ok(None)}
 Ok(Some(subject))
}
fn live_catalog_authority(selected:&mut Selected<'_,'_>,i:&catalog::CatalogMutationIntent,subject:&SourceSubjectAttestation,
 target:&MetaScopeRoute,now:meta_protocol::command_model::InstantValue)->io::Result<bool>{
 let Some(draft)=i.action.draft()else{return Ok(false)};
 if selected.ddl_owner(&i.owner,target,now)?.is_none(){return Ok(false)}
 let Some(o)=load_subject(selected,&i.query_operation_id)?else{return Ok(false)};
 if o.current(target,now)?.require(target,subject).is_err(){return Ok(false)}
 let Some(acl)=load_acl(selected,&i.tenant,&i.actor_principal)?else{return Ok(false)};let refs=acl.refs();
 Ok(acl.view(&refs).require_catalog(&i.actor_principal,&i.tenant,&draft.projection.name,if draft.projection.revision==1{"CREATE_CATALOG"}else{"ALTER_CATALOG"}).is_ok())
}
fn exact_catalog_slot(i:&catalog::CatalogMutationIntent,t:&catalog::CatalogConfigTransfer,policy:&SourceScopePolicy,config:&ConfigQualification)->io::Result<bool>{
 Ok(t.require_original(i,policy.catalog_config_provider.commitment().map_err(err)?,config.acceptance_sha256(policy).map_err(err)?).is_ok())
}
/// Exact read-only original pending catalog transfer. The only late custody
/// exception is the still-enrolled original START actor and its own previously
/// entered slot. This cannot enter provider I/O, acknowledge, verify, or save.
pub fn read_catalog_config_transfer(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,intent:&SourceIntent,
 purpose:catalog::CatalogConfigReadPurpose,transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<(u64,catalog::CatalogConfigTransfer)>>{
 let SourceIntent::Catalog(i)=intent else{return Ok(None)};
 if !matches!(i.action,CatalogMutation::Reserve(_)|CatalogMutation::Start{..}){return Ok(None)}
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
 max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),exhausted:false,membership,applied};
 let Some((policy,config))=selected_source_transport(&mut selected,target,intent,transport,now,provider)?else{return Ok(None)};
 let Some(subject)=exact_catalog_subject(&mut selected,i,&policy)?else{return Ok(None)};
 let draft=i.action.draft().ok_or_else(||err("missing original catalog draft"))?;
 let Some((rev,CatalogCell::ConfigTransfer(t)))=selected.catalog_record(catalog::catalog_config_transfer_key(g,&draft.projection.name).map_err(err)?)?else{return Ok(None)};
 if t.require_read_purpose(i,policy.catalog_config_provider.commitment().map_err(err)?,config.acceptance_sha256(&policy).map_err(err)?,purpose).is_err(){return Ok(None)}
 if purpose==catalog::CatalogConfigReadPurpose::LiveOriginalDdl{
  if !live_catalog_authority(&mut selected,i,&subject,target,now)?{return Ok(None)}
  let Some(raw)=selected.get(meta_protocol::group_recovery_floor::group_recovery_floor_key(g).map_err(err)?)?else{return Ok(None)};
  if !super::recovery_horizon::require_current_read(&raw,applied,target,now,selected.membership.log_id)?{return Ok(None)}
 }
 if selected.exhausted{return Ok(None)}
 Ok(Some((rev,t)))
}
fn live_query_issuer(selected:&mut Selected<'_,'_>,i:&sql::FreezeQueryIntent,target:&MetaScopeRoute,now:meta_protocol::command_model::InstantValue)->io::Result<bool>{
 let Some((enrollment,enrollment_revision,root))=selected.issuer(i.actor.issuer_certificate_sha256)?else{return Ok(false)};
 let current=CurrentSessionIssuer{root:&root,route:target,enrollment:&enrollment,enrollment_revision,certificate_sha256:i.actor.issuer_certificate_sha256,authenticated_owner:&i.actor.owner,effective_at:now};
 Ok(current.require(target,&i.actor.owner,&i.actor.issuer_certificate_sha256,i.actor.enrollment_revision).is_ok()&&active_tenant_member(selected,&i.actor.owner.tenant,&i.actor.owner.principal)?)
}
/// Exact original admitted query under selected current AuthenticationIssuer and
/// owner. May survive later session SET/close, but never the original admission
/// expiry, tenant membership removal or current recovery authority cutoff.
pub fn read_source_query_admission(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,intent:&SourceIntent,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<(u64,OriginalQueryAdmission)>>{
 let SourceIntent::FreezeQuery(i)=intent else{return Ok(None)};
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
 max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),exhausted:false,membership,applied};
 if selected_source_transport(&mut selected,target,intent,transport,now,provider)?.is_none()||!live_query_issuer(&mut selected,i,target,now)?{return Ok(None)}
 let Some((rev,admission))=selected.admission_record(&i.query_operation_id)?else{return Ok(None)};
 if admission.require_live_intent(i,now).is_err(){return Ok(None)}
 let Some(raw)=selected.get(meta_protocol::group_recovery_floor::group_recovery_floor_key(g).map_err(err)?)?else{return Ok(None)};
 if !super::recovery_horizon::require_current_read(&raw,applied,target,now,selected.membership.log_id)?||selected.exhausted{return Ok(None)}
 Ok(Some((rev,admission)))
}
fn selected_session_reader(selected:&mut Selected<'_,'_>,target:&MetaScopeRoute,owner:&sql::SqlOwner,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 provider:&rustls::crypto::CryptoProvider)->io::Result<bool>{
 let g=selected.generation;let applied=selected.applied;let cert=transport.certificate_sha256;
 if !selected.require_transport_subject(&RootActorRole::AuthenticationIssuer,cert,Some(transport.enrollment_revision),transport,target,applied)?||
    selected_source_policy(selected,target,now,provider)?.is_none(){return Ok(false)}
 let Some((enrollment,enrollment_revision,root))=selected.issuer(cert)?else{return Ok(false)};
 let issuer=CurrentSessionIssuer{root:&root,route:target,enrollment:&enrollment,enrollment_revision,certificate_sha256:cert,authenticated_owner:owner,effective_at:now};
 if issuer.require(target,owner,&cert,transport.enrollment_revision).is_err()||
    !active_tenant_member(selected,&owner.tenant,&owner.principal)?{return Ok(false)}
 let Some(raw)=selected.get(meta_protocol::group_recovery_floor::group_recovery_floor_key(g).map_err(err)?)?else{return Ok(false)};
 Ok(super::recovery_horizon::require_current_read(&raw,applied,target,now,selected.membership.log_id)?&&!selected.exhausted)
}
enum SqlReceiptLookup{Missing,ArchiveRequired(Vec<u8>),Found(SourceAuthorityReceipt)}
fn archived_sql_receipt(selected:&mut Selected<'_,'_>,target:&MetaScopeRoute,operation:&[u8],budget:&ReceiptBudget,
 archive_evidence:Option<&meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>)
 ->io::Result<SqlReceiptLookup>{
 use meta_protocol::receipt_archive_model::{ArchiveRoot,LookupDecision,ReceiptKind,lookup,retention::ArchiveRetentionPolicy,transfer::ArchiveTransferState};
 let g=selected.generation;let scope=SECURITY_SOURCE_PUBLICATION_SCOPE;
 let Some(policy_raw)=selected.get(state_model::archive_retention_key(g,scope).map_err(err)?)?else{return Ok(SqlReceiptLookup::Missing)};
 let(pr,policy)=ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;prior(pr,selected.previous)?;
 if policy.scope_id!=scope{return Err(err("source archive policy scope mismatch"))}
 let limits=policy.limits(budget).map_err(err)?;
 let Some(root_raw)=selected.get(state_model::archive_root_key(g,scope).map_err(err)?)?else{return Ok(SqlReceiptLookup::Missing)};
 let(ar,root)=ArchiveRoot::decode(&root_raw,limits).map_err(err)?;prior(ar,selected.previous)?;
 if root.scope_id!=scope{return Err(err("source archive root scope mismatch"))}
 if root.count==0{return Ok(SqlReceiptLookup::Missing)}
 let Some(transfer_raw)=selected.get(state_model::archive_transfer_key(g,scope).map_err(err)?)?else{return Ok(SqlReceiptLookup::Missing)};
 let(tr,transfer)=ArchiveTransferState::decode(&transfer_raw,limits.max_object_bytes).map_err(err)?;prior(tr,selected.previous)?;
 transfer.require_applied(tr,selected.applied).map_err(err)?;
 transfer.require_current_route(target).map_err(err)?;
 root.require_original_transfer(&transfer,limits).map_err(err)?;
 // A missing hot receipt is unavailable unless this exact selected
 // committed root and authenticated immutable proof identify the original
 // receipt. Missing evidence requests the original typed provider path;
 // invalid, stale or forged external evidence never proves absence.
 let Some(evidence)=archive_evidence else{return Ok(SqlReceiptLookup::ArchiveRequired(operation.to_vec()))};
 let Ok(proof)=evidence.decode_for_policy(limits) else{return Ok(SqlReceiptLookup::Missing)};
 let Some(leaf)=proof.membership.leaf.as_ref() else{return Ok(SqlReceiptLookup::Missing)};
 if leaf.scope_id!=scope||leaf.operation_id!=operation||leaf.kind!=ReceiptKind::SourceAuthority{return Ok(SqlReceiptLookup::Missing)}
 let Ok(decision)=lookup(&root,scope,operation,ReceiptKind::SourceAuthority,leaf.intent_sha256,Some(&proof.membership),limits)else{return Ok(SqlReceiptLookup::Missing)};
 let LookupDecision::Historical(leaf)=decision else{return Ok(SqlReceiptLookup::Missing)};
 let Some(bytes)=proof.archived_receipt_bytes.as_ref() else{return Ok(SqlReceiptLookup::Missing)};
 let Ok(OperationReceipt::SourceAuthority(receipt))=leaf.verify_receipt_bytes(bytes,limits)else{return Ok(SqlReceiptLookup::Missing)};
 prior(receipt.applied_revision,selected.previous)?;
 if receipt.operation_id!=operation{return Ok(SqlReceiptLookup::Missing)}
 Ok(SqlReceiptLookup::Found(receipt))
}
fn original_sql_receipt(selected:&mut Selected<'_,'_>,target:&MetaScopeRoute,operation:&[u8],
 archive_evidence:Option<&meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>)
 ->io::Result<SqlReceiptLookup>{
 let g=selected.generation;let Some(raw)=selected.get(state_model::receipt_budget_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?)?else{return Ok(SqlReceiptLookup::Missing)};
 let(rev,budget)=ReceiptBudget::decode(&raw).map_err(err)?;prior(rev,selected.previous)?;
 let key=state_model::receipt_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE,operation).map_err(err)?;
 let Some(raw)=selected.get_family(Family::Auxiliary,key)?else{
  return archived_sql_receipt(selected,target,operation,&budget,archive_evidence)
 };
 let OperationReceipt::SourceAuthority(receipt)=state_model::decode_operation_receipt(&raw,budget.max_receipt_payload as usize,budget.max_roster_anchors as usize).map_err(err)?else{return Err(err("foreign original SQL receipt kind"))};
 prior(receipt.applied_revision,selected.previous)?;
 if receipt.operation_id!=operation{return Err(err("original SQL receipt key/body mismatch"))}
 Ok(SqlReceiptLookup::Found(receipt))
}
/// Original current head or exact accepted SET receipt, same private
/// current role4 ingress and selected tenant/root/authority. Unknown is never absence.
pub fn read_source_sql_session(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,intent:&sql::SqlSessionReadIntent,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,provider:&rustls::crypto::CryptoProvider,
 archive_evidence:Option<&meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,
)->io::Result<sql::SelectedSqlSessionRead>{
 use sql::SelectedSqlSessionRead::{ArchiveRequired,Observed,Unavailable};
 if intent.validate().is_err(){return Ok(Unavailable)}
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
 max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),exhausted:false,membership,applied};
 if !selected_session_reader(&mut selected,target,&intent.owner,transport,now,provider)?{return Ok(Unavailable)}
 let Some((head_rev,SqlSessionCell::Head(head)))=selected.session_record(sql::sql_head_key(g,intent.session_id).map_err(err)?)?else{return Ok(Unavailable)};
 if head.owner!=intent.owner{return Ok(Unavailable)}
 let observation=match &intent.purpose{
  sql::SqlSessionReadPurpose::ActiveHead=>{
   let Some((row_rev,SqlSessionCell::Revision(revision)))=selected.session_record(sql::sql_revision_key(g,intent.session_id,head.current_revision).map_err(err)?)?else{return Ok(Unavailable)};
   match sql::SqlSessionReadObservation::from_active(intent,&head,&revision,head_rev,row_rev,now){
    Ok(v)=>Observed(v),Err(_)=>Unavailable,
   }
  }
  sql::SqlSessionReadPurpose::AssignmentReceipt{operation_id}=>{
   let operation=sql::assignment_receipt_operation_id(&intent.owner,intent.session_id,operation_id).map_err(err)?;
   let receipt=match original_sql_receipt(&mut selected,target,&operation,archive_evidence)?{
    SqlReceiptLookup::Found(r)=>r,SqlReceiptLookup::ArchiveRequired(op)=>return Ok(ArchiveRequired(op)),SqlReceiptLookup::Missing=>return Ok(Unavailable),
   };
   let SourceOutcome::SqlSession{revision:assigned,..}=&receipt.outcome else{return Err(err("original assignment receipt outcome mismatch"))};
   let Some((row_rev,SqlSessionCell::Revision(revision)))=selected.session_record(sql::sql_revision_key(g,intent.session_id,*assigned).map_err(err)?)?else{return Ok(Unavailable)};
   sql::SqlSessionReadObservation::from_assignment(intent,&head,&revision,row_rev,&receipt,now).map_err(err)?
  }
 };
 if selected.exhausted{return Ok(Unavailable)}
 Ok(observation)
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct CatalogAclCheck{pub privilege:String,pub catalog:String,pub schema:Option<String>,pub table:Option<String>}
/// Complete effective ACL and tenant-visible current catalog view for one
/// selected SourceAuthority snapshot. No copy is cached across reads.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct EffectiveCatalogAcl{
 pub tenant:TenantAuthority,pub membership:TenantMembership,pub direct_roles:DirectRoleAssignments,
 pub role_grants:Vec<RoleGrants>,pub authorization_revision:u64,pub catalogs:Vec<catalog::CatalogDescriptor>,
 pub checked:bool,pub authorized:bool,
}
fn acl_scan_upper(mut key:Vec<u8>)->io::Result<Vec<u8>>{
 while let Some(last)=key.pop(){if last!=u8::MAX{key.push(last+1);return Ok(key)}}
 Err(err("ACL key prefix has no finite bound"))
}
/// Resolve exactly one current membership by principal inside the same pinned
/// selected view. The ACL roster is bounded by the configured selected scan
/// capacity; duplicate memberships fail closed rather than selecting one.
fn resolve_principal_tenant(view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,
 principal:&str,limits:super::typed_apply::ApplyLimits)->io::Result<Option<String>>{
 let prefix=source_acl_prefix(g).map_err(err)?;let end=acl_scan_upper(prefix.clone())?;
 let mut cursor=view.state_cursor(StateFamily::State,ScanStart::Inclusive(&prefix),Some(&end)).map_err(err)?;
 let max_records=MAX_SOURCE_SELECTED_RECORDS;
 let max_bytes=limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES);
 let(mut records,mut bytes,mut found)=(0usize,0usize,None::<String>);
 loop{
  let page=cursor.next_page(32,max_bytes.max(1)).map_err(err)?;
  if page.has_more&&page.records.is_empty(){return Err(err("ACL membership scan made no progress"))}
  for record in &page.records{
   if !record.key.starts_with(&prefix){return Ok(found)}
   records=records.checked_add(1).ok_or_else(||err("ACL membership scan record overflow"))?;
   bytes=bytes.checked_add(record.key.len()).and_then(|n|n.checked_add(record.value.len()))
    .ok_or_else(||err("ACL membership scan byte overflow"))?;
   if records>max_records||bytes>max_bytes{return Err(err("ACL membership scan exceeds selected bound"))}
   let(rev,cell)=AclCell::decode(&record.value).map_err(err)?;prior(rev,applied.index)?;
   if cell.identity().key(g).map_err(err)?!=record.key{return Err(err("ACL membership scan key/body mismatch"))}
   if let AclCell::Membership(m)=cell{
    if m.principal==principal&&found.replace(m.tenant).is_some(){
     return Err(err("duplicate principal tenant membership"))
    }
   }
  }
  if !page.has_more{return Ok(found)}
 }
}
/// Shared exact selected ACL read for SQL metadata and FILE/Stage checks.
/// Tenant resolution, membership validation, complete direct-role grants,
/// authorization revision and catalog roster come from one pinned snapshot.
#[allow(clippy::too_many_arguments)]
fn read_effective_acl(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,
 tenant:Option<&str>,principal:&str,metadata_check:Option<&CatalogAclCheck>,file_check:Option<&FileAclCheck>,
 expected_authorization_revision:Option<u64>,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,
)->io::Result<Option<EffectiveCatalogAcl>>{
 if metadata_check.is_some()&&file_check.is_some(){return Err(err("ambiguous selected ACL check"))}
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,
  max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
  exhausted:false,membership,applied};
 if !selected.require_transport_subject(&RootActorRole::Coordinator,transport.certificate_sha256,None,transport,target,applied)?{
  return Ok(None);
 }
 let Some((current,_))=selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)?else{return Ok(None)};
 if &current!=target{return Ok(None)}
 let Some(raw)=selected.get(state_model::clock_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?)?else{return Ok(None)};
 let(rev,floor)=state_model::decode_clock(&raw).map_err(err)?;prior(rev,selected.previous)?;
 if now<floor{return Ok(None)}
 let tenant_owned=match tenant{
  Some(t)=>{if t.is_empty(){return Ok(None)}t.to_owned()},
  None=>{
   if metadata_check.is_some(){return Ok(None)}
   let Some(resolved)=resolve_principal_tenant(view,g,applied,principal,limits)?else{return Ok(None)};
   resolved
  },
 };
 let tenant=tenant_owned.as_str();
 let Some(AclCell::Tenant(t))=selected.acl(AclIdentity::Tenant(tenant.to_owned()))?else{return Ok(None)};
 if t.tenant!=tenant||!t.active{return Ok(None)}
 let Some(AclCell::Membership(m))=selected.acl(AclIdentity::Membership(tenant.to_owned(),principal.to_owned()))?else{return Ok(None)};
 let Some(AclCell::DirectRoles(d))=selected.acl(AclIdentity::DirectRoles(principal.to_owned()))?else{return Ok(None)};
 if d.roles.is_empty(){return Ok(None)}
 let mut role_grants=Vec::with_capacity(d.roles.len());
 for role in &d.roles{
  let Some(AclCell::RoleGrants(grants))=selected.acl(AclIdentity::RoleGrants(role.clone()))?else{return Ok(None)};
  role_grants.push(grants);
 }
 let Some(AclCell::AuthorizationRevision(authorization_revision))=selected.acl(AclIdentity::AuthorizationRevision)?else{return Ok(None)};
 if expected_authorization_revision.is_some_and(|expected|expected!=authorization_revision){return Ok(None)}
 let refs:Vec<&RoleGrants>=role_grants.iter().collect();
 let acl=CurrentAcl{tenant:&t,membership:&m,direct_roles:&d,role_grants:&refs};
 if acl.require_active(principal,tenant).is_err(){return Ok(None)}
 let mut catalogs=Vec::new();
 let scan=super::catalog_baseline_scan::scan_current_catalogs(view,g,applied,limits.scan_bytes,|descriptor,_record|{
  if descriptor.deployment_use==catalog::DeploymentUse::Serving
   &&(descriptor.allowed_tenants.is_empty()||descriptor.allowed_tenants.contains(&tenant.to_owned()))
   &&(t.allowed_catalogs.is_empty()||t.allowed_catalogs.contains(&descriptor.name)){
   catalogs.push(descriptor);
  }
  Ok(())
 });
 match scan{Ok(_)=>{},Err(failure)=>{return Err(failure)}}
 let checked=metadata_check.is_some()||file_check.is_some();
 let authorized=if let Some(c)=file_check{
  acl.require_file_acl(principal,tenant,c).is_ok()
 }else if let Some(c)=metadata_check{
  let target_present=catalogs.iter().any(|d|d.name==c.catalog);
  target_present&&acl.require_metadata(principal,tenant,&c.catalog,c.schema.as_deref(),c.table.as_deref(),&c.privilege).is_ok()
 }else{false};
 Ok(Some(EffectiveCatalogAcl{tenant:t,membership:m,direct_roles:d,role_grants,
  authorization_revision,catalogs,checked,authorized}))
}
/// Exact current tenant ACL view on one pinned selected source snapshot.
/// A missing/inactive tenant or membership, absent direct roles/role grants,
/// missing authorization revision or stale expected revision is denied (None).
/// Catalog rows are tenant-filtered only when the complete canonical roster
/// validates through the committed source domain budget.
#[allow(clippy::too_many_arguments)]
pub fn read_catalog_acl(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,
 tenant:&str,principal:&str,check:Option<&CatalogAclCheck>,expected_authorization_revision:Option<u64>,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,
)->io::Result<Option<EffectiveCatalogAcl>>{
 read_effective_acl(view,g,applied,target,Some(tenant),principal,check,None,expected_authorization_revision,
  transport,now,membership,limits)
}
/// Exact current FILE/Stage/storage-profile ACL view on one pinned selected
/// source snapshot. When tenant is absent, exactly one current membership for
/// principal is resolved inside that same selected snapshot; no copied ACL or
/// client-supplied tenant/role is trusted.
#[allow(clippy::too_many_arguments)]
pub fn read_file_acl(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,
 tenant:Option<&str>,principal:&str,check:Option<&FileAclCheck>,expected_authorization_revision:Option<u64>,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,
)->io::Result<Option<EffectiveCatalogAcl>>{
 read_effective_acl(view,g,applied,target,tenant,principal,None,check,expected_authorization_revision,
  transport,now,membership,limits)
}
/// Bounded read of managed Iceberg namespace/table bindings and current
/// metadata-location pointers for one authenticated Coordinator actor.
pub fn read_managed_iceberg_catalog(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,
 tenant:&str,principal:&str,catalog:&str,query:&meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogQuery,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,
)->io::Result<Option<meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogRead>>{
 managed_iceberg_catalog_apply::read(view,g,applied,target,tenant,principal,catalog,query,transport,now,membership,limits)
}
/// Original keyed OPEN lookup. The caller supplies no candidate session UUID
/// or prior transport deadline. Only an exact original committed receipt
/// after selected private current issuer/tenant can return the original revision zero.
pub fn read_source_sql_open_receipt(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,intent:&sql::SqlSessionOpenReadIntent,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,provider:&rustls::crypto::CryptoProvider,
 archive_evidence:Option<&meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,
)->io::Result<sql::SelectedSqlSessionRead>{
 use sql::SelectedSqlSessionRead::{ArchiveRequired,Unavailable};
 if intent.validate().is_err(){return Ok(Unavailable)}
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
 max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),exhausted:false,membership,applied};
 if !selected_session_reader(&mut selected,target,&intent.owner,transport,now,provider)?{return Ok(Unavailable)}
 let Some(SqlSessionCell::OpenIndex(index))=selected.session(sql::sql_open_index_key(g,&intent.owner,&intent.key_sha256).map_err(err)?)?else{return Ok(Unavailable)};
 let Some(SqlSessionCell::Head(head))=selected.session(sql::sql_head_key(g,index.session_id).map_err(err)?)?else{return Ok(Unavailable)};
 let Some((row_rev,SqlSessionCell::Revision(revision)))=selected.session_record(sql::sql_revision_key(g,index.session_id,0).map_err(err)?)?else{return Ok(Unavailable)};
 let operation=sql::open_receipt_operation_id(&intent.owner,intent.key_sha256).map_err(err)?;
 let receipt=match original_sql_receipt(&mut selected,target,&operation,archive_evidence)?{
  SqlReceiptLookup::Found(r)=>r,SqlReceiptLookup::ArchiveRequired(op)=>return Ok(ArchiveRequired(op)),SqlReceiptLookup::Missing=>return Ok(Unavailable),
 };
 let result=sql::SqlSessionReadObservation::from_open(intent,&index,&head,&revision,row_rev,&receipt,now).map_err(err)?;
 if selected.exhausted{return Ok(Unavailable)}Ok(result)
}
/// Same actual source transport, root/registry and original domain
/// authorization on a strong pinned read. No receipt is disclosed merely
/// because its operation identifier is known, and no write or actor mint
/// occurs here. The status RPC owns a separate live absolute deadline.
pub fn qualify_source_transport(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,target:&MetaScopeRoute,intent:&SourceIntent,
 transport:&meta_protocol::source_transport_model::SourceTransportActor,now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,limits:super::typed_apply::ApplyLimits,provider:&rustls::crypto::CryptoProvider,
)->io::Result<bool>{
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
  max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),exhausted:false,membership,applied};
 macro_rules! no{()=>{return Ok(false)}}
 let Some((policy,config))=selected_source_transport(&mut selected,target,intent,transport,now,provider)?else{no!()};
 // These are the identical original current ACL/coordinator+anchor and
 // selected signed source worker facts used by the Apply paths.
 fn owner(execution:&str,id:&str,inc:&str,fence:i64,cert:[u8;32],rev:u64)->source_publication_model::DdlExecutionOwner{
  source_publication_model::DdlExecutionOwner{execution_id:execution.into(),owner_id:id.into(),owner_incarnation:inc.into(),fence,
   coordinator_certificate_sha256:cert,coordinator_enrollment_revision:rev}
 }
 fn require_write(s:&mut Selected<'_, '_>,source:&source_publication_model::SourceIdentity,principal:&str,owner:&source_publication_model::DdlExecutionOwner,
   target:&MetaScopeRoute,now:meta_protocol::command_model::InstantValue)->io::Result<bool>{
  if s.ddl_owner(owner,target,now)?.is_none(){return Ok(false)}
  let Some(acl)=load_acl(s,&source.table.tenant,principal)?else{return Ok(false)};let refs=acl.refs();
  if acl.view(&refs).require_insert(principal,&source.table).is_err(){return Ok(false)}
  let Some(CatalogCell::Current(c))=s.catalog(catalog::catalog_current_key(s.generation,&source.table.catalog).map_err(err)?)?else{return Ok(false)};
  if c.require_lance_source(&source.table,&source.deployment_incarnation,source.deployment_revision,&source.dataset_uri).is_err(){return Ok(false)}
  let Some(SourceCell::Head(h))=s.source(source_publication_model::source_head_key(s.generation,source).map_err(err)?)?else{return Ok(false)};
  Ok(&h.source==source)
 }
 fn require_task_subject(s:&mut Selected<'_, '_>,p:&meta_protocol::source_task_model::OriginalTaskOwner,target:&MetaScopeRoute,now:meta_protocol::command_model::InstantValue)->io::Result<bool>{
  let Ok(lance)=p.source.lance()else{return Ok(false)};let Some(o)=load_subject(s,p.execution.as_bytes())?else{return Ok(false)};
  Ok(o.current(target,now)?.require(target,&o.subject).is_ok()&&o.subject.principal==p.principal&&o.subject.tenant==lance.table.tenant&&o.subject.original_query_admission_sha256==p.query_admission_sha256)
 }
 match intent{
  SourceIntent::Accept(i)=>{
   if !require_write(&mut selected,&i.source,&i.principal,&owner(&i.execution_id,&i.owner_id,&i.owner_incarnation,i.fence,i.coordinator_certificate_sha256,i.coordinator_enrollment_revision),target,now)?{no!()}
  },
  SourceIntent::Prepare(i)=>{
   if !require_write(&mut selected,&i.source,&i.principal,&owner(&i.execution_id,&i.owner_id,&i.owner_incarnation,i.fence,i.coordinator_certificate_sha256,i.coordinator_enrollment_revision),target,now)?{no!()}
  },
  SourceIntent::Stage(i)=>{
   let w=&i.write;if !require_write(&mut selected,&w.source,&w.principal,&owner(&w.execution_id,&w.owner_id,&w.owner_incarnation,w.fence,w.coordinator_certificate_sha256,w.coordinator_enrollment_revision),target,now)?{no!()}
   let Some(SourceCell::Head(h))=selected.source(source_publication_model::source_head_key(g,&w.source).map_err(err)?)?else{no!()};
   let stable=w.source.stable_scope(&h.schema_sha256).map_err(err)?;
   let stage=selected.source(source_publication_model::original_stage_key(g,&w.fingerprint).map_err(err)?)?;
   let transfer=selected.source(source_publication_model::original_frame_transfer_key(g,&w.fingerprint).map_err(err)?)?;
   let worker=match &i.action{
    SourceStageAction::Issue(v)=>v.producer.clone(),
    SourceStageAction::FrameReserve{stage_issue,..}=>stage_issue.producer.clone(),
    SourceStageAction::FrameStart|SourceStageAction::FrameAck{..}|SourceStageAction::FrameVerify{..}=>{
     let Some(SourceCell::FrameTransfer(t))=&transfer else{no!()};t.stage_issue.producer.clone()
    },
    SourceStageAction::IssueObserver{observer,..}=>observer.observer.clone(),
    SourceStageAction::ObserveCandidate{..}=>{let Some(SourceCell::Stage(s))=&stage else{no!()};
     let Some(o)=&s.observer else{no!()};o.observer.clone()},
    _=>{let Some(SourceCell::Stage(s))=&stage else{no!()};s.issue.producer.clone()}
   };
   let Some(current)=selected.stage_worker(&worker,stable,target,now,provider)?else{no!()};
   if current.current(target,now).require_stable(&worker,stable,i.action.may_enter_io()).is_err(){no!()}
   let(role,cert,_)=intent.transport_subject();if role==RootActorRole::Worker&&cert!=worker.certificate_sha256{no!()}
  },
  SourceIntent::Task(i)=>{
   use meta_protocol::source_task_model::SourceTaskAction;
   let p=&i.plan.authority;let Ok(lance)=p.source.lance()else{no!()};if !require_write(&mut selected,lance,&p.principal,&owner(&p.execution,&p.owner,&p.owner_incarnation,p.fence,p.coordinator_certificate_sha256,p.coordinator_enrollment_revision),target,now)?||!require_task_subject(&mut selected,p,target,now)?{no!()}
   let worker=match &i.action{
    SourceTaskAction::Issue{task}=>Some((task.worker.clone(),true)),
    SourceTaskAction::Register{task}=>{if task.require_plan(&i.plan).is_err(){no!()}Some((task.worker.clone(),true))},
    SourceTaskAction::Finish{task_id,..}=>{let Some(SourceCell::Task(t))=selected.source(source_publication_model::original_task_key(g,&p.execution,task_id).map_err(err)?)?else{no!()};Some((t.worker,false))},
    _=>None
   };
   if let Some((worker,issuing))=worker{
    let stable=lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
    let Some(current)=selected.stage_worker(&worker,stable,target,now,provider)?else{no!()};
    if current.current(target,now).require_stable(&worker,stable,issuing).is_err(){no!()}
    let(role,cert,_)=intent.transport_subject();if role==RootActorRole::Worker&&cert!=worker.certificate_sha256{no!()}
   }
  },
  SourceIntent::TaskFrame(i)=>{
   let p=&i.owner;let Ok(lance)=p.source.lance()else{no!()};if !require_write(&mut selected,lance,&p.principal,&owner(&p.execution,&p.owner,&p.owner_incarnation,p.fence,p.coordinator_certificate_sha256,p.coordinator_enrollment_revision),target,now)?||!require_task_subject(&mut selected,p,target,now)?{no!()}
   if selected.qualification(lance.stable_scope(&p.base_schema_sha256).map_err(err)?,provider)?.is_none(){no!()}
  },
  SourceIntent::RevokeInsertRestrict(i)=>{
   if selected.ddl_owner(&i.owner,target,now)?.is_none()||!active_tenant_member(&mut selected,&i.table.tenant,&i.actor_principal)?{no!()}
   let Some(o)=load_subject(&mut selected,i.owner.execution_id.as_bytes())?else{no!()};
   if o.current(target,now)?.require(target,&o.subject).is_err()||o.subject.principal!=i.actor_principal||o.subject.tenant!=i.table.tenant||
      o.subject.commitment().map_err(err)?!=i.subject_attestation_sha256||o.subject.statement_sha256!=i.statement_sha256(i.owner.execution_id.as_bytes()).map_err(err)?{no!()}
  },
  SourceIntent::Catalog(i)=>{
   let Some(subject)=exact_catalog_subject(&mut selected,i,&policy)?else{no!()};
   if let CatalogMutation::Ack{actor,start,revision,draft,..}=&i.action{
    let Some(CatalogCell::ConfigTransfer(t))=selected.catalog(catalog::catalog_config_transfer_key(g,&draft.projection.name).map_err(err)?)?else{no!()};
    use meta_protocol::source_input_frame::FrameTransferPhase;
    if !exact_catalog_slot(i,&t,&policy,&config)?||t.start_actor.as_ref()!=Some(actor)||draft.target.require_matches(revision,4*1024*1024).is_err()||
     !matches!(&t.phase,FrameTransferPhase::Started{start_sha256} if start_sha256==start)&&!matches!(&t.phase,FrameTransferPhase::Acknowledged{start_sha256,revision:old}|FrameTransferPhase::Verified{start_sha256,revision:old} if start_sha256==start&&old==revision){no!()}
   }else if !live_catalog_authority(&mut selected,i,&subject,target,now)?{no!()}
  },
  SourceIntent::AttestSubject(i)=>{
   let Some(admission)=selected.admission(&i.query_operation_id)?else{no!()};
   let Some((enrollment,enrollment_revision,root))=selected.issuer(i.issuer_certificate_sha256)?else{no!()};
   let current=CurrentSubjectIssuer{route:target,root_route:&root,enrollment:&enrollment,enrollment_revision,original_admission:admission.evidence().map_err(err)?,current_at:now};
   if current.require(target,i).is_err()||!active_tenant_member(&mut selected,&i.tenant,&i.principal)?{no!()}
  },
  SourceIntent::SqlSession(i)=>{
   let Some((enrollment,enrollment_revision,root))=selected.issuer(i.actor.issuer_certificate_sha256)?else{no!()};
   let current=CurrentSessionIssuer{root:&root,route:target,enrollment:&enrollment,enrollment_revision,certificate_sha256:i.actor.issuer_certificate_sha256,authenticated_owner:&i.actor.owner,effective_at:now};
   if current.require(target,&i.actor.owner,&i.actor.issuer_certificate_sha256,i.actor.enrollment_revision).is_err()||!active_tenant_member(&mut selected,&i.actor.owner.tenant,&i.actor.owner.principal)?{no!()}
  },
  SourceIntent::FreezeQuery(i)=>{
   if !live_query_issuer(&mut selected,i,target,now)?{no!()}
  },
  SourceIntent::Qualify(i)=>{
   let Some(SourceCell::Head(h))=selected.source(source_publication_model::source_head_key(g,&i.source).map_err(err)?)?else{no!()};
   if h.source!=i.source||h.schema_sha256!=i.physical_schema_sha256||i.verify(&policy,provider).is_err(){no!()}
   let Some(CatalogCell::Current(c))=selected.catalog(catalog::catalog_current_key(g,&i.source.table.catalog).map_err(err)?)?else{no!()};
   if c.require_lance_source(&i.source.table,&i.source.deployment_incarnation,i.source.deployment_revision,&i.source.dataset_uri).is_err(){no!()}
  },
  SourceIntent::ManagedIcebergCatalog(i)=>{if !managed_iceberg_catalog_apply::authorize(&mut selected,i,target,now)?{no!()}},
  // Dedicated pending root-admin entry is not an ordinary status/prepare.
  SourceIntent::ManagedFormat(i)=>{if managed_format_apply::select(&mut selected,i,target,now)?.is_none(){no!()}},
  SourceIntent::FileSpace(_)|SourceIntent::StorageProfile(_)=>{if !source_file_apply::require_authority(&mut selected,target,now,intent)?{no!()}},
  SourceIntent::QualifyCatalogConfig(_)=>no!(),
  SourceIntent::QualifyNativeProofPolicy(i)=>{let _signature_only=managed_native_policy_apply::verify_signature_cut(&mut selected,i,target,now,provider)?;no!()},
 }
 Ok(!selected.exhausted)
}

/// Exact original task-selection verification outside replicated apply. Raw
/// canonical TaskRequest, TaskAdmissionSealRequest and unissued WriteOutputBinding
/// bytes are accepted only after every current original source, ACL, catalog,
/// admission, subject, execution anchor, qualification and Worker check passes.
/// The derived plan/task enter the existing deterministic registration action.
pub fn prepare_original_task_selection(
 view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,
 route:&MetaScopeRoute,transport:&meta_protocol::source_transport_model::SourceTransportActor,
 request:&meta_protocol::source_task_model::OriginalTaskSelectionRequest,
 now:meta_protocol::command_model::InstantValue,
 membership:meta_protocol::storage_model::PersistedStoredMembership,
 limits:super::typed_apply::ApplyLimits,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<(meta_protocol::source_task_model::OriginalSourceTaskPlan,meta_protocol::source_task_model::OriginalSourceTask)>>{
 use meta_protocol::original_v2::pangrova::protocol::v2::write_output_binding::Binding;
 use meta_protocol::source_publication_model::SourceIdentity;
 use meta_protocol::source_acl_model::TableIdentity;
 use meta_protocol::source_task_model::{OriginalTaskOwner,OriginalTaskSource,OriginalSourceTaskPlan,TaskFrameRole,CurrentSourceTask};
 use meta_protocol::worker_model::{WorkerIdentity,WorkerRegistrationRecord,WorkerLeaseRecord};
 use sha2::Digest;
 macro_rules! no{()=>{return Ok(None)}}
 if request.validate_selector().is_err(){no!()}
 let Some((raw_request,raw_seal,raw_write))=meta_protocol::source_task_model::decode_canonical_original_task_frames(
  request.raw_request.as_slice(),request.raw_seal.as_slice(),request.raw_write_binding.as_slice())
  .map_err(|_| err("noncanonical original task request bytes"))? else{no!()};
 let Some(attempt)=raw_request.attempt.as_ref() else{no!()};
 if attempt.query_or_job_id!=request.execution_id||attempt.task_id!=request.task_id{no!()}
 if raw_seal.attempt.as_ref()!=Some(attempt)||raw_seal.deadline_epoch_ms!=raw_request.deadline_epoch_ms{no!()}
 let now_ms=i128::from(now.epoch_second)*1000+i128::from(now.nano/1_000_000);
 if raw_request.deadline_epoch_ms==0||i128::from(raw_request.deadline_epoch_ms)<=now_ms{no!()}
 let Some(owner)=attempt.execution_owner.as_ref() else{no!()};
 if owner.owner_id.is_empty()||owner.owner_incarnation.is_empty()||owner.fencing_token==0||owner.fencing_token>i64::MAX as u64{no!()}
 let Some(worker_identity)=attempt.worker_execution_identity.as_ref() else{no!()};
 let Some(sec)=raw_request.security.as_ref() else{no!()};
 if sec.tenant_id.is_empty()||sec.principal.is_empty(){no!()}
 let Some(write)=raw_request.execution_options.as_ref().and_then(|e|e.write.as_ref()) else{no!()};
 if write.write_mode!="INSERT"||write.target_table.is_empty(){no!()}
 let Some(bound)=write.output_binding.as_ref().and_then(|b|b.binding.as_ref()) else{no!()};
 let Binding::Lance(bound)=bound else{no!()};
 let Some(original)=raw_write.binding.as_ref() else{no!()};
 let Binding::Lance(original)=original else{no!()};
 if original.original_input_task.is_some()||original.ordinary_file.is_some()||!original.ordinary_file_vectors.is_empty(){no!()}
 let Some(base)=original.base_snapshot.as_ref() else{no!()};
 let Some(catalog_ref)=original.catalog.as_ref() else{no!()};
 if base.exact_revision_scope_sha256.len()!=32||base.table_id.is_empty()||base.dataset_uri.is_empty()||
  base.table_generation==0||catalog_ref.catalog_incarnation_id.is_empty()||catalog_ref.catalog_revision==0{no!()}
 let Some(allocation)=original.original_input_allocation.as_ref() else{no!()};
 if bound.original_input_task.is_none(){no!()}
 let mut target_parts=write.target_table.split('.');
 let(Some(catalog_name),Some(schema_name),Some(table_name),None)=(target_parts.next(),target_parts.next(),target_parts.next(),target_parts.next()) else{no!()};
 if catalog_name.is_empty()||schema_name.is_empty()||table_name.is_empty()||catalog_ref.catalog_name!=catalog_name{no!()}
 let exact_storage:[u8;32]=base.exact_revision_scope_sha256.as_slice().try_into().map_err(|_| err("exact source scope digest length"))?;
 let source=SourceIdentity{table:TableIdentity{tenant:sec.tenant_id.clone(),catalog:catalog_name.to_owned(),
  schema:schema_name.to_owned(),table:table_name.to_owned()},table_id:base.table_id.clone(),dataset_uri:base.dataset_uri.clone(),
  generation:base.table_generation,deployment_incarnation:catalog_ref.catalog_incarnation_id.clone(),
  deployment_revision:catalog_ref.catalog_revision,exact_storage_scope_sha256:exact_storage};
 let mut selected=Selected{view,generation:g,previous:applied.index,raw:BTreeMap::new(),bytes:0,
  max_records:limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),max_bytes:limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
  exhausted:false,membership,applied};
 let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,&source).map_err(err)?)? else{no!()};
 if head.source!=source||head.accepted.is_none(){no!()}
 let Some((execution_route,_))=selected.active_route(meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE)? else{no!()};
 let Some(anchor)=selected.original_execution_anchor(&request.execution_id,&owner.owner_id,&owner.owner_incarnation,owner.fencing_token as i64)? else{no!()};
 let Some(acl)=load_acl(&mut selected,&source.table.tenant,&sec.principal)? else{no!()};
 let refs=acl.refs();let current_acl=acl.view(&refs);
 if current_acl.require_insert(&sec.principal,&source.table).is_err(){no!()}
 if !selected.coordinator_owner(transport.certificate_sha256,transport.enrollment_revision,&owner.owner_id,&owner.owner_incarnation,route,now)?{no!()}
 let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&source.table.catalog).map_err(err)?)? else{no!()};
 let Some(admission)=selected.admission(request.execution_id.as_bytes())? else{no!()};
 let Some(subject)=load_subject(&mut selected,request.execution_id.as_bytes())? else{no!()};
 let issuer=subject.current(route,now)?;
 if issuer.require(route,&subject.subject).is_err()||subject.subject.tenant!=source.table.tenant||subject.subject.principal!=sec.principal{no!()}
 let stable=source.stable_scope(&head.schema_sha256).map_err(err)?;
 let worker_identity=WorkerIdentity{worker_id:request.worker_id.clone(),admission_domain_id:worker_identity.admission_domain_id.clone(),incarnation_id:worker_identity.incarnation_id.clone()};
 if worker_identity.worker_id.is_empty()||worker_identity.admission_domain_id.is_empty()||worker_identity.incarnation_id.is_empty(){no!()}
 let Some(registration_raw)=selected.get(worker_model::registration_key(g,WORKER_REGISTRY_SCOPE,&worker_identity).map_err(err)?)? else{no!()};
 let registration=WorkerRegistrationRecord::decode(&registration_raw).map_err(err)?;
 let Some(lease_raw)=selected.get(worker_model::lease_key(g,WORKER_REGISTRY_SCOPE,&worker_identity).map_err(err)?)? else{no!()};
 let lease=WorkerLeaseRecord::decode(&lease_raw).map_err(err)?;
 let member=WorkerMember::join_records(registration,lease).map_err(err)?;
 if member.registration.identity!=worker_identity{no!()}
 let Some(process_raw)=selected.get(root_directory_model::RootActorProcess::worker_identity_key(g,&worker_identity).map_err(err)?)? else{no!()};
 let(process_revision,process)=RootActorProcess::decode(&process_raw).map_err(err)?;prior(process_revision,selected.previous)?;
 let Some(actor_raw)=selected.get(root_directory_model::actor_enrollment_key(g,process.certificate_sha256).map_err(err)?)? else{no!()};
 let(enrollment_revision,enrollment)=RootActorEnrollment::decode(&actor_raw).map_err(err)?;
 if !selected.actor_process(&enrollment,enrollment_revision)?{no!()}
 let worker=StageWorker{fence:member.fence.clone(),certificate_sha256:process.certificate_sha256,enrollment_revision,registration_revision:member.registration_revision};
 let Some(selected_worker)=selected.stage_worker(&worker,stable,route,now,provider)? else{no!()};
 let qualification=selected_worker.qualification.clone();
 let logical_target=meta_protocol::immutable_root_ref::ImmutableObjectTarget{provider:request.write_binding_frame.provider,
  scope_sha256:request.write_binding_frame.scope_sha256,object_key:request.write_binding_frame.object_key.clone(),
  size_bytes:request.write_binding_frame.size_bytes,content_sha256:request.write_binding_frame.content_sha256};
 qualification.frame_provider.require_task_target(&OriginalTaskOwner{
  source:OriginalTaskSource::Lance(source.clone()),execution_scope:meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),
  execution:request.execution_id.clone(),principal:sec.principal.clone(),owner:owner.owner_id.clone(),owner_incarnation:owner.owner_incarnation.clone(),
  fence:owner.fencing_token as i64,coordinator_certificate_sha256:transport.certificate_sha256,coordinator_enrollment_revision:transport.enrollment_revision,
  query_admission_sha256:admission.commitment().map_err(err)?,authorization_receipt_sha256:request.authorization_receipt_sha256,
  base_head_revision:head.head_revision,base_version:head.version,base_schema_sha256:head.schema_sha256},&TaskFrameRole::Logical,&logical_target).map_err(|_|err("logical source frame differs from qualification policy"))?;
 let request_role=TaskFrameRole::Request{stage:attempt.stage_id,partition:attempt.partition_id,task:attempt.task_id.clone()};
 let request_target=meta_protocol::immutable_root_ref::ImmutableObjectTarget{provider:request.request_frame.provider,
  scope_sha256:request.request_frame.scope_sha256,object_key:request.request_frame.object_key.clone(),
  size_bytes:request.request_frame.size_bytes,content_sha256:request.request_frame.content_sha256};
 let authority=OriginalTaskOwner{source:OriginalTaskSource::Lance(source.clone()),
  execution_scope:meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),execution:request.execution_id.clone(),
  principal:sec.principal.clone(),owner:owner.owner_id.clone(),owner_incarnation:owner.owner_incarnation.clone(),fence:owner.fencing_token as i64,
  coordinator_certificate_sha256:transport.certificate_sha256,coordinator_enrollment_revision:transport.enrollment_revision,
  query_admission_sha256:admission.commitment().map_err(err)?,authorization_receipt_sha256:request.authorization_receipt_sha256,
  base_head_revision:head.head_revision,base_version:head.version,base_schema_sha256:head.schema_sha256};
 qualification.frame_provider.require_task_target(&authority,&request_role,&request_target).map_err(|_|err("request source frame differs from qualification policy"))?;
 if !request.partitions.contains(&(attempt.stage_id,attempt.partition_id)){no!()}
 let logical_allocation_sha256:[u8;32]=sha2::Sha256::digest(meta_protocol::source_task_model::encode_original_arrow_input_allocation(allocation)).into();
 let plan=OriginalSourceTaskPlan{authority,logical_allocation_sha256,original_write_binding:request.write_binding_frame.clone(),partitions:request.partitions.clone()};
 let current=CurrentSourceTask{head:&head,route,execution_route:&execution_route,acl:current_acl,catalog:&catalog,anchor:&anchor,
  admission:&admission,current_at:now,coordinator_certificate_sha256:transport.certificate_sha256,coordinator_enrollment_revision:transport.enrollment_revision};
 let selected_worker_view=selected_worker.current(route,now);
 let task=meta_protocol::source_task_model::verify_original_task_issue(&plan,&current,&selected_worker_view,worker,
  request.request_frame.clone(),&request.raw_request,&request.raw_seal,&request.raw_write_binding)
  .map_err(|_|err("original task selection differs from verified request"))?;
 if task.execution!=request.execution_id||task.task_id!=request.task_id||task.stage<0||task.partition<0||task.require_plan(&plan).is_err(){no!()}
 let seal_sha:[u8;32]=sha2::Sha256::digest(&request.raw_seal).into();
 if task.exact_request!=request.request_frame||task.admission_seal_sha256!=seal_sha{no!()}
 Ok(Some((plan,task)))
}

/// Call only from the sole typed_apply before generic hot replay. Source
/// public ACCEPT must recheck original current ACL even if exact receipt exists.
pub fn stage_source_authority(view:&ReadView<'_>,g:u64,previous_id:Option<meta_protocol::storage_model::PersistedLogId>,applied:meta_protocol::storage_model::PersistedLogId,cmd:&SourceAuthorityCommand,batch:&mut AtomicBatch,limits:super::typed_apply::ApplyLimits,snapshot_limits:meta_protocol::snapshot_model::SnapshotLimits,provider:&rustls::crypto::CryptoProvider)->io::Result<TypedResponse>{
 cmd.validate().map_err(err)?;
 let revision=applied.index;
 let previous=previous_id.map(|v|v.index);
 let reject=|reason|TypedResponse::SourceAuthorityRejected{operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,applied_revision:revision,reason};
 let unavailable=||TypedResponse::ArchiveUnavailable{operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,applied_revision:revision};
 let prev=previous.ok_or_else(||err("source authority before explicit applied baseline"))?;
 // The sole ApplyCore has already compared the exact HardState membership preimage.
 let membership_raw=view.read(Family::HardState, state_model::APPLIED_MEMBERSHIP_KEY).map_err(err)?.ok_or_else(||err("missing applied membership"))?;
 let membership=meta_protocol::storage_model::PersistedStoredMembership::decode(&membership_raw,snapshot_limits.membership).map_err(err)?;
 let prior_id=previous_id.ok_or_else(||err("source transport lacks applied log identity"))?;
 let mut selected=Selected::at_prior(view,g,prior_id,membership,limits);
 let Some((route,activation))=selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)?else{selected.compare(batch)?;return Ok(reject(if selected.exhausted{SourceAuthorityRejection::Capacity}else{SourceAuthorityRejection::StaleRoute}))};
 if route!=cmd.route||activation!=cmd.activation_version{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::StaleRoute));}
 if !selected.require_transport(&cmd.intent,&cmd.transport_actor,&route,prior_id)?{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::PermissionDenied))}

 let domain_key=source_domain_budget_key(g).map_err(err)?;
 let Some(domain_raw)=selected.get(domain_key.clone())?else{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::Capacity))};
 let(domain_rev,domain)=SourceDomainBudget::decode(&domain_raw).map_err(err)?;prior(domain_rev,prev)?;
 let Some(scope_policy)=selected.source_policy()?else{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::PermissionDenied))};
 let config_key=meta_protocol::source_qualification_model::catalog_config_qualification_key(g).map_err(err)?;
 let Some(config_raw)=selected.get(config_key)?else{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::PermissionDenied))};
 let(config_revision,config)=meta_protocol::source_qualification_model::InstallCatalogConfigQualification::decode(&config_raw).map_err(err)?;
 prior(config_revision,prev)?;
 if config.verify(&scope_policy,provider).is_err(){selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::PermissionDenied))}

 if domain.max_records!=scope_policy.maximum_records||domain.max_bytes!=scope_policy.maximum_bytes||
    domain.max_catalog_records!=scope_policy.catalog_baseline_max_records||domain.max_catalog_bytes!=scope_policy.catalog_baseline_max_bytes{
    return Err(err("original source domain budget differs from committed scope policy"))
 }
 if domain.max_records>snapshot_limits.max_records||domain.max_bytes>snapshot_limits.max_stream_bytes{return Err(err("local voter cannot cover committed source-domain capacity"))}
 let clock_key=state_model::clock_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?;
 // Gate owns clock/budget/hot comparisons for early terminal responses;
 // proven-new planner owns them below, never duplicate the comparison.
 let clock_raw=view.read(Family::State,&clock_key).map_err(err)?.ok_or_else(||err("missing original source authority clock"))?;
 let(cr,floor)=state_model::decode_clock(&clock_raw).map_err(err)?;prior(cr,prev)?;
 if cmd.observed_at<floor{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::ClockRegression));}
 let clock=cmd.observed_at;
 let proven_new;
 macro_rules! deny{()=>{{selected.compare(batch)?;return Ok(reject(if selected.exhausted{SourceAuthorityRejection::Capacity}else{SourceAuthorityRejection::PermissionDenied}));}}}
 macro_rules! gate_here{()=>{{
  if selected.exhausted{deny!();}
  let decision=gate(view,g,prev,cmd,batch)?;
  match decision{AdmissionDecision::Conflict=>{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::Conflict));},
    AdmissionDecision::NotAdmittedUnavailable=>{selected.compare(batch)?;return Ok(unavailable());},_=>()}
  proven_new=matches!(&decision,AdmissionDecision::ProvenNewOperation);
  if proven_new&&!super::recovery_horizon::source_custody_completion(&cmd.intent)&&!super::recovery_horizon::require_current(view,g,prior_id,&route,clock,snapshot_limits.membership,batch)?{selected.compare(batch)?;return Ok(unavailable());}
  decision
 }}}
 let mut catalog_watch=None;
 let mut format_domain=domain;
 let mut native_reserve=None;
 let mutation=match &cmd.intent{
  SourceIntent::Accept(i)=>{
   let Some(acl)=load_acl(&mut selected,&i.source.table.tenant,&i.principal)?else{deny!()};
   let refs=acl.refs();let current_acl=acl.view(&refs);
   if current_acl.require_insert(&i.principal,&i.source.table).is_err(){deny!();}
   if !selected.coordinator_owner(i.coordinator_certificate_sha256,i.coordinator_enrollment_revision,&i.owner_id,&i.owner_incarnation,&route,clock)?{deny!();}
   let Some((execution_route,_))=selected.active_route(&i.execution_scope_id)?else{deny!()};
   if execution_route.cluster_incarnation!=route.cluster_incarnation||execution_route.group_id!=route.group_id{deny!();}
   let Some(anchor)=selected.original_execution_anchor(&i.execution_id,&i.owner_id,&i.owner_incarnation,i.fence)?else{deny!()};
   let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,&i.source).map_err(err)?)?else{deny!()};
   let Some(SourceCell::Reservation(reservation))=selected.source(source_publication_model::original_reservation_key(g,&i.fingerprint).map_err(err)?)?else{deny!()};
   let Some(SourceCell::Journal(journal))=selected.source(source_publication_model::original_journal_key(g,&i.execution_id).map_err(err)?)?else{deny!()};
   let Some(SourceCell::ObservedStage(stage))=selected.source(source_publication_model::original_stage_seal_key(g,&i.fingerprint).map_err(err)?)?else{deny!()};
   if stage.commitment().map_err(err)?!=reservation.seal_receipt_sha256||stage.allocation_sha256!=reservation.original_allocation_sha256
      ||stage.candidate!=reservation.candidate||stage.execution_id!=reservation.execution_id||stage.source!=reservation.source
      ||stage.elected_objects_sha256!=reservation.elected_objects_sha256||stage.original_preparation_sha256!=reservation.original_preparation_sha256{deny!();}

   let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&i.source.table.catalog).map_err(err)?)?else{deny!()};
   let current=CurrentSourceAccept{route:&route,effective_at:clock,activation_version:activation,acl:current_acl,anchor:&anchor,execution_route:&execution_route,catalog:&catalog,
    head:&head,reservation:&reservation,journal:&journal,exact_eager_insert_authorization_sha256:journal.authorization_receipt_sha256,current_coordinator_certificate_sha256:i.coordinator_certificate_sha256,current_coordinator_enrollment_revision:i.coordinator_enrollment_revision};
   // The selected journal is the sole exact eager INSERT profile, written
   // only by the original qualified input/seal admission. No request can
   // fabricate its typed state. Missing producer/cell leaves this denied.
   if cmd.require_accept(&current).is_err(){deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok(plan)=cmd.plan_accept(&current,old,revision)else{deny!()};
   Mutation{changes:source_rows(g,revision,plan.source_changes)?,receipt:plan.receipt,entered_now:false}
  }
  SourceIntent::Prepare(i)=>{
   let Some(acl)=load_acl(&mut selected,&i.source.table.tenant,&i.principal)?else{deny!()};
   let refs=acl.refs();let current_acl=acl.view(&refs);
   if current_acl.require_insert(&i.principal,&i.source.table).is_err(){deny!();}
   if !selected.coordinator_owner(i.coordinator_certificate_sha256,i.coordinator_enrollment_revision,&i.owner_id,&i.owner_incarnation,&route,clock)?{deny!();}
   let Some((execution_route,_))=selected.active_route(&i.execution_scope_id)?else{deny!()};
   let Some(anchor)=selected.original_execution_anchor(&i.execution_id,&i.owner_id,&i.owner_incarnation,i.fence)?else{deny!()};
   let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,&i.source).map_err(err)?)?else{deny!()};
   let Some(SourceCell::Journal(journal))=selected.source(source_publication_model::original_journal_key(g,&i.execution_id).map_err(err)?)?else{deny!()};
   let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&i.source.table.catalog).map_err(err)?)?else{deny!()};
   let stored=selected.source(source_publication_model::original_reservation_key(g,&i.fingerprint).map_err(err)?)?;
   let (allocation,sealed)=match stored{None=>(None,None),Some(SourceCell::Allocated(a))=>(Some(a),None),
    Some(SourceCell::Reservation(r))=>(None,Some(r)),_=>return Err(err("original reservation key changed kind"))};
   let observed=match selected.source(source_publication_model::original_stage_seal_key(g,&i.fingerprint).map_err(err)?)?{
    None=>None,Some(SourceCell::ObservedStage(s))=>Some(s),_=>return Err(err("original stage seal key changed kind"))};
   // Only the actual elected-input stage lifecycle can create ObservedStage.
   // SourcePrepare contains no provider or worker receipt body to manufacture it.
   let current=CurrentSourcePrepare{route:&route,execution_route:&execution_route,effective_at:clock,acl:current_acl,
    anchor:&anchor,catalog:&catalog,head:&head,journal:&journal,allocation:allocation.as_ref(),sealed:sealed.as_ref(),
    selected_stage:observed.as_ref(),coordinator_certificate_sha256:i.coordinator_certificate_sha256,coordinator_enrollment_revision:i.coordinator_enrollment_revision};
   if i.require(&current).is_err(){deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok((changes,receipt))=cmd.plan_prepare(&current,old,revision,activation)else{deny!()};
   Mutation{changes:source_rows(g,revision,changes)?,receipt,entered_now:false}
  }
  SourceIntent::Stage(i)=>{
   let w=&i.write;
   let Some(acl)=load_acl(&mut selected,&w.source.table.tenant,&w.principal)?else{deny!()};
   let refs=acl.refs();let current_acl=acl.view(&refs);
   if current_acl.require_insert(&w.principal,&w.source.table).is_err(){deny!();}
   if !selected.coordinator_owner(w.coordinator_certificate_sha256,w.coordinator_enrollment_revision,&w.owner_id,&w.owner_incarnation,&route,clock)?{deny!();}
   let Some((execution_route,_))=selected.active_route(&w.execution_scope_id)?else{deny!()};
   let Some(anchor)=selected.original_execution_anchor(&w.execution_id,&w.owner_id,&w.owner_incarnation,w.fence)?else{deny!()};
   let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,&w.source).map_err(err)?)?else{deny!()};
   let Some(SourceCell::Journal(journal))=selected.source(source_publication_model::original_journal_key(g,&w.execution_id).map_err(err)?)?else{deny!()};
   let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&w.source.table.catalog).map_err(err)?)?else{deny!()};
   let Some(SourceCell::Allocated(allocation))=selected.source(source_publication_model::original_reservation_key(g,&w.fingerprint).map_err(err)?)?else{deny!()};
   let frame=match selected.source(source_publication_model::original_stage_input_frame_key(g,&w.fingerprint).map_err(err)?)?{None=>None,Some(SourceCell::StageInputFrame(frame))=>Some(frame),_=>return Err(err("original frame state wrong kind"))};
   let transfer=match selected.source(source_publication_model::original_frame_transfer_key(g,&w.fingerprint).map_err(err)?)?{None=>None,Some(SourceCell::FrameTransfer(transfer))=>Some(transfer),_=>return Err(err("original frame transfer state wrong kind"))};
   let stage=match selected.source(source_publication_model::original_stage_key(g,&w.fingerprint).map_err(err)?)?{None=>None,Some(SourceCell::Stage(s))=>Some(s),_=>return Err(err("source stage state has wrong kind"))};
   let observed=match selected.source(source_publication_model::original_stage_seal_key(g,&w.fingerprint).map_err(err)?)?{None=>None,Some(SourceCell::ObservedStage(s))=>Some(s),_=>return Err(err("source stage observation key wrong kind"))};
   let expected=match &i.action{
    SourceStageAction::Issue(issue)=>&issue.producer,
    SourceStageAction::FrameReserve{stage_issue,..}=>&stage_issue.producer,
    SourceStageAction::FrameStart|SourceStageAction::FrameAck{..}|SourceStageAction::FrameVerify{..}=>{let Some(t)=&transfer else{deny!()};&t.stage_issue.producer},
    SourceStageAction::IssueObserver{observer,..}=>&observer.observer,
    SourceStageAction::ObserveCandidate{..}=>{let Some(observer)=stage.as_ref().and_then(|s|s.observer.as_ref())else{deny!()};&observer.observer},
    _=>{let Some(stage)=stage.as_ref()else{deny!()};&stage.issue.producer},
   };
   let stable=allocation.source.stable_scope(&allocation.base_schema_sha256).map_err(err)?;
   let Some(worker)=selected.stage_worker(expected,stable,&route,clock,provider)?else{deny!()};
   let original=CurrentSourcePrepare{route:&route,execution_route:&execution_route,effective_at:clock,acl:current_acl,anchor:&anchor,catalog:&catalog,head:&head,journal:&journal,
    allocation:Some(&allocation),sealed:None,selected_stage:observed.as_ref(),coordinator_certificate_sha256:w.coordinator_certificate_sha256,coordinator_enrollment_revision:w.coordinator_enrollment_revision};
   // Check current original source owner and both actual actor scopes before
   // the shared ledger. No raw Worker body or historic receipt grants IO.
   if i.action.is_frame(){
    let current=CurrentSourceFrame{original:&original,worker:worker.current(&route,clock),transfer:transfer.as_ref(),frame:frame.as_ref()};
    if i.require_frame_current(&current).is_err(){deny!()}
    let decision=gate_here!();let old=old_receipt(&decision)?;
    if old.is_none()&&(stage.is_some()||observed.is_some()){deny!()}
    let Ok((plan,receipt))=cmd.plan_frame(&current,old,revision,activation)else{deny!()};
    let changes=source_rows(g,revision,plan.cells)?;
    Mutation{changes,receipt,entered_now:plan.entered_now}
   }else{
   let Some(frame)=frame.as_ref()else{deny!()};
   let Some(transfer)=transfer.as_ref()else{deny!()};
   if !matches!(&transfer.phase,meta_protocol::source_input_frame::FrameTransferPhase::Verified{revision,..} if revision==&frame.exact_frame){deny!()}
   let mut slots=Vec::new();
   let current=CurrentSourceStage{original:&original,current_worker:worker.current(&route,clock),stage:stage.as_ref(),selected_input_frame:frame,slots:&slots,existing_observed:observed.as_ref()};
   if i.require_current(&current).is_err(){deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   if old.is_none(){
    if let Some(ordinal)=i.action.ordinal(){
     let Some(SourceCell::StageSlot(slot))=selected.source(source_publication_model::original_stage_slot_key(g,&w.fingerprint,ordinal).map_err(err)?)?else{deny!()};slots.push(slot);
    }else if matches!(i.action,SourceStageAction::Finalize{..}|SourceStageAction::Retire{..}|SourceStageAction::IssueObserver{..}|SourceStageAction::ObserveCandidate{..}){
     let Some(state)=&stage else{deny!()};let Some(initial)=&state.initial else{deny!()};
     let count=initial.count.checked_add(u16::from(state.terminal.is_some())).ok_or_else(||err("source slot count overflow"))?;
     for ordinal in 0..count{let Some(SourceCell::StageSlot(slot))=selected.source(source_publication_model::original_stage_slot_key(g,&w.fingerprint,ordinal).map_err(err)?)?else{deny!()};slots.push(slot);}
    }
   }
   let current=CurrentSourceStage{original:&original,current_worker:worker.current(&route,clock),stage:stage.as_ref(),selected_input_frame:frame,slots:&slots,existing_observed:observed.as_ref()};
   let Ok((plan,receipt))=cmd.plan_stage(&current,old,revision,activation)else{deny!()};
   let mut changes=source_rows(g,revision,plan.cells)?;
   for ordinal in plan.delete_slots{changes.push(Change::Delete(source_publication_model::original_stage_slot_key(g,&w.fingerprint,ordinal).map_err(err)?));}
   for change in &changes{
    if let Change::Put(key,_)=change{
     if !selected.raw.contains_key(&(Family::State,key.clone()))&&selected.get(key.clone())?.is_some(){deny!();}
    }
   }
   Mutation{changes,receipt,entered_now:plan.entered_now}
   }
  }
  SourceIntent::FileSpace(_)|SourceIntent::StorageProfile(_)=>{
   if !source_file_apply::require_authority(&mut selected,&route,clock,&cmd.intent)?{deny!();}
   let decision=gate_here!();
   let old=old_receipt(&decision)?;
   let (changes,receipt)=if let Some(existing)=old{
    if existing.operation_id!=cmd.operation_id||existing.intent_sha256!=cmd.intent_sha256||existing.absolute_deadline!=cmd.absolute_deadline||cmd.intent.require_outcome(&existing.outcome).is_err(){deny!();}
    (Vec::new(),existing.clone())
   }else{
    let planned=match source_file_apply::plan_new(&mut selected,g,&cmd.operation_id,clock,&cmd.intent)?{
     Ok(v)=>v,Err(reason)=>{selected.compare(batch)?;return Ok(reject(reason));}
    };
    let (cells,deletes,outcome)=match planned{
     source_file_apply::PlannedIntent::FileSpace(p)=>(p.cells,p.deletes,p.outcome),
     source_file_apply::PlannedIntent::StorageProfile(p)=>(p.cells,p.deletes,p.outcome),
    };
    let mut changes=source_rows(g,revision,cells)?;
    for key in deletes{changes.push(Change::Delete(key));}
    for change in &changes{
     if let Change::Put(key,_)=change{
      if !selected.raw.contains_key(&(Family::State,key.clone()))&&selected.get(key.clone())?.is_some(){deny!();}
     }
    }
    let receipt=SourceAuthorityReceipt{operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,applied_revision:revision,absolute_deadline:cmd.absolute_deadline,outcome};
    receipt.encode(64*1024).map_err(err)?;
    (changes,receipt)
   };
   Mutation{changes,receipt,entered_now:false}
  }
  SourceIntent::Task(i)=>{
   use meta_protocol::source_task_model::{SourceTaskAction,CurrentSourceTask,CurrentTaskCommand,CurrentTaskRegistration,TaskFrameRole};
   let p=&i.plan;let Ok(lance)=p.source.lance()else{deny!()};
   let Some(acl)=load_acl(&mut selected,&lance.table.tenant,&p.principal)?else{deny!()};
   let refs=acl.refs();let current_acl=acl.view(&refs);
   if current_acl.require_insert(&p.principal,&lance.table).is_err(){deny!()}
   if !selected.coordinator_owner(p.coordinator_certificate_sha256,p.coordinator_enrollment_revision,&p.owner,&p.owner_incarnation,&route,clock)?{deny!();}
   let Some((execution_route,_))=selected.active_route(&p.execution_scope)?else{deny!()};
   let Some(anchor)=selected.original_execution_anchor(&p.execution,&p.owner,&p.owner_incarnation,p.fence)?else{deny!()};
   let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,lance).map_err(err)?)?else{deny!()};
   let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&lance.table.catalog).map_err(err)?)?else{deny!()};
   let Some(admission)=selected.admission(p.execution.as_bytes())?else{deny!()};
   // Foreground issuer selected from the original authenticated request;
   // bare Coordinator process role is insufficient for source admission.
   let Some(subject)=load_subject(&mut selected,p.execution.as_bytes())?else{deny!()};
   let issuer=subject.current(&route,clock)?;
   if issuer.require(&route,&subject.subject).is_err()||subject.subject.tenant!=lance.table.tenant||subject.subject.principal!=p.principal{deny!()}
   if let SourceTaskAction::Register{task:registered}=&i.action{
    let stable=lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
    let Some(qualification)=selected.qualification(stable,provider)?else{deny!()};
    let Some(worker)=selected.stage_worker(&registered.worker,stable,&route,clock,provider)?else{deny!()};
    let existing_plan=match selected.source(source_publication_model::original_task_plan_key(g,&p.execution).map_err(err)?)?{
     None=>None,Some(SourceCell::TaskPlan(v))=>Some(v),_=>return Err(err("source original task plan wrong kind"))};
    let existing_task=match selected.source(source_publication_model::original_task_key(g,&p.execution,&registered.task_id).map_err(err)?)?{
     None=>None,Some(SourceCell::Task(v))=>Some(v),_=>return Err(err("original source issued task wrong kind"))};
    let existing_partition=match selected.source(source_publication_model::original_task_partition_key(g,&p.execution,registered.stage,registered.partition).map_err(err)?)?{
     None=>None,Some(SourceCell::TaskPartition(v))=>Some(v),_=>return Err(err("original source task partition wrong kind"))};
    let logical_role=TaskFrameRole::Logical;
    let logical_frame=match selected.source(source_publication_model::original_task_frame_key(g,&p.execution,&logical_role).map_err(err)?)?{
     None=>None,Some(SourceCell::TaskFrame(v))=>Some(v),_=>return Err(err("original task immutable frame wrong kind"))};
    let request_role=TaskFrameRole::Request{stage:registered.stage,partition:registered.partition,task:registered.task_id.clone()};
    let request_frame=match selected.source(source_publication_model::original_task_frame_key(g,&p.execution,&request_role).map_err(err)?)?{
     None=>None,Some(SourceCell::TaskFrame(v))=>Some(v),_=>return Err(err("original task immutable frame wrong kind"))};
    let journal=match selected.source(source_publication_model::original_journal_key(g,&p.execution).map_err(err)?)?{
     None=>None,Some(SourceCell::Journal(v))=>Some(v),_=>return Err(err("source original elected journal wrong kind"))};
    let current=CurrentSourceTask{head:&head,route:&route,execution_route:&execution_route,acl:current_acl,catalog:&catalog,anchor:&anchor,admission:&admission,
     current_at:clock,coordinator_certificate_sha256:p.coordinator_certificate_sha256,coordinator_enrollment_revision:p.coordinator_enrollment_revision};
    let facts=CurrentTaskRegistration{current:&current,worker:worker.current(&route,clock),signed_source:&qualification,
     selected_plan:existing_plan.as_ref(),selected_task:existing_task.as_ref(),selected_partition:existing_partition.as_ref(),
     logical_frame:logical_frame.as_ref(),request_frame:request_frame.as_ref(),journal:journal.as_ref()};
    let decision=gate_here!();let old=old_receipt(&decision)?;
    let Ok((plan,receipt))=cmd.plan_task_registration(&facts,old,revision,activation)else{deny!()};
    Mutation{changes:source_rows(g,revision,plan.cells)?,receipt,entered_now:plan.entered_now}
   }else{
   let plan=match selected.source(source_publication_model::original_task_plan_key(g,&p.execution).map_err(err)?)?{
    None=>None,Some(SourceCell::TaskPlan(plan))=>Some(plan),_=>return Err(err("source original task plan wrong kind"))};
   let journal=match selected.source(source_publication_model::original_journal_key(g,&p.execution).map_err(err)?)?{
    None=>None,Some(SourceCell::Journal(journal))=>Some(journal),_=>return Err(err("source original elected journal wrong kind"))};
   let(mut task,mut partition,mut worker,mut roster)=(None,None,None,Vec::new());
   let stable=lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
   match &i.action{
    SourceTaskAction::FreezePlan=>{},
    SourceTaskAction::Issue{task:t}=>{
     task=match selected.source(source_publication_model::original_task_key(g,&p.execution,&t.task_id).map_err(err)?)?{
      None=>None,Some(SourceCell::Task(t))=>Some(t),_=>return Err(err("original source issued task wrong kind"))};
     partition=match selected.source(source_publication_model::original_task_partition_key(g,&p.execution,t.stage,t.partition).map_err(err)?)?{
      None=>None,Some(SourceCell::TaskPartition(v))=>Some(v),_=>return Err(err("original source task partition wrong kind"))};
     worker=selected.stage_worker(&t.worker,stable,&route,clock,provider)?;
    },
    SourceTaskAction::Finish{task_id,..}=>{
     let Some(SourceCell::Task(t))=selected.source(source_publication_model::original_task_key(g,&p.execution,task_id).map_err(err)?)?else{deny!()};
     let Some(SourceCell::TaskPartition(index))=selected.source(source_publication_model::original_task_partition_key(g,&p.execution,t.stage,t.partition).map_err(err)?)?else{deny!()};
     worker=selected.stage_worker(&t.worker,stable,&route,clock,provider)?;task=Some(t);partition=Some(index);
    },
    SourceTaskAction::Elect{..}=>{
     for &(stage,partition_id) in &p.partitions{
      let Some(SourceCell::TaskPartition(index))=selected.source(source_publication_model::original_task_partition_key(g,&p.execution,stage,partition_id).map_err(err)?)?else{deny!()};
      let Some(SourceCell::Task(t))=selected.source(source_publication_model::original_task_key(g,&p.execution,&index.task_id).map_err(err)?)?else{deny!()};
      if index.require_task(&t).is_err(){deny!()}roster.push(t);
     }
    },
    SourceTaskAction::Register{..}=>return Err(err("original source task registration is not an issue transition")),
   }
   let frame_role=match &i.action{
    SourceTaskAction::FreezePlan=>Some(TaskFrameRole::Logical),
    SourceTaskAction::Issue{task:t}=>Some(TaskFrameRole::Request{stage:t.stage,partition:t.partition,task:t.task_id.clone()}),
    SourceTaskAction::Finish{..}=>task.as_ref().map(|t|TaskFrameRole::Winner{stage:t.stage,partition:t.partition,task:t.task_id.clone()}),
    SourceTaskAction::Elect{..}=>None,
    SourceTaskAction::Register{..}=>return Err(err("original source task registration is not a frame transition")),
   };
   let frame=if let Some(role)=&frame_role{
    match selected.source(source_publication_model::original_task_frame_key(g,&p.execution,role).map_err(err)?)?{
     None=>None,Some(SourceCell::TaskFrame(f))=>Some(f),_=>return Err(err("original task immutable frame wrong kind"))}
   }else{None};
   let current=CurrentSourceTask{head:&head,route:&route,execution_route:&execution_route,acl:current_acl,catalog:&catalog,anchor:&anchor,admission:&admission,
    current_at:clock,coordinator_certificate_sha256:p.coordinator_certificate_sha256,coordinator_enrollment_revision:p.coordinator_enrollment_revision};
   let facts=CurrentTaskCommand{current:&current,selected_plan:plan.as_ref(),worker:worker.as_ref().map(|w|w.current(&route,clock)),task:task.as_ref(),
    partition:partition.as_ref(),selected_frame:frame.as_ref(),complete_roster:&roster,journal:journal.as_ref()};
   if i.require_current(&facts).is_err(){deny!()}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok((plan,receipt))=cmd.plan_task(&facts,old,revision,activation)else{deny!()};
   Mutation{changes:source_rows(g,revision,plan.cells)?,receipt,entered_now:plan.entered_now}
   }
  }
  SourceIntent::TaskFrame(i)=>{
   use meta_protocol::source_task_model::CurrentTaskFrame;
   let p=&i.owner;let Ok(lance)=p.source.lance()else{deny!()};
   let Some(acl)=load_acl(&mut selected,&lance.table.tenant,&p.principal)?else{deny!()};
   let refs=acl.refs();let current_acl=acl.view(&refs);
   if current_acl.require_insert(&p.principal,&lance.table).is_err(){deny!()}
   if !selected.coordinator_owner(p.coordinator_certificate_sha256,p.coordinator_enrollment_revision,&p.owner,&p.owner_incarnation,&route,clock)?{deny!();}
   let Some((execution_route,_))=selected.active_route(&p.execution_scope)?else{deny!()};
   let Some(anchor)=selected.original_execution_anchor(&p.execution,&p.owner,&p.owner_incarnation,p.fence)?else{deny!()};
   let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,lance).map_err(err)?)?else{deny!()};
   let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&lance.table.catalog).map_err(err)?)?else{deny!()};
   let Some(admission)=selected.admission(p.execution.as_bytes())?else{deny!()};
   let Some(subject)=load_subject(&mut selected,p.execution.as_bytes())?else{deny!()};
   let issuer=subject.current(&route,clock)?;
   if issuer.require(&route,&subject.subject).is_err()||subject.subject.tenant!=lance.table.tenant||subject.subject.principal!=p.principal{deny!()}
   let stable=lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
   let Some(qualification)=selected.qualification(stable,provider)?else{deny!()};
   let plan=match selected.source(source_publication_model::original_task_plan_key(g,&p.execution).map_err(err)?)?{
    None=>None,Some(SourceCell::TaskPlan(plan))=>Some(plan),_=>return Err(err("source original task plan wrong kind"))};
   let journal=match selected.source(source_publication_model::original_journal_key(g,&p.execution).map_err(err)?)?{
    None=>None,Some(SourceCell::Journal(journal))=>Some(journal),_=>return Err(err("source original elected journal wrong kind"))};
   let frame=match selected.source(source_publication_model::original_task_frame_key(g,&p.execution,&i.role).map_err(err)?)?{
    None=>None,Some(SourceCell::TaskFrame(f))=>Some(f),_=>return Err(err("original task immutable frame wrong kind"))};
   let(mut partition,mut task)=(None,None);
   if let Some((stage,partition_id,task_id))=i.role.task(){
    partition=match selected.source(source_publication_model::original_task_partition_key(g,&p.execution,stage,partition_id).map_err(err)?)?{
     None=>None,Some(SourceCell::TaskPartition(i))=>Some(i),_=>return Err(err("original source task partition wrong kind"))};
    task=match selected.source(source_publication_model::original_task_key(g,&p.execution,task_id).map_err(err)?)?{
     None=>None,Some(SourceCell::Task(t))=>Some(t),_=>return Err(err("original source issued task wrong kind"))};
   }
   let current=meta_protocol::source_task_model::CurrentSourceTask{head:&head,route:&route,execution_route:&execution_route,acl:current_acl,catalog:&catalog,anchor:&anchor,admission:&admission,
    current_at:clock,coordinator_certificate_sha256:p.coordinator_certificate_sha256,coordinator_enrollment_revision:p.coordinator_enrollment_revision};
   let facts=CurrentTaskFrame{current:&current,signed_source:&qualification,plan:plan.as_ref(),partition:partition.as_ref(),task:task.as_ref(),frame:frame.as_ref(),journal:journal.as_ref()};
   if i.require_current(&facts).is_err(){deny!()}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok((plan,receipt))=cmd.plan_task_frame(&facts,old,revision,activation)else{deny!()};
   Mutation{changes:source_rows(g,revision,plan.cells)?,receipt,entered_now:plan.entered_now}
  }
  SourceIntent::RevokeInsertRestrict(i)=>{
   if i.owner.require_query(&cmd.operation_id).is_err()||!active_tenant_member(&mut selected,&i.table.tenant,&i.actor_principal)?{deny!();}
   let Some(ddl)=selected.ddl_owner(&i.owner,&route,clock)?else{deny!()};
   let Some(subject)=load_subject(&mut selected,&cmd.operation_id)?else{deny!()};
   let issuer=subject.current(&route,clock)?;
   if issuer.require(&route,&subject.subject).is_err()||subject.subject.principal!=i.actor_principal||subject.subject.tenant!=i.table.tenant
    ||subject.subject.commitment().map_err(err)?!=i.subject_attestation_sha256||subject.subject.statement_sha256!=i.statement_sha256(&cmd.operation_id).map_err(err)?{deny!();}
   let Some(acl)=load_acl(&mut selected,&i.table.tenant,&i.actor_principal)?else{deny!()};
   let refs=acl.refs();let current_acl=acl.view(&refs);
   let Some(AclCell::RoleGrants(target))=selected.acl(AclIdentity::RoleGrants(i.target_role.clone()))?else{deny!()};
   let Some(AclCell::AuthorizationRevision(auth_revision))=selected.acl(AclIdentity::AuthorizationRevision)?else{deny!()};
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let mut children=Vec::new();let mut parents=Vec::new();
   if old.is_none(){
    let Ok(ids)=current_acl.selected_revoke_insert(&i.actor_principal,&i.table,&target)else{deny!()};
    for id in &ids{let Some(AclCell::GrantChildren(c))=selected.acl(AclIdentity::GrantChildren(*id))?else{deny!()};children.push(c);}
    let parent_ids:BTreeSet<u64>=target.grants.iter().filter(|g|ids.binary_search(&g.id).is_ok()).filter_map(|g|g.parent_grant_id).collect();
    for id in parent_ids{let Some(AclCell::GrantChildren(c))=selected.acl(AclIdentity::GrantChildren(id))?else{deny!()};parents.push(c);}
   }
   let current=CurrentSourceRevoke{ddl_owner:ddl.current(),route:&route,effective_at:clock,activation_version:activation,subject:&subject.subject,current_issuer:issuer,acl:current_acl,
    authorization_revision:auth_revision,target_role:&target,selected_children:&children,selected_parent_children:&parents};
   let Ok(plan)=cmd.plan_revoke(&current,old,revision)else{deny!()};
   let mut changes=Vec::new();for v in plan.acl_changes{changes.push(Change::Put(v.identity().key(g).map_err(err)?,v.encode(revision).map_err(err)?));}
   for id in plan.removed_grant_child_cells{changes.push(Change::Delete(AclIdentity::GrantChildren(id).key(g).map_err(err)?));}
   Mutation{changes,receipt:plan.receipt,entered_now:false}
  }
  SourceIntent::AttestSubject(subject)=>{
   let Some(admission)=selected.admission(&subject.query_operation_id)?else{deny!()};
   let Some((enrollment,enrollment_revision,root))=selected.issuer(subject.issuer_certificate_sha256)?else{deny!()};
   let current=CurrentSubjectIssuer{route:&route,root_route:&root,enrollment:&enrollment,enrollment_revision,
    original_admission:admission.evidence().map_err(err)?,current_at:clock};
   if current.require(&route,subject).is_err(){deny!();}
   let prior_subject=selected.subject(&subject.query_operation_id)?;
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok((new,receipt))=cmd.plan_attest(&current,prior_subject.as_ref(),old,revision,activation)else{deny!()};
   let mut changes=Vec::new();if let Some(v)=new{changes.push(Change::Put(source_subject_model::source_subject_key(g,&v.query_operation_id).map_err(err)?,v.encode(revision).map_err(err)?));}
   Mutation{changes,receipt,entered_now:false}
  }
  SourceIntent::SqlSession(i)=>{
   let Some((enrollment,enrollment_revision,root))=selected.issuer(i.actor.issuer_certificate_sha256)?else{deny!()};
   if !active_tenant_member(&mut selected,&i.actor.owner.tenant,&i.actor.owner.principal)?{deny!();}
   let issuer=CurrentSessionIssuer{root:&root,route:&route,enrollment:&enrollment,enrollment_revision,certificate_sha256:i.actor.issuer_certificate_sha256,
    authenticated_owner:&i.actor.owner,effective_at:clock};
   if issuer.require(&route,&i.actor.owner,&i.actor.issuer_certificate_sha256,i.actor.enrollment_revision).is_err(){deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let (session_id,open_index,selected_rev)=match &i.mutation{
    SqlSessionMutation::Open{session_id,open_key_sha256,..}=>{
     let current=selected.session(sql::sql_open_index_key(g,&i.actor.owner,open_key_sha256).map_err(err)?)?;
     let index=match current{None=>None,Some(SqlSessionCell::OpenIndex(x))=>Some(x),_=>return Err(err("original SQL index kind mismatch"))};
     (index.as_ref().map(|x|x.session_id).unwrap_or(*session_id),index,0)
    }
    SqlSessionMutation::Set{session_id,expected_revision,..}=>{
     let rev=match old.map(|r|&r.outcome){Some(SourceOutcome::SqlSession{revision,..})=>*revision,_=>*expected_revision};(*session_id,None,rev)
    }
    SqlSessionMutation::Close{session_id}=>{
     let Some(SqlSessionCell::Head(h))=selected.session(sql::sql_head_key(g,*session_id).map_err(err)?)?else{deny!()};
     let rev=match old.map(|r|&r.outcome){Some(SourceOutcome::SqlSession{revision,..})=>*revision,_=>h.current_revision};(*session_id,None,rev)
    }
   };
   let head=match selected.session(sql::sql_head_key(g,session_id).map_err(err)?)?{None=>None,Some(SqlSessionCell::Head(h))=>Some(h),_=>return Err(err("original SQL head kind mismatch"))};
   let selected_revision=match selected.session(sql::sql_revision_key(g,session_id,selected_rev).map_err(err)?)?{None=>None,Some(SqlSessionCell::Revision(r))=>Some(r),_=>return Err(err("original SQL revision kind mismatch"))};
   let Some(SqlSessionCell::TenantRoster(roster))=selected.session(sql::sql_tenant_roster_key(g,&i.actor.owner.tenant).map_err(err)?)?else{deny!()};
   if roster.require_tenant(&i.actor.owner.tenant).is_err(){deny!();}
   // A new quota mutation verifies every original roster member against its
   // selected raw session head before counting compact principal commitments.
   // Exact historical receipt replay never acquires a new active quota.
   if old.is_none()&&matches!(&i.mutation,SqlSessionMutation::Open{..}|SqlSessionMutation::Close{..}){
    for member in &roster.active{
     let Some(SqlSessionCell::Head(member_head))=selected.session(sql::sql_head_key(g,member.session_id).map_err(err)?)?else{deny!()};
     if member_head.owner.tenant!=i.actor.owner.tenant||member.require_head(&member_head).is_err(){deny!();}
    }
   }
   // A new SET requires the actual same admitted query journal, not only
   // the current authenticated session and its provisional frozen admission.
   // Exact known receipt replay remains independent of new execution authority.
   let assignment=if old.is_none(){
    if let SqlSessionMutation::Set{execution_owner,assignment_operation_id,..}=&i.mutation{
     use meta_protocol::{query_journal_acceptance as journal,query_journal_provider as journal_provider};
     let Some(owned)=selected.ddl_owner(execution_owner,&route,clock)?else{deny!()};
     let Some(raw)=selected.get(meta_protocol::execution_owner_model::budget_key(g).map_err(err)?)?else{deny!()};
     let(budget_rev,budget)=meta_protocol::execution_owner_model::ExecutionOwnerBudget::decode(&raw).map_err(err)?;prior(budget_rev,prev)?;
     let Some(raw)=selected.get(journal_provider::query_journal_provider_key(g).map_err(err)?)?else{deny!()};
     let(policy_rev,journal_policy)=journal_provider::QueryJournalProviderAuthority::decode(&raw).map_err(err)?;prior(policy_rev,prev)?;
     if journal_policy.policy.maximum_event_bytes!=budget.max_journal_event_bytes||
       journal_policy.verify_selected(provider).is_err(){deny!();}
     let Some(raw)=selected.get(journal::query_acceptance_key(g,&execution_owner.execution_id).map_err(err)?)?else{deny!()};
     let(record_rev,record)=journal::QueryJournalRecord::decode(&raw,budget.max_journal_event_bytes).map_err(err)?;prior(record_rev,prev)?;
     let Some(accepted)=record.active_accepted()else{deny!()};
     if record.query_id()!=execution_owner.execution_id||accepted.subject!=i.actor.owner{deny!();}
     let Some(raw)=selected.get_family(Family::Auxiliary,journal::query_idempotency_key(g,&accepted.subject.principal,accepted.idempotency_key_sha256).map_err(err)?)?else{deny!()};
     let(index_rev,index)=journal::QueryJournalIdempotency::decode(&raw).map_err(err)?;prior(index_rev,prev)?;if index_rev!=record_rev{deny!();}
     let Some((admission_rev,admission))=selected.admission_record(assignment_operation_id)?else{deny!()};prior(admission_rev,prev)?;
     Some((record,index,admission,owned,budget.max_journal_event_bytes))
    }else{None}
   }else{None};
   let accepted_assignment=match assignment.as_ref(){None=>None,Some((record,index,admission,owned,max))=>{
    let Some(accepted)=record.active_accepted()else{deny!()};
    Some(meta_protocol::query_journal_acceptance::CurrentAcceptedSessionAssignment{accepted,index,admission,current_owner:owned.current(),max_event_bytes:*max})}};
   let current=CurrentSqlMutation{issuer,activation_version:activation,head:head.as_ref(),selected_revision:selected_revision.as_ref(),open_index:open_index.as_ref(),tenant_roster:&roster,accepted_assignment:accepted_assignment.as_ref()};
   let Ok(plan)=cmd.plan_sql_session(&current,old,revision)else{deny!()};
   // New revision/open index must be absent prior, not merely omitted from
   // selected inputs. Compare exact original cell currently present/absent.
   for cell in &plan.session_changes{
    let k=cell.key(g).map_err(err)?;
    let raw=selected.get(k)?;
    if matches!(cell,SqlSessionCell::Revision(_)|SqlSessionCell::OpenIndex(_))&&raw.is_some(){deny!();}
   }
   Mutation{changes:session_rows(g,revision,plan.session_changes)?,receipt:plan.receipt,entered_now:false}
  }
  SourceIntent::FreezeQuery(i)=>{
   let Some((enrollment,enrollment_revision,root))=selected.issuer(i.actor.issuer_certificate_sha256)?else{deny!()};
   if !active_tenant_member(&mut selected,&i.actor.owner.tenant,&i.actor.owner.principal)?{deny!();}
   let issuer=CurrentSessionIssuer{root:&root,route:&route,enrollment:&enrollment,enrollment_revision,certificate_sha256:i.actor.issuer_certificate_sha256,authenticated_owner:&i.actor.owner,effective_at:clock};
   if issuer.require(&route,&i.actor.owner,&i.actor.issuer_certificate_sha256,i.actor.enrollment_revision).is_err(){deny!();}
   let Some(SqlSessionCell::Head(head))=selected.session(sql::sql_head_key(g,i.session_id).map_err(err)?)?else{deny!()};
   let Some(SqlSessionCell::Revision(selected_revision))=selected.session(sql::sql_revision_key(g,i.session_id,i.expected_revision).map_err(err)?)?else{deny!()};
   let existing_admission=selected.admission(&i.query_operation_id)?;
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let current=CurrentQueryFreeze{issuer,activation_version:activation,head:&head,selected_revision:&selected_revision,existing_admission:existing_admission.as_ref()};
   let Ok((new,receipt))=cmd.plan_freeze_query(&current,old,revision)else{deny!()};
   let mut changes=Vec::new();if let Some(v)=new{changes.push(Change::Put(sql::sql_query_admission_key(g,&v.query_operation_id).map_err(err)?,v.encode(revision).map_err(err)?));}
   Mutation{changes,receipt,entered_now:false}
  }
  SourceIntent::ManagedIcebergCatalog(i)=>{
   if !managed_iceberg_catalog_apply::authorize(&mut selected,i,&route,clock)?{deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   if let Some(old_receipt)=old{
    let SourceOutcome::ManagedIcebergCatalog(outcome)=&old_receipt.outcome else{return Err(err("managed Iceberg replay changed receipt outcome kind"))};
    if !i.matches_outcome(outcome){deny!();}
    Mutation{changes:Vec::new(),receipt:old_receipt.clone(),entered_now:false}
   }else{
    match managed_iceberg_catalog_apply::plan(&mut selected,i,revision)?{
     managed_iceberg_catalog_apply::PlanDecision::Conflict=>{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::Conflict));},
     managed_iceberg_catalog_apply::PlanDecision::Applied{changes,outcome}=>{
      let receipt=SourceAuthorityReceipt{operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,
       applied_revision:revision,absolute_deadline:cmd.absolute_deadline,
       outcome:SourceOutcome::ManagedIcebergCatalog(outcome)};
      Mutation{changes,receipt,entered_now:false}
     },
    }
   }
  }
  SourceIntent::ManagedFormat(i)=>{
   let Some(facts)=managed_format_apply::select(&mut selected,i,&route,clock)?else{deny!()};
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Some((next_domain,reserve,mutation))=managed_format_apply::plan(facts,i,cmd,old,applied,g,format_domain)?else{deny!()};
   format_domain=next_domain;native_reserve=Some(reserve);mutation
  }
  SourceIntent::QualifyCatalogConfig(_)=>{deny!();}
  SourceIntent::QualifyNativeProofPolicy(i)=>{let _signature_only=managed_native_policy_apply::verify_signature_cut(&mut selected,i,&route,clock,provider)?;deny!();}
  SourceIntent::Qualify(i)=>{
   let Some((root,_))=selected.active_route(ROOT_DIRECTORY_SCOPE)?else{deny!()};
   let Some(raw)=selected.get(root_directory_model::actor_enrollment_key(g,i.administrator_certificate_sha256).map_err(err)?)?else{deny!()};
   let(admin_revision,administrator)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(admin_revision,prev)?;
   if !selected.actor_process(&administrator,admin_revision)?{deny!();}
   let Some(SourceCell::Head(head))=selected.source(source_publication_model::source_head_key(g,&i.source).map_err(err)?)?else{deny!()};
   let Some(CatalogCell::Current(descriptor))=selected.catalog(catalog::catalog_current_key(g,&i.source.table.catalog).map_err(err)?)?else{deny!()};
   if descriptor.require_lance_source(&i.source.table,&i.source.deployment_incarnation,i.source.deployment_revision,&i.source.dataset_uri).is_err(){deny!();}
   let key=source_publication_model::original_source_qualification_key(g,&i.stable_scope().map_err(err)?).map_err(err)?;
   let current=match selected.source(key.clone())?{None=>None,Some(SourceCell::SourceQualification(v))=>Some(v),_=>return Err(err("source qualification key wrong kind"))};
   let facts=CurrentSourceQualification{route:&route,root_route:&root,head:&head,policy:&scope_policy,administrator:&administrator,
      administrator_revision:admin_revision,existing:current.as_ref()};
   if facts.require(i).is_err()||i.verify(&scope_policy,provider).is_err(){deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok((record,receipt))=cmd.plan_qualification(&facts,clock,activation,old,revision,provider)else{deny!()};
   let mut changes=Vec::new();if let Some(record)=record{changes.push(Change::Put(key,record.encode(revision).map_err(err)?));}
   Mutation{changes,receipt,entered_now:false}
  }
  SourceIntent::Catalog(i)=>{
   let custody_only=matches!(i.action,CatalogMutation::Ack{..});
   if i.owner.require_query(&i.query_operation_id).is_err(){deny!();}
   let ddl=if custody_only{None}else{let Some(v)=selected.ddl_owner(&i.owner,&route,clock)?else{deny!()};Some(v)};

   let Some(subject)=selected.subject(&i.query_operation_id)?else{deny!()};
   let live_subject=if custody_only{None}else{let Some(v)=load_subject(&mut selected,&i.query_operation_id)?else{deny!()};Some(v)};
   let issuer=live_subject.as_ref().map(|v|v.current(&route,clock)).transpose()?;
   let Some(draft)=i.action.draft()else{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::Unsupported))};
   if scope_policy.catalog_config_provider.require_draft(draft).is_err(){deny!();}
   let candidate=&draft.projection;
   let acl=if custody_only{None}else{let Some(v)=load_acl(&mut selected,&i.tenant,&i.actor_principal)?else{deny!()};Some(v)};
   let refs=acl.as_ref().map(|a|a.refs()).unwrap_or_default();
   let current_acl=acl.as_ref().map(|a|a.view(&refs));
   let provider_actor=if let Some(expected)=i.action.actor(){
     if !selected.catalog_config_actor(expected,&route)?{deny!();}
     Some(expected)
   }else{None};
   let current=match selected.catalog(catalog::catalog_current_key(g,&candidate.name).map_err(err)?)?{None=>None,Some(CatalogCell::Current(v))=>Some(v),_=>return Err(err("catalog current key kind mismatch"))};
   let key=catalog::catalog_config_transfer_key(g,&candidate.name).map_err(err)?;
   let transfer=match selected.catalog(key.clone())?{None=>None,Some(CatalogCell::ConfigTransfer(v))=>Some(v),_=>return Err(err("catalog pending key kind mismatch"))};
   let absent=selected.catalog(catalog::catalog_revision_key(g,&candidate.name,&candidate.incarnation,candidate.revision).map_err(err)?)?.is_none();
   let proof=CurrentCatalogProof{route:&route,observed_at:clock,ddl_owner:ddl.as_ref().map(OwnedDdl::current),acl:current_acl,subject:&subject,issuer,current:current.as_ref(),transfer:transfer.as_ref(),candidate_revision_absent:absent,
       provider_policy:&scope_policy.catalog_config_provider,provider_acceptance_sha256:config.acceptance_sha256(&scope_policy).map_err(err)?,provider_actor};
   if i.require_subject(&proof,&route).is_err(){deny!();}
   let decision=gate_here!();let old=old_receipt(&decision)?;
   let Ok((cells,delete,entered_now,receipt))=cmd.plan_catalog(&proof,old,applied,activation)else{deny!()};
   if old.is_none(){
    for cell in &cells{if let CatalogCell::Current(descriptor)=cell{
     if catalog_watch.replace((descriptor.name.clone(),descriptor.incarnation.clone(),descriptor.revision,descriptor.commitment().map_err(err)?)).is_some(){return Err(err("one catalog save changed multiple current descriptors"))}
    }}
   }
   let mut changes=catalog_rows(g,revision,cells)?;if delete{changes.push(Change::Delete(key));}
   Mutation{changes,receipt,entered_now}
  }
 };
 if selected.exhausted{deny!();}
 // Every original state mutation must have an exact selected preimage,
 // including new canonical key absence. Compute the exact net state bytes
 // before any durable write, not from approximate serialization sizes.
 if mutation.changes.len()>MAX_SOURCE_SELECTED_RECORDS{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::Capacity))}
 let mut mutation_bytes=0usize;
 let mut keys=BTreeSet::new();let mut deltas=Vec::with_capacity(mutation.changes.len());
 for change in &mutation.changes{
  let (key,after)=match change{Change::Put(key,raw)=>(key,Some(raw.len())),Change::Delete(key)=>(key,None)};
  mutation_bytes=mutation_bytes.checked_add(key.len()).and_then(|n|n.checked_add(after.unwrap_or(0)))
    .ok_or_else(||err("source proposed mutation bytes overflow"))?;
  if mutation_bytes>MAX_SOURCE_SELECTED_BYTES{selected.compare(batch)?;return Ok(reject(SourceAuthorityRejection::Capacity))}
  if key==&domain_key||!keys.insert(key.clone()){return Err(err("duplicate or reserved source domain mutation key"));}
  let Some(before)=selected.raw.get(&(Family::State,key.clone()))else{return Err(err("source mutation lacks exact selected preimage"))};
  if after.is_none()&&before.is_none(){return Err(err("source mutation deletes absent canonical row"));}
  let size=|len:usize|->io::Result<u64>{u64::try_from(key.len().checked_add(len).ok_or_else(||err("source domain cell size overflow"))?).map_err(err)};
  deltas.push((before.as_ref().map(|v|size(v.len())).transpose()?,after.map(size).transpose()?,key.starts_with(&catalog::catalog_current_prefix(g).map_err(err)?)));
 }
 let next_domain=if proven_new{if let Some((old,new))=native_reserve{format_domain.apply_with_native_reserve(&deltas,old,new).map_err(err)?}else{format_domain.apply(&deltas).map_err(err)?}}else{Some(domain)};
 selected.compare(batch)?;
 if !proven_new{
  if !mutation.changes.is_empty(){return Err(err("exact source replay attempted mutation"));}
  return Ok(TypedResponse::SourceAuthority(mutation.receipt));
 }
 let Some(next_domain)=next_domain else{return Ok(reject(SourceAuthorityRejection::Capacity))};
 if mutation.receipt.applied_revision!=revision{return Err(err("new source receipt revision mismatch"));}
 // One shared bounded original receipt key and budget; no second ledger.
 let receipt_key=state_model::receipt_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE,&cmd.operation_id).map_err(err)?;
 let budget_key=state_model::receipt_budget_key(g,SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?;
 let budget_raw=view.read(Family::State,&budget_key).map_err(err)?.ok_or_else(||err("original source receipt budget unavailable"))?;
 let(br,budget)=ReceiptBudget::decode(&budget_raw).map_err(err)?;prior(br,prev)?;limits.require_committed_budget(&budget)?;
 batch.compare(Family::State,&clock_key,Some(&clock_raw)).map_err(err)?;
 batch.compare(Family::State,&budget_key,Some(&budget_raw)).map_err(err)?;
 batch.compare(Family::Auxiliary,&receipt_key,None).map_err(err)?;
 let stored=OperationReceipt::SourceAuthority(mutation.receipt.clone());
 let amount=state_model::operation_receipt_storage_bytes(SECURITY_SOURCE_PUBLICATION_SCOPE,&stored,budget.max_receipt_payload as usize).map_err(err)?;
 let Some(next_budget)=budget.admit_encoded_bytes(amount).map_err(err)?else{return Ok(reject(SourceAuthorityRejection::Capacity))};
 // Only a genuinely new current descriptor CAS emits an advisory event,
 // after both original domain and shared receipt admission. Same atomic
 // ApplyCore; no event on rejected, prepared, or replayed publication.
 if let Some((name,incarnation,descriptor_revision,sha))=catalog_watch{
  super::watch_stage::stage_catalog_change(view,g,SECURITY_SOURCE_PUBLICATION_SCOPE,applied,previous_id,name,incarnation,descriptor_revision,sha,batch)?;
 }
 if next_domain!=domain{batch.put(Family::State,&domain_key,&next_domain.encode(revision).map_err(err)?).map_err(err)?;}
 for change in mutation.changes{match change{Change::Put(key,value)=>batch.put(Family::State,&key,&value).map_err(err)?,
   Change::Delete(key)=>batch.delete(Family::State,&key).map_err(err)?,}}
 batch.put(Family::State,&budget_key,&next_budget.encode(revision).map_err(err)?).map_err(err)?;
 batch.put(Family::Auxiliary,&receipt_key,&stored.encode(budget.max_receipt_payload as usize).map_err(err)?).map_err(err)?;
 batch.put(Family::State,&clock_key,&state_model::encode_clock(clock,revision).map_err(err)?).map_err(err)?;
 if mutation.entered_now{if matches!(cmd.intent,SourceIntent::Catalog(_)){Ok(TypedResponse::CatalogConfigEntered{receipt:mutation.receipt})}else if matches!(cmd.intent,SourceIntent::Task(_)){Ok(TypedResponse::SourceTaskEntered{receipt:mutation.receipt})}else{Ok(TypedResponse::SourceStageEntered{receipt:mutation.receipt})}}else{Ok(TypedResponse::SourceAuthority(mutation.receipt))}
}

#[cfg(test)]
mod physical_authority_tests {
 use super::*;
 use meta_protocol::{command_model::InstantValue,coordinator_model::{CoordinatorIdentity,CoordinatorRegistration,
  CoordinatorPolicy,CoordinatorEnrollment,VerifiedInvalidationBaseline},root_directory_model::{CoverageRange,ReplicaNode},
  state_model::GroupPlacementIdentity,storage_model::{PersistedLogId,PersistedStoredMembership,PersistedMembership}};
 use meta_storage::{BatchLimits,GroupDb,GroupDirectory,StorageIdentity,CommitOutcome};
 fn t(epoch_second:i64)->InstantValue{InstantValue{epoch_second,nano:0}}
 #[test]
 fn actual_source_global_execution_anchor_requires_exact_owner_index_never_target_scope(){
  let root=std::env::temp_dir().join(format!("meta-source-global-anchor-{}",std::process::id()));
  let mut directory=std::fs::DirBuilder::new();
  #[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;directory.mode(0o700);}
  directory.create(&root).unwrap();let root=std::fs::canonicalize(root).unwrap();
  let path=GroupDirectory::new(&root,std::ffi::OsStr::new("db")).unwrap();
  let limits=BatchLimits::new(128,4096,128*1024,4*1024*1024).unwrap();
  let db=GroupDb::create_new(&path,&StorageIdentity::new(b"test-source-global-anchor",b"test-format",128).unwrap(),limits).unwrap();
  let applied=PersistedLogId{term:1,node_id:1,index:10};
  let membership=PersistedStoredMembership{log_id:None,membership:PersistedMembership{configs:vec![vec![1]],nodes:vec![(1,"node:1".into())]}};
  let anchor=AnchorState{anchor:meta_protocol::command_model::AnchorReceipt{execution_id:"query".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),
   fencing_token:3,acquired_at:t(1),expires_at:t(100)},version:4,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None};
  let check=|id,owner,inc,fence|{
   let view=db.read_view().unwrap();let mut selected=Selected{view:&view,generation:1,previous:9,raw:BTreeMap::new(),bytes:0,
    max_records:64,max_bytes:1024*1024,exhausted:false,membership:membership.clone(),applied};
   selected.original_execution_anchor(id,owner,inc,fence)
  };
  let mut wrong=state_model::generation_prefix(1).unwrap();wrong.extend([2,1]);wrong.extend((SECURITY_SOURCE_PUBLICATION_SCOPE.len() as u16).to_be_bytes());wrong.extend(SECURITY_SOURCE_PUBLICATION_SCOPE);wrong.extend(5u16.to_be_bytes());wrong.extend(b"query");
  let key=state_model::authoritative_anchor_key(1,"query").unwrap();
  let index=state_model::authoritative_owner_index_key(1,"owner","inc","query").unwrap();
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&wrong,&anchor.encode(5).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);assert!(check("query","owner","inc",3).unwrap().is_none());
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&key,&anchor.encode(5).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);assert!(check("query","owner","inc",3).unwrap().is_none());
  // Even a byte-exact index in the wrong family must not grant authority.
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&index,&state_model::OwnerIndex{token:3,version:4}.encode(5).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);assert!(check("query","owner","inc",3).unwrap().is_none());
  let mut b=AtomicBatch::new(limits);b.delete(Family::State,&index).unwrap();b.put(Family::Auxiliary,&index,&state_model::OwnerIndex{token:2,version:4}.encode(5).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);assert!(check("query","owner","inc",3).is_err());
  let mut b=AtomicBatch::new(limits);b.put(Family::Auxiliary,&index,&state_model::OwnerIndex{token:3,version:4}.encode(6).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);assert!(check("query","owner","inc",3).is_err());
  let mut b=AtomicBatch::new(limits);b.put(Family::Auxiliary,&index,&state_model::OwnerIndex{token:3,version:4}.encode(5).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  assert_eq!(check("query","owner","inc",3).unwrap(),Some(anchor));
  assert!(check("query","owner","inc",2).unwrap().is_none());
  assert!(check("query","other","inc",3).unwrap().is_none());
  assert!(check(meta_protocol::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID,"owner","inc",3).unwrap().is_none());
  drop(db);std::fs::remove_dir_all(root).unwrap();
 }
 #[test]
 fn actual_selected_coordinator_auxiliary_current_registry_clock_and_membership(){
  let root=std::env::temp_dir().join(format!("meta-source-authority-current-{}",std::process::id()));
  let mut directory=std::fs::DirBuilder::new();
  #[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;directory.mode(0o700);}
  directory.create(&root).unwrap();
  let root=std::fs::canonicalize(root).unwrap();
  let path=GroupDirectory::new(&root,std::ffi::OsStr::new("db")).unwrap();
  let limits=BatchLimits::new(128,4096,128*1024,4*1024*1024).unwrap();
  let db=GroupDb::create_new(&path,&StorageIdentity::new(b"test-source-auth",b"test-format",128).unwrap(),limits).unwrap();
  let id=PersistedLogId{term:1,node_id:1,index:1};
  let applied=PersistedLogId{term:1,node_id:1,index:10};
  let scope=|name:&[u8]|ScopeRoute{cluster_incarnation:b"cluster".to_vec(),stable_scope_id:name.to_vec(),
    parent_id:None,coverage:CoverageRange::SingletonSystem,home_group_id:b"group".to_vec(),owner_epoch:1,directory_revision:1,
    authority_epoch:9,state:RouteState::Active,transfer_id:None};
  let root_scope=scope(ROOT_DIRECTORY_SCOPE);let registry_scope=scope(COORDINATOR_REGISTRY_SCOPE);
  let target_scope=scope(SECURITY_SOURCE_PUBLICATION_SCOPE);let execution_scope=scope(root_directory_model::EXECUTION_OWNER_SCOPE);let execution=execution_scope.binding().unwrap();
  let registry=registry_scope.binding().unwrap();let target=target_scope.binding().unwrap();
  let group=GroupDescriptor{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),replica_nodes:vec![ReplicaNode{
    placement:GroupPlacementIdentity{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),node_id:1,storage_generation:1},
    voter:true,failure_domain:"zone".into(),peer_endpoint:"node:1".into(),peer_certificate_sha256:[9;32],process_incarnation:b"peer-1".to_vec()}],
    voter_configs:vec![vec![1]],membership_log_id:id,minimum_distinct_voter_domains:1,capability_set:meta_protocol::managed_format_model::MANAGED_SOURCE_FEATURES};
  let membership=PersistedStoredMembership{log_id:Some(id),membership:PersistedMembership{configs:vec![vec![1]],nodes:vec![(1,"node:1".into())]}};
  let cert=[3;32];let actor=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:b"cluster".to_vec(),certificate_sha256:cert,
    role:RootActorRole::Coordinator,logical_id:"owner".into(),process_incarnation:"inc".into(),worker_admission_domain_id:None,
    root_authority_epoch:9,registry_authority_epoch:9,active:true,allowed_scopes:vec![registry.scope_id.clone(),execution.scope_id.clone(),target.scope_id.clone()]};
  let process=RootActorProcess::for_actor(&actor).unwrap();
  let registered=coordinator_model::register(&registry,None,None,CoordinatorRegistration{identity:CoordinatorIdentity{
    coordinator_id:"owner".into(),incarnation:"inc".into()},host:"host".into(),http_port:8080,capabilities:None},
    false,t(1),30000,CoordinatorPolicy{max_lease_ms:60000},1).unwrap().member;
  let baseline=VerifiedInvalidationBaseline{fence:registered.fence.clone(),registration_sha256:registered.registration.digest().unwrap(),
    registration_revision:registered.registration_revision,position:coordinator_model::CoordinatorInvalidationMark::Position(meta_protocol::watch_model::WatchPosition{sequence:2,log:PersistedLogId{index:2,..id}}),baseline_applied_revision:3};
  let member=coordinator_model::mark_ready(&registered,&registered.fence,t(2),&baseline).unwrap();
  let cell=CoordinatorMembershipCell{member:member.clone(),enrollment:CoordinatorEnrollment{cluster_incarnation:b"cluster".to_vec(),
    authority_epoch:9,enrollment_revision:5,certificate_sha256:cert}};
  let credential=CoordinatorCredentialIndex{certificate_sha256:cert,fence:member.fence,retired:false};
  let credential_key=coordinator_model::credential_key(1,cert).unwrap();let clock_key=state_model::clock_key(1,COORDINATOR_REGISTRY_SCOPE).unwrap();
  let mut b=AtomicBatch::new(limits);
  for scope in [root_scope,registry_scope,target_scope,execution_scope]{
   b.put(Family::State,&root_directory_model::scope_key(1,&scope.stable_scope_id).unwrap(),&scope.encode().unwrap()).unwrap();
   b.put(Family::State,&state_model::route_key(1,&scope.stable_scope_id).unwrap(),&state_model::encode_route(&scope.binding().unwrap(),1,5).unwrap()).unwrap();
   if scope.stable_scope_id!=ROOT_DIRECTORY_SCOPE{
    use meta_protocol::scope_recovery_release::{self,ScopeRecoveryQualified};
    let q=ScopeRecoveryQualified{route:scope.binding().unwrap(),created:id,activated:PersistedLogId{index:4,..id},floor_applied:PersistedLogId{index:3,..id},
     membership:id,stable_route_sha256:ScopeRecoveryQualified::stable_route_sha256(&scope).unwrap(),proof_sha256:[4;32],retained_through:t(100),authorization_valid_through:t(90)};
    b.put(Family::State,&scope_recovery_release::scope_recovery_qualified_key(1,&scope.stable_scope_id).unwrap(),&q.encode().unwrap()).unwrap();
   }
  }
  b.put(Family::State,&root_directory_model::group_key(1,b"group").unwrap(),&group.encode(5).unwrap()).unwrap();
  b.put(Family::State,&root_directory_model::actor_enrollment_key(1,cert).unwrap(),&actor.encode(5).unwrap()).unwrap();
  b.put(Family::State,&process.key(1).unwrap(),&process.encode(5).unwrap()).unwrap();
  b.put(Family::State,&coordinator_model::member_key(1,"owner").unwrap(),&cell.encode(5).unwrap()).unwrap();
  b.put(Family::State,&credential_key,&credential.encode(5).unwrap()).unwrap(); // deliberate wrong family
  b.put(Family::State,&clock_key,&state_model::encode_clock(t(2),5).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  let check=|now,selected_membership:PersistedStoredMembership|{
   let view=db.read_view().unwrap();let mut selected=Selected{view:&view,generation:1,previous:9,raw:BTreeMap::new(),bytes:0,
    max_records:64,max_bytes:1024*1024,exhausted:false,membership:selected_membership,applied};
   selected.coordinator_owner(cert,5,"owner","inc",&target,now).unwrap()
  };
  assert!(!check(t(3),membership.clone())); // misplaced credential cannot authorize
  let mut b=AtomicBatch::new(limits);b.delete(Family::State,&credential_key).unwrap();
  b.put(Family::Auxiliary,&credential_key,&credential.encode(5).unwrap()).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  assert!(check(t(3),membership.clone()));
  // The original persisted qualification can be checksummed and have an
  // earlier index yet still be from a future leader. The incoming command
  // must not make its own leader authoritative for the Selected preimage.
  let prior_id=PersistedLogId{index:9,..id};
  let incoming=PersistedLogId{term:2,node_id:1,index:10};
  let qkey=meta_protocol::scope_recovery_release::scope_recovery_qualified_key(1,&target.scope_id).unwrap();
  let genuine=db.read_view().unwrap().read(Family::State,&qkey).unwrap().unwrap();
  let q=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::decode(&genuine).unwrap();
  let mut future=q.clone();future.activated=PersistedLogId{term:incoming.term,node_id:incoming.node_id,..q.activated};
  let corrupt=future.encode().unwrap();
  assert!(future.activated.index<prior_id.index&&future.activated.at_or_before(incoming));
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&qkey,&corrupt).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  let selected_limits=super::super::typed_apply::ApplyLimits{max_anchors:10,max_receipt_bytes:32768,scan_records:64,scan_bytes:1024*1024};
  let actual_gate=|prior|{
   let view=db.read_view().unwrap();let mut selected=Selected::at_prior(&view,1,prior,membership.clone(),selected_limits);
   selected.active_route(&target.scope_id).unwrap().is_some()
  };
  assert!(!actual_gate(prior_id));
  // A byte-exact hot original receipt must not be disclosed by a future
  // selected route. Exercise both actual stage entrypoints, then commit only
  // the enclosing test marker and confirm original rows are untouched.
  let root_route=scope(ROOT_DIRECTORY_SCOPE).binding().unwrap();
  let transport=|route:&MetaScopeRoute|meta_protocol::source_transport_model::SourceTransportActor::from_selected(
   &RootActorRole::Coordinator,root_route.clone(),registry.clone(),route,cert,&actor.encode(5).unwrap(),&process.encode(5).unwrap(),prior_id).unwrap();
  let owner=source_publication_model::DdlExecutionOwner{execution_id:"query".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fence:3,coordinator_certificate_sha256:cert,coordinator_enrollment_revision:5};
  let mut command=SourceAuthorityCommand{route:target.clone(),operation_id:b"query".to_vec(),absolute_deadline:t(15),
   intent:SourceIntent::RevokeInsertRestrict(source_publication_model::RevokeSourceIntent{owner:owner.clone(),table:meta_protocol::source_acl_model::TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"raw".into(),table:"t".into()},actor_principal:"owner".into(),target_role:"writer".into(),subject_attestation_sha256:[11;32]}),intent_sha256:[0;32],observed_at:t(3),activation_version:5,archive_evidence:None,transport_actor:transport(&target)};
  command.intent_sha256=command.digest().unwrap();command.validate().unwrap();
  let source_receipt=OperationReceipt::SourceAuthority(SourceAuthorityReceipt{operation_id:command.operation_id.clone(),intent_sha256:command.intent_sha256,applied_revision:6,absolute_deadline:command.absolute_deadline,outcome:SourceOutcome::RevokedInsert{removed_count:1,authorization_revision:2,recorded_at:t(2)}});
  let source_key=state_model::receipt_key(1,&target.scope_id,&command.operation_id).unwrap();let source_raw=source_receipt.encode(32768).unwrap();
  use meta_protocol::{query_journal_acceptance::QueryJournalDraft,query_journal_command::{QueryJournalCommand,QueryJournalIntent,QueryJournalReceipt,QueryJournalOutcome},immutable_root_ref::{ImmutableObjectTarget,ObjectProvider}};
  let intent=QueryJournalIntent::Reserve(QueryJournalDraft{owner,subject:sql::SqlOwner{tenant:"tenant".into(),principal:"owner".into()},idempotency_key_sha256:[12;32],request_fingerprint:[13;32],sql_admission_sha256:[14;32],assignment_statement_sha256:None,explicit_key:true,retention_ms:1000,event_id:[15;16],timestamp_ms:2000,acceptance_sha256:[16;32],target:ImmutableObjectTarget{provider:ObjectProvider::S3,scope_sha256:[17;32],object_key:"journal/query/event".into(),size_bytes:32,content_sha256:[18;32]}});
  let journal=QueryJournalCommand{route:execution.clone(),operation_id:intent.operation_id().unwrap(),intent_sha256:QueryJournalCommand::intent_digest(&intent,t(15)).unwrap(),absolute_deadline:t(15),observed_at:t(3),activation_version:5,transport:transport(&execution),archive_evidence:None,intent};
  journal.validate().unwrap();
  let journal_receipt=OperationReceipt::QueryJournal(QueryJournalReceipt{operation_id:journal.operation_id.clone(),intent_sha256:journal.intent_sha256,absolute_deadline:journal.absolute_deadline,applied_revision:6,outcome:QueryJournalOutcome::Progress{action:2,query_id:"query".into(),event_id:[15;16],primary_sha256:[19;32]}});
  let journal_key=state_model::receipt_key(1,&execution.scope_id,&journal.operation_id).unwrap();let journal_raw=journal_receipt.encode(32768).unwrap();
  let jqkey=meta_protocol::scope_recovery_release::scope_recovery_qualified_key(1,&execution.scope_id).unwrap();
  let original_jq=db.read_view().unwrap().read(Family::State,&jqkey).unwrap().unwrap();
  let mut future_jq=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::decode(&original_jq).unwrap();
  future_jq.activated=PersistedLogId{term:incoming.term,node_id:incoming.node_id,..future_jq.activated};
  let membership_limits=meta_protocol::storage_model::MembershipLimits{max_configs:2,max_voters_per_config:8,max_nodes:8,max_endpoint_bytes:1024,max_payload_bytes:32768};
  let snapshot_limits=meta_protocol::snapshot_model::SnapshotLimits{membership:membership_limits,supported_features:u64::MAX,max_manifest_bytes:65536,max_records:4096,max_stream_bytes:16*1024*1024,max_key_bytes:4096,max_value_bytes:128*1024};
  let crypto=rustls::crypto::aws_lc_rs::default_provider();
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&jqkey,&future_jq.encode().unwrap()).unwrap();b.put(Family::HardState,state_model::APPLIED_MEMBERSHIP_KEY,&membership.encode(membership_limits).unwrap()).unwrap();
  b.put(Family::Auxiliary,&source_key,&source_raw).unwrap();b.put(Family::Auxiliary,&journal_key,&journal_raw).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  let mut b=AtomicBatch::new(limits);
  {let view=db.read_view().unwrap();let response=stage_source_authority(&view,1,Some(prior_id),incoming,&command,&mut b,selected_limits,snapshot_limits,&crypto).unwrap();
   assert!(matches!(response,TypedResponse::SourceAuthorityRejected{reason:SourceAuthorityRejection::StaleRoute,..}));}
  b.put(Family::HardState,b"source-prior-test-marker",b"applied").unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  let mut b=AtomicBatch::new(limits);
  {let view=db.read_view().unwrap();let response=query_journal_apply::stage_query_journal(&view,1,Some(prior_id),incoming,&journal,&mut b,selected_limits,snapshot_limits,&crypto).unwrap();
   assert!(matches!(response,TypedResponse::ArchiveUnavailable{..}));}
  b.put(Family::HardState,b"journal-prior-test-marker",b"applied").unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  {let view=db.read_view().unwrap();assert_eq!(view.read(Family::Auxiliary,&source_key).unwrap(),Some(source_raw));
   assert_eq!(view.read(Family::Auxiliary,&journal_key).unwrap(),Some(journal_raw));
   assert!(view.read(Family::State,&meta_protocol::query_journal_acceptance::query_acceptance_key(1,"query").unwrap()).unwrap().is_none());
   assert!(view.read(Family::State,&source_domain_budget_key(1).unwrap()).unwrap().is_none());}
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&qkey,&genuine).unwrap();b.put(Family::State,&jqkey,&original_jq).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  assert!(actual_gate(prior_id));assert!(actual_gate(incoming)); // genuine prior survives normal leader change
  assert!(!check(t(1),membership.clone())); // observed before committed registry clock
  let mut wrong=membership.clone();wrong.membership.nodes[0].1="other:1".into();assert!(!check(t(3),wrong));
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&clock_key,&state_model::encode_clock(t(0),6).unwrap()).unwrap();
  assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);assert!(!check(t(3),membership));
  // Same actual selected root group and dedicated provider actor. A
  // Coordinator certificate or missing permanent process cannot authorize.
  let cfg_cert=[77;32];let cfg_actor=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:b"cluster".to_vec(),certificate_sha256:cfg_cert,
    role:RootActorRole::CatalogConfigProvider,logical_id:"cfg-provider".into(),process_incarnation:"cfg-inc".into(),worker_admission_domain_id:None,
    root_authority_epoch:9,registry_authority_epoch:9,active:true,allowed_scopes:vec![target.scope_id.clone()]};
  let cfg=RootActorProcess::for_actor(&cfg_actor).unwrap();
  let verify=|cert,rev|{
    let view=db.read_view().unwrap();let mut selected=Selected{view:&view,generation:1,previous:9,raw:BTreeMap::new(),bytes:0,
      max_records:64,max_bytes:1024*1024,exhausted:false,membership:PersistedStoredMembership{log_id:Some(id),membership:PersistedMembership{configs:vec![vec![1]],nodes:vec![(1,"node:1".into())]}},applied};
    selected.catalog_config_actor(&catalog::CatalogConfigActor{certificate_sha256:cert,enrollment_revision:rev},&target).unwrap()
  };
  assert!(!verify(cert,5));
  let key=root_directory_model::actor_enrollment_key(1,cfg_cert).unwrap();
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&key,&cfg_actor.encode(7).unwrap()).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  assert!(!verify(cfg_cert,7));
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&cfg.key(1).unwrap(),&cfg.encode(7).unwrap()).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  assert!(verify(cfg_cert,7));assert!(!verify(cfg_cert,6));
  let mut revoked=cfg_actor;revoked.active=false;
  let mut b=AtomicBatch::new(limits);b.put(Family::State,&key,&revoked.encode(8).unwrap()).unwrap();assert_eq!(db.commit(b).unwrap(),CommitOutcome::Applied);
  assert!(!verify(cfg_cert,8));
  drop(db);std::fs::remove_dir_all(root).unwrap();
 }
 #[test]
 fn original_task_selection_preflight_fails_closed_without_exact_current_source_state(){
  use meta_protocol::{original_v2::pangrova::protocol::v2::{TaskRequest,TaskAttemptId,ExecutionOwnerIdentity,WorkerExecutionIdentity,SecurityContext,TaskExecutionOptions,WriteTaskOptions,WriteOutputBinding,write_output_binding::Binding,LanceWriteBinding,AcceptedSourceSnapshotRef,CatalogExecutionBinding,TaskAdmissionSealRequest,OriginalArrowInputAllocation,OriginalArrowInputTaskIssuance},
   immutable_root_ref::{ImmutableObjectRef,ObjectProvider},source_task_model::OriginalTaskSelectionRequest,source_transport_model::SourceTransportActor};
  use sha2::{Digest,Sha256};
  let root=std::env::temp_dir().join(format!("meta-source-task-selection-{}",std::process::id()));
  let mut directory=std::fs::DirBuilder::new();
  #[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;directory.mode(0o700);}
  let _=std::fs::remove_dir_all(&root);directory.create(&root).unwrap();let root=std::fs::canonicalize(root).unwrap();
  let path=GroupDirectory::new(&root,std::ffi::OsStr::new("db")).unwrap();
  let limits=BatchLimits::new(128,4096,128*1024,4*1024*1024).unwrap();
  let db=GroupDb::create_new(&path,&StorageIdentity::new(b"test-source-task-selection",b"test-format",128).unwrap(),limits).unwrap();
  let applied=PersistedLogId{term:1,node_id:1,index:10};
  let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:1};
  let mut root_route=route.clone();root_route.scope_id=ROOT_DIRECTORY_SCOPE.to_vec();
  let mut registry_route=route.clone();registry_route.scope_id=WORKER_REGISTRY_SCOPE.to_vec();
  let transport=SourceTransportActor{certificate_sha256:[3;32],enrollment_revision:1,enrollment_sha256:[4;32],permanent_process_sha256:[5;32],root_route,registry_route};
  let membership=PersistedStoredMembership{log_id:None,membership:PersistedMembership{configs:vec![vec![1]],nodes:vec![(1,"node:1".into())]}};
  let limits=super::super::typed_apply::ApplyLimits{max_anchors:10,max_receipt_bytes:32768,scan_records:64,scan_bytes:1024*1024};
  let crypto=rustls::crypto::aws_lc_rs::default_provider();
  let now=InstantValue{epoch_second:10,nano:0};
  let make=|deadline:u64,fence:u64,partitions:Vec<(i32,i32)>|{
   let attempt=TaskAttemptId{query_or_job_id:"query".into(),task_id:"task".into(),stage_id:0,partition_id:0,plan_epoch:1,attempt_id:0,fencing_token:1,control_epoch:1,
    execution_owner:Some(ExecutionOwnerIdentity{owner_id:"coord".into(),owner_incarnation:"inc".into(),fencing_token:fence}),
    worker_execution_identity:Some(WorkerExecutionIdentity{admission_domain_id:"domain".into(),incarnation_id:"inc".into()})};
   let catalog=CatalogExecutionBinding{catalog_name:"catalog".into(),catalog_incarnation_id:"deployment".into(),catalog_revision:1,..Default::default()};
   let original=LanceWriteBinding{original_input_allocation:Some(OriginalArrowInputAllocation::default()),
    base_snapshot:Some(AcceptedSourceSnapshotRef{table_id:"table".into(),dataset_uri:"s3://bucket/table".into(),table_generation:1,exact_revision_scope_sha256:vec![7;32],catalog:Some(catalog.clone()),..Default::default()}),
    catalog:Some(catalog),..Default::default()};
   let bound=LanceWriteBinding{original_input_task:Some(OriginalArrowInputTaskIssuance::default()),..Default::default()};
   let request=TaskRequest{attempt:Some(attempt.clone()),security:Some(SecurityContext{tenant_id:"tenant".into(),principal:"writer".into(),..Default::default()}),
    execution_options:Some(TaskExecutionOptions{write:Some(WriteTaskOptions{target_table:"catalog.db.records".into(),write_mode:"INSERT".into(),
     output_binding:Some(WriteOutputBinding{binding:Some(Binding::Lance(bound))}),..Default::default()}),..Default::default()}),..Default::default()};
   let seal=TaskAdmissionSealRequest{attempt:Some(attempt),deadline_epoch_ms:deadline,..Default::default()};
   let write=WriteOutputBinding{binding:Some(Binding::Lance(original))};
   let raw_request=meta_protocol::source_task_model::encode_original_task_request(&request);let raw_seal=meta_protocol::source_task_model::encode_task_admission_seal(&seal);let raw_write=meta_protocol::source_task_model::encode_write_output_binding(&write);
   let frame=|content:&[u8],role:u8|->ImmutableObjectRef{let h:[u8;32]=Sha256::digest(content).into();
    ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[9;32],object_key:format!("private/source-frames/{}/{}.pb",role,h.iter().map(|b|format!("{b:02x}")).collect::<String>()),version_id:"version".into(),size_bytes:content.len() as i64,content_sha256:h}};
   OriginalTaskSelectionRequest{operation_id:vec![1;32],execution_id:"query".into(),task_id:"task".into(),worker_id:"worker".into(),
    raw_request:raw_request.clone(),request_frame:frame(&raw_request,2),raw_seal,raw_write_binding:raw_write.clone(),write_binding_frame:frame(&raw_write,1),
    authorization_receipt_sha256:[8;32],partitions}
  };
  let preflight=|request:&OriginalTaskSelectionRequest|{let view=db.read_view().unwrap();
   super::super::prepare_original_task_selection(&view,1,applied,&route,&transport,request,now,membership.clone(),limits,&crypto)};
  assert!(preflight(&make(60_000,3,vec![(0,0)])).unwrap().is_none(),"missing source head must fail closed");
  assert!(preflight(&make(60_000,3,vec![(0,1),(0,0)])).unwrap().is_none(),"unsorted partition roster must fail closed");
  assert!(preflight(&make(10_000,3,vec![(0,0)])).unwrap().is_none(),"expired task deadline must fail closed");
  assert!(preflight(&make(60_000,0,vec![(0,0)])).unwrap().is_none(),"stale zero owner fence must fail closed");
  let mut noncanonical=make(60_000,3,vec![(0,0)]);noncanonical.raw_request.push(0);
  assert!(preflight(&noncanonical).is_err(),"noncanonical request bytes must fail closed");
  drop(db);std::fs::remove_dir_all(root).unwrap();
 }

}
