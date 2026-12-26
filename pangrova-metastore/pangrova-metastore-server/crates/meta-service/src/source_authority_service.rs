//! Sole typed original source RPC. No caller-supplied accepted actor/current
//! clock/activation or archive proof. An entered response is emitted only by
//! the genuinely new original operation; exact receipt replay cannot reenter.
use std::sync::Arc;
use sha2::{Digest,Sha256};
use meta_protocol::{rpc as wire,command_model::{InstantValue,TypedResponse},source_publication_model::{SourceIntent,SourceAuthorityReceipt,SourceOutcome,SourceAuthorityRejection,MAX_SOURCE_COMMAND_BYTES},source_sql_session_model::SqlProperty,source_file_model::{FileRegistryObservation,FileRegistryQuery,FileSpaceState,FileSpaceType,StorageProfileState}};
use meta_raft::{node::RunningGroup,state_machine::{ReadFailure,TrustedReadClock,SourceAuthorityOriginal,SourceAuthorityStatus,read_deadline::{ReadDeadline,DeadlineFailure}}};
use tonic::{Request,Response,Status};use tokio::sync::Semaphore;
use super::{anchor_service::{invalid,required,route,time,wire_time,wire_route},peer_service::certificate};
fn digest(v:Vec<u8>)->Result<[u8;32],Status>{let h:[u8;32]=v.try_into().map_err(|_|invalid("exact source intent SHA"))?;if h==[0;32]{return Err(invalid("zero source intent SHA"))}Ok(h)}
pub const MAX_CATALOG_ACL_RESPONSE_BYTES:usize=4*1024*1024;
fn catalog_type_name(v:meta_protocol::source_catalog_model::CatalogType)->&'static str{match v{
 meta_protocol::source_catalog_model::CatalogType::Internal=>"INTERNAL",
 meta_protocol::source_catalog_model::CatalogType::Connector=>"CONNECTOR",
 meta_protocol::source_catalog_model::CatalogType::Federation=>"FEDERATION"}}
fn catalog_state_name(v:meta_protocol::source_catalog_model::CatalogState)->&'static str{match v{
 meta_protocol::source_catalog_model::CatalogState::Creating=>"CREATING",
 meta_protocol::source_catalog_model::CatalogState::Active=>"ACTIVE",
 meta_protocol::source_catalog_model::CatalogState::Degraded=>"DEGRADED",
 meta_protocol::source_catalog_model::CatalogState::Suspended=>"SUSPENDED",
 meta_protocol::source_catalog_model::CatalogState::Dropping=>"DROPPING"}}
fn deployment_use_name(v:meta_protocol::source_catalog_model::DeploymentUse)->&'static str{match v{
 meta_protocol::source_catalog_model::DeploymentUse::Serving=>"SERVING",
 meta_protocol::source_catalog_model::DeploymentUse::PrivateRetainedMetadata=>"PRIVATE_RETAINED_METADATA"}}
fn decode(w:wire::SourceAuthorityMutationRequest)->Result<SourceAuthorityOriginal,Status>{
 use wire::source_authority_mutation_request::Action;
 let route=route(required(w.route,"original source route")?)?;
 let(tag,body)=match required(w.action,"exact original source action")?{
 Action::Accept(v)=>(22,v.canonical_original_body),Action::Revoke(v)=>(23,v.canonical_original_body),Action::Subject(v)=>(24,v.canonical_original_body),Action::Session(v)=>(25,v.canonical_original_body),Action::FreezeQuery(v)=>(26,v.canonical_original_body),Action::Catalog(v)=>(27,v.canonical_original_body),Action::Prepare(v)=>(28,v.canonical_original_body),Action::Stage(v)=>(29,v.canonical_original_body),Action::Task(v)=>(30,v.canonical_original_body),Action::Qualify(v)=>(31,v.canonical_original_body),Action::ManagedFormat(v)=>(37,v.canonical_original_body),Action::FileSpace(v)=>(meta_protocol::source_file_model::FILE_SPACE_INTENT_TAG,v.canonical_original_body),Action::StorageProfile(v)=>(meta_protocol::source_file_model::STORAGE_PROFILE_INTENT_TAG,v.canonical_original_body),Action::ManagedIceberg(v)=>(meta_protocol::managed_iceberg_catalog::MANAGED_ICEBERG_INTENT_TAG,v.canonical_original_body)};
 let intent=SourceIntent::decode_body(tag,&body).map_err(|_|invalid("invalid canonical original source action body"))?;
 if matches!(&intent,SourceIntent::QualifyCatalogConfig(_)){return Err(invalid("pending qualifier requires dedicated source bootstrap action"))}
 let operation_id=w.operation_id;if meta_protocol::state_model::receipt_key(1,&route.scope_id,&operation_id).is_err(){return Err(invalid("invalid original source operation identity"))}
 Ok(SourceAuthorityOriginal{route,operation_id,absolute_deadline:time(required(w.absolute_deadline,"original source deadline")?)?,intent_sha256:digest(w.intent_sha256)?,intent,archive_evidence:None})
}
fn wire_properties(v:meta_protocol::source_sql_session_model::SqlProperties)->Vec<wire::SourceSqlProperty>{
 use wire::source_sql_property::Value;
 v.0.into_iter().map(|p|wire::SourceSqlProperty{value:Some(match p{SqlProperty::Catalog(v)=>Value::Catalog(v),SqlProperty::Schema(v)=>Value::Schema(v),SqlProperty::Timezone(v)=>Value::Timezone(v),SqlProperty::Locale(v)=>Value::Locale(v)})}).collect()
}
fn wire_file_space(v:&FileSpaceState)->wire::FileRegistryFileSpace{
 wire::FileRegistryFileSpace{file_space_id:v.id.to_vec(),space_type:v.space_type.as_u8().into(),catalog:v.catalog.clone(),schema:v.schema.clone(),name:v.name.clone(),external:v.external,storage_profile:v.storage_profile.clone(),location:v.location.clone(),managed_root:v.managed_root.clone(),directory_enabled:v.directory_enabled,comment:v.comment.clone(),owner:v.owner.clone(),created_at:Some(wire_time(v.created_at)),updated_at:Some(wire_time(v.updated_at))}
}
fn wire_storage_profile(v:&StorageProfileState)->wire::FileRegistryStorageProfile{
 wire::FileRegistryStorageProfile{name:v.definition.name.clone(),storage_type:v.definition.storage_type.as_u8().into(),bucket:v.definition.bucket.clone(),prefix:v.definition.prefix.clone(),endpoint:v.definition.endpoint.clone(),region:v.definition.region.clone(),options:v.definition.options.iter().map(|(key,value)|wire::FileRegistryStorageProfileOption{key:key.clone(),value:value.clone()}).collect(),incarnation_id:v.incarnation_id.to_vec(),revision:v.revision}
}
fn wire_cut(applied:meta_protocol::storage_model::PersistedLogId,observed:InstantValue)->wire::FileRegistryCut{
 wire::FileRegistryCut{applied:Some(wire::RaftLogId{term:Some(applied.term),node_id:Some(applied.node_id),index:Some(applied.index)}),observed_at:Some(wire_time(observed))}
}
fn file_acl_check(value:&wire::SourceFileAclCheck)->Result<meta_raft::state_machine::FileAclCheck,Status>{
 let privilege=value.privilege.clone();
 if privilege.is_empty()||privilege.len()>1024||privilege.contains('\0'){
  return Err(invalid("exact file ACL privilege"));
 }
 let object=match value.object{
  1=>meta_raft::state_machine::FileAclObject::Volume,2=>meta_raft::state_machine::FileAclObject::Stage,
  3=>meta_raft::state_machine::FileAclObject::StorageProfile,
  _=>return Err(invalid("exact file ACL object kind")),
 };
 let check=meta_raft::state_machine::FileAclCheck{privilege,object,catalog:value.catalog.clone(),
  schema:value.schema.clone(),name:value.name.clone()};
 check.validate().map_err(|_|invalid("exact file ACL target"))?;Ok(check)
}
fn decode_file_query(query:wire::read_file_registry_request::Query)->Result<FileRegistryQuery,Status>{
 use wire::read_file_registry_request::Query as Q;
 let space_type=|value:u32|match value{1=>Ok(FileSpaceType::Volume),2=>Ok(FileSpaceType::Stage),_=>Err(invalid("exact file space type"))};
 Ok(match query{
  Q::FileSpaceById(v)=>{let id:[u8;16]=v.file_space_id.try_into().map_err(|_|invalid("exact file space identity"))?;if id==[0;16]{return Err(invalid("zero file space identity"))}FileRegistryQuery::FileSpaceById{file_space_id:id}},
  Q::FileSpaceByName(v)=>{let t=space_type(v.space_type)?;meta_protocol::source_file_model::file_space_name_key(1,t,&v.catalog,&v.schema,&v.name).map_err(|_|invalid("exact file space name"))?;FileRegistryQuery::FileSpaceByName{space_type:t,catalog:v.catalog,schema:v.schema,name:v.name}},
  Q::ListFileSpaces(v)=>{let t=space_type(v.space_type)?;for value in [&v.catalog,&v.schema].into_iter().flatten(){if value.is_empty()||value.chars().count()>meta_protocol::source_file_model::MAX_FILE_SPACE_NAME_CHARS||value.chars().any(|c|c=='\0'||c.is_control()){return Err(invalid("exact file space list filter"))}}FileRegistryQuery::ListFileSpaces{space_type:t,catalog:v.catalog,schema:v.schema}},
  Q::StorageProfileCurrent(v)=>{meta_protocol::source_file_model::storage_profile_current_key(1,&v.name).map_err(|_|invalid("exact storage profile name"))?;FileRegistryQuery::StorageProfileCurrent{name:v.name}},
  Q::StorageProfileRevision(v)=>{let id:[u8;16]=v.incarnation_id.try_into().map_err(|_|invalid("exact storage profile incarnation"))?;if id==[0;16]||v.revision==0{return Err(invalid("exact storage profile revision"))}meta_protocol::source_file_model::storage_profile_key(1,&v.name,&id,v.revision).map_err(|_|invalid("exact storage profile revision key"))?;FileRegistryQuery::StorageProfileRevision{name:v.name,incarnation_id:id,revision:v.revision}},
  Q::ListStorageProfiles(_)=>FileRegistryQuery::ListStorageProfiles,
 })
}
fn receipt(r:SourceAuthorityReceipt)->Result<wire::SourceAuthorityMutationReceipt,ReadFailure>{
 use wire::source_authority_mutation_receipt::Outcome as O;
 let outcome=match r.outcome{
 SourceOutcome::Accepted{native_root_sha256,version,head_revision,manifest_sha256}=>O::Accepted(wire::SourceAcceptedOutcome{native_root_sha256:native_root_sha256.to_vec(),version:Some(version),head_revision:Some(head_revision),manifest_sha256:manifest_sha256.to_vec()}),
 SourceOutcome::RevokedInsert{removed_count,authorization_revision,recorded_at}=>O::RevokedInsert(wire::SourceRevokedInsertOutcome{removed_count:Some(removed_count),authorization_revision:Some(authorization_revision),recorded_at:Some(wire_time(recorded_at))}),
 SourceOutcome::SubjectAttested{attestation_sha256}=>O::SubjectAttested(wire::SourceSubjectAttestedOutcome{attestation_sha256:attestation_sha256.to_vec()}),
 SourceOutcome::SqlSession{session_id,revision,expires_at,properties,closed}=>{
  let properties=wire_properties(properties);
  O::SqlSession(wire::SourceSqlSessionOutcome{session_id:session_id.to_vec(),revision:Some(revision),expires_at:Some(wire_time(expires_at)),properties,closed:Some(closed)})
 },
 SourceOutcome::QueryFrozen{admission_sha256,admitted_at,expires_at}=>O::QueryFrozen(wire::SourceQueryFrozenOutcome{admission_sha256:admission_sha256.to_vec(),admitted_at:Some(wire_time(admitted_at)),expires_at:Some(wire_time(expires_at))}),
 SourceOutcome::CatalogChanged{descriptor_sha256,revision}=>O::CatalogChanged(wire::SourceCatalogChangedOutcome{descriptor_sha256:descriptor_sha256.map(|v|v.to_vec()),revision:Some(revision)}),
 SourceOutcome::SourceAllocated{allocation_sha256}=>O::Allocated(wire::SourceAllocatedOutcome{allocation_sha256:allocation_sha256.to_vec()}),
 SourceOutcome::SourcePrepared{allocation_sha256,stage_sha256,candidate_sha256}=>O::Prepared(wire::SourcePreparedOutcome{allocation_sha256:allocation_sha256.to_vec(),stage_sha256:stage_sha256.to_vec(),candidate_sha256:candidate_sha256.to_vec()}),
 SourceOutcome::StageProgress{action,phase,ordinal,state_sha256}=>O::StageProgress(wire::SourceStageProgressOutcome{action:Some(action.into()),phase:Some(phase.into()),ordinal:ordinal.map(u32::from),state_sha256:state_sha256.to_vec()}),
 SourceOutcome::TaskProgress{action,state_sha256}=>O::TaskProgress(wire::SourceTaskProgressOutcome{action:Some(action.into()),state_sha256:state_sha256.to_vec()}),
 SourceOutcome::Qualified{stable_scope_sha256,native_acceptance_sha256,frame_authority_sha256}=>O::Qualified(wire::SourceQualifiedOutcome{stable_scope_sha256:stable_scope_sha256.to_vec(),native_acceptance_sha256:native_acceptance_sha256.to_vec(),frame_authority_sha256:frame_authority_sha256.to_vec()}),
 SourceOutcome::CatalogConfigProgress{action,phase,transfer_sha256}=>O::CatalogConfigProgress(wire::SourceCatalogConfigProgressOutcome{action:Some(action.into()),phase:Some(phase.into()),transfer_sha256:transfer_sha256.to_vec()}),
 SourceOutcome::ManagedFormat{format,action,journal_sha256,head_sha256,effect_state_sha256}=>O::ManagedFormat(wire::ManagedFormatOutcome{format:format.tag().into(),action:Some(action.into()),journal_sha256:journal_sha256.to_vec(),head_sha256:head_sha256.to_vec(),effect_state_sha256:effect_state_sha256.map(|h|h.to_vec())}),
 SourceOutcome::FileSpace{action,space,changed}=>O::FileSpace(wire::SourceFileSpaceOutcome{action:action.into(),space:space.as_deref().map(wire_file_space),changed}),
 SourceOutcome::StorageProfile{action,profile,changed}=>O::StorageProfile(wire::SourceStorageProfileOutcome{action:action.into(),profile:profile.as_deref().map(wire_storage_profile),changed}),
 SourceOutcome::NativeProofPolicyQualified{policy_sha256,exclusive_namespace_sha256,custody_root_sha256}=>O::NativeProofPolicyQualified(wire::NativeProofPolicyQualifiedOutcome{policy_sha256:policy_sha256.to_vec(),exclusive_namespace_sha256:exclusive_namespace_sha256.to_vec(),custody_root_sha256:custody_root_sha256.to_vec()}),
 SourceOutcome::ManagedIcebergCatalog(outcome)=>O::ManagedIcebergCatalog(wire::ManagedIcebergCatalogOutcome{action:outcome.action.into(),catalog:outcome.catalog,namespace:outcome.namespace,table:outcome.table,table_uuid:outcome.table_uuid.to_vec(),namespace_revision:outcome.namespace_revision,head_revision:outcome.head_revision,metadata_location:outcome.metadata_location}),
 SourceOutcome::CatalogConfigQualified{..}|SourceOutcome::BootstrapPage{..}|SourceOutcome::BootstrapComplete{..}=>return Err(ReadFailure::PermissionDenied)
 };
 Ok(wire::SourceAuthorityMutationReceipt{operation_id:r.operation_id,intent_sha256:r.intent_sha256.to_vec(),original_deadline:Some(wire_time(r.absolute_deadline)),applied_revision:Some(r.applied_revision),outcome:Some(outcome)})
}
fn unavailable(reason:i32)->wire::SourceAuthorityUnavailable{wire::SourceAuthorityUnavailable{reason}}
fn failure(f:ReadFailure)->wire::SourceAuthorityUnavailable{unavailable(match f{ReadFailure::NoQuorum=>7,ReadFailure::StaleRoute=>1,ReadFailure::PermissionDenied=>2,ReadFailure::DeadlineExceeded=>8,ReadFailure::Unavailable=>10})}
fn rejected(r:SourceAuthorityRejection)->wire::SourceAuthorityUnavailable{unavailable(match r{SourceAuthorityRejection::StaleRoute=>1,SourceAuthorityRejection::PermissionDenied=>2,SourceAuthorityRejection::Conflict=>3,SourceAuthorityRejection::Capacity=>4,SourceAuthorityRejection::Unsupported=>5,SourceAuthorityRejection::ClockRegression=>6})}
pub(crate) const MAX_REGISTER_ORIGINAL_TASK_BYTES:usize=meta_protocol::rpc::canonical_codec::MAX_WIRE_BYTES;
fn registration_operation_id(request:&wire::RegisterOriginalSourceTaskRequest)->[u8;32]{
 use prost::Message;
 let mut digest=Sha256::new();digest.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0");
 digest.update(request.encode_to_vec());digest.finalize().into()
}
fn task_frame_reference(w:wire::OriginalTaskFrameReference)->Result<meta_protocol::immutable_root_ref::ImmutableObjectRef,Status>{
 use meta_protocol::immutable_root_ref::{ImmutableObjectRef,ObjectProvider};
 let provider=match w.provider{1=>ObjectProvider::S3,2=>ObjectProvider::Oss,_=>return Err(invalid("exact original task frame provider"))};
 if w.scope_sha256.len()!=32||w.content_sha256.len()!=32||w.size_bytes==0||w.size_bytes>meta_protocol::source_input_frame::MAX_INPUT_FRAME_BYTES{
  return Err(invalid("original task frame reference bound"))
 }
 let scope:[u8;32]=w.scope_sha256.try_into().map_err(|_|invalid("original task frame scope"))?;
 let content:[u8;32]=w.content_sha256.try_into().map_err(|_|invalid("original task frame content"))?;
 let size=i64::try_from(w.size_bytes).map_err(|_|invalid("original task frame size"))?;
 let reference=ImmutableObjectRef{provider,scope_sha256:scope,object_key:w.object_key,version_id:w.version_id,size_bytes:size,content_sha256:content};
 reference.validate(meta_protocol::source_input_frame::MAX_INPUT_FRAME_BYTES).map_err(|_|invalid("original task frame reference"))?;
 Ok(reference)
}
pub struct SourceAuthorityService{root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,admission:Arc<Semaphore>}
impl SourceAuthorityService{
 pub fn new(root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,maximum_concurrent:usize)->std::io::Result<Self>{if maximum_concurrent==0||maximum_concurrent>64{return Err(std::io::Error::other("invalid source authority admission"))}Ok(Self{root,clock,admission:Arc::new(Semaphore::new(maximum_concurrent))})}
 pub fn into_server(self)->SourceAuthorityTransport<Self>{SourceAuthorityTransport::new(self)}
 fn deadline(&self,absolute:InstantValue)->Result<ReadDeadline,ReadFailure>{ReadDeadline::start(self.clock.now().map_err(|_|ReadFailure::Unavailable)?,absolute).map_err(|e|match e{DeadlineFailure::Exceeded=>ReadFailure::DeadlineExceeded,DeadlineFailure::ClockRegressed=>ReadFailure::Unavailable})}
}
#[tonic::async_trait]
impl wire::source_authority_service_server::SourceAuthorityService for SourceAuthorityService{
 async fn mutate_source_authority(&self,request:Request<wire::SourceAuthorityMutationRequest>)->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{
  use wire::source_authority_mutation_response::Result as R;
  let certificate=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;let original=decode(request.into_inner())?;
  let result=async{let d=self.deadline(original.absolute_deadline)?;match self.root.mutate_source_authority(original,certificate,d,self.clock.clone()).await?{
   TypedResponse::SourceAuthority(r)=>Ok(R::Receipt(receipt(r)?)),
   TypedResponse::SourceStageEntered{receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{kind:1,receipt:Some(receipt(r)?)})),
   TypedResponse::SourceTaskEntered{receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{kind:2,receipt:Some(receipt(r)?)})),
   TypedResponse::CatalogConfigEntered{receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{kind:3,receipt:Some(receipt(r)?)})),
   TypedResponse::SourceAuthorityRejected{reason,..}=>Ok(R::Unavailable(rejected(reason))),
   TypedResponse::NotAdmitted{..}=>Ok(R::Unavailable(unavailable(4))),TypedResponse::ArchiveUnavailable{..}=>Ok(R::Unavailable(unavailable(9))),_=>Err(ReadFailure::Unavailable)}}
  .await.unwrap_or_else(|e|R::Unavailable(failure(e)));
  Ok(Response::new(wire::SourceAuthorityMutationResponse{result:Some(result)}))
 }
 async fn resolve_source_authority(&self,request:Request<wire::ResolveSourceAuthorityRequest>)->Result<Response<wire::ResolveSourceAuthorityResponse>,Status>{
  use wire::resolve_source_authority_response::Result as R;
  let certificate=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let w=request.into_inner();let absolute=time(required(w.status_deadline,"independent source status deadline")?)?;
  let original=decode(required(w.original,"exact original source intent")?)?;
  let operation_id=original.operation_id.clone();let intent_sha256=original.intent_sha256.to_vec();
  let result=async{let d=self.deadline(absolute)?;match self.root.resolve_source_authority(original,certificate,d,self.clock.clone()).await?{
   SourceAuthorityStatus::Receipt(r)=>Ok(R::Receipt(receipt(r)?)),
   SourceAuthorityStatus::KnownMissing{applied,observed}=>Ok(R::Missing(wire::SourceAuthorityMissing{operation_id,intent_sha256,applied:Some(wire::RaftLogId{term:Some(applied.term),node_id:Some(applied.node_id),index:Some(applied.index)}),observed_at:Some(wire_time(observed))})),
   SourceAuthorityStatus::Unavailable=>Ok(R::Unavailable(unavailable(9)))}}
  .await.unwrap_or_else(|e|R::Unavailable(failure(e)));
  Ok(Response::new(wire::ResolveSourceAuthorityResponse{result:Some(result)}))
 }
 async fn read_catalog_config_transfer(&self,request:Request<wire::ReadCatalogConfigTransferRequest>)->Result<Response<wire::ReadCatalogConfigTransferResponse>,Status>{
  use wire::read_catalog_config_transfer_response::Result as R;
  use meta_protocol::{source_catalog_model::CatalogConfigReadPurpose as P,source_input_frame::FrameTransferPhase as F};
  let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let w=request.into_inner();let absolute=time(required(w.status_deadline,"independent catalog transfer status deadline")?)?;
  let purpose=match w.purpose{1=>P::LiveOriginalDdl,2=>P::OriginalStartedCustody,_=>return Err(invalid("explicit original transfer read purpose"))};let purpose_wire=w.purpose;
  let original=decode(required(w.original,"exact original catalog Reserve or Start")?)?;
  let result=async{let d=self.deadline(absolute)?;let v=self.root.read_catalog_config_transfer(original,purpose,certificate,d,self.clock.clone()).await?;
   let transfer=v.value;
   let start=match &transfer.phase{F::Reserved=>None,F::Started{start_sha256}|F::Acknowledged{start_sha256,..}|F::Verified{start_sha256,..}=>Some(start_sha256.to_vec())};
   let verified=if matches!(&transfer.phase,F::Verified{..}){Some(transfer.descriptor().and_then(|d|d.commitment()).map_err(|_|ReadFailure::Unavailable)?.to_vec())}else{None};
   Ok(R::Observation(wire::CatalogConfigTransferObservation{route:Some(wire_route(v.route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),observed_at:Some(wire_time(v.observed)),cell_revision:Some(v.revision),purpose:purpose_wire,phase:Some(transfer.phase.number().into()),transfer_sha256:transfer.commitment().map_err(|_|ReadFailure::Unavailable)?.to_vec(),canonical_immutable_target:transfer.canonical_target_bytes().map_err(|_|ReadFailure::Unavailable)?,original_start_sha256:start,canonical_acknowledged_ref:transfer.canonical_acknowledged_ref_bytes().map_err(|_|ReadFailure::Unavailable)?,verified_descriptor_sha256:verified,provider_policy_sha256:transfer.provider_policy_sha256.to_vec(),provider_acceptance_sha256:transfer.provider_acceptance_sha256.to_vec(),original_start_certificate_sha256:transfer.start_actor.as_ref().map(|a|a.certificate_sha256.to_vec()),original_start_enrollment_revision:transfer.start_actor.as_ref().map(|a|a.enrollment_revision)}))
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadCatalogConfigTransferResponse{result:Some(result)}))
 }
 async fn read_source_query_admission(&self,request:Request<wire::ReadSourceQueryAdmissionRequest>)->Result<Response<wire::ReadSourceQueryAdmissionResponse>,Status>{
  use wire::read_source_query_admission_response::Result as R;
  let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let w=request.into_inner();let absolute=time(required(w.status_deadline,"independent query status deadline")?)?;let original=decode(required(w.original,"exact original FreezeQuery")?)?;
  let result=async{let d=self.deadline(absolute)?;let v=self.root.read_source_query_admission(original,certificate,d,self.clock.clone()).await?;let a=v.value;
   let admission_sha256=a.commitment().map_err(|_|ReadFailure::Unavailable)?.to_vec();
   Ok(R::Observation(wire::SourceQueryAdmissionObservation{route:Some(wire_route(v.route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),observed_at:Some(wire_time(v.observed)),cell_revision:Some(v.revision),tenant:a.owner.tenant,principal:a.owner.principal,query_operation_id:a.query_operation_id,session_id:a.session_id.to_vec(),session_revision:Some(a.session_revision),admitted_at:Some(wire_time(a.admitted_at)),expires_at:Some(wire_time(a.expires_at)),raw_request_fingerprint:a.raw_request_fingerprint.to_vec(),scoped_request_fingerprint:a.scoped_request_fingerprint.to_vec(),effective_properties_sha256:a.effective_properties_sha256.to_vec(),admission_sha256}))
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadSourceQueryAdmissionResponse{result:Some(result)}))
 }
 async fn read_current_source_actor(&self,request:Request<wire::ReadCurrentSourceActorRequest>)->Result<Response<wire::ReadCurrentSourceActorResponse>,Status>{
  use wire::read_current_source_actor_response::Result as R;
  use meta_protocol::root_directory_model::RootActorRole;
  let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let w=request.into_inner();let absolute=time(required(w.absolute_deadline,"current source actor deadline")?)?;
  let target=route(required(w.route,"exact source route")?)?;
  let role=match w.expected_role{4=>RootActorRole::AuthenticationIssuer,7=>RootActorRole::CatalogConfigProvider,_=>return Err(invalid("exact source self role"))};
  let role_wire=w.expected_role;
  let result=async{let d=self.deadline(absolute)?;let v=self.root.read_current_source_actor(target,role,certificate,d,self.clock.clone()).await?;
   Ok(R::Observation(wire::CurrentSourceActorObservation{route:Some(wire_route(v.route)),root_route:Some(wire_route(v.actor.root_route)),registry_route:Some(wire_route(v.actor.registry_route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),observed_at:Some(wire_time(v.observed)),expires_at:Some(wire_time(v.expires_at)),role:role_wire,certificate_sha256:v.actor.certificate_sha256.to_vec(),enrollment_revision:Some(v.actor.enrollment_revision),enrollment_sha256:v.actor.enrollment_sha256.to_vec(),permanent_process_sha256:v.actor.permanent_process_sha256.to_vec()}))
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadCurrentSourceActorResponse{result:Some(result)}))
 }

 async fn read_source_sql_session(&self,request:Request<wire::ReadSourceSqlSessionRequest>)->Result<Response<wire::ReadSourceSqlSessionResponse>,Status>{
  use wire::{read_source_sql_session_request::Purpose as P,source_sql_session_observation::Purpose as O,read_source_sql_session_response::Result as R};
  use meta_protocol::source_sql_session_model::{SqlOwner,SqlSessionReadIntent,SqlSessionReadPurpose,SqlSessionOpenReadIntent,SqlProperties};
  use meta_raft::state_machine::{OriginalSqlSessionRead,SelectedSqlSessionObservation};
  let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;let w=request.into_inner();
  let absolute=time(required(w.absolute_deadline,"source SQL session deadline")?)?;let target=route(required(w.route,"exact source route")?)?;
  let owner=SqlOwner{tenant:w.tenant,principal:w.principal};
  let(intent,echo)=match required(w.purpose,"exact source SQL session read purpose")?{
   P::ActiveHead(v)=>{let i=SqlSessionReadIntent{owner,session_id:w.session_id.try_into().map_err(|_|invalid("exact original session UUID"))?,purpose:SqlSessionReadPurpose::ActiveHead};i.validate().map_err(|_|invalid("exact original SQL session read identity"))?;(OriginalSqlSessionRead::Known(i),O::ActiveHead(v))},
   P::AssignmentReceipt(v)=>{let i=SqlSessionReadIntent{owner,session_id:w.session_id.try_into().map_err(|_|invalid("exact original session UUID"))?,purpose:SqlSessionReadPurpose::AssignmentReceipt{operation_id:v.original_operation_id.clone()}};i.validate().map_err(|_|invalid("exact original SQL assignment identity"))?;(OriginalSqlSessionRead::Known(i),O::AssignmentReceipt(v))},
   P::OpenReceipt(v)=>{
    use wire::source_sql_property::Value;
    if !w.session_id.is_empty(){return Err(invalid("OPEN receipt has no caller-issued session UUID"))}
    let entries=v.original_properties.iter().map(|p|Ok(match required(p.value.clone(),"exact original SQL property")?{Value::Catalog(x)=>SqlProperty::Catalog(x),Value::Schema(x)=>SqlProperty::Schema(x),Value::Timezone(x)=>SqlProperty::Timezone(x),Value::Locale(x)=>SqlProperty::Locale(x)})).collect::<Result<Vec<_>,Status>>()?;
    let i=SqlSessionOpenReadIntent{owner,key_sha256:digest(v.original_key_sha256.clone())?,lifetime_ms:required(v.original_lifetime_ms,"original lifetime")?,properties:SqlProperties(entries)};
    i.validate().map_err(|_|invalid("exact original SQL OPEN receipt identity"))?;(OriginalSqlSessionRead::Open(i),O::OpenReceipt(v))
   },
  };
  let result=async{let d=self.deadline(absolute)?;match self.root.read_source_sql_session(target,intent,None,certificate,d,self.clock.clone()).await?{
   SelectedSqlSessionObservation::Rejected(reason)=>Ok(R::Rejected(wire::SourceSqlSessionRejected{reason:reason as i32})),
   SelectedSqlSessionObservation::Observed{selected:v,expires_at}=>{let a=v.value;
    Ok(R::Observation(wire::SourceSqlSessionObservation{route:Some(wire_route(v.route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(expires_at)),tenant:a.owner.tenant,principal:a.owner.principal,session_id:a.session_id.to_vec(),revision:Some(a.revision),properties:wire_properties(a.properties),expires_at:Some(wire_time(a.expires_at)),row_revision:Some(a.row_revision),purpose:Some(echo)}))
   }
  }}.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadSourceSqlSessionResponse{result:Some(result)}))
 }
 async fn read_source_catalog_acl(&self,request:Request<wire::ReadSourceCatalogAclRequest>)->Result<Response<wire::ReadSourceCatalogAclResponse>,Status>{
  use wire::read_source_catalog_acl_response::Result as R;
  let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let w=request.into_inner();let absolute=time(required(w.absolute_deadline,"exact catalog ACL deadline")?)?;
  let target=route(required(w.route,"exact source route")?)?;
  let resolve_tenant=w.resolve_tenant_from_principal;
  if (resolve_tenant&&!w.tenant.is_empty())
    ||(!resolve_tenant&&(w.tenant.is_empty()||w.tenant.len()>1024||w.tenant.contains('\0')))
    ||w.principal.is_empty()||w.principal.len()>1024||w.principal.contains('\0'){
   return Err(invalid("exact catalog ACL tenant/principal identity"));
  }
  if w.expected_authorization_revision==Some(0){return Err(invalid("exact catalog ACL authorization revision"));}
  let has_metadata_target=w.privilege!=0||!w.catalog.is_empty()||!w.schema.is_empty()||!w.table.is_empty();
  if resolve_tenant&&has_metadata_target{return Err(invalid("resolved tenant ACL read carries metadata target"));}
  let file_check=if let Some(value)=w.file_check.as_ref(){
   if has_metadata_target{return Err(invalid("file ACL check cannot carry metadata target"));}
   Some(file_acl_check(value)?)
  }else{None};
  let privilege=match w.privilege{
   0=>None,1=>Some("SELECT"),2=>Some("SHOW_SCHEMAS"),3=>Some("SHOW_TABLES"),4=>Some("SHOW_COLUMNS"),
   _=>return Err(invalid("exact catalog ACL privilege")),
  };
  let metadata_check=match privilege{
   None=>{
    if file_check.is_none()&&has_metadata_target{return Err(invalid("catalog ACL list request carries target"));}
    None
   },
   Some(privilege)=>{
    if w.catalog.is_empty()||w.catalog=="*"||w.catalog.len()>1024||w.catalog.contains('\0')
      ||w.schema=="*"||w.schema.len()>1024||w.schema.contains('\0')
      ||w.table=="*"||w.table.len()>1024||w.table.contains('\0'){
     return Err(invalid("catalog ACL target catalog"));
    }
    let shape_ok=match w.privilege{
     1=>!(!w.table.is_empty()&&w.schema.is_empty()),
     2=>w.schema.is_empty()&&w.table.is_empty(),
     3=>!w.schema.is_empty()&&w.table.is_empty(),
     4=>!w.schema.is_empty()&&!w.table.is_empty(),
     _=>false,
    };
    if !shape_ok{return Err(invalid("catalog ACL target shape"));}
    Some(meta_raft::state_machine::CatalogAclCheck{privilege:privilege.into(),catalog:w.catalog.clone(),
     schema:(!w.schema.is_empty()).then(||w.schema.clone()),table:(!w.table.is_empty()).then(||w.table.clone())})
   },
  };
  let expected=w.expected_authorization_revision;
  let result=async{
   let d=self.deadline(absolute)?;
   let v=if file_check.is_some()||resolve_tenant{
    let tenant=if resolve_tenant{None}else{Some(w.tenant.clone())};
    self.root.read_file_acl(target.clone(),tenant,w.principal.clone(),file_check,expected,certificate,d,self.clock.clone()).await?
   }else{
    self.root.read_catalog_acl(target.clone(),w.tenant.clone(),w.principal.clone(),metadata_check,expected,certificate,d,self.clock.clone()).await?
   };
   let value=&v.value;
   let role_grants=value.role_grants.iter().map(|r|wire::SourceCatalogAclRole{
    role:r.role.clone(),
    grants:r.grants.iter().map(|g|wire::SourceCatalogAclGrant{
     id:g.id,privilege:g.privilege.clone(),object_type:g.object_type.clone(),catalog:g.catalog.clone(),
     schema:g.schema.clone(),table:g.table.clone(),column:g.column.clone(),with_grant_option:g.with_grant_option,
     cascade_revoke:g.cascade_revoke,granted_by:g.granted_by.clone(),granted_at:Some(wire_time(g.granted_at)),
     parent_grant_id:g.parent_grant_id,
    }).collect(),
   }).collect();
   let catalogs=value.catalogs.iter().map(|descriptor|Ok(wire::SourceCatalogAclCatalog{
    catalog_name:descriptor.name.clone(),catalog_incarnation:descriptor.incarnation.clone(),
    descriptor_revision:descriptor.revision,
    descriptor_sha256:descriptor.commitment().map_err(|_|ReadFailure::Unavailable)?.to_vec(),
    provider:descriptor.provider.clone(),catalog_type:catalog_type_name(descriptor.catalog_type).into(),
    catalog_state:catalog_state_name(descriptor.state).into(),
    deployment_use:deployment_use_name(descriptor.deployment_use).into(),
    allowed_tenants:descriptor.allowed_tenants.clone(),
   })).collect::<Result<Vec<_>,ReadFailure>>()?;
   let observation=wire::SourceCatalogAclObservation{
    route:Some(wire_route(v.route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),
     node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),
    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
    authorization_revision:value.authorization_revision,tenant:value.tenant.tenant.clone(),
    principal:value.membership.principal.clone(),tenant_active:value.tenant.active,
    allowed_catalogs:value.tenant.allowed_catalogs.clone(),allowed_schemas:value.tenant.allowed_schemas.clone(),
    membership_role:value.membership.role.clone(),direct_roles:value.direct_roles.roles.clone(),
    role_grants,catalogs,checked:value.checked,authorized:value.authorized,
   };
   let response=wire::ReadSourceCatalogAclResponse{result:Some(R::Observation(observation))};
   if prost::Message::encoded_len(&response)>MAX_CATALOG_ACL_RESPONSE_BYTES{return Err(ReadFailure::Unavailable);}
   Ok::<_,ReadFailure>(response)
  }.await.unwrap_or_else(|e|wire::ReadSourceCatalogAclResponse{result:Some(R::Unavailable(failure(e)))});
  Ok(Response::new(result))
 }
 async fn read_file_registry(&self,request:Request<wire::ReadFileRegistryRequest>)->Result<Response<wire::ReadFileRegistryResponse>,Status>{
  use wire::read_file_registry_response::Result as R;
  let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let w=request.into_inner();let target=route(required(w.route,"exact file registry route")?)?;let absolute=time(required(w.absolute_deadline,"file registry deadline")?)?;
  let query=decode_file_query(required(w.query,"exact file registry query")?)?;
  let route_for_response=wire_route(target.clone());
  let result=async{let d=self.deadline(absolute)?;let v=self.root.read_file_registry(target,query,certificate,d,self.clock.clone()).await?;let cut=wire_cut(v.applied,v.observed);
   Ok(match v.observation{
    FileRegistryObservation::FileSpace(Some(space))=>R::FileSpace(wire::FileRegistryFileSpaceObservation{space:Some(wire_file_space(&space)),cut:Some(cut)}),
    FileRegistryObservation::FileSpace(None)=>R::Missing(wire::FileRegistryMissing{cut:Some(cut)}),
    FileRegistryObservation::FileSpaces(spaces)=>R::FileSpaces(wire::FileRegistryFileSpaceListObservation{spaces:spaces.iter().map(wire_file_space).collect(),cut:Some(cut)}),
    FileRegistryObservation::StorageProfile(Some(profile))=>R::StorageProfile(wire::FileRegistryStorageProfileObservation{profile:Some(wire_storage_profile(&profile)),cut:Some(cut)}),
    FileRegistryObservation::StorageProfile(None)=>R::Missing(wire::FileRegistryMissing{cut:Some(cut)}),
    FileRegistryObservation::StorageProfiles(profiles)=>R::StorageProfiles(wire::FileRegistryStorageProfileListObservation{profiles:profiles.iter().map(wire_storage_profile).collect(),cut:Some(cut)}),
   })
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadFileRegistryResponse{result:Some(result),route:Some(route_for_response)}))
 }
 async fn read_managed_iceberg_catalog(&self,request:Request<wire::ReadManagedIcebergCatalogRequest>)->Result<Response<wire::ReadManagedIcebergCatalogResponse>,Status>{
 use wire::read_managed_iceberg_catalog_request::Query;
 use wire::read_managed_iceberg_catalog_response::Result as R;
 use meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogQuery as Q;
 let certificate=certificate(&request)?;let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
 let w=request.into_inner();let absolute=time(required(w.absolute_deadline,"exact managed Iceberg read deadline")?)?;
 let target=route(required(w.route,"exact source route")?)?;
 let identifier=meta_protocol::managed_iceberg_catalog::MAX_IDENTIFIER_BYTES;
 if w.tenant.is_empty()||w.tenant.len()>identifier||w.tenant.contains('\0')||w.principal.is_empty()||w.principal.len()>identifier||w.principal.contains('\0')
   ||w.catalog.is_empty()||w.catalog.len()>identifier||w.catalog.contains('\0'){
  return Err(invalid("exact managed Iceberg catalog tenant/principal identity"));
 }
 let query=match required(w.query,"exact managed Iceberg read query")?{
  Query::ListNamespaces(_)=>Q::ListNamespaces,
  Query::Namespace(v)=>{if v.namespace.is_empty()||v.namespace.len()>identifier||v.namespace.contains('\0'){return Err(invalid("managed Iceberg namespace identity"));}Q::Namespace{namespace:v.namespace}},
  Query::ListTables(v)=>{if v.namespace.is_empty()||v.namespace.len()>identifier||v.namespace.contains('\0'){return Err(invalid("managed Iceberg namespace identity"));}Q::ListTables{namespace:v.namespace}},
  Query::Table(v)=>{if v.namespace.is_empty()||v.namespace.len()>identifier||v.namespace.contains('\0')||v.table.is_empty()||v.table.len()>identifier||v.table.contains('\0'){return Err(invalid("managed Iceberg table identity"));}Q::Table{namespace:v.namespace,table:v.table}},
 };
 let result=async{
  let d=self.deadline(absolute)?;
  let v=self.root.read_managed_iceberg_catalog(target,w.tenant,w.principal,w.catalog,query,certificate,d,self.clock.clone()).await?;
  let value=&v.value;
  let namespaces=value.namespaces.iter().map(|n|wire::ManagedIcebergNamespaceObservation{
   namespace:n.namespace.clone(),
   properties:n.properties.iter().map(|(key,value)|wire::ManagedIcebergProperty{key:key.clone(),value:value.clone()}).collect(),
   revision:n.revision,
  }).collect();
  let tables=value.tables.iter().map(|t|wire::ManagedIcebergTableObservation{
   namespace:t.namespace.clone(),table:t.table.clone(),table_uuid:t.table_uuid.to_vec(),
   location:t.location.clone(),metadata_location:t.metadata_location.clone(),
   previous_metadata_location:t.previous_metadata_location.clone(),
   format_version:u32::from(t.format_version),head_revision:t.head_revision,
  }).collect();
  let response=wire::ReadManagedIcebergCatalogResponse{result:Some(R::Observation(wire::ManagedIcebergCatalogObservation{
   route:Some(wire_route(v.route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),
   observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
   catalog:value.catalog.clone(),catalog_incarnation:value.catalog_incarnation.clone(),catalog_revision:value.catalog_revision,
   present:value.present,namespaces,tables,
  }))};
  if prost::Message::encoded_len(&response)>MAX_MANAGED_ICEBERG_RESPONSE_BYTES{return Err(ReadFailure::Unavailable);}
  Ok::<_,ReadFailure>(response)
 }.await.unwrap_or_else(|e|wire::ReadManagedIcebergCatalogResponse{result:Some(R::Unavailable(failure(e)))});
 Ok(Response::new(result))
}
 async fn register_original_source_task(&self,request:Request<wire::RegisterOriginalSourceTaskRequest>)->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{
  use wire::source_authority_mutation_response::Result as R;
  use meta_protocol::{original_v2::pangrova::protocol::v2::{TaskRequest,TaskAdmissionSealRequest,WriteOutputBinding},
   source_task_model::OriginalTaskSelectionRequest};
  use prost::Message;
  let certificate=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("source authority admission"))?;
  let mut w=request.into_inner();
  if w.encoded_len()>MAX_REGISTER_ORIGINAL_TASK_BYTES{return Err(Status::resource_exhausted("source task registration bound"))}
  let operation_id=registration_operation_id(&w);
  let route=route(required(w.route.take(),"exact original source route")?)?;
  let absolute=time(required(w.absolute_deadline.take(),"exact original task deadline")?)?;
  if w.execution_id.is_empty()||w.execution_id.len()>128||w.task_id.is_empty()||w.task_id.len()>128||w.worker_id.is_empty()||w.worker_id.len()>128{
   return Err(invalid("original task selection selector"))
  }
  let max_frame=meta_protocol::source_input_frame::MAX_INPUT_FRAME_BYTES;
  if w.task_request.is_empty()||w.task_request.len() as u64>max_frame||w.admission_seal.is_empty()||w.admission_seal.len()>64*1024||
   w.original_write_binding.is_empty()||w.original_write_binding.len() as u64>max_frame{
   return Err(invalid("original task selection frame bound"))
  }
  let task_request=TaskRequest::decode(w.task_request.as_slice()).map_err(|_|invalid("malformed original task request"))?;
  let seal=TaskAdmissionSealRequest::decode(w.admission_seal.as_slice()).map_err(|_|invalid("malformed original task seal"))?;
  let binding=WriteOutputBinding::decode(w.original_write_binding.as_slice()).map_err(|_|invalid("malformed original write binding"))?;
  if task_request.encode_to_vec()!=w.task_request||seal.encode_to_vec()!=w.admission_seal||binding.encode_to_vec()!=w.original_write_binding{
   return Err(invalid("noncanonical original task selection bytes"))
  }
  let attempt=task_request.attempt.as_ref().ok_or_else(||invalid("missing original task attempt"))?;
  if attempt.query_or_job_id!=w.execution_id||attempt.task_id!=w.task_id{return Err(invalid("original task selection differs from request attempt"))}
  if seal.attempt.as_ref()!=Some(attempt)||seal.deadline_epoch_ms!=task_request.deadline_epoch_ms{return Err(invalid("original task seal differs from request"))}
  let expected_ms=absolute.epoch_second.checked_mul(1000).and_then(|v|v.checked_add(i64::from(absolute.nano/1_000_000)));
  if absolute.nano%1_000_000!=0||expected_ms!=Some(i64::try_from(task_request.deadline_epoch_ms).map_err(|_|invalid("original task deadline"))?) {
   return Err(invalid("original task selection deadline differs from request deadline"))
  }
  let write_binding_frame=task_frame_reference(required(w.write_binding_frame.take(),"original write binding frame")?)?;
  let request_frame=task_frame_reference(required(w.request_frame.take(),"original request frame")?)?;
  let write_sha:[u8;32]=Sha256::digest(&w.original_write_binding).into();
  let request_sha:[u8;32]=Sha256::digest(&w.task_request).into();
  if write_binding_frame.content_sha256!=write_sha||write_binding_frame.size_bytes!=w.original_write_binding.len() as i64||
   request_frame.content_sha256!=request_sha||request_frame.size_bytes!=w.task_request.len() as i64{
   return Err(invalid("original task frame reference differs from exact content"))
  }
  let mut auth=[0u8;32];
  if w.authorization_receipt_sha256.len()!=32{return Err(invalid("original authorization receipt digest length"))}
  auth.copy_from_slice(&w.authorization_receipt_sha256);
  let mut partitions=Vec::with_capacity(w.partitions.len());
  for p in &w.partitions{partitions.push((p.stage,p.partition));}
  let original=OriginalTaskSelectionRequest{operation_id:operation_id.to_vec(),execution_id:w.execution_id,task_id:w.task_id,
   worker_id:w.worker_id,raw_request:w.task_request,raw_seal:w.admission_seal,raw_write_binding:w.original_write_binding,
   write_binding_frame,request_frame,authorization_receipt_sha256:auth,partitions};
  if original.validate_selector().is_err(){return Err(invalid("invalid original task selection selector"))}
  let result=async{
   let d=self.deadline(absolute)?;
   match self.root.register_original_source_task(route,original,None,certificate,d,self.clock.clone()).await?{
    TypedResponse::SourceAuthority(r)=>Ok(R::Receipt(receipt(r)?)),
    TypedResponse::SourceAuthorityRejected{reason,..}=>Ok(R::Unavailable(rejected(reason))),
    TypedResponse::NotAdmitted{..}=>Ok(R::Unavailable(unavailable(4))),
    TypedResponse::ArchiveUnavailable{..}=>Ok(R::Unavailable(unavailable(9))),
    _=>Err(ReadFailure::Unavailable),
   }
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));
  Ok(Response::new(wire::SourceAuthorityMutationResponse{result:Some(result)}))
 }
}
// The exact original typed source intents may require the existing source body
// limit. TLS self identity is a small ordinary request, and is bounded by the
// generated decoder before message allocation/handler entry instead.
use std::{convert::Infallible,task::{Context,Poll}};
use tonic::{body::Body as TonicBody,codegen::{Body,BoxFuture,Service,StdError,http},server::NamedService};
use wire::source_authority_service_server::{SourceAuthorityService as SourceRpc,SourceAuthorityServiceServer};
const SELF_ACTOR_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadCurrentSourceActor";
const FILE_REGISTRY_READ_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadFileRegistry";
const SQL_SESSION_READ_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSourceSqlSession";
const CATALOG_ACL_READ_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSourceCatalogAcl";
const MANAGED_ICEBERG_READ_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadManagedIcebergCatalog";
const MAX_MANAGED_ICEBERG_RESPONSE_BYTES:usize=meta_protocol::managed_iceberg_catalog::MAX_MANAGED_ICEBERG_RESPONSE_BYTES;
const REGISTER_TASK_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/RegisterOriginalSourceTask";
const ORDINARY_BYTES:usize=16*1024;
const FILE_REGISTRY_REPLY_BYTES:usize=4*1024*1024+64*1024;
pub struct SourceAuthorityTransport<T:SourceRpc>{ordinary:SourceAuthorityServiceServer<T>,file_registry:SourceAuthorityServiceServer<T>,source:SourceAuthorityServiceServer<T>,catalog_acl:SourceAuthorityServiceServer<T>,managed_iceberg:SourceAuthorityServiceServer<T>,register:SourceAuthorityServiceServer<T>}
impl<T:SourceRpc> Clone for SourceAuthorityTransport<T>{fn clone(&self)->Self{Self{ordinary:self.ordinary.clone(),file_registry:self.file_registry.clone(),source:self.source.clone(),catalog_acl:self.catalog_acl.clone(),managed_iceberg:self.managed_iceberg.clone(),register:self.register.clone()}}}
impl<T:SourceRpc> SourceAuthorityTransport<T>{pub fn new(service:T)->Self{let inner=Arc::new(service);Self{
 ordinary:SourceAuthorityServiceServer::from_arc(inner.clone()).max_decoding_message_size(ORDINARY_BYTES).max_encoding_message_size(ORDINARY_BYTES),
 file_registry:SourceAuthorityServiceServer::from_arc(inner.clone()).max_decoding_message_size(ORDINARY_BYTES).max_encoding_message_size(FILE_REGISTRY_REPLY_BYTES),
 source:SourceAuthorityServiceServer::from_arc(inner.clone()).max_decoding_message_size(MAX_SOURCE_COMMAND_BYTES+4096).max_encoding_message_size(ORDINARY_BYTES),
 catalog_acl:SourceAuthorityServiceServer::from_arc(inner.clone()).max_decoding_message_size(ORDINARY_BYTES).max_encoding_message_size(MAX_CATALOG_ACL_RESPONSE_BYTES),
 managed_iceberg:SourceAuthorityServiceServer::from_arc(inner.clone()).max_decoding_message_size(ORDINARY_BYTES).max_encoding_message_size(MAX_MANAGED_ICEBERG_RESPONSE_BYTES),
 register:SourceAuthorityServiceServer::from_arc(inner).max_decoding_message_size(MAX_REGISTER_ORIGINAL_TASK_BYTES).max_encoding_message_size(ORDINARY_BYTES),
}}}
impl<T:SourceRpc> NamedService for SourceAuthorityTransport<T>{const NAME:&'static str=<SourceAuthorityServiceServer<T> as NamedService>::NAME;}
impl<T:SourceRpc,B> Service<http::Request<B>> for SourceAuthorityTransport<T> where B:Body+Send+'static,B::Error:Into<StdError>+Send+'static{
 type Response=http::Response<TonicBody>;type Error=Infallible;type Future=BoxFuture<Self::Response,Self::Error>;
 fn poll_ready(&mut self,_:&mut Context<'_>)->Poll<Result<(),Self::Error>>{Poll::Ready(Ok(()))}
 fn call(&mut self,req:http::Request<B>)->Self::Future{if req.uri().path()==FILE_REGISTRY_READ_PATH{self.file_registry.call(req)}else if matches!(req.uri().path(),SELF_ACTOR_PATH|SQL_SESSION_READ_PATH){self.ordinary.call(req)}else if req.uri().path()==CATALOG_ACL_READ_PATH{self.catalog_acl.call(req)}else if req.uri().path()==MANAGED_ICEBERG_READ_PATH{self.managed_iceberg.call(req)}else if req.uri().path()==REGISTER_TASK_PATH{self.register.call(req)}else{self.source.call(req)}}
}
#[cfg(test)]mod transport_tests{
 use super::*;use std::sync::atomic::{AtomicUsize,Ordering};use tokio::{net::TcpListener,sync::oneshot};
 struct Probe{entered:Arc<AtomicUsize>}
 #[tonic::async_trait]impl SourceRpc for Probe{
  async fn mutate_source_authority(&self,_:Request<wire::SourceAuthorityMutationRequest>)->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn resolve_source_authority(&self,_:Request<wire::ResolveSourceAuthorityRequest>)->Result<Response<wire::ResolveSourceAuthorityResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn read_catalog_config_transfer(&self,_:Request<wire::ReadCatalogConfigTransferRequest>)->Result<Response<wire::ReadCatalogConfigTransferResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn read_source_query_admission(&self,_:Request<wire::ReadSourceQueryAdmissionRequest>)->Result<Response<wire::ReadSourceQueryAdmissionResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn read_source_sql_session(&self,_:Request<wire::ReadSourceSqlSessionRequest>)->Result<Response<wire::ReadSourceSqlSessionResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::ReadSourceSqlSessionResponse{result:None}))}
  async fn read_current_source_actor(&self,_:Request<wire::ReadCurrentSourceActorRequest>)->Result<Response<wire::ReadCurrentSourceActorResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::ReadCurrentSourceActorResponse{result:None}))}
 async fn read_source_catalog_acl(&self,_:Request<wire::ReadSourceCatalogAclRequest>)->Result<Response<wire::ReadSourceCatalogAclResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::ReadSourceCatalogAclResponse{result:None}))}
 async fn read_managed_iceberg_catalog(&self,_:Request<wire::ReadManagedIcebergCatalogRequest>)->Result<Response<wire::ReadManagedIcebergCatalogResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::ReadManagedIcebergCatalogResponse{result:None}))}
 async fn register_original_source_task(&self,_:Request<wire::RegisterOriginalSourceTaskRequest>)->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::SourceAuthorityMutationResponse{result:None}))}
 async fn read_file_registry(&self,_:Request<wire::ReadFileRegistryRequest>)->Result<Response<wire::ReadFileRegistryResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
 }
 #[tokio::test]async fn source_self_actor_ordinary_limit_precedes_generated_handler(){
  let entered=Arc::new(AtomicUsize::new(0));let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();let(stop,stopped)=oneshot::channel();
  let task=tokio::spawn(tonic::transport::Server::builder().add_service(SourceAuthorityTransport::new(Probe{entered:entered.clone()})).serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener),async{let _=stopped.await;}));
  let mut client=wire::source_authority_service_client::SourceAuthorityServiceClient::connect(format!("http://{address}")).await.unwrap().max_encoding_message_size(MAX_SOURCE_COMMAND_BYTES+4096);
  let large=wire::ReadCurrentSourceActorRequest{route:Some(wire::ReadRoute{scope_id:vec![1;ORDINARY_BYTES+1],..Default::default()}),..Default::default()};
  let status=client.read_current_source_actor(large).await.unwrap_err();assert!(matches!(status.code(),tonic::Code::OutOfRange|tonic::Code::ResourceExhausted));assert_eq!(entered.load(Ordering::SeqCst),0);
  client.read_current_source_actor(wire::ReadCurrentSourceActorRequest::default()).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),1);
  let oversized=wire::ReadSourceSqlSessionRequest{tenant:"a".repeat(ORDINARY_BYTES+1),..Default::default()};let status=client.read_source_sql_session(oversized).await.unwrap_err();assert!(matches!(status.code(),tonic::Code::OutOfRange|tonic::Code::ResourceExhausted));assert_eq!(entered.load(Ordering::SeqCst),1);
  client.read_source_sql_session(wire::ReadSourceSqlSessionRequest::default()).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),2);
  let oversized_catalog=wire::ReadSourceCatalogAclRequest{tenant:"a".repeat(ORDINARY_BYTES+1),..Default::default()};let status=client.read_source_catalog_acl(oversized_catalog).await.unwrap_err();assert!(matches!(status.code(),tonic::Code::OutOfRange|tonic::Code::ResourceExhausted));assert_eq!(entered.load(Ordering::SeqCst),2);
  client.read_source_catalog_acl(wire::ReadSourceCatalogAclRequest::default()).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),3);
  let oversized_iceberg=wire::ReadManagedIcebergCatalogRequest{route:Some(wire::ReadRoute{scope_id:vec![1;ORDINARY_BYTES+1],..Default::default()}),..Default::default()};let status=client.read_managed_iceberg_catalog(oversized_iceberg).await.unwrap_err();assert!(matches!(status.code(),tonic::Code::OutOfRange|tonic::Code::ResourceExhausted));assert_eq!(entered.load(Ordering::SeqCst),3);
  client.read_managed_iceberg_catalog(wire::ReadManagedIcebergCatalogRequest::default()).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),4);
  drop(client);let _=stop.send(());task.await.unwrap().unwrap();
 }
 #[test]fn original_task_operation_id_binds_the_complete_unmodified_request(){
  use prost::Message;
  let mut request=wire::RegisterOriginalSourceTaskRequest{execution_id:"execution".into(),task_id:"task".into(),worker_id:"worker".into(),
   task_request:vec![1,2,3],admission_seal:vec![4,5],original_write_binding:vec![6,7],authorization_receipt_sha256:vec![8;32],
   route:Some(wire::ReadRoute{scope_id:vec![9;8],directory_revision:Some(4),..Default::default()}),..Default::default()};
  let expected={let mut digest=Sha256::new();digest.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0");digest.update(request.encode_to_vec());let v:[u8;32]=digest.finalize().into();v};
  assert_eq!(registration_operation_id(&request),expected);
  request.execution_id="other".into();assert_ne!(registration_operation_id(&request),expected);
 }
 #[tokio::test]async fn original_task_registration_routes_exact_bound_and_rejects_oversize(){
  let entered=Arc::new(AtomicUsize::new(0));let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();let(stop,stopped)=oneshot::channel();
  let task=tokio::spawn(tonic::transport::Server::builder().add_service(SourceAuthorityTransport::new(Probe{entered:entered.clone()})).serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener),async{let _=stopped.await;}));
  let mut client=wire::source_authority_service_client::SourceAuthorityServiceClient::connect(format!("http://{address}")).await.unwrap().max_encoding_message_size(MAX_REGISTER_ORIGINAL_TASK_BYTES+1024*1024);
  let ordinary=wire::RegisterOriginalSourceTaskRequest{task_request:vec![1;32*1024],..Default::default()};
  client.register_original_source_task(ordinary).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),1,"register path accepts its larger exact body");
  let oversized=wire::RegisterOriginalSourceTaskRequest{task_request:vec![1;MAX_REGISTER_ORIGINAL_TASK_BYTES],..Default::default()};
  let status=client.register_original_source_task(oversized).await.unwrap_err();assert_ne!(status.code(),tonic::Code::Ok);assert_eq!(entered.load(Ordering::SeqCst),1,"oversize register body never enters handler");
  drop(client);let _=stop.send(());task.await.unwrap().unwrap();
 }

 #[test]fn file_acl_check_requires_exact_original_target_shapes(){
  let stage=file_acl_check(&wire::SourceFileAclCheck{privilege:"READ_STAGE".into(),object:2,
   catalog:Some("lake".into()),schema:Some("raw".into()),name:Some("events".into())}).unwrap();
  assert_eq!(stage.privilege,"READ_STAGE");assert_eq!(stage.object,meta_raft::state_machine::FileAclObject::Stage);
  let create=file_acl_check(&wire::SourceFileAclCheck{privilege:"CREATE_STAGE".into(),object:2,
   catalog:Some("lake".into()),schema:Some("raw".into()),name:None}).unwrap();
  assert!(create.name.is_none());
  let profile=file_acl_check(&wire::SourceFileAclCheck{privilege:"VIEW_STORAGE_PROFILE".into(),object:3,
   catalog:None,schema:None,name:Some("media".into())}).unwrap();
  assert_eq!(profile.object,meta_raft::state_machine::FileAclObject::StorageProfile);
  for bad in [
   wire::SourceFileAclCheck{privilege:"READ_STAGE".into(),object:2,catalog:Some("lake".into()),schema:Some("raw".into()),name:None},
   wire::SourceFileAclCheck{privilege:"CREATE_STAGE".into(),object:2,catalog:Some("lake".into()),schema:Some("raw".into()),name:Some("events".into())},
   wire::SourceFileAclCheck{privilege:"READ_VOLUME".into(),object:1,catalog:Some("lake".into()),schema:Some("raw".into()),name:Some("*".into())},
   wire::SourceFileAclCheck{privilege:"SELECT".into(),object:2,catalog:Some("lake".into()),schema:Some("raw".into()),name:Some("events".into())},
   wire::SourceFileAclCheck{privilege:"READ_STORAGE_PROFILE".into(),object:3,catalog:Some("media".into()),schema:None,name:Some("media".into())},
   wire::SourceFileAclCheck{privilege:"READ_STORAGE_PROFILE".into(),object:9,catalog:None,schema:None,name:Some("media".into())},
  ]{
   assert!(file_acl_check(&bad).is_err(),"unexpected accepted file ACL check: {bad:?}");
  }
 }
}
