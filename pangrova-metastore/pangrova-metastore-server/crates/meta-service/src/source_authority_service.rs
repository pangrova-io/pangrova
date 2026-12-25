//! Sole typed original source RPC. No caller-supplied accepted actor/current
//! clock/activation or archive proof. An entered response is emitted only by
//! the genuinely new original operation; exact receipt replay cannot reenter.
use std::sync::Arc;
use meta_protocol::{rpc as wire,command_model::{InstantValue,TypedResponse},source_publication_model::{SourceIntent,SourceAuthorityReceipt,SourceOutcome,SourceAuthorityRejection,MAX_SOURCE_COMMAND_BYTES},source_sql_session_model::SqlProperty};
use meta_raft::{node::RunningGroup,state_machine::{ReadFailure,TrustedReadClock,SourceAuthorityOriginal,SourceAuthorityStatus,read_deadline::{ReadDeadline,DeadlineFailure}}};
use tonic::{Request,Response,Status};use tokio::sync::Semaphore;
use super::{anchor_service::{invalid,required,route,time,wire_time,wire_route},peer_service::certificate};
fn digest(v:Vec<u8>)->Result<[u8;32],Status>{let h:[u8;32]=v.try_into().map_err(|_|invalid("exact source intent SHA"))?;if h==[0;32]{return Err(invalid("zero source intent SHA"))}Ok(h)}
fn decode(w:wire::SourceAuthorityMutationRequest)->Result<SourceAuthorityOriginal,Status>{
 use wire::source_authority_mutation_request::Action;
 let route=route(required(w.route,"original source route")?)?;
 let(tag,body)=match required(w.action,"exact original source action")?{
 Action::Accept(v)=>(22,v.canonical_original_body),Action::Revoke(v)=>(23,v.canonical_original_body),Action::Subject(v)=>(24,v.canonical_original_body),Action::Session(v)=>(25,v.canonical_original_body),Action::FreezeQuery(v)=>(26,v.canonical_original_body),Action::Catalog(v)=>(27,v.canonical_original_body),Action::Prepare(v)=>(28,v.canonical_original_body),Action::Stage(v)=>(29,v.canonical_original_body),Action::Task(v)=>(30,v.canonical_original_body),Action::Qualify(v)=>(31,v.canonical_original_body),Action::ManagedFormat(v)=>(37,v.canonical_original_body)};
 let intent=SourceIntent::decode_body(tag,&body).map_err(|_|invalid("invalid canonical original source action body"))?;
 if matches!(&intent,SourceIntent::QualifyCatalogConfig(_)){return Err(invalid("pending qualifier requires dedicated source bootstrap action"))}
 let operation_id=w.operation_id;if meta_protocol::state_model::receipt_key(1,&route.scope_id,&operation_id).is_err(){return Err(invalid("invalid original source operation identity"))}
 Ok(SourceAuthorityOriginal{route,operation_id,absolute_deadline:time(required(w.absolute_deadline,"original source deadline")?)?,intent_sha256:digest(w.intent_sha256)?,intent})
}
fn wire_properties(v:meta_protocol::source_sql_session_model::SqlProperties)->Vec<wire::SourceSqlProperty>{
 use wire::source_sql_property::Value;
 v.0.into_iter().map(|p|wire::SourceSqlProperty{value:Some(match p{SqlProperty::Catalog(v)=>Value::Catalog(v),SqlProperty::Schema(v)=>Value::Schema(v),SqlProperty::Timezone(v)=>Value::Timezone(v),SqlProperty::Locale(v)=>Value::Locale(v)})}).collect()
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
 SourceOutcome::NativeProofPolicyQualified{policy_sha256,exclusive_namespace_sha256,custody_root_sha256}=>O::NativeProofPolicyQualified(wire::NativeProofPolicyQualifiedOutcome{policy_sha256:policy_sha256.to_vec(),exclusive_namespace_sha256:exclusive_namespace_sha256.to_vec(),custody_root_sha256:custody_root_sha256.to_vec()}),
 SourceOutcome::CatalogConfigQualified{..}|SourceOutcome::BootstrapPage{..}|SourceOutcome::BootstrapComplete{..}=>return Err(ReadFailure::PermissionDenied)
 };
 Ok(wire::SourceAuthorityMutationReceipt{operation_id:r.operation_id,intent_sha256:r.intent_sha256.to_vec(),original_deadline:Some(wire_time(r.absolute_deadline)),applied_revision:Some(r.applied_revision),outcome:Some(outcome)})
}
fn unavailable(reason:i32)->wire::SourceAuthorityUnavailable{wire::SourceAuthorityUnavailable{reason}}
fn failure(f:ReadFailure)->wire::SourceAuthorityUnavailable{unavailable(match f{ReadFailure::NoQuorum=>7,ReadFailure::StaleRoute=>1,ReadFailure::PermissionDenied=>2,ReadFailure::DeadlineExceeded=>8,ReadFailure::Unavailable=>10})}
fn rejected(r:SourceAuthorityRejection)->wire::SourceAuthorityUnavailable{unavailable(match r{SourceAuthorityRejection::StaleRoute=>1,SourceAuthorityRejection::PermissionDenied=>2,SourceAuthorityRejection::Conflict=>3,SourceAuthorityRejection::Capacity=>4,SourceAuthorityRejection::Unsupported=>5,SourceAuthorityRejection::ClockRegression=>6})}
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
  let result=async{let d=self.deadline(absolute)?;match self.root.read_source_sql_session(target,intent,certificate,d,self.clock.clone()).await?{
   SelectedSqlSessionObservation::Rejected(reason)=>Ok(R::Rejected(wire::SourceSqlSessionRejected{reason:reason as i32})),
   SelectedSqlSessionObservation::Observed{selected:v,expires_at}=>{let a=v.value;
    Ok(R::Observation(wire::SourceSqlSessionObservation{route:Some(wire_route(v.route)),applied:Some(wire::RaftLogId{term:Some(v.applied.term),node_id:Some(v.applied.node_id),index:Some(v.applied.index)}),observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(expires_at)),tenant:a.owner.tenant,principal:a.owner.principal,session_id:a.session_id.to_vec(),revision:Some(a.revision),properties:wire_properties(a.properties),expires_at:Some(wire_time(a.expires_at)),row_revision:Some(a.row_revision),purpose:Some(echo)}))
   }
  }}.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadSourceSqlSessionResponse{result:Some(result)}))
 }
}


// The exact original typed source intents may require the existing source body
// limit. TLS self identity is a small ordinary request, and is bounded by the
// generated decoder before message allocation/handler entry instead.
use std::{convert::Infallible,task::{Context,Poll}};
use tonic::{body::Body as TonicBody,codegen::{Body,BoxFuture,Service,StdError,http},server::NamedService};
use wire::source_authority_service_server::{SourceAuthorityService as SourceRpc,SourceAuthorityServiceServer};
const SELF_ACTOR_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadCurrentSourceActor";
const SQL_SESSION_READ_PATH:&str="/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSourceSqlSession";
const ORDINARY_BYTES:usize=16*1024;
pub struct SourceAuthorityTransport<T:SourceRpc>{ordinary:SourceAuthorityServiceServer<T>,source:SourceAuthorityServiceServer<T>}
impl<T:SourceRpc> Clone for SourceAuthorityTransport<T>{fn clone(&self)->Self{Self{ordinary:self.ordinary.clone(),source:self.source.clone()}}}
impl<T:SourceRpc> SourceAuthorityTransport<T>{pub fn new(service:T)->Self{let inner=Arc::new(service);Self{
 ordinary:SourceAuthorityServiceServer::from_arc(inner.clone()).max_decoding_message_size(ORDINARY_BYTES).max_encoding_message_size(ORDINARY_BYTES),
 source:SourceAuthorityServiceServer::from_arc(inner).max_decoding_message_size(MAX_SOURCE_COMMAND_BYTES+4096).max_encoding_message_size(ORDINARY_BYTES),
}}}
impl<T:SourceRpc> NamedService for SourceAuthorityTransport<T>{const NAME:&'static str=<SourceAuthorityServiceServer<T> as NamedService>::NAME;}
impl<T:SourceRpc,B> Service<http::Request<B>> for SourceAuthorityTransport<T> where B:Body+Send+'static,B::Error:Into<StdError>+Send+'static{
 type Response=http::Response<TonicBody>;type Error=Infallible;type Future=BoxFuture<Self::Response,Self::Error>;
 fn poll_ready(&mut self,_:&mut Context<'_>)->Poll<Result<(),Self::Error>>{Poll::Ready(Ok(()))}
 fn call(&mut self,req:http::Request<B>)->Self::Future{if matches!(req.uri().path(),SELF_ACTOR_PATH|SQL_SESSION_READ_PATH){self.ordinary.call(req)}else{self.source.call(req)}}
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
  drop(client);let _=stop.send(());task.await.unwrap().unwrap();
 }
}
