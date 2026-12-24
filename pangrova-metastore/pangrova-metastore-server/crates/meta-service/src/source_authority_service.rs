//! Sole typed original source RPC. No caller-supplied accepted actor/current
//! clock/activation or archive proof. An entered response is emitted only by
//! the genuinely new original operation; exact receipt replay cannot reenter.
use std::sync::Arc;
use meta_protocol::{rpc as wire,command_model::{InstantValue,TypedResponse},source_publication_model::{SourceIntent,SourceAuthorityReceipt,SourceOutcome,SourceAuthorityRejection,MAX_SOURCE_COMMAND_BYTES},source_sql_session_model::SqlProperty};
use meta_raft::{node::RunningGroup,state_machine::{ReadFailure,TrustedReadClock,SourceAuthorityOriginal,SourceAuthorityStatus,read_deadline::{ReadDeadline,DeadlineFailure}}};
use tonic::{Request,Response,Status};use tokio::sync::Semaphore;
use super::{anchor_service::{invalid,required,route,time,wire_time},peer_service::certificate};
fn digest(v:Vec<u8>)->Result<[u8;32],Status>{let h:[u8;32]=v.try_into().map_err(|_|invalid("exact source intent SHA"))?;if h==[0;32]{return Err(invalid("zero source intent SHA"))}Ok(h)}
fn decode(w:wire::SourceAuthorityMutationRequest)->Result<SourceAuthorityOriginal,Status>{
 use wire::source_authority_mutation_request::Action;
 let route=route(required(w.route,"original source route")?)?;
 let(tag,body)=match required(w.action,"exact original source action")?{
 Action::Accept(v)=>(22,v.canonical_original_body),Action::Revoke(v)=>(23,v.canonical_original_body),Action::Subject(v)=>(24,v.canonical_original_body),Action::Session(v)=>(25,v.canonical_original_body),Action::FreezeQuery(v)=>(26,v.canonical_original_body),Action::Catalog(v)=>(27,v.canonical_original_body),Action::Prepare(v)=>(28,v.canonical_original_body),Action::Stage(v)=>(29,v.canonical_original_body),Action::Task(v)=>(30,v.canonical_original_body),Action::Qualify(v)=>(31,v.canonical_original_body)};
 let intent=SourceIntent::decode_body(tag,&body).map_err(|_|invalid("invalid canonical original source action body"))?;
 if matches!(&intent,SourceIntent::QualifyCatalogConfig(_)){return Err(invalid("pending qualifier requires dedicated source bootstrap action"))}
 let operation_id=w.operation_id;if meta_protocol::state_model::receipt_key(1,&route.scope_id,&operation_id).is_err(){return Err(invalid("invalid original source operation identity"))}
 Ok(SourceAuthorityOriginal{route,operation_id,absolute_deadline:time(required(w.absolute_deadline,"original source deadline")?)?,intent_sha256:digest(w.intent_sha256)?,intent})
}
fn receipt(r:SourceAuthorityReceipt)->Result<wire::SourceAuthorityMutationReceipt,ReadFailure>{
 use wire::source_authority_mutation_receipt::Outcome as O;
 let outcome=match r.outcome{
 SourceOutcome::Accepted{native_root_sha256,version,head_revision,manifest_sha256}=>O::Accepted(wire::SourceAcceptedOutcome{native_root_sha256:native_root_sha256.to_vec(),version:Some(version),head_revision:Some(head_revision),manifest_sha256:manifest_sha256.to_vec()}),
 SourceOutcome::RevokedInsert{removed_count,authorization_revision,recorded_at}=>O::RevokedInsert(wire::SourceRevokedInsertOutcome{removed_count:Some(removed_count),authorization_revision:Some(authorization_revision),recorded_at:Some(wire_time(recorded_at))}),
 SourceOutcome::SubjectAttested{attestation_sha256}=>O::SubjectAttested(wire::SourceSubjectAttestedOutcome{attestation_sha256:attestation_sha256.to_vec()}),
 SourceOutcome::SqlSession{session_id,revision,expires_at,properties,closed}=>{
  use wire::source_sql_property::Value;
  let properties=properties.0.into_iter().map(|p|wire::SourceSqlProperty{value:Some(match p{SqlProperty::Catalog(v)=>Value::Catalog(v),SqlProperty::Schema(v)=>Value::Schema(v),SqlProperty::Timezone(v)=>Value::Timezone(v),SqlProperty::Locale(v)=>Value::Locale(v)})}).collect();
  O::SqlSession(wire::SourceSqlSessionOutcome{session_id:session_id.to_vec(),revision:Some(revision),expires_at:Some(wire_time(expires_at)),properties,closed:Some(closed)})
 },
 SourceOutcome::QueryFrozen{admission_sha256}=>O::QueryFrozen(wire::SourceQueryFrozenOutcome{admission_sha256:admission_sha256.to_vec()}),
 SourceOutcome::CatalogChanged{descriptor_sha256,revision}=>O::CatalogChanged(wire::SourceCatalogChangedOutcome{descriptor_sha256:descriptor_sha256.map(|v|v.to_vec()),revision:Some(revision)}),
 SourceOutcome::SourceAllocated{allocation_sha256}=>O::Allocated(wire::SourceAllocatedOutcome{allocation_sha256:allocation_sha256.to_vec()}),
 SourceOutcome::SourcePrepared{allocation_sha256,stage_sha256,candidate_sha256}=>O::Prepared(wire::SourcePreparedOutcome{allocation_sha256:allocation_sha256.to_vec(),stage_sha256:stage_sha256.to_vec(),candidate_sha256:candidate_sha256.to_vec()}),
 SourceOutcome::StageProgress{action,phase,ordinal,state_sha256}=>O::StageProgress(wire::SourceStageProgressOutcome{action:Some(action.into()),phase:Some(phase.into()),ordinal:ordinal.map(u32::from),state_sha256:state_sha256.to_vec()}),
 SourceOutcome::TaskProgress{action,state_sha256}=>O::TaskProgress(wire::SourceTaskProgressOutcome{action:Some(action.into()),state_sha256:state_sha256.to_vec()}),
 SourceOutcome::Qualified{stable_scope_sha256,native_acceptance_sha256,frame_authority_sha256}=>O::Qualified(wire::SourceQualifiedOutcome{stable_scope_sha256:stable_scope_sha256.to_vec(),native_acceptance_sha256:native_acceptance_sha256.to_vec(),frame_authority_sha256:frame_authority_sha256.to_vec()}),
 SourceOutcome::CatalogConfigProgress{action,phase,transfer_sha256}=>O::CatalogConfigProgress(wire::SourceCatalogConfigProgressOutcome{action:Some(action.into()),phase:Some(phase.into()),transfer_sha256:transfer_sha256.to_vec()}),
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
 pub fn into_server(self)->wire::source_authority_service_server::SourceAuthorityServiceServer<Self>{wire::source_authority_service_server::SourceAuthorityServiceServer::new(self).max_decoding_message_size(MAX_SOURCE_COMMAND_BYTES+4096).max_encoding_message_size(16384)}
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
}
