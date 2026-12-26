//! Original authenticated QueryJournal service. The process-local HMAC claim
//! only carries provenance to a separately selected current dedicated actor.
use std::sync::Arc;
use meta_protocol::{rpc as wire,command_model::{InstantValue,MetaScopeRoute,TypedResponse},
 query_journal_command::{QueryJournalCommand,QueryJournalIntent,QueryJournalReceipt,QueryJournalOutcome,JournalEventSelector},
 query_journal_provider::QueryJournalProviderPolicy,source_transport_model::SourceTransportActor,storage_model::PersistedLogId,
 source_sql_session_model::SqlOwner};
use meta_raft::state_machine::query_journal_read::{QueryJournalAcceptanceReadIntent,QueryJournalAcceptedFrameIdentity,QueryJournalTransferReadIntent,JournalTransferReadPurpose};
use meta_raft::{node::RunningGroup,state_machine::{check_publication,ReadFailure,TrustedReadClock,
 query_journal_read::{JournalAcceptanceRead,JournalClaimIdentity,JournalReadCut,SelectedJournalClaim,QueryJournalOriginal},read_deadline::{DeadlineFailure,ReadDeadline}}};
use prost::Message;
use tonic::{Request,Response,Status};
use tokio::sync::Semaphore;
use super::{codec::{wire_log,invalid,required,route,time,wire_time,wire_route},transport::tls::certificate,transport::cursor::ReadCursorSeal};
const DOMAIN:&[u8]=b"PANGROVA-META-QUERY-JOURNAL-ACCEPTED-FRAME-READ-V17\0";
fn failure(f:ReadFailure)->wire::SourceAuthorityUnavailable{wire::SourceAuthorityUnavailable{reason:match f{ReadFailure::NoQuorum=>7,ReadFailure::StaleRoute=>1,ReadFailure::PermissionDenied=>2,ReadFailure::DeadlineExceeded=>8,ReadFailure::Unavailable=>10}}}
fn hash(v:Vec<u8>)->Result<[u8;32],Status>{let h:[u8;32]=v.try_into().map_err(|_|invalid("exact journal SHA"))?;if h==[0;32]{return Err(invalid("zero journal SHA"))}Ok(h)}
fn event(v:Vec<u8>)->Result<[u8;16],Status>{let id:[u8;16]=v.try_into().map_err(|_|invalid("exact journal event id"))?;if id==[0;16]{return Err(invalid("zero journal event id"))}Ok(id)}
fn log(v:wire::RaftLogId)->Result<PersistedLogId,Status>{let id=crate::codec::log(v)?;if id.index==0{return Err(invalid("zero journal index"))}Ok(id)}
fn wire_actor(route:MetaScopeRoute,actor:SourceTransportActor,role:i32,applied:PersistedLogId,observed:InstantValue,expires:InstantValue)->wire::CurrentSourceActorObservation{
 wire::CurrentSourceActorObservation{route:Some(wire_route(route)),root_route:Some(wire_route(actor.root_route)),registry_route:Some(wire_route(actor.registry_route)),applied:Some(wire_log(applied)),observed_at:Some(wire_time(observed)),expires_at:Some(wire_time(expires)),role,certificate_sha256:actor.certificate_sha256.to_vec(),enrollment_revision:Some(actor.enrollment_revision),enrollment_sha256:actor.enrollment_sha256.to_vec(),permanent_process_sha256:actor.permanent_process_sha256.to_vec()}
}
fn claim_actor(value:wire::CurrentSourceActorObservation,expected_route:&MetaScopeRoute,role:i32,applied:PersistedLogId,observed:InstantValue,expires:InstantValue)->Result<SourceTransportActor,Status>{
 if value.role!=role||route(required(value.route,"claim actor target")?)?!=*expected_route||log(required(value.applied,"claim actor cut")?)?!=applied
  ||time(required(value.observed_at,"claim actor observation")?)?!=observed||time(required(value.expires_at,"claim actor expiry")?)?!=expires{return Err(invalid("journal actor cut mismatch"))}
 Ok(SourceTransportActor{certificate_sha256:hash(value.certificate_sha256)?,enrollment_revision:required(value.enrollment_revision,"claim actor revision")?,
  enrollment_sha256:hash(value.enrollment_sha256)?,permanent_process_sha256:hash(value.permanent_process_sha256)?,
  root_route:route(required(value.root_route,"claim actor root")?)?,registry_route:route(required(value.registry_route,"claim actor registry")?)?})
}
fn policy(v:QueryJournalProviderPolicy,sha:[u8;32],acceptance:[u8;32])->wire::QueryJournalProviderPolicyObservation{wire::QueryJournalProviderPolicyObservation{provider:v.provider as i32,provider_scope_sha256:v.scope_sha256.to_vec(),exact_key_prefix:v.key_prefix,signer_sha256:v.signer_sha256.to_vec(),maximum_event_bytes:Some(v.maximum_event_bytes),provider_policy_sha256:sha.to_vec(),provider_acceptance_sha256:acceptance.to_vec()}}
fn original_request(w:wire::QueryJournalMutationRequest)->Result<QueryJournalOriginal,Status>{
 use wire::query_journal_mutation_request::Action;
 let route=route(required(w.route,"exact execution owner route")?)?;
 let(tag,body)=match required(w.action,"exact original journal action")?{
  Action::QualifyProvider(v)=>(1,v.canonical_original_body),Action::Reserve(v)=>(2,v.canonical_original_body),Action::Start(v)=>(3,v.canonical_original_body),
  Action::Ack(v)=>(4,v.canonical_original_body),Action::Verify(v)=>(5,v.canonical_original_body),Action::Commit(v)=>(6,v.canonical_original_body),
  Action::ReserveTerminal(v)=>(7,v.canonical_original_body),Action::StartTerminal(v)=>(8,v.canonical_original_body),Action::AckTerminal(v)=>(9,v.canonical_original_body),
  Action::VerifyTerminal(v)=>(10,v.canonical_original_body),Action::CommitTerminal(v)=>(11,v.canonical_original_body)};
 let intent=QueryJournalIntent::decode_body(&body).map_err(|_|invalid("canonical journal intent"))?;
 let absolute_deadline=time(required(w.absolute_deadline,"original journal deadline")?)?;
 let intent_sha256=hash(w.intent_sha256)?;
 if intent.tag()!=tag||intent.operation_id().ok().as_ref()!=Some(&w.operation_id)||QueryJournalCommand::intent_digest(&intent,absolute_deadline).ok()!=Some(intent_sha256){return Err(invalid("original journal digest/action mismatch"))}
 Ok(QueryJournalOriginal{route,intent,operation_id:w.operation_id,intent_sha256,absolute_deadline})
}
fn receipt(r:QueryJournalReceipt)->wire::QueryJournalMutationReceipt{
 use wire::query_journal_mutation_receipt::Outcome;
 let outcome=match r.outcome{QueryJournalOutcome::Qualified{policy_sha256,acceptance_sha256}=>Outcome::Qualified(wire::QueryJournalQualifiedOutcome{scope_policy_sha256:policy_sha256.to_vec(),provider_acceptance_sha256:acceptance_sha256.to_vec()}),
 QueryJournalOutcome::Progress{action,query_id,event_id,primary_sha256}=>Outcome::Progress(wire::QueryJournalProgressOutcome{action:action.into(),query_id,event_id:event_id.to_vec(),primary_sha256:primary_sha256.to_vec()})};
 wire::QueryJournalMutationReceipt{operation_id:r.operation_id,intent_sha256:r.intent_sha256.to_vec(),original_deadline:Some(wire_time(r.absolute_deadline)),applied_revision:Some(r.applied_revision),outcome:Some(outcome)}
}
fn frames(v:&SelectedJournalClaim)->Result<(wire::QueryJournalAcceptedEvent,Option<wire::QueryJournalTerminalEvent>),ReadFailure>{
 let a=&v.accepted.acceptance;let accepted=wire::QueryJournalAcceptedEvent{event_id:a.accepted.event_id.to_vec(),timestamp_ms:Some(a.accepted.timestamp_ms),canonical_immutable_ref:v.accepted_frame.canonical_reference.clone(),original_event_acceptance_sha256:a.accepted.acceptance_sha256.to_vec()};
 let terminal=match (&a.terminal,&v.terminal_frame){(Some(t),Some(v))=>Some(wire::QueryJournalTerminalEvent{state:t.state as i32,event_id:t.event_id.to_vec(),timestamp_ms:Some(t.timestamp_ms),canonical_immutable_ref:v.canonical_reference.clone()}),(None,None)=>None,_=>return Err(ReadFailure::Unavailable)};
 Ok((accepted,terminal))
}
fn make_claim(intent:&QueryJournalAcceptanceReadIntent,cut:&JournalReadCut<SelectedJournalClaim>)->wire::QueryJournalAcceptedFrameClaim{
 let v=&cut.value;let identity=&v.accepted_frame.identity;
 wire::QueryJournalAcceptedFrameClaim{source_route:Some(wire_route(intent.source_route.clone())),execution_route:Some(wire_route(intent.execution_route.clone())),applied:Some(wire_log(cut.applied)),observed_at:Some(wire_time(cut.observed)),expires_at:Some(wire_time(cut.expires)),
 tenant:intent.owner.tenant.clone(),principal:intent.owner.principal.clone(),query_id:identity.query_id.clone(),original_idempotency_key_sha256:intent.original_idempotency_key_sha256.to_vec(),original_scoped_request_sha256:intent.original_scoped_request_sha256.to_vec(),primary_revision:Some(identity.primary_revision),
 original_issuer:Some(wire_actor(intent.source_route.clone(),v.issuer.clone(),4,cut.applied,cut.observed,cut.expires)),intended_provider:Some(wire_actor(intent.execution_route.clone(),v.provider_actor.clone(),8,cut.applied,cut.observed,cut.expires)),
 canonical_accepted_body_sha256:identity.acceptance_sha256.to_vec(),accepted_ref_sha256:identity.reference_sha256.to_vec(),terminal_ref_sha256:v.terminal_frame.as_ref().map(|f|f.identity.reference_sha256.to_vec()),original_replay_valid_through:v.accepted.original_replay_valid_through.map(wire_time),sealed_token:Vec::new()}
}
fn decode_claim(w:wire::QueryJournalAcceptedFrameClaim)->Result<JournalClaimIdentity,Status>{
 let source_route=route(required(w.source_route,"claim source route")?)?;let execution_route=route(required(w.execution_route,"claim execution route")?)?;
 let original_applied=log(required(w.applied,"claim cut")?)?;let original_observed=time(required(w.observed_at,"claim observed")?)?;let expires=time(required(w.expires_at,"claim expires")?)?;
 let issuer=claim_actor(required(w.original_issuer,"claim issuer")?,&source_route,4,original_applied,original_observed,expires)?;
 let provider=claim_actor(required(w.intended_provider,"claim provider")?,&execution_route,8,original_applied,original_observed,expires)?;
 let primary_revision=required(w.primary_revision,"claim primary revision")?;if primary_revision==0||primary_revision>original_applied.index||original_observed>=expires{return Err(invalid("claim invalid original cut"))}
 let acceptance_sha256=hash(w.canonical_accepted_body_sha256)?;
 let accepted_frame=QueryJournalAcceptedFrameIdentity{query_id:w.query_id,primary_revision,acceptance_sha256,reference_sha256:hash(w.accepted_ref_sha256)?,terminal:false};
 let terminal_frame=match w.terminal_ref_sha256{Some(v)=>Some(QueryJournalAcceptedFrameIdentity{reference_sha256:hash(v)?,terminal:true,..accepted_frame.clone()}),None=>None};
 let original_replay_valid_through=w.original_replay_valid_through.map(time).transpose()?;
 if terminal_frame.is_some()!=original_replay_valid_through.is_some(){return Err(invalid("claim terminal retention shape"))}
 Ok(JournalClaimIdentity{intent:QueryJournalAcceptanceReadIntent{source_route,execution_route,owner:SqlOwner{tenant:w.tenant,principal:w.principal},original_idempotency_key_sha256:hash(w.original_idempotency_key_sha256)?,original_scoped_request_sha256:hash(w.original_scoped_request_sha256)?},issuer,provider,original_applied,original_observed,expires,accepted_frame,terminal_frame,original_replay_valid_through})
}
/// Untrusted claim bytes are checked against the TLS peer at admission,
/// after the current ReadIndex and again once both frames are encoded.
struct FrameProof<'a> {
    seal: &'a ReadCursorSeal,
    certificate: [u8; 32],
    canonical: &'a [u8],
    token: &'a [u8],
}

impl FrameProof<'_> {
    fn require(&self, now: InstantValue) -> Result<(), ReadFailure> {
        if !self.seal.verify_bytes(DOMAIN, self.canonical, &self.certificate, self.token, now) {
            return Err(ReadFailure::PermissionDenied);
        }
        now.validate_micros().map_err(|_| ReadFailure::Unavailable)
    }

    fn start(
        &self,
        clock: &dyn TrustedReadClock,
        intended_provider: [u8; 32],
        absolute: InstantValue,
        expires: InstantValue,
    ) -> Result<ReadDeadline, ReadFailure> {
        let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
        // Use one wall sample. A second, later start would make shortening
        // with the original seal sample look like a clock rollback.
        let deadline = ReadDeadline::start(now, absolute);
        if self.certificate != intended_provider {
            return Err(ReadFailure::PermissionDenied);
        }
        self.require(now)?;
        deadline.and_then(|d| d.shorten_to(now, expires)).map_err(deadline_failure)
    }

    fn check(
        &self,
        clock: &dyn TrustedReadClock,
        deadline: ReadDeadline,
        observed: InstantValue,
        expires: InstantValue,
    ) -> Result<InstantValue, ReadFailure> {
        let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
        self.require(now)?;
        deadline.check(now, Some(observed)).map_err(deadline_failure)?;
        if now >= expires {
            return Err(ReadFailure::PermissionDenied);
        }
        Ok(now)
    }
}

fn deadline_failure(failure: DeadlineFailure) -> ReadFailure {
    match failure {
        DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
        DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
    }
}

pub struct QueryJournalService{root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,seal:Arc<ReadCursorSeal>,admission:Arc<Semaphore>}
impl QueryJournalService{
 pub fn new(root:Arc<RunningGroup>,clock:Arc<dyn TrustedReadClock>,seal:Arc<ReadCursorSeal>,admission:Arc<Semaphore>)->Self{Self{root,clock,seal,admission}}
 fn now(&self)->Result<InstantValue,ReadFailure>{self.clock.now().map_err(|_|ReadFailure::Unavailable)}
 pub fn into_server(self)->QueryJournalTransport<Self>{QueryJournalTransport::new(self)}
}
#[tonic::async_trait]
impl wire::query_journal_service_server::QueryJournalService for QueryJournalService{
 async fn mutate_query_journal(&self,request:Request<wire::QueryJournalMutationRequest>)->Result<Response<wire::QueryJournalMutationResponse>,Status>{
  use wire::query_journal_mutation_response::Result as R;let cert=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("journal admission"))?;
  let original=original_request(request.into_inner())?;
  let result=async{let deadline=ReadDeadline::for_request(self.clock.as_ref(), original.absolute_deadline)?;match self.root.mutate_query_journal(original,cert,deadline,self.clock.clone()).await?{
   TypedResponse::QueryJournal(r)=>Ok(R::Receipt(receipt(r))),TypedResponse::QueryJournalEntered{receipt:r}=>Ok(R::Entered(wire::QueryJournalEntered{receipt:Some(receipt(r))})),_=>Err(ReadFailure::Unavailable)
  }}.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::QueryJournalMutationResponse{result:Some(result)}))
 }
 async fn resolve_query_journal(&self,request:Request<wire::ResolveQueryJournalRequest>)->Result<Response<wire::ResolveQueryJournalResponse>,Status>{
  use wire::resolve_query_journal_response::Result as R;let cert=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("journal admission"))?;
  let w=request.into_inner();let original=original_request(required(w.original,"exact original journal action")?)?;
  let absolute=time(required(w.status_deadline,"exact independent resolution deadline")?)?;
  let result=async{let deadline=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let r=self.root.resolve_query_journal(original,cert,deadline,self.clock.clone()).await?;Ok(R::Receipt(receipt(r)))}.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ResolveQueryJournalResponse{result:Some(result)}))
 }
 async fn read_query_journal_acceptance(&self,request:Request<wire::ReadQueryJournalAcceptanceRequest>)->Result<Response<wire::ReadQueryJournalAcceptanceResponse>,Status>{
  use wire::read_query_journal_acceptance_response::Result as R;let cert=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("journal admission"))?;
  let w=request.into_inner();let absolute=time(required(w.absolute_deadline,"original retained read deadline")?)?;let provider=hash(w.expected_journal_provider_certificate_sha256)?;
  let intent=QueryJournalAcceptanceReadIntent{source_route:route(required(w.source_route,"source route")?)?,execution_route:route(required(w.execution_route,"execution route")?)?,owner:SqlOwner{tenant:w.tenant,principal:w.principal},original_idempotency_key_sha256:hash(w.original_idempotency_key_sha256)?,original_scoped_request_sha256:hash(w.original_scoped_request_sha256)?};
  let result=async{let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let cut=match self.root.read_query_journal_acceptance(intent.clone(),cert,provider,d,self.clock.clone()).await?{JournalAcceptanceRead::Selected(v)=>v,JournalAcceptanceRead::PendingHeld=>return Ok(R::Condition(1)),JournalAcceptanceRead::Conflict=>return Ok(R::Condition(2)),JournalAcceptanceRead::ReceiptExpired=>return Ok(R::Condition(3)),JournalAcceptanceRead::Absent=>return Ok(R::Condition(4))};
   let mut claim=make_claim(&intent,&cut);let now=self.now()?;let sealed_deadline=d.shorten_to(now,cut.expires).map_err(|_|ReadFailure::DeadlineExceeded)?;
   claim.sealed_token=self.seal.issue_bytes(DOMAIN,&claim.encode_to_vec(),&provider,cut.observed,cut.expires,now,sealed_deadline).map_err(|_|ReadFailure::Unavailable)?;
   let(a,t)=frames(&cut.value)?;let v=&cut.value.accepted;let original=&v.acceptance;
   let result=R::Observation(wire::QueryJournalAcceptanceObservation{source_route:Some(wire_route(intent.source_route)),execution_route:Some(wire_route(intent.execution_route)),applied:Some(wire_log(cut.applied)),observed_at:Some(wire_time(cut.observed)),observation_expires_at:Some(wire_time(cut.expires)),primary_revision:Some(v.primary_revision),tenant:original.subject.tenant.clone(),principal:original.subject.principal.clone(),query_id:original.original_owner.execution_id.clone(),original_idempotency_key_sha256:original.idempotency_key_sha256.to_vec(),original_scoped_request_sha256:original.request_fingerprint.to_vec(),maximum_event_bytes:Some(v.maximum_event_bytes),original_retention_ms:Some(original.retention_ms),explicit_key:Some(original.explicit_key),canonical_original_accepted_body:cut.value.canonical_body,accepted:Some(a),terminal:t,original_replay_valid_through:v.original_replay_valid_through.map(wire_time),frame_claim:Some(claim)});
   check_publication(sealed_deadline, self.clock.as_ref(), now, cut.expires)?;
   Ok(result)
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadQueryJournalAcceptanceResponse{result:Some(result)}))
 }
 async fn read_query_journal_accepted_frame(&self,request:Request<wire::ReadQueryJournalAcceptedFrameRequest>)->Result<Response<wire::ReadQueryJournalAcceptedFrameResponse>,Status>{
  use wire::read_query_journal_accepted_frame_response::Result as R;let cert=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("journal admission"))?;
  let w=request.into_inner();let absolute=time(required(w.absolute_deadline,"frame read deadline")?)?;let mut claim=required(w.original_claim,"exact original claim")?;let token=std::mem::take(&mut claim.sealed_token);let canonical=claim.encode_to_vec();let identity=decode_claim(claim)?;
  let result=async{
   let proof = FrameProof { seal: &self.seal, certificate: cert, canonical: &canonical, token: &token };
   let d = proof.start(self.clock.as_ref(), identity.provider.certificate_sha256, absolute, identity.expires)?;
   let source=identity.intent.source_route.clone();let exec=identity.intent.execution_route.clone();
   let cut=self.root.redeem_query_journal_claim(identity,cert,d,self.clock.clone()).await?;
   let verified = proof.check(self.clock.as_ref(), d, cut.observed, cut.expires)?;
   let(a,t)=frames(&cut.value)?;
   let result=R::Observation(wire::QueryJournalAcceptedFrameObservation{source_route:Some(wire_route(source)),execution_route:Some(wire_route(exec)),applied:Some(wire_log(cut.applied)),observed_at:Some(wire_time(cut.observed)),observation_expires_at:Some(wire_time(cut.expires)),primary_revision:Some(cut.value.accepted.primary_revision),accepted:Some(a),terminal:t,provider_policy:Some(policy(cut.value.policy,cut.value.policy_sha256,cut.value.provider_acceptance_sha256)),canonical_original_accepted_body:cut.value.canonical_body,original_replay_valid_through:cut.value.accepted.original_replay_valid_through.map(wire_time)});
   proof.check(self.clock.as_ref(), d, verified, cut.expires)?;
   Ok(result)
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadQueryJournalAcceptedFrameResponse{result:Some(result)}))
 }
 async fn read_query_journal_transfer(&self,request:Request<wire::ReadQueryJournalTransferRequest>)->Result<Response<wire::ReadQueryJournalTransferResponse>,Status>{
  use wire::read_query_journal_transfer_response::Result as R;let cert=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("journal admission"))?;
  let w=request.into_inner();let absolute=time(required(w.absolute_deadline,"journal transfer deadline")?)?;
  let purpose=match w.purpose{1=>JournalTransferReadPurpose::LiveOriginalOwner,2=>JournalTransferReadPurpose::OriginalStartedCustody,_=>return Err(invalid("exact journal transfer purpose"))};
  let intent=QueryJournalTransferReadIntent{route:route(required(w.execution_route,"execution route")?)?,selector:JournalEventSelector{query_id:w.query_id,event_id:event(w.event_id)?,draft_sha256:hash(w.original_draft_sha256)?},terminal:required(w.terminal,"exact original terminal selection")?,purpose};let route=intent.route.clone();let query=intent.selector.query_id.clone();let terminal=intent.terminal;
  let result=async{let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let cut=self.root.read_query_journal_transfer(intent,cert,d,self.clock.clone()).await?;let v=cut.value;let t=v.transfer;let max=v.policy.maximum_event_bytes;
   let target=t.target_bytes(max).map_err(|_|ReadFailure::Unavailable)?;let ack=t.acknowledged_ref_bytes(max).map_err(|_|ReadFailure::Unavailable)?;let start=t.start_sha256().map(|h|h.to_vec());
   Ok(R::Observation(wire::QueryJournalTransferObservation{execution_route:Some(wire_route(route)),applied:Some(wire_log(cut.applied)),observed_at:Some(wire_time(cut.observed)),observation_expires_at:Some(wire_time(cut.expires)),primary_revision:Some(v.primary_revision),purpose:w.purpose,phase:t.phase.number().into(),query_id:query,event_id:t.event_id.to_vec(),original_draft_sha256:t.draft_sha256.to_vec(),terminal:Some(terminal),canonical_original_reserve_body:t.canonical_original_reserve_body,canonical_immutable_target:target,original_start_sha256:start,original_start_certificate_sha256:t.starter.as_ref().map(|a|a.certificate_sha256.to_vec()),original_start_enrollment_revision:t.starter.as_ref().map(|a|a.enrollment_revision),canonical_acknowledged_ref:ack,original_event_acceptance_sha256:t.original_event_acceptance_sha256.to_vec(),provider_policy:Some(policy(v.policy,v.policy_sha256,v.acceptance_sha256)),original_live_valid_through:v.valid_through.map(wire_time),original_start_deadline:t.started_deadline.map(wire_time)}))
  }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadQueryJournalTransferResponse{result:Some(result)}))
 }
 async fn read_current_journal_provider_actor(&self,request:Request<wire::ReadCurrentJournalProviderActorRequest>)->Result<Response<wire::ReadCurrentSourceActorResponse>,Status>{
  use wire::read_current_source_actor_response::Result as R;let cert=certificate(&request)?;
  let _permit=self.admission.try_acquire().map_err(|_|Status::resource_exhausted("journal admission"))?;
  let w=request.into_inner();let route=route(required(w.execution_route,"execution route")?)?;let absolute=time(required(w.absolute_deadline,"journal actor read deadline")?)?;
  let result=async{let d=ReadDeadline::for_request(self.clock.as_ref(), absolute)?;let v=self.root.read_current_query_journal_provider_actor(route,cert,d,self.clock.clone()).await?;Ok(R::Observation(wire_actor(v.route,v.actor,8,v.applied,v.observed,v.expires_at)))}.await.unwrap_or_else(|e|R::Unavailable(failure(e)));Ok(Response::new(wire::ReadCurrentSourceActorResponse{result:Some(result)}))
 }
}


// Only original mutation/status canonical bodies may take the larger command
// decoder. Actual selected read requests are independently bounded before
// prost allocation and handler entry; one shared service/admission/crypto.
use std::{convert::Infallible,task::{Context,Poll}};
use tonic::{body::Body as TonicBody,codegen::{Body,BoxFuture,Service,StdError,http},server::NamedService};
use wire::query_journal_service_server::{QueryJournalService as JournalRpc,QueryJournalServiceServer};
const MUTATE_PATH:&str="/pangrova.protocol.meta.v1.QueryJournalService/MutateQueryJournal";
const RESOLVE_PATH:&str="/pangrova.protocol.meta.v1.QueryJournalService/ResolveQueryJournal";
const FRAME_PATH:&str="/pangrova.protocol.meta.v1.QueryJournalService/ReadQueryJournalAcceptedFrame";
const COMMAND_BYTES:usize=meta_protocol::query_journal_command::MAX_JOURNAL_COMMAND_BYTES+4096;
const ORDINARY_BYTES:usize=16*1024;
const FRAME_BYTES:usize=ORDINARY_BYTES+1024; // bounded sealed canonical body plus wrapper/token
pub struct QueryJournalTransport<T:JournalRpc>{
 ordinary:QueryJournalServiceServer<T>,frame:QueryJournalServiceServer<T>,command:QueryJournalServiceServer<T>,
}
impl<T:JournalRpc> Clone for QueryJournalTransport<T>{fn clone(&self)->Self{Self{ordinary:self.ordinary.clone(),frame:self.frame.clone(),command:self.command.clone()}}}
impl<T:JournalRpc> QueryJournalTransport<T>{
 pub fn new(service:T)->Self{let inner=Arc::new(service);Self{
 ordinary:QueryJournalServiceServer::from_arc(inner.clone()).max_decoding_message_size(ORDINARY_BYTES).max_encoding_message_size(COMMAND_BYTES),
 frame:QueryJournalServiceServer::from_arc(inner.clone()).max_decoding_message_size(FRAME_BYTES).max_encoding_message_size(COMMAND_BYTES),
 command:QueryJournalServiceServer::from_arc(inner).max_decoding_message_size(COMMAND_BYTES).max_encoding_message_size(ORDINARY_BYTES),
 }}
}
impl<T:JournalRpc> NamedService for QueryJournalTransport<T>{const NAME:&'static str=<QueryJournalServiceServer<T> as NamedService>::NAME;}
impl<T:JournalRpc,B> Service<http::Request<B>> for QueryJournalTransport<T> where B:Body+Send+'static,B::Error:Into<StdError>+Send+'static{
 type Response=http::Response<TonicBody>;type Error=Infallible;type Future=BoxFuture<Self::Response,Self::Error>;
 fn poll_ready(&mut self,_:&mut Context<'_>)->Poll<Result<(),Self::Error>>{Poll::Ready(Ok(()))}
 fn call(&mut self,req:http::Request<B>)->Self::Future{match req.uri().path(){MUTATE_PATH|RESOLVE_PATH=>self.command.call(req),FRAME_PATH=>self.frame.call(req),_=>self.ordinary.call(req)}}
}

#[cfg(test)]mod tests{
 use super::*;use std::sync::atomic::{AtomicUsize,Ordering};use tokio::{net::TcpListener,sync::oneshot};
 struct Probe{entered:Arc<AtomicUsize>}
 #[tonic::async_trait]impl JournalRpc for Probe{
  async fn mutate_query_journal(&self,_:Request<wire::QueryJournalMutationRequest>)->Result<Response<wire::QueryJournalMutationResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::QueryJournalMutationResponse{result:None}))}
  async fn resolve_query_journal(&self,_:Request<wire::ResolveQueryJournalRequest>)->Result<Response<wire::ResolveQueryJournalResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn read_query_journal_acceptance(&self,_:Request<wire::ReadQueryJournalAcceptanceRequest>)->Result<Response<wire::ReadQueryJournalAcceptanceResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn read_query_journal_transfer(&self,_:Request<wire::ReadQueryJournalTransferRequest>)->Result<Response<wire::ReadQueryJournalTransferResponse>,Status>{Err(Status::unimplemented("transport probe only"))}
  async fn read_query_journal_accepted_frame(&self,_:Request<wire::ReadQueryJournalAcceptedFrameRequest>)->Result<Response<wire::ReadQueryJournalAcceptedFrameResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::ReadQueryJournalAcceptedFrameResponse{result:None}))}
  async fn read_current_journal_provider_actor(&self,_:Request<wire::ReadCurrentJournalProviderActorRequest>)->Result<Response<wire::ReadCurrentSourceActorResponse>,Status>{self.entered.fetch_add(1,Ordering::SeqCst);Ok(Response::new(wire::ReadCurrentSourceActorResponse{result:None}))}
 }
 #[tokio::test]async fn journal_exact_method_limits_precede_generated_handler(){
  let entered=Arc::new(AtomicUsize::new(0));let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();let(stop,stopped)=oneshot::channel();
  let task=tokio::spawn(tonic::transport::Server::builder().add_service(QueryJournalTransport::new(Probe{entered:entered.clone()})).serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener),async{let _=stopped.await;}));
  let mut client=wire::query_journal_service_client::QueryJournalServiceClient::connect(format!("http://{address}")).await.unwrap().max_encoding_message_size(COMMAND_BYTES+4096);
  let denied=|status:Status|assert!(matches!(status.code(),tonic::Code::OutOfRange|tonic::Code::ResourceExhausted));
  let oversized=wire::ReadCurrentJournalProviderActorRequest{execution_route:Some(wire::ReadRoute{scope_id:vec![1;ORDINARY_BYTES+1],..Default::default()}),..Default::default()};
  denied(client.read_current_journal_provider_actor(oversized).await.unwrap_err());assert_eq!(entered.load(Ordering::SeqCst),0);
  client.read_current_journal_provider_actor(wire::ReadCurrentJournalProviderActorRequest::default()).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),1);
  let oversized=wire::ReadQueryJournalAcceptedFrameRequest{original_claim:Some(wire::QueryJournalAcceptedFrameClaim{sealed_token:vec![1;FRAME_BYTES+1],..Default::default()}),..Default::default()};
  denied(client.read_query_journal_accepted_frame(oversized).await.unwrap_err());assert_eq!(entered.load(Ordering::SeqCst),1);
  client.read_query_journal_accepted_frame(wire::ReadQueryJournalAcceptedFrameRequest::default()).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),2);
  let oversized=wire::QueryJournalMutationRequest{operation_id:vec![1;COMMAND_BYTES+1],..Default::default()};
  denied(client.mutate_query_journal(oversized).await.unwrap_err());assert_eq!(entered.load(Ordering::SeqCst),2);
  client.mutate_query_journal(wire::QueryJournalMutationRequest{operation_id:vec![1;ORDINARY_BYTES+1],..Default::default()}).await.unwrap();assert_eq!(entered.load(Ordering::SeqCst),3);
  drop(client);let _=stop.send(());task.await.unwrap().unwrap();
 }
 #[test]fn journal_claim_seal_cannot_transfer_provider_domain_cut_or_process(){
  let provider=Arc::new(rustls::crypto::aws_lc_rs::default_provider());let seal=ReadCursorSeal::new(provider.clone()).unwrap();
  let now=InstantValue{epoch_second:100,nano:0};let expiry=InstantValue{epoch_second:102,nano:0};let deadline=ReadDeadline::start(now,expiry).unwrap();
  let caller=[3;32];let original=b"exact authenticated issuer, root, execution, tenant, request, ref and selected cut";
  let token=seal.issue_bytes(DOMAIN,original,&caller,now,expiry,now,deadline).unwrap();
  assert!(seal.verify_bytes(DOMAIN,original,&caller,&token,now));
  assert!(!seal.verify_bytes(DOMAIN,original,&[4;32],&token,now));
  assert!(!seal.verify_bytes(b"other owner",original,&caller,&token,now));
  assert!(!seal.verify_bytes(DOMAIN,b"other original cut",&caller,&token,now));
  assert!(!seal.verify_bytes(DOMAIN,original,&caller,&token,expiry));
  assert!(!ReadCursorSeal::new(provider).unwrap().verify_bytes(DOMAIN,original,&caller,&token,now));
 }
 #[test]
 fn journal_redemption_uses_one_start_and_preserves_both_deadlines() {
     use std::sync::atomic::{AtomicU32, Ordering};
     struct Clock(AtomicU32);
     impl TrustedReadClock for Clock {
         fn now(&self) -> std::io::Result<InstantValue> {
             Ok(at(self.0.fetch_add(1, Ordering::Relaxed)))
         }
     }
     fn at(micros: u32) -> InstantValue {
         InstantValue { epoch_second: 100, nano: micros * 1_000 }
     }
     let clock = Clock(AtomicU32::new(1));
     let start = at(0);
     let expiry = InstantValue { epoch_second: 102, nano: 0 };
     let requested = InstantValue { epoch_second: 104, nano: 0 };
     let seal = ReadCursorSeal::new(Arc::new(rustls::crypto::aws_lc_rs::default_provider())).unwrap();
     let certificate = [3; 32];
     let canonical = b"original retained issuer acceptance and terminal claim";
     let token = seal.issue_bytes(DOMAIN, canonical, &certificate, start, expiry, start,
        ReadDeadline::start(start, expiry).unwrap()).unwrap();
     let proof = FrameProof { seal: &seal, certificate, canonical, token: &token };
     let deadline = proof.start(&clock, certificate, requested, expiry).unwrap();
     assert_eq!(clock.0.load(Ordering::Relaxed), 2);
     assert_eq!(deadline.absolute_deadline(), expiry);
     let latest = proof.check(&clock, deadline, at(1), expiry).unwrap();
     assert_eq!(latest, at(2));
     assert_eq!(proof.check(&clock, deadline, latest, expiry), Ok(at(3)));
     // Still inside the original token lifetime, but before the verified cut.
     clock.0.store(1, Ordering::Relaxed);
     assert_eq!(proof.check(&clock, deadline, latest, expiry), Err(ReadFailure::Unavailable));
     clock.0.store(5, Ordering::Relaxed);
     assert_eq!(proof.check(&clock, deadline, latest, at(5)), Err(ReadFailure::PermissionDenied));
     let shorter = InstantValue { epoch_second: 101, nano: 0 };
     let limited = proof.start(&clock, certificate, shorter, expiry).unwrap();
     assert_eq!(limited.absolute_deadline(), shorter);
     assert_eq!(proof.start(&clock, certificate, start, expiry).unwrap_err(), ReadFailure::DeadlineExceeded);
     assert_eq!(proof.start(&clock, [4; 32], start, expiry).unwrap_err(), ReadFailure::PermissionDenied);
 }
}
