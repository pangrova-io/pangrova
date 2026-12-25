//! Exact canonical generated RPC conversion for the original Worker authority.
use meta_protocol::{rpc as wire,command_model::{MetaScopeRoute},storage_model::PersistedLogId,worker_model::*,watch_model::{WatchCursor,WatchPosition}};
use meta_raft::state_machine::{ReadFailure,WorkerReadRevision};
use tonic::Status;
use super::anchor_service::{required,invalid,route,time,wire_route,wire_time};
pub(super) fn sha(value:Vec<u8>)->Result<[u8;32],Status>{value.try_into().map_err(|_|invalid("exact SHA-256 required"))}
pub(super) fn identity(w:wire::WorkerProcessIdentity)->WorkerIdentity{WorkerIdentity{worker_id:w.worker_id,admission_domain_id:w.admission_domain_id,incarnation_id:w.incarnation_id}}
fn ident(w:WorkerIdentity)->wire::WorkerProcessIdentity{wire::WorkerProcessIdentity{worker_id:w.worker_id,admission_domain_id:w.admission_domain_id,incarnation_id:w.incarnation_id}}
pub(super) fn fence(w:wire::WorkerProcessFence)->Result<WorkerFence,Status>{let v=WorkerFence{identity:identity(required(w.identity,"worker identity")?),generation:required(w.generation,"worker generation")?,token:required(w.fencing_token,"worker token")?};v.validate().map_err(|_|invalid("invalid worker fence"))?;Ok(v)}
fn wf(v:WorkerFence)->wire::WorkerProcessFence{wire::WorkerProcessFence{identity:Some(ident(v.identity)),generation:Some(v.generation),fencing_token:Some(v.token)}}
fn port(v:Option<u32>)->Result<u16,Status>{u16::try_from(required(v,"port or version presence")?).map_err(|_|invalid("port or version bounds"))}
fn registration(w:wire::WorkerRegistration)->Result<WorkerRegistration,Status>{
 use wire::worker_shuffle_deployment::Mode as S;use wire::worker_stage_preparation::Mode as M;
 let shuffle=match w.shuffle{None=>None,Some(s)=>Some(match (S::try_from(s.mode).ok(),s.provider){(Some(S::Native),None)=>WorkerShuffle::Native,(Some(S::Local),None)=>WorkerShuffle::Local,(Some(S::Remote),Some(p))=>WorkerShuffle::Remote(p),_=>return Err(invalid("worker shuffle mode/provider"))})};
 let stage=match w.stage{None=>None,Some(s)=>Some(StagePreparation{mode:match M::try_from(s.mode).ok(){Some(M::ExactVersioned)=>StageMode::ExactVersioned,Some(M::GovernedContent)=>StageMode::GovernedContent,_=>return Err(invalid("worker stage mode"))},backend_scope:sha(s.backend_scope_sha256)?,max_source_bytes:required(s.max_source_bytes,"stage max source")?,allowed_mime_types:s.allowed_mime_types})};
 Ok(WorkerRegistration{identity:identity(required(w.identity,"worker identity")?),host:w.host,http_port:port(w.http_port)?,transport_port:port(w.transport_port)?,result_port:port(w.result_port)?,copy_tls_port:port(w.copy_tls_port)?,protocol_version:port(w.protocol_version)?,rack_id:w.rack_id,data_locality:w.data_locality,capability_inventory:w.capability_inventory,shuffle,cdc_ingest_supported:required(w.cdc_ingest_supported,"CDC presence")?,stage})
}
fn wr(v:WorkerRegistration)->wire::WorkerRegistration{
 use wire::worker_shuffle_deployment::Mode as S;use wire::worker_stage_preparation::Mode as M;
 let shuffle=v.shuffle.map(|s|{let(mode,provider)=match s{WorkerShuffle::Native=>(S::Native,None),WorkerShuffle::Local=>(S::Local,None),WorkerShuffle::Remote(p)=>(S::Remote,Some(p))};wire::WorkerShuffleDeployment{mode:mode as i32,provider}});
 let stage=v.stage.map(|s|wire::WorkerStagePreparation{mode:match s.mode{StageMode::ExactVersioned=>M::ExactVersioned,StageMode::GovernedContent=>M::GovernedContent}as i32,backend_scope_sha256:s.backend_scope.to_vec(),max_source_bytes:Some(s.max_source_bytes),allowed_mime_types:s.allowed_mime_types});
 wire::WorkerRegistration{identity:Some(ident(v.identity)),host:v.host,http_port:Some(v.http_port.into()),transport_port:Some(v.transport_port.into()),result_port:Some(v.result_port.into()),copy_tls_port:Some(v.copy_tls_port.into()),protocol_version:Some(v.protocol_version.into()),rack_id:v.rack_id,data_locality:v.data_locality,capability_inventory:v.capability_inventory,shuffle,cdc_ingest_supported:Some(v.cdc_ingest_supported),stage}
}
pub(super) fn mutation(w:wire::WorkerMutationRequest)->Result<(MetaScopeRoute,WorkerIntent,[u8;32]),Status>{
 use wire::worker_mutation_request::Action as A;
 let route=route(required(w.route,"worker route")?)?;let absolute_deadline=time(required(w.absolute_deadline,"worker deadline")?)?;
 let action=match required(w.action,"worker action")?{
 A::Register(a)=>WorkerAction::Register{mode:RegisterMode::Initial,expected:None,registration:registration(required(a.registration,"registration")?)?,lease_millis:required(a.lease_millis,"lease")?},
 A::Refresh(a)=>WorkerAction::Register{mode:RegisterMode::Refresh,expected:Some(fence(required(a.expected,"expected fence")?)?),registration:registration(required(a.registration,"registration")?)?,lease_millis:required(a.lease_millis,"lease")?},
 A::Replace(a)=>WorkerAction::Register{mode:RegisterMode::Replace,expected:Some(fence(required(a.expected_predecessor,"predecessor fence")?)?),registration:registration(required(a.registration,"registration")?)?,lease_millis:required(a.lease_millis,"lease")?},
 A::Renew(a)=>WorkerAction::Renew{expected:fence(required(a.expected,"expected fence")?)?,lease_millis:required(a.lease_millis,"lease")?},
 A::MarkReady(a)=>WorkerAction::MarkReady{expected:fence(required(a.expected,"expected fence")?)?,registration_revision:required(a.registration_revision,"registration revision")?,registration_record_sha256:sha(a.registration_record_sha256)?},
 A::BeginDrain(a)=>WorkerAction::BeginDrain{expected:fence(required(a.expected,"expected fence")?)?},
 A::Unregister(a)=>WorkerAction::Unregister{expected:fence(required(a.expected,"expected fence")?)?}};
 let identity=match &action{WorkerAction::Register{registration,..}=>registration.identity.clone(),WorkerAction::Renew{expected,..}|WorkerAction::MarkReady{expected,..}|WorkerAction::BeginDrain{expected}|WorkerAction::Unregister{expected}=>expected.identity.clone()};
 let intent=WorkerIntent{scope_id:route.scope_id.clone(),operation_id:w.operation_id,identity,action,absolute_deadline};
 let digest=sha(w.intent_sha256)?;if intent.digest().map_err(|_|invalid("invalid canonical worker intent"))?!=digest{return Err(invalid("worker intent digest mismatch"))}Ok((route,intent,digest))
}
pub(super) fn log(w:wire::RaftLogId)->Result<PersistedLogId,Status>{Ok(PersistedLogId{term:required(w.term,"term")?,node_id:required(w.node_id,"node")?,index:required(w.index,"index")?})}
fn wl(v:PersistedLogId)->wire::RaftLogId{wire::RaftLogId{term:Some(v.term),node_id:Some(v.node_id),index:Some(v.index)}}
pub(super) fn lease(v:WorkerLeaseRecord)->wire::WorkerLease{wire::WorkerLease{fence:Some(wf(v.fence)),revision:Some(v.revision),registration_revision:Some(v.registration_revision),registration_record_sha256:v.registration_record_sha256.to_vec(),lifecycle:match v.lifecycle{WorkerLifecycle::Registered=>1,WorkerLifecycle::Ready=>2,WorkerLifecycle::Draining=>3,WorkerLifecycle::Retired=>4},committed_expires_at:Some(wire_time(v.expires_at))}}
pub(super) fn receipt(v:WorkerReceipt)->wire::WorkerMutationReceipt{
 use wire::worker_mutation_receipt::Outcome as O;use wire::worker_mutation_rejected::Reason as R;
 let outcome=match v.outcome{WorkerOutcome::NotAdmitted=>O::NotAdmitted(wire::WorkerNotAdmitted{}),WorkerOutcome::Rejected(r)=>O::Rejected(wire::WorkerMutationRejected{reason:match r{WorkerRejection::StaleRoute=>R::StaleRoute,WorkerRejection::Fenced=>R::Fenced,WorkerRejection::Absent=>R::Absent,WorkerRejection::Conflict=>R::Conflict,WorkerRejection::Capacity=>R::Capacity,WorkerRejection::QualificationMismatch=>R::QualificationMismatch,WorkerRejection::InvalidTransition=>R::InvalidTransition}as i32}),WorkerOutcome::Member{fence,lifecycle,registered_at,expires_at,registration_payload_sha256,registration_revision,registration_record_sha256,qualified_worker_pool_id}=>O::Member(wire::WorkerMemberApplied{lease:Some(lease(WorkerLeaseRecord{fence,lifecycle,expires_at,registration_revision,registration_record_sha256,revision:v.applied_revision})),registered_at:Some(wire_time(registered_at)),registration_payload_sha256:registration_payload_sha256.to_vec(),qualified_worker_pool_id})};
 wire::WorkerMutationReceipt{operation_id:v.operation_id,intent_sha256:v.intent_sha256.to_vec(),applied_revision:Some(v.applied_revision),absolute_deadline:Some(wire_time(v.absolute_deadline)),outcome:Some(outcome)}
}
pub(super) fn cut(v:WorkerReadRevision)->wire::WorkerReadCut{wire::WorkerReadCut{route:Some(wire_route(v.route)),generation:Some(v.generation),activation_version:Some(v.activation_version),applied:Some(wl(v.applied)),observed_at:Some(wire_time(v.observed_at)),expires_at:Some(wire_time(v.expires_at))}}
pub(super) fn member(v:WorkerMember,transport_fenced:bool)->Result<wire::WorkerMemberObservation,Status>{let(r,l)=v.split_records().map_err(|_|Status::internal("invalid selected worker member"))?;Ok(wire::WorkerMemberObservation{registration:Some(wr(r.registration)),lease:Some(lease(l)),registered_at:Some(wire_time(r.registered_at)),qualified_worker_pool_id:r.qualified_worker_pool_id,transport_fenced:Some(transport_fenced)})}
pub(super) fn fenced(v:WorkerFence)->wire::WorkerFenced{wire::WorkerFenced{expected:Some(wf(v))}}
pub(super) fn unavailable(v:ReadFailure)->wire::WorkerUnavailable{use wire::worker_unavailable::Reason as R;wire::WorkerUnavailable{reason:match v{ReadFailure::NoQuorum=>R::NoQuorum,ReadFailure::Unavailable=>R::Unavailable,ReadFailure::StaleRoute=>R::StaleRoute,ReadFailure::PermissionDenied=>R::PermissionDenied,ReadFailure::DeadlineExceeded=>R::DeadlineExceeded}as i32}}
pub(super) fn position(v:WatchPosition)->wire::WorkerWatchPosition{wire::WorkerWatchPosition{sequence:Some(v.sequence),producing_log:Some(wl(v.log))}}
pub(super) fn cursor(v:WatchCursor,activation_version:u64)->wire::WorkerWatchCursor{wire::WorkerWatchCursor{route:Some(wire_route(v.route)),generation:Some(v.generation),applied:Some(wl(v.applied)),after:v.after.map(position),sealed_token:Vec::new(),activation_version:Some(activation_version)}}
pub(super) fn parse_cursor(v:&wire::WorkerWatchCursor)->Result<(WatchCursor,u64),Status>{let after=match v.after.clone(){None=>None,Some(p)=>Some(WatchPosition{sequence:required(p.sequence,"watch sequence")?,log:log(required(p.producing_log,"watch full event log")?)?})};Ok((WatchCursor{route:route(required(v.route.clone(),"watch route")?)?,generation:required(v.generation,"watch generation")?,applied:log(required(v.applied.clone(),"watch full applied log")?)?,after},required(v.activation_version,"watch activation")?))}
pub(super) fn peer_identity_cut(v:&meta_raft::state_machine::WorkerPeerIdentityObservation)->wire::WorkerReadCut{cut(WorkerReadRevision{route:v.route.clone(),generation:v.generation,activation_version:v.activation_version,applied:v.applied,observed_at:v.observed_at,expires_at:v.expires_at})}
pub(super) fn applied(v:PersistedLogId)->wire::RaftLogId{wl(v)}

#[cfg(test)]
mod tests;
