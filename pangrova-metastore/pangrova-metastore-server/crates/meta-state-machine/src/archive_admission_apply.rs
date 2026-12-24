//! Actual selected-view hot/archived operation identity admission. Same
//! scope generation/root and original hot key; no provider I/O or fallback.
use std::io;
use meta_storage::{AtomicBatch,Family,ReadView};
use meta_protocol::{receipt_archive_model::{ArchiveRoot,ReceiptKind,retention::{ArchiveAdmissionEvidence,ArchiveRetentionPolicy,AdmissionDecision,resolve_admission}},state_model::{self,ReceiptBudget,decode_operation_receipt}};
fn err(s:&'static str)->io::Error{io::Error::new(io::ErrorKind::InvalidData,s)}
fn ioerr(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn prior(revision:u64,previous:u64)->io::Result<()>{if revision>previous{return Err(err("archive selected record exceeds applied boundary"))}Ok(())}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(ioerr)?.ok_or_else(||err("provisioned scope lacks mandatory archive root or policy"))}

pub struct OperationIdentity<'a>{pub scope:&'a[u8],pub operation:&'a[u8],pub kind:ReceiptKind,pub intent_sha256:[u8;32]}
/// Called only after actual original route/auth/owner gate. For a mutating
/// command the preimages are compared in the caller's same AtomicBatch. For
/// operation-status read, the caller must already hold actual ReadIndex and
/// current authorization on this exact pinned selected generation.
/// Missing selected durable root/policy is corruption, never implicit empty.
pub fn decide_selected(view:&ReadView<'_>,generation:u64,previous:u64,identity:OperationIdentity<'_>,evidence:Option<&ArchiveAdmissionEvidence>,mut batch:Option<&mut AtomicBatch>)->io::Result<AdmissionDecision>{
 let OperationIdentity{scope,operation,kind,intent_sha256}=identity;
 let receipt_key=state_model::receipt_key(generation,scope,operation).map_err(ioerr)?;
 let receipt_raw=view.read(Family::Auxiliary,&receipt_key).map_err(ioerr)?;
 let budget_key=state_model::receipt_budget_key(generation,scope).map_err(ioerr)?;let budget_raw=need(view,Family::State,&budget_key)?;
 let (budget_rev,budget)=ReceiptBudget::decode(&budget_raw).map_err(ioerr)?;prior(budget_rev,previous)?;
 let policy_key=state_model::archive_retention_key(generation,scope).map_err(ioerr)?;let policy_raw=need(view,Family::State,&policy_key)?;
 let(policy_rev,policy)=ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;prior(policy_rev,previous)?;
 let clock_key=state_model::clock_key(generation,scope).map_err(ioerr)?;let clock_raw=need(view,Family::State,&clock_key)?;
 let (clock_rev,clock)=state_model::decode_clock(&clock_raw).map_err(ioerr)?;prior(clock_rev,previous)?;
 if policy.scope_id!=scope||policy.safe_before>clock||policy.safe_through_revision>previous{return Err(err("archive policy scope/committed clock mismatch"))}
 if policy.safe_through_revision>0{meta_protocol::receipt_archive_model::retention::advance_terminal_watermark(&policy,previous,clock).map_err(ioerr)?;}
 let limits=policy.limits(&budget).map_err(ioerr)?;
 let root_key=state_model::archive_root_key(generation,scope).map_err(ioerr)?;let root_raw=need(view,Family::State,&root_key)?;
 let(root_rev,root)=ArchiveRoot::decode(&root_raw,limits).map_err(ioerr)?;prior(root_rev,previous)?;
 if root.scope_id!=scope{return Err(err("archive root scope mismatch"))}
 // Selected hot bytes are authoritative durable state: corruption must
 // quarantine, not become external nonadmission or an absent new op.
 if let Some(raw)=&receipt_raw{let receipt=decode_operation_receipt(raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(ioerr)?;prior(receipt.applied_revision().map_err(ioerr)?,previous)?;
  if receipt.operation_id().map_err(ioerr)?!=operation{return Err(err("selected shared receipt key/body mismatch"))}}
 // Hot hit never trusts client evidence. External proof failures are explicit
 // not admitted; they cannot quarantine a healthy authoritative group or
 // create a new operation. An exact root and proof are mandatory on hot miss.
 let proof=if receipt_raw.is_none(){match evidence{None=>None,Some(v)=>match v.decode_for_policy(limits){Ok(x)=>Some(x),Err(_)=>return Ok(AdmissionDecision::NotAdmittedUnavailable)}}}else{None};
 let result=match resolve_admission(&root,scope,operation,kind,intent_sha256,receipt_raw.as_deref(),proof.as_ref(),limits){
  Ok(v)=>v,Err(e) if receipt_raw.is_some()=>return Err(ioerr(e)),Err(_)=>AdmissionDecision::NotAdmittedUnavailable,
 };
 if let AdmissionDecision::ExactReplay(receipt)=&result{prior(receipt.applied_revision().map_err(ioerr)?,previous)?;}
 if let Some(batch)=batch.as_mut(){
  batch.compare(Family::State,&root_key,Some(&root_raw)).map_err(ioerr)?;
  batch.compare(Family::State,&policy_key,Some(&policy_raw)).map_err(ioerr)?;
  // Early terminal response has no subsequent business planner. Compare
  // its exact hot key and policy as well. On proven new operation the
  // normal planner already owns those two comparisons (no duplicate CAS).
  if !matches!(&result,AdmissionDecision::ProvenNewOperation){
   batch.compare(Family::State,&budget_key,Some(&budget_raw)).map_err(ioerr)?;
   batch.compare(Family::State,&clock_key,Some(&clock_raw)).map_err(ioerr)?;
   batch.compare(Family::Auxiliary,&receipt_key,receipt_raw.as_deref()).map_err(ioerr)?;
  }

 }
 Ok(result)
}

/// Gate actual mutation before executing its original business planner.
/// Stale route is left to the existing typed route rejection path; a current
/// route can only reach that planner after exact proven new op. Existing hot
/// or archived exact response is returned unchanged, never re-executed.
pub(crate) fn gate_normal(view:&ReadView<'_>,generation:u64,previous:Option<u64>,revision:u64,command:&meta_protocol::command_model::TypedCommand,batch:&mut AtomicBatch)->io::Result<Option<meta_protocol::command_model::TypedResponse>>{
 use meta_protocol::{command_model::{TypedCommand,TypedResponse,RenewalRejection},state_model::OperationReceipt,worker_model::{WorkerReceipt,WorkerOutcome,WorkerRejection}};
 let (route,activation,scope,operation,kind,digest,evidence,deadline)=match command{
  TypedCommand::RenewOwned(c)=>{c.validate().map_err(ioerr)?;if c.observed_at.nano%1000!=0{return Err(err("untrusted non-microsecond accepted renewal time"))}(&c.route,c.activation_version,&c.intent.scope_id,&c.intent.operation_id,ReceiptKind::RenewOwned,c.intent_sha256,c.archive_evidence.as_ref(),c.intent.absolute_deadline)},
  TypedCommand::Worker(c)=>{c.validate().map_err(ioerr)?;(&c.route,c.activation_version,&c.intent.scope_id,&c.intent.operation_id,ReceiptKind::Worker,c.intent_sha256,c.archive_evidence.as_ref(),c.intent.absolute_deadline)},
  TypedCommand::ArchiveControl(_)|TypedCommand::RootActor(_)|TypedCommand::RootGenesis(_)|TypedCommand::RootGenesisReady(_)|TypedCommand::RootGenesisRetention(_)|TypedCommand::SnapshotInstallGrant(_)|TypedCommand::SnapshotArchiveAdminRole(_)|TypedCommand::RootScope(_)|TypedCommand::CoordinatorMembership(_)|TypedCommand::RootRecoveryAnchor(_)=>return Err(err("control must use its own typed action stage")),
 };
 let route_key=state_model::route_key(generation,scope).map_err(ioerr)?;let Some(raw)=view.read(Family::State,&route_key).map_err(ioerr)? else{return Ok(None)};
 let (route_rev,current,current_activation)=state_model::decode_route(&raw).map_err(ioerr)?;let previous=previous.ok_or_else(||err("current archive scope before explicit applied baseline"))?;prior(route_rev,previous)?;
 if current.scope_id!=*scope{return Err(err("archive normal gate route key mismatch"))}if &current!=route||current_activation!=activation{return Ok(None)}
 let result=decide_selected(view,generation,previous,OperationIdentity{scope,operation,kind,intent_sha256:digest},evidence,Some(batch))?;
 if matches!(&result,AdmissionDecision::ProvenNewOperation){return Ok(None)}
 batch.compare(Family::State,&route_key,Some(&raw)).map_err(ioerr)?;
 let response=match result{
  AdmissionDecision::ExactReplay(receipt)=>{
   if receipt.absolute_deadline().map_err(ioerr)?!=deadline{return Err(err("exact archive operation digest changed original deadline"))}
   match (command,receipt){(TypedCommand::RenewOwned(_),OperationReceipt::Renewal(r))=>r.response,
    (TypedCommand::Worker(c),OperationReceipt::Worker(r))=>{if matches!(&r.outcome,WorkerOutcome::Member{fence,..} if fence.identity!=c.intent.identity){return Err(err("archive Worker replay original identity mismatch"))}TypedResponse::Worker(r)},
    _=>return Err(err("exact archive replay changed operation kind")),}
  }
  AdmissionDecision::Conflict=>match command{TypedCommand::RenewOwned(_)=>TypedResponse::Rejected{operation_id:operation.clone(),intent_sha256:digest,applied_revision:revision,reason:RenewalRejection::Conflict},TypedCommand::Worker(_)=>TypedResponse::Worker(WorkerReceipt{operation_id:operation.clone(),intent_sha256:digest,absolute_deadline:deadline,applied_revision:revision,outcome:WorkerOutcome::Rejected(WorkerRejection::Conflict)}),_=>return Err(err("invalid archive normal conflict kind"))},
  AdmissionDecision::NotAdmittedUnavailable=>TypedResponse::ArchiveUnavailable{operation_id:operation.clone(),intent_sha256:digest,applied_revision:revision},
  AdmissionDecision::ProvenNewOperation=>return Err(err("new operation cannot be terminal")),
 };Ok(Some(response))
}
