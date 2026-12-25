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
 use meta_protocol::{command_model::{TypedCommand,TypedResponse},state_model::OperationReceipt,worker_model::{WorkerReceipt,WorkerOutcome,WorkerRejection}};
 let (route,activation,scope,operation,kind,digest,evidence,deadline)=match command{
  TypedCommand::Worker(c)=>{c.validate().map_err(ioerr)?;(&c.route,c.activation_version,&c.intent.scope_id,&c.intent.operation_id,ReceiptKind::Worker,c.intent_sha256,c.archive_evidence.as_ref(),c.intent.absolute_deadline)},
  TypedCommand::QueryJournal(_)|TypedCommand::FloorAdvance(_)|TypedCommand::ArchiveControl(_)|TypedCommand::RootActor(_)|TypedCommand::RootGenesis(_)|TypedCommand::RootGenesisReady(_)|TypedCommand::RootGenesisRetention(_)|TypedCommand::SnapshotInstallGrant(_)|TypedCommand::SnapshotArchiveAdminRole(_)|TypedCommand::RootScope(_)|TypedCommand::CoordinatorMembership(_)|TypedCommand::RootRecoveryAnchor(_)|TypedCommand::ExecutionOwner(_)|TypedCommand::TaskWindow(_)|TypedCommand::ScopeRecoveryRelease(_)|TypedCommand::RootEmergency(_)|TypedCommand::SourceAuthority(_)|TypedCommand::SourceBootstrap(_)|TypedCommand::RootGroup(_)=>return Err(err("control must use its own typed action stage")),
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
   match (command,receipt){
    (TypedCommand::Worker(c),OperationReceipt::Worker(r))=>{if r.identity!=c.intent.identity{return Err(err("archive Worker replay original identity mismatch"))}TypedResponse::Worker(r)},
    _=>return Err(err("exact archive replay changed operation kind")),}
  }
  AdmissionDecision::Conflict=>match command{TypedCommand::Worker(c)=>TypedResponse::Worker(WorkerReceipt{operation_id:operation.clone(),intent_sha256:digest,absolute_deadline:deadline,applied_revision:revision,identity:c.intent.identity.clone(),outcome:WorkerOutcome::Rejected(WorkerRejection::Conflict)}),_=>return Err(err("invalid archive normal conflict kind"))},
  AdmissionDecision::NotAdmittedUnavailable=>TypedResponse::ArchiveUnavailable{operation_id:operation.clone(),intent_sha256:digest,applied_revision:revision},
  AdmissionDecision::ProvenNewOperation=>return Err(err("new operation cannot be terminal")),
 };Ok(Some(response))
}


/// Read-only exact selected archive cut for an already authenticated
/// original operation after its actual consensus ReadIndex. This does not
/// authenticate a caller or confer any provider permission. External reads
/// occur outside the FSM gate; the same current actor/route/root is checked
/// again before proposal/resolve. No alternate store or absence inference.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SelectedArchiveRead{
 pub route:meta_protocol::command_model::MetaScopeRoute,
 pub activation_version:u64,
 pub generation:u64,
 pub applied:meta_protocol::storage_model::PersistedLogId,
 pub root:ArchiveRoot,
 pub transfer:meta_protocol::receipt_archive_model::transfer::ArchiveTransferState,
 pub limits:meta_protocol::receipt_archive_model::ArchiveLimits,
 pub hot_receipt:Option<Vec<u8>>,
 operation_id:Vec<u8>,
 exact_preimages:Vec<(Vec<u8>,Vec<u8>)>,
}
impl SelectedArchiveRead{
 pub fn operation_id(&self)->&[u8]{&self.operation_id}
 pub fn root_commitment(&self)->Result<[u8;32],meta_protocol::storage_model::CodecError>{self.root.commitment(self.limits)}
 /// Only the exact original selected root and bounded policy permit replaying
 /// a fetched witness. A new hot receipt or changed transfer/root requires a
 /// fresh authoritative decision, never an inferred new operation.
 pub fn same_archive_cut(&self,other:&Self)->bool{
  self.route==other.route&&self.activation_version==other.activation_version&&self.generation==other.generation&&
  self.operation_id==other.operation_id&&self.hot_receipt==other.hot_receipt&&self.exact_preimages==other.exact_preimages&&self.applied.at_or_before(other.applied)
 }
}
pub fn select_current_archive_read(view:&ReadView<'_>,g:u64,applied:meta_protocol::storage_model::PersistedLogId,requested:&meta_protocol::command_model::MetaScopeRoute,operation:&[u8])->io::Result<Option<SelectedArchiveRead>>{
 use meta_protocol::{root_directory_model::{self,ScopeRoute,RouteState,ROOT_DIRECTORY_SCOPE},scope_recovery_release::{self,ScopeRecoveryQualified},receipt_archive_model::transfer::ArchiveTransferState};
 let scope=&requested.scope_id;let rev=applied.index;
 let route_key=state_model::route_key(g,scope).map_err(ioerr)?;
 let Some(route_raw)=view.read(Family::State,&route_key).map_err(ioerr)?else{return Ok(None)};
 let(rr,route,activation_version)=state_model::decode_route(&route_raw).map_err(ioerr)?;prior(rr,rev)?;if &route!=requested{return Ok(None)}
 let directory_key=root_directory_model::scope_key(g,scope).map_err(ioerr)?;
 let directory_raw=need(view,Family::State,&directory_key)?;let directory=ScopeRoute::decode(&directory_raw).map_err(ioerr)?;prior(directory.directory_revision,rev)?;
 if directory.state!=RouteState::Active||directory.transfer_id.is_some()||directory.binding().map_err(ioerr)?!=route{return Ok(None)}
 let mut exact_preimages=vec![(route_key,route_raw),(directory_key,directory_raw)];
 if scope.as_slice()!=ROOT_DIRECTORY_SCOPE{
  let key=scope_recovery_release::scope_recovery_qualified_key(g,scope).map_err(ioerr)?;let raw=need(view,Family::State,&key)?;
  let q=ScopeRecoveryQualified::decode(&raw).map_err(ioerr)?;if q.require_route(&directory,applied).is_err(){return Ok(None)}exact_preimages.push((key,raw));
 }
 let budget_key=state_model::receipt_budget_key(g,scope).map_err(ioerr)?;let budget_raw=need(view,Family::State,&budget_key)?;let(br,budget)=ReceiptBudget::decode(&budget_raw).map_err(ioerr)?;prior(br,rev)?;
 let policy_key=state_model::archive_retention_key(g,scope).map_err(ioerr)?;let policy_raw=need(view,Family::State,&policy_key)?;let(pr,policy)=ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;prior(pr,rev)?;
 let (cr,clock)=state_model::decode_clock(&need(view,Family::State,&state_model::clock_key(g,scope).map_err(ioerr)?)?).map_err(ioerr)?;prior(cr,rev)?;
 if policy.scope_id!=*scope||policy.safe_before>clock||policy.safe_through_revision>rev{return Err(err("selected archive policy scope/clock mismatch"))}
 if policy.safe_through_revision>0{meta_protocol::receipt_archive_model::retention::advance_terminal_watermark(&policy,rev,clock).map_err(ioerr)?;}
 let limits=policy.limits(&budget).map_err(ioerr)?;
 let root_key=state_model::archive_root_key(g,scope).map_err(ioerr)?;let root_raw=need(view,Family::State,&root_key)?;let(ar,root)=ArchiveRoot::decode(&root_raw,limits).map_err(ioerr)?;prior(ar,rev)?;
 let transfer_key=state_model::archive_transfer_key(g,scope).map_err(ioerr)?;let transfer_raw=need(view,Family::State,&transfer_key)?;let(tr,transfer)=ArchiveTransferState::decode(&transfer_raw,limits.max_object_bytes).map_err(ioerr)?;prior(tr,rev)?;transfer.require_applied(tr,applied).map_err(ioerr)?;transfer.require_current_route(&route).map_err(ioerr)?;
 root.require_original_transfer(&transfer,limits).map_err(ioerr)?;
 if root.scope_id!=*scope||transfer.cluster_incarnation!=route.cluster_incarnation{return Err(err("selected archive root/namespace ownership mismatch"))}
 let hot_receipt=view.read(Family::Auxiliary,&state_model::receipt_key(g,scope,operation).map_err(ioerr)?).map_err(ioerr)?;
 if let Some(raw)=&hot_receipt{let receipt=decode_operation_receipt(raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(ioerr)?;prior(receipt.applied_revision().map_err(ioerr)?,rev)?;let _exact_bytes=state_model::operation_receipt_storage_bytes(scope,&receipt,limits.max_receipt_payload).map_err(ioerr)?;if receipt.operation_id().map_err(ioerr)?!=operation||receipt.encode(limits.max_receipt_payload).map_err(ioerr)?!=*raw{return Err(err("selected original hot receipt key/body mismatch"))}}
 exact_preimages.extend([(budget_key,budget_raw),(policy_key,policy_raw),(root_key,root_raw),(transfer_key,transfer_raw)]);
 Ok(Some(SelectedArchiveRead{route,activation_version,generation:g,applied,root,transfer,limits,hot_receipt,operation_id:operation.to_vec(),exact_preimages}))
}
