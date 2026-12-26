//! Actual SourceAuthority preflight and status. A single selected current
//! co-located root/registry/source read, and the same state-owner transport
//! and original action qualification before any receipt disclosure.
#[path="worker_execution_authority_raft.rs"]
pub(crate) mod worker_execution_authority_raft;
use std::{io,sync::Arc};
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},source_publication_model::{SourceIntent,SourceAuthorityCommand,SourceAuthorityReceipt,SourceOutcome},source_transport_model::{SourceTransportActor,registry_scope},root_directory_model::{self,RootActorEnrollment,RootActorProcess,RootActorRole,ROOT_DIRECTORY_SCOPE,SECURITY_SOURCE_PUBLICATION_SCOPE},state_model::{self,OperationReceipt,ReceiptBudget},storage_model::PersistedLogId,receipt_archive_model::{ArchiveRoot,ArchiveLimits,ReceiptKind,retention::{AdmissionDecision,ArchiveAdmissionEvidence,ArchiveRetentionPolicy}}};
use meta_storage::{ReadView,Family};
use super::{StateMachine,apply_core::{Inner,Selected},authority_read::{decode_scope,decode_group,exact_membership,require_ready_root},current_anchor_read::{with_verified_view,exact_scope,ReadFailure,TrustedReadClock},read_deadline::ReadDeadline};
type ActualRaft=openraft::Raft<crate::codec::MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceAuthorityOriginal{pub route:MetaScopeRoute,pub operation_id:Vec<u8>,pub absolute_deadline:InstantValue,pub intent_sha256:[u8;32],pub intent:SourceIntent,
 /// Exact caller/provider-admitted immutable archive evidence. Absent evidence
 /// is fail-closed when the selected archive root is nonempty; it never grants
 /// absence, permission or a new operation.
 pub archive_evidence:Option<ArchiveAdmissionEvidence>}
fn selected_route(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,scope:&[u8])->io::Result<Result<(MetaScopeRoute,u64),ReadFailure>>{
 let Some(directory)=decode_scope(inner,view,selected,scope,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
 let route=directory.binding().map_err(err)?;
 if route.group_id!=group||!directory.permits_ordinary(&route).map_err(err)?{return Ok(Err(ReadFailure::StaleRoute))}
 if let Err(e)=exact_scope(inner,view,selected,cluster,group,applied,observed,&route)?{return Ok(Err(e))}
 if scope!=ROOT_DIRECTORY_SCOPE{
  let key=meta_protocol::scope_recovery_release::scope_recovery_qualified_key(selected.generation,scope).map_err(err)?;
  let Some(raw)=view.read(Family::State,&key).map_err(err)?else{return inner.corrupt("active source transport scope missing recovery qualification")};
  let q=meta_protocol::scope_recovery_release::ScopeRecoveryQualified::decode(&raw).map_err(err)?;
  if q.require_route(&directory,applied).is_err(){return Ok(Err(ReadFailure::StaleRoute))}
 }
 let Some(raw)=view.read(Family::State,&state_model::route_key(selected.generation,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("active source transport physical route absent")};
 let(revision,physical,activation)=state_model::decode_route(&raw).map_err(err)?;if revision>applied.index||physical!=route{return inner.corrupt("source transport selected route mismatch")}
 Ok(Ok((route,activation)))
}
pub(super) fn select_actor(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,expected_route:&MetaScopeRoute,role:&RootActorRole,certificate:[u8;32],expected_revision:Option<u64>)->io::Result<Result<(MetaScopeRoute,u64,SourceTransportActor),ReadFailure>>{
 Ok(select_enrolled_actor(inner,view,selected,cluster,group,applied,observed,expected_route,role,certificate,expected_revision)?
  .map(|(route,activation,transport,_)|(route,activation,transport)))
}
fn select_enrolled_actor(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,expected_route:&MetaScopeRoute,role:&RootActorRole,certificate:[u8;32],expected_revision:Option<u64>)->io::Result<Result<(MetaScopeRoute,u64,SourceTransportActor,RootActorEnrollment),ReadFailure>>{
 let target_scope=expected_route.scope_id.as_slice();
 if target_scope!=SECURITY_SOURCE_PUBLICATION_SCOPE
  &&!(target_scope==meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE
      &&matches!(role,RootActorRole::Coordinator|RootActorRole::QueryJournalProvider)){
  return Ok(Err(ReadFailure::StaleRoute))
 }
 if certificate==[0;32]{return Ok(Err(ReadFailure::PermissionDenied))}
 if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
 let Some(raw)=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(err)?else{return inner.corrupt("source actor root marker missing")};
 let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
 if marker.retention_released.as_ref().is_none_or(|r|!r.released_at.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
 let Some(descriptor)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
 if let Err(e)=exact_membership(selected,&descriptor,cluster,group,applied){return Ok(Err(e))}
 let(root,_)=match selected_route(inner,view,selected,cluster,group,applied,observed,ROOT_DIRECTORY_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let g=selected.generation;
 let Some(actor_raw)=view.read(Family::State,&root_directory_model::actor_enrollment_key(g,certificate).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
 let(revision,actor)=RootActorEnrollment::decode(&actor_raw).map_err(err)?;
 if actor.certificate_sha256!=certificate||actor.role!=*role||!actor.active||actor.cluster_incarnation!=cluster||actor.root_authority_epoch!=root.authority_epoch||expected_revision.is_some_and(|r|r!=revision){return Ok(Err(ReadFailure::PermissionDenied))}
 let process=RootActorProcess::for_actor(&actor).map_err(err)?;
 let Some(process_raw)=view.read(Family::State,&process.key(g).map_err(err)?).map_err(err)?else{return inner.corrupt("source transport actual root actor process missing")};
 let(target,activation)=match selected_route(inner,view,selected,cluster,group,applied,observed,target_scope)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 if &target!=expected_route{return Ok(Err(ReadFailure::StaleRoute))}
 let registry_id=registry_scope(role).map_err(err)?;
 let(registry,_)=match selected_route(inner,view,selected,cluster,group,applied,observed,registry_id)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let Ok(transport_actor)=SourceTransportActor::from_selected(role,root,registry,&target,certificate,&actor_raw,&process_raw,applied)else{return Ok(Err(ReadFailure::PermissionDenied))};
 Ok(Ok((target,activation,transport_actor,actor)))
}
fn select_transport(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,original:&SourceAuthorityOriginal,certificate:[u8;32])->io::Result<Result<SourceAuthorityCommand,ReadFailure>>{
 if original.route.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE{return Ok(Err(ReadFailure::StaleRoute))}
 let(role,expected_certificate,expected_revision)=original.intent.transport_subject();
 if certificate!=expected_certificate{return Ok(Err(ReadFailure::PermissionDenied))}
 let(target,activation,transport_actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&original.route,&role,certificate,expected_revision)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let command=SourceAuthorityCommand{route:target,operation_id:original.operation_id.clone(),absolute_deadline:original.absolute_deadline,intent:original.intent.clone(),intent_sha256:original.intent_sha256,observed_at:observed,activation_version:activation,archive_evidence:None,transport_actor};
 if command.digest().map_err(err)?!=command.intent_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
 Ok(Ok(command))
}
fn select(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,original:&SourceAuthorityOriginal,certificate:[u8;32])->io::Result<Result<(SourceAuthorityCommand,ArchiveRoot,ArchiveLimits),ReadFailure>>{
 let command=match select_transport(inner,view,selected,cluster,group,applied,observed,original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let g=selected.generation;let membership=crate::codec::stored_from_library(&selected.applied.1);
 if !meta_state_machine::qualify_source_transport(view,g,applied,&command.route,&command.intent,&command.transport_actor,observed,membership,inner.apply_limits,inner.crypto_provider()?)?{return Ok(Err(ReadFailure::PermissionDenied))}
 let scope=SECURITY_SOURCE_PUBLICATION_SCOPE;
 let Some(raw)=view.read(Family::State,&state_model::receipt_budget_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("source receipt budget missing")};
 let(br,budget)=ReceiptBudget::decode(&raw).map_err(err)?;
 let Some(raw)=view.read(Family::State,&state_model::archive_retention_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("source archive policy missing")};
 let(pr,policy)=ArchiveRetentionPolicy::decode(&raw).map_err(err)?;let limits=policy.limits(&budget).map_err(err)?;
 let Some(raw)=view.read(Family::State,&state_model::archive_root_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("source archive root missing")};
 let(ar,archive)=ArchiveRoot::decode(&raw,limits).map_err(err)?;if [br,pr,ar].iter().any(|n|*n>applied.index)||policy.scope_id!=scope||archive.scope_id!=scope{return inner.corrupt("source archive selected mismatch")}
 Ok(Ok((command,archive,limits)))
}
fn known_receipt(inner:&Inner,view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId,command:&SourceAuthorityCommand,limits:ArchiveLimits)->io::Result<Result<Option<SourceAuthorityReceipt>,ReadFailure>>{
 let key=state_model::receipt_key(selected.generation,SECURITY_SOURCE_PUBLICATION_SCOPE,&command.operation_id).map_err(err)?;
 let Some(raw)=view.read(Family::Auxiliary,&key).map_err(err)?else{return Ok(Ok(None))};
 let value=state_model::decode_operation_receipt(&raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(err)?;
 if value.operation_id().map_err(err)?!=command.operation_id||value.applied_revision().map_err(err)?>applied.index{return inner.corrupt("source current receipt key/revision mismatch")}
 let OperationReceipt::SourceAuthority(receipt)=value else{return Ok(Err(ReadFailure::PermissionDenied))};
 if receipt.intent_sha256!=command.intent_sha256||receipt.absolute_deadline!=command.absolute_deadline||command.intent.require_outcome(&receipt.outcome).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
 Ok(Ok(Some(receipt)))
}
pub(crate) enum SourceAuthorityPrepared{Known(SourceAuthorityReceipt),New(SourceAuthorityCommand),Cold(SourceAuthorityOriginal),ColdTask{original:SourceAuthorityOriginal,request:meta_protocol::source_task_model::OriginalTaskSelectionRequest}}
pub(crate) enum SourceAuthorityResolved{Status(SourceAuthorityStatus),Cold(SourceAuthorityOriginal)}
fn source_root_route(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],applied:PersistedLogId)->io::Result<Option<MetaScopeRoute>>{
 let Some(directory)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(None)};
 if directory.state!=root_directory_model::RouteState::Active||directory.transfer_id.is_some(){return Ok(None)}
 Ok(Some(directory.binding().map_err(err)?))
}
fn transport_actor_cut(a:&SourceTransportActor,scope_route:MetaScopeRoute)->meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut{
 meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut{certificate_sha256:a.certificate_sha256,enrollment_revision:a.enrollment_revision,enrollment_sha256:a.enrollment_sha256,permanent_process_sha256:a.permanent_process_sha256,root_route:a.root_route.clone(),registry_route:a.registry_route.clone(),scope_route,coordinator:None}
}
fn root_actor_cut(a:&super::root_control_read::CurrentRootActor,scope_route:MetaScopeRoute)->meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut{
 meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut{certificate_sha256:a.enrollment.certificate_sha256,enrollment_revision:a.enrollment_revision,enrollment_sha256:a.enrollment_sha256,permanent_process_sha256:a.permanent_process_sha256,root_route:a.route.clone(),registry_route:a.route.clone(),scope_route,coordinator:None}
}
/// Exact cold-admission original actor selection for every SourceAuthority
/// receipt purpose. Only the selected current source/admin actor is returned.
#[allow(clippy::too_many_arguments)]
pub(super) fn select_cold_source_actor(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,route:&MetaScopeRoute,certificate:[u8;32],intent:&meta_protocol::receipt_admission_intent::ReceiptAdmissionIntent,mutation:bool)->io::Result<Result<meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut,ReadFailure>>{
 use meta_protocol::receipt_admission_intent::ReceiptAdmissionIntent as I;
 match intent{
  I::SourceAuthority{preimage,resolve}=>{
   if *resolve==mutation{return Ok(Err(ReadFailure::PermissionDenied))}
   if let meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(q)=&preimage.intent{
    if certificate!=q.administrator_certificate_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
    let Some(root)=source_root_route(inner,view,selected,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
    let(actor,_,_,_)=match super::source_bootstrap_read::select_pending_domain(inner,view,selected,cluster,group,applied,observed,&root,certificate,q.administrator_certificate_sha256,q.administrator_enrollment_revision,route,mutation,SECURITY_SOURCE_PUBLICATION_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
    return Ok(Ok(root_actor_cut(&actor,route.clone())))
   }
   let original=SourceAuthorityOriginal{route:route.clone(),operation_id:preimage.operation_id.clone(),absolute_deadline:preimage.absolute_deadline,intent_sha256:preimage.digest().map_err(err)?,intent:preimage.intent.clone(),archive_evidence:None};
   let(command,_,_)=match select(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   Ok(Ok(transport_actor_cut(&command.transport_actor,route.clone())))
  },
  I::SourceBootstrap{intent:bootstrap,resolve}=>{
   if *resolve==mutation{return Ok(Err(ReadFailure::PermissionDenied))}
   if &bootstrap.target_route!=route||certificate!=bootstrap.administrator_certificate{return Ok(Err(ReadFailure::PermissionDenied))}
   let Some(root)=source_root_route(inner,view,selected,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
   let(actor,_,_,_)=match super::source_bootstrap_read::select_pending_domain(inner,view,selected,cluster,group,applied,observed,&root,certificate,bootstrap.administrator_certificate,bootstrap.administrator_revision,&bootstrap.target_route,mutation,SECURITY_SOURCE_PUBLICATION_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   Ok(Ok(root_actor_cut(&actor,route.clone())))
  },
  I::SourceAuthorityHistory{read}=>{
   if mutation{return Ok(Err(ReadFailure::PermissionDenied))}
   let(_,_,transport)=match select_actor(inner,view,selected,cluster,group,applied,observed,route,&RootActorRole::AuthenticationIssuer,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   let membership=crate::codec::stored_from_library(&selected.applied.1);let provider=inner.crypto_provider()?;
   let result=match read{
    meta_protocol::source_sql_session_model::SqlSessionReceiptRead::Assignment(i)=>meta_state_machine::read_source_sql_session(view,selected.generation,applied,route,i,&transport,observed,membership,inner.apply_limits,provider,None)?,
    meta_protocol::source_sql_session_model::SqlSessionReceiptRead::Open(i)=>meta_state_machine::read_source_sql_open_receipt(view,selected.generation,applied,route,i,&transport,observed,membership,inner.apply_limits,provider,None)?,
   };
   let operation=read.operation_id().map_err(err)?;
   match result{
    meta_protocol::source_sql_session_model::SelectedSqlSessionRead::ArchiveRequired(op) if op==operation=>{},
    meta_protocol::source_sql_session_model::SelectedSqlSessionRead::Observed(_)|meta_protocol::source_sql_session_model::SelectedSqlSessionRead::Rejected(_)=>{},
    _=>return Ok(Err(ReadFailure::PermissionDenied)),
   }
   Ok(Ok(transport_actor_cut(&transport,route.clone())))
  },
  _=>Ok(Err(ReadFailure::PermissionDenied)),
 }
}
/// Provider reverse-authority actor check independent of an intent body. It
/// supports every exact active source role plus the pending admin bootstrap.
#[allow(clippy::too_many_arguments)]
pub(super) fn select_source_grant_actor(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,route:&MetaScopeRoute,certificate:[u8;32],role:&RootActorRole,expected_revision:u64)->io::Result<Result<meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut,ReadFailure>>{
 if certificate==[0;32]{return Ok(Err(ReadFailure::PermissionDenied))}
 match role{
  RootActorRole::Administrator=>{
   let Some(root)=source_root_route(inner,view,selected,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
   let(actor,_,_,_)=match super::source_bootstrap_read::select_pending_domain(inner,view,selected,cluster,group,applied,observed,&root,certificate,certificate,expected_revision,route,false,SECURITY_SOURCE_PUBLICATION_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   Ok(Ok(root_actor_cut(&actor,route.clone())))
  },
  RootActorRole::Coordinator|RootActorRole::Worker|RootActorRole::AuthenticationIssuer|RootActorRole::CatalogConfigProvider=>{
   let(_,_,transport)=match select_actor(inner,view,selected,cluster,group,applied,observed,route,role,certificate,Some(expected_revision))?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   Ok(Ok(transport_actor_cut(&transport,route.clone())))
  },
  _=>Ok(Err(ReadFailure::PermissionDenied)),
 }
}
/// Resolve exact hot/archived operation admission under one pinned selected
/// view. An empty committed archive yields its canonical empty admission
/// evidence; a nonempty archive requires supplied exact proof. Missing or
/// unverifiable proof is explicit not-admitted-unavailable, never a new op.
fn resolve_archive_admission(view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId,operation:&[u8],intent_sha256:[u8;32],
 archive:&ArchiveRoot,limits:ArchiveLimits,supplied:Option<&ArchiveAdmissionEvidence>)->io::Result<(AdmissionDecision,Option<ArchiveAdmissionEvidence>)>{
 let evidence=if archive.count==0{Some(archive.empty_admission_evidence(limits).map_err(err)?)}else{supplied.cloned()};
 let decision=meta_state_machine::decide_selected(view,selected.generation,applied.index,
  meta_state_machine::OperationIdentity{scope:SECURITY_SOURCE_PUBLICATION_SCOPE,operation,kind:ReceiptKind::SourceAuthority,intent_sha256},
  evidence.as_ref(),None)?;
 Ok((decision,evidence))
}
pub(crate) async fn prepare(root:&ActualRaft,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityPrepared,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(mut command,archive,limits)=match select(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  match known_receipt(inner,view,selected,applied,&command,limits)?{Ok(Some(r))=>return Ok(Ok(SourceAuthorityPrepared::Known(r))),Ok(None)=>(),Err(e)=>return Ok(Err(e))}
  if archive.count!=0&&original.archive_evidence.is_none(){return Ok(Ok(SourceAuthorityPrepared::Cold(original)))}
  let(decision,evidence)=resolve_archive_admission(view,&selected,applied,&command.operation_id,command.intent_sha256,&archive,limits,original.archive_evidence.as_ref())?;
  match decision{
   AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r))=>{
    if r.intent_sha256!=command.intent_sha256||r.absolute_deadline!=command.absolute_deadline||command.intent.require_outcome(&r.outcome).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
    return Ok(Ok(SourceAuthorityPrepared::Known(r)))
   },
   AdmissionDecision::ExactReplay(_)|AdmissionDecision::Conflict=>return Ok(Err(ReadFailure::PermissionDenied)),
   AdmissionDecision::NotAdmittedUnavailable=>return Ok(Err(ReadFailure::Unavailable)),
   AdmissionDecision::ProvenNewOperation=>{},
  }
  if !meta_state_machine::source_custody_completion(&command.intent){if let Err(e)=super::authority_read::require_live_ordinary_floor(inner,view,observed)?{return Ok(Err(e))}}
  let Some(evidence)=evidence else{return Ok(Err(ReadFailure::Unavailable))};
  command.archive_evidence=Some(evidence);
  if command.validate().is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok(SourceAuthorityPrepared::New(command)))
 }).await?;Ok(cut.value)
}
/// Preflight one exact original SourceAuthority task selection through the
/// same selected Coordinator actor, source state, receipt ledger and Raft
/// command path. The raw canonical request/seal/write-binding are verified
/// against current selected source/ACL/catalog/admission/worker/qualification
/// state before the deterministic Register action is submitted.
pub(crate) async fn prepare_original_task_registration(root:&ActualRaft,route:MetaScopeRoute,request:meta_protocol::source_task_model::OriginalTaskSelectionRequest,archive_evidence:Option<ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityPrepared,ReadFailure>{
 let absolute=deadline.absolute;
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if route.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE{return Ok(Err(ReadFailure::StaleRoute))}
  let(target,activation,transport_actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&route,&RootActorRole::Coordinator,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let g=selected.generation;
  let scope=SECURITY_SOURCE_PUBLICATION_SCOPE;
  let Some(raw)=view.read(Family::State,&state_model::receipt_budget_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("source receipt budget missing")};
  let(br,budget)=ReceiptBudget::decode(&raw).map_err(err)?;
  let Some(raw)=view.read(Family::State,&state_model::archive_retention_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("source archive policy missing")};
  let(pr,policy)=ArchiveRetentionPolicy::decode(&raw).map_err(err)?;let limits=policy.limits(&budget).map_err(err)?;
  let Some(raw)=view.read(Family::State,&state_model::archive_root_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("source archive root missing")};
  let(ar,archive)=ArchiveRoot::decode(&raw,limits).map_err(err)?;
  if [br,pr,ar].iter().any(|n|*n>applied.index)||policy.scope_id!=scope||archive.scope_id!=scope{return inner.corrupt("source archive selected mismatch")}
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  let prepared=match meta_state_machine::prepare_original_task_selection(view,g,applied,&target,&transport_actor,&request,observed,membership.clone(),inner.apply_limits,inner.crypto_provider()?)?{
   Some(v)=>v,None=>return Ok(Err(ReadFailure::PermissionDenied)),
  };
  let(plan,task)=prepared;
  let intent=SourceIntent::Task(meta_protocol::source_task_model::SourceTaskIntent{plan,
   accepted_actor_certificate_sha256:certificate,action:meta_protocol::source_task_model::SourceTaskAction::Register{task:Box::new(task)}});
  if intent.transport_subject().1!=certificate{return Ok(Err(ReadFailure::PermissionDenied))}
  let mut command=SourceAuthorityCommand{route:target,operation_id:request.operation_id.clone(),absolute_deadline:absolute,intent,
   intent_sha256:[0;32],observed_at:observed,activation_version:activation,archive_evidence:None,transport_actor};
  command.intent_sha256=match command.digest(){Ok(v)=>v,Err(_)=>return Ok(Err(ReadFailure::PermissionDenied))};
  if !meta_state_machine::qualify_source_transport(view,g,applied,&command.route,&command.intent,&command.transport_actor,observed,membership,inner.apply_limits,inner.crypto_provider()?)?{
   return Ok(Err(ReadFailure::PermissionDenied))
  }
  // The operation key commits to request bytes, not the mTLS caller. A
  // duplicate registration must pass the same current owner and Worker
  // selection as an archived replay before revealing a hot receipt.
  match known_receipt(inner,view,selected,applied,&command,limits)?{
   Ok(Some(receipt))=>return Ok(Ok(SourceAuthorityPrepared::Known(receipt))),
   Ok(None)=>(),
   Err(failure)=>return Ok(Err(failure)),
  }
  if archive.count!=0&&archive_evidence.is_none(){
   let original=SourceAuthorityOriginal{route:command.route.clone(),operation_id:command.operation_id.clone(),absolute_deadline:command.absolute_deadline,intent_sha256:command.intent_sha256,intent:command.intent.clone(),archive_evidence:None};
   return Ok(Ok(SourceAuthorityPrepared::ColdTask{original,request}))
  }
  let(decision,evidence)=resolve_archive_admission(view,&selected,applied,&command.operation_id,command.intent_sha256,&archive,limits,archive_evidence.as_ref())?;
  match decision{
   AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(receipt))=>{
    if !matches!(receipt.outcome,SourceOutcome::TaskProgress{action:5,..})||receipt.absolute_deadline!=absolute{return Ok(Err(ReadFailure::PermissionDenied))}
    return Ok(Ok(SourceAuthorityPrepared::Known(receipt)))
   },
   AdmissionDecision::ExactReplay(_)|AdmissionDecision::Conflict=>return Ok(Err(ReadFailure::PermissionDenied)),
   AdmissionDecision::NotAdmittedUnavailable=>return Ok(Err(ReadFailure::Unavailable)),
   AdmissionDecision::ProvenNewOperation=>{},
  }
  if !meta_state_machine::source_custody_completion(&command.intent){if let Err(e)=super::authority_read::require_live_ordinary_floor(inner,view,observed)?{return Ok(Err(e))}}
  let Some(evidence)=evidence else{return Ok(Err(ReadFailure::Unavailable))};
  command.archive_evidence=Some(evidence);
  if command.validate().is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok(SourceAuthorityPrepared::New(command)))
 }).await?;Ok(cut.value)
}
#[derive(Clone,Debug,Eq,PartialEq)]pub enum SourceAuthorityStatus{Receipt(SourceAuthorityReceipt),KnownMissing{applied:PersistedLogId,observed:InstantValue},Unavailable}
pub(crate) async fn resolve(root:&ActualRaft,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityResolved,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(command,archive,limits)=match select(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  match known_receipt(inner,view,selected,applied,&command,limits)?{
   Ok(Some(r))=>Ok(Ok(SourceAuthorityResolved::Status(SourceAuthorityStatus::Receipt(r)))),
   Ok(None)=>{
    if archive.count==0{return Ok(Ok(SourceAuthorityResolved::Status(SourceAuthorityStatus::KnownMissing{applied,observed})))}
    if original.archive_evidence.is_none(){return Ok(Ok(SourceAuthorityResolved::Cold(original)))}
    let(decision,_)=resolve_archive_admission(view,&selected,applied,&command.operation_id,command.intent_sha256,&archive,limits,original.archive_evidence.as_ref())?;
    match decision{
     AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r))=>{
      if r.intent_sha256!=command.intent_sha256||r.absolute_deadline!=command.absolute_deadline||command.intent.require_outcome(&r.outcome).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
      Ok(Ok(SourceAuthorityResolved::Status(SourceAuthorityStatus::Receipt(r))))
     },
     AdmissionDecision::ExactReplay(_)|AdmissionDecision::Conflict=>Ok(Err(ReadFailure::PermissionDenied)),
     AdmissionDecision::ProvenNewOperation=>Ok(Ok(SourceAuthorityResolved::Status(SourceAuthorityStatus::KnownMissing{applied,observed}))),
     AdmissionDecision::NotAdmittedUnavailable=>Ok(Ok(SourceAuthorityResolved::Status(SourceAuthorityStatus::Unavailable))),
    }
   },
   Err(e)=>Ok(Err(e))}
 }).await?;Ok(cut.value)
}

#[derive(Clone,Debug)]
pub struct SourceSelectedObservation<T>{pub route:MetaScopeRoute,pub applied:PersistedLogId,pub observed:InstantValue,pub revision:u64,pub value:T}
pub(crate) async fn read_catalog_config_transfer(root:&ActualRaft,original:SourceAuthorityOriginal,purpose:meta_protocol::source_catalog_model::CatalogConfigReadPurpose,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceSelectedObservation<meta_protocol::source_catalog_model::CatalogConfigTransfer>,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let command=match select_transport(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  let Some((revision,value))=meta_state_machine::read_catalog_config_transfer(view,selected.generation,applied,&command.route,&command.intent,purpose,&command.transport_actor,observed,membership,inner.apply_limits,inner.crypto_provider()?)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  Ok(Ok(SourceSelectedObservation{route:command.route,applied,observed,revision,value}))
 }).await?;Ok(cut.value)
}
pub(crate) async fn read_source_query_admission(root:&ActualRaft,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceSelectedObservation<meta_protocol::source_sql_session_model::OriginalQueryAdmission>,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let command=match select_transport(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  let Some((revision,value))=meta_state_machine::read_source_query_admission(view,selected.generation,applied,&command.route,&command.intent,&command.transport_actor,observed,membership,inner.apply_limits,inner.crypto_provider()?)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  Ok(Ok(SourceSelectedObservation{route:command.route,applied,observed,revision,value}))
 }).await?;Ok(cut.value)
}


#[derive(Clone,Debug)]pub struct CurrentSourceActorObservation{pub route:MetaScopeRoute,pub applied:PersistedLogId,pub observed:InstantValue,pub expires_at:InstantValue,pub role:RootActorRole,pub actor:SourceTransportActor}
pub(crate) async fn read_current_source_actor(root:&ActualRaft,route:MetaScopeRoute,role:RootActorRole,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentSourceActorObservation,ReadFailure>{
 if !matches!(role,RootActorRole::AuthenticationIssuer|RootActorRole::CatalogConfigProvider){return Err(ReadFailure::PermissionDenied)}
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(route,_,actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&route,&role,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let expires_at=deadline.absolute.min(state_model::plus_millis(deadline.start_wall,5000).map_err(err)?);
  if expires_at<=observed{return Ok(Err(ReadFailure::DeadlineExceeded))}
  Ok(Ok(CurrentSourceActorObservation{route,applied,observed,expires_at,role,actor}))
 }).await?;Ok(cut.value)
}


#[derive(Clone,Debug)]pub enum OriginalSqlSessionRead {
 Known(meta_protocol::source_sql_session_model::SqlSessionReadIntent),
 Open(meta_protocol::source_sql_session_model::SqlSessionOpenReadIntent),
}
#[derive(Clone,Debug)] pub enum SelectedSqlSessionObservation{
 Observed{selected:SourceSelectedObservation<meta_protocol::source_sql_session_model::SqlSessionReadObservation>,expires_at:InstantValue},
 Rejected(meta_protocol::source_sql_session_model::SqlSessionRejection),
}
#[derive(Clone,Debug)] pub(crate) enum SourceSqlSessionReadOutcome{
 Selected(SelectedSqlSessionObservation),
 Cold{route:MetaScopeRoute,intent:OriginalSqlSessionRead,operation_id:Vec<u8>},
}
#[derive(Clone, Debug)]
pub struct CoordinatorMetadataRead<T> {
    pub route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires_at: InstantValue,
    pub value: T,
}
pub type CatalogAclReadObservation = CoordinatorMetadataRead<meta_state_machine::EffectiveCatalogAcl>;
pub type ManagedIcebergCatalogReadObservation =
    CoordinatorMetadataRead<meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogRead>;

/// These reads can start new work and carry no proof of an existing execution.
/// Select the Ready process, current credential and domain rows on one ReadIndex
/// snapshot. A draining process may only finish explicitly existing work.
pub(super) async fn with_coordinator_metadata<T, F>(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    read: F,
) -> Result<CoordinatorMetadataRead<T>, ReadFailure>
where
    T: Send + 'static,
    F: FnOnce(&Inner, &ReadView<'_>, &Selected, PersistedLogId, InstantValue, &MetaScopeRoute,
        &SourceTransportActor) -> io::Result<Option<T>> + Send + 'static,
{
    use super::authority_read::coordinator_lease;
    use super::current_anchor_read::deadline_check;
    use meta_protocol::coordinator_model::CoordinatorPurpose;

    let cut = with_verified_view(root, deadline, clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let (target, _, transport, enrollment) = match select_enrolled_actor(
                inner, view, selected, cluster, group, applied, observed, &route,
                &RootActorRole::Coordinator, certificate, None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let lease = match coordinator_lease(
                inner, view, selected, applied, observed, &enrollment, transport.enrollment_revision,
                &transport.registry_route, &target, CoordinatorPurpose::NewQuery,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Ok(limit) = deadline.shorten_to(observed, lease.expires_at) else {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            };
            let Some(value) = read(inner, view, selected, applied, observed, &target, &transport)? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            Ok(Ok((target, value, limit)))
        },
    ).await?;
    let (route, value, limit) = cut.value;
    deadline_check(limit, clock.as_ref(), Some(cut.observed))?;
    Ok(CoordinatorMetadataRead {
        route, applied: cut.applied, observed: cut.observed, expires_at: limit.absolute, value,
    })
}

/// Exact current catalog/ACL observation for one authenticated Coordinator
/// actor and selected source snapshot. The authenticated TLS certificate is the
/// only actor identity; tenant/principal are SQL session values, never actor
/// credentials. Missing/inactive membership or stale ACL revision is denied.
pub(crate) async fn read_catalog_acl(root:&ActualRaft,route:MetaScopeRoute,tenant:String,principal:String,
 check:Option<meta_state_machine::CatalogAclCheck>,expected_authorization_revision:Option<u64>,certificate:[u8;32],
 deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CatalogAclReadObservation,ReadFailure>{
 with_coordinator_metadata(root,route,certificate,deadline,clock,move|inner,view,selected,applied,observed,target,transport_actor|{
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  meta_state_machine::read_catalog_acl(view,selected.generation,applied,target,&tenant,&principal,check.as_ref(),expected_authorization_revision,transport_actor,observed,membership,inner.apply_limits)
 }).await
}
/// Exact bounded current managed Iceberg namespace/table binding observation
/// for one authenticated Coordinator actor and selected source cut.
pub(crate) async fn read_managed_iceberg_catalog(root:&ActualRaft,route:MetaScopeRoute,tenant:String,principal:String,
 catalog:String,query:meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogQuery,certificate:[u8;32],
 deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<ManagedIcebergCatalogReadObservation,ReadFailure>{
 with_coordinator_metadata(root,route,certificate,deadline,clock,move|inner,view,selected,applied,observed,target,transport_actor|{
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  meta_state_machine::read_managed_iceberg_catalog(view,selected.generation,applied,target,&tenant,&principal,&catalog,&query,transport_actor,observed,membership,inner.apply_limits)
 }).await
}
/// Exact current FILE/Stage/storage-profile ACL observation for one authenticated
/// Coordinator actor and selected source snapshot. When tenant is absent, the
/// server resolves exactly one current membership for principal in that same
/// pinned snapshot; no caller-supplied tenant or role is trusted.
pub(crate) async fn read_file_acl(root:&ActualRaft,route:MetaScopeRoute,tenant:Option<String>,principal:String,
 check:Option<meta_state_machine::FileAclCheck>,expected_authorization_revision:Option<u64>,certificate:[u8;32],
 deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CatalogAclReadObservation,ReadFailure>{
 with_coordinator_metadata(root,route,certificate,deadline,clock,move|inner,view,selected,applied,observed,target,transport_actor|{
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  meta_state_machine::read_file_acl(view,selected.generation,applied,target,tenant.as_deref(),&principal,check.as_ref(),expected_authorization_revision,transport_actor,observed,membership,inner.apply_limits)
 }).await
}
pub(crate) async fn read_source_sql_session(root:&ActualRaft,route:MetaScopeRoute,intent:OriginalSqlSessionRead,archive_evidence:Option<ArchiveAdmissionEvidence>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceSqlSessionReadOutcome,ReadFailure>{
 use meta_protocol::source_sql_session_model::SelectedSqlSessionRead;
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(route,_,actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&route,&RootActorRole::AuthenticationIssuer,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  let result=match &intent{
   OriginalSqlSessionRead::Known(i)=>meta_state_machine::read_source_sql_session(view,selected.generation,applied,&route,i,&actor,observed,membership,inner.apply_limits,inner.crypto_provider()?,archive_evidence.as_ref())?,
   OriginalSqlSessionRead::Open(i)=>meta_state_machine::read_source_sql_open_receipt(view,selected.generation,applied,&route,i,&actor,observed,membership,inner.apply_limits,inner.crypto_provider()?,archive_evidence.as_ref())?,
  };
  match result{
   SelectedSqlSessionRead::Observed(value)=>{
    let expires_at=deadline.absolute.min(state_model::plus_millis(deadline.start_wall,5000).map_err(err)?).min(value.valid_through);
    if expires_at<=observed{return Ok(Err(ReadFailure::DeadlineExceeded))}
    Ok(Ok(SourceSqlSessionReadOutcome::Selected(SelectedSqlSessionObservation::Observed{selected:SourceSelectedObservation{route,applied,observed,revision:value.row_revision,value},expires_at})))
   },
   SelectedSqlSessionRead::Rejected(reason)=>Ok(Ok(SourceSqlSessionReadOutcome::Selected(SelectedSqlSessionObservation::Rejected(reason)))),
   SelectedSqlSessionRead::ArchiveRequired(operation_id)=>Ok(Ok(SourceSqlSessionReadOutcome::Cold{route,intent,operation_id})),
   SelectedSqlSessionRead::Unavailable=>Ok(Err(ReadFailure::PermissionDenied)),
  }
 }).await?;Ok(cut.value)
}
