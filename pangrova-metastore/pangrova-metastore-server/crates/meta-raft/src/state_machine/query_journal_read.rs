//! Current selected QueryJournal reads. The original issuer and intended
//! provider are independently selected in one actual verified ReadIndex view.
use std::sync::Arc;
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},root_directory_model::RootActorRole,
 source_transport_model::SourceTransportActor,storage_model::PersistedLogId};
pub use meta_state_machine::JournalTransferReadPurpose;
pub use meta_state_machine::{QueryJournalAcceptanceReadIntent,QueryJournalAcceptanceObservation,SelectedQueryJournalAcceptance,
 QueryJournalAcceptedFrameIdentity,QueryJournalAcceptedFrameObservation,QueryJournalTransferReadIntent,QueryJournalTransferObservation};
use super::{StateMachine,source_authority_read::{select_actor,CurrentSourceActorObservation},
 current_anchor_read::{with_verified_view,ReadFailure,TrustedReadClock},read_deadline::ReadDeadline};
type ActualRaft=openraft::Raft<crate::codec::MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->std::io::Error{std::io::Error::other(e.to_string())}
#[derive(Clone,Debug)]
pub struct JournalReadCut<T>{pub applied:PersistedLogId,pub observed:InstantValue,pub expires:InstantValue,pub value:T}
fn expiry(deadline:ReadDeadline,observed:InstantValue,horizon:Option<InstantValue>)->Result<InstantValue,ReadFailure>{
 let end=deadline.absolute_deadline().min(meta_protocol::state_model::plus_millis(deadline.start_wall,5000).map_err(|_|ReadFailure::Unavailable)?);
 let end=horizon.map_or(end,|h|h.min(end));
 if observed>=end{return Err(ReadFailure::DeadlineExceeded)}Ok(end)
}
#[derive(Clone,Debug)]
pub struct SelectedJournalClaim{
 pub accepted:QueryJournalAcceptanceObservation,pub accepted_frame:QueryJournalAcceptedFrameObservation,
 pub terminal_frame:Option<QueryJournalAcceptedFrameObservation>,
}
#[derive(Clone,Debug)]
pub enum JournalAcceptanceRead{Selected(JournalReadCut<SelectedJournalClaim>),PendingHeld,Conflict,ReceiptExpired,Absent}
#[derive(Clone,Debug)]
pub struct JournalClaimIdentity{
 pub intent:QueryJournalAcceptanceReadIntent,pub issuer:SourceTransportActor,pub provider:SourceTransportActor,
 pub original_applied:PersistedLogId,pub original_observed:InstantValue,pub expires:InstantValue,
 pub accepted_frame:QueryJournalAcceptedFrameIdentity,pub terminal_frame:Option<QueryJournalAcceptedFrameIdentity>,
 pub original_replay_valid_through:Option<InstantValue>,
}
pub(crate) async fn read_acceptance(root:&ActualRaft,intent:QueryJournalAcceptanceReadIntent,certificate:[u8;32],provider_cert:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalAcceptanceRead,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(_,_,issuer)=match select_actor(inner,view,selected,cluster,group,applied,observed,&intent.source_route,&RootActorRole::AuthenticationIssuer,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let membership=crate::codec::stored_from_library(&selected.applied.1);let g=selected.generation;
  let crypto=inner.crypto_provider()?;
  let accepted=match meta_state_machine::read_query_journal_acceptance(view,g,applied,&intent,&issuer,observed,membership.clone(),inner.apply_limits,crypto)?{
   SelectedQueryJournalAcceptance::Accepted(v)=>v,
   SelectedQueryJournalAcceptance::PendingHeld=>return Ok(Ok(JournalAcceptanceRead::PendingHeld)),
   SelectedQueryJournalAcceptance::Conflict=>return Ok(Ok(JournalAcceptanceRead::Conflict)),
   SelectedQueryJournalAcceptance::ReceiptExpired=>return Ok(Ok(JournalAcceptanceRead::ReceiptExpired)),
   SelectedQueryJournalAcceptance::Absent=>return Ok(Ok(JournalAcceptanceRead::Absent)),
   SelectedQueryJournalAcceptance::Unavailable=>return Ok(Err(ReadFailure::PermissionDenied)),
  };
  let Some(accepted_frame)=meta_state_machine::read_query_journal_accepted_frame(view,g,applied,&intent,&issuer,provider_cert,false,None,observed,membership.clone(),inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let terminal_frame=if accepted.acceptance.terminal.is_some(){
   let Some(v)=meta_state_machine::read_query_journal_accepted_frame(view,g,applied,&intent,&issuer,provider_cert,true,None,observed,membership,inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};Some(v)
  }else{None};
  let expires=match expiry(deadline,observed,Some(accepted.valid_through)){Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  Ok(Ok(JournalAcceptanceRead::Selected(JournalReadCut{applied,observed,expires,value:SelectedJournalClaim{accepted,accepted_frame,terminal_frame}})))
 }).await?;Ok(cut.value)
}
pub(crate) async fn redeem(root:&ActualRaft,claim:JournalClaimIdentity,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalReadCut<SelectedJournalClaim>,ReadFailure>{
 if certificate!=claim.provider.certificate_sha256{return Err(ReadFailure::PermissionDenied)}
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if !claim.original_applied.at_or_before(applied)||observed<claim.original_observed||observed>=claim.expires{return Ok(Err(ReadFailure::PermissionDenied))}
  let(_,_,issuer)=match select_actor(inner,view,selected,cluster,group,applied,observed,&claim.intent.source_route,&RootActorRole::AuthenticationIssuer,claim.issuer.certificate_sha256,Some(claim.issuer.enrollment_revision))?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  if issuer!=claim.issuer{return Ok(Err(ReadFailure::PermissionDenied))}
  let membership=crate::codec::stored_from_library(&selected.applied.1);let g=selected.generation;let crypto=inner.crypto_provider()?;
  let SelectedQueryJournalAcceptance::Accepted(accepted)=meta_state_machine::read_query_journal_acceptance(view,g,applied,&claim.intent,&issuer,observed,membership.clone(),inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  if accepted.original_replay_valid_through!=claim.original_replay_valid_through||accepted.acceptance.terminal.is_some()!=claim.terminal_frame.is_some(){return Ok(Err(ReadFailure::PermissionDenied))}
  let Some(accepted_frame)=meta_state_machine::read_query_journal_accepted_frame(view,g,applied,&claim.intent,&issuer,certificate,false,Some((&claim.accepted_frame,&claim.provider)),observed,membership.clone(),inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let terminal_frame=if let Some(expected)=&claim.terminal_frame{
   let Some(v)=meta_state_machine::read_query_journal_accepted_frame(view,g,applied,&claim.intent,&issuer,certificate,true,Some((expected,&claim.provider)),observed,membership,inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};Some(v)
  }else{None};
  let expires=match expiry(deadline,observed,Some(accepted.valid_through.min(claim.expires))){Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  Ok(Ok(JournalReadCut{applied,observed,expires,value:SelectedJournalClaim{accepted,accepted_frame,terminal_frame}}))
 }).await?;Ok(cut.value)
}
pub(crate) async fn read_transfer(root:&ActualRaft,intent:QueryJournalTransferReadIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<JournalReadCut<QueryJournalTransferObservation>,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(_,_,root_actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&intent.route,&RootActorRole::QueryJournalProvider,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let g=selected.generation;let membership=crate::codec::stored_from_library(&selected.applied.1);let crypto=inner.crypto_provider()?;
  let Some(actor)=meta_state_machine::read_current_query_journal_provider_actor(view,g,applied,&intent.route,certificate,observed,membership.clone(),inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  if actor!=root_actor{return Ok(Err(ReadFailure::PermissionDenied))}
  let Some(value)=meta_state_machine::read_query_journal_transfer(view,g,applied,&intent,&actor,observed,membership,inner.apply_limits,crypto)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let expires=match expiry(deadline,observed,value.valid_through){Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  Ok(Ok(JournalReadCut{applied,observed,expires,value}))
 }).await?;Ok(cut.value)
}
pub(crate) async fn read_provider(root:&ActualRaft,route:MetaScopeRoute,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<CurrentSourceActorObservation,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(_,_,root_actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&route,&RootActorRole::QueryJournalProvider,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  let Some(actor)=meta_state_machine::read_current_query_journal_provider_actor(view,selected.generation,applied,&route,certificate,observed,membership,inner.apply_limits,inner.crypto_provider()?)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  if actor!=root_actor{return Ok(Err(ReadFailure::PermissionDenied))}
  let expires_at=match expiry(deadline,observed,None){Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  Ok(Ok(CurrentSourceActorObservation{route,applied,observed,expires_at,role:RootActorRole::QueryJournalProvider,actor}))
 }).await?;Ok(cut.value)
}

use meta_protocol::{query_journal_command::{QueryJournalCommand,QueryJournalIntent,QueryJournalReceipt,JournalTransportRole},
 receipt_archive_model::{ArchiveRoot,ArchiveLimits,retention::ArchiveRetentionPolicy},
 root_directory_model::{EXECUTION_OWNER_SCOPE,ROOT_DIRECTORY_SCOPE},state_model::{self,OperationReceipt,ReceiptBudget}};
use meta_storage::{Family,ReadView};
use super::{apply_core::{Inner,Selected},authority_read::decode_scope,source_bootstrap_read::select_pending_domain};
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct QueryJournalOriginal{pub route:MetaScopeRoute,pub intent:QueryJournalIntent,pub operation_id:Vec<u8>,pub intent_sha256:[u8;32],pub absolute_deadline:InstantValue}
fn selected_archive(inner:&Inner,view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId)->std::io::Result<(ArchiveRoot,ArchiveLimits)>{
 let g=selected.generation;let scope=EXECUTION_OWNER_SCOPE;
 let Some(raw)=view.read(Family::State,&state_model::receipt_budget_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("journal receipt budget absent")};
 let(br,budget)=ReceiptBudget::decode(&raw).map_err(err)?;
 let Some(raw)=view.read(Family::State,&state_model::archive_retention_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("journal archive policy absent")};
 let(pr,policy)=ArchiveRetentionPolicy::decode(&raw).map_err(err)?;let limits=policy.limits(&budget).map_err(err)?;
 let Some(raw)=view.read(Family::State,&state_model::archive_root_key(g,scope).map_err(err)?).map_err(err)?else{return inner.corrupt("journal archive root absent")};
 let(ar,archive)=ArchiveRoot::decode(&raw,limits).map_err(err)?;
 if [br,pr,ar].iter().any(|n|*n>applied.index)||policy.scope_id!=scope||archive.scope_id!=scope{return inner.corrupt("journal archive selected mismatch")}
 Ok((archive,limits))
}
pub(super) fn select_command(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,original:&QueryJournalOriginal,certificate:[u8;32],pending_only:bool)->std::io::Result<Result<(QueryJournalCommand,ArchiveRoot,ArchiveLimits),ReadFailure>>{
 if original.route.scope_id!=EXECUTION_OWNER_SCOPE{return Ok(Err(ReadFailure::StaleRoute))}
 let(role,cert,revision)=original.intent.transport_subject();
 if cert!=certificate{return Ok(Err(ReadFailure::PermissionDenied))}
 let (activation,transport,archive,limits)=match role{
  JournalTransportRole::Administrator=>{
   let Some(root)=decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::StaleRoute))};
   let root_route=root.binding().map_err(err)?;
   let(actor,archive,limits,activation)=match select_pending_domain(inner,view,selected,cluster,group,applied,observed,&root_route,certificate,cert,revision,&original.route,pending_only,EXECUTION_OWNER_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   let transport=SourceTransportActor{certificate_sha256:certificate,enrollment_revision:actor.enrollment_revision,enrollment_sha256:actor.enrollment_sha256,permanent_process_sha256:actor.permanent_process_sha256,root_route:actor.route.clone(),registry_route:actor.route};
   (activation,transport,archive,limits)
  }
  role=>{
   let role=match role{JournalTransportRole::Coordinator=>RootActorRole::Coordinator,JournalTransportRole::JournalProvider=>RootActorRole::QueryJournalProvider,JournalTransportRole::Administrator=>unreachable!()};
   let(_,activation,transport)=match select_actor(inner,view,selected,cluster,group,applied,observed,&original.route,&role,certificate,Some(revision))?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   let(archive,limits)=selected_archive(inner,view,selected,applied)?;(activation,transport,archive,limits)
  }
 };
 let command=QueryJournalCommand{route:original.route.clone(),intent:original.intent.clone(),operation_id:original.operation_id.clone(),intent_sha256:original.intent_sha256,absolute_deadline:original.absolute_deadline,observed_at:observed,activation_version:activation,transport,archive_evidence:None};
 if command.validate().is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
 if !matches!(command.intent,QueryJournalIntent::QualifyProvider{..}){
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  if !meta_state_machine::qualify_query_journal_transport(view,selected.generation,applied,&command,membership,inner.apply_limits,inner.crypto_provider()?)?{return Ok(Err(ReadFailure::PermissionDenied))}
 }
 Ok(Ok((command,archive,limits)))
}
/// Same selected original role/owner validation as prepare/resolve. The
/// archived body never authorizes a new provider START or other effect.
#[allow(clippy::too_many_arguments)]
pub(super) fn select_cold_journal_actor(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,route:&MetaScopeRoute,certificate:[u8;32],intent:&meta_protocol::receipt_admission_intent::ReceiptAdmissionIntent,mutation:bool)->std::io::Result<Result<meta_protocol::receipt_admission_intent::ReceiptAdmissionActorCut,ReadFailure>>{
 use meta_protocol::receipt_admission_intent::{ReceiptAdmissionActorCut,ReceiptAdmissionIntent};
 let ReceiptAdmissionIntent::QueryJournal{intent:body,absolute_deadline,resolve}=intent else{return Ok(Err(ReadFailure::PermissionDenied))};
 if *resolve==mutation{return Ok(Err(ReadFailure::PermissionDenied))}
 let original=QueryJournalOriginal{route:route.clone(),intent:body.clone(),operation_id:body.operation_id().map_err(err)?,intent_sha256:QueryJournalCommand::intent_digest(body,*absolute_deadline).map_err(err)?,absolute_deadline:*absolute_deadline};
 let(command,_,_)=match select_command(inner,view,selected,cluster,group,applied,observed,&original,certificate,mutation)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 if mutation&&!command.intent.custody_only(){if let Err(e)=super::authority_read::require_live_ordinary_floor(inner,view,observed)?{return Ok(Err(e))}}
 let a=command.transport;
 Ok(Ok(ReceiptAdmissionActorCut{certificate_sha256:a.certificate_sha256,enrollment_revision:a.enrollment_revision,enrollment_sha256:a.enrollment_sha256,permanent_process_sha256:a.permanent_process_sha256,root_route:a.root_route,registry_route:a.registry_route,scope_route:route.clone(),coordinator:None}))
}
fn known_receipt(inner:&Inner,view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId,command:&QueryJournalCommand,limits:ArchiveLimits)->std::io::Result<Result<Option<QueryJournalReceipt>,ReadFailure>>{
 let key=state_model::receipt_key(selected.generation,EXECUTION_OWNER_SCOPE,&command.operation_id).map_err(err)?;
 let Some(raw)=view.read(Family::Auxiliary,&key).map_err(err)?else{return Ok(Ok(None))};
 let value=state_model::decode_operation_receipt(&raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(err)?;
 if value.operation_id().map_err(err)?!=command.operation_id||value.applied_revision().map_err(err)?>applied.index{return inner.corrupt("journal selected receipt key/revision mismatch")}
 let OperationReceipt::QueryJournal(r)=value else{return Ok(Err(ReadFailure::PermissionDenied))};
 if r.intent_sha256!=command.intent_sha256||r.absolute_deadline!=command.absolute_deadline||command.intent.require_outcome(&r.outcome).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
 if let QueryJournalIntent::QualifyProvider{scope_policy_sha256,..}=&command.intent{
  if !matches!(&r.outcome,meta_protocol::query_journal_command::QueryJournalOutcome::Qualified{policy_sha256,..} if policy_sha256==scope_policy_sha256){return Ok(Err(ReadFailure::PermissionDenied))}
 }
 Ok(Ok(Some(r)))
}
fn require_new_qualification(inner:&Inner,view:&ReadView<'_>,selected:&Selected,applied:PersistedLogId,command:&QueryJournalCommand)->std::io::Result<bool>{
 use meta_protocol::{floor_advance::GroupRecoveryPending,root_scope_model::scope_recovery_pending_key,query_journal_provider::{query_journal_provider_key,QueryJournalProviderAuthority}};
 let QueryJournalIntent::QualifyProvider{scope_policy_sha256,created,evidence,..}=&command.intent else{return Ok(false)};
 let g=selected.generation;
 let Some(raw)=view.read(Family::State,&scope_recovery_pending_key(g).map_err(err)?).map_err(err)?else{return Ok(false)};
 let GroupRecoveryPending::ScopeProvision(pending)=GroupRecoveryPending::decode(&raw).map_err(err)?else{return Ok(false)};
 if pending.route!=command.route||pending.created!=*created||!created.at_or_before(applied){return Ok(false)}
 let Some(raw)=view.read(Family::State,&query_journal_provider_key(g).map_err(err)?).map_err(err)?else{return Ok(false)};
 let(pr,policy)=QueryJournalProviderAuthority::decode(&raw).map_err(err)?;
 Ok(pr<=applied.index&&policy.scope_policy_sha256==*scope_policy_sha256&&policy.qualify(*scope_policy_sha256,evidence.clone(),inner.crypto_provider()?).is_ok())
}
pub(crate) enum QueryJournalPrepared{Known(QueryJournalReceipt),New(QueryJournalCommand),Cold(QueryJournalCommand)}
pub(crate) async fn prepare(root:&ActualRaft,original:QueryJournalOriginal,certificate:[u8;32],cold:Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<QueryJournalPrepared,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(mut command,archive,limits)=match select_command(inner,view,selected,cluster,group,applied,observed,&original,certificate,true)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  match known_receipt(inner,view,selected,applied,&command,limits)?{Ok(Some(r))=>return Ok(Ok(QueryJournalPrepared::Known(r))),Ok(None)=>(),Err(e)=>return Ok(Err(e))}
  if observed>=command.absolute_deadline{return Ok(Err(ReadFailure::Unavailable))}
  if matches!(&command.intent,QueryJournalIntent::QualifyProvider{..}){
   if !require_new_qualification(inner,view,selected,applied,&command)?{return Ok(Err(ReadFailure::PermissionDenied))}
  }else if !command.intent.custody_only(){
   if let Err(e)=super::authority_read::require_live_ordinary_floor(inner,view,observed)?{return Ok(Err(e))}
  }
  if archive.count!=0&&cold.is_none(){return Ok(Ok(QueryJournalPrepared::Cold(command)))}
  if let Some(evidence)=cold.as_ref(){
   use meta_protocol::receipt_archive_model::retention::{resolve_admission,AdmissionDecision};
   let proof=evidence.decode_for_policy(limits).map_err(err)?;
   if !matches!(resolve_admission(&archive,&command.route.scope_id,&command.operation_id,meta_protocol::receipt_archive_model::ReceiptKind::QueryJournal,command.intent_sha256,None,Some(&proof),limits),Ok(AdmissionDecision::ProvenNewOperation)){return Ok(Err(ReadFailure::PermissionDenied))}
  }
  if let QueryJournalIntent::Start{selector,terminal,..}=&command.intent{
   let intent=QueryJournalTransferReadIntent{route:command.route.clone(),selector:selector.clone(),terminal:*terminal,purpose:meta_state_machine::JournalTransferReadPurpose::LiveOriginalOwner};
   if !meta_state_machine::qualify_query_journal_start(view,selected.generation,applied,&intent,&command.transport,observed,command.absolute_deadline,crate::codec::stored_from_library(&selected.applied.1),inner.apply_limits,inner.crypto_provider()?)?{return Ok(Err(ReadFailure::PermissionDenied))}
  }
  command.archive_evidence=match cold{Some(evidence)=>Some(evidence),None=>Some(archive.empty_admission_evidence(limits).map_err(err)?)};
  Ok(Ok(QueryJournalPrepared::New(command)))
 }).await?;Ok(cut.value)
}
pub(crate) enum QueryJournalResolve{Known(QueryJournalReceipt),Cold,Missing}
pub(crate) async fn resolve(root:&ActualRaft,original:QueryJournalOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<QueryJournalResolve,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(command,archive,limits)=match select_command(inner,view,selected,cluster,group,applied,observed,&original,certificate,false)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  match known_receipt(inner,view,selected,applied,&command,limits)?{Ok(Some(r))=>Ok(Ok(QueryJournalResolve::Known(r))),Ok(None)=>Ok(Ok(if archive.count==0{QueryJournalResolve::Missing}else{QueryJournalResolve::Cold})),Err(e)=>Ok(Err(e))}
 }).await?;Ok(cut.value)
}
