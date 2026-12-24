//! Actual SourceAuthority preflight and status. A single selected current
//! co-located root/registry/source read, and the same state-owner transport
//! and original action qualification before any receipt disclosure.
use std::{io,sync::Arc};
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},source_publication_model::{SourceIntent,SourceAuthorityCommand,SourceAuthorityReceipt},source_transport_model::{SourceTransportActor,registry_scope},root_directory_model::{self,RootActorEnrollment,RootActorProcess,ROOT_DIRECTORY_SCOPE,SECURITY_SOURCE_PUBLICATION_SCOPE},state_model::{self,OperationReceipt,ReceiptBudget},storage_model::PersistedLogId,receipt_archive_model::{ArchiveRoot,ArchiveLimits,retention::ArchiveRetentionPolicy}};
use meta_storage::{ReadView,Family};
use super::{StateMachine,apply_core::{Inner,Selected},authority_read::{decode_scope,decode_group,exact_membership,require_ready_root},current_anchor_read::{with_verified_view,exact_scope,ReadFailure,TrustedReadClock},read_deadline::ReadDeadline};
type ActualRaft=openraft::Raft<crate::codec::MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceAuthorityOriginal{pub route:MetaScopeRoute,pub operation_id:Vec<u8>,pub absolute_deadline:InstantValue,pub intent_sha256:[u8;32],pub intent:SourceIntent}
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
fn select(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,original:&SourceAuthorityOriginal,certificate:[u8;32])->io::Result<Result<(SourceAuthorityCommand,ArchiveRoot,ArchiveLimits),ReadFailure>>{
 if original.route.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE{return Ok(Err(ReadFailure::StaleRoute))}
 if let Err(e)=require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
 let Some(raw)=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(err)?else{return inner.corrupt("source actor root marker missing")};
 let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
 if marker.retention_released.as_ref().is_none_or(|r|!r.released_at.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
 let Some(descriptor)=decode_group(inner,view,selected,group,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
 if let Err(e)=exact_membership(selected,&descriptor,cluster,group,applied){return Ok(Err(e))}
 let(root,_)=match selected_route(inner,view,selected,cluster,group,applied,observed,ROOT_DIRECTORY_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let(target,activation)=match selected_route(inner,view,selected,cluster,group,applied,observed,SECURITY_SOURCE_PUBLICATION_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};if target!=original.route{return Ok(Err(ReadFailure::StaleRoute))}
 let(role,expected_certificate,expected_revision)=original.intent.transport_subject();
 if certificate!=expected_certificate||certificate==[0;32]{return Ok(Err(ReadFailure::PermissionDenied))}
 let registry_id=registry_scope(&role).map_err(err)?;
 let(registry,_)=match selected_route(inner,view,selected,cluster,group,applied,observed,registry_id)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let g=selected.generation;
 let Some(actor_raw)=view.read(Family::State,&root_directory_model::actor_enrollment_key(g,certificate).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
 let(revision,actor)=RootActorEnrollment::decode(&actor_raw).map_err(err)?;if expected_revision.is_some_and(|r|r!=revision){return Ok(Err(ReadFailure::PermissionDenied))}
 let process=RootActorProcess::for_actor(&actor).map_err(err)?;
 let Some(process_raw)=view.read(Family::State,&process.key(g).map_err(err)?).map_err(err)?else{return inner.corrupt("source transport actual root actor process missing")};
 let Ok(transport_actor)=SourceTransportActor::from_selected(&role,root,registry,&target,certificate,&actor_raw,&process_raw,applied)else{return Ok(Err(ReadFailure::PermissionDenied))};
 let membership=crate::codec::stored_from_library(&selected.applied.1);
 if !meta_state_machine::qualify_source_transport(view,g,applied,&target,&original.intent,&transport_actor,observed,membership,inner.apply_limits,inner.crypto_provider()?)?{return Ok(Err(ReadFailure::PermissionDenied))}
 let command=SourceAuthorityCommand{route:target,operation_id:original.operation_id.clone(),absolute_deadline:original.absolute_deadline,intent:original.intent.clone(),intent_sha256:original.intent_sha256,observed_at:observed,activation_version:activation,archive_evidence:None,transport_actor};
 if command.digest().map_err(err)?!=command.intent_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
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
pub(crate) enum SourceAuthorityPrepared{Known(SourceAuthorityReceipt),New(SourceAuthorityCommand)}
pub(crate) async fn prepare(root:&ActualRaft,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityPrepared,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(mut command,archive,limits)=match select(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  match known_receipt(inner,view,selected,applied,&command,limits)?{Ok(Some(r))=>return Ok(Ok(SourceAuthorityPrepared::Known(r))),Ok(None)=>(),Err(e)=>return Ok(Err(e))}
  if !meta_state_machine::source_custody_completion(&command.intent){if let Err(e)=super::authority_read::require_live_ordinary_floor(inner,view,observed)?{return Ok(Err(e))}}
  if archive.count!=0{return Ok(Err(ReadFailure::Unavailable))}
  command.archive_evidence=Some(archive.empty_admission_evidence(limits).map_err(err)?);
  if command.validate().is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok(SourceAuthorityPrepared::New(command)))
 }).await?;Ok(cut.value)
}
#[derive(Clone,Debug,Eq,PartialEq)]pub enum SourceAuthorityStatus{Receipt(SourceAuthorityReceipt),KnownMissing{applied:PersistedLogId,observed:InstantValue},Unavailable}
pub(crate) async fn resolve(root:&ActualRaft,original:SourceAuthorityOriginal,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<SourceAuthorityStatus,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(command,archive,limits)=match select(inner,view,selected,cluster,group,applied,observed,&original,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  match known_receipt(inner,view,selected,applied,&command,limits)?{
   Ok(Some(r))=>Ok(Ok(SourceAuthorityStatus::Receipt(r))),
   Ok(None)=>Ok(Ok(if archive.count==0{SourceAuthorityStatus::KnownMissing{applied,observed}}else{SourceAuthorityStatus::Unavailable})),
   Err(e)=>Ok(Err(e))}
 }).await?;Ok(cut.value)
}
