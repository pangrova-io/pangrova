//! Root administrator-only group provisioning and exact operation resolution.
//! ReadIndex current root selection; a pending witness is never an active
//! directory route or general peer authorization.
use std::{io,sync::Arc};
use sha2::Digest;
use meta_protocol::{command_model::{InstantValue,MetaScopeRoute},group_provision_model::{RootGroupIntent,RootGroupAction,RootGroupReceipt,RootGroupOutcome,GroupProvisionWitness,PendingGroupProvision,group_provision_key,group_provision_range},root_directory_model::{self,RootActorRole,RootActorEnrollment,RootActorProcess,GroupDescriptor,ROOT_DIRECTORY_SCOPE},root_genesis::ROOT_GENESIS_KEY,state_model::{self,OperationReceipt},storage_model::PersistedLogId,receipt_archive_model::retention::ArchiveAdmissionEvidence};
use meta_storage::{ReadView,Family,ScanStart,StateFamily};
use super::{StateMachine,apply_core::{Inner,Selected},root_control_read::{load_root_actor,archive_cut,CurrentRootActor},current_anchor_read::{with_verified_view,ReadFailure,TrustedReadClock},read_deadline::ReadDeadline};
type ActualRaft=openraft::Raft<crate::codec::MetaConfig,StateMachine>;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn selected_administrator(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],applied:PersistedLogId,route:&MetaScopeRoute)->io::Result<Result<([u8;32],u64),ReadFailure>>{
 let(lo,hi)=root_directory_model::actor_enrollment_range(selected.generation).map_err(err)?;
 let max=root_directory_model::max_encoded_actor_bytes().map_err(err)?.checked_add(state_model::max_state_key_bytes()).ok_or_else(||err("actor enrollment scan bound overflow"))?;
 let mut cursor=view.state_cursor(StateFamily::State,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?;
 let mut seen=0usize;
 loop{
  let page=cursor.next_page(1,max).map_err(err)?;
  if page.records.is_empty()&&page.has_more{return Err(err("actor enrollment scan made no progress"))}
  for row in page.records{
   seen=seen.checked_add(1).ok_or_else(||err("actor enrollment scan count overflow"))?;
   if seen>inner.apply_limits.scan_records{return Err(err("actor enrollment scan exceeds configured bound"))}
   let(rev,actor)=RootActorEnrollment::decode(&row.value).map_err(|e|{inner.db.quarantine();err(e)})?;
   if actor.certificate_sha256==[0;32]{return inner.corrupt("actor enrollment scan zero certificate")}
   if root_directory_model::actor_enrollment_key(selected.generation,actor.certificate_sha256).map_err(err)?!=row.key||rev>applied.index{return inner.corrupt("actor enrollment scan key/revision mismatch")}
   if !actor.active||actor.role!=RootActorRole::Administrator||actor.cluster_incarnation!=cluster||actor.root_authority_epoch!=route.authority_epoch||actor.registry_authority_epoch!=route.authority_epoch||actor.allowed_scopes.as_slice()!=[ROOT_DIRECTORY_SCOPE.to_vec()]{continue}
   let process=RootActorProcess::for_actor(&actor).map_err(err)?;
   let Some(raw)=view.read(Family::State,&process.key(selected.generation).map_err(err)?).map_err(err)?else{continue};
   let(pr,index)=RootActorProcess::decode(&raw).map_err(err)?;
   if pr>applied.index||index!=process{return inner.corrupt("actor enrollment scan process index mismatch")}
   return Ok(Ok((actor.certificate_sha256,rev)))
  }
  if !page.has_more{break}
 }
 Ok(Err(ReadFailure::PermissionDenied))
}
#[derive(Clone,Debug)]
pub struct PendingRootGroupActivation{pub route:MetaScopeRoute,pub root_descriptor:GroupDescriptor,pub root_membership:PersistedLogId,pub root_applied:PersistedLogId,pub observed:InstantValue,pub pending:PendingGroupProvision,pub administrator_certificate:[u8;32],pub administrator_revision:u64}
pub(crate) async fn pending_activations(root:&ActualRaft,deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<Vec<PendingRootGroupActivation>,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=super::authority_read::require_ready_root(inner,view,selected,applied)?{return Ok(Err(e))}
  let Some(root_scope)=super::authority_read::decode_scope(inner,view,selected,ROOT_DIRECTORY_SCOPE,cluster,applied)?else{return Ok(Err(ReadFailure::Unavailable))};
  let root_route=root_scope.binding().map_err(err)?;
  if root_scope.state!=meta_protocol::root_directory_model::RouteState::Active||root_scope.transfer_id.is_some(){return Ok(Err(ReadFailure::Unavailable))}
  if let Err(e)=super::current_anchor_read::exact_scope(inner,view,selected,cluster,group,applied,observed,&root_route)?{return Ok(Err(e))}
  let Some(raw)=view.read(Family::State,&root_directory_model::group_key(selected.generation,group).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::Unavailable))};
  let(revision,root_descriptor)=GroupDescriptor::decode(&raw).map_err(err)?;
  if revision>applied.index||root_descriptor.cluster_incarnation!=cluster||root_descriptor.group_id!=group{return inner.corrupt("root group current descriptor identity mismatch")}
  if let Err(e)=super::authority_read::exact_membership(selected,&root_descriptor,cluster,group,applied){return Ok(Err(e))}
  let Some(marker_raw)=view.read(Family::HardState,ROOT_GENESIS_KEY).map_err(err)?else{return inner.corrupt("root group current genesis marker missing")};
  let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
  let(lo,hi)=group_provision_range(selected.generation).map_err(err)?;
  let max=GroupProvisionWitness::max_encoded_bytes().map_err(err)?.checked_add(state_model::max_state_key_bytes()).ok_or_else(||err("group witness scan bound overflow"))?;
  let mut cursor=view.state_cursor(StateFamily::State,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?;
  let mut pending=Vec::new();let mut seen=0usize;
  loop{
   let page=cursor.next_page(1,max).map_err(err)?;
   if page.records.is_empty()&&page.has_more{return Err(err("group witness scan made no progress"))}
   for row in page.records{
    seen=seen.checked_add(1).ok_or_else(||err("group witness scan count overflow"))?;
    if seen>inner.apply_limits.scan_records{return Err(err("group witness scan exceeds configured bound"))}
    let witness=GroupProvisionWitness::decode(&row.value).map_err(err)?;
    if group_provision_key(selected.generation,witness.group_id()).map_err(err)?!=row.key||!witness.revision().at_or_before(applied){return Err(err("group witness scan provenance differs"))}
    if let GroupProvisionWitness::Pending(p)=witness{pending.push(p)}
   }
   if !page.has_more{break}
  }
  if pending.is_empty(){return Ok(Ok(Vec::new()))}
  if marker.retention_released.as_ref().is_none_or(|r|!r.released_at.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
  let(archive,_)=archive_cut(inner,view,selected,applied)?;
  if archive.count!=0{return Ok(Err(ReadFailure::Unavailable))}
  let(administrator_certificate,administrator_revision)=match selected_administrator(inner,view,selected,cluster,applied,&root_route)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let root_membership=root_descriptor.membership_log_id;
  Ok(Ok(pending.into_iter().map(|pending|PendingRootGroupActivation{route:root_route.clone(),root_descriptor:root_descriptor.clone(),root_membership,root_applied:applied,observed,pending,administrator_certificate,administrator_revision}).collect()))
 }).await?;Ok(cut.value)
}
fn selected_root(inner:&Inner,view:&ReadView<'_>,selected:&Selected,cluster:&[u8],group:&[u8],applied:PersistedLogId,observed:InstantValue,route:&MetaScopeRoute,certificate:[u8;32])->io::Result<Result<(CurrentRootActor,meta_protocol::root_genesis::RootGenesisCommitment,GroupDescriptor,Vec<u8>),ReadFailure>>{
 let actor=match load_root_actor(inner,view,selected,cluster,group,applied,observed,route,certificate,RootActorRole::Administrator)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
 let Some(raw)=view.read(Family::HardState,ROOT_GENESIS_KEY).map_err(err)?else{return inner.corrupt("root group current genesis marker missing")};
 let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
 if marker.retention_released.as_ref().is_none_or(|r|!r.released_at.at_or_before(applied)){return Ok(Err(ReadFailure::Unavailable))}
 let Some(raw)=view.read(Family::State,&root_directory_model::group_key(selected.generation,group).map_err(err)?).map_err(err)?else{return inner.corrupt("root group current descriptor missing")};
 let(revision,descriptor)=GroupDescriptor::decode(&raw).map_err(err)?;
 if revision>applied.index||descriptor.group_id!=group||descriptor.cluster_incarnation!=cluster{return inner.corrupt("root group current descriptor identity mismatch")}
 Ok(Ok((actor,marker,descriptor,raw)))
}
fn selected_witness(inner:&Inner,view:&ReadView<'_>,selected:&Selected,group:&[u8],applied:PersistedLogId)->io::Result<Option<GroupProvisionWitness>>{
 let g=selected.generation;let raw=view.read(Family::State,&group_provision_key(g,group).map_err(err)?).map_err(err)?;
 let descriptor=view.read(Family::State,&root_directory_model::group_key(g,group).map_err(err)?).map_err(err)?;
 match(raw,descriptor){
 (None,None)=>Ok(None),
 (None,Some(_))=>inner.corrupt("nonroot directory descriptor without qualified original witness"),
 (Some(raw),descriptor)=>{let witness=GroupProvisionWitness::decode(&raw).map_err(err)?;
  if witness.group_id()!=group||!witness.revision().at_or_before(applied){return inner.corrupt("root group current witness mismatch")}
  match (&witness,descriptor){(GroupProvisionWitness::Pending(_),None)=>(),(GroupProvisionWitness::Qualified(q),Some(raw))=>{let(rev,d)=GroupDescriptor::decode(&raw).map_err(err)?;if rev>applied.index||q.require_descriptor(&d,applied).is_err(){return inner.corrupt("qualified group descriptor mismatch")}},_=>return inner.corrupt("root group witness/descriptor phase mismatch")}
  Ok(Some(witness))
 }}
}
fn receipt_matches(r:&RootGroupReceipt,intent:&RootGroupIntent)->bool{
 r.operation_id==intent.operation_id&&intent.digest()==Ok(r.intent_sha256)&&r.absolute_deadline==intent.absolute_deadline&&r.group_id==intent.group_id()&&matches!((&intent.action,r.outcome),(RootGroupAction::Provision(_),RootGroupOutcome::Provisioned)|(RootGroupAction::Refresh{..},RootGroupOutcome::Refreshed)|(RootGroupAction::Activate{..},RootGroupOutcome::Activated))
}
pub(crate) enum PreparedRootGroup{Known(RootGroupReceipt),New{activation:u64,observed:InstantValue,proof:ArchiveAdmissionEvidence}}
pub(crate) async fn prepare(root:&ActualRaft,route:MetaScopeRoute,intent:RootGroupIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<PreparedRootGroup,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(actor,marker,descriptor,root_raw)=match selected_root(inner,view,selected,cluster,group,applied,observed,&route,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  if intent.administrator_certificate!=certificate||intent.administrator_revision!=actor.enrollment_revision||intent.group_id()==group{return Ok(Err(ReadFailure::PermissionDenied))}
  let(archive,limits)=archive_cut(inner,view,selected,applied)?;
  let key=state_model::receipt_key(selected.generation,ROOT_DIRECTORY_SCOPE,&intent.operation_id).map_err(err)?;
  if let Some(raw)=view.read(Family::Auxiliary,&key).map_err(err)?{
   let value=state_model::decode_operation_receipt(&raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(err)?;
   if value.operation_id().map_err(err)?!=intent.operation_id||value.applied_revision().map_err(err)?>applied.index{return inner.corrupt("root group receipt key/revision mismatch")}
   let OperationReceipt::RootGroup(receipt)=value else{return Ok(Err(ReadFailure::PermissionDenied))};
   if !receipt_matches(&receipt,&intent){return Ok(Err(ReadFailure::PermissionDenied))}
   return Ok(Ok(PreparedRootGroup::Known(receipt)))
  }
  if archive.count!=0{return Ok(Err(ReadFailure::Unavailable))}
  let witness=selected_witness(inner,view,selected,intent.group_id(),applied)?;
  let provider=inner.crypto_provider()?;
  let valid=match(&intent.action,witness){
   (RootGroupAction::Provision(signed),None)=>signed.verify(marker.operator_signer_sha256,provider).is_ok()&&signed.manifest.require_current_root(&route,descriptor.membership_log_id,&root_raw,observed).is_ok()&&signed.manifest.expected_membership(inner.entry_limits.membership).is_ok(),
   (RootGroupAction::Refresh{authorization,..},Some(GroupProvisionWitness::Pending(p)))=>authorization.verify(marker.operator_signer_sha256,provider).is_ok()&&authorization.previous_authorization_sha256==p.authorization_sha256().map_err(err)?&&authorization.created==p.created&&authorization.current_root_route==route&&authorization.current_root_membership==descriptor.membership_log_id&&authorization.current_root_descriptor_sha256==<[u8;32]>::from(sha2::Sha256::digest(&root_raw))&&authorization.not_before<=observed&&observed<authorization.expires_at&&authorization.expires_at>p.expires_at(),
   (RootGroupAction::Activate{proof,..},Some(GroupProvisionWitness::Pending(p)))=>p.require_current_root(&route,descriptor.membership_log_id,&root_raw,observed).is_ok()&&proof.require(&p).is_ok(),
   _=>false};
  if !valid{return Ok(Err(ReadFailure::PermissionDenied))}
  let bound=meta_protocol::group_provision_model::root_group_command_required_bytes(limits.max_receipt_payload,limits.max_leaf_bytes).map_err(err)?;
  if bound>inner.entry_limits.max_command_bytes||bound.checked_add(37).is_none_or(|n|n>inner.entry_limits.max_entry_payload_bytes){return Ok(Err(ReadFailure::Unavailable))}
  Ok(Ok(PreparedRootGroup::New{activation:actor.activation_version,observed,proof:archive.empty_admission_evidence(limits).map_err(err)?}))
 }).await?;Ok(cut.value)
}
#[derive(Clone,Debug,Eq,PartialEq)]pub enum RootGroupStatus{Receipt(RootGroupReceipt),KnownMissing{applied:PersistedLogId},Unavailable}
pub(crate) async fn resolve(root:&ActualRaft,route:MetaScopeRoute,intent:RootGroupIntent,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<RootGroupStatus,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  let(actor,_,_,_)=match selected_root(inner,view,selected,cluster,group,applied,observed,&route,certificate)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  if intent.administrator_certificate!=certificate||intent.administrator_revision!=actor.enrollment_revision||intent.group_id()==group{return Ok(Err(ReadFailure::PermissionDenied))}
  let(archive,limits)=archive_cut(inner,view,selected,applied)?;let key=state_model::receipt_key(selected.generation,ROOT_DIRECTORY_SCOPE,&intent.operation_id).map_err(err)?;
  let Some(raw)=view.read(Family::Auxiliary,&key).map_err(err)?else{return Ok(Ok(if archive.count==0{RootGroupStatus::KnownMissing{applied}}else{RootGroupStatus::Unavailable}))};
  let value=state_model::decode_operation_receipt(&raw,limits.max_receipt_payload,limits.max_roster_anchors).map_err(err)?;
  if value.operation_id().map_err(err)?!=intent.operation_id||value.applied_revision().map_err(err)?>applied.index{return inner.corrupt("root group receipt selected key/revision mismatch")}
  let OperationReceipt::RootGroup(receipt)=value else{return Ok(Err(ReadFailure::PermissionDenied))};
  if !receipt_matches(&receipt,&intent){return Ok(Err(ReadFailure::PermissionDenied))}Ok(Ok(RootGroupStatus::Receipt(receipt)))
 }).await?;Ok(cut.value)
}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct RootGroupObservation{pub applied:PersistedLogId,pub observed:InstantValue,pub witness:Option<GroupProvisionWitness>}
pub(crate) async fn status(root:&ActualRaft,route:MetaScopeRoute,group_id:Vec<u8>,certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<RootGroupObservation,ReadFailure>{
 let cut=with_verified_view(root,deadline,clock,move|inner,view,selected,cluster,group,applied,observed|{
  if let Err(e)=selected_root(inner,view,selected,cluster,group,applied,observed,&route,certificate)?{return Ok(Err(e))}
  if group_id==group||group_provision_key(1,&group_id).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  Ok(Ok(RootGroupObservation{applied,observed,witness:selected_witness(inner,view,selected,&group_id,applied)?}))
 }).await?;Ok(cut.value)
}
