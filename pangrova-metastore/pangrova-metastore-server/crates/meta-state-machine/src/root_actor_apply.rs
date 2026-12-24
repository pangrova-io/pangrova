//! One deterministic original root actor mutation. Same selected root state,
//! exact current administrator authorization, archive/receipt and quota batch.
use meta_protocol::{command_model::TypedResponse,root_actor_command::{RootActorCommand,RootActorChange,RootActorReceipt,RootActorRejection},root_directory_model::{self,RootActorEnrollment,RootActorRole,RootActorProcess,DirectoryBudget,ScopeRoute,ROOT_DIRECTORY_SCOPE},state_model::{self,ReceiptBudget,OperationReceipt},receipt_archive_model::{ReceiptKind,retention::AdmissionDecision}};
use meta_storage::{ReadView,AtomicBatch,Family};
use std::io;
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}
fn need(view:&ReadView<'_>,family:Family,key:&[u8])->io::Result<Vec<u8>>{view.read(family,key).map_err(err)?.ok_or_else(||err("root actor authority missing required state"))}
fn prior(rev:u64,previous:u64)->io::Result<()>{if rev>previous{return Err(err("root actor record exceeds selected applied boundary"))}Ok(())}
pub fn stage_root_actor(view:&ReadView<'_>,g:u64,previous:Option<meta_protocol::storage_model::PersistedLogId>,revision:u64,cmd:&RootActorCommand,batch:&mut AtomicBatch)->io::Result<TypedResponse>{
 cmd.validate().map_err(err)?;
 let op=&cmd.intent.operation_id;let digest=cmd.intent_sha256;let deadline=cmd.intent.absolute_deadline;
 let reject=|reason|TypedResponse::RootActorRejected{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision,reason};

 let current=match super::root_admin_apply::authorize(view,g,previous,&cmd.route,cmd.activation_version,cmd.intent.administrator_certificate,cmd.intent.administrator_revision,cmd.observed_at,batch)?{Ok(v)=>v,Err(reason)=>return Ok(reject(reason))};
 let super::root_admin_apply::CurrentRootAdmin{previous:prev,route,clock_key,clock_raw,..}=current;
 let decision=super::archive_admission_apply::decide_selected(view,g,prev,super::archive_admission_apply::OperationIdentity{scope:ROOT_DIRECTORY_SCOPE,operation:op,kind:ReceiptKind::RootActor,intent_sha256:digest},cmd.archive_evidence.as_ref(),Some(batch))?;
 match decision{
  AdmissionDecision::ExactReplay(OperationReceipt::RootActor(r))=>{
   if r.absolute_deadline!=deadline||r.certificate!=cmd.intent.change.target()||r.active!=matches!(&cmd.intent.change,RootActorChange::Enroll(_)){return Err(err("exact root actor replay changed original intent"))}return Ok(TypedResponse::RootActor(r))
  }
  AdmissionDecision::ExactReplay(_)=>return Err(err("archive root actor replay changed intent kind")),
  AdmissionDecision::Conflict=>return Ok(reject(RootActorRejection::Conflict)),
  AdmissionDecision::NotAdmittedUnavailable=>return Ok(TypedResponse::ArchiveUnavailable{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision}),
  AdmissionDecision::ProvenNewOperation=>(),
 }
 batch.compare(Family::State,&clock_key,Some(&clock_raw)).map_err(err)?;
 let target_key=root_directory_model::actor_enrollment_key(g,cmd.intent.change.target()).map_err(err)?;
 let target_raw=view.read(Family::State,&target_key).map_err(err)?;
 batch.compare(Family::State,&target_key,target_raw.as_deref()).map_err(err)?;
 let mut new_process=None;
 let marker_raw=need(view,Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY)?;
 let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
 if marker.retention_released.is_none(){
  // Only the initial root backup provider credential may be enrolled or
  // revoked before genuine all-voter recovery release. The same root admin
  // gate already owns the exact marker preimage. No general actor growth
  // consumes bootstrap-reserved log capacity.
  let backup=match &cmd.intent.change{RootActorChange::Enroll(a)=>a.role==RootActorRole::BackupProvider,RootActorChange::Revoke{..}=>match target_raw.as_ref(){Some(raw)=>RootActorEnrollment::decode(raw).map_err(err)?.1.role==RootActorRole::BackupProvider,None=>false}};
  if !backup{return Ok(reject(RootActorRejection::PermissionDenied))}
 }
 let next=match &cmd.intent.change{
  RootActorChange::Enroll(actor)=>{
   if target_raw.is_some()||actor.cluster_incarnation!=route.cluster_incarnation||actor.root_authority_epoch!=route.authority_epoch{return Ok(reject(RootActorRejection::Conflict))}
   let scope=match actor.role{RootActorRole::Coordinator=>meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE,RootActorRole::Worker=>meta_protocol::worker_model::WORKER_REGISTRY_SCOPE,RootActorRole::Administrator|RootActorRole::BackupProvider=>ROOT_DIRECTORY_SCOPE,RootActorRole::AuthenticationIssuer=>root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE};
   let registry_key=root_directory_model::scope_key(g,scope).map_err(err)?;
   let Some(registry_raw)=view.read(Family::State,&registry_key).map_err(err)?else{return Ok(reject(RootActorRejection::StaleRoute))};
   let registry=ScopeRoute::decode(&registry_raw).map_err(err)?;prior(registry.directory_revision,prev)?;
   if registry.cluster_incarnation!=route.cluster_incarnation||registry.stable_scope_id!=scope||registry.authority_epoch!=actor.registry_authority_epoch||!registry.permits_ordinary(&registry.binding().map_err(err)?).map_err(err)?{return Ok(reject(RootActorRejection::StaleRoute))}
   if scope!=ROOT_DIRECTORY_SCOPE{batch.compare(Family::State,&registry_key,Some(&registry_raw)).map_err(err)?;}
   if matches!(actor.role,RootActorRole::Worker|RootActorRole::AuthenticationIssuer|RootActorRole::BackupProvider)&&actor.allowed_scopes.as_slice()!=[scope.to_vec()]||actor.role==RootActorRole::Administrator&&actor.allowed_scopes.binary_search(&ROOT_DIRECTORY_SCOPE.to_vec()).is_err(){return Ok(reject(RootActorRejection::PermissionDenied))}
   for scope_id in &actor.allowed_scopes{
    if scope_id==ROOT_DIRECTORY_SCOPE||scope_id.as_slice()==scope{continue}
    let key=root_directory_model::scope_key(g,scope_id).map_err(err)?;
    let Some(raw)=view.read(Family::State,&key).map_err(err)?else{return Ok(reject(RootActorRejection::StaleRoute))};
    let row=ScopeRoute::decode(&raw).map_err(err)?;prior(row.directory_revision,prev)?;
    if row.stable_scope_id!=*scope_id||row.cluster_incarnation!=route.cluster_incarnation||!row.permits_ordinary(&row.binding().map_err(err)?).map_err(err)?{return Ok(reject(RootActorRejection::StaleRoute))}
    batch.compare(Family::State,&key,Some(&raw)).map_err(err)?;
   }
   let process=RootActorProcess::for_actor(actor).map_err(err)?;let key=process.key(g).map_err(err)?;
   let existing=view.read(Family::State,&key).map_err(err)?;batch.compare(Family::State,&key,existing.as_deref()).map_err(err)?;
   if existing.is_some(){return Ok(reject(RootActorRejection::Conflict))}
   new_process=Some((key,process.encode(revision).map_err(err)?));
   actor.clone()
  }
  RootActorChange::Revoke{certificate,expected_revision}=>{
   let Some(raw)=&target_raw else{return Ok(reject(RootActorRejection::Conflict))};
   let(rev,mut current)=RootActorEnrollment::decode(raw).map_err(err)?;prior(rev,prev)?;
   if current.certificate_sha256!=*certificate{return Err(err("root actor target key mismatch"))}
   if rev!=*expected_revision||!current.active{return Ok(reject(RootActorRejection::Conflict))}
   let process=RootActorProcess::for_actor(&current).map_err(err)?;let key=process.key(g).map_err(err)?;
   let raw=need(view,Family::State,&key)?;let(rev,index)=RootActorProcess::decode(&raw).map_err(err)?;prior(rev,prev)?;
   if index!=process{return Err(err("root actor process index mismatch"))}batch.compare(Family::State,&key,Some(&raw)).map_err(err)?;
   current.active=false;current
  }
 };
 let bytes=next.encode(revision).map_err(err)?;
 let directory_budget_key=root_directory_model::directory_budget_key(g).map_err(err)?;
 let directory_budget_raw=need(view,Family::State,&directory_budget_key)?;let(br,mut budget)=DirectoryBudget::decode(&directory_budget_raw).map_err(err)?;prior(br,prev)?;
 batch.compare(Family::State,&directory_budget_key,Some(&directory_budget_raw)).map_err(err)?;
 if target_raw.is_none(){budget.actors=budget.actors.checked_add(1).ok_or_else(||err("root actor count overflow"))?;budget.bytes=budget.bytes.checked_add(u64::try_from(target_key.len()).map_err(err)?).ok_or_else(||err("root actor key occupancy overflow"))?;}
 else{budget.bytes=budget.bytes.checked_sub(u64::try_from(target_raw.as_ref().unwrap().len()).map_err(err)?).ok_or_else(||err("root actor old occupancy underflow"))?;}
 budget.bytes=budget.bytes.checked_add(u64::try_from(bytes.len()).map_err(err)?).ok_or_else(||err("root actor value occupancy overflow"))?;
 if let Some((key,value))=&new_process{budget.bytes=budget.bytes.checked_add(u64::try_from(key.len().checked_add(value.len()).ok_or_else(||err("root actor process occupancy overflow"))?).map_err(err)?).ok_or_else(||err("root actor process occupancy overflow"))?;}
 if budget.actors>budget.max_actors||budget.bytes>budget.max_bytes{batch.put(Family::State,&clock_key,&state_model::encode_clock(cmd.observed_at,revision).map_err(err)?).map_err(err)?;return Ok(reject(RootActorRejection::Capacity))}
 let receipt_key=state_model::receipt_key(g,ROOT_DIRECTORY_SCOPE,op).map_err(err)?;
 let receipt_budget_key=state_model::receipt_budget_key(g,ROOT_DIRECTORY_SCOPE).map_err(err)?;
 let receipt_budget_raw=need(view,Family::State,&receipt_budget_key)?;let(rr,rb)=ReceiptBudget::decode(&receipt_budget_raw).map_err(err)?;prior(rr,prev)?;
 batch.compare(Family::State,&receipt_budget_key,Some(&receipt_budget_raw)).map_err(err)?;
 batch.compare(Family::Auxiliary,&receipt_key,None).map_err(err)?;
 let receipt=RootActorReceipt{operation_id:op.clone(),intent_sha256:digest,absolute_deadline:deadline,applied_revision:revision,certificate:next.certificate_sha256,active:next.active};
 let value=OperationReceipt::RootActor(receipt.clone());
 let amount=state_model::operation_receipt_storage_bytes(ROOT_DIRECTORY_SCOPE,&value,rb.max_receipt_payload as usize).map_err(err)?;
 let Some(new_rb)=rb.admit_encoded_bytes(amount).map_err(err)?else{
  batch.put(Family::State,&clock_key,&state_model::encode_clock(cmd.observed_at,revision).map_err(err)?).map_err(err)?;
  return Ok(TypedResponse::NotAdmitted{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision})
 };
 batch.put(Family::State,&target_key,&bytes).map_err(err)?;
 if let Some((key,value))=new_process{batch.put(Family::State,&key,&value).map_err(err)?;}
 batch.put(Family::State,&directory_budget_key,&budget.encode(revision).map_err(err)?).map_err(err)?;
 batch.put(Family::State,&receipt_budget_key,&new_rb.encode(revision).map_err(err)?).map_err(err)?;
 batch.put(Family::Auxiliary,&receipt_key,&value.encode(rb.max_receipt_payload as usize).map_err(err)?).map_err(err)?;
 batch.put(Family::State,&clock_key,&state_model::encode_clock(cmd.observed_at,revision).map_err(err)?).map_err(err)?;
 Ok(TypedResponse::RootActor(receipt))
}
