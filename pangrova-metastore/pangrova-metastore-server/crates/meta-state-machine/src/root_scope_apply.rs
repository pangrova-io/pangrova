//! Actual co-located registry provisioning. One current root authority,
//! bounded original root directory + group capacity + shared archive receipt.
use meta_protocol::{command_model::TypedResponse,root_actor_command::RootActorRejection,root_scope_model::{self,RootScopeCommand,RegistryProvisionPolicy,RootScopeReceipt,GroupScopeCapacity,ScopeRecoveryPending},root_directory_model::{self,DirectoryBudget,ScopeRoute,GroupDescriptor,CoverageRange,RouteState,ROOT_DIRECTORY_SCOPE},state_model::{self,ReceiptBudget,OperationReceipt},receipt_archive_model::{ReceiptKind,retention::AdmissionDecision},watch_model::WatchWatermark};
use meta_storage::{ReadView,AtomicBatch,Family};
use std::io;
use sha2::{Digest,Sha256};
use super::root_admin_apply::{err,need,prior};
pub fn stage(view:&ReadView<'_>,g:u64,previous_id:Option<meta_protocol::storage_model::PersistedLogId>,applied:meta_protocol::storage_model::PersistedLogId,command:&RootScopeCommand,batch:&mut AtomicBatch,apply:super::ApplyLimits,snapshot:meta_protocol::snapshot_model::SnapshotLimits)->io::Result<TypedResponse>{
 let revision=applied.index;
 let intent=command.intent().map_err(err)?;let op=&intent.operation_id;let digest=command.intent_sha256;
 let reject=|reason|TypedResponse::RootActorRejected{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision,reason};
 let current=match super::root_admin_apply::authorize(view,g,previous_id,&command.route,command.activation_version,intent.administrator_certificate,intent.administrator_revision,command.observed_at,batch)?{Ok(v)=>v,Err(e)=>return Ok(reject(e))};
 let super::root_admin_apply::CurrentRootAdmin{previous:prev,route,clock_key,clock_raw,..}=current;
 let decision=super::archive_admission_apply::decide_selected(view,g,prev,super::archive_admission_apply::OperationIdentity{scope:ROOT_DIRECTORY_SCOPE,operation:op,kind:ReceiptKind::RootScope,intent_sha256:digest},command.archive_evidence.as_ref(),Some(batch))?;
 match decision{
  AdmissionDecision::ExactReplay(OperationReceipt::RootScope(r))=>{if r.absolute_deadline!=intent.absolute_deadline||r.created_route.scope_id!=intent.spec.policy.scope_id(){return Err(err("root registry provision exact replay mismatch"))}return Ok(TypedResponse::RootScope(r))},
  AdmissionDecision::ExactReplay(_)=>return Err(err("root registry provision replay kind mismatch")),
  AdmissionDecision::Conflict=>return Ok(reject(RootActorRejection::Conflict)),
  AdmissionDecision::NotAdmittedUnavailable=>return Ok(TypedResponse::ArchiveUnavailable{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision}),
  AdmissionDecision::ProvenNewOperation=>(),
 }
 // The pending root bootstrap must retain every original voter recovery log.
 // Adding a scope would expand the snapshot grant roster beyond the single
 // signed initial recovery proof. Only a genuinely released root may create
 // new scopes; exact already-committed replay above remains safe.
 let marker_key=meta_protocol::root_genesis::ROOT_GENESIS_KEY;
 let marker_raw=need(view,Family::HardState,marker_key)?;
 let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
 if marker.retention_released.as_ref().is_none_or(|release|previous_id.is_none_or(|previous|!release.released_at.at_or_before(previous))){return Ok(reject(RootActorRejection::PermissionDenied))}
 batch.compare(Family::State,&clock_key,Some(&clock_raw)).map_err(err)?;
 let scope=intent.spec.policy.scope_id();
 let group_key=root_directory_model::group_key(g,&route.group_id).map_err(err)?;
 let group_raw=need(view,Family::State,&group_key)?;let(gr,group)=GroupDescriptor::decode(&group_raw).map_err(err)?;prior(gr,prev)?;
 if group.cluster_incarnation!=route.cluster_incarnation||group.group_id!=route.group_id||group.capability_set&intent.spec.policy.feature_set()!=intent.spec.policy.feature_set(){return Ok(reject(RootActorRejection::StaleRoute))}
 let previous_id=previous_id.ok_or_else(||err("missing scope provision applied baseline"))?;
 let membership_raw=need(view,Family::HardState,state_model::APPLIED_MEMBERSHIP_KEY)?;
 let actual_membership=meta_protocol::storage_model::PersistedStoredMembership::decode(&membership_raw,snapshot.membership).map_err(err)?;
 if group.require_current_membership(&actual_membership,previous_id).is_err()||group.voter_configs.len()!=1||group.replica_nodes.iter().any(|n|!n.voter){return Ok(reject(RootActorRejection::StaleRoute))}
 // ApplyCore owns the exact HardState membership comparison.
 batch.compare(Family::State,&group_key,Some(&group_raw)).map_err(err)?;
 // A single physical group recovery transition may be in flight. Its
 // durable marker also bars ordinary new scope use and protects the original
 // necessary recovery log until actual full grant coverage is verified.
 let pending_key=root_scope_model::scope_recovery_pending_key(g).map_err(err)?;
 let pending_raw=view.read(Family::State,&pending_key).map_err(err)?;
 batch.compare(Family::State,&pending_key,pending_raw.as_deref()).map_err(err)?;
 if pending_raw.is_some(){return Ok(reject(RootActorRejection::Conflict))}

 let new=ScopeRoute{cluster_incarnation:route.cluster_incarnation.clone(),stable_scope_id:scope.to_vec(),parent_id:None,coverage:CoverageRange::SingletonSystem,home_group_id:route.group_id.clone(),owner_epoch:1,directory_revision:revision,authority_epoch:1,state:RouteState::Provisioning,transfer_id:None};
 let created_route=new.binding().map_err(err)?;
 let pending=ScopeRecoveryPending{route:created_route.clone(),created:applied,membership:group.membership_log_id,group_descriptor_sha256:Sha256::digest(&group_raw).into()};
 let pending_value=pending.encode().map_err(err)?;
 if pending_value.len()>snapshot.max_value_bytes||pending_key.len().saturating_sub(9)>snapshot.max_key_bytes{return Err(err("local physical snapshot cannot cover group recovery barrier"))}
 let scope_key=root_directory_model::scope_key(g,scope).map_err(err)?;
 let existing=view.read(Family::State,&scope_key).map_err(err)?;batch.compare(Family::State,&scope_key,existing.as_deref()).map_err(err)?;
 if existing.is_some(){return Ok(reject(RootActorRejection::Conflict))}
 let scope_value=new.encode().map_err(err)?;
 // Explicit original typed scope values: no generic user-provided bytes.
 let archive=intent.spec.archive(&route.cluster_incarnation,command.observed_at).map_err(err)?;
 let budget=&intent.spec.receipt_budget;apply.require_committed_budget(budget)?;
 let receipt_bound=meta_protocol::storage_model::max_encoded_envelope_bytes(budget.max_receipt_payload as usize).map_err(err)?;
 if (receipt_bound as u64).min(budget.max_bytes)>snapshot.max_value_bytes as u64{return Err(err("physical snapshot value cannot cover committed receipt occupancy"))}
 let domain_value_bound=match &intent.spec.policy{RegistryProvisionPolicy::Coordinator(b)=>(meta_protocol::storage_model::max_encoded_envelope_bytes(meta_protocol::coordinator_model::MAX_COORDINATOR_RECORD_PAYLOAD).map_err(err)? as u64).min(b.max_bytes),RegistryProvisionPolicy::Worker{budget,..}=>(meta_protocol::storage_model::max_encoded_envelope_bytes(meta_protocol::worker_model::MAX_WORKER_STATIC_PAYLOAD).map_err(err)? as u64).min(budget.max_bytes)};
 // Canonical owner/member and retired identity keys contain bounded UTF-8
 // identifiers; 1 KiB covers the maximum original coordinator pair, worker
 // original UUID identity, scope and framing. Physical keys/wire never infer
 // smaller capabilities from an initially empty registry.
 if domain_value_bound>snapshot.max_value_bytes as u64||snapshot.max_key_bytes<1024{return Err(err("physical snapshot cannot cover committed registry value/key capability"))}

 let lim=archive.retention.limits(budget).map_err(err)?;
 let mut rows=vec![
  (state_model::route_key(g,scope).map_err(err)?,state_model::encode_route(&created_route,1,revision).map_err(err)?,None),
  (state_model::clock_key(g,scope).map_err(err)?,state_model::encode_clock(command.observed_at,revision).map_err(err)?,None),
  (state_model::receipt_budget_key(g,scope).map_err(err)?,budget.encode(revision).map_err(err)?,None),
  (state_model::archive_root_key(g,scope).map_err(err)?,archive.root.encode(revision,lim).map_err(err)?,Some(meta_protocol::storage_model::max_encoded_envelope_bytes(meta_protocol::immutable_root_ref::MAX_ROOT_REF_BYTES+256).map_err(err)?)),
  (state_model::archive_retention_key(g,scope).map_err(err)?,archive.retention.encode(revision).map_err(err)?,Some(meta_protocol::storage_model::max_encoded_envelope_bytes(512).map_err(err)?)),
  (state_model::archive_transfer_key(g,scope).map_err(err)?,archive.transfer.encode(revision,lim.max_object_bytes).map_err(err)?,Some(meta_protocol::storage_model::max_encoded_envelope_bytes(64*1024).map_err(err)?)),
  (state_model::archive_safety_key(g,scope).map_err(err)?,archive.barrier.encode(revision,lim.max_object_bytes).map_err(err)?,Some(meta_protocol::storage_model::max_encoded_envelope_bytes(32*1024).map_err(err)?)),
 ];
 let(recovery_count,recovery_bytes)=meta_protocol::snapshot_install_grant::scope_recovery_capacity(scope).map_err(err)?;
 let(mut count,mut bytes)=(budget.max_count.checked_add(recovery_count).ok_or_else(||err("scope capacity count overflow"))?,budget.max_bytes.checked_add(recovery_bytes).ok_or_else(||err("scope capacity bytes overflow"))?);
 match &intent.spec.policy{
  RegistryProvisionPolicy::Coordinator(b)=>{rows.push((meta_protocol::coordinator_model::registry_budget_key(g).map_err(err)?,b.encode(revision).map_err(err)?,None));count=count.checked_add(b.max_members).and_then(|v|v.checked_add(b.max_retired)).and_then(|v|v.checked_add(b.max_credentials)).ok_or_else(||err("coordinator scope records overflow"))?;bytes=bytes.checked_add(b.max_bytes).ok_or_else(||err("coordinator scope bytes overflow"))?;}
  RegistryProvisionPolicy::Worker{budget,watch_events}=>{
   let wm=WatchWatermark::initial(*watch_events).map_err(err)?;
   rows.push((meta_protocol::worker_model::worker_budget_key(g,scope).map_err(err)?,budget.encode(revision).map_err(err)?,None));rows.push((meta_protocol::watch_model::watermark_key(g,scope).map_err(err)?,wm.encode().map_err(err)?,Some(meta_protocol::storage_model::max_encoded_envelope_bytes(128).map_err(err)?)));
   count=count.checked_add(budget.max_members.checked_mul(2).ok_or_else(||err("worker scope count overflow"))?).and_then(|v|v.checked_add(budget.max_retired_identities)).and_then(|v|v.checked_add(wm.max_events)).ok_or_else(||err("worker scope count overflow"))?;
   bytes=bytes.checked_add(budget.max_bytes).and_then(|v|v.checked_add(wm.max_bytes)).ok_or_else(||err("worker scope bytes overflow"))?;
  }
 }
 for(k,v,bound)in &rows{
  let max=bound.unwrap_or(v.len()).max(v.len());if k.len().saturating_sub(9)>snapshot.max_key_bytes||max>snapshot.max_value_bytes{return Err(err("local physical snapshot cannot cover provisioned exact scope"))}
  count=count.checked_add(1).ok_or_else(||err("scope future count overflow"))?;bytes=bytes.checked_add(u64::try_from(k.len().checked_add(max).ok_or_else(||err("scope future bytes overflow"))?).map_err(err)?).ok_or_else(||err("scope future bytes overflow"))?;
  let raw=view.read(Family::State,k).map_err(err)?;if raw.is_some(){return Err(err("unowned pre-existing scope row"))}batch.compare(Family::State,k,None).map_err(err)?;
 }
 let cap_key=root_scope_model::group_capacity_key(g).map_err(err)?;
 let cap_raw=need(view,Family::State,&cap_key)?;let(cr,cap)=GroupScopeCapacity::decode(&cap_raw).map_err(err)?;prior(cr,prev)?;
 if cap.max_records>snapshot.max_records||cap.max_bytes>snapshot.max_stream_bytes{return Err(err("local voter cannot cover committed root group policy"))}
 batch.compare(Family::State,&cap_key,Some(&cap_raw)).map_err(err)?;
 let Some(cap)=cap.admit(count,bytes,budget.max_count).map_err(err)?else{batch.put(Family::State,&clock_key,&state_model::encode_clock(command.observed_at,revision).map_err(err)?).map_err(err)?;return Ok(reject(RootActorRejection::Capacity))};
 let db_key=root_directory_model::directory_budget_key(g).map_err(err)?;
 let db_raw=need(view,Family::State,&db_key)?;let(dr,mut db)=DirectoryBudget::decode(&db_raw).map_err(err)?;prior(dr,prev)?;
 batch.compare(Family::State,&db_key,Some(&db_raw)).map_err(err)?;
 db.scopes=db.scopes.checked_add(1).ok_or_else(||err("root scope count overflow"))?;
 db.bytes=db.bytes.checked_add(u64::try_from(scope_key.len().checked_add(scope_value.len()).ok_or_else(||err("root directory scope bytes overflow"))?).map_err(err)?).ok_or_else(||err("root directory scope bytes overflow"))?;
 if db.scopes>db.max_scopes||db.bytes>db.max_bytes{batch.put(Family::State,&clock_key,&state_model::encode_clock(command.observed_at,revision).map_err(err)?).map_err(err)?;return Ok(reject(RootActorRejection::Capacity))}
 let receipt_key=state_model::receipt_key(g,ROOT_DIRECTORY_SCOPE,op).map_err(err)?;
 let rb_key=state_model::receipt_budget_key(g,ROOT_DIRECTORY_SCOPE).map_err(err)?;
 let rb_raw=need(view,Family::State,&rb_key)?;let(rr,rb)=ReceiptBudget::decode(&rb_raw).map_err(err)?;prior(rr,prev)?;batch.compare(Family::State,&rb_key,Some(&rb_raw)).map_err(err)?;batch.compare(Family::Auxiliary,&receipt_key,None).map_err(err)?;
 let receipt=RootScopeReceipt{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision,absolute_deadline:intent.absolute_deadline,created_route};
 let value=OperationReceipt::RootScope(receipt.clone());let amount=state_model::operation_receipt_storage_bytes(ROOT_DIRECTORY_SCOPE,&value,rb.max_receipt_payload as usize).map_err(err)?;
 let Some(rb)=rb.admit_encoded_bytes(amount).map_err(err)?else{batch.put(Family::State,&clock_key,&state_model::encode_clock(command.observed_at,revision).map_err(err)?).map_err(err)?;return Ok(TypedResponse::NotAdmitted{operation_id:op.clone(),intent_sha256:digest,applied_revision:revision})};
 for (k,v,_) in rows{batch.put(Family::State,&k,&v).map_err(err)?;}
 batch.put(Family::State,&pending_key,&pending_value).map_err(err)?;
 batch.put(Family::State,&scope_key,&scope_value).map_err(err)?;batch.put(Family::State,&cap_key,&cap.encode(revision).map_err(err)?).map_err(err)?;batch.put(Family::State,&db_key,&db.encode(revision).map_err(err)?).map_err(err)?;
 batch.put(Family::State,&rb_key,&rb.encode(revision).map_err(err)?).map_err(err)?;batch.put(Family::Auxiliary,&receipt_key,&value.encode(rb.max_receipt_payload as usize).map_err(err)?).map_err(err)?;batch.put(Family::State,&clock_key,&state_model::encode_clock(command.observed_at,revision).map_err(err)?).map_err(err)?;
 Ok(TypedResponse::RootScope(receipt))
}
