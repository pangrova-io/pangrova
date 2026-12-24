//! Original source-specific native Lance P2 stage lifecycle (command29 domain
//! candidate), preserving the original bounded inventory, one-shot object
//! transfers, producer physical retirement and distinct independent observer.
//! No provider IO in deterministic apply, no signed role inferred from a
//! caller/soft Worker telemetry, no accepted per-member metadata roster.
use crate::{authenticated_index::Hash,command_model::{InstantValue,MetaScopeRoute},
 immutable_root_ref::{ImmutableObjectRef,ImmutableObjectTarget},root_directory_model::{RootActorEnrollment,RootActorRole,ROOT_DIRECTORY_SCOPE,SECURITY_SOURCE_PUBLICATION_SCOPE},
 source_prepare_model::OriginalPublicationAllocation,
 worker_model::{WorkerFence,WorkerMember,WorkerLifecycle,WORKER_REGISTRY_SCOPE},storage_model::CodecError};
use sha2::{Digest,Sha256};
#[cfg(feature="capability-ingress")]
use crate::{source_prepare_model::OriginalQualifiedStageSeal,source_publication_model::{self as source,NativeAcceptedRoot}};
#[cfg(feature="capability-ingress")]
use prost::Message;
/// Use the sole actual original generated v2 descriptor; no handwritten
/// secondary protobuf parser/encoder or raw caller receipt bytes.
#[cfg(feature="capability-ingress")]
fn encode_original_receipt(member:&OriginalStageMember,revision:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{
 use crate::original_v2::pangrova::protocol::v2::{LanceReadObjectReceipt,ExactObjectRevisionRef,Checksum};
 revision.validate(MAX_OBJECT_BYTES)?;
 Ok(LanceReadObjectReceipt{relative_path:member.relative_path.clone(),
   revision:Some(ExactObjectRevisionRef{provider:revision.provider as i32,scope_sha256:revision.scope_sha256.to_vec(),
    object_key:revision.object_key.clone(),version_id:revision.version_id.clone(),size_bytes:Some(u64::try_from(revision.size_bytes).map_err(|_|CodecError::Bounds)?)}),
   content_sha256:Some(Checksum{algorithm:1,digest:revision.content_sha256.to_vec()})}.encode_to_vec())
}
pub const MAX_PREFIX:usize=258;
pub const MAX_DELTA_DATA_OBJECTS:u64=256;
pub const MAX_OBJECT_BYTES:u64=64*1024*1024;
pub const MAX_PACK_BYTES:u64=1024*1024;
const MAX_DELTA_BYTES:u64=256*1024*1024;
const MAX_ROWS:u64=1<<32;
fn nonzero(h:&Hash)->Result<(),CodecError>{if h==&[0;32]{Err(CodecError::Inconsistent)}else{Ok(())}}
fn u32_len(len:usize)->Result<[u8;4],CodecError>{Ok(u32::try_from(len).map_err(|_|CodecError::Bounds)?.to_be_bytes())}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct StageWorker{
 pub fence:WorkerFence,pub certificate_sha256:Hash,pub enrollment_revision:u64,pub registration_revision:u64,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SignedSourceQualification{
 pub stable_scope_sha256:Hash,pub acceptance_sha256:Hash,pub inventory_sha256:Hash,pub retirement_enabled:bool,
 pub frame_provider:crate::source_input_frame::FrameProviderPolicy,
 /// Separate trusted original metadata-provider authorization receipt; Native ABI/signature alone is not a frame-write grant.
 pub frame_authority_sha256:Hash,
}
/// The actual selected source release assertion must already have passed the
/// original trusted signature/ABI49 acceptance check. It is a separate
/// positive requirement from the current Worker authority; not caller input.
pub struct CurrentStageWorker<'a>{
 pub source_route:&'a MetaScopeRoute,pub root_route:&'a MetaScopeRoute,pub worker_registry_route:&'a MetaScopeRoute,
 pub selected_enrollment:&'a RootActorEnrollment,pub enrollment_revision:u64,pub selected_worker:&'a WorkerMember,
 pub selected_signed_source_release:&'a SignedSourceQualification,pub current_at:InstantValue,
}
impl CurrentStageWorker<'_>{
 pub fn require(&self,expected:&StageWorker,allocation:&OriginalPublicationAllocation,issuing:bool)->Result<(),CodecError>{
  self.require_stable(expected,allocation.source.stable_scope(&allocation.base_schema_sha256)?,issuing)
 }
 pub fn require_stable(&self,expected:&StageWorker,stable_scope:Hash,issuing:bool)->Result<(),CodecError>{
  self.source_route.validate()?;self.root_route.validate()?;self.worker_registry_route.validate()?;self.current_at.validate()?;expected.fence.validate()?;
  let enrollment=self.selected_enrollment;let member=self.selected_worker;let release=self.selected_signed_source_release;
  enrollment.encode(self.enrollment_revision)?;
  for h in [&expected.certificate_sha256,&release.stable_scope_sha256,&release.acceptance_sha256,&release.inventory_sha256]{nonzero(h)?;}
  let id=&expected.fence.identity;let inventory:Hash=Sha256::digest(&member.registration.capability_inventory).into();
  if self.source_route.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE||self.root_route.scope_id!=ROOT_DIRECTORY_SCOPE
   ||self.worker_registry_route.scope_id!=WORKER_REGISTRY_SCOPE||self.root_route.group_id!=self.source_route.group_id
   ||self.worker_registry_route.group_id!=self.source_route.group_id||self.root_route.cluster_incarnation!=self.source_route.cluster_incarnation
   ||self.worker_registry_route.cluster_incarnation!=self.source_route.cluster_incarnation
   ||!enrollment.active||enrollment.role!=RootActorRole::Worker||enrollment.cluster_incarnation!=self.source_route.cluster_incarnation
   ||enrollment.root_authority_epoch!=self.root_route.authority_epoch||enrollment.registry_authority_epoch!=self.worker_registry_route.authority_epoch
   ||enrollment.certificate_sha256!=expected.certificate_sha256||self.enrollment_revision!=expected.enrollment_revision
   ||enrollment.logical_id!=id.worker_id||enrollment.process_incarnation!=id.incarnation_id
   ||enrollment.worker_admission_domain_id.as_ref()!=Some(&id.admission_domain_id)||enrollment.allowed_scopes.as_slice()!=[WORKER_REGISTRY_SCOPE.to_vec()]
   ||member.fence!=expected.fence||member.registration.identity!=*id||member.registration_revision!=expected.registration_revision
   ||member.registered_at>self.current_at||member.expires_at<=self.current_at
   ||(issuing&&member.lifecycle!=WorkerLifecycle::Ready)||!matches!(member.lifecycle,WorkerLifecycle::Ready|WorkerLifecycle::Draining)
   ||member.registration.copy_tls_port==0||inventory!=release.inventory_sha256||!release.retirement_enabled
   ||release.stable_scope_sha256!=stable_scope{
   return Err(CodecError::Inconsistent)
  }Ok(())
 }
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
#[repr(u8)]
pub enum MemberRole{Manifest=1,Transaction=2,Data=3,Media=4,ExtentPack=6}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalStageMember{pub role:MemberRole,pub relative_path:String,pub bytes:u64,pub sha256:Hash}
impl OriginalStageMember{
 pub fn target(&self,a:&OriginalPublicationAllocation)->Result<ImmutableObjectTarget,CodecError>{
  nonzero(&self.sha256)?;
  let object=ImmutableObjectTarget{provider:a.source.provider(),scope_sha256:a.source.exact_storage_scope_sha256,
   object_key:a.source.source_object_key(&self.relative_path)?,size_bytes:i64::try_from(self.bytes).map_err(|_|CodecError::Bounds)?,content_sha256:self.sha256};
  object.validate(if self.role==MemberRole::ExtentPack{MAX_PACK_BYTES}else{MAX_OBJECT_BYTES})?;Ok(object)
 }
}
/// Exact original LanceBlobExtentStageSeal.memberDigest framing. The Native
/// inventory itself remains the original canonical producer bytes.
pub fn original_inventory_digest(members:&[OriginalStageMember],terminal:bool)->Result<Hash,CodecError>{
 if members.len()<3||members.len()>MAX_PREFIX+usize::from(terminal){return Err(CodecError::Bounds)}
 let mut hash=Sha256::new();hash.update(if terminal{b"pangrova.lance.managed-blob.members.v2\0"}else{b"pangrova.lance.managed-blob.members.v1\0"});
 hash.update(u32_len(members.len())?);
 for m in members{hash.update((m.role as u32).to_be_bytes());hash.update(u32_len(m.relative_path.len())?);hash.update(m.relative_path.as_bytes());
  hash.update(m.bytes.to_be_bytes());hash.update(m.sha256);}
 Ok(hash.finalize().into())
}
fn uuid_text(bytes:[u8;16])->String{let h=bytes.iter().map(|b|format!("{b:02x}")).collect::<String>();format!("{}-{}-{}-{}-{}",&h[..8],&h[8..12],&h[12..16],&h[16..20],&h[20..])}
/// Same original deterministic Java LanceBlobExtentQualification.transaction.
pub fn original_worker_transaction(a:&OriginalPublicationAllocation,timestamp_nanos:u64,worker:&StageWorker)->Result<[u8;16],CodecError>{
 worker.fence.validate()?;if timestamp_nanos==0||timestamp_nanos>i64::MAX as u64{return Err(CodecError::Bounds)}
 let mut h=Sha256::new();h.update(b"pangrova.lance.blob.extent.worker.v1\0");h.update(a.fingerprint);h.update(u32_len(a.execution_id.len())?);
 h.update(a.execution_id.as_bytes());h.update(timestamp_nanos.to_be_bytes());h.update(worker.fence.identity.admission_domain_id.as_bytes());
 h.update(worker.fence.identity.incarnation_id.as_bytes());let full=h.finalize();let mut id:[u8;16]=full[..16].try_into().map_err(|_|CodecError::Truncated)?;
 id[6]=(id[6]&0x0f)|0x80;id[8]=(id[8]&0x3f)|0x80;Ok(id)
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalStageIssue{
 pub allocation_sha256:Hash,pub producer:StageWorker,pub signed_release_sha256:Hash,pub invocation_id:String,
 pub request_sha256:Hash,pub transaction_uuid:[u8;16],pub timestamp_nanos:u64,pub stage_bytes:u64,pub metadata_bytes:u64,
}
impl OriginalStageIssue{
 pub fn require(&self,a:&OriginalPublicationAllocation,current:&CurrentStageWorker<'_>)->Result<(),CodecError>{
  self.require_grant(a,current,true)
 }
 pub fn require_grant(&self,a:&OriginalPublicationAllocation,current:&CurrentStageWorker<'_>,issuing:bool)->Result<(),CodecError>{
  current.require(&self.producer,a,issuing)?;nonzero(&self.request_sha256)?;
  if self.allocation_sha256!=a.commitment()?||self.signed_release_sha256!=current.selected_signed_source_release.acceptance_sha256
   ||self.invocation_id.is_empty()||self.invocation_id.len()>128||self.transaction_uuid!=original_worker_transaction(a,self.timestamp_nanos,&self.producer)?
   ||self.stage_bytes==0||self.stage_bytes>MAX_DELTA_BYTES||self.metadata_bytes<64*1024||self.metadata_bytes>8*1024*1024{
   return Err(CodecError::Inconsistent)
  }Ok(())
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalStageInitial{
 pub original_response_sha256:Hash,pub inventory_sha256:Hash,pub original_delta_rows:u64,pub semantic_schema_sha256:Hash,pub physical_schema_sha256:Hash,
 pub producer_row_root_sha256:Hash,pub blob_field_id:u32,pub members:Vec<OriginalStageMember>,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct VerifiedInitial{pub original_response_sha256:Hash,pub inventory_sha256:Hash,pub delta_rows:u64,pub data_objects:u64,pub data_bytes:u64,pub metadata_bytes:u64,
 pub row_root_sha256:Hash,pub count:u16}
#[cfg(feature="capability-ingress")]
fn exact_inventory(raw:&[u8],maximum:usize)->Result<crate::original_v2::pangrova::protocol::v2::LanceBlobStageInventory,CodecError>{
 use crate::original_v2::pangrova::protocol::v2::LanceBlobStageInventory;
 if raw.is_empty()||raw.len()>maximum{return Err(CodecError::Bounds)}
 let v=LanceBlobStageInventory::decode(raw).map_err(|_|CodecError::NonCanonical)?;
 if v.encode_to_vec()!=raw{return Err(CodecError::NonCanonical)}Ok(v)
}
#[cfg(feature="capability-ingress")]
fn digest_field(bytes:&[u8])->Result<Hash,CodecError>{bytes.try_into().map_err(|_|CodecError::Bounds)}
#[cfg(feature="capability-ingress")]
fn original_member(v:&crate::original_v2::pangrova::protocol::v2::lance_blob_stage_inventory::Member)->Result<OriginalStageMember,CodecError>{
 let role=match v.role{1=>MemberRole::Manifest,2=>MemberRole::Transaction,3=>MemberRole::Data,4=>MemberRole::Media,6=>MemberRole::ExtentPack,_=>return Err(CodecError::Kind)};
 Ok(OriginalStageMember{role,relative_path:v.relative_path.clone(),bytes:v.size_bytes,sha256:digest_field(&v.sha256)?})
}
#[cfg(feature="capability-ingress")]
fn exact_original_inventory_identity(v:&crate::original_v2::pangrova::protocol::v2::LanceBlobStageInventory,a:&OriginalPublicationAllocation,issue:&OriginalStageIssue)->Result<(),CodecError>{
 if v.closure_profile!=2||v.publication_intent_sha256!=a.fingerprint||v.transaction_uuid!=issue.transaction_uuid||v.timestamp_nanos!=issue.timestamp_nanos
  ||v.version!=a.base_version.checked_add(1).ok_or(CodecError::Bounds)?||a.base_rows.checked_add(a.elected_rows)!=Some(v.rows)
  ||v.physical_schema_sha256!=a.base_schema_sha256||v.semantic_schema_sha256!=a.semantic_schema_sha256||v.blob_field_ids.as_slice()!=[a.blob_field_id as i32]
  ||v.producer_segment_seal.is_some()||v.producer_tree_seal.is_some(){return Err(CodecError::Inconsistent)}Ok(())
}
impl OriginalStageInitial{
 #[cfg(feature="capability-ingress")]
 pub fn from_original_inventory(a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,raw:&[u8])->Result<Self,CodecError>{
  let v=exact_inventory(raw,300*1024-4096)?;exact_original_inventory_identity(&v,a,issue)?;
  if v.producer_extent_root.is_some()||!v.original_initial_inventory_sha256.is_empty()||!v.verified_prefix_receipts_sha256.is_empty(){return Err(CodecError::Inconsistent)}
  let members=v.members.iter().map(original_member).collect::<Result<Vec<_>,_>>()?;
  let total=members.iter().try_fold(0u64,|sum,m|sum.checked_add(m.bytes).ok_or(CodecError::Bounds))?;
  if total!=v.total_bytes{return Err(CodecError::Inconsistent)}
  Ok(Self{original_response_sha256:Sha256::digest(raw).into(),inventory_sha256:digest_field(&v.inventory_sha256)?,original_delta_rows:a.elected_rows,
   semantic_schema_sha256:a.semantic_schema_sha256,physical_schema_sha256:a.base_schema_sha256,producer_row_root_sha256:digest_field(&v.producer_extent_row_root_sha256)?,
   blob_field_id:a.blob_field_id,members})
 }
 pub fn verify(&self,a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,current:&CurrentStageWorker<'_>)->Result<(VerifiedInitial,Vec<OriginalStageSlot>),CodecError>{
  current.require(&issue.producer,a,false)?;if current.selected_signed_source_release.acceptance_sha256!=issue.signed_release_sha256{return Err(CodecError::Inconsistent)}
  for h in [&self.original_response_sha256,&self.inventory_sha256,&self.producer_row_root_sha256]{nonzero(h)?;}
  if self.original_delta_rows!=a.elected_rows||self.original_delta_rows==0||self.original_delta_rows>4096||a.base_rows.checked_add(self.original_delta_rows).is_none_or(|v|v>MAX_ROWS)
   ||self.physical_schema_sha256!=a.base_schema_sha256||self.semantic_schema_sha256!=a.semantic_schema_sha256||self.blob_field_id!=a.blob_field_id
   ||self.members.len()<3||self.members.len()>MAX_PREFIX||self.members.windows(2).any(|w|w[0].relative_path.as_bytes()>=w[1].relative_path.as_bytes())
   ||original_inventory_digest(&self.members,false)?!=self.inventory_sha256{return Err(CodecError::Inconsistent)}
  let tx=format!("_transactions/{}-{}.txn",a.base_version,uuid_text(issue.transaction_uuid));
  let(mut manifests,mut transactions,mut data,mut bytes,mut metadata)=(0u64,0u64,0u64,0u64,0u64);let mut slots=Vec::with_capacity(self.members.len());
  for (ordinal,m) in self.members.iter().enumerate(){
   // First tranche eager strict INSERT does not allow inherited reference or
   // detached retained-input media; genuine newly materialized MEDIA members
   // are allowed from original eager rows and no external reference is inferred.
   match m.role{
    MemberRole::Manifest if m.relative_path==a.manifest_relative_path=>{manifests+=1;metadata=metadata.checked_add(m.bytes).ok_or(CodecError::Bounds)?;},
    MemberRole::Transaction if m.relative_path==tx=>{transactions+=1;metadata=metadata.checked_add(m.bytes).ok_or(CodecError::Bounds)?;},
    MemberRole::Data if m.relative_path.starts_with("data/")=>{data+=1;bytes=bytes.checked_add(m.bytes).ok_or(CodecError::Bounds)?;},
    MemberRole::Media if m.relative_path.starts_with("_blobs/")=>{bytes=bytes.checked_add(m.bytes).ok_or(CodecError::Bounds)?;},
    _=>return Err(CodecError::Inconsistent)
   }
   slots.push(OriginalStageSlot{fingerprint:a.fingerprint,ordinal:ordinal as u16,member:m.clone(),target:m.target(a)?,state:SlotState::Reserved});
  }
  let objects=self.members.len()as u64-2;
  if manifests!=1||transactions!=1||data==0||objects>MAX_DELTA_DATA_OBJECTS||bytes>issue.stage_bytes
    ||metadata.checked_add(MAX_PACK_BYTES).is_none_or(|v|v>issue.metadata_bytes){return Err(CodecError::Inconsistent)}
  Ok((VerifiedInitial{original_response_sha256:self.original_response_sha256,inventory_sha256:self.inventory_sha256,delta_rows:self.original_delta_rows,
   data_objects:objects,data_bytes:bytes,metadata_bytes:metadata,row_root_sha256:self.producer_row_root_sha256,count:self.members.len()as u16},slots))
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum SlotState{Reserved,Started{original_start_sha256:Hash},Acknowledged{original_start_sha256:Hash,revision:ImmutableObjectRef},
 Verified{original_start_sha256:Hash,revision:ImmutableObjectRef}}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalStageSlot{pub fingerprint:Hash,pub ordinal:u16,pub member:OriginalStageMember,pub target:ImmutableObjectTarget,pub state:SlotState}
impl OriginalStageSlot{
 pub fn start(&self,original_start_sha256:Hash)->Result<Self,CodecError>{
  nonzero(&original_start_sha256)?;if self.state!=SlotState::Reserved{return Err(CodecError::Inconsistent)}
  Ok(Self{state:SlotState::Started{original_start_sha256},..self.clone()})
 }
 pub fn acknowledge(&self,original_start_sha256:Hash,revision:ImmutableObjectRef)->Result<Self,CodecError>{
  self.target.require_matches(&revision,MAX_OBJECT_BYTES)?;
  match &self.state{
   SlotState::Started{original_start_sha256:original} if original==&original_start_sha256=>Ok(Self{state:SlotState::Acknowledged{original_start_sha256,revision},..self.clone()}),
   SlotState::Acknowledged{original_start_sha256:original,revision:prior}|SlotState::Verified{original_start_sha256:original,revision:prior,..}
    if original==&original_start_sha256&&prior==&revision=>Ok(self.clone()),
   _=>Err(CodecError::Inconsistent),
  }
 }
 #[cfg(feature="capability-ingress")]
 pub fn original_member_result(&self,issue:&OriginalStageIssue,a:&OriginalPublicationAllocation,current:&CurrentStageWorker<'_>,
  original_start_sha256:Hash,verify:bool,raw:&[u8])->Result<Self,CodecError>{
  use crate::original_v2::pangrova::protocol::v2::LanceBlobStageMemberResult;
  current.require(&issue.producer,a,false)?;
  if current.selected_signed_source_release.acceptance_sha256!=issue.signed_release_sha256||raw.is_empty()||raw.len()>4096{return Err(CodecError::Inconsistent)}
  let v=LanceBlobStageMemberResult::decode(raw).map_err(|_|CodecError::NonCanonical)?;
  if v.encode_to_vec()!=raw||v.invocation_id!=issue.invocation_id||v.request_sha256!=issue.request_sha256||v.ordinal!=u32::from(self.ordinal)
   ||v.state!=if verify{3}else{2}||v.sha256!=self.target.content_sha256{return Err(CodecError::Inconsistent)}
  let r=v.revision.ok_or(CodecError::Inconsistent)?;
  let provider=match r.provider{1=>crate::immutable_root_ref::ObjectProvider::S3,2=>crate::immutable_root_ref::ObjectProvider::Oss,_=>return Err(CodecError::Inconsistent)};
  let revision=ImmutableObjectRef{provider,scope_sha256:digest_field(&r.scope_sha256)?,object_key:r.object_key,version_id:r.version_id,
   size_bytes:i64::try_from(r.size_bytes.ok_or(CodecError::Inconsistent)?).map_err(|_|CodecError::Bounds)?,content_sha256:digest_field(&v.sha256)?};
  if verify{self.verify(original_start_sha256,&revision,&self.target.content_sha256)}else{self.acknowledge(original_start_sha256,revision)}
 }
 /// The actual original provider transfer owner must independently verify
 /// canonical receipt bytes against this exact ACK and positive readback.
 /// This pure predicate cannot mint a provider VERIFY.
 #[cfg(feature="capability-ingress")]
 pub fn verify(&self,original_start_sha256:Hash,revision:&ImmutableObjectRef,observed_sha256:&Hash)->Result<Self,CodecError>{
  self.target.require_matches(revision,MAX_OBJECT_BYTES)?;
  let canonical=encode_original_receipt(&self.member,revision)?;
  if observed_sha256!=&revision.content_sha256||canonical.is_empty()||canonical.len()>4096{return Err(CodecError::Inconsistent)}
  match &self.state{
   SlotState::Acknowledged{original_start_sha256:original,revision:prior}
    if original==&original_start_sha256&&prior==revision=>Ok(Self{state:SlotState::Verified{original_start_sha256,revision:revision.clone()},..self.clone()}),
   SlotState::Verified{original_start_sha256:original,revision:prior}
    if original==&original_start_sha256&&prior==revision=>Ok(self.clone()),
   _=>Err(CodecError::Inconsistent),
  }
 }
}
/// Require all exact selected verified prefix slots, not a count or a cache.
/// Canonical original receipt protobuf bytes were validated by the selected
/// provider owner against ACK during VERIFY, not by a second parser here.
#[cfg(feature="capability-ingress")]
pub fn verified_prefix_digest(a:&OriginalPublicationAllocation,initial:&VerifiedInitial,slots:&[OriginalStageSlot])->Result<Hash,CodecError>{
 if slots.len()!=usize::from(initial.count)||slots.len()<3{return Err(CodecError::Inconsistent)}
 if original_inventory_digest(&slots.iter().map(|s|s.member.clone()).collect::<Vec<_>>(),false)?!=initial.inventory_sha256{return Err(CodecError::Inconsistent)}
 let mut h=Sha256::new();h.update(b"pangrova.lance.managed-blob.verified-prefix.v1\0");h.update(initial.original_response_sha256);h.update(u32_len(slots.len())?);
 for (ordinal,slot) in slots.iter().enumerate(){
  if slot.fingerprint!=a.fingerprint||slot.ordinal as usize!=ordinal||slot.target!=slot.member.target(a)?{return Err(CodecError::Inconsistent)}
  let SlotState::Verified{revision,..}=&slot.state else{return Err(CodecError::Inconsistent)};
  slot.target.require_matches(revision,MAX_OBJECT_BYTES)?;let canonical_original_receipt=encode_original_receipt(&slot.member,revision)?;h.update(u32_len(canonical_original_receipt.len())?);h.update(canonical_original_receipt);
 }Ok(h.finalize().into())
}
/// Exact terminal extent pack is still an unversioned expected target until
/// its own START→ACK→VERIFY has produced the actual immutable provider ref.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalStageTerminal{
 pub original_response_sha256:Hash,pub original_initial_sha256:Hash,pub verified_prefix_sha256:Hash,pub terminal_inventory_sha256:Hash,
 pub row_root_sha256:Hash,pub member_root_sha256:Hash,pub index_sha256:Hash,pub index_bytes:u64,pub parent_pack_sha256:Hash,
 pub cumulative_rows:u64,pub cumulative_objects:u64,pub cumulative_bytes:u64,pub blob_field_id:u32,pub pack:OriginalStageMember,
}
impl OriginalStageTerminal{
 #[cfg(feature="capability-ingress")]
 pub fn from_original_inventory(a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,initial:&VerifiedInitial,slots:&[OriginalStageSlot],raw:&[u8])->Result<Self,CodecError>{
  let v=exact_inventory(raw,300*1024)?;exact_original_inventory_identity(&v,a,issue)?;
  if v.members.len()!=slots.len()+1||v.members.len()>MAX_PREFIX+1||v.original_initial_inventory_sha256!=initial.original_response_sha256
   ||v.verified_prefix_receipts_sha256!=verified_prefix_digest(a,initial,slots)?||v.producer_extent_row_root_sha256!=initial.row_root_sha256{return Err(CodecError::Inconsistent)}
  let members=v.members.iter().map(original_member).collect::<Result<Vec<_>,_>>()?;
  for (selected,actual) in slots.iter().zip(&members){if selected.member!=*actual{return Err(CodecError::Inconsistent)}}
  let total=members.iter().try_fold(0u64,|sum,m|sum.checked_add(m.bytes).ok_or(CodecError::Bounds))?;
  if total!=v.total_bytes{return Err(CodecError::Inconsistent)}
  let pack=members.last().ok_or(CodecError::Bounds)?.clone();let root=v.producer_extent_root.as_ref().ok_or(CodecError::Inconsistent)?;
  if root.format_version!=1||root.source_scope_sha256!=a.source.stable_scope(&a.base_schema_sha256)?||root.publication_intent_sha256!=a.fingerprint
   ||root.version!=v.version||root.rows!=v.rows||root.pack_sha256!=pack.sha256||root.pack_bytes!=pack.bytes||root.blob_field_id!=Some(a.blob_field_id as i32){return Err(CodecError::Inconsistent)}
  Ok(Self{original_response_sha256:Sha256::digest(raw).into(),original_initial_sha256:initial.original_response_sha256,
   verified_prefix_sha256:digest_field(&v.verified_prefix_receipts_sha256)?,terminal_inventory_sha256:digest_field(&v.inventory_sha256)?,
   row_root_sha256:digest_field(&root.row_root_sha256)?,member_root_sha256:digest_field(&root.member_root_sha256)?,index_sha256:digest_field(&root.pack_index_sha256)?,
   index_bytes:root.pack_index_bytes,parent_pack_sha256:digest_field(&root.parent_pack_sha256)?,cumulative_rows:root.rows,cumulative_objects:root.data_objects,
   cumulative_bytes:root.data_bytes,blob_field_id:a.blob_field_id,pack})
 }
 #[cfg(feature="capability-ingress")]
 pub fn verify(&self,a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,initial:&VerifiedInitial,slots:&[OriginalStageSlot],current:&CurrentStageWorker<'_>)->Result<OriginalStageSlot,CodecError>{
  current.require(&issue.producer,a,false)?;if current.selected_signed_source_release.acceptance_sha256!=issue.signed_release_sha256{return Err(CodecError::Inconsistent)}
  for h in [&self.original_response_sha256,&self.row_root_sha256,&self.member_root_sha256,&self.index_sha256]{nonzero(h)?}
  if self.original_initial_sha256!=initial.original_response_sha256||self.verified_prefix_sha256!=verified_prefix_digest(a,initial,slots)?
   ||self.row_root_sha256!=initial.row_root_sha256||self.parent_pack_sha256!=a.base_pack_sha256||self.blob_field_id!=a.blob_field_id
   ||a.base_rows.checked_add(initial.delta_rows)!=Some(self.cumulative_rows)||a.base_data_objects.checked_add(initial.data_objects)!=Some(self.cumulative_objects)
   ||a.base_data_bytes.checked_add(initial.data_bytes)!=Some(self.cumulative_bytes)||self.pack.role!=MemberRole::ExtentPack
   ||self.pack.relative_path!=format!("_pangrova/blob-extents/{}/{}.bin",source::hex(&a.fingerprint),source::hex(&self.pack.sha256))
   ||self.index_bytes==0||self.index_bytes>64*1024||self.index_bytes>=self.pack.bytes||self.pack.bytes>MAX_PACK_BYTES
   ||initial.metadata_bytes.checked_add(self.pack.bytes).is_none_or(|v|v>issue.metadata_bytes){return Err(CodecError::Inconsistent)}
  let mut members=slots.iter().map(|s|s.member.clone()).collect::<Vec<_>>();members.push(self.pack.clone());
  if original_inventory_digest(&members,true)?!=self.terminal_inventory_sha256{return Err(CodecError::Inconsistent)}
  Ok(OriginalStageSlot{fingerprint:a.fingerprint,ordinal:initial.count,member:self.pack.clone(),target:self.pack.target(a)?,state:SlotState::Reserved})
 }
}
/// Retirement must be positive physical producer drain of exact original
/// invocation; unknown response cannot authorize observer or accepted root.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalStageRetirement{pub producer:StageWorker,pub invocation_id:String,pub stage_request_sha256:Hash,pub response_sha256:Hash}
#[cfg(feature="capability-ingress")]
impl OriginalStageRetirement{
 pub fn from_original_response(a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,current:&CurrentStageWorker<'_>,raw:&[u8])->Result<Self,CodecError>{
  use crate::original_v2::pangrova::protocol::v2::LanceBlobStageControlResult;
  current.require(&issue.producer,a,false)?;
  if current.selected_signed_source_release.acceptance_sha256!=issue.signed_release_sha256||raw.is_empty()||raw.len()>1024{return Err(CodecError::Inconsistent)}
  let v=LanceBlobStageControlResult::decode(raw).map_err(|_|CodecError::NonCanonical)?;
  if v.encode_to_vec()!=raw||v.state!=3||v.inventory.is_some()||v.invocation_id!=issue.invocation_id||v.request_sha256!=issue.request_sha256{return Err(CodecError::Inconsistent)}
  Ok(Self{producer:issue.producer.clone(),invocation_id:issue.invocation_id.clone(),stage_request_sha256:issue.request_sha256,response_sha256:Sha256::digest(raw).into()})
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalObserverIssue{pub observer:StageWorker,pub invocation_id:String,pub request_sha256:Hash,pub selection_sha256:Hash}
#[cfg(feature="capability-ingress")]
pub fn stage_verified_objects(a:&OriginalPublicationAllocation,initial:&VerifiedInitial,terminal:&OriginalStageTerminal,slots:&[OriginalStageSlot])->Result<(ImmutableObjectRef,ImmutableObjectRef,Hash),CodecError>{
 if slots.len()!=usize::from(initial.count)+1||verified_prefix_digest(a,initial,&slots[..slots.len()-1])?!=terminal.verified_prefix_sha256{return Err(CodecError::Inconsistent)}
 let mut manifest=None;let mut pack=None;let mut h=Sha256::new();h.update(b"PANGROVA-META-ORIGINAL-STAGE-VERIFIED-OBJECTS-V17\0");
 for (idx,slot) in slots.iter().enumerate(){
  if slot.fingerprint!=a.fingerprint||slot.ordinal as usize!=idx||slot.target!=slot.member.target(a)?{return Err(CodecError::Inconsistent)}
  let SlotState::Verified{revision,..}=&slot.state else{return Err(CodecError::Inconsistent)};
  slot.target.require_matches(revision,MAX_OBJECT_BYTES)?;let canonical_original_receipt=encode_original_receipt(&slot.member,revision)?;
  match slot.member.role{MemberRole::Manifest=>manifest=Some(revision.clone()),MemberRole::ExtentPack if slot.member==terminal.pack&&idx==slots.len()-1=>pack=Some(revision.clone()),_=>{}}
  h.update(u32_len(canonical_original_receipt.len())?);h.update(canonical_original_receipt);
 }
 Ok((manifest.ok_or(CodecError::Inconsistent)?,pack.ok_or(CodecError::Inconsistent)?,h.finalize().into()))
}
#[cfg(feature="capability-ingress")]
pub fn issue_observer(a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,initial:&VerifiedInitial,terminal:&OriginalStageTerminal,slots:&[OriginalStageSlot],
 retirement:&OriginalStageRetirement,observer:&OriginalObserverIssue,current:&CurrentStageWorker<'_>)->Result<(),CodecError>{
 current.require(&observer.observer,a,true)?;if current.selected_signed_source_release.acceptance_sha256!=issue.signed_release_sha256{return Err(CodecError::Inconsistent)}nonzero(&observer.request_sha256)?;nonzero(&observer.selection_sha256)?;nonzero(&retirement.response_sha256)?;
 if retirement.producer!=issue.producer||retirement.invocation_id!=issue.invocation_id||retirement.stage_request_sha256!=issue.request_sha256
  ||observer.observer.fence.identity==issue.producer.fence.identity||observer.observer.certificate_sha256==issue.producer.certificate_sha256
  ||observer.invocation_id.is_empty()||observer.invocation_id==issue.invocation_id{return Err(CodecError::Inconsistent)}
 stage_verified_objects(a,initial,terminal,slots)?;Ok(())
}
#[cfg(feature="capability-ingress")]
pub fn original_observation_digest(a:&OriginalPublicationAllocation,observer:&OriginalObserverIssue,candidate:&NativeAcceptedRoot,terminal:&OriginalStageTerminal,raw:&[u8])->Result<Hash,CodecError>{
 use crate::original_v2::pangrova::protocol::v2::LanceBlobCandidateObserveResult;
 if raw.is_empty()||raw.len()>1024{return Err(CodecError::Bounds)}
 let v=LanceBlobCandidateObserveResult::decode(raw).map_err(|_|CodecError::NonCanonical)?;
 if v.encode_to_vec()!=raw{return Err(CodecError::NonCanonical)}
 let invocation=v.original_observer.as_ref().ok_or(CodecError::Inconsistent)?;
 let worker=invocation.target_worker.as_ref().ok_or(CodecError::Inconsistent)?;
 let stored=&observer.observer.fence.identity;
 if invocation.invocation_id!=observer.invocation_id||invocation.request_sha256!=observer.request_sha256
  ||worker.admission_domain_id!=stored.admission_domain_id||worker.incarnation_id!=stored.incarnation_id
  ||v.selection_sha256!=observer.selection_sha256||v.inventory_sha256!=terminal.terminal_inventory_sha256
  ||v.physical_schema_sha256!=a.base_schema_sha256||v.semantic_schema_sha256!=a.semantic_schema_sha256||v.rows!=candidate.rows
  ||!v.sdk_joined||v.closure_profile!=2||v.field_rows.len()!=1{return Err(CodecError::Inconsistent)}
 let row=&v.field_rows[0];let root=row.extent_root.as_ref().ok_or(CodecError::Inconsistent)?;
 if row.field_id!=Some(candidate.blob_field_id as i32)||!row.rows_sha256.is_empty()||row.segment_seal.is_some()||row.tree_seal.is_some()
  ||root.format_version!=1||root.source_scope_sha256!=a.source.stable_scope(&a.base_schema_sha256)?||root.publication_intent_sha256!=a.fingerprint
  ||root.version!=candidate.version||root.rows!=candidate.rows||root.data_objects!=candidate.extent_member_count||root.data_bytes!=candidate.extent_data_bytes
  ||root.blob_field_id!=Some(candidate.blob_field_id as i32)||root.row_root_sha256!=candidate.extent_row_root_sha256||root.member_root_sha256!=candidate.extent_root_sha256
  ||root.pack_index_sha256!=candidate.pack_index_sha256||root.pack_index_bytes!=candidate.pack_index_bytes||root.pack_bytes!=candidate.extent_pack.size_bytes as u64
  ||root.pack_sha256!=candidate.extent_pack.content_sha256||root.parent_pack_sha256!=a.base_pack_sha256{return Err(CodecError::Inconsistent)}
 Ok(Sha256::digest(raw).into())
}
/// Exact original SourceObjectPage.digest of only the bounded newly closed
/// native roster, SOURCE purpose without embedded provider version. The
/// independently verified immutable receipt roster is bound separately.
pub fn original_prepared_object_digest(slots:&[OriginalStageSlot])->Result<Hash,CodecError>{
 if slots.len()<4||slots.len()>MAX_PREFIX+1{return Err(CodecError::Bounds)}
 let mut members=slots.iter().map(|s|&s.member).collect::<Vec<_>>();
 members.sort_unstable_by(|a,b|a.relative_path.as_bytes().cmp(b.relative_path.as_bytes()));
 if members.windows(2).any(|v|v[0].relative_path==v[1].relative_path){return Err(CodecError::Inconsistent)}
 let mut h=Sha256::new();
 for m in members{h.update(u32_len(m.relative_path.len())?);h.update(m.relative_path.as_bytes());h.update(m.bytes.to_be_bytes());h.update(1u32.to_be_bytes());}
 Ok(h.finalize().into())
}
#[cfg(feature="capability-ingress")]
pub fn observe_candidate(a:&OriginalPublicationAllocation,issue:&OriginalStageIssue,initial:&VerifiedInitial,terminal:&OriginalStageTerminal,
 slots:&[OriginalStageSlot],retirement:&OriginalStageRetirement,observer:&OriginalObserverIssue,current:&CurrentStageWorker<'_>,
 original_response:&[u8])->Result<OriginalQualifiedStageSeal,CodecError>{
 current.require(&observer.observer,a,false)?;if current.selected_signed_source_release.acceptance_sha256!=issue.signed_release_sha256{return Err(CodecError::Inconsistent)}
 nonzero(&retirement.response_sha256)?;
 if retirement.producer!=issue.producer||retirement.invocation_id!=issue.invocation_id||retirement.stage_request_sha256!=issue.request_sha256
  ||observer.observer.fence.identity==issue.producer.fence.identity||observer.observer.certificate_sha256==issue.producer.certificate_sha256{return Err(CodecError::Inconsistent)}
 let(manifest,pack,objects)=stage_verified_objects(a,initial,terminal,slots)?;
 let native_metadata_sha256=original_prepared_object_digest(slots)?;
 // Candidate is derived from the selected original verified provider refs,
 // immutable allocation and actual terminal root; no caller root/digest.
 let candidate=NativeAcceptedRoot{membership_id:a.fingerprint,manifest_relative_path:a.manifest_relative_path.clone(),manifest,extent_pack:pack,
  extent_root_sha256:terminal.member_root_sha256,extent_member_count:terminal.cumulative_objects,extent_row_root_sha256:terminal.row_root_sha256,
  extent_data_bytes:terminal.cumulative_bytes,blob_field_id:a.blob_field_id,pack_index_sha256:terminal.index_sha256,pack_index_bytes:terminal.index_bytes,
  parent_pack_sha256:Some(a.base_pack_sha256),version:a.base_version.checked_add(1).ok_or(CodecError::Bounds)?,rows:terminal.cumulative_rows,
  schema_sha256:a.base_schema_sha256,semantic_schema_sha256:a.semantic_schema_sha256,native_metadata_sha256};
 let observation=original_observation_digest(a,observer,&candidate,terminal,original_response)?;
 let mut preparation=Sha256::new();preparation.update(b"PANGROVA-META-ORIGINAL-PREPARED-SOURCE-V17\0");preparation.update(a.commitment()?);
 preparation.update(candidate.commitment(&a.source)?);preparation.update(objects);preparation.update(native_metadata_sha256);preparation.update(observation);
 let seal=OriginalQualifiedStageSeal{allocation_sha256:a.commitment()?,source:a.source.clone(),execution_id:a.execution_id.clone(),fingerprint:a.fingerprint,
  candidate,elected_objects_sha256:objects,original_preparation_sha256:preparation.finalize().into(),original_stage_request_sha256:issue.request_sha256,
  original_verified_retirement_sha256:retirement.response_sha256,original_candidate_observation_sha256:observation,
  producer_worker_id:issue.producer.fence.identity.worker_id.clone(),observer_worker_id:observer.observer.fence.identity.worker_id.clone(),
  delta_rows:initial.delta_rows,delta_data_objects:initial.data_objects,delta_data_bytes:initial.data_bytes};
 seal.prepare(a)?;Ok(seal)
}

#[cfg(all(test,feature="capability-ingress"))]
mod tests{
 use super::*;
 use crate::{source_acl_model::TableIdentity,source_publication_model::SourceIdentity,worker_model::{WorkerIdentity,WorkerRegistration},
  immutable_root_ref::ObjectProvider};
 fn t(epoch_second:i64)->InstantValue{InstantValue{epoch_second,nano:0}}
 fn route(scope:&[u8])->MetaScopeRoute{MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:scope.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:2}}
 fn allocation()->OriginalPublicationAllocation{
  let fp=[8;32];OriginalPublicationAllocation{source:SourceIdentity{table:TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"raw".into(),table:"events".into()},
   table_id:"table-id".into(),dataset_uri:"s3://bucket/events".into(),generation:1,deployment_incarnation:"deployment".into(),deployment_revision:2,exact_storage_scope_sha256:[7;32]},
   execution_id:"write".into(),fingerprint:fp,base_head_revision:2,base_version:1,base_rows:2,base_schema_sha256:[12;32],base_root_sha256:[13;32],base_pack_sha256:[14;32],
   base_data_objects:4,base_data_bytes:128,blob_field_id:1,semantic_schema_sha256:[15;32],exact_elected_journal_sha256:[16;32],
   elected_cohort_sha256:[17;32],elected_rows:2,manifest_relative_path:format!("_pangrova/prepared/{}.manifest",source::hex(&fp))}
 }
 fn worker(id:&str,inc:&str,cert:u8)->(StageWorker,RootActorEnrollment,WorkerMember){
  let identity=WorkerIdentity{worker_id:id.into(),admission_domain_id:"01234567-89ab-cdef-0123-456789abcdef".into(),incarnation_id:inc.into()};
  let fence=WorkerFence{identity:identity.clone(),generation:1,token:2};
  let enrollment=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:b"cluster".to_vec(),certificate_sha256:[cert;32],role:RootActorRole::Worker,logical_id:id.into(),
   process_incarnation:inc.into(),worker_admission_domain_id:Some(identity.admission_domain_id.clone()),root_authority_epoch:2,registry_authority_epoch:2,
   active:true,allowed_scopes:vec![WORKER_REGISTRY_SCOPE.to_vec()]};
  let member=WorkerMember{qualified_worker_pool_id:None,registration:WorkerRegistration{identity,host:format!("host-{id}"),http_port:1,transport_port:2,protocol_version:2,rack_id:None,
   data_locality:vec![],result_port:3,capability_inventory:vec![1,2,3],copy_tls_port:4,shuffle:None,cdc_ingest_supported:false,stage:None},
   fence:fence.clone(),lifecycle:WorkerLifecycle::Ready,registered_at:t(1),expires_at:t(100),revision:6,registration_revision:5};
  (StageWorker{fence,certificate_sha256:[cert;32],enrollment_revision:3,registration_revision:5},enrollment,member)
 }
 /// Pure directed typed lifecycle with synthetic selected worker/SDK callback
 /// facts. This is not a signed production qualification or provider IO test.
 #[test]
 fn exact_original_prefix_pack_and_distinct_independent_observer(){
  let a=allocation();
  let (producer,producer_enrollment,producer_member)=worker("producer","12345678-89ab-cdef-0123-456789abcdef",3);
  let (observer,observer_enrollment,observer_member)=worker("observer","22345678-89ab-cdef-0123-456789abcdef",4);
  let root=route(ROOT_DIRECTORY_SCOPE);let registry=route(WORKER_REGISTRY_SCOPE);let target=route(SECURITY_SOURCE_PUBLICATION_SCOPE);
  let release=SignedSourceQualification{stable_scope_sha256:a.source.stable_scope(&a.base_schema_sha256).unwrap(),acceptance_sha256:[18;32],
    inventory_sha256:Sha256::digest(&producer_member.registration.capability_inventory).into(),retirement_enabled:true,frame_provider:crate::source_input_frame::FrameProviderPolicy{provider:crate::immutable_root_ref::ObjectProvider::S3,scope_sha256:[21;32],key_prefix:"private/original-frames".into(),purpose_mask:15},frame_authority_sha256:[19;32]};
  let current=CurrentStageWorker{source_route:&target,root_route:&root,worker_registry_route:&registry,selected_enrollment:&producer_enrollment,
   enrollment_revision:3,selected_worker:&producer_member,selected_signed_source_release:&release,current_at:t(2)};
  let issue=OriginalStageIssue{allocation_sha256:a.commitment().unwrap(),producer:producer.clone(),signed_release_sha256:release.acceptance_sha256,invocation_id:"stage".into(),
   request_sha256:[37;32],transaction_uuid:original_worker_transaction(&a,50,&producer).unwrap(),timestamp_nanos:50,stage_bytes:1024,metadata_bytes:2*MAX_PACK_BYTES};
  issue.require(&a,&current).unwrap();
  let mut wrong_scope=producer_enrollment.clone();wrong_scope.allowed_scopes=vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()];
  let wrong_current=CurrentStageWorker{selected_enrollment:&wrong_scope,..current};
  assert!(issue.require(&a,&wrong_current).is_err());
  let current=CurrentStageWorker{selected_enrollment:&producer_enrollment,..wrong_current};
  let foreign=CurrentStageWorker{selected_enrollment:&observer_enrollment,selected_worker:&observer_member,..current};
  assert!(issue.require(&a,&foreign).is_err());
  let current=CurrentStageWorker{selected_enrollment:&producer_enrollment,selected_worker:&producer_member,..foreign};

  let expired=CurrentStageWorker{current_at:t(100),..current};assert!(issue.require(&a,&expired).is_err());
  let current=CurrentStageWorker{current_at:t(2),..expired};
  let members=vec![OriginalStageMember{role:MemberRole::Manifest,relative_path:a.manifest_relative_path.clone(),bytes:80,sha256:[21;32]},
    OriginalStageMember{role:MemberRole::Transaction,relative_path:format!("_transactions/1-{}.txn",uuid_text(issue.transaction_uuid)),bytes:40,sha256:[22;32]},
    OriginalStageMember{role:MemberRole::Data,relative_path:"data/new.lance".into(),bytes:32,sha256:[23;32]}];
  let initial=OriginalStageInitial{original_response_sha256:[24;32],inventory_sha256:original_inventory_digest(&members,false).unwrap(),
   original_delta_rows:2,semantic_schema_sha256:a.semantic_schema_sha256,physical_schema_sha256:a.base_schema_sha256,
   producer_row_root_sha256:[25;32],blob_field_id:a.blob_field_id,members};
  let (header,slots)=initial.verify(&a,&issue,&current).unwrap();
  let verify=|s:&OriginalStageSlot|{
   let started=s.start([26;32]).unwrap();assert!(started.start([26;32]).is_err());
   let revision=ImmutableObjectRef{provider:s.target.provider,scope_sha256:s.target.scope_sha256,object_key:s.target.object_key.clone(),
    version_id:format!("version-{}",s.ordinal),size_bytes:s.target.size_bytes,content_sha256:s.target.content_sha256};
   let mut wrong=revision.clone();wrong.scope_sha256=[99;32];assert!(started.acknowledge([26;32],wrong).is_err());
   let ack=started.acknowledge([26;32],revision.clone()).unwrap();assert!(ack.verify([26;32],&revision,&[0;32]).is_err());
   ack.verify([26;32],&revision,&revision.content_sha256).unwrap()
  };
  let mut verified=slots.iter().map(verify).collect::<Vec<_>>();
  assert!(verified_prefix_digest(&a,&header,&verified[..2]).is_err());
  let prefix=verified_prefix_digest(&a,&header,&verified).unwrap();
  let pack_sha=[27;32];let pack=OriginalStageMember{role:MemberRole::ExtentPack,
   relative_path:format!("_pangrova/blob-extents/{}/{}.bin",source::hex(&a.fingerprint),source::hex(&pack_sha)),bytes:100,sha256:pack_sha};
  let mut all=initial.members.clone();all.push(pack.clone());
  let terminal=OriginalStageTerminal{original_response_sha256:[28;32],original_initial_sha256:initial.original_response_sha256,verified_prefix_sha256:prefix,
   terminal_inventory_sha256:original_inventory_digest(&all,true).unwrap(),row_root_sha256:header.row_root_sha256,member_root_sha256:[29;32],
   index_sha256:[30;32],index_bytes:20,parent_pack_sha256:a.base_pack_sha256,cumulative_rows:4,cumulative_objects:5,cumulative_bytes:160,blob_field_id:a.blob_field_id,pack};
  let mut wrong=terminal.clone();wrong.parent_pack_sha256=[99;32];assert!(wrong.verify(&a,&issue,&header,&verified,&current).is_err());
  let pack_slot=terminal.verify(&a,&issue,&header,&verified,&current).unwrap();assert!(stage_verified_objects(&a,&header,&terminal,&verified).is_err());
  verified.push(verify(&pack_slot));let(manifest,pack,_)=stage_verified_objects(&a,&header,&terminal,&verified).unwrap();
  let mut raw_retirement=crate::original_v2::pangrova::protocol::v2::LanceBlobStageControlResult{invocation_id:issue.invocation_id.clone(),
   request_sha256:issue.request_sha256.to_vec(),state:2,inventory:None};
  assert!(OriginalStageRetirement::from_original_response(&a,&issue,&current,&raw_retirement.encode_to_vec()).is_err());
  raw_retirement.state=3;let retirement=OriginalStageRetirement::from_original_response(&a,&issue,&current,&raw_retirement.encode_to_vec()).unwrap();
  let observer_call=OriginalObserverIssue{observer:observer.clone(),invocation_id:"observer".into(),request_sha256:[32;32],selection_sha256:[36;32]};
  let observer_current=CurrentStageWorker{source_route:&target,root_route:&root,worker_registry_route:&registry,selected_enrollment:&observer_enrollment,
    enrollment_revision:3,selected_worker:&observer_member,selected_signed_source_release:&release,current_at:t(3)};
  assert!(issue_observer(&a,&issue,&header,&terminal,&verified,&retirement,&observer_call,&current).is_err());
  issue_observer(&a,&issue,&header,&terminal,&verified,&retirement,&observer_call,&observer_current).unwrap();
  use crate::original_v2::pangrova::protocol::v2::{LanceBlobCandidateObserveResult,LanceBlobObserverInvocation,WorkerExecutionIdentity,LanceBlobExtentRoot,lance_blob_candidate_observe_result::FieldRows};
  let original_root=LanceBlobExtentRoot{format_version:1,source_scope_sha256:a.source.stable_scope(&a.base_schema_sha256).unwrap().to_vec(),
   publication_intent_sha256:a.fingerprint.to_vec(),version:2,rows:4,data_objects:terminal.cumulative_objects,data_bytes:terminal.cumulative_bytes,
   blob_field_id:Some(a.blob_field_id as i32),row_root_sha256:terminal.row_root_sha256.to_vec(),member_root_sha256:terminal.member_root_sha256.to_vec(),
   pack_index_sha256:terminal.index_sha256.to_vec(),pack_index_bytes:terminal.index_bytes,pack_bytes:pack.size_bytes as u64,pack_sha256:pack.content_sha256.to_vec(),parent_pack_sha256:a.base_pack_sha256.to_vec()};
  let mut original=LanceBlobCandidateObserveResult{selection_sha256:observer_call.selection_sha256.to_vec(),inventory_sha256:terminal.terminal_inventory_sha256.to_vec(),
   physical_schema_sha256:a.base_schema_sha256.to_vec(),semantic_schema_sha256:a.semantic_schema_sha256.to_vec(),rows:4,sdk_joined:true,closure_profile:2,
   field_rows:vec![FieldRows{field_id:Some(a.blob_field_id as i32),rows_sha256:Vec::new(),segment_seal:None,tree_seal:None,extent_root:Some(original_root.clone())}],
   original_observer:Some(LanceBlobObserverInvocation{invocation_id:observer_call.invocation_id.clone(),request_sha256:observer_call.request_sha256.to_vec(),
    target_worker:Some(WorkerExecutionIdentity{admission_domain_id:observer.fence.identity.admission_domain_id.clone(),incarnation_id:observer.fence.identity.incarnation_id.clone()})})};
  original.field_rows[0].extent_root.as_mut().unwrap().row_root_sha256=[99;32].to_vec();
  assert!(observe_candidate(&a,&issue,&header,&terminal,&verified,&retirement,&observer_call,&observer_current,&original.encode_to_vec()).is_err());
  original.field_rows[0].extent_root=Some(original_root);
  let sealed=observe_candidate(&a,&issue,&header,&terminal,&verified,&retirement,&observer_call,&observer_current,&original.encode_to_vec()).unwrap();
  assert_eq!(sealed.candidate.manifest,manifest);
  assert_eq!(sealed.prepare(&a).unwrap().candidate.rows,4);assert_eq!(sealed.candidate.extent_pack.provider,ObjectProvider::S3);
 }
}

/// Verify the retained original observer selection from actual generated
/// canonical bytes against *all* exact current selected slots, terminal root,
/// original accepted parent and producer retirement, without a second parser.
#[cfg(feature="capability-ingress")]
pub fn verify_original_candidate_selection(a:&OriginalPublicationAllocation,head:&crate::source_publication_model::SourceHead,selected_catalog:&crate::source_catalog_model::CatalogDescriptor,issue:&OriginalStageIssue,
 initial:&VerifiedInitial,terminal:&OriginalStageTerminal,slots:&[OriginalStageSlot],retirement:&OriginalStageRetirement,
 observer:&OriginalObserverIssue,raw:&[u8])->Result<(),CodecError>{
 use crate::original_v2::pangrova::protocol::v2::LanceBlobCandidateSelection;
 if raw.is_empty()||raw.len()>400*1024{return Err(CodecError::Bounds)}
 let v=LanceBlobCandidateSelection::decode(raw).map_err(|_|CodecError::NonCanonical)?;
 let raw_digest:Hash=Sha256::digest(raw).into();
 if v.encode_to_vec()!=raw||raw_digest!=observer.selection_sha256||v.closure_profile!=2||v.retained_media.is_some()||v.retained_file.is_some()||v.create_reservation.is_some()
  ||v.segment_manifest.is_some()||v.retirement_response_sha256!=retirement.response_sha256||v.metadata_budget_bytes!=issue.metadata_bytes{return Err(CodecError::Inconsistent)}
 let inventory=v.inventory.as_ref().ok_or(CodecError::Inconsistent)?;
 if Sha256::digest(inventory.encode_to_vec()).as_slice()!=terminal.original_response_sha256{return Err(CodecError::Inconsistent)}
 let initial_slots=&slots[..slots.len().checked_sub(1).ok_or(CodecError::Inconsistent)?];
 stage_verified_objects(a,initial,terminal,slots)?;
 let decoded=OriginalStageTerminal::from_original_inventory(a,issue,initial,initial_slots,&inventory.encode_to_vec())?;
 if &decoded!=terminal{return Err(CodecError::Inconsistent)}
 let mut manifest=None;let mut transaction=None;let mut pack=None;let mut data=Vec::new();
 for slot in slots{
  let SlotState::Verified{revision,..}=&slot.state else{return Err(CodecError::Inconsistent)};
  let encoded=encode_original_receipt(&slot.member,revision)?;
  match slot.member.role{MemberRole::Manifest=>manifest=Some(encoded),MemberRole::Transaction=>transaction=Some(encoded),
   MemberRole::ExtentPack=>pack=Some(encoded),MemberRole::Data|MemberRole::Media=>data.push(encoded)}
 }
 if v.manifest.as_ref().map(Message::encode_to_vec)!=manifest||v.transaction.as_ref().map(Message::encode_to_vec)!=transaction
  ||v.extent_pack.as_ref().map(Message::encode_to_vec)!=pack||!v.data_and_media.iter().map(Message::encode_to_vec).eq(data){return Err(CodecError::Inconsistent)}
 require_original_append_base(a,head,selected_catalog,v.append_base.as_ref().ok_or(CodecError::Inconsistent)?)
}
#[cfg(feature="capability-ingress")]
pub fn require_original_append_base(a:&OriginalPublicationAllocation,head:&crate::source_publication_model::SourceHead,selected_catalog:&crate::source_catalog_model::CatalogDescriptor,parent:&crate::original_v2::pangrova::protocol::v2::LanceBlobAppendBase)->Result<(),CodecError>{
 let accepted=head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
 let snapshot=parent.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;let root=parent.extent_root.as_ref().ok_or(CodecError::Inconsistent)?;
 if accepted.commitment(&a.source)?!=a.base_root_sha256||parent.closure_profile!=2||parent.rows!=a.base_rows||parent.blob_field_id!=Some(a.blob_field_id as i32)
  ||parent.semantic_schema_sha256!=a.semantic_schema_sha256||!parent.field_rows_sha256.is_empty()||parent.field_segment_seal.is_some()||parent.field_tree_seal.is_some()
  ||parent.segment_manifest.is_some()||!parent.legacy_origins.is_empty()
  ||snapshot.closure_profile!=2||snapshot.table_id!=a.source.table_id||snapshot.table_generation!=a.source.generation||snapshot.tenant_id!=a.source.table.tenant
  ||snapshot.dataset_uri!=a.source.dataset_uri||snapshot.version!=a.base_version||snapshot.membership_id!=source::hex(&accepted.membership_id)
  ||snapshot.manifest_relative_path!=accepted.manifest_relative_path||snapshot.size_bytes!=accepted.manifest.size_bytes as u64
  ||snapshot.exact_revision_scope_sha256!=a.source.exact_storage_scope_sha256||snapshot.accepted_origin_catalog_revision!=a.source.deployment_revision
  ||snapshot.naming_scheme!="V2"{return Err(CodecError::Inconsistent)}
 let checksum_matches=|c:Option<&crate::original_v2::pangrova::protocol::v2::Checksum>,sha:&Hash|c.is_some_and(|c|c.algorithm==1&&c.digest==sha.as_slice());
 if !checksum_matches(snapshot.manifest_sha256.as_ref(),&accepted.manifest.content_sha256)
  ||!checksum_matches(snapshot.physical_schema_sha256.as_ref(),&a.base_schema_sha256){return Err(CodecError::Inconsistent)}
 let catalog=snapshot.catalog.as_ref().ok_or(CodecError::Inconsistent)?;
 if catalog.catalog_name!=a.source.table.catalog||catalog.catalog_incarnation_id!=a.source.deployment_incarnation||catalog.catalog_revision!=a.source.deployment_revision
  ||catalog.connector_provider!="lance"||!checksum_matches(catalog.configuration_fingerprint.as_ref(),&selected_catalog.configuration_fingerprint_sha256){return Err(CodecError::Inconsistent)}
 if root.format_version!=1||root.source_scope_sha256!=a.source.stable_scope(&a.base_schema_sha256)?||root.publication_intent_sha256!=accepted.membership_id
  ||root.version!=a.base_version||root.rows!=a.base_rows||root.data_objects!=a.base_data_objects||root.data_bytes!=a.base_data_bytes
  ||root.blob_field_id!=Some(a.blob_field_id as i32)||root.row_root_sha256!=accepted.extent_row_root_sha256||root.member_root_sha256!=accepted.extent_root_sha256
  ||root.pack_index_sha256!=accepted.pack_index_sha256||root.pack_index_bytes!=accepted.pack_index_bytes||root.pack_sha256!=accepted.extent_pack.content_sha256
  ||root.pack_bytes!=accepted.extent_pack.size_bytes as u64||root.parent_pack_sha256!=accepted.parent_pack_sha256.map(|h|h.to_vec()).unwrap_or_default(){return Err(CodecError::Inconsistent)}
 let parent_pack=OriginalStageMember{role:MemberRole::ExtentPack,relative_path:format!("_pangrova/blob-extents/{}/{}.bin",source::hex(&accepted.membership_id),source::hex(&accepted.extent_pack.content_sha256)),
  bytes:accepted.extent_pack.size_bytes as u64,sha256:accepted.extent_pack.content_sha256};
 if parent.extent_pack.as_ref().map(Message::encode_to_vec)!=Some(encode_original_receipt(&parent_pack,&accepted.extent_pack)?){return Err(CodecError::Inconsistent)}
 let parent_manifest=OriginalStageMember{role:MemberRole::Manifest,relative_path:accepted.manifest_relative_path.clone(),
  bytes:accepted.manifest.size_bytes as u64,sha256:accepted.manifest.content_sha256};
 let receipts=parent.receipts.as_ref().ok_or(CodecError::Inconsistent)?;
 if receipts.closure_profile!=2||receipts.manifest.as_ref().map(Message::encode_to_vec)!=Some(encode_original_receipt(&parent_manifest,&accepted.manifest)?)
  ||!receipts.objects.is_empty()||receipts.selected_membership_sha256.is_some()||receipts.complete_data_objects!=0||receipts.complete_membership_sha256.is_some()
  ||!receipts.physical_projection.is_empty()||receipts.extent_root.is_some()||receipts.extent_pack.is_some()||!receipts.member_proofs.is_empty()||!receipts.extent_role_sha256.is_empty(){return Err(CodecError::Inconsistent)}
 Ok(())
}
