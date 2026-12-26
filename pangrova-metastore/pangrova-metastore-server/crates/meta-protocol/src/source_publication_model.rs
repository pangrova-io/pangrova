//! First original nonadmin INSERT-only source accept and exact RESTRICT
//! privilege revoke. One co-located security/publication authority; external
//! native/provider I/O must be positively retained before this typed command.
//! No other format or authorization mode is silently admitted.
use crate::{
    authenticated_index::Hash,
    command_model::{InstantValue,MetaScopeRoute,framed,read_frame,text,opaque},
    immutable_root_ref::{ImmutableObjectRef,ObjectProvider},
    root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source_acl_model::{AclCell,CurrentAcl,RoleGrants,GrantChildren,RevokeAclPlan,TableIdentity,FEATURE_SOURCE_PUBLICATION},
    state_model::AnchorState,
    source_subject_model::{SourceSubjectAttestation,CurrentSubjectIssuer},
    source_catalog_model::{CatalogDescriptor,CatalogCell,CatalogMutationIntent,CatalogMutation,CurrentCatalogProof},
    source_sql_session_model::{self as sessions,SqlSessionIntent,SqlSessionMutation,FreezeQueryIntent,CurrentSessionIssuer,SqlSessionCell,SqlSessionHead,SqlSessionRevision,SqlOpenIndex,SqlTenantRoster,SqlProperties,OriginalQueryAdmission},
    storage_model::{self,CodecError,Cursor,Kind},
};
use sha2::{Digest,Sha256};
use serde::{Serialize,Deserialize,Serializer,Deserializer};

pub const REQUIRED_FEATURES:u64=crate::managed_format_model::MANAGED_SOURCE_FEATURES|8|crate::watch_model::FEATURE_WATCH_JOURNAL;
const MAX_CELL:usize=64*1024;
pub const MAX_SOURCE_COMMAND_BYTES:usize=512*1024;
const MAX_NATIVE_BYTES:u64=256*1024*1024;
const MAX_TEXT:usize=4096;
const INTENT_DOMAIN:&[u8]=b"PANGROVA-META-ORIGINAL-SOURCE-PUBLICATION-V17\0";
fn string(p:&mut Vec<u8>,s:&str)->Result<(),CodecError>{
    text(s)?;if s.len()>MAX_TEXT||s.contains('\0'){return Err(CodecError::Bounds);}framed(p,s.as_bytes())
}
fn read_string(r:&mut Cursor<'_>)->Result<String,CodecError>{
    let s=String::from_utf8(read_frame(r,MAX_TEXT)?).map_err(|_|CodecError::Utf8)?;
    string(&mut Vec::new(),&s)?;Ok(s)
}
fn hash(r:&mut Cursor<'_>)->Result<Hash,CodecError>{r.take(32)?.try_into().map_err(|_|CodecError::Truncated)}
fn nonzero(h:&Hash)->Result<(),CodecError>{if h==&[0;32]{return Err(CodecError::Inconsistent);}Ok(())}
pub(crate) fn hex(h:&Hash)->String{h.iter().map(|b|format!("{b:02x}")).collect()}
fn require_scope(route:&MetaScopeRoute)->Result<(),CodecError>{
    route.validate()?;if route.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE{return Err(CodecError::Inconsistent);}Ok(())
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceIdentity{
    pub table:TableIdentity,pub table_id:String,pub dataset_uri:String,pub generation:u64,
    pub deployment_incarnation:String,pub deployment_revision:u64,pub exact_storage_scope_sha256:Hash,
}
mod lance_dataset_root;

impl SourceIdentity{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.table.append(p)?;string(p,&self.table_id)?;string(p,&self.dataset_uri)?;string(p,&self.deployment_incarnation)?;
        if self.generation==0||self.generation>i64::MAX as u64||self.deployment_revision==0||self.deployment_revision>i64::MAX as u64{return Err(CodecError::Bounds);}
        self.remote_dataset_prefix()?;
        nonzero(&self.exact_storage_scope_sha256)?;p.extend(self.generation.to_be_bytes());p.extend(self.deployment_revision.to_be_bytes());p.extend(self.exact_storage_scope_sha256);Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{table:TableIdentity::read(r)?,table_id:read_string(r)?,dataset_uri:read_string(r)?,deployment_incarnation:read_string(r)?,
            generation:r.u64()?,deployment_revision:r.u64()?,exact_storage_scope_sha256:hash(r)?};
        v.append(&mut Vec::new())?;Ok(v)
    }
    pub(crate) fn provider(&self)->ObjectProvider{if self.dataset_uri.starts_with("s3://"){ObjectProvider::S3}else{ObjectProvider::Oss}}
    /// Exact original Lance stable source identity (LanceBlobExtentProfile.sourceScope).
    pub fn stable_scope(&self,schema:&Hash)->Result<Hash,CodecError>{
        self.append(&mut Vec::new())?;nonzero(schema)?;
        let mut p=b"pangrova.lance.managed-blob.stable-source.v1\0".to_vec();
        let put=|p:&mut Vec<u8>,v:&str|->Result<(),CodecError>{p.extend(u32::try_from(v.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(v.as_bytes());Ok(())};
        put(&mut p,&self.table.catalog)?;put(&mut p,&self.deployment_incarnation)?;p.extend(self.deployment_revision.to_be_bytes());
        put(&mut p,&self.table.tenant)?;put(&mut p,&self.table_id)?;p.extend(self.generation.to_be_bytes());put(&mut p,&self.dataset_uri)?;
        p.extend(schema);p.extend(self.exact_storage_scope_sha256);Ok(Sha256::digest(p).into())
    }

}
/// Native Lance remains the original owner of manifest + extent pack bytes.
/// Meta retains only the exact accepted immutable reference, scalar version,
/// and semantic closure root/count; not copied native payload or member rows.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct NativeAcceptedRoot{
    pub membership_id:Hash,pub manifest_relative_path:String,pub manifest:ImmutableObjectRef,
    pub extent_pack:ImmutableObjectRef,pub extent_root_sha256:Hash,pub extent_member_count:u64,
    pub extent_row_root_sha256:Hash,pub extent_data_bytes:u64,pub blob_field_id:u32,
    pub pack_index_sha256:Hash,pub pack_index_bytes:u64,pub parent_pack_sha256:Option<Hash>,
    pub version:u64,pub rows:u64,pub schema_sha256:Hash,pub semantic_schema_sha256:Hash,pub native_metadata_sha256:Hash,
}
impl NativeAcceptedRoot{
    pub(crate) fn append(&self,p:&mut Vec<u8>,source:&SourceIdentity)->Result<(),CodecError>{
        for h in [&self.membership_id,&self.extent_root_sha256,&self.extent_row_root_sha256,&self.pack_index_sha256,
            &self.schema_sha256,&self.semantic_schema_sha256,&self.native_metadata_sha256]{nonzero(h)?;}
        if self.version==0||self.version>i64::MAX as u64||self.rows==0||self.rows>(1u64<<32)||self.extent_member_count==0
            ||self.extent_member_count>4096*512||self.extent_data_bytes==0||self.extent_data_bytes>i64::MAX as u64
            ||self.blob_field_id>i32::MAX as u32||self.pack_index_bytes==0||self.pack_index_bytes>64*1024
            ||self.extent_pack.size_bytes<=self.pack_index_bytes as i64||self.extent_pack.size_bytes>1024*1024
            ||self.version==1&&(self.parent_pack_sha256.is_some()||self.rows>4096||self.extent_member_count>256||self.extent_data_bytes>256*1024*1024)||self.manifest_relative_path!=format!("_pangrova/prepared/{}.manifest",hex(&self.membership_id))
            ||self.manifest.object_key!=source.source_object_key(&self.manifest_relative_path)?
            ||self.extent_pack.object_key!=source.source_object_key(&format!("_pangrova/blob-extents/{}/{}.bin",hex(&self.membership_id),hex(&self.extent_pack.content_sha256)))?
            ||self.manifest.provider!=source.provider()||self.extent_pack.provider!=source.provider()
            ||self.manifest.scope_sha256!=source.exact_storage_scope_sha256||self.extent_pack.scope_sha256!=source.exact_storage_scope_sha256{
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.membership_id);string(p,&self.manifest_relative_path)?;
        self.manifest.append(p,MAX_NATIVE_BYTES)?;self.extent_pack.append(p,MAX_NATIVE_BYTES)?;
        p.extend(source.stable_scope(&self.schema_sha256)?);
        p.extend(self.extent_root_sha256);p.extend(self.extent_member_count.to_be_bytes());p.extend(self.extent_row_root_sha256);p.extend(self.extent_data_bytes.to_be_bytes());
        p.extend(self.blob_field_id.to_be_bytes());p.extend(self.pack_index_sha256);p.extend(self.pack_index_bytes.to_be_bytes());optional_hash(p,self.parent_pack_sha256)?;
        p.extend(self.version.to_be_bytes());p.extend(self.rows.to_be_bytes());p.extend(self.schema_sha256);p.extend(self.semantic_schema_sha256);p.extend(self.native_metadata_sha256);Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>,source:&SourceIdentity)->Result<Self,CodecError>{
        let membership_id=hash(r)?;let manifest_relative_path=read_string(r)?;let manifest=ImmutableObjectRef::read(r,MAX_NATIVE_BYTES)?;
        let extent_pack=ImmutableObjectRef::read(r,MAX_NATIVE_BYTES)?;let stable_scope=hash(r)?;
        let v=Self{membership_id,manifest_relative_path,manifest,extent_pack,extent_root_sha256:hash(r)?,extent_member_count:r.u64()?,
            extent_row_root_sha256:hash(r)?,extent_data_bytes:r.u64()?,blob_field_id:r.u32()?,pack_index_sha256:hash(r)?,pack_index_bytes:r.u64()?,parent_pack_sha256:read_optional_hash(r)?,
            version:r.u64()?,rows:r.u64()?,schema_sha256:hash(r)?,semantic_schema_sha256:hash(r)?,native_metadata_sha256:hash(r)?};
        if stable_scope!=source.stable_scope(&v.schema_sha256)?{return Err(CodecError::Inconsistent)}
        v.append(&mut Vec::new(),source)?;Ok(v)
    }
    pub fn commitment(&self,source:&SourceIdentity)->Result<Hash,CodecError>{let mut p=b"native-source-root-v1\0".to_vec();self.append(&mut p,source)?;Ok(Sha256::digest(p).into())}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceHead{
    pub source:SourceIdentity,pub head_revision:u64,pub version:u64,pub rows:u64,pub schema_sha256:Hash,
    pub accepted:Option<NativeAcceptedRoot>,
}
impl SourceHead{
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.source.append(p)?;if self.head_revision==0||self.head_revision>i64::MAX as u64||self.version>i64::MAX as u64||self.rows>i64::MAX as u64{return Err(CodecError::Bounds);}
        nonzero(&self.schema_sha256)?;p.extend(self.head_revision.to_be_bytes());p.extend(self.version.to_be_bytes());p.extend(self.rows.to_be_bytes());p.extend(self.schema_sha256);
        match &self.accepted{None if self.version==0&&self.rows==0=>p.push(0),Some(a) if a.version==self.version&&a.rows==self.rows&&a.schema_sha256==self.schema_sha256=>{p.push(1);a.append(p,&self.source)?;},_=>return Err(CodecError::Inconsistent)}Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let source=SourceIdentity::read(r)?;let head_revision=r.u64()?;let version=r.u64()?;let rows=r.u64()?;let schema_sha256=hash(r)?;
        let accepted=match r.u8()?{0=>None,1=>Some(NativeAcceptedRoot::read(r,&source)?),_=>return Err(CodecError::NonCanonical)};
        let v=Self{source,head_revision,version,rows,schema_sha256,accepted};v.append(&mut Vec::new())?;Ok(v)
    }
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum WriteState{Pending=1,Accepted=2,Aborted=3}
impl WriteState{fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{match r.u8()?{1=>Ok(Self::Pending),2=>Ok(Self::Accepted),3=>Ok(Self::Aborted),_=>Err(CodecError::Kind)}}}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalPublicationReservation{
    pub source:SourceIdentity,pub execution_id:String,pub fingerprint:Hash,pub base_head_revision:u64,pub base_version:u64,
    pub candidate:NativeAcceptedRoot,pub original_allocation_sha256:Hash,pub seal_receipt_sha256:Hash,pub elected_objects_sha256:Hash,pub original_preparation_sha256:Hash,
    pub original_source_hold_sha256:Option<Hash>,pub state:WriteState,
}
fn optional_hash(p:&mut Vec<u8>,h:Option<Hash>)->Result<(),CodecError>{
    match h{None=>p.push(0),Some(h)=>{nonzero(&h)?;p.push(1);p.extend(h);}}Ok(())
}
fn read_optional_hash(r:&mut Cursor<'_>)->Result<Option<Hash>,CodecError>{match r.u8()?{0=>Ok(None),1=>Ok(Some(hash(r)?)),_=>Err(CodecError::NonCanonical)}}
impl OriginalPublicationReservation{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.source.append(p)?;string(p,&self.execution_id)?;nonzero(&self.fingerprint)?;
        if self.base_head_revision==0||self.base_version.checked_add(1)!=Some(self.candidate.version)||self.candidate.membership_id!=self.fingerprint{return Err(CodecError::Inconsistent);}
        p.extend(self.fingerprint);p.extend(self.base_head_revision.to_be_bytes());p.extend(self.base_version.to_be_bytes());
        self.candidate.append(p,&self.source)?;
        for h in [&self.original_allocation_sha256,&self.seal_receipt_sha256,&self.elected_objects_sha256,&self.original_preparation_sha256]{nonzero(h)?;p.extend(h);}
        optional_hash(p,self.original_source_hold_sha256)?;p.push(self.state as u8);Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let source=SourceIdentity::read(r)?;let execution_id=read_string(r)?;let fingerprint=hash(r)?;let base_head_revision=r.u64()?;let base_version=r.u64()?;
        let candidate=NativeAcceptedRoot::read(r,&source)?;
        let v=Self{source,execution_id,fingerprint,base_head_revision,base_version,candidate,original_allocation_sha256:hash(r)?,seal_receipt_sha256:hash(r)?,
            elected_objects_sha256:hash(r)?,original_preparation_sha256:hash(r)?,original_source_hold_sha256:read_optional_hash(r)?,state:WriteState::read(r)?};
        v.append(&mut Vec::new())?;Ok(v)
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct NativeWriteFinalization{pub published_version:u64,pub manifest_sha256:Hash}
impl NativeWriteFinalization{
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.published_version==0||self.published_version>i64::MAX as u64{return Err(CodecError::Bounds);}
        nonzero(&self.manifest_sha256)?;p.extend(self.published_version.to_be_bytes());p.extend(self.manifest_sha256);Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{published_version:r.u64()?,manifest_sha256:hash(r)?};v.append(&mut Vec::new())?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalWriteJournal{
    pub source:SourceIdentity,pub execution_id:String,pub principal:String,pub owner_id:String,pub owner_incarnation:String,
    pub fence:i64,pub fingerprint:Hash,pub authorization_receipt_sha256:Hash,pub elected_fragments_sha256:Hash,
    pub elected_cohort_sha256:Hash,pub elected_rows:u64,
    pub source_hold_sha256:Option<Hash>,pub source_hold_released:bool,pub state:WriteState,pub finalization:Option<NativeWriteFinalization>,
}
impl OriginalWriteJournal{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.source.append(p)?;for s in [&self.execution_id,&self.principal,&self.owner_id,&self.owner_incarnation]{string(p,s)?;}
        if self.fence<=0||self.elected_rows==0||self.elected_rows>4096|| (self.state==WriteState::Accepted)!=self.finalization.is_some()
            ||self.source_hold_released&&self.source_hold_sha256.is_none()||(self.source_hold_sha256.is_some()&&self.state==WriteState::Accepted&&!self.source_hold_released){
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.fence.to_be_bytes());for h in [&self.fingerprint,&self.authorization_receipt_sha256,&self.elected_fragments_sha256,&self.elected_cohort_sha256]{nonzero(h)?;p.extend(h);}
        p.extend(self.elected_rows.to_be_bytes());
        optional_hash(p,self.source_hold_sha256)?;p.push(u8::from(self.source_hold_released));p.push(self.state as u8);match &self.finalization{None=>p.push(0),Some(v)=>{p.push(1);v.append(p)?;}}Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let source=SourceIdentity::read(r)?;let execution_id=read_string(r)?;let principal=read_string(r)?;let owner_id=read_string(r)?;let owner_incarnation=read_string(r)?;
        let fence=r.u64()? as i64;let fingerprint=hash(r)?;let authorization_receipt_sha256=hash(r)?;let elected_fragments_sha256=hash(r)?;let elected_cohort_sha256=hash(r)?;let elected_rows=r.u64()?;let source_hold_sha256=read_optional_hash(r)?;
        let source_hold_released=match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::NonCanonical)};
        let v=Self{source,execution_id,principal,owner_id,owner_incarnation,fence,fingerprint,authorization_receipt_sha256,elected_fragments_sha256,elected_cohort_sha256,elected_rows,source_hold_sha256,source_hold_released,state:WriteState::read(r)?,finalization:match r.u8()?{0=>None,1=>Some(NativeWriteFinalization::read(r)?),_=>return Err(CodecError::NonCanonical)}};
        v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn commitment(&self)->Result<Hash,CodecError>{let mut p=b"original-elected-write-journal-v17\0".to_vec();self.append(&mut p)?;Ok(Sha256::digest(p).into())}
}
// Keep the actual new large native values on their own bounded heap owner.
// Decode the complete original canonical value in a noninlined factory so
// the shared consensus/snapshot decoder does not carry its inline temporary.
#[inline(never)]
fn read_large_native_owner<'a,T>(r:&mut Cursor<'a>,read:impl FnOnce(&mut Cursor<'a>)->Result<T,CodecError>)->Result<Box<T>,CodecError>{Ok(Box::new(read(r)?))}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum SourceCell{Head(SourceHead),Reservation(OriginalPublicationReservation),Journal(OriginalWriteJournal),Allocated(crate::source_prepare_model::OriginalPublicationAllocation),ObservedStage(crate::source_prepare_model::OriginalQualifiedStageSeal),Stage(crate::source_stage_state::SourceStageState),StageSlot(crate::source_stage_model::OriginalStageSlot),SourceQualification(crate::source_qualification_model::InstallSourceQualification),StageInputFrame(crate::source_input_frame::OriginalStageInputFrame),FrameTransfer(crate::source_input_frame::OriginalFrameTransfer),TaskPlan(crate::source_task_model::OriginalSourceTaskPlan),Task(crate::source_task_model::OriginalSourceTask),TaskPartition(crate::source_task_model::OriginalTaskPartition),TaskFrame(crate::source_task_model::OriginalTaskFrame),IcebergHead(Box<crate::managed_format_model::IcebergHead>),PaimonHead(Box<crate::managed_format_model::PaimonHead>),NativeNameIndex(crate::managed_format_model::NativeNameIndex),ManagedFormatJournal(Box<crate::managed_format_model::ManagedFormatJournal>),ManagedIcebergNamespace(Box<crate::managed_iceberg_catalog::ManagedIcebergNamespace>),ManagedIcebergTable(Box<crate::managed_iceberg_catalog::ManagedIcebergTable>),NativeNameCustody(Box<crate::native_global_name_custody::NativeNameCustody>),FileSpace(Box<crate::source_file_model::FileSpaceState>),FileSpaceName(Box<crate::source_file_model::FileSpaceNameIndex>),StorageProfile(Box<crate::source_file_model::StorageProfileState>),StorageProfileCurrent(Box<crate::source_file_model::StorageProfileCurrentIndex>)}
#[cfg(test)]
#[test]
fn new_native_variants_do_not_expand_shared_consensus_and_snapshot_owners(){
 assert!(std::mem::size_of::<SourceIntent>()<=1392);
 assert!(std::mem::size_of::<SourceAuthorityCommand>()<=1904);
 assert!(std::mem::size_of::<SourceCell>()<=1328);
 assert!(std::mem::size_of::<crate::command_model::TypedCommand>()<=1904);
}
impl SourceCell{
 fn max_payload(&self)->usize{if matches!(self,Self::ManagedFormatJournal(_)){crate::managed_format_model::MAX_NATIVE_JOURNAL_BYTES}else{MAX_CELL}}
 pub fn required_features(&self)->u64{match self{Self::IcebergHead(_)|Self::PaimonHead(_)|Self::NativeNameIndex(_)|Self::ManagedFormatJournal(_)|Self::NativeNameCustody(_)|Self::TaskPlan(_)|Self::TaskFrame(_)|Self::ManagedIcebergNamespace(_)|Self::ManagedIcebergTable(_)=>crate::managed_format_model::MANAGED_SOURCE_FEATURES,_=>FEATURE_SOURCE_PUBLICATION}}
    pub fn encode(&self,revision:u64)->Result<Vec<u8>,CodecError>{
        if revision==0{return Err(CodecError::Bounds);}let mut p=Vec::new();
        match self{Self::Head(v)=>{p.push(1);v.append(&mut p)?;},Self::Reservation(v)=>{p.push(2);v.append(&mut p)?;},Self::Journal(v)=>{p.push(3);v.append(&mut p)?;},Self::Allocated(v)=>{p.push(4);v.append(&mut p)?;},Self::ObservedStage(v)=>{p.push(5);v.append(&mut p)?;},Self::Stage(v)=>{p.push(6);v.append(&mut p)?;},Self::StageSlot(v)=>{p.push(7);crate::source_stage_state::append_slot(v,&mut p)?;},Self::SourceQualification(v)=>{p.push(8);v.append(&mut p)?;},Self::StageInputFrame(v)=>{p.push(9);v.append(&mut p)?;},Self::FrameTransfer(v)=>{p.push(10);v.append(&mut p)?;},Self::TaskPlan(v)=>{p.push(11);v.append(&mut p)?;},Self::Task(v)=>{p.push(12);v.append(&mut p)?;},Self::TaskPartition(v)=>{p.push(13);v.append(&mut p)?;},Self::TaskFrame(v)=>{p.push(14);v.append(&mut p)?;},Self::IcebergHead(v)=>{p.push(15);v.append(&mut p)?;},Self::PaimonHead(v)=>{p.push(16);v.append(&mut p)?;},Self::NativeNameIndex(v)=>{p.push(17);v.append(&mut p)?;},Self::ManagedFormatJournal(v)=>{v.future_domain_reserve()?;p.push(18);v.append(&mut p)?;},Self::ManagedIcebergNamespace(v)=>{p.push(19);v.append(&mut p)?;},Self::ManagedIcebergTable(v)=>{p.push(20);v.append(&mut p)?;},Self::NativeNameCustody(v)=>{if revision!=v.changed_at.index{return Err(CodecError::Inconsistent)}v.future_domain_reserve()?;p.push(21);v.append(&mut p)?;},Self::FileSpace(v)=>{p.push(22);v.append(&mut p)?;},Self::FileSpaceName(v)=>{p.push(23);v.append(&mut p)?;},Self::StorageProfile(v)=>{p.push(24);v.append(&mut p)?;},Self::StorageProfileCurrent(v)=>{p.push(25);v.append(&mut p)?;}}
        storage_model::encode(Kind::SourcePublicationState,revision,self.required_features(),&p,self.max_payload())
    }
    pub fn decode(bytes:&[u8])->Result<(u64,Self),CodecError>{
        let(rev,feature,p)=storage_model::decode(Kind::SourcePublicationState,bytes,crate::managed_format_model::MANAGED_SOURCE_FEATURES,crate::managed_format_model::MAX_NATIVE_JOURNAL_BYTES)?;
        if p.first()!=Some(&18)&&p.len()>MAX_CELL{return Err(CodecError::Bounds)}let mut r=Cursor::new(p);
        let v=match r.u8()?{1=>Self::Head(SourceHead::read(&mut r)?),2=>Self::Reservation(OriginalPublicationReservation::read(&mut r)?),3=>Self::Journal(OriginalWriteJournal::read(&mut r)?),4=>Self::Allocated(crate::source_prepare_model::OriginalPublicationAllocation::read(&mut r)?),5=>Self::ObservedStage(crate::source_prepare_model::OriginalQualifiedStageSeal::read(&mut r)?),6=>Self::Stage(crate::source_stage_state::SourceStageState::read(&mut r)?),7=>Self::StageSlot(crate::source_stage_state::read_slot(&mut r)?),8=>Self::SourceQualification(crate::source_qualification_model::InstallSourceQualification::read(&mut r)?),9=>Self::StageInputFrame(crate::source_input_frame::OriginalStageInputFrame::read(&mut r)?),10=>Self::FrameTransfer(crate::source_input_frame::OriginalFrameTransfer::read(&mut r)?),11=>Self::TaskPlan(crate::source_task_model::OriginalSourceTaskPlan::read(&mut r)?),12=>Self::Task(crate::source_task_model::OriginalSourceTask::read(&mut r)?),13=>Self::TaskPartition(crate::source_task_model::OriginalTaskPartition::read(&mut r)?),14=>Self::TaskFrame(crate::source_task_model::OriginalTaskFrame::read(&mut r)?),15=>Self::IcebergHead(read_large_native_owner(&mut r,|r|crate::managed_format_model::IcebergHead::read(r))?),16=>Self::PaimonHead(read_large_native_owner(&mut r,|r|crate::managed_format_model::PaimonHead::read(r))?),17=>Self::NativeNameIndex(crate::managed_format_model::NativeNameIndex::read(&mut r)?),18=>Self::ManagedFormatJournal(read_large_native_owner(&mut r,|r|crate::managed_format_model::ManagedFormatJournal::read(r))?),19=>Self::ManagedIcebergNamespace(Box::new(crate::managed_iceberg_catalog::ManagedIcebergNamespace::read(&mut r)?)),20=>Self::ManagedIcebergTable(Box::new(crate::managed_iceberg_catalog::ManagedIcebergTable::read(&mut r)?)),21=>Self::NativeNameCustody(read_large_native_owner(&mut r,|r|crate::native_global_name_custody::NativeNameCustody::read(r))?),22=>Self::FileSpace(Box::new(crate::source_file_model::FileSpaceState::read(&mut r)?)),23=>Self::FileSpaceName(Box::new(crate::source_file_model::FileSpaceNameIndex::read(&mut r)?)),24=>Self::StorageProfile(Box::new(crate::source_file_model::StorageProfileState::read(&mut r)?)),25=>Self::StorageProfileCurrent(Box::new(crate::source_file_model::StorageProfileCurrentIndex::read(&mut r)?)),_=>return Err(CodecError::Kind)};
        r.finish()?;if feature!=v.required_features(){return Err(CodecError::Feature)}if v.encode(rev)?!=bytes{return Err(CodecError::NonCanonical);}Ok((rev,v))
    }
}

pub fn source_head_key(generation:u64,source:&SourceIdentity)->Result<Vec<u8>,CodecError>{
    source.append(&mut Vec::new())?;source_head_identity_key(generation,&source.table,&source.deployment_incarnation)
}
/// Sole existing source head key shared by format-specific cells. The
/// exact original native uniqueness indexes are separately derived, not
/// another writable head.
pub fn source_head_identity_key(generation:u64,table:&TableIdentity,incarnation:&str)->Result<Vec<u8>,CodecError>{let mut identity=Vec::new();table.append(&mut identity)?;string(&mut identity,incarnation)?;source_key(generation,31,&identity)}
pub fn native_name_index_key(generation:u64,index:&crate::managed_format_model::NativeNameIndex)->Result<Vec<u8>,CodecError>{let mut identity=vec![7];identity.extend(index.identity_digest()?);source_key(generation,32,&identity)}
pub fn native_global_name_custody_key(generation:u64)->Result<Vec<u8>,CodecError>{source_key(generation,32,&[10])}
pub fn original_reservation_key(generation:u64,fingerprint:&Hash)->Result<Vec<u8>,CodecError>{nonzero(fingerprint)?;source_key(generation,32,fingerprint)}
pub fn original_stage_seal_key(generation:u64,fingerprint:&Hash)->Result<Vec<u8>,CodecError>{
    nonzero(fingerprint)?;let mut identity=vec![1];identity.extend(fingerprint);source_key(generation,32,&identity)
}
pub fn original_stage_key(generation:u64,fingerprint:&Hash)->Result<Vec<u8>,CodecError>{
    nonzero(fingerprint)?;let mut identity=vec![2];identity.extend(fingerprint);source_key(generation,32,&identity)
}
pub fn original_stage_slot_key(generation:u64,fingerprint:&Hash,ordinal:u16)->Result<Vec<u8>,CodecError>{
    nonzero(fingerprint)?;if usize::from(ordinal)>crate::source_stage_model::MAX_PREFIX{return Err(CodecError::Bounds)}
    let mut identity=vec![3];identity.extend(fingerprint);identity.extend(ordinal.to_be_bytes());source_key(generation,32,&identity)
}
pub fn original_source_qualification_key(generation:u64,stable_scope:&Hash)->Result<Vec<u8>,CodecError>{
    nonzero(stable_scope)?;let mut identity=vec![4];identity.extend(stable_scope);source_key(generation,32,&identity)
}
pub fn original_stage_input_frame_key(generation:u64,fingerprint:&Hash)->Result<Vec<u8>,CodecError>{nonzero(fingerprint)?;let mut id=vec![5];id.extend(fingerprint);source_key(generation,32,&id)}
pub fn original_frame_transfer_key(generation:u64,fingerprint:&Hash)->Result<Vec<u8>,CodecError>{nonzero(fingerprint)?;let mut id=vec![6];id.extend(fingerprint);source_key(generation,32,&id)}
pub fn original_journal_key(generation:u64,execution_id:&str)->Result<Vec<u8>,CodecError>{
    let mut p=Vec::new();string(&mut p,execution_id)?;source_key(generation,33,&p)
}
pub fn original_task_plan_key(generation:u64,execution:&str)->Result<Vec<u8>,CodecError>{let mut p=vec![1];string(&mut p,execution)?;source_key(generation,33,&p)}
pub fn original_task_key(generation:u64,execution:&str,task:&str)->Result<Vec<u8>,CodecError>{let mut p=vec![2];string(&mut p,execution)?;string(&mut p,task)?;source_key(generation,33,&p)}
pub fn original_task_partition_key(generation:u64,execution:&str,stage:i32,partition:i32)->Result<Vec<u8>,CodecError>{if stage<0||partition<0{return Err(CodecError::Bounds)}let mut p=vec![3];string(&mut p,execution)?;p.extend(stage.to_be_bytes());p.extend(partition.to_be_bytes());source_key(generation,33,&p)}
pub fn original_task_frame_key(generation:u64,execution:&str,role:&crate::source_task_model::TaskFrameRole)->Result<Vec<u8>,CodecError>{let mut p=vec![4];string(&mut p,execution)?;p.push(role.tag());if let Some((_,_,task))=role.task(){string(&mut p,task)?;}source_key(generation,33,&p)}
fn source_key(generation:u64,tag:u8,id:&[u8])->Result<Vec<u8>,CodecError>{
    let mut p=crate::state_model::generation_prefix(generation)?;p.extend([tag,1]);framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;framed(&mut p,id)?;Ok(p)
}
impl SourceCell{
    pub fn key(&self,generation:u64)->Result<Vec<u8>,CodecError>{match self{
        Self::Head(v)=>source_head_key(generation,&v.source),
        Self::IcebergHead(v)=>source_head_identity_key(generation,&v.identity.table,&v.identity.deployment_incarnation),Self::PaimonHead(v)=>source_head_identity_key(generation,&v.identity.table,&v.identity.deployment_incarnation),Self::NativeNameIndex(v)=>native_name_index_key(generation,v),Self::ManagedFormatJournal(v)=>original_journal_key(generation,&v.write.owner.execution_id),Self::ManagedIcebergNamespace(v)=>crate::managed_iceberg_catalog::namespace_key(generation,&v.tenant,&v.catalog,&v.namespace),Self::ManagedIcebergTable(v)=>crate::managed_iceberg_catalog::table_key(generation,&v.tenant,&v.catalog,&v.namespace,&v.table),Self::NativeNameCustody(_)=>native_global_name_custody_key(generation),
        Self::Reservation(v)=>original_reservation_key(generation,&v.fingerprint),
        Self::Journal(v)=>original_journal_key(generation,&v.execution_id),Self::Allocated(v)=>original_reservation_key(generation,&v.fingerprint),Self::ObservedStage(v)=>original_stage_seal_key(generation,&v.fingerprint),Self::Stage(v)=>original_stage_key(generation,&v.fingerprint),Self::StageSlot(v)=>original_stage_slot_key(generation,&v.fingerprint,v.ordinal),Self::SourceQualification(v)=>original_source_qualification_key(generation,&v.stable_scope()?),Self::StageInputFrame(v)=>original_stage_input_frame_key(generation,&v.fingerprint),Self::FrameTransfer(v)=>original_frame_transfer_key(generation,&v.fingerprint),Self::TaskPlan(v)=>original_task_plan_key(generation,&v.execution),Self::Task(v)=>original_task_key(generation,&v.execution,&v.task_id),Self::TaskPartition(v)=>original_task_partition_key(generation,&v.execution,v.stage,v.partition),Self::TaskFrame(v)=>original_task_frame_key(generation,&v.owner.execution,&v.role),Self::FileSpace(v)=>crate::source_file_model::file_space_key(generation,&v.id),Self::FileSpaceName(v)=>crate::source_file_model::file_space_name_key(generation,v.space_type,&v.catalog,&v.schema,&v.name),Self::StorageProfile(v)=>crate::source_file_model::storage_profile_key(generation,&v.definition.name,&v.incarnation_id,v.revision),Self::StorageProfileCurrent(v)=>crate::source_file_model::storage_profile_current_key(generation,&v.name)}}
}

/// Explicit first tranche: one exact original eager INSERT scope. The current
/// owner admitting the original journal must decode the genuine original
/// DeferredAuthorizationScope: exact single table INSERT, NONE read mode,
/// no extra SELECT/model/generated/retained FILE/media or alternate binding.
/// This typed command cannot replace any of those original permissions.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceAcceptIntent{
    pub source:SourceIdentity,pub execution_scope_id:Vec<u8>,pub execution_id:String,pub principal:String,pub owner_id:String,pub owner_incarnation:String,
    pub fence:i64,pub coordinator_certificate_sha256:Hash,pub coordinator_enrollment_revision:u64,pub fingerprint:Hash,pub authorization_receipt_sha256:Hash,pub elected_fragments_sha256:Hash,
    pub seal_receipt_sha256:Hash,pub candidate_sha256:Hash,pub expected_base_head_revision:u64,pub expected_base_version:u64,
}
impl SourceAcceptIntent{
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.source.append(p)?;opaque(&self.execution_scope_id)?;if self.execution_scope_id!=crate::root_directory_model::EXECUTION_OWNER_SCOPE||crate::state_model::execution_owner_scope(&self.execution_id)?!=crate::root_directory_model::EXECUTION_OWNER_SCOPE{return Err(CodecError::Inconsistent)}framed(p,&self.execution_scope_id)?;for s in [&self.execution_id,&self.principal,&self.owner_id,&self.owner_incarnation]{string(p,s)?;}
        if self.fence<=0||self.coordinator_enrollment_revision==0||self.expected_base_head_revision==0{return Err(CodecError::Bounds);}
        p.extend(self.fence.to_be_bytes());nonzero(&self.coordinator_certificate_sha256)?;p.extend(self.coordinator_certificate_sha256);p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        for h in [&self.fingerprint,&self.authorization_receipt_sha256,&self.elected_fragments_sha256,&self.seal_receipt_sha256,&self.candidate_sha256]{nonzero(h)?;p.extend(h);}
        p.extend(self.expected_base_head_revision.to_be_bytes());p.extend(self.expected_base_version.to_be_bytes());Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{source:SourceIdentity::read(r)?,execution_scope_id:read_frame(r,128)?,execution_id:read_string(r)?,principal:read_string(r)?,owner_id:read_string(r)?,owner_incarnation:read_string(r)?,
            fence:r.u64()? as i64,coordinator_certificate_sha256:hash(r)?,coordinator_enrollment_revision:r.u64()?,fingerprint:hash(r)?,authorization_receipt_sha256:hash(r)?,elected_fragments_sha256:hash(r)?,seal_receipt_sha256:hash(r)?,
            candidate_sha256:hash(r)?,expected_base_head_revision:r.u64()?,expected_base_version:r.u64()?};
        v.append(&mut Vec::new())?;Ok(v)
    }
}
/// Exact original QueryManager queryId is the same execution anchor ID.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct DdlExecutionOwner{
 pub execution_id:String,pub owner_id:String,pub owner_incarnation:String,pub fence:i64,
 pub coordinator_certificate_sha256:Hash,pub coordinator_enrollment_revision:u64,
}
impl DdlExecutionOwner{
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
  if crate::state_model::execution_owner_scope(&self.execution_id)?!=crate::root_directory_model::EXECUTION_OWNER_SCOPE||self.fence<=0||self.coordinator_enrollment_revision==0{return Err(CodecError::Inconsistent)}
  for v in [&self.execution_id,&self.owner_id,&self.owner_incarnation]{string(p,v)?;}
  p.extend(self.fence.to_be_bytes());nonzero(&self.coordinator_certificate_sha256)?;p.extend(self.coordinator_certificate_sha256);p.extend(self.coordinator_enrollment_revision.to_be_bytes());Ok(())
 }
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let v=Self{execution_id:read_string(r)?,owner_id:read_string(r)?,owner_incarnation:read_string(r)?,fence:r.u64()? as i64,coordinator_certificate_sha256:hash(r)?,coordinator_enrollment_revision:r.u64()?};v.append(&mut Vec::new())?;Ok(v)
 }
 pub fn require_query(&self,query:&[u8])->Result<(),CodecError>{self.append(&mut Vec::new())?;if self.execution_id.as_bytes()!=query{return Err(CodecError::Inconsistent)}Ok(())}
}
pub struct CurrentDdlOwner<'a>{pub identity:&'a DdlExecutionOwner,pub anchor:&'a AnchorState,pub execution_route:&'a MetaScopeRoute}
impl CurrentDdlOwner<'_>{
 pub fn require(&self,expected:&DdlExecutionOwner,route:&MetaScopeRoute,clock:InstantValue)->Result<(),CodecError>{
  self.execution_route.validate()?;clock.validate()?;self.anchor.encode(1)?;
  let a=&self.anchor.anchor;
  if self.identity!=expected||self.execution_route.scope_id!=crate::root_directory_model::EXECUTION_OWNER_SCOPE||
   self.execution_route.cluster_incarnation!=route.cluster_incarnation||self.execution_route.group_id!=route.group_id||
   a.execution_id!=expected.execution_id||a.owner_id!=expected.owner_id||a.owner_incarnation!=expected.owner_incarnation||
   a.fencing_token!=expected.fence||clock<a.acquired_at||clock>=a.expires_at{return Err(CodecError::Inconsistent)}Ok(())
 }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RevokeSourceIntent{pub owner:DdlExecutionOwner,pub table:TableIdentity,pub actor_principal:String,pub target_role:String,pub subject_attestation_sha256:Hash}
impl RevokeSourceIntent{
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.owner.append(p)?;self.table.append(p)?;string(p,&self.actor_principal)?;string(p,&self.target_role)?;nonzero(&self.subject_attestation_sha256)?;p.extend(self.subject_attestation_sha256);Ok(())}
    pub fn statement_sha256(&self,query:&[u8])->Result<Hash,CodecError>{
        self.owner.require_query(query)?;opaque(query)?;let mut p=b"PANGROVA-META-ORIGINAL-REVOKE-INSERT-RESTRICT-V17\0".to_vec();
        framed(&mut p,query)?;self.table.append(&mut p)?;string(&mut p,&self.actor_principal)?;string(&mut p,&self.target_role)?;Ok(Sha256::digest(p).into())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{owner:DdlExecutionOwner::read(r)?,table:TableIdentity::read(r)?,actor_principal:read_string(r)?,target_role:read_string(r)?,subject_attestation_sha256:hash(r)?};v.append(&mut Vec::new())?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum SourceIntent{Accept(SourceAcceptIntent),RevokeInsertRestrict(RevokeSourceIntent),AttestSubject(SourceSubjectAttestation),SqlSession(SqlSessionIntent),FreezeQuery(FreezeQueryIntent),Catalog(CatalogMutationIntent),Prepare(crate::source_prepare_model::SourcePrepareIntent),Stage(crate::source_stage_state::SourceStageIntent),Task(crate::source_task_model::SourceTaskIntent),TaskFrame(crate::source_task_model::SourceTaskFrameIntent),Qualify(crate::source_qualification_model::InstallSourceQualification),QualifyCatalogConfig(crate::source_qualification_model::InstallCatalogConfigQualification),QualifyNativeProofPolicy(Box<crate::native_origin_policy::InstallNativeProofPolicy>),ManagedFormat(crate::managed_format_model::ManagedFormatIntent),ManagedIcebergCatalog(crate::managed_iceberg_catalog::ManagedIcebergCatalogIntent),FileSpace(Box<crate::source_file_model::FileSpaceIntent>),StorageProfile(Box<crate::source_file_model::StorageProfileIntent>)}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceAuthorityCommand{
    pub transport_actor:crate::source_transport_model::SourceTransportActor,
    pub route:MetaScopeRoute,pub operation_id:Vec<u8>,pub absolute_deadline:InstantValue,pub intent:SourceIntent,
    pub intent_sha256:Hash,pub observed_at:InstantValue,pub activation_version:u64,
    pub archive_evidence:Option<crate::receipt_archive_model::retention::ArchiveAdmissionEvidence>,
}
impl SourceIntent{
 pub fn discriminator(&self)->u16{match self{SourceIntent::Accept(_)=>22,SourceIntent::RevokeInsertRestrict(_)=>23,SourceIntent::AttestSubject(_)=>24,SourceIntent::SqlSession(_)=>25,SourceIntent::FreezeQuery(_)=>26,SourceIntent::Catalog(_)=>27,SourceIntent::Prepare(_)=>28,SourceIntent::Stage(_)=>29,SourceIntent::Task(_)|SourceIntent::TaskFrame(_)=>30,SourceIntent::Qualify(_)|SourceIntent::QualifyCatalogConfig(_)|SourceIntent::QualifyNativeProofPolicy(_)=>31,SourceIntent::ManagedFormat(_)=>37,SourceIntent::ManagedIcebergCatalog(_)=>crate::managed_iceberg_catalog::MANAGED_ICEBERG_INTENT_TAG,SourceIntent::FileSpace(_)=>crate::source_file_model::FILE_SPACE_INTENT_TAG,SourceIntent::StorageProfile(_)=>crate::source_file_model::STORAGE_PROFILE_INTENT_TAG}}
 fn append_body(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        match self{SourceIntent::Accept(i)=>{i.append(p)?;},SourceIntent::RevokeInsertRestrict(i)=>{i.append(p)?;},SourceIntent::AttestSubject(i)=>{i.append(p)?;},SourceIntent::SqlSession(i)=>{i.append(p)?;},SourceIntent::FreezeQuery(i)=>{i.append(p)?;},SourceIntent::Catalog(i)=>{i.append(p)?;},SourceIntent::Prepare(i)=>{i.append(p)?;},SourceIntent::Stage(i)=>{i.append(p)?;},SourceIntent::Task(i)=>{p.push(1);i.append(p)?;},SourceIntent::TaskFrame(i)=>{p.push(2);i.append(p)?;},SourceIntent::Qualify(i)=>{p.push(1);i.append(p)?;},SourceIntent::QualifyCatalogConfig(i)=>{p.push(2);i.append(p)?;},SourceIntent::QualifyNativeProofPolicy(i)=>{p.push(3);i.append(p)?;},SourceIntent::ManagedFormat(i)=>i.append(p)?,SourceIntent::ManagedIcebergCatalog(i)=>i.append(p)?,SourceIntent::FileSpace(i)=>{i.append(p)?;},SourceIntent::StorageProfile(i)=>{i.append(p)?;},}
  Ok(())
 }
 fn read_body(tag:u8,r:&mut Cursor<'_>)->Result<Self,CodecError>{
  let intent=match tag{22=>SourceIntent::Accept(SourceAcceptIntent::read(r)?),23=>SourceIntent::RevokeInsertRestrict(RevokeSourceIntent::read(r)?),24=>SourceIntent::AttestSubject(SourceSubjectAttestation::read(r)?),25=>SourceIntent::SqlSession(SqlSessionIntent::read(r)?),26=>SourceIntent::FreezeQuery(FreezeQueryIntent::read(r)?),27=>SourceIntent::Catalog(CatalogMutationIntent::read(r)?),28=>SourceIntent::Prepare(crate::source_prepare_model::SourcePrepareIntent::read(r)?),29=>SourceIntent::Stage(crate::source_stage_state::SourceStageIntent::read(r)?),30=>match r.u8()?{1=>SourceIntent::Task(crate::source_task_model::SourceTaskIntent::read(r)?),2=>SourceIntent::TaskFrame(crate::source_task_model::SourceTaskFrameIntent::read(r)?),_=>return Err(CodecError::Kind)},37=>SourceIntent::ManagedFormat(crate::managed_format_model::ManagedFormatIntent::read(r)?),41=>SourceIntent::FileSpace(Box::new(crate::source_file_model::FileSpaceIntent::read(r)?)),42=>SourceIntent::StorageProfile(Box::new(crate::source_file_model::StorageProfileIntent::read(r)?)),40=>SourceIntent::ManagedIcebergCatalog(crate::managed_iceberg_catalog::ManagedIcebergCatalogIntent::read(r)?),31=>match r.u8()?{1=>SourceIntent::Qualify(crate::source_qualification_model::InstallSourceQualification::read(r)?),2=>SourceIntent::QualifyCatalogConfig(crate::source_qualification_model::InstallCatalogConfigQualification::read(r)?),3=>SourceIntent::QualifyNativeProofPolicy(read_large_native_owner(r,|r|crate::native_origin_policy::InstallNativeProofPolicy::read(r))?),_=>return Err(CodecError::Kind)},_=>return Err(CodecError::Kind)};Ok(intent)
 }
 pub fn encode_body(&self)->Result<Vec<u8>,CodecError>{
  let mut p=Vec::new();self.append_body(&mut p)?;if p.len()>MAX_SOURCE_COMMAND_BYTES{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn decode_body(discriminator:u16,bytes:&[u8])->Result<Self,CodecError>{
  if bytes.len()>MAX_SOURCE_COMMAND_BYTES{return Err(CodecError::Bounds)}let mut r=Cursor::new(bytes);
  let v=Self::read_body(u8::try_from(discriminator).map_err(|_|CodecError::Kind)?,&mut r)?;r.finish()?;
  if v.encode_body()?!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
 }
 pub fn require_outcome(&self,outcome:&SourceOutcome)->Result<(),CodecError>{
  use crate::source_prepare_model::SourcePrepareAction;
  use crate::source_sql_session_model::SqlSessionMutation;
  let valid=match (self,outcome){
   (Self::Accept(_),SourceOutcome::Accepted{..})|(Self::RevokeInsertRestrict(_),SourceOutcome::RevokedInsert{..})|
   (Self::AttestSubject(_),SourceOutcome::SubjectAttested{..})|(Self::FreezeQuery(_),SourceOutcome::QueryFrozen{..})|
   (Self::Qualify(_),SourceOutcome::Qualified{..})|(Self::QualifyCatalogConfig(_),SourceOutcome::CatalogConfigQualified{..})=>true,
   (Self::SqlSession(i),SourceOutcome::SqlSession{session_id,revision,closed,..})=>match i.mutation{
    SqlSessionMutation::Open{..}=>!*closed&&*revision==0,
    SqlSessionMutation::Set{session_id:expected,expected_revision,..}=>*session_id==expected&&expected_revision.checked_add(1)==Some(*revision)&&!*closed,
    SqlSessionMutation::Close{session_id:expected}=>*session_id==expected&&*closed,
   },
   (Self::Catalog(i),SourceOutcome::CatalogConfigProgress{action,phase,..})=>i.action.number()==*action&&action==phase&&(1..=4).contains(action),
   (Self::Catalog(i),SourceOutcome::CatalogChanged{descriptor_sha256:Some(_),revision})=>matches!(&i.action,CatalogMutation::Save(d) if d.projection.revision==*revision),
   (Self::Prepare(i),SourceOutcome::SourceAllocated{..})=>matches!(i.action,SourcePrepareAction::Allocate),
   (Self::Prepare(i),SourceOutcome::SourcePrepared{..})=>matches!(i.action,SourcePrepareAction::Seal{..}),
   (Self::Stage(i),SourceOutcome::StageProgress{action,ordinal,..})=>*action==i.action.tag()&&*ordinal==i.action.ordinal(),
   (Self::Task(i),SourceOutcome::TaskProgress{action,..})=>*action==i.tag(),
   (Self::TaskFrame(i),SourceOutcome::TaskProgress{action,..})=>*action==i.tag(),
   (Self::QualifyNativeProofPolicy(i),SourceOutcome::NativeProofPolicyQualified{policy_sha256,exclusive_namespace_sha256,..})=>i.qualification.body.commitment()?==*policy_sha256&&i.qualification.body.exclusive_namespace_sha256==*exclusive_namespace_sha256,
   (Self::ManagedFormat(i),SourceOutcome::ManagedFormat{format,action,effect_state_sha256,..})=>*format==i.write.format&&*action==i.action_tag()&&effect_state_sha256.is_some()==matches!(&i.action,crate::managed_format_model::ManagedFormatAction::SlotEffect(_)),
   (Self::FileSpace(i),SourceOutcome::FileSpace{action,space,changed})=>crate::source_file_model::require_file_space_outcome(&i.action,*action,space.as_deref(),*changed).is_ok(),
   (Self::StorageProfile(i),SourceOutcome::StorageProfile{action,profile,changed})=>crate::source_file_model::require_storage_profile_outcome(&i.action,*action,profile.as_deref(),*changed).is_ok(),
   (Self::ManagedIcebergCatalog(i),SourceOutcome::ManagedIcebergCatalog(o))=>i.matches_outcome(o),
   _=>false,
  };
  if !valid{return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn transport_subject(&self)->(crate::root_directory_model::RootActorRole,Hash,Option<u64>){
  use crate::root_directory_model::RootActorRole as Role;
  use crate::source_stage_state::SourceStageAction as Stage;
  use crate::source_task_model::SourceTaskAction as Task;
  match self{
   Self::Accept(i)=>(Role::Coordinator,i.coordinator_certificate_sha256,Some(i.coordinator_enrollment_revision)),
   Self::RevokeInsertRestrict(i)=>(Role::Coordinator,i.owner.coordinator_certificate_sha256,Some(i.owner.coordinator_enrollment_revision)),
   Self::AttestSubject(i)=>(Role::AuthenticationIssuer,i.issuer_certificate_sha256,Some(i.issuer_enrollment_revision)),
   Self::SqlSession(i)=>(Role::AuthenticationIssuer,i.actor.issuer_certificate_sha256,Some(i.actor.enrollment_revision)),
   Self::FreezeQuery(i)=>(Role::AuthenticationIssuer,i.actor.issuer_certificate_sha256,Some(i.actor.enrollment_revision)),
   Self::Catalog(i)=>if let Some(a)=i.action.actor(){(Role::CatalogConfigProvider,a.certificate_sha256,Some(a.enrollment_revision))}else{(Role::Coordinator,i.owner.coordinator_certificate_sha256,Some(i.owner.coordinator_enrollment_revision))},
   Self::Prepare(i)=>(Role::Coordinator,i.coordinator_certificate_sha256,Some(i.coordinator_enrollment_revision)),
   Self::Stage(i)=>if i.action.is_frame()||matches!(i.action,Stage::Issue(_)|Stage::Start{..}|Stage::IssueObserver{..}){
    (Role::Coordinator,i.accepted_actor_certificate_sha256,Some(i.write.coordinator_enrollment_revision))
   }else{(Role::Worker,i.accepted_actor_certificate_sha256,None)},
   Self::Task(i)=>if matches!(i.action,Task::Finish{..}){(Role::Worker,i.accepted_actor_certificate_sha256,None)}else{(Role::Coordinator,i.accepted_actor_certificate_sha256,Some(i.plan.coordinator_enrollment_revision))},
   Self::TaskFrame(i)=>(Role::Coordinator,i.accepted_actor_certificate_sha256,Some(i.owner.coordinator_enrollment_revision)),
   Self::ManagedFormat(i)=>match &i.action{crate::managed_format_model::ManagedFormatAction::SlotEffect(e)=>(Role::Coordinator,e.provider().certificate_sha256,Some(e.provider().enrollment_revision)),_=>(Role::Coordinator,i.write.owner.coordinator_certificate_sha256,Some(i.write.owner.coordinator_enrollment_revision))},
   Self::Qualify(i)=>(Role::Administrator,i.administrator_certificate_sha256,Some(i.administrator_enrollment_revision)),
   Self::QualifyCatalogConfig(i)=>(Role::Administrator,i.administrator_certificate_sha256,Some(i.administrator_enrollment_revision)),
   Self::QualifyNativeProofPolicy(i)=>(Role::Administrator,i.administrator_certificate_sha256,Some(i.administrator_enrollment_revision)),
   Self::FileSpace(i)=>(Role::Coordinator,i.coordinator_certificate_sha256,Some(i.coordinator_enrollment_revision)),
   Self::StorageProfile(i)=>(Role::Coordinator,i.coordinator_certificate_sha256,Some(i.coordinator_enrollment_revision)),
   Self::ManagedIcebergCatalog(i)=>(Role::Coordinator,i.coordinator_certificate_sha256,None),
  }
 }
}
/// Bounded canonical original SourceAuthority intent carrier for cold
/// admission. It carries the complete original typed intent for outcome and
/// policy validation while binding the exact stable original digest.
pub const MAX_SOURCE_INTENT_PREIMAGE_BYTES:usize=MAX_SOURCE_COMMAND_BYTES+2*2+2*128+12+1;
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceIntentPreimage{pub scope_id:Vec<u8>,pub operation_id:Vec<u8>,pub absolute_deadline:InstantValue,pub intent:SourceIntent}
impl SourceIntentPreimage{
 pub fn encode(&self)->Result<Vec<u8>,CodecError>{
  if self.scope_id!=SECURITY_SOURCE_PUBLICATION_SCOPE{return Err(CodecError::Inconsistent)}
  opaque(&self.operation_id)?;self.absolute_deadline.validate()?;self.intent.encode_body()?;
  let mut p=Vec::new();framed(&mut p,&self.scope_id)?;framed(&mut p,&self.operation_id)?;self.absolute_deadline.append(&mut p);
  p.push(u8::try_from(self.intent.discriminator()).map_err(|_|CodecError::Kind)?);self.intent.append_body(&mut p)?;
  if p.len()>MAX_SOURCE_INTENT_PREIMAGE_BYTES{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn decode(bytes:&[u8])->Result<Self,CodecError>{
  if bytes.len()>MAX_SOURCE_INTENT_PREIMAGE_BYTES{return Err(CodecError::Bounds)}
  let mut r=Cursor::new(bytes);let scope_id=read_frame(&mut r,128)?;let operation_id=read_frame(&mut r,128)?;
  let absolute_deadline=InstantValue::read(&mut r)?;let tag=r.u8()?;let body_len=r.rest.len();let body=r.take(body_len)?;
  r.finish()?;let intent=SourceIntent::decode_body(u16::from(tag),body)?;
  let v=Self{scope_id,operation_id,absolute_deadline,intent};if v.encode()?!=bytes{return Err(CodecError::NonCanonical)}Ok(v)
 }
 pub fn digest(&self)->Result<Hash,CodecError>{SourceAuthorityCommand::intent_digest(&self.scope_id,&self.operation_id,self.absolute_deadline,&self.intent)}
}
impl SourceAuthorityCommand{
    pub fn discriminator(&self)->u16{self.intent.discriminator()}
    fn append_intent(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        opaque(&self.operation_id)?;self.absolute_deadline.validate()?;framed(p,&self.route.scope_id)?;framed(p,&self.operation_id)?;
        self.absolute_deadline.append(p);
        p.push(u8::try_from(self.discriminator()).map_err(|_|CodecError::Kind)?);self.intent.append_body(p)?;
        Ok(())
    }
    pub fn digest(&self)->Result<Hash,CodecError>{
        Self::intent_digest(&self.route.scope_id,&self.operation_id,self.absolute_deadline,&self.intent)
    }
    /// Exact stable digest of the original source intent preimage. The wire
    /// carrier encodes the complete original intent body; this digest uses the
    /// original SqlSession stable projection, never the wire carrier bytes.
    pub fn intent_digest(scope_id:&[u8],operation_id:&[u8],absolute_deadline:InstantValue,intent:&SourceIntent)->Result<Hash,CodecError>{
        opaque(operation_id)?;absolute_deadline.validate()?;
        let mut p=INTENT_DOMAIN.to_vec();
        framed(&mut p,scope_id)?;framed(&mut p,operation_id)?;absolute_deadline.append(&mut p);
        if let SourceIntent::SqlSession(i)=intent{
            p.push(25);i.append_stable(&mut p)?;
        }else{
            p.push(u8::try_from(intent.discriminator()).map_err(|_|CodecError::Kind)?);intent.append_body(&mut p)?;
        }
        Ok(Sha256::digest(p).into())
    }
    pub fn validate(&self)->Result<(),CodecError>{
        require_scope(&self.route)?;self.observed_at.validate()?;
        self.transport_actor.append(&mut Vec::new())?;let(role,cert,revision)=self.intent.transport_subject();
        if self.transport_actor.certificate_sha256!=cert||revision.is_some_and(|v|v!=self.transport_actor.enrollment_revision)||
          self.transport_actor.registry_route.scope_id!=crate::source_transport_model::registry_scope(&role)?||
          self.transport_actor.root_route.group_id!=self.route.group_id||self.transport_actor.root_route.cluster_incarnation!=self.route.cluster_incarnation{return Err(CodecError::Inconsistent)}

        if self.activation_version==0||self.observed_at.nano%1000!=0||self.observed_at>=self.absolute_deadline||self.digest()?!=self.intent_sha256{return Err(CodecError::Inconsistent);}Ok(())
    }
    pub fn encode_payload(&self,max:usize)->Result<Vec<u8>,CodecError>{
        self.validate()?;let mut p=Vec::new();self.route.append(&mut p)?;self.append_intent(&mut p)?;
        self.transport_actor.append(&mut p)?;p.extend(self.intent_sha256);self.observed_at.append(&mut p);
        crate::receipt_archive_model::retention::ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(),&mut p,max)?;
        if p.len()>max{return Err(CodecError::Bounds);}Ok(p)
    }
    pub fn decode_payload(bytes:&[u8],activation_version:u64,max:usize)->Result<Self,CodecError>{
        if bytes.len()>max{return Err(CodecError::Bounds);}let mut r=Cursor::new(bytes);
        let route=MetaScopeRoute::read(&mut r)?;let scope=read_frame(&mut r,128)?;if scope!=route.scope_id{return Err(CodecError::Inconsistent);}
        let operation_id=read_frame(&mut r,128)?;let absolute_deadline=InstantValue::read(&mut r)?;
        let tag=r.u8()?;let intent=SourceIntent::read_body(tag,&mut r)?;
        let transport_actor=crate::source_transport_model::SourceTransportActor::read(&mut r)?;let intent_sha256=hash(&mut r)?;let observed_at=InstantValue::read(&mut r)?;
        let archive_evidence=crate::receipt_archive_model::retention::ArchiveAdmissionEvidence::read_optional(&mut r,max)?;
        let v=Self{transport_actor,route,operation_id,absolute_deadline,intent,intent_sha256,observed_at,activation_version,archive_evidence};r.finish()?;
        if v.encode_payload(max)?!=bytes{return Err(CodecError::NonCanonical);}Ok(v)
    }
}

// OpenRaft's serde carrier retains the sole canonical payload codec, never
// an independently authoritative field layout. Activation version is checked
// by the canonical decoder just as in the shared outer command envelope.
impl Serialize for SourceAuthorityCommand{
 fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error>{
    let bytes=self.encode_payload(MAX_SOURCE_COMMAND_BYTES).map_err(serde::ser::Error::custom)?;
    (self.activation_version,bytes).serialize(s)
 }
}
impl<'de> Deserialize<'de> for SourceAuthorityCommand{
 fn deserialize<D:Deserializer<'de>>(d:D)->Result<Self,D::Error>{
    let (activation,bytes)=<(u64,Vec<u8>)>::deserialize(d)?;
    Self::decode_payload(&bytes,activation,MAX_SOURCE_COMMAND_BYTES).map_err(serde::de::Error::custom)
 }
}

/// One existing shared operation receipt variant; no second receipt key.
/// A historical success is never itself permission for a public retry.
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum SourceOutcome{Accepted{native_root_sha256:Hash,version:u64,head_revision:u64,manifest_sha256:Hash},RevokedInsert{removed_count:u32,authorization_revision:u64,recorded_at:InstantValue},SubjectAttested{attestation_sha256:Hash},SqlSession{session_id:[u8;16],revision:u64,expires_at:InstantValue,properties:SqlProperties,closed:bool},QueryFrozen{admission_sha256:Hash,admitted_at:InstantValue,expires_at:InstantValue},CatalogChanged{descriptor_sha256:Option<Hash>,revision:u64},SourceAllocated{allocation_sha256:Hash},SourcePrepared{allocation_sha256:Hash,stage_sha256:Hash,candidate_sha256:Hash},StageProgress{action:u8,phase:u8,ordinal:Option<u16>,state_sha256:Hash},TaskProgress{action:u8,state_sha256:Hash},Qualified{stable_scope_sha256:Hash,native_acceptance_sha256:Hash,frame_authority_sha256:Hash},CatalogConfigQualified{policy_sha256:Hash,acceptance_sha256:Hash},BootstrapPage{progress_sha256:Hash},BootstrapComplete{receipt_sha256:Hash},CatalogConfigProgress{action:u8,phase:u8,transfer_sha256:Hash},ManagedFormat{format:crate::managed_format_model::ManagedFormat,action:u8,journal_sha256:Hash,head_sha256:Hash,effect_state_sha256:Option<Hash>},NativeProofPolicyQualified{policy_sha256:Hash,exclusive_namespace_sha256:Hash,custody_root_sha256:Hash},ManagedIcebergCatalog(crate::managed_iceberg_catalog::ManagedIcebergCatalogOutcome),FileSpace{action:u8,space:Option<Box<crate::source_file_model::FileSpaceState>>,changed:bool},StorageProfile{action:u8,profile:Option<Box<crate::source_file_model::StorageProfileState>>,changed:bool}}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SourceAuthorityReceipt{
    pub operation_id:Vec<u8>,pub intent_sha256:Hash,pub applied_revision:u64,pub absolute_deadline:InstantValue,
    pub outcome:SourceOutcome,
}
impl SourceAuthorityReceipt{
 pub fn required_features(&self)->u64{if matches!(self.outcome,SourceOutcome::ManagedFormat{..}|SourceOutcome::NativeProofPolicyQualified{..}|SourceOutcome::ManagedIcebergCatalog(_)){crate::managed_format_model::MANAGED_SOURCE_FEATURES}else{FEATURE_SOURCE_PUBLICATION}}
    pub fn encode(&self,max:usize)->Result<Vec<u8>,CodecError>{
        opaque(&self.operation_id)?;nonzero(&self.intent_sha256)?;self.absolute_deadline.validate()?;
        if self.applied_revision==0{return Err(CodecError::Bounds);}let mut p=Vec::new();
        framed(&mut p,&self.operation_id)?;p.extend(self.intent_sha256);self.absolute_deadline.append(&mut p);
        match self.outcome{
            SourceOutcome::Accepted{native_root_sha256,version,head_revision,manifest_sha256}=>{
                if version==0||head_revision==0{return Err(CodecError::Bounds);}
                nonzero(&native_root_sha256)?;nonzero(&manifest_sha256)?;p.push(1);p.extend(native_root_sha256);p.extend(version.to_be_bytes());p.extend(head_revision.to_be_bytes());p.extend(manifest_sha256);
            }
            SourceOutcome::RevokedInsert{removed_count,authorization_revision,recorded_at}=>{if authorization_revision==0||authorization_revision>i64::MAX as u64{return Err(CodecError::Bounds);}recorded_at.validate()?;p.push(2);p.extend(removed_count.to_be_bytes());p.extend(authorization_revision.to_be_bytes());recorded_at.append(&mut p);}
            SourceOutcome::SubjectAttested{attestation_sha256}=>{nonzero(&attestation_sha256)?;p.push(3);p.extend(attestation_sha256);}
            SourceOutcome::SqlSession{session_id,revision,expires_at,ref properties,closed}=>{
                if session_id==[0;16]||revision>4096{return Err(CodecError::Bounds);}
                expires_at.validate()?;p.push(4);p.extend(session_id);p.extend(revision.to_be_bytes());expires_at.append(&mut p);properties.append(&mut p)?;p.push(u8::from(closed));
            }
            SourceOutcome::QueryFrozen{admission_sha256,admitted_at,expires_at}=>{nonzero(&admission_sha256)?;admitted_at.validate()?;expires_at.validate()?;
                if admitted_at>=expires_at{return Err(CodecError::Inconsistent)}p.push(5);p.extend(admission_sha256);admitted_at.append(&mut p);expires_at.append(&mut p);}
            SourceOutcome::CatalogChanged{descriptor_sha256,revision}=>{if revision==0{return Err(CodecError::Bounds);}p.push(6);optional_hash(&mut p,descriptor_sha256)?;p.extend(revision.to_be_bytes());}
            SourceOutcome::SourceAllocated{allocation_sha256}=>{nonzero(&allocation_sha256)?;p.push(7);p.extend(allocation_sha256);}
            SourceOutcome::SourcePrepared{allocation_sha256,stage_sha256,candidate_sha256}=>{p.push(8);for h in [&allocation_sha256,&stage_sha256,&candidate_sha256]{nonzero(h)?;p.extend(h);}}
            SourceOutcome::NativeProofPolicyQualified{policy_sha256,exclusive_namespace_sha256,custody_root_sha256}=>{for h in [&policy_sha256,&exclusive_namespace_sha256,&custody_root_sha256]{nonzero(h)?;}p.extend([16,0]);p.extend(policy_sha256);p.extend(exclusive_namespace_sha256);p.extend(custody_root_sha256);},
            SourceOutcome::ManagedFormat{format,action,journal_sha256,head_sha256,effect_state_sha256}=>{let slot=matches!(action,6|7);if !slot&&!(1..=3).contains(&action)||slot!=effect_state_sha256.is_some(){return Err(CodecError::Kind)}nonzero(&journal_sha256)?;nonzero(&head_sha256)?;p.extend([16,format.tag(),action]);p.extend(journal_sha256);p.extend(head_sha256);if let Some(h)=effect_state_sha256{nonzero(&h)?;p.extend(h);}},
            SourceOutcome::CatalogConfigProgress{action,phase,transfer_sha256}=>{if !(1..=4).contains(&action)||phase!=action{return Err(CodecError::Inconsistent)}nonzero(&transfer_sha256)?;p.extend([15,action,phase]);p.extend(transfer_sha256);},
            SourceOutcome::BootstrapPage{progress_sha256}=>{p.push(13);nonzero(&progress_sha256)?;p.extend(progress_sha256);},
            SourceOutcome::BootstrapComplete{receipt_sha256}=>{p.push(14);nonzero(&receipt_sha256)?;p.extend(receipt_sha256);},
            SourceOutcome::CatalogConfigQualified{policy_sha256,acceptance_sha256}=>{p.push(12);for h in [&policy_sha256,&acceptance_sha256]{nonzero(h)?;p.extend(h);}},
            SourceOutcome::Qualified{stable_scope_sha256,native_acceptance_sha256,frame_authority_sha256}=>{p.push(11);for h in [&stable_scope_sha256,&native_acceptance_sha256,&frame_authority_sha256]{nonzero(h)?;p.extend(h);}}
            SourceOutcome::TaskProgress{action,state_sha256}=>{if !(1..=8).contains(&action){return Err(CodecError::Bounds)}nonzero(&state_sha256)?;p.extend([10,action]);p.extend(state_sha256);}
            SourceOutcome::ManagedIcebergCatalog(ref outcome)=>{p.push(crate::managed_iceberg_catalog::MANAGED_ICEBERG_OUTCOME_TAG);outcome.append(&mut p)?;}
            SourceOutcome::StageProgress{action,phase,ordinal,state_sha256}=>{
                if !(1..=13).contains(&action)||!(1..=6).contains(&phase)||(3..=5).contains(&action)!=ordinal.is_some()
                  ||ordinal.is_some_and(|n|usize::from(n)>crate::source_stage_model::MAX_PREFIX){return Err(CodecError::Inconsistent)}
                p.extend([9,action,phase]);match ordinal{None=>p.push(0),Some(v)=>{p.push(1);p.extend(v.to_be_bytes());}}nonzero(&state_sha256)?;p.extend(state_sha256);
            }
            SourceOutcome::FileSpace{action,changed,ref space}=>{
                crate::source_file_model::validate_file_space_outcome(action,space,changed)?;
                p.push(crate::source_file_model::FILE_SPACE_OUTCOME_TAG);p.push(action);p.push(u8::from(changed));
                match space{None=>p.push(0),Some(v)=>{p.push(1);v.append(&mut p)?;}}
            }
            SourceOutcome::StorageProfile{action,changed,ref profile}=>{
                crate::source_file_model::validate_storage_profile_outcome(action,profile,changed)?;
                p.push(crate::source_file_model::STORAGE_PROFILE_OUTCOME_TAG);p.push(action);p.push(u8::from(changed));
                match profile{None=>p.push(0),Some(v)=>{p.push(1);v.append(&mut p)?;}}
            }
        }
        storage_model::encode(Kind::SourceAuthorityReceipt,self.applied_revision,self.required_features(),&p,max)
    }
    pub fn decode(bytes:&[u8],max:usize)->Result<Self,CodecError>{
        let(rev,feature,p)=storage_model::decode(Kind::SourceAuthorityReceipt,bytes,crate::managed_format_model::MANAGED_SOURCE_FEATURES,max)?;
        let mut r=Cursor::new(p);let operation_id=read_frame(&mut r,128)?;let intent_sha256=hash(&mut r)?;let absolute_deadline=InstantValue::read(&mut r)?;
        let outcome=match r.u8()?{1=>SourceOutcome::Accepted{native_root_sha256:hash(&mut r)?,version:r.u64()?,head_revision:r.u64()?,manifest_sha256:hash(&mut r)?},
            2=>SourceOutcome::RevokedInsert{removed_count:r.u32()?,authorization_revision:r.u64()?,recorded_at:InstantValue::read(&mut r)?},3=>SourceOutcome::SubjectAttested{attestation_sha256:hash(&mut r)?},
            4=>SourceOutcome::SqlSession{session_id:r.take(16)?.try_into().map_err(|_|CodecError::Truncated)?,revision:r.u64()?,expires_at:InstantValue::read(&mut r)?,properties:SqlProperties::read(&mut r)?,
                closed:match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::NonCanonical)}},
            5=>SourceOutcome::QueryFrozen{admission_sha256:hash(&mut r)?,admitted_at:InstantValue::read(&mut r)?,expires_at:InstantValue::read(&mut r)?},6=>SourceOutcome::CatalogChanged{descriptor_sha256:read_optional_hash(&mut r)?,revision:r.u64()?},7=>SourceOutcome::SourceAllocated{allocation_sha256:hash(&mut r)?},8=>SourceOutcome::SourcePrepared{allocation_sha256:hash(&mut r)?,stage_sha256:hash(&mut r)?,candidate_sha256:hash(&mut r)?},9=>SourceOutcome::StageProgress{action:r.u8()?,phase:r.u8()?,ordinal:match r.u8()?{0=>None,1=>Some(r.u16()?),_=>return Err(CodecError::NonCanonical)},state_sha256:hash(&mut r)?},10=>SourceOutcome::TaskProgress{action:r.u8()?,state_sha256:hash(&mut r)?},11=>SourceOutcome::Qualified{stable_scope_sha256:hash(&mut r)?,native_acceptance_sha256:hash(&mut r)?,frame_authority_sha256:hash(&mut r)?},12=>SourceOutcome::CatalogConfigQualified{policy_sha256:hash(&mut r)?,acceptance_sha256:hash(&mut r)?},13=>SourceOutcome::BootstrapPage{progress_sha256:hash(&mut r)?},14=>SourceOutcome::BootstrapComplete{receipt_sha256:hash(&mut r)?},16=>{let discriminator=r.u8()?;if discriminator==0{SourceOutcome::NativeProofPolicyQualified{policy_sha256:hash(&mut r)?,exclusive_namespace_sha256:hash(&mut r)?,custody_root_sha256:hash(&mut r)?}}else{let format=match discriminator{1=>crate::managed_format_model::ManagedFormat::Iceberg,2=>crate::managed_format_model::ManagedFormat::Paimon,_=>return Err(CodecError::Kind)};let action=r.u8()?;let journal_sha256=hash(&mut r)?;let head_sha256=hash(&mut r)?;let effect_state_sha256=if matches!(action,6|7){Some(hash(&mut r)?)}else{None};SourceOutcome::ManagedFormat{format,action,journal_sha256,head_sha256,effect_state_sha256}}},15=>SourceOutcome::CatalogConfigProgress{action:r.u8()?,phase:r.u8()?,transfer_sha256:hash(&mut r)?},17=>{let action=r.u8()?;let changed=match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::NonCanonical)};let space=match r.u8()?{0=>None,1=>Some(Box::new(crate::source_file_model::FileSpaceState::read(&mut r)?)),_=>return Err(CodecError::NonCanonical)};crate::source_file_model::validate_file_space_outcome(action,&space,changed)?;SourceOutcome::FileSpace{action,space,changed}},18=>{let action=r.u8()?;let changed=match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::NonCanonical)};let profile=match r.u8()?{0=>None,1=>Some(Box::new(crate::source_file_model::StorageProfileState::read(&mut r)?)),_=>return Err(CodecError::NonCanonical)};crate::source_file_model::validate_storage_profile_outcome(action,&profile,changed)?;SourceOutcome::StorageProfile{action,profile,changed}},19=>SourceOutcome::ManagedIcebergCatalog(crate::managed_iceberg_catalog::ManagedIcebergCatalogOutcome::read(&mut r)?),_=>return Err(CodecError::Kind)};
        let v=Self{operation_id,intent_sha256,applied_revision:rev,absolute_deadline,outcome};r.finish()?;if feature!=v.required_features(){return Err(CodecError::Feature)}if v.encode(max)?!=bytes{return Err(CodecError::NonCanonical);}Ok(v)
    }
}

impl Serialize for SourceAuthorityReceipt{
 fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error>{
    self.encode(MAX_CELL).map_err(serde::ser::Error::custom)?.serialize(s)
 }
}
impl<'de> Deserialize<'de> for SourceAuthorityReceipt{
 fn deserialize<D:Deserializer<'de>>(d:D)->Result<Self,D::Error>{
    let bytes=Vec::<u8>::deserialize(d)?;Self::decode(&bytes,MAX_CELL).map_err(serde::de::Error::custom)
 }
}

#[derive(Clone,Copy,Debug,Eq,PartialEq,Serialize,Deserialize)]
#[repr(u8)]
pub enum SourceAuthorityRejection{StaleRoute=1,PermissionDenied=2,Conflict=3,Capacity=4,Unsupported=5,ClockRegression=6}
impl SourceAuthorityRejection{
    pub fn read_tag(tag:u8)->Result<Self,CodecError>{match tag{1=>Ok(Self::StaleRoute),2=>Ok(Self::PermissionDenied),3=>Ok(Self::Conflict),4=>Ok(Self::Capacity),5=>Ok(Self::Unsupported),6=>Ok(Self::ClockRegression),_=>Err(CodecError::Kind)}}
}
pub struct CurrentSourceAccept<'a>{
    pub route:&'a MetaScopeRoute,pub effective_at:InstantValue,pub activation_version:u64,
    pub acl:CurrentAcl<'a>,pub anchor:&'a AnchorState,pub execution_route:&'a MetaScopeRoute,pub catalog:&'a CatalogDescriptor,pub head:&'a SourceHead,
    pub reservation:&'a OriginalPublicationReservation,pub journal:&'a OriginalWriteJournal,
    /// Exact selected already durable original journal receipt decoded by its
    /// real owner from the genuine Java INSERT scope, not ingress grant.
    pub exact_eager_insert_authorization_sha256:Hash,pub current_coordinator_certificate_sha256:Hash,pub current_coordinator_enrollment_revision:u64,
}
pub struct CurrentSourceRevoke<'a>{
    pub ddl_owner:CurrentDdlOwner<'a>,pub route:&'a MetaScopeRoute,pub effective_at:InstantValue,pub activation_version:u64,
    /// Actual authenticated foreground subject from verified actor context,
    /// group roles are explicitly unavailable in this first exact tranche.
    pub subject:&'a SourceSubjectAttestation,pub current_issuer:CurrentSubjectIssuer<'a>,pub acl:CurrentAcl<'a>,
    pub authorization_revision:u64,pub target_role:&'a RoleGrants,pub selected_children:&'a [GrantChildren],pub selected_parent_children:&'a [GrantChildren],
}
pub struct CurrentSqlMutation<'a>{
    pub issuer:CurrentSessionIssuer<'a>,pub activation_version:u64,pub head:Option<&'a SqlSessionHead>,
    pub selected_revision:Option<&'a SqlSessionRevision>,pub open_index:Option<&'a SqlOpenIndex>,pub tenant_roster:&'a SqlTenantRoster,
    pub accepted_assignment:Option<&'a crate::query_journal_acceptance::CurrentAcceptedSessionAssignment<'a>>,
}
pub struct CurrentQueryFreeze<'a>{
    pub issuer:CurrentSessionIssuer<'a>,pub activation_version:u64,pub head:&'a SqlSessionHead,
    pub selected_revision:&'a SqlSessionRevision,pub existing_admission:Option<&'a OriginalQueryAdmission>,
}
pub struct SqlMutationPlan{pub session_changes:Vec<SqlSessionCell>,pub receipt:SourceAuthorityReceipt}
pub struct SourceAcceptPlan{
    pub source_changes:Vec<SourceCell>,pub receipt:SourceAuthorityReceipt,
}
pub struct SourceRevokePlan{
    pub acl_changes:Vec<AclCell>,pub removed_grant_child_cells:Vec<u64>,pub receipt:SourceAuthorityReceipt,
}
fn exact_route_clock(cmd:&SourceAuthorityCommand,route:&MetaScopeRoute,clock:InstantValue,activation:u64)->Result<(),CodecError>{
    cmd.validate()?;clock.validate()?;
    if &cmd.route!=route||cmd.activation_version!=activation||clock<cmd.observed_at{return Err(CodecError::Inconsistent);}Ok(())
}
fn exact_current(cmd:&SourceAuthorityCommand,route:&MetaScopeRoute,clock:InstantValue,activation:u64)->Result<(),CodecError>{
    exact_route_clock(cmd,route,clock,activation)?;
    if clock>=cmd.absolute_deadline{return Err(CodecError::Inconsistent);}Ok(())
}
fn receipt_matches(cmd:&SourceAuthorityCommand,existing:&SourceAuthorityReceipt)->Result<(),CodecError>{
    if existing.operation_id!=cmd.operation_id||existing.intent_sha256!=cmd.intent_sha256||existing.absolute_deadline!=cmd.absolute_deadline{return Err(CodecError::Inconsistent);}cmd.intent.require_outcome(&existing.outcome)?;Ok(())
}
#[cfg(feature="bootstrap-signature")]
impl SourceAuthorityCommand{
    pub fn plan_qualification(&self,current:&crate::source_qualification_model::CurrentSourceQualification<'_>,
        clock:InstantValue,activation:u64,existing:Option<&SourceAuthorityReceipt>,revision:u64,
        provider:&rustls::crypto::CryptoProvider)->Result<(Option<SourceCell>,SourceAuthorityReceipt),CodecError>{
        exact_current(self,current.route,clock,activation)?;
        let SourceIntent::Qualify(i)=&self.intent else{return Err(CodecError::Kind)};
        current.require(i)?;
        let q=i.verify(current.policy,provider)?;
        let outcome=SourceOutcome::Qualified{stable_scope_sha256:q.stable_scope_sha256,native_acceptance_sha256:q.acceptance_sha256,
            frame_authority_sha256:q.frame_authority_sha256};
        if let Some(receipt)=existing{
            receipt_matches(self,receipt)?;
            if current.existing!=Some(i)||receipt.outcome!=outcome{return Err(CodecError::Inconsistent)}
            return Ok((None,receipt.clone()))
        }
        // A different operation may never overwrite an installed original
        // release while any exact task/frame/stage might still own it.
        if current.existing.is_some(){return Err(CodecError::Inconsistent)}
        let record=SourceCell::SourceQualification(i.clone());record.encode(revision)?;
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,
            applied_revision:revision,absolute_deadline:self.absolute_deadline,outcome};
        receipt.encode(MAX_CELL)?;Ok((Some(record),receipt))
    }
}
impl SourceAuthorityCommand{
    pub fn require_accept(&self,current:&CurrentSourceAccept<'_>)->Result<&SourceAcceptIntent,CodecError>{
        exact_current(self,current.route,current.effective_at,current.activation_version)?;
        let SourceIntent::Accept(i)=&self.intent else{return Err(CodecError::Kind)};
        // IMPORTANT: current permission first, including on exact historical
        // operation replay. Shared hot/archive receipt lookup may preserve
        // durable evidence but cannot itself grant public retry.
        current.acl.require_insert(&i.principal,&i.source.table)?;
        current.catalog.require_lance_source(&i.source.table,&i.source.deployment_incarnation,i.source.deployment_revision,&i.source.dataset_uri)?;
        current.execution_route.validate()?;
        if current.execution_route.scope_id!=i.execution_scope_id||current.execution_route.cluster_incarnation!=current.route.cluster_incarnation
            ||current.execution_route.group_id!=current.route.group_id{return Err(CodecError::Inconsistent);}
        let (a,h,r,j)=(&current.anchor.anchor,current.head,current.reservation,current.journal);
        h.append(&mut Vec::new())?;r.append(&mut Vec::new())?;j.append(&mut Vec::new())?;
        if current.current_coordinator_certificate_sha256!=i.coordinator_certificate_sha256||current.current_coordinator_enrollment_revision!=i.coordinator_enrollment_revision
            ||a.execution_id!=i.execution_id||a.owner_id!=i.owner_id||a.owner_incarnation!=i.owner_incarnation||a.fencing_token!=i.fence
            ||current.effective_at<a.acquired_at||current.effective_at>=a.expires_at||h.source!=i.source||r.source!=i.source||j.source!=i.source
            ||r.execution_id!=i.execution_id||j.execution_id!=i.execution_id||j.principal!=i.principal||j.owner_id!=i.owner_id||j.owner_incarnation!=i.owner_incarnation||j.fence!=i.fence
            ||r.fingerprint!=i.fingerprint||j.fingerprint!=i.fingerprint||j.authorization_receipt_sha256!=i.authorization_receipt_sha256
            ||current.exact_eager_insert_authorization_sha256!=i.authorization_receipt_sha256||j.elected_fragments_sha256!=i.elected_fragments_sha256
            ||r.seal_receipt_sha256!=i.seal_receipt_sha256||r.candidate.commitment(&r.source)?!=i.candidate_sha256
            ||r.base_head_revision!=i.expected_base_head_revision||r.base_version!=i.expected_base_version
            // Exact eager INSERT is the only admitted original mode here.
            // No independently retained FILE/media/pin release is invented.
            ||r.original_source_hold_sha256.is_some()||j.source_hold_sha256.is_some()||j.source_hold_released{return Err(CodecError::Inconsistent);}
        Ok(i)
    }
    pub fn plan_accept(&self,current:&CurrentSourceAccept<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64)->Result<SourceAcceptPlan,CodecError>{
        let i=self.require_accept(current)?;
        let (h,r,j)=(current.head,current.reservation,current.journal);
        if let Some(existing)=existing{
            receipt_matches(self,existing)?;
            if r.state!=WriteState::Accepted||j.state!=WriteState::Accepted||h.version<r.candidate.version
                ||!matches!(existing.outcome,SourceOutcome::Accepted{native_root_sha256,version,head_revision:_,manifest_sha256}
                    if native_root_sha256==i.candidate_sha256&&version==r.candidate.version&&manifest_sha256==r.candidate.manifest.content_sha256&&j.finalization.as_ref()==Some(&NativeWriteFinalization{published_version:version,manifest_sha256})){
                return Err(CodecError::Inconsistent);
            }
            return Ok(SourceAcceptPlan{source_changes:Vec::new(),receipt:existing.clone()});
        }
        if applied_revision==0||r.state!=WriteState::Pending||j.state!=WriteState::Pending||h.head_revision!=i.expected_base_head_revision||h.version!=i.expected_base_version
            ||h.schema_sha256!=r.candidate.schema_sha256||h.rows.checked_add(j.elected_rows)!=Some(r.candidate.rows)||h.version.checked_add(1)!=Some(r.candidate.version){return Err(CodecError::Inconsistent);}
        let mut next_head=h.clone();next_head.head_revision=h.head_revision.checked_add(1).ok_or(CodecError::Bounds)?;
        next_head.version=r.candidate.version;next_head.rows=r.candidate.rows;next_head.accepted=Some(r.candidate.clone());
        let mut next_reservation=r.clone();next_reservation.state=WriteState::Accepted;
        let mut next_journal=j.clone();next_journal.state=WriteState::Accepted;
        let manifest_sha256=r.candidate.manifest.content_sha256;
        next_journal.finalization=Some(NativeWriteFinalization{published_version:next_head.version,manifest_sha256});
        let plan=SourceAcceptPlan{source_changes:vec![SourceCell::Head(next_head.clone()),SourceCell::Reservation(next_reservation),SourceCell::Journal(next_journal)],
            receipt:SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
                outcome:SourceOutcome::Accepted{native_root_sha256:i.candidate_sha256,version:next_head.version,head_revision:next_head.head_revision,manifest_sha256}}};
        for cell in &plan.source_changes{cell.encode(applied_revision)?;}plan.receipt.encode(MAX_CELL)?;Ok(plan)
    }
    pub fn plan_prepare(&self,current:&crate::source_prepare_model::CurrentSourcePrepare<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
        ->Result<(Vec<SourceCell>,SourceAuthorityReceipt),CodecError>{
        use crate::source_prepare_model::{SourcePrepareAction,OriginalPublicationAllocation};
        exact_current(self,current.route,current.effective_at,activation)?;
        let SourceIntent::Prepare(i)=&self.intent else{return Err(CodecError::Kind)};
        i.require(current)?;if i.operation_id()?!=self.operation_id{return Err(CodecError::Inconsistent)}
        let allocation=OriginalPublicationAllocation::new(current.head,current.journal)?;
        let allocation_sha256=allocation.commitment()?;
        if let Some(previous)=existing{
            receipt_matches(self,previous)?;
            let expected=match &i.action{
                SourcePrepareAction::Allocate=>{
                    if current.allocation!=Some(&allocation)&&!current.sealed.is_some_and(|r|r.original_allocation_sha256==allocation_sha256){
                        return Err(CodecError::Inconsistent)
                    }
                    SourceOutcome::SourceAllocated{allocation_sha256}
                },
                SourcePrepareAction::Seal{selected_stage_sha256}=>{
                    let stage=current.selected_stage.ok_or(CodecError::Inconsistent)?;
                    let prepared=stage.prepare(&allocation)?;
                    if current.sealed!=Some(&prepared)||stage.commitment()!=Ok(*selected_stage_sha256){return Err(CodecError::Inconsistent)}
                    SourceOutcome::SourcePrepared{allocation_sha256,stage_sha256:*selected_stage_sha256,candidate_sha256:prepared.candidate.commitment(&prepared.source)?}
                },
            };
            if previous.outcome!=expected{return Err(CodecError::Inconsistent)}return Ok((Vec::new(),previous.clone()))
        }
        let next=i.plan(current)?;
        let outcome=match &next{
            SourceCell::Allocated(_)=>SourceOutcome::SourceAllocated{allocation_sha256},
            SourceCell::Reservation(r)=>SourceOutcome::SourcePrepared{allocation_sha256,stage_sha256:r.seal_receipt_sha256,candidate_sha256:r.candidate.commitment(&r.source)?},
            _=>return Err(CodecError::Inconsistent),
        };
        next.encode(applied_revision)?;
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,outcome};
        receipt.encode(MAX_CELL)?;Ok((vec![next],receipt))
    }
    #[cfg(feature="capability-ingress")]
    pub fn plan_stage(&self,current:&crate::source_stage_state::CurrentSourceStage<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
       ->Result<(crate::source_stage_state::SourceStagePlan,SourceAuthorityReceipt),CodecError>{
        use crate::source_stage_state::SourceStagePlan;
        exact_current(self,current.original.route,current.original.effective_at,activation)?;
        let SourceIntent::Stage(i)=&self.intent else{return Err(CodecError::Kind)};
        i.require_operation(&self.operation_id)?;i.require_current(current)?;
        if let Some(r)=existing{
            receipt_matches(self,r)?;
            let SourceOutcome::StageProgress{action,phase,ordinal,state_sha256:_}=r.outcome else{return Err(CodecError::Inconsistent)};
            // Same immutable receipt proves the original operation only. Even
            // identical Issue/START/Observer replay cannot initiate IO.
            if action!=i.action.tag()||ordinal!=i.action.ordinal()||current.stage.is_none_or(|s|s.phase()<phase){return Err(CodecError::Inconsistent)}
            return Ok((SourceStagePlan{cells:Vec::new(),delete_slots:Vec::new(),phase,entered_now:false},r.clone()))
        }
        let plan=i.plan_new(current)?;
        let mut proof=Sha256::new();proof.update(b"PANGROVA-META-ORIGINAL-STAGE-STATE-V17\0");
        for cell in &plan.cells{let key=cell.key(1)?;let value=cell.encode(applied_revision)?;
            proof.update((key.len()as u64).to_be_bytes());proof.update(key);proof.update((value.len()as u64).to_be_bytes());proof.update(value);}
        for ordinal in &plan.delete_slots{proof.update(ordinal.to_be_bytes());}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::StageProgress{action:i.action.tag(),phase:plan.phase,ordinal:i.action.ordinal(),state_sha256:proof.finalize().into()}};
        receipt.encode(MAX_CELL)?;Ok((plan,receipt))
    }
    /// Same source receipt ledger; frame START enters once, every exact
    /// replay returns the original receipt and never issues another PUT.
    #[cfg(feature="capability-ingress")]
    pub fn plan_frame(&self,current:&crate::source_stage_state::CurrentSourceFrame<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
       ->Result<(crate::source_stage_state::SourceStagePlan,SourceAuthorityReceipt),CodecError>{
        use crate::source_stage_state::SourceStagePlan;
        exact_current(self,current.original.route,current.original.effective_at,activation)?;
        let SourceIntent::Stage(i)=&self.intent else{return Err(CodecError::Kind)};
        i.require_frame_current(current)?;
        if let Some(r)=existing{
            receipt_matches(self,r)?;let SourceOutcome::StageProgress{action,phase,ordinal:None,..}=r.outcome else{return Err(CodecError::Inconsistent)};
            if action!=i.action.tag()||current.transfer.is_none_or(|t|t.phase_number()<phase){return Err(CodecError::Inconsistent)}
            return Ok((SourceStagePlan{cells:Vec::new(),delete_slots:Vec::new(),phase,entered_now:false},r.clone()))
        }
        let plan=i.plan_frame_new(current,&self.operation_id)?;
        let mut proof=Sha256::new();proof.update(b"PANGROVA-META-ORIGINAL-INPUT-FRAME-STATE-V17\0");
        for cell in &plan.cells{let k=cell.key(1)?;let v=cell.encode(applied_revision)?;proof.update((k.len()as u64).to_be_bytes());proof.update(k);proof.update((v.len()as u64).to_be_bytes());proof.update(v);}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::StageProgress{action:i.action.tag(),phase:plan.phase,ordinal:None,state_sha256:proof.finalize().into()}};
        receipt.encode(MAX_CELL)?;Ok((plan,receipt))
    }
    pub fn plan_task(&self,current:&crate::source_task_model::CurrentTaskCommand<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
       ->Result<(crate::source_task_model::TaskCommandPlan,SourceAuthorityReceipt),CodecError>{
        use crate::source_task_model::TaskCommandPlan;
        exact_current(self,current.current.route,current.current.current_at,activation)?;
        let SourceIntent::Task(i)=&self.intent else{return Err(CodecError::Kind)};i.require_current(current)?;
        if let Some(r)=existing{receipt_matches(self,r)?;if !matches!(r.outcome,SourceOutcome::TaskProgress{action,..} if action==i.tag()){return Err(CodecError::Inconsistent)}
            return Ok((TaskCommandPlan{cells:Vec::new(),entered_now:false},r.clone()))}
        let plan=i.plan_new(current)?;let mut proof=Sha256::new();proof.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-STATE-V17\0");
        for cell in &plan.cells{let k=cell.key(1)?;let v=cell.encode(applied_revision)?;proof.update((k.len()as u64).to_be_bytes());proof.update(k);proof.update((v.len()as u64).to_be_bytes());proof.update(v);}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::TaskProgress{action:i.tag(),state_sha256:proof.finalize().into()}};
        receipt.encode(MAX_CELL)?;Ok((plan,receipt))
    }
    pub fn plan_task_frame(&self,current:&crate::source_task_model::CurrentTaskFrame<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
       ->Result<(crate::source_task_model::TaskCommandPlan,SourceAuthorityReceipt),CodecError>{
        use crate::source_task_model::TaskCommandPlan;
        exact_current(self,current.current.route,current.current.current_at,activation)?;
        let SourceIntent::TaskFrame(i)=&self.intent else{return Err(CodecError::Kind)};i.require_current(current)?;
        if let Some(r)=existing{receipt_matches(self,r)?;if !matches!(r.outcome,SourceOutcome::TaskProgress{action,..} if action==i.tag()){return Err(CodecError::Inconsistent)}
            return Ok((TaskCommandPlan{cells:Vec::new(),entered_now:false},r.clone()))}
        let plan=i.plan_new(current,&self.operation_id)?;let mut proof=Sha256::new();proof.update(b"PANGROVA-META-ORIGINAL-TASK-FRAME-STATE-V17\0");
        for cell in &plan.cells{let k=cell.key(1)?;let v=cell.encode(applied_revision)?;proof.update((k.len()as u64).to_be_bytes());proof.update(k);proof.update((v.len()as u64).to_be_bytes());proof.update(v);}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::TaskProgress{action:i.tag(),state_sha256:proof.finalize().into()}};
        receipt.encode(MAX_CELL)?;Ok((plan,receipt))
    }
    /// Exact original source task selection registration. The typed service preflight
    /// verifies the raw canonical TaskRequest/seal/write binding against selected state;
    /// deterministic apply revalidates the same current source/worker/frame identities,
    /// rejects any conflicting existing plan/task/frame, and repeats an exact duplicate
    /// registration without mutating state.
    pub fn plan_task_registration(&self,current:&crate::source_task_model::CurrentTaskRegistration<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
       ->Result<(crate::source_task_model::TaskCommandPlan,SourceAuthorityReceipt),CodecError>{
        use crate::source_task_model::{SourceTaskAction,TaskCommandPlan};
        exact_current(self,current.current.route,current.current.current_at,activation)?;
        let SourceIntent::Task(i)=&self.intent else{return Err(CodecError::Kind)};
        if !matches!(i.action,SourceTaskAction::Register{..}){return Err(CodecError::Kind)}
        if let Some(r)=existing{receipt_matches(self,r)?;if !matches!(r.outcome,SourceOutcome::TaskProgress{action,..} if action==i.tag()){return Err(CodecError::Inconsistent)}
            i.require_registration_authority(current)?;
            return Ok((TaskCommandPlan{cells:Vec::new(),entered_now:false},r.clone()))}
        let plan=i.plan_registration(current,&self.operation_id,applied_revision)?;
        let mut proof=Sha256::new();proof.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-STATE-V17\0");
        for cell in &plan.cells{let k=cell.key(1)?;let v=cell.encode(applied_revision)?;proof.update((k.len()as u64).to_be_bytes());proof.update(k);proof.update((v.len()as u64).to_be_bytes());proof.update(v);}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::TaskProgress{action:i.tag(),state_sha256:proof.finalize().into()}};
        receipt.encode(MAX_CELL)?;Ok((plan,receipt))
    }
    pub fn plan_catalog(&self,current:&CurrentCatalogProof<'_>,existing:Option<&SourceAuthorityReceipt>,applied:crate::storage_model::PersistedLogId,activation:u64)
        ->Result<(Vec<CatalogCell>,bool,bool,SourceAuthorityReceipt),CodecError>{
        exact_current(self,current.route,current.observed_at,activation)?;
        let SourceIntent::Catalog(i)=&self.intent else{return Err(CodecError::Kind)};
        i.require_subject(current,current.route)?;
        if self.operation_id!=i.operation_id()?{return Err(CodecError::Inconsistent)}
        let draft=i.action.draft().ok_or(CodecError::Kind)?;
        if let Some(r)=existing{
         receipt_matches(self,r)?;
         let compatible=match (&i.action,&r.outcome){
          (CatalogMutation::Save(_),SourceOutcome::CatalogChanged{descriptor_sha256:Some(_),revision})=>*revision==draft.projection.revision,
          (_,SourceOutcome::CatalogConfigProgress{action,phase,..})=>*action==i.action.number()&&action==phase,
          _=>false,
         };
         if !compatible{return Err(CodecError::Inconsistent)}return Ok((Vec::new(),false,false,r.clone()))
        }
        let plan=i.plan(current,&self.route,&self.operation_id,applied)?;
        let applied_revision=applied.index;
        let outcome=if let Some(transfer_sha256)=plan.transfer_sha256{SourceOutcome::CatalogConfigProgress{action:i.action.number(),phase:plan.phase,transfer_sha256}}
         else{SourceOutcome::CatalogChanged{descriptor_sha256:plan.descriptor_sha256,revision:plan.revision}};
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,outcome};
        for cell in &plan.changes{cell.encode(applied_revision)?;}receipt.encode(MAX_CELL)?;Ok((plan.changes,plan.delete_transfer,plan.entered_now,receipt))
    }
    pub fn plan_sql_session(&self,current:&CurrentSqlMutation<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64)->Result<SqlMutationPlan,CodecError>{
        exact_route_clock(self,current.issuer.route,current.issuer.effective_at,current.activation_version)?;
        let SourceIntent::SqlSession(i)=&self.intent else{return Err(CodecError::Kind)};
        current.issuer.require(&self.route,&i.actor.owner,&i.actor.issuer_certificate_sha256,i.actor.enrollment_revision)?;
        if self.operation_id!=i.shared_operation_id()?{return Err(CodecError::Inconsistent);}
        if let Some(existing)=existing{
            receipt_matches(self,existing)?;
            let (Some(h),Some(r))=(current.head,current.selected_revision)else{return Err(CodecError::Inconsistent)};
            if h.owner!=i.actor.owner||current.issuer.effective_at>=h.replay_until()?||r.session_id!=h.session_id{return Err(CodecError::Inconsistent);}
            match &existing.outcome{
                SourceOutcome::SqlSession{session_id,revision,expires_at,properties,closed:_}
                    if *session_id==h.session_id&&*revision==r.revision&&*expires_at==h.expires_at&&properties==&r.properties=>{},
                _=>return Err(CodecError::Inconsistent),
            }
            match &i.mutation{
                SqlSessionMutation::Open{open_key_sha256,properties,lifetime_ms,..}=>{
                    let x=current.open_index.ok_or(CodecError::Inconsistent)?;
                    if x.owner!=i.actor.owner||x.key_sha256!=*open_key_sha256||x.session_id!=h.session_id||h.open_key_sha256!=*open_key_sha256||h.lifetime_ms!=*lifetime_ms||r.revision!=0||&r.properties!=properties{return Err(CodecError::Inconsistent);}
                }
                SqlSessionMutation::Set{session_id,expected_revision,assignment_operation_id,..}=>{
                    if *session_id!=h.session_id||expected_revision.checked_add(1)!=Some(r.revision)||r.assigned_operation.as_ref()!=Some(assignment_operation_id){return Err(CodecError::Inconsistent);}
                }
                SqlSessionMutation::Close{session_id}=>{if *session_id!=h.session_id||h.closed_at.is_none(){return Err(CodecError::Inconsistent);}}
            }
            return Ok(SqlMutationPlan{session_changes:Vec::new(),receipt:existing.clone()});
        }
        let now=current.issuer.effective_at;if now>=self.absolute_deadline{return Err(CodecError::Inconsistent);}let mut changes=Vec::new();
        let(h,r,closed)=match &i.mutation{
            SqlSessionMutation::Open{session_id,open_key_sha256,properties,lifetime_ms}=>{
                if current.open_index.is_some()||current.head.is_some()||current.selected_revision.is_some(){return Err(CodecError::Inconsistent);}
                let(h,r)=sessions::plan_open(&i.actor.owner,*session_id,*open_key_sha256,properties.clone(),*lifetime_ms,now)?;
                let roster=current.tenant_roster.admit(&h,now)?;
                changes.push(SqlSessionCell::OpenIndex(SqlOpenIndex{owner:i.actor.owner.clone(),key_sha256:*open_key_sha256,session_id:*session_id}));
                changes.push(SqlSessionCell::TenantRoster(roster));changes.push(SqlSessionCell::Revision(r.clone()));(h,r,false)
            }
            SqlSessionMutation::Set{session_id,expected_revision,assignment_operation_id,execution_owner,property}=>{
                current.accepted_assignment.ok_or(CodecError::Inconsistent)?.require(execution_owner,current.issuer.route,
                    *session_id,*expected_revision,assignment_operation_id,property,&i.actor.owner,now)?;
                let(h,r)=sessions::plan_set(current.head.ok_or(CodecError::Inconsistent)?,current.selected_revision.ok_or(CodecError::Inconsistent)?,
                    &i.actor.owner,*session_id,*expected_revision,assignment_operation_id,property.clone(),now)?;
                changes.push(SqlSessionCell::Revision(r.clone()));(h,r,false)
            }
            SqlSessionMutation::Close{session_id}=>{
                let head=current.head.ok_or(CodecError::Inconsistent)?;let r=current.selected_revision.ok_or(CodecError::Inconsistent)?;
                if r.session_id!=head.session_id||r.revision!=head.current_revision{return Err(CodecError::Inconsistent);}
                let roster=current.tenant_roster.close(head,now)?;let h=sessions::plan_close(head,&i.actor.owner,*session_id,now)?;
                changes.push(SqlSessionCell::TenantRoster(roster));(h,r.clone(),true)
            }
        };
        changes.push(SqlSessionCell::Head(h.clone()));
        for cell in &changes{cell.encode(applied_revision)?;}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,outcome:
            SourceOutcome::SqlSession{session_id:h.session_id,revision:r.revision,expires_at:h.expires_at,properties:r.properties,closed}};
        receipt.encode(MAX_CELL)?;Ok(SqlMutationPlan{session_changes:changes,receipt})
    }
    pub fn plan_freeze_query(&self,current:&CurrentQueryFreeze<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64)->Result<(Option<OriginalQueryAdmission>,SourceAuthorityReceipt),CodecError>{
        exact_route_clock(self,current.issuer.route,current.issuer.effective_at,current.activation_version)?;
        let SourceIntent::FreezeQuery(i)=&self.intent else{return Err(CodecError::Kind)};
        current.issuer.require(&self.route,&i.actor.owner,&i.actor.issuer_certificate_sha256,i.actor.enrollment_revision)?;
        if self.operation_id!=i.shared_operation_id()?{return Err(CodecError::Inconsistent);}
        match (current.existing_admission,existing){
            (Some(old),Some(receipt))=>{
                receipt_matches(self,receipt)?;
                old.require_intent(i)?;
                if receipt.outcome!=(SourceOutcome::QueryFrozen{admission_sha256:old.commitment()?,admitted_at:old.admitted_at,expires_at:old.expires_at}){return Err(CodecError::Inconsistent);}
                return Ok((None,receipt.clone()));
            }
            (None,None)=>{},
            _=>return Err(CodecError::Inconsistent),
        }
        if current.issuer.effective_at>=self.absolute_deadline{return Err(CodecError::Inconsistent);}
        let admission=sessions::plan_freeze(current.head,current.selected_revision,&i.actor.owner,i.session_id,i.expected_revision,&i.query_operation_id,
            i.raw_request_fingerprint,i.effective_properties.clone(),current.issuer.effective_at)?;
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::QueryFrozen{admission_sha256:admission.commitment()?,admitted_at:admission.admitted_at,expires_at:admission.expires_at}};
        admission.encode(applied_revision)?;receipt.encode(MAX_CELL)?;Ok((Some(admission),receipt))
    }
    pub fn plan_attest(&self,current:&CurrentSubjectIssuer<'_>,existing_attestation:Option<&SourceSubjectAttestation>,
        existing_receipt:Option<&SourceAuthorityReceipt>,applied_revision:u64,activation:u64)
        ->Result<(Option<SourceSubjectAttestation>,SourceAuthorityReceipt),CodecError>{
        exact_current(self,current.route,current.current_at,activation)?;
        let SourceIntent::AttestSubject(subject)=&self.intent else{return Err(CodecError::Kind)};
        current.require(current.route,subject)?;
        if self.operation_id!=subject.issuance_operation_id()?||self.absolute_deadline>subject.expires_at{return Err(CodecError::Inconsistent);}
        let commitment=subject.commitment()?;
        match (existing_attestation,existing_receipt){
            (Some(old),Some(receipt)) if old==subject=>{
                receipt_matches(self,receipt)?;
                if receipt.outcome!=(SourceOutcome::SubjectAttested{attestation_sha256:commitment}){return Err(CodecError::Inconsistent);}
                return Ok((None,receipt.clone()));
            }
            (None,None)=>{},
            _=>return Err(CodecError::Inconsistent),
        }
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::SubjectAttested{attestation_sha256:commitment}};
        subject.encode(applied_revision)?;receipt.encode(MAX_CELL)?;Ok((Some(subject.clone()),receipt))
    }
    pub fn plan_revoke(&self,current:&CurrentSourceRevoke<'_>,existing:Option<&SourceAuthorityReceipt>,applied_revision:u64)->Result<SourceRevokePlan,CodecError>{
        exact_current(self,current.route,current.effective_at,current.activation_version)?;
        let SourceIntent::RevokeInsertRestrict(i)=&self.intent else{return Err(CodecError::Kind)};
        i.owner.require_query(&self.operation_id)?;current.ddl_owner.require(&i.owner,current.route,current.effective_at)?;
        current.current_issuer.require(current.route,current.subject)?;
        if current.subject.principal!=i.actor_principal||current.subject.tenant!=i.table.tenant
            ||current.subject.query_operation_id!=self.operation_id||current.subject.statement_sha256!=i.statement_sha256(&self.operation_id)?
            ||current.subject.commitment()?!=i.subject_attestation_sha256||current.target_role.role!=i.target_role{return Err(CodecError::Inconsistent);}
        // Original mutation ledger exact actor/intent replay occurs before
        // support grants, unlike deferred source public acceptance.
        if let Some(existing)=existing{
            receipt_matches(self,existing)?;
            if !matches!(existing.outcome,SourceOutcome::RevokedInsert{..}){return Err(CodecError::Kind);}
            return Ok(SourceRevokePlan{acl_changes:Vec::new(),removed_grant_child_cells:Vec::new(),receipt:existing.clone()});
        }
        let RevokeAclPlan{role,removed_grants,parent_updates}=current.acl.plan_revoke_insert(&i.actor_principal,&i.table,current.target_role,current.selected_children,current.selected_parent_children)?;
        let mut acl_changes=vec![AclCell::RoleGrants(role)];acl_changes.extend(parent_updates.into_iter().map(AclCell::GrantChildren));
        AclCell::AuthorizationRevision(current.authorization_revision).encode(applied_revision)?;
        // V17 current authority revision is one monotonic logical revision
        // per successful effective mutation (not PostgreSQL statement-trigger
        // invocation count). No-op receipt keeps the original current value.
        let authorization_revision=if removed_grants.is_empty(){current.authorization_revision}else{current.authorization_revision.checked_add(1).ok_or(CodecError::Bounds)?};
        acl_changes.push(AclCell::AuthorizationRevision(authorization_revision));
        for v in &acl_changes{v.encode(applied_revision)?;}
        // An authorized no-op still has its own durable operation receipt.
        // Keep the original ACL row revisions too: no ACL facts changed.
        if removed_grants.is_empty(){acl_changes.clear();}
        let receipt=SourceAuthorityReceipt{operation_id:self.operation_id.clone(),intent_sha256:self.intent_sha256,applied_revision,absolute_deadline:self.absolute_deadline,
            outcome:SourceOutcome::RevokedInsert{removed_count:u32::try_from(removed_grants.len()).map_err(|_|CodecError::Bounds)?,authorization_revision,recorded_at:current.effective_at}};
        receipt.encode(MAX_CELL)?;Ok(SourceRevokePlan{acl_changes,removed_grant_child_cells:removed_grants,receipt})
    }
}

#[cfg(test)]
pub(crate) fn test_transport_actor(intent:&SourceIntent,target:&MetaScopeRoute)->crate::source_transport_model::SourceTransportActor{
 use crate::root_directory_model::{RootActorRole as Role,RootActorEnrollment,RootActorProcess,ROOT_DIRECTORY_SCOPE};
 use crate::storage_model::PersistedLogId;
 let(role,certificate_sha256,revision)=intent.transport_subject();let revision=revision.unwrap_or(1);
 let mut root=target.clone();root.scope_id=ROOT_DIRECTORY_SCOPE.to_vec();
 let mut registry=target.clone();registry.scope_id=crate::source_transport_model::registry_scope(&role).unwrap().to_vec();
 let mut scopes=match role{Role::Administrator=>vec![ROOT_DIRECTORY_SCOPE.to_vec()],Role::Worker=>vec![registry.scope_id.clone()],Role::Coordinator=>vec![registry.scope_id.clone(),target.scope_id.clone()],_=>vec![target.scope_id.clone()]};scopes.sort();scopes.dedup();
 let worker=role==Role::Worker;
 let actor=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:target.cluster_incarnation.clone(),certificate_sha256,role:role.clone(),logical_id:"test-actor".into(),
   process_incarnation:if worker{"10000000-0000-0000-0000-000000000001".into()}else{"test-process".into()},
   worker_admission_domain_id:worker.then(||"10000000-0000-0000-0000-000000000002".into()),root_authority_epoch:root.authority_epoch,
   registry_authority_epoch:registry.authority_epoch,active:true,allowed_scopes:scopes};
 let process=RootActorProcess::for_actor(&actor).unwrap();
 crate::source_transport_model::SourceTransportActor::from_selected(&role,root,registry,target,certificate_sha256,&actor.encode(revision).unwrap(),&process.encode(revision).unwrap(),
   PersistedLogId{term:1,node_id:1,index:revision.max(100)}).unwrap()
}
#[cfg(test)]
mod tests{
    use super::*;
    use crate::source_acl_model::{TenantAuthority,TenantMembership,DirectRoleAssignments,OriginalGrant};
    use crate::command_model::AnchorReceipt;
    fn at(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
    fn route()->MetaScopeRoute{MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),
        scope_id:SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:2}}
    fn execution_route()->MetaScopeRoute{let mut r=route();r.scope_id=crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec();r}
    fn ddl_owner(query:&str)->DdlExecutionOwner{DdlExecutionOwner{execution_id:query.into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),fence:3,coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1}}
    fn ddl_anchor(owner:&DdlExecutionOwner)->AnchorState{AnchorState{anchor:AnchorReceipt{execution_id:owner.execution_id.clone(),owner_id:owner.owner_id.clone(),owner_incarnation:owner.owner_incarnation.clone(),
      fencing_token:owner.fence,acquired_at:at(1),expires_at:at(200)},version:1,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None}}
    fn table()->TableIdentity{TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"raw".into(),table:"events".into()}}
    fn source()->SourceIdentity{SourceIdentity{table:table(),table_id:"source-one".into(),dataset_uri:"s3://bucket/events".into(),
        generation:1,deployment_incarnation:"catalog-inc".into(),deployment_revision:2,exact_storage_scope_sha256:[7;32]}}
    fn grant(id:u64,p:&str,parent:Option<u64>,by:&str)->OriginalGrant{
        OriginalGrant{id,privilege:p.into(),object_type:"TABLE".into(),catalog:Some("lake".into()),schema:Some("raw".into()),table:Some("events".into()),
            column:None,with_grant_option:p=="OWNER",cascade_revoke:false,granted_by:Some(by.into()),granted_at:at(1),parent_grant_id:parent}
    }
    struct OriginalSecurity{
        tenant:TenantAuthority,writer:TenantMembership,admin:TenantMembership,writer_roles:DirectRoleAssignments,
        admin_roles:DirectRoleAssignments,writer_grants:RoleGrants,admin_grants:RoleGrants,
        writer_children:GrantChildren,owner_children:GrantChildren,
    }
    impl OriginalSecurity{
        fn new()->Self{Self{tenant:TenantAuthority{tenant:"tenant".into(),active:true,allowed_catalogs:vec!["lake".into()],allowed_schemas:vec!["raw".into()]},
            writer:TenantMembership{tenant:"tenant".into(),principal:"writer".into(),role:"MEMBER".into()},
            admin:TenantMembership{tenant:"tenant".into(),principal:"grant-owner".into(),role:"MEMBER".into()},
            writer_roles:DirectRoleAssignments{principal:"writer".into(),roles:vec!["writer-role".into()]},
            admin_roles:DirectRoleAssignments{principal:"grant-owner".into(),roles:vec!["owner-role".into()]},
            writer_grants:RoleGrants{role:"writer-role".into(),grants:vec![grant(2,"INSERT",Some(1),"grant-owner")]},
            admin_grants:RoleGrants{role:"owner-role".into(),grants:vec![grant(1,"OWNER",None,"bootstrap")]},
            writer_children:GrantChildren{parent:2,children:vec![]},owner_children:GrantChildren{parent:1,children:vec![2]}}}
        fn writer_acl<'a>(&'a self,roles:&'a [&'a RoleGrants])->CurrentAcl<'a>{
            CurrentAcl{tenant:&self.tenant,membership:&self.writer,direct_roles:&self.writer_roles,role_grants:roles}
        }
        fn admin_acl<'a>(&'a self,roles:&'a [&'a RoleGrants])->CurrentAcl<'a>{
            CurrentAcl{tenant:&self.tenant,membership:&self.admin,direct_roles:&self.admin_roles,role_grants:roles}
        }
        fn revoke(&mut self,cmd:&SourceAuthorityCommand)->SourceAuthorityReceipt{
            let owner=[&self.admin_grants];let children=[self.writer_children.clone()];let parents=[self.owner_children.clone()];
            let s=subject();let enrolled=issuer_enrollment();let root_route=issuer_root_route();let ddl=ddl_owner("revoke");let anchor=ddl_anchor(&ddl);let execution=execution_route();let actual=CurrentSourceRevoke{ddl_owner:CurrentDdlOwner{identity:&ddl,anchor:&anchor,execution_route:&execution},route:&cmd.route,effective_at:at(10),activation_version:1,subject:&s,current_issuer:issuer(&cmd.route,&s,&enrolled,&root_route),
                authorization_revision:1,acl:self.admin_acl(&owner),target_role:&self.writer_grants,selected_children:&children,selected_parent_children:&parents};
            let result=cmd.plan_revoke(&actual,None,10).unwrap();
            assert_eq!(result.removed_grant_child_cells,vec![2]);
            for v in result.acl_changes{match v{AclCell::RoleGrants(r)=>self.writer_grants=r,AclCell::GrantChildren(c)=>self.owner_children=c,AclCell::AuthorizationRevision(n)=>assert_eq!(n,2),_=>panic!("wrong original ACL mutation")}}
            assert!(self.writer_grants.grants.is_empty());assert!(self.owner_children.children.is_empty());result.receipt
        }
    }
    fn command(intent:SourceIntent,operation:&[u8])->SourceAuthorityCommand{
        let route=route();let transport_actor=test_transport_actor(&intent,&route);
        let mut cmd=SourceAuthorityCommand{transport_actor,route,operation_id:operation.to_vec(),absolute_deadline:at(100),intent,intent_sha256:[0;32],observed_at:at(10),activation_version:1,archive_evidence:None};
        cmd.intent_sha256=cmd.digest().unwrap();cmd
    }
    struct OriginalSource{catalog:CatalogDescriptor,head:SourceHead,reservation:OriginalPublicationReservation,journal:OriginalWriteJournal,anchor:AnchorState,execution_route:MetaScopeRoute}
    impl OriginalSource{
        fn new()->Self{
            let source=source();let fp=[8;32];let path=format!("_pangrova/prepared/{}.manifest",hex(&fp));
            let candidate=NativeAcceptedRoot{membership_id:fp,manifest_relative_path:path.clone(),manifest:ImmutableObjectRef{provider:ObjectProvider::S3,
                scope_sha256:[7;32],object_key:format!("events/{path}"),version_id:"manifest-version-1".into(),size_bytes:128,content_sha256:[9;32]},
                extent_pack:ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[7;32],object_key:format!("events/_pangrova/blob-extents/{}/{}.bin",hex(&fp),hex(&[10;32])),version_id:"pack-version".into(),size_bytes:256,content_sha256:[10;32]},
                extent_root_sha256:[11;32],extent_member_count:4,extent_row_root_sha256:[41;32],extent_data_bytes:128,blob_field_id:1,
                pack_index_sha256:[42;32],pack_index_bytes:32,parent_pack_sha256:None,
                version:1,rows:2,schema_sha256:[12;32],semantic_schema_sha256:[43;32],native_metadata_sha256:[13;32]};
            Self{catalog:CatalogDescriptor{native_format_owner:None,name:"lake".into(),catalog_type:crate::source_catalog_model::CatalogType::Connector,provider:"lance".into(),state:crate::source_catalog_model::CatalogState::Active,
                deployment_use:crate::source_catalog_model::DeploymentUse::Serving,incarnation:"catalog-inc".into(),revision:2,allowed_tenants:vec!["tenant".into()],
                storage:Some(crate::source_catalog_model::CatalogStorageContract{provider:"lance".into(),revision:1,s3:crate::source_catalog_model::RoutePolicy::RequireStandardBinding,oss:crate::source_catalog_model::RoutePolicy::RequireStandardBinding,other:crate::source_catalog_model::RoutePolicy::RequireStandardBinding}),
                content:ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[20;32],object_key:"catalog/config".into(),version_id:"config-version".into(),size_bytes:32,content_sha256:[21;32]},configuration_fingerprint_sha256:[44;32],verified_descriptor_receipt:[22;32]},
                head:SourceHead{source:source.clone(),head_revision:1,version:0,rows:0,schema_sha256:[12;32],accepted:None},
                reservation:OriginalPublicationReservation{source:source.clone(),execution_id:"write".into(),fingerprint:fp,base_head_revision:1,base_version:0,candidate,
                    original_allocation_sha256:[23;32],seal_receipt_sha256:[14;32],elected_objects_sha256:[15;32],original_preparation_sha256:[16;32],original_source_hold_sha256:None,state:WriteState::Pending},
                journal:OriginalWriteJournal{source,execution_id:"write".into(),principal:"writer".into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),fence:3,
                    fingerprint:fp,authorization_receipt_sha256:[17;32],elected_fragments_sha256:[18;32],elected_cohort_sha256:[33;32],elected_rows:2,source_hold_sha256:None,source_hold_released:false,state:WriteState::Pending,finalization:None},
                execution_route:execution_route(),anchor:AnchorState{anchor:AnchorReceipt{execution_id:"write".into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),fencing_token:3,
                    acquired_at:at(1),expires_at:at(200)},version:1,recovery_drain_state:0,coordinator_work_token:None,coordinator_work_identity:None,coordinator_work_exited:false,quality_parent:None}}
        }
        fn intent(&self)->SourceAcceptIntent{
            SourceAcceptIntent{source:self.head.source.clone(),execution_scope_id:execution_route().scope_id,execution_id:"write".into(),principal:"writer".into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),fence:3,coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1,
                fingerprint:self.reservation.fingerprint,authorization_receipt_sha256:self.journal.authorization_receipt_sha256,elected_fragments_sha256:self.journal.elected_fragments_sha256,
                seal_receipt_sha256:self.reservation.seal_receipt_sha256,candidate_sha256:self.reservation.candidate.commitment(&self.head.source).unwrap(),
                expected_base_head_revision:self.reservation.base_head_revision,expected_base_version:self.reservation.base_version}
        }
        fn current<'a>(&'a self,cmd:&'a SourceAuthorityCommand,security:&'a OriginalSecurity,roles:&'a [&'a RoleGrants])->CurrentSourceAccept<'a>{
            CurrentSourceAccept{route:&cmd.route,effective_at:at(10),activation_version:1,acl:security.writer_acl(roles),anchor:&self.anchor,execution_route:&self.execution_route,catalog:&self.catalog,head:&self.head,reservation:&self.reservation,journal:&self.journal,
                exact_eager_insert_authorization_sha256:self.journal.authorization_receipt_sha256,current_coordinator_certificate_sha256:[25;32],current_coordinator_enrollment_revision:1}
        }
        fn commit(&mut self,plan:SourceAcceptPlan)->SourceAuthorityReceipt{
            for v in plan.source_changes{let bytes=v.encode(plan.receipt.applied_revision).unwrap();assert_eq!(SourceCell::decode(&bytes).unwrap().1,v);
                match v{SourceCell::Head(h)=>self.head=h,SourceCell::Reservation(r)=>self.reservation=r,SourceCell::Journal(j)=>self.journal=j,_=>panic!("unexpected accept change")}}
            plan.receipt
        }
    }
    fn subject()->SourceSubjectAttestation{
        let intent=RevokeSourceIntent{owner:ddl_owner("revoke"),table:table(),actor_principal:"grant-owner".into(),target_role:"writer-role".into(),subject_attestation_sha256:[0;32]};
        SourceSubjectAttestation{issuer_certificate_sha256:[19;32],issuer_enrollment_revision:1,query_operation_id:b"revoke".to_vec(),tenant:"tenant".into(),principal:"grant-owner".into(),
            session_id:[20;16],session_revision:0,original_query_admission_sha256:[21;32],authenticated_at:at(1),admitted_at:at(2),expires_at:at(100),statement_sha256:intent.statement_sha256(b"revoke").unwrap()}
    }
    fn issuer_enrollment()->crate::root_directory_model::RootActorEnrollment{
        crate::root_directory_model::RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:b"cluster".to_vec(),certificate_sha256:[19;32],
            role:crate::root_directory_model::RootActorRole::AuthenticationIssuer,logical_id:"issuer".into(),process_incarnation:"issuer-inc".into(),
            worker_admission_domain_id:None,root_authority_epoch:2,registry_authority_epoch:1,active:true,allowed_scopes:vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]}
    }
    fn issuer_root_route()->MetaScopeRoute{let mut r=route();r.scope_id=crate::root_directory_model::ROOT_DIRECTORY_SCOPE.to_vec();r}
    fn issuer<'a>(route:&'a MetaScopeRoute,s:&'a SourceSubjectAttestation,enrollment:&'a crate::root_directory_model::RootActorEnrollment,root:&'a MetaScopeRoute)->CurrentSubjectIssuer<'a>{
        CurrentSubjectIssuer{route,root_route:root,enrollment,enrollment_revision:s.issuer_enrollment_revision,current_at:at(10),
            original_admission:crate::source_subject_model::OriginalSqlAdmissionEvidence{query_operation_id:&s.query_operation_id,tenant:&s.tenant,principal:&s.principal,
                session_id:s.session_id,session_revision:s.session_revision,admitted_at:s.admitted_at,expires_at:s.expires_at,original_query_admission_sha256:s.original_query_admission_sha256}}
    }
    #[test]
    fn a_lance_dataset_is_a_concrete_physical_child_not_the_bucket() {
        let owner=OriginalSource::new().head.source;
        for provider in ["s3","oss"] {
            let mut valid=owner.clone();
            valid.dataset_uri=format!("{provider}://fixture-bucket/warehouse/table.lance");
            assert!(valid.stable_scope(&[7;32]).is_ok());
            assert_eq!(valid.source_object_key("data/one.lance").unwrap(),"warehouse/table.lance/data/one.lance");
            for invalid in ["fixture-bucket","fixture-bucket/","fixture-bucket//","fixture-bucket/a/../b","fixture-bucket/a//b"] {
                let mut broken=valid.clone();broken.dataset_uri=format!("{provider}://{invalid}");
                assert!(broken.source_object_key("data/one.lance").is_err(),"not a table root: {invalid}");
                assert!(broken.stable_scope(&[7;32]).is_err(),"cannot certify a nonexistent table root: {invalid}");
            }
        }
    }
    #[test]
    fn original_active_catalog_reserve_start_ack_verify_save_no_unknown_retry(){
      use crate::{source_catalog_model::{CatalogDraft,CatalogConfigActor,CatalogConfigTransfer,CatalogState},
       source_input_frame::FrameTransferPhase,immutable_root_ref::ImmutableObjectTarget};
      let mut sec=OriginalSecurity::new();let g=&mut sec.writer_grants.grants[0];
      g.privilege="CREATE_CATALOG".into();g.object_type="CATALOG".into();g.schema=None;g.table=None;
      let roles=[&sec.writer_grants];
      let policy=crate::source_scope_policy::tests::policy().catalog_config_provider;
      let mut projection=OriginalSource::new().catalog.projection();projection.revision=1;projection.state=CatalogState::Active;
      let name:Hash=Sha256::digest(projection.name.as_bytes()).into();let inc:Hash=Sha256::digest(projection.incarnation.as_bytes()).into();
      let target=ImmutableObjectTarget{provider:policy.provider,scope_sha256:policy.scope_sha256,
       object_key:format!("{}/{}/{}/1/{}.json",policy.key_prefix,hex(&name),hex(&inc),hex(&[21;32])),size_bytes:42,content_sha256:[21;32]};
      let draft=CatalogDraft{projection,target,configuration_fingerprint_sha256:[44;32]};policy.require_draft(&draft).unwrap();
      let owner=ddl_owner("create-catalog");let anchor=ddl_anchor(&owner);let execution=execution_route();
      let mut i=CatalogMutationIntent{query_operation_id:b"create-catalog".to_vec(),owner:owner.clone(),tenant:"tenant".into(),actor_principal:"writer".into(),
       subject_attestation_sha256:[1;32],expected_previous_sha256:None,action:CatalogMutation::Reserve(draft.clone())};
      let mut sub=subject();sub.query_operation_id=i.query_operation_id.clone();sub.principal="writer".into();sub.statement_sha256=i.statement_sha256(&sub.query_operation_id).unwrap();i.subject_attestation_sha256=sub.commitment().unwrap();
      let enrolled=issuer_enrollment();let root=issuer_root_route();let route=route();
      let actor=CatalogConfigActor{certificate_sha256:[25;32],enrollment_revision:3};
      let print_wire=|label:&str,i:&CatalogMutationIntent|{
       let v=SourceIntent::Catalog(i.clone());let body=v.encode_body().unwrap();let op=i.operation_id().unwrap();let cmd=command(v,&op);
       println!("CATALOG_DDL_{}_BODY={}\nCATALOG_DDL_{}_OPERATION={}\nCATALOG_DDL_{}_DIGEST={}",label,body.iter().map(|v|format!("{v:02x}")).collect::<String>(),label,op.iter().map(|v|format!("{v:02x}")).collect::<String>(),label,hex(&cmd.intent_sha256));
      };
      let plan=|i:&CatalogMutationIntent,transfer:Option<&CatalogConfigTransfer>,provider_actor:Option<&CatalogConfigActor>,old:Option<&SourceAuthorityReceipt>|{
       let revoked=matches!(i.action,CatalogMutation::Ack{..});
       let c=CurrentCatalogProof{route:&route,observed_at:at(10),ddl_owner:(!revoked).then_some(CurrentDdlOwner{identity:&owner,anchor:&anchor,execution_route:&execution}),acl:(!revoked).then(||sec.writer_acl(&roles)),subject:&sub,issuer:(!revoked).then(||issuer(&route,&sub,&enrolled,&root)),current:None,transfer,
        candidate_revision_absent:true,provider_policy:&policy,provider_acceptance_sha256:[26;32],provider_actor};
       let op=i.operation_id().unwrap();let cmd=command(SourceIntent::Catalog(i.clone()),&op);cmd.plan_catalog(&c,old,crate::storage_model::PersistedLogId{term:1,node_id:1,index:9+u64::from(i.action.number())},1)
      };
      let canonical=SourceIntent::Catalog(i.clone());let body=canonical.encode_body().unwrap();
      assert_eq!(SourceIntent::decode_body(27,&body).unwrap(),canonical);
      let mut trailing=body.clone();trailing.push(0);assert!(SourceIntent::decode_body(27,&trailing).is_err());
      assert!(SourceIntent::decode_body(23,&body).is_err());
      let op=i.operation_id().unwrap();let command=command(canonical.clone(),&op);
      let mut altered=command.clone();altered.transport_actor.enrollment_sha256[0]^=1;
      assert_eq!(altered.digest().unwrap(),command.intent_sha256);
      altered.transport_actor.certificate_sha256[0]^=1;assert!(altered.validate().is_err());
      let mut foreign=i.clone();foreign.owner.execution_id="another-query".into();assert!(SourceIntent::Catalog(foreign).encode_body().is_err());
      assert!(CurrentDdlOwner{identity:&owner,anchor:&anchor,execution_route:&execution}.require(&owner,&route,at(200)).is_err());
      println!("CATALOG_DDL_RESERVE_BODY={}\nCATALOG_DDL_RESERVE_OPERATION={}\nCATALOG_DDL_RESERVE_DIGEST={}\nCATALOG_DDL_STATEMENT={}\nCATALOG_DDL_SUBJECT={}",
        body.iter().map(|v|format!("{v:02x}")).collect::<String>(),op.iter().map(|v|format!("{v:02x}")).collect::<String>(),hex(&command.intent_sha256),hex(&sub.statement_sha256),hex(&i.subject_attestation_sha256));
      let (cells,delete,entered,_)=plan(&i,None,None,None).unwrap();assert!(!delete&&!entered);
      let CatalogCell::ConfigTransfer(reserved)=&cells[0] else{panic!()};
      let target_bytes=reserved.canonical_target_bytes().unwrap();let mut target_cursor=Cursor::new(&target_bytes);
      assert_eq!(crate::immutable_root_ref::ImmutableObjectTarget::read(&mut target_cursor,4*1024*1024).unwrap(),draft.target);
      target_cursor.finish().unwrap();assert_eq!(reserved.canonical_acknowledged_ref_bytes().unwrap(),None);
      use crate::source_catalog_model::CatalogConfigReadPurpose::*;
      let policy_sha=policy.commitment().unwrap();
      assert!(reserved.require_read_purpose(&i,policy_sha,[26;32],LiveOriginalDdl).is_ok());
      assert!(reserved.require_read_purpose(&i,policy_sha,[26;32],OriginalStartedCustody).is_err());
      i.action=CatalogMutation::Start{draft:draft.clone(),actor:actor.clone()};print_wire("START",&i);
      let (cells,_,entered,start_receipt)=plan(&i,Some(reserved),Some(&actor),None).unwrap();assert!(entered);
      let CatalogCell::ConfigTransfer(started)=&cells[0] else{panic!()};
      assert_eq!(started.reserved_at,reserved.reserved_at);
      assert!(reserved.reserved_at.index<started.cuts.start_cut().unwrap().index);
      let mut forged=started.clone();forged.reserved_at=started.cuts.start_cut().unwrap();assert!(CatalogCell::ConfigTransfer(forged).encode(11).is_err());
      let mut future_leader=started.clone();future_leader.reserved_at.term+=1;assert!(CatalogCell::ConfigTransfer(future_leader).encode(11).is_err());
      assert!(reserved.require_read_purpose(&i,policy_sha,[26;32],LiveOriginalDdl).is_ok());
      assert!(reserved.require_read_purpose(&i,policy_sha,[26;32],OriginalStartedCustody).is_err());
      assert!(started.require_read_purpose(&i,policy_sha,[26;32],OriginalStartedCustody).is_ok());
      assert!(started.require_read_purpose(&i,policy_sha,[26;32],LiveOriginalDdl).is_ok());
      assert!(started.require_read_purpose(&i,policy_sha,[27;32],OriginalStartedCustody).is_err());
      let mut foreign_read=i.clone();foreign_read.action=CatalogMutation::Start{draft:draft.clone(),actor:CatalogConfigActor{certificate_sha256:[99;32],enrollment_revision:3}};
      assert!(started.require_read_purpose(&foreign_read,policy_sha,[26;32],OriginalStartedCustody).is_err());
      let mut other= i.clone();other.owner.fence+=1;assert!(started.require_read_purpose(&other,policy_sha,[26;32],OriginalStartedCustody).is_err());
      let mut coordinator_read=i.clone();coordinator_read.action=CatalogMutation::Reserve(draft.clone());
      assert!(started.require_read_purpose(&foreign_read,policy_sha,[26;32],LiveOriginalDdl).is_err());
      assert!(started.require_read_purpose(&coordinator_read,policy_sha,[26;32],LiveOriginalDdl).is_ok());
      assert!(started.require_read_purpose(&coordinator_read,policy_sha,[26;32],OriginalStartedCustody).is_err());
      let FrameTransferPhase::Started{start_sha256:start}=started.phase else{panic!()};println!("CATALOG_DDL_ORIGINAL_START_SHA={}",hex(&start));
      assert!(plan(&i,Some(started),Some(&actor),None).is_err());
      let (cells,_,entered,old)=plan(&i,Some(started),Some(&actor),Some(&start_receipt)).unwrap();assert!(cells.is_empty()&&!entered&&old==start_receipt);
      i.action=CatalogMutation::Save(draft.clone());assert!(plan(&i,Some(started),None,None).is_err());
      let exact=ImmutableObjectRef{provider:draft.target.provider,scope_sha256:draft.target.scope_sha256,object_key:draft.target.object_key.clone(),version_id:"exact-provider-version".into(),size_bytes:draft.target.size_bytes,content_sha256:draft.target.content_sha256};
      let mut wrong=exact.clone();wrong.content_sha256=[77;32];i.action=CatalogMutation::Ack{draft:draft.clone(),actor:actor.clone(),start,revision:wrong};
      assert!(plan(&i,Some(started),Some(&actor),None).is_err());
      let foreign=CatalogConfigActor{certificate_sha256:[77;32],enrollment_revision:3};
      i.action=CatalogMutation::Ack{draft:draft.clone(),actor:foreign.clone(),start,revision:exact.clone()};
      assert!(plan(&i,Some(started),Some(&foreign),None).is_err());
      i.action=CatalogMutation::Ack{draft:draft.clone(),actor:actor.clone(),start:[78;32],revision:exact.clone()};
      assert!(plan(&i,Some(started),Some(&actor),None).is_err());
      i.action=CatalogMutation::Ack{draft:draft.clone(),actor:actor.clone(),start,revision:exact.clone()};print_wire("ACK",&i);
      let (cells,_,entered,_)=plan(&i,Some(started),Some(&actor),None).unwrap();assert!(!entered);
      let CatalogCell::ConfigTransfer(acked)=&cells[0] else{panic!()};
      let ref_bytes=acked.canonical_acknowledged_ref_bytes().unwrap().unwrap();let mut ref_cursor=Cursor::new(&ref_bytes);
      assert_eq!(ImmutableObjectRef::read(&mut ref_cursor,4*1024*1024).unwrap(),exact);ref_cursor.finish().unwrap();
      assert!(acked.require_read_purpose(&i,policy_sha,[26;32],OriginalStartedCustody).is_err()); // mutation ACK is not read intent
      let mut read=i.clone();read.action=CatalogMutation::Start{draft:draft.clone(),actor:actor.clone()};
      assert!(acked.require_read_purpose(&read,policy_sha,[26;32],OriginalStartedCustody).is_ok());
      assert!(acked.require_read_purpose(&foreign_read,policy_sha,[26;32],LiveOriginalDdl).is_ok());
      assert!(acked.require_read_purpose(&foreign_read,policy_sha,[26;32],OriginalStartedCustody).is_err());
      let mut wrong_version=exact.clone();wrong_version.version_id="different-provider-version".into();
      i.action=CatalogMutation::Verify{draft:draft.clone(),actor:actor.clone(),start,revision:wrong_version,observed_projection:draft.projection.clone(),observed_fingerprint:draft.configuration_fingerprint_sha256};
      assert!(plan(&i,Some(acked),Some(&actor),None).is_err());
      let mut moved=draft.projection.clone();moved.state=CatalogState::Suspended;
      i.action=CatalogMutation::Verify{draft:draft.clone(),actor:actor.clone(),start,revision:exact.clone(),observed_projection:moved,observed_fingerprint:draft.configuration_fingerprint_sha256};
      assert!(plan(&i,Some(acked),Some(&actor),None).is_err());
      i.action=CatalogMutation::Verify{draft:draft.clone(),actor:actor.clone(),start,revision:exact,observed_projection:draft.projection.clone(),observed_fingerprint:draft.configuration_fingerprint_sha256};print_wire("VERIFY",&i);
      let (cells,_,entered,_)=plan(&i,Some(acked),Some(&actor),None).unwrap();assert!(!entered);
      let CatalogCell::ConfigTransfer(verified)=&cells[0] else{panic!()};
      assert!(verified.require_read_purpose(&read,policy_sha,[26;32],OriginalStartedCustody).is_ok());
      assert!(verified.require_read_purpose(&foreign_read,policy_sha,[26;32],LiveOriginalDdl).is_ok());
      i.action=CatalogMutation::Save(draft.clone());print_wire("SAVE",&i);
      let (cells,delete,entered,saved)=plan(&i,Some(verified),None,None).unwrap();assert!(delete&&!entered);
      let CatalogCell::Current(published)=&cells[0] else{panic!()};assert_eq!(published, &verified.descriptor().unwrap());
      let (cells,delete,entered,replay)=plan(&i,None,None,Some(&saved)).unwrap();assert!(cells.is_empty()&&!delete&&!entered&&replay==saved);
    }
    #[cfg(feature="capability-ingress")]
    #[test]
    fn original_task_election_precedes_frame_reserve_and_exact_start_replay_cannot_reenter(){
        use crate::{source_task_model::{OriginalSourceTaskPlan,OriginalSourceTask,OriginalTaskTerminal,SourceTaskIntent,SourceTaskAction,CurrentTaskCommand,CurrentSourceTask,TaskFrameRole,SourceTaskFrameIntent,TaskFrameAction,CurrentTaskFrame,OriginalTaskFrame,OriginalTaskPartition},
            source_stage_model::{StageWorker,SignedSourceQualification,CurrentStageWorker,OriginalStageIssue,original_worker_transaction},
            source_stage_state::{CurrentSourceFrame,SourceStageIntent,SourceStageAction},
            source_input_frame::{FrameProviderPolicy,OriginalStageInputFrame,FrameTransferPhase},
            source_prepare_model::{SourcePrepareIntent,SourcePrepareAction,CurrentSourcePrepare,OriginalPublicationAllocation},
            worker_model::{WorkerIdentity,WorkerFence,WorkerMember,WorkerRegistration,WorkerLifecycle},
            root_directory_model::{RootActorEnrollment,RootActorRole},immutable_root_ref::ImmutableObjectTarget};
        let auth=OriginalSecurity::new();let roles=[&auth.writer_grants];let mut source=OriginalSource::new();
        let base=source.reservation.candidate.clone();source.head.version=1;source.head.rows=base.rows;source.head.head_revision=2;source.head.accepted=Some(base);
        let route=route();let mut root=route.clone();root.scope_id=crate::root_directory_model::ROOT_DIRECTORY_SCOPE.to_vec();
        let mut registry=route.clone();registry.scope_id=crate::worker_model::WORKER_REGISTRY_SCOPE.to_vec();
        let owner=sessions::SqlOwner{tenant:"tenant".into(),principal:"writer".into()};
        let admission=OriginalQueryAdmission{owner:owner.clone(),query_operation_id:b"write".to_vec(),session_id:[22;16],session_revision:0,
         admitted_at:at(2),expires_at:at(100),raw_request_fingerprint:[21;32],scoped_request_fingerprint:OriginalQueryAdmission::scoped_fingerprint(&owner,[22;16],0,[21;32]),effective_properties_sha256:[23;32]};
        let frame_ref=|content:Hash,role:u8,task:&str|ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[30;32],object_key:format!("private/original-frames/{}/{}/{}/{}.pb",
         hex(&Sha256::digest(b"write").into()),role,if task.is_empty(){"logical".into()}else{hex(&Sha256::digest(task.as_bytes()).into())},hex(&content)),version_id:"immutable-version".into(),size_bytes:32,content_sha256:content};
        let plan=OriginalSourceTaskPlan{authority:crate::source_task_model::OriginalTaskOwner{source:crate::source_task_model::OriginalTaskSource::Lance(source.head.source.clone()),execution_scope:execution_route().scope_id,execution:"write".into(),principal:"writer".into(),owner:"coord".into(),owner_incarnation:"inc".into(),fence:3,
         coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1,query_admission_sha256:admission.commitment().unwrap(),authorization_receipt_sha256:[17;32],base_head_revision:2,base_version:1,
         base_schema_sha256:[12;32]},logical_allocation_sha256:[31;32],original_write_binding:frame_ref([32;32],1,""),partitions:vec![(0,0)]};
        let identity=WorkerIdentity{worker_id:"worker".into(),admission_domain_id:"01234567-89ab-cdef-0123-456789abcdef".into(),incarnation_id:"12345678-89ab-cdef-0123-456789abcdef".into()};
        let fence=WorkerFence{identity:identity.clone(),generation:1,token:2};
        let worker=StageWorker{fence:fence.clone(),certificate_sha256:[3;32],enrollment_revision:3,registration_revision:5};
        let enrollment=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:b"cluster".to_vec(),certificate_sha256:[3;32],role:RootActorRole::Worker,logical_id:identity.worker_id.clone(),
         process_incarnation:identity.incarnation_id.clone(),worker_admission_domain_id:Some(identity.admission_domain_id.clone()),root_authority_epoch:2,registry_authority_epoch:2,active:true,allowed_scopes:vec![crate::worker_model::WORKER_REGISTRY_SCOPE.to_vec()]};
        let member=WorkerMember{qualified_worker_pool_id:None,registration:WorkerRegistration{identity,host:"host".into(),http_port:1,transport_port:2,protocol_version:2,rack_id:None,data_locality:vec![],
         result_port:3,capability_inventory:vec![1,2,3],copy_tls_port:4,shuffle:None,cdc_ingest_supported:false,stage:None},
         fence,lifecycle:WorkerLifecycle::Ready,registered_at:at(1),expires_at:at(100),revision:6,registration_revision:5};
        let release=SignedSourceQualification{stable_scope_sha256:plan.source.lance().unwrap().stable_scope(&plan.base_schema_sha256).unwrap(),acceptance_sha256:[18;32],
         inventory_sha256:Sha256::digest(&member.registration.capability_inventory).into(),retirement_enabled:true,
         frame_provider:FrameProviderPolicy{provider:ObjectProvider::S3,scope_sha256:[30;32],key_prefix:"private/original-frames".into(),purpose_mask:15},frame_authority_sha256:[19;32]};
        let w=||CurrentStageWorker{source_route:&route,root_route:&root,worker_registry_route:&registry,selected_enrollment:&enrollment,enrollment_revision:3,selected_worker:&member,
         selected_signed_source_release:&release,current_at:at(10)};
        let current=CurrentSourceTask{head:&source.head,route:&route,execution_route:&source.execution_route,acl:auth.writer_acl(&roles),catalog:&source.catalog,anchor:&source.anchor,admission:&admission,current_at:at(10),
         coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1};
        let task=OriginalSourceTask{execution:"write".into(),task_id:"task1".into(),stage:0,partition:0,plan_sha256:plan.commitment().unwrap(),worker:worker.clone(),
         admission_seal_sha256:[33;32],attempt_sha256:[34;32],issued_task_sha256:[35;32],physical_inventory_sha256:[36;32],exact_request:frame_ref([37;32],2,"task1"),deadline_epoch_ms:20000,terminal:None};
        // The new role2 selected status checks the exact originally committed canonical attempt,
        // not a separate caller-provided current epoch, owner or worker identity.
        {
          use crate::original_v2::pangrova::protocol::v2::{TaskAttemptId,ExecutionOwnerIdentity,WorkerExecutionIdentity};
          use prost::Message;
          let epoch=source.execution_route.authority_epoch;
          let mut attempt=TaskAttemptId{query_or_job_id:task.execution.clone(),task_id:task.task_id.clone(),stage_id:0,partition_id:0,plan_epoch:1,attempt_id:1,fencing_token:1,control_epoch:epoch,
            execution_owner:Some(ExecutionOwnerIdentity{owner_id:plan.owner.clone(),owner_incarnation:plan.owner_incarnation.clone(),fencing_token:plan.fence as u64}),
            worker_execution_identity:Some(WorkerExecutionIdentity{admission_domain_id:task.worker.fence.identity.admission_domain_id.clone(),incarnation_id:task.worker.fence.identity.incarnation_id.clone()})};
          let mut selected=task.clone();let raw=attempt.encode_to_vec();selected.attempt_sha256=Sha256::digest(&raw).into();
          let require=crate::source_task_model::require_selected_worker_attempt;
          assert!(require(&raw,&selected,&plan,epoch).is_ok());assert!(require(&raw,&selected,&plan,epoch+1).is_err());
          let mut malformed=raw.clone();malformed.extend([0x58,0x01]);selected.attempt_sha256=Sha256::digest(&malformed).into();assert!(require(&malformed,&selected,&plan,epoch).is_err());
          attempt.stage_id=1;let foreign_stage=attempt.encode_to_vec();selected.attempt_sha256=Sha256::digest(&foreign_stage).into();assert!(require(&foreign_stage,&selected,&plan,epoch).is_err());attempt.stage_id=0;
          attempt.partition_id=1;let foreign_partition=attempt.encode_to_vec();selected.attempt_sha256=Sha256::digest(&foreign_partition).into();assert!(require(&foreign_partition,&selected,&plan,epoch).is_err());attempt.partition_id=0;
          attempt.execution_owner.as_mut().unwrap().owner_id="foreign".into();let raw=attempt.encode_to_vec();selected.attempt_sha256=Sha256::digest(&raw).into();assert!(require(&raw,&selected,&plan,epoch).is_err());
        }
        let drive_frame=|role:TaskFrameRole,reference:&ImmutableObjectRef,selected_plan:Option<&OriginalSourceTaskPlan>,
                           selected_index:Option<&OriginalTaskPartition>,selected_task:Option<&OriginalSourceTask>|->(OriginalTaskFrame,Option<OriginalTaskPartition>){
          let fc=|action,op:&[u8]|command(SourceIntent::TaskFrame(SourceTaskFrameIntent{owner:plan.authority.clone(),role:role.clone(),accepted_actor_certificate_sha256:[25;32],action}),op);
          let facts=CurrentTaskFrame{current:&current,signed_source:&release,plan:selected_plan,partition:selected_index,task:selected_task,frame:None,journal:None};
          let target=ImmutableObjectTarget{provider:reference.provider,scope_sha256:reference.scope_sha256,object_key:reference.object_key.clone(),size_bytes:reference.size_bytes,content_sha256:reference.content_sha256};
          let reserved=fc(TaskFrameAction::Reserve{target},b"task-frame-reserve").plan_task_frame(&facts,None,7,1).unwrap().0.cells;
          let index=reserved.iter().find_map(|v|if let SourceCell::TaskPartition(i)=v{Some(i.clone())}else{None});
          let Some(SourceCell::TaskFrame(r))=reserved.last()else{panic!()};
          let facts=CurrentTaskFrame{partition:index.as_ref().or(selected_index),frame:Some(r),..facts};
          let started=fc(TaskFrameAction::Start,b"task-frame-start").plan_task_frame(&facts,None,8,1).unwrap();
          assert!(started.0.entered_now);let SourceCell::TaskFrame(start)=&started.0.cells[0]else{panic!()};
          let facts=CurrentTaskFrame{frame:Some(start),..facts};
          assert!(!fc(TaskFrameAction::Start,b"task-frame-start").plan_task_frame(&facts,Some(&started.1),9,1).unwrap().0.entered_now);
          assert!(fc(TaskFrameAction::Start,b"task-frame-other").plan_task_frame(&facts,None,9,1).is_err());
          let FrameTransferPhase::Started{start_sha256}=start.phase else{panic!()};
          let verified=fc(TaskFrameAction::Verify{start_sha256,revision:reference.clone()},b"task-frame-verify");
          assert!(verified.plan_task_frame(&facts,None,9,1).is_err());
          let ack=fc(TaskFrameAction::Ack{start_sha256,revision:reference.clone()},b"task-frame-ack").plan_task_frame(&facts,None,9,1).unwrap().0.cells;
          let SourceCell::TaskFrame(ack)=&ack[0]else{panic!()};
          let result=verified.plan_task_frame(&CurrentTaskFrame{frame:Some(ack),..facts},None,10,1).unwrap().0.cells;
          let SourceCell::TaskFrame(result)=&result[0]else{panic!()};(result.clone(),index)
        };
        let(logical_frame,_)=drive_frame(TaskFrameRole::Logical,&plan.original_write_binding,None,None,None);
        let blank=CurrentTaskCommand{current:&current,selected_plan:None,worker:None,task:None,partition:None,selected_frame:Some(&logical_frame),complete_roster:&[],journal:None};
        let tc=|action,actor,op:&[u8]|command(SourceIntent::Task(SourceTaskIntent{plan:plan.clone(),accepted_actor_certificate_sha256:actor,action}),op);
        let freeze=tc(SourceTaskAction::FreezePlan,[25;32],b"freeze");
        assert_eq!(freeze.plan_task(&blank,None,10,1).unwrap().0.cells,vec![SourceCell::TaskPlan(plan.clone())]);
        let issue=tc(SourceTaskAction::Issue{task:task.clone()},[25;32],b"issue");
        let(task_frame,reserved_index)=drive_frame(TaskFrameRole::Request{stage:0,partition:0,task:"task1".into()},&task.exact_request,Some(&plan),None,None);
        let reserved_index=reserved_index.unwrap();
        let issued=CurrentTaskCommand{selected_plan:Some(&plan),worker:Some(w()),partition:Some(&reserved_index),selected_frame:Some(&task_frame),..blank};
        let (issued_plan,receipt)=issue.plan_task(&issued,None,11,1).unwrap();assert!(issued_plan.entered_now);assert_eq!(issued_plan.cells.len(),2);
        let SourceCell::TaskPartition(index)=&issued_plan.cells[1]else{panic!()};
        let replay=CurrentTaskCommand{task:Some(&task),partition:Some(index),worker:Some(w()),..issued};
        assert!(!issue.plan_task(&replay,Some(&receipt),12,1).unwrap().0.entered_now);
        let elect=tc(SourceTaskAction::Elect{fingerprint:[8;32]},[25;32],b"elect");
        assert!(elect.plan_task(&replay,None,12,1).is_err());
        let terminal=OriginalTaskTerminal{report_sequence:1,report_sha256:[38;32],winner:frame_ref([39;32],3,"task1"),rows:2,bytes:32,objects:1};
        let finish=tc(SourceTaskAction::Finish{task_id:"task1".into(),terminal:terminal.clone()},[3;32],b"finish");
        let(winner_frame,_)=drive_frame(TaskFrameRole::Winner{stage:0,partition:0,task:"task1".into()},&terminal.winner,Some(&plan),Some(index),Some(&task));
        let replay=CurrentTaskCommand{selected_frame:Some(&winner_frame),worker:Some(w()),..replay};
        let finished=finish.plan_task(&replay,None,13,1).unwrap().0.cells;
        let SourceCell::Task(finished_task)=&finished[0]else{panic!()};
        let roster=[finished_task.clone()];
        let electoral=CurrentTaskCommand{complete_roster:&roster,task:Some(finished_task),partition:Some(index),worker:Some(w()),..replay};
        let elected=elect.plan_task(&electoral,None,14,1).unwrap().0.cells;
        let SourceCell::Journal(journal)=&elected[0]else{panic!()};
        assert_eq!(journal.elected_rows,2);assert_ne!(journal.elected_cohort_sha256,[37;32]);
        let a=OriginalPublicationAllocation::new(&source.head,journal).unwrap();
        let stage_issue=OriginalStageIssue{allocation_sha256:a.commitment().unwrap(),producer:worker,signed_release_sha256:release.acceptance_sha256,invocation_id:"native-stage".into(),
          request_sha256:[40;32],transaction_uuid:original_worker_transaction(&a,50,&member_to_stage(&enrollment,&member)).unwrap(),timestamp_nanos:50,stage_bytes:1024,metadata_bytes:64*1024};
        let write=SourcePrepareIntent{source:a.source.clone(),execution_scope_id:execution_route().scope_id,execution_id:a.execution_id.clone(),principal:plan.principal.clone(),owner_id:plan.owner.clone(),owner_incarnation:plan.owner_incarnation.clone(),fence:3,
         coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1,fingerprint:a.fingerprint,expected_base_head_revision:2,expected_base_version:1,exact_elected_journal_sha256:journal.commitment().unwrap(),action:SourcePrepareAction::Allocate};
        let prepare=CurrentSourcePrepare{route:&route,execution_route:&source.execution_route,effective_at:at(10),acl:auth.writer_acl(&roles),anchor:&source.anchor,catalog:&source.catalog,head:&source.head,journal,
         allocation:Some(&a),sealed:None,selected_stage:None,coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1};
        let target=ImmutableObjectTarget{provider:ObjectProvider::S3,scope_sha256:[30;32],object_key:format!("private/original-frames/{}/{}.pb",hex(&a.fingerprint),hex(&stage_issue.request_sha256)),size_bytes:32,content_sha256:stage_issue.request_sha256};
        let sc=|action,op:&[u8]|command(SourceIntent::Stage(SourceStageIntent{write:write.clone(),accepted_actor_certificate_sha256:[25;32],action}),op);
        let frame_blank=CurrentSourceFrame{original:&prepare,worker:w(),transfer:None,frame:None};
        let reserve=sc(SourceStageAction::FrameReserve{stage_issue:stage_issue.clone(),target:target.clone()},b"frame-r");
        let mut wrong=target.clone();wrong.object_key="other/private".into();
        assert!(sc(SourceStageAction::FrameReserve{stage_issue:stage_issue.clone(),target:wrong},b"wrong").plan_frame(&frame_blank,None,15,1).is_err());
        let reserve_cells=reserve.plan_frame(&frame_blank,None,15,1).unwrap().0.cells;
        let SourceCell::FrameTransfer(t)=&reserve_cells[0]else{panic!()};
        let start=sc(SourceStageAction::FrameStart,b"frame-start");let reserved=CurrentSourceFrame{transfer:Some(t),worker:w(),..frame_blank};
        let(start_state,start_receipt)=start.plan_frame(&reserved,None,16,1).unwrap();assert!(start_state.entered_now);
        let SourceCell::FrameTransfer(started)=&start_state.cells[0]else{panic!()};
        let started_fact=CurrentSourceFrame{transfer:Some(started),worker:w(),..reserved};
        assert!(!start.plan_frame(&started_fact,Some(&start_receipt),17,1).unwrap().0.entered_now);
        assert!(sc(SourceStageAction::FrameStart,b"other-start").plan_frame(&started_fact,None,17,1).is_err());
        let FrameTransferPhase::Started{start_sha256}=started.phase else{panic!()};
        let revision=ImmutableObjectRef{provider:target.provider,scope_sha256:target.scope_sha256,object_key:target.object_key.clone(),version_id:"v1".into(),size_bytes:target.size_bytes,content_sha256:target.content_sha256};
        let frame=OriginalStageInputFrame{fingerprint:a.fingerprint,allocation_sha256:a.commitment().unwrap(),cohort_sha256:a.elected_cohort_sha256,exact_frame:revision.clone(),producer:stage_issue.producer.clone(),
         transaction_uuid:stage_issue.transaction_uuid,timestamp_nanos:stage_issue.timestamp_nanos,stage_bytes:stage_issue.stage_bytes,metadata_bytes:stage_issue.metadata_bytes,rows:a.elected_rows};
        let verify=sc(SourceStageAction::FrameVerify{start_sha256,frame:frame.clone()},b"frame-verify");
        assert!(verify.plan_frame(&started_fact,None,17,1).is_err());
        let ack=sc(SourceStageAction::FrameAck{start_sha256,revision},b"frame-ack").plan_frame(&started_fact,None,17,1).unwrap().0.cells;
        let SourceCell::FrameTransfer(acknowledged)=&ack[0]else{panic!()};
        let acknowledged_fact=CurrentSourceFrame{transfer:Some(acknowledged),worker:w(),..started_fact};
        let verified=verify.plan_frame(&acknowledged_fact,None,18,1).unwrap().0.cells;
        assert_eq!(verified[0],SourceCell::StageInputFrame(frame));
        assert!(matches!(&verified[1],SourceCell::FrameTransfer(t) if t.phase_number()==4));
        for row in issued_plan.cells.iter().chain(verified.iter()){
          assert_eq!(SourceCell::decode(&row.encode(18).unwrap()).unwrap().1,*row);
        }
        fn member_to_stage(e:&RootActorEnrollment,m:&WorkerMember)->StageWorker{
          StageWorker{fence:m.fence.clone(),certificate_sha256:e.certificate_sha256,enrollment_revision:3,registration_revision:m.registration_revision}
        }
    }
    #[test]
    fn non_microsecond_accepted_source_clock_is_never_encoded(){
        let mut c=revoke_command();c.observed_at.nano=1;
        assert!(c.validate().is_err());
        assert!(c.encode_payload(MAX_SOURCE_COMMAND_BYTES).is_err());
    }
    #[test]
    fn original_reserve_precedes_selected_independent_stage_and_is_exactly_replayable(){
        use crate::source_prepare_model::{SourcePrepareIntent,SourcePrepareAction,CurrentSourcePrepare,OriginalQualifiedStageSeal};
        let auth=OriginalSecurity::new();let roles=[&auth.writer_grants];
        let mut original=OriginalSource::new();
        let mut base=original.reservation.candidate.clone();
        base.membership_id=[50;32];base.manifest_relative_path=format!("_pangrova/prepared/{}.manifest",hex(&base.membership_id));
        base.manifest.object_key=format!("events/{}",base.manifest_relative_path);
        base.extent_pack.object_key=format!("events/_pangrova/blob-extents/{}/{}.bin",hex(&base.membership_id),hex(&base.extent_pack.content_sha256));
        original.head.version=1;original.head.rows=base.rows;original.head.accepted=Some(base);
        original.head.head_revision=2;
        let mut candidate=original.reservation.candidate.clone();candidate.version=2;candidate.rows=4;
        candidate.parent_pack_sha256=Some(original.head.accepted.as_ref().unwrap().extent_pack.content_sha256);
        candidate.extent_member_count+=1;candidate.extent_data_bytes+=32;
        let route=route();
        let intent=SourcePrepareIntent{source:original.head.source.clone(),execution_scope_id:execution_route().scope_id,execution_id:"write".into(),
            principal:"writer".into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),fence:3,
            coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1,fingerprint:original.journal.fingerprint,
            expected_base_head_revision:2,expected_base_version:1,exact_elected_journal_sha256:original.journal.commitment().unwrap(),action:SourcePrepareAction::Allocate};
        let cmd=command(SourceIntent::Prepare(intent.clone()),&intent.operation_id().unwrap());
        assert_eq!(SourceAuthorityCommand::decode_payload(&cmd.encode_payload(MAX_SOURCE_COMMAND_BYTES).unwrap(),1,MAX_SOURCE_COMMAND_BYTES).unwrap(),cmd);
        let current=CurrentSourcePrepare{route:&route,execution_route:&original.execution_route,effective_at:at(10),acl:auth.writer_acl(&roles),
            anchor:&original.anchor,catalog:&original.catalog,head:&original.head,journal:&original.journal,
            allocation:None,sealed:None,selected_stage:None,coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1};
        let (allocated,receipt)=cmd.plan_prepare(&current,None,10,1).unwrap();
        let SourceCell::Allocated(allocation)=&allocated[0] else{panic!("allocation required")};
        assert_eq!(SourceCell::decode(&allocated[0].encode(10).unwrap()).unwrap().1,allocated[0]);
        let retained=CurrentSourcePrepare{allocation:Some(allocation),..current};
        assert!(cmd.plan_prepare(&retained,Some(&receipt),11,1).unwrap().0.is_empty());
        let stage=OriginalQualifiedStageSeal{allocation_sha256:allocation.commitment().unwrap(),source:allocation.source.clone(),
            execution_id:allocation.execution_id.clone(),fingerprint:allocation.fingerprint,candidate,elected_objects_sha256:[31;32],
            original_preparation_sha256:[32;32],original_stage_request_sha256:[33;32],original_verified_retirement_sha256:[34;32],
            original_candidate_observation_sha256:[35;32],delta_rows:2,delta_data_objects:1,delta_data_bytes:32,producer_worker_id:"worker-a".into(),observer_worker_id:"worker-b".into()};
        let seal_intent=SourcePrepareIntent{action:SourcePrepareAction::Seal{selected_stage_sha256:stage.commitment().unwrap()},..intent};
        let seal_cmd=command(SourceIntent::Prepare(seal_intent.clone()),&seal_intent.operation_id().unwrap());
        assert!(seal_cmd.plan_prepare(&retained,None,12,1).is_err()); // no selected receipt, no seal
        let mut wrong=stage.clone();wrong.observer_worker_id=wrong.producer_worker_id.clone();assert!(wrong.commitment().is_err());
        let observed=CurrentSourcePrepare{selected_stage:Some(&stage),..retained};
        let (prepared,seal_receipt)=seal_cmd.plan_prepare(&observed,None,12,1).unwrap();
        let SourceCell::Reservation(sealed)=&prepared[0] else{panic!("sealed reservation required")};
        assert_eq!(sealed.original_allocation_sha256,allocation.commitment().unwrap());
        assert_eq!(allocated[0].key(1).unwrap(),prepared[0].key(1).unwrap());
        let committed=CurrentSourcePrepare{allocation:None,sealed:Some(sealed),..observed};
        assert!(seal_cmd.plan_prepare(&committed,Some(&seal_receipt),13,1).unwrap().0.is_empty());
        let denied=OriginalSecurity{writer_grants:RoleGrants{role:"writer-role".into(),grants:Vec::new()},..OriginalSecurity::new()};let denied_roles=[&denied.writer_grants];
        let revoked=CurrentSourcePrepare{acl:denied.writer_acl(&denied_roles),..committed};
        assert!(seal_cmd.plan_prepare(&revoked,Some(&seal_receipt),13,1).is_err());
    }
    #[cfg(feature="capability-ingress")]
    #[test]
    fn original_task_registration_plan_is_exact_idempotent_and_rejects_conflicts(){
        use crate::{source_task_model::{OriginalSourceTaskPlan,OriginalSourceTask,SourceTaskAction,SourceTaskIntent,CurrentSourceTask,CurrentTaskRegistration,TaskFrameRole},
            source_stage_model::{StageWorker,SignedSourceQualification,CurrentStageWorker},
            source_input_frame::FrameProviderPolicy,
            worker_model::{WorkerIdentity,WorkerFence,WorkerMember,WorkerRegistration,WorkerLifecycle},
            root_directory_model::{RootActorEnrollment,RootActorRole},immutable_root_ref::ObjectProvider};
        let auth=OriginalSecurity::new();let roles=[&auth.writer_grants];let mut source=OriginalSource::new();
        let base=source.reservation.candidate.clone();source.head.version=1;source.head.rows=base.rows;source.head.head_revision=2;source.head.accepted=Some(base);
        let route=route();let mut root=route.clone();root.scope_id=crate::root_directory_model::ROOT_DIRECTORY_SCOPE.to_vec();
        let mut registry=route.clone();registry.scope_id=crate::worker_model::WORKER_REGISTRY_SCOPE.to_vec();
        let owner=sessions::SqlOwner{tenant:"tenant".into(),principal:"writer".into()};
        let admission=OriginalQueryAdmission{owner:owner.clone(),query_operation_id:b"write".to_vec(),session_id:[22;16],session_revision:0,
         admitted_at:at(2),expires_at:at(100),raw_request_fingerprint:[21;32],scoped_request_fingerprint:OriginalQueryAdmission::scoped_fingerprint(&owner,[22;16],0,[21;32]),effective_properties_sha256:[23;32]};
        let frame_ref=|content:Hash,role:u8,task:&str|ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[30;32],object_key:format!("private/original-frames/{}/{}/{}/{}.pb",
         hex(&Sha256::digest(b"write").into()),role,if task.is_empty(){"logical".into()}else{hex(&Sha256::digest(task.as_bytes()).into())},hex(&content)),version_id:"immutable-version".into(),size_bytes:32,content_sha256:content};
        let plan=OriginalSourceTaskPlan{authority:crate::source_task_model::OriginalTaskOwner{source:crate::source_task_model::OriginalTaskSource::Lance(source.head.source.clone()),execution_scope:execution_route().scope_id,execution:"write".into(),principal:"writer".into(),owner:"coord".into(),owner_incarnation:"inc".into(),fence:3,
         coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1,query_admission_sha256:admission.commitment().unwrap(),authorization_receipt_sha256:[17;32],base_head_revision:2,base_version:1,
         base_schema_sha256:[12;32]},logical_allocation_sha256:[31;32],original_write_binding:frame_ref([32;32],1,""),partitions:vec![(0,0)]};
        let identity=WorkerIdentity{worker_id:"worker".into(),admission_domain_id:"01234567-89ab-cdef-0123-456789abcdef".into(),incarnation_id:"12345678-89ab-cdef-0123-456789abcdef".into()};
        let fence=WorkerFence{identity:identity.clone(),generation:1,token:2};
        let worker=StageWorker{fence:fence.clone(),certificate_sha256:[3;32],enrollment_revision:3,registration_revision:5};
        let enrollment=RootActorEnrollment{qualified_worker_pool_id:None,cluster_incarnation:b"cluster".to_vec(),certificate_sha256:[3;32],role:RootActorRole::Worker,logical_id:identity.worker_id.clone(),
         process_incarnation:identity.incarnation_id.clone(),worker_admission_domain_id:Some(identity.admission_domain_id.clone()),root_authority_epoch:2,registry_authority_epoch:2,active:true,allowed_scopes:vec![crate::worker_model::WORKER_REGISTRY_SCOPE.to_vec()]};
        let member=WorkerMember{qualified_worker_pool_id:None,registration:WorkerRegistration{identity,host:"host".into(),http_port:1,transport_port:2,protocol_version:2,rack_id:None,data_locality:vec![],
         result_port:3,capability_inventory:vec![1,2,3],copy_tls_port:4,shuffle:None,cdc_ingest_supported:false,stage:None},
         fence,lifecycle:WorkerLifecycle::Ready,registered_at:at(1),expires_at:at(100),revision:6,registration_revision:5};
        let release=SignedSourceQualification{stable_scope_sha256:plan.source.lance().unwrap().stable_scope(&plan.base_schema_sha256).unwrap(),acceptance_sha256:[18;32],
         inventory_sha256:Sha256::digest(&member.registration.capability_inventory).into(),retirement_enabled:true,
         frame_provider:FrameProviderPolicy{provider:ObjectProvider::S3,scope_sha256:[30;32],key_prefix:"private/original-frames".into(),purpose_mask:15},frame_authority_sha256:[19;32]};
        let w=||CurrentStageWorker{source_route:&route,root_route:&root,worker_registry_route:&registry,selected_enrollment:&enrollment,enrollment_revision:3,selected_worker:&member,
         selected_signed_source_release:&release,current_at:at(10)};
        let current=CurrentSourceTask{head:&source.head,route:&route,execution_route:&source.execution_route,acl:auth.writer_acl(&roles),catalog:&source.catalog,anchor:&source.anchor,admission:&admission,current_at:at(10),
         coordinator_certificate_sha256:[25;32],coordinator_enrollment_revision:1};
        let task=OriginalSourceTask{execution:"write".into(),task_id:"task1".into(),stage:0,partition:0,plan_sha256:plan.commitment().unwrap(),worker:worker.clone(),
         admission_seal_sha256:[33;32],attempt_sha256:[34;32],issued_task_sha256:[35;32],physical_inventory_sha256:[36;32],exact_request:frame_ref([37;32],2,"task1"),deadline_epoch_ms:20000,terminal:None};
        let facts=||CurrentTaskRegistration{current:&current,worker:w(),signed_source:&release,selected_plan:None,selected_task:None,selected_partition:None,logical_frame:None,request_frame:None,journal:None};
        let tc=|action,actor,op:&[u8]|command(SourceIntent::Task(SourceTaskIntent{plan:plan.clone(),accepted_actor_certificate_sha256:actor,action}),op);
        let register=tc(SourceTaskAction::Register{task:Box::new(task.clone())},[25;32],b"register");
        assert_eq!(SourceAuthorityCommand::decode_payload(&register.encode_payload(MAX_SOURCE_COMMAND_BYTES).unwrap(),1,MAX_SOURCE_COMMAND_BYTES).unwrap(),register);
        let (plan_cells,receipt)=register.plan_task_registration(&facts(),None,10,1).unwrap();
        assert!(!plan_cells.entered_now);assert_eq!(plan_cells.cells.len(),5);
        assert!(matches!(receipt.outcome,SourceOutcome::TaskProgress{action:5,..}));
        for cell in &plan_cells.cells{assert_eq!(SourceCell::decode(&cell.encode(10).unwrap()).unwrap().1,*cell);}
        let selected_plan=plan_cells.cells.iter().find_map(|c|if let SourceCell::TaskPlan(v)=c{Some(v)}else{None}).unwrap();
        let selected_task=plan_cells.cells.iter().find_map(|c|if let SourceCell::Task(v)=c{Some(v)}else{None}).unwrap();
        let selected_partition=plan_cells.cells.iter().find_map(|c|if let SourceCell::TaskPartition(v)=c{Some(v)}else{None}).unwrap();
        let mut selected_logical=None;let mut selected_request=None;
        for cell in &plan_cells.cells{if let SourceCell::TaskFrame(frame)=cell{match frame.role{TaskFrameRole::Logical=>selected_logical=Some(frame),_=>selected_request=Some(frame)}}}
        let selected_logical=selected_logical.unwrap();let selected_request=selected_request.unwrap();
        let selected=CurrentTaskRegistration{selected_plan:Some(selected_plan),selected_task:Some(selected_task),selected_partition:Some(selected_partition),
         logical_frame:Some(selected_logical),request_frame:Some(selected_request),..facts()};
        let (replay,replay_receipt)=register.plan_task_registration(&selected,Some(&receipt),11,1).unwrap();
        assert!(replay.cells.is_empty());assert!(!replay.entered_now);assert_eq!(replay_receipt,receipt);
        // Exact duplicate registration without the prior operation receipt still mutates nothing.
        let (duplicate,duplicate_receipt)=register.plan_task_registration(&selected,None,12,1).unwrap();
        assert!(duplicate.cells.is_empty());assert!(matches!(duplicate_receipt.outcome,SourceOutcome::TaskProgress{action:5,..}));
        // A conflicting existing plan, task or missing frame is rejected deterministically.
        let mut wrong_plan=plan.clone();wrong_plan.partitions=vec![(0,0),(0,1)];
        let wrong_plan_facts=CurrentTaskRegistration{selected_plan:Some(&wrong_plan),..facts()};
        assert!(register.plan_task_registration(&wrong_plan_facts,None,13,1).is_err());
        let mut wrong_task=task.clone();wrong_task.attempt_sha256=[99;32];
        let wrong_task_facts=CurrentTaskRegistration{selected_plan:Some(selected_plan),selected_task:Some(&wrong_task),selected_partition:Some(selected_partition),
         logical_frame:Some(selected_logical),request_frame:Some(selected_request),..facts()};
        assert!(register.plan_task_registration(&wrong_task_facts,None,13,1).is_err());
        let missing_logical=CurrentTaskRegistration{selected_plan:Some(selected_plan),selected_task:None,selected_partition:None,logical_frame:None,request_frame:None,..facts()};
        assert!(register.plan_task_registration(&missing_logical,None,13,1).is_err());
        let mut request=crate::source_task_model::OriginalTaskSelectionRequest{operation_id:vec![1;32],execution_id:"write".into(),task_id:"task1".into(),worker_id:"worker".into(),
         raw_request:vec![1],raw_seal:vec![2],raw_write_binding:vec![3],write_binding_frame:plan.original_write_binding.clone(),request_frame:task.exact_request.clone(),
         authorization_receipt_sha256:[17;32],partitions:vec![(0,0)]};
        assert!(request.validate_selector().is_ok());
        request.partitions=vec![(0,1),(0,0)];assert!(request.validate_selector().is_err());
        request.partitions=vec![(0,0)];request.authorization_receipt_sha256=[0;32];assert!(request.validate_selector().is_err());
        request.authorization_receipt_sha256=[17;32];request.operation_id=vec![1;31];assert!(request.validate_selector().is_err());
    }
    fn revoke_command()->SourceAuthorityCommand{command(SourceIntent::RevokeInsertRestrict(RevokeSourceIntent{owner:ddl_owner("revoke"),table:table(),actor_principal:"grant-owner".into(),target_role:"writer-role".into(),
        subject_attestation_sha256:subject().commitment().unwrap()}),b"revoke")}
    #[test]
    fn actual_original_session_open_replay_set_close_freeze_and_subject_issuer(){
        use sessions::{SessionActor,SqlOwner,SqlProperty,SqlSessionIntent,SqlSessionMutation,FreezeQueryIntent};
        let owner=SqlOwner{tenant:"tenant".into(),principal:"grant-owner".into()};
        let enrolled=issuer_enrollment();let root=issuer_root_route();let route=route();
        let actor=SessionActor{owner:owner.clone(),issuer_certificate_sha256:enrolled.certificate_sha256,enrollment_revision:1};
        let mut roster=SqlTenantRoster::empty(&owner.tenant).unwrap();
        let original=SqlSessionIntent{actor:actor.clone(),mutation:SqlSessionMutation::Open{session_id:[1;16],open_key_sha256:[2;32],properties:SqlProperties(vec![SqlProperty::Catalog("lake".into())]),lifetime_ms:1000}};
        let emit=|label:&str,c:&SourceAuthorityCommand|{println!("ISSUER_{}_BODY={}\nISSUER_{}_OP={}\nISSUER_{}_DIGEST={}",label,c.intent.encode_body().unwrap().iter().map(|v|format!("{v:02x}")).collect::<String>(),label,c.operation_id.iter().map(|v|format!("{v:02x}")).collect::<String>(),label,hex(&c.intent_sha256));};
        let op=original.shared_operation_id().unwrap();let open=command(SourceIntent::SqlSession(original.clone()),&op);
        emit("OPEN",&open);
        let verified=||CurrentSessionIssuer{root:&root,route:&route,enrollment:&enrolled,enrollment_revision:1,certificate_sha256:enrolled.certificate_sha256,authenticated_owner:&owner,effective_at:at(10)};
        let current=CurrentSqlMutation{issuer:verified(),activation_version:1,head:None,selected_revision:None,open_index:None,tenant_roster:&roster,accepted_assignment:None};
        let opened=open.plan_sql_session(&current,None,1).unwrap();
        let mut head=None;let mut zero=None;let mut index=None;
        for cell in opened.session_changes{let bytes=cell.encode(1).unwrap();assert_eq!(SqlSessionCell::decode(&bytes).unwrap().1,cell);
            match cell{SqlSessionCell::Head(h)=>head=Some(h),SqlSessionCell::Revision(r)=>zero=Some(r),SqlSessionCell::OpenIndex(x)=>index=Some(x),SqlSessionCell::TenantRoster(x)=>roster=x}}
        let mut head=head.unwrap();let zero=zero.unwrap();let index=index.unwrap();
        assert_eq!(head.expires_at,at(11));
        let mut different=original.clone();if let SqlSessionMutation::Open{session_id,..}=&mut different.mutation{*session_id=[9;16];}
        let retry=command(SourceIntent::SqlSession(different),&op);assert_eq!(retry.intent_sha256,open.intent_sha256);
        let current=CurrentSqlMutation{issuer:verified(),activation_version:1,head:Some(&head),selected_revision:Some(&zero),open_index:Some(&index),tenant_roster:&roster,accepted_assignment:None};
        assert_eq!(retry.plan_sql_session(&current,Some(&opened.receipt),2).unwrap().receipt,opened.receipt);
        let freeze=FreezeQueryIntent{actor:actor.clone(),query_operation_id:b"revoke".to_vec(),session_id:head.session_id,expected_revision:0,raw_request_fingerprint:[8;32],
            effective_properties:SqlProperties(vec![SqlProperty::Catalog("lake".into())])};
        let freeze_cmd=command(SourceIntent::FreezeQuery(freeze.clone()),&freeze.shared_operation_id().unwrap());
        emit("FREEZE",&freeze_cmd);
        let freeze_current=CurrentQueryFreeze{issuer:verified(),activation_version:1,head:&head,selected_revision:&zero,existing_admission:None};
        let (admission,freeze_receipt)=freeze_cmd.plan_freeze_query(&freeze_current,None,2).unwrap();let admission=admission.unwrap();
        assert_eq!(OriginalQueryAdmission::decode(&admission.encode(2).unwrap()).unwrap().1,admission);
        assert_eq!(freeze_receipt.outcome,SourceOutcome::QueryFrozen{admission_sha256:admission.commitment().unwrap(),admitted_at:at(10),expires_at:at(11)});
        assert!(admission.require_live_intent(&freeze,at(10)).is_ok());
        assert!(admission.require_live_intent(&freeze,at(11)).is_err());
        let mut foreign=freeze.clone();foreign.actor.owner.principal="foreign".into();assert!(admission.require_live_intent(&foreign,at(10)).is_err());
        let mut wrong=freeze.clone();wrong.raw_request_fingerprint=[99;32];assert!(admission.require_live_intent(&wrong,at(10)).is_err());
        println!("ISSUER_ADMISSION_SHA={}\nISSUER_PROPERTIES_SHA={}",hex(&admission.commitment().unwrap()),hex(&admission.effective_properties_sha256));
        let set_owner=ddl_owner("set");let set_anchor=ddl_anchor(&set_owner);let set_route=execution_route();
        let set_freeze=FreezeQueryIntent{query_operation_id:b"set".to_vec(),raw_request_fingerprint:[9;32],..freeze.clone()};
        let set_freeze_cmd=command(SourceIntent::FreezeQuery(set_freeze.clone()),&set_freeze.shared_operation_id().unwrap());
        let(set_admission,_)=set_freeze_cmd.plan_freeze_query(&freeze_current,None,2).unwrap();let set_admission=set_admission.unwrap();
        let property=SqlProperty::Schema("raw".into());
        use crate::query_journal_acceptance::{QueryJournalAcceptance,QueryJournalIdempotency,AcceptedQueryEvent,CurrentAcceptedSessionAssignment,session_assignment_statement_sha256};
        let accepted=QueryJournalAcceptance{original_owner:set_owner.clone(),subject:owner.clone(),idempotency_key_sha256:[31;32],
            request_fingerprint:set_admission.scoped_request_fingerprint,sql_admission_sha256:set_admission.commitment().unwrap(),
            assignment_statement_sha256:Some(session_assignment_statement_sha256(&set_admission,&property).unwrap()),explicit_key:true,retention_ms:600_000,
            accepted:AcceptedQueryEvent{event_id:[32;16],timestamp_ms:10_000,frame:crate::immutable_root_ref::ImmutableObjectRef{
             provider:crate::immutable_root_ref::ObjectProvider::S3,scope_sha256:[33;32],object_key:"journal/set/queued".into(),
             version_id:"version".into(),size_bytes:42,content_sha256:[34;32]},acceptance_sha256:[35;32]},terminal:None};
        let accepted_index=QueryJournalIdempotency::for_acceptance(&accepted,1024).unwrap();
        let accepted_assignment=CurrentAcceptedSessionAssignment{accepted:&accepted,index:&accepted_index,admission:&set_admission,
            current_owner:CurrentDdlOwner{identity:&set_owner,anchor:&set_anchor,execution_route:&set_route},max_event_bytes:1024};
        let set=SqlSessionIntent{actor:actor.clone(),mutation:SqlSessionMutation::Set{session_id:head.session_id,expected_revision:0,
            assignment_operation_id:b"set".to_vec(),execution_owner:set_owner.clone(),property}};
        let set=command(SourceIntent::SqlSession(set.clone()),&set.shared_operation_id().unwrap());
        emit("SET",&set);
        let current=CurrentSqlMutation{issuer:verified(),activation_version:1,head:Some(&head),selected_revision:Some(&zero),open_index:None,tenant_roster:&roster,accepted_assignment:None};
        assert!(set.plan_sql_session(&current,None,3).is_err()); // frozen query/issuer alone never owns a SET.
        let current=CurrentSqlMutation{accepted_assignment:Some(&accepted_assignment),..current};
        let changes=set.plan_sql_session(&current,None,3).unwrap();let mut next_revision=None;
        for cell in changes.session_changes{match cell{SqlSessionCell::Head(h)=>head=h,SqlSessionCell::Revision(r)=>next_revision=Some(r),_=>panic!()}}
        let next=next_revision.unwrap();assert_eq!(head.current_revision,1);
        let close=SqlSessionIntent{actor,mutation:SqlSessionMutation::Close{session_id:head.session_id}};
        let close=command(SourceIntent::SqlSession(close.clone()),&close.shared_operation_id().unwrap());
        emit("CLOSE",&close);
        let current=CurrentSqlMutation{issuer:verified(),activation_version:1,head:Some(&head),selected_revision:Some(&next),open_index:None,tenant_roster:&roster,accepted_assignment:None};
        for cell in close.plan_sql_session(&current,None,4).unwrap().session_changes{match cell{SqlSessionCell::Head(h)=>head=h,SqlSessionCell::TenantRoster(r)=>roster=r,_=>panic!()}}
        assert!(roster.active.is_empty());assert!(head.closed_at.is_some());
        let replay=CurrentQueryFreeze{issuer:verified(),activation_version:1,head:&head,selected_revision:&zero,existing_admission:Some(&admission)};
        assert_eq!(freeze_cmd.plan_freeze_query(&replay,Some(&freeze_receipt),5).unwrap(),(None,freeze_receipt.clone()));
        let restored=SourceAuthorityReceipt::decode(&freeze_receipt.encode(MAX_CELL).unwrap(),MAX_CELL).unwrap();
        assert_eq!(restored,freeze_receipt);
        let mut changed=restored.clone();
        changed.outcome=SourceOutcome::QueryFrozen{admission_sha256:admission.commitment().unwrap(),admitted_at:at(9),expires_at:at(11)};
        assert!(freeze_cmd.plan_freeze_query(&replay,Some(&changed),5).is_err());
        let new=CurrentQueryFreeze{issuer:verified(),activation_version:1,head:&head,selected_revision:&zero,existing_admission:None};
        assert!(freeze_cmd.plan_freeze_query(&new,None,5).is_err());
        let mut subject=subject();subject.session_id=admission.session_id;subject.session_revision=admission.session_revision;
        subject.admitted_at=admission.admitted_at;subject.expires_at=admission.expires_at;subject.original_query_admission_sha256=admission.commitment().unwrap();
        let current=CurrentSubjectIssuer{route:&route,root_route:&root,enrollment:&enrolled,enrollment_revision:1,original_admission:admission.evidence().unwrap(),current_at:at(10)};
        let mut issuance=command(SourceIntent::AttestSubject(subject.clone()),&subject.issuance_operation_id().unwrap());
        issuance.absolute_deadline=at(11);issuance.intent_sha256=issuance.digest().unwrap();
        emit("SUBJECT",&issuance);
        println!("ISSUER_SUBJECT_SHA={}",hex(&subject.commitment().unwrap()));
        let (attested,receipt)=issuance.plan_attest(&current,None,None,5,1).unwrap();let attested=attested.unwrap();
        assert_eq!(SourceSubjectAttestation::decode(&attested.encode(5).unwrap()).unwrap().1,attested);
        assert_eq!(issuance.plan_attest(&current,Some(&attested),Some(&receipt),6,1).unwrap(),(None,receipt));
        let mut wrong=enrolled.clone();wrong.role=crate::root_directory_model::RootActorRole::Coordinator;
        let wrong=CurrentSubjectIssuer{enrollment:&wrong,original_admission:admission.evidence().unwrap(),..current};
        assert!(issuance.plan_attest(&wrong,None,None,6,1).is_err());
    }
    #[test]
    fn no_matching_insert_preserves_acl_row_revisions_and_records_exact_outcome(){
        let mut security=OriginalSecurity::new();
        // A real, non-empty role, but with a different privilege on the same table.
        security.writer_grants.grants[0].privilege="SELECT".into();
        let target_before=security.writer_grants.clone();
        let cmd=revoke_command();
        let owner=[&security.admin_grants];
        let subject=subject();let enrolled=issuer_enrollment();let root=issuer_root_route();
        let ddl=ddl_owner("revoke");let anchor=ddl_anchor(&ddl);let execution=execution_route();
        let actual=CurrentSourceRevoke{
            ddl_owner:CurrentDdlOwner{identity:&ddl,anchor:&anchor,execution_route:&execution},
            route:&cmd.route,effective_at:at(10),activation_version:1,subject:&subject,
            current_issuer:issuer(&cmd.route,&subject,&enrolled,&root),authorization_revision:7,
            acl:security.admin_acl(&owner),target_role:&security.writer_grants,
            selected_children:&[],selected_parent_children:&[],
        };
        let plan=cmd.plan_revoke(&actual,None,13).unwrap();
        assert!(plan.acl_changes.is_empty(),"a count-zero revoke must not rewrite role or authorization rows");
        assert!(plan.removed_grant_child_cells.is_empty());
        assert_eq!(actual.target_role,&target_before);
        assert_eq!(plan.receipt.operation_id,cmd.operation_id);
        assert_eq!(plan.receipt.intent_sha256,cmd.intent_sha256);
        assert_eq!(plan.receipt.applied_revision,13);
        assert_eq!(plan.receipt.absolute_deadline,cmd.absolute_deadline);
        assert_eq!(plan.receipt.outcome,SourceOutcome::RevokedInsert{
            removed_count:0,authorization_revision:7,recorded_at:at(10)});
        let replay=cmd.plan_revoke(&actual,Some(&plan.receipt),14).unwrap();
        assert_eq!(replay.receipt,plan.receipt);
        assert!(replay.acl_changes.is_empty() && replay.removed_grant_child_cells.is_empty());
        assert!(cmd.plan_revoke(&actual,None,0).is_err());
        let unrelated=[security.owner_children.clone()];
        assert!(cmd.plan_revoke(&CurrentSourceRevoke{selected_parent_children:&unrelated,..actual},None,13).is_err());
    }

    #[test]
    fn revoke_before_publish_denies_actual_nonadmin_and_leaves_original_source_unchanged(){
        let mut security=OriginalSecurity::new();let original=OriginalSource::new();let cmd=command(SourceIntent::Accept(original.intent()),b"publish");
        let receipt=security.revoke(&revoke_command());assert!(matches!(receipt.outcome,SourceOutcome::RevokedInsert{removed_count:1,authorization_revision:2,..}));
        let roles=[&security.writer_grants];assert!(cmd.plan_accept(&original.current(&cmd,&security,&roles),None,11).is_err());
        assert_eq!(original.head.version,0);assert_eq!(original.reservation.state,WriteState::Pending);assert_eq!(original.journal.state,WriteState::Pending);
        assert!(original.journal.finalization.is_none());assert!(!original.journal.source_hold_released);
    }
    #[test]
    fn publication_before_revoke_keeps_exact_prior_result_but_public_replay_denied(){
        let mut security=OriginalSecurity::new();let mut original=OriginalSource::new();let cmd=command(SourceIntent::Accept(original.intent()),b"publish");
        let roles=[&security.writer_grants];let plan=cmd.plan_accept(&original.current(&cmd,&security,&roles),None,9).unwrap();
        assert_eq!(plan.source_changes.len(),3);let receipt=original.commit(plan);
        assert_eq!(original.head.version,1);assert_eq!(original.journal.finalization,Some(NativeWriteFinalization{published_version:1,manifest_sha256:[9;32]}));
        let exact=cmd.plan_accept(&original.current(&cmd,&security,&roles),Some(&receipt),10).unwrap();assert!(exact.source_changes.is_empty());assert_eq!(receipt,exact.receipt);
        security.revoke(&revoke_command());
        let roles=[&security.writer_grants];assert!(cmd.plan_accept(&original.current(&cmd,&security,&roles),Some(&receipt),11).is_err());
        assert_eq!(original.head.version,1);assert_eq!(original.reservation.state,WriteState::Accepted);assert_eq!(original.journal.state,WriteState::Accepted);
        let bytes=receipt.encode(MAX_CELL).unwrap();assert_eq!(SourceAuthorityReceipt::decode(&bytes,MAX_CELL).unwrap(),receipt);
    }
    #[test]
    fn actual_original_current_role_tenant_dependency_and_owner_negatives(){
        let mut security=OriginalSecurity::new();let mut original=OriginalSource::new();let cmd=command(SourceIntent::Accept(original.intent()),b"publish");
        let roles=[&security.writer_grants];let mut current=original.current(&cmd,&security,&roles);current.effective_at=at(200);
        assert!(cmd.plan_accept(&current,None,11).is_err());
        original.anchor.anchor.fencing_token=4;assert!(cmd.plan_accept(&original.current(&cmd,&security,&roles),None,11).is_err());original.anchor.anchor.fencing_token=3;
        // Exact nonadmin column scope doesn't satisfy table INSERT.
        security.writer_grants.grants[0].column=Some("value".into());let roles=[&security.writer_grants];assert!(cmd.plan_accept(&original.current(&cmd,&security,&roles),None,11).is_err());
        security.writer_grants.grants[0].column=None;
        let roles=[&security.writer_grants];let mut current=original.current(&cmd,&security,&roles);
        current.exact_eager_insert_authorization_sha256=[99;32];assert!(cmd.plan_accept(&current,None,11).is_err());
        let revoke=revoke_command();let owner=[&security.admin_grants];let children=[GrantChildren{parent:2,children:vec![3]}];let parents=[security.owner_children.clone()];
        let s=subject();let enrolled=issuer_enrollment();let root_route=issuer_root_route();let ddl=ddl_owner("revoke");let anchor=ddl_anchor(&ddl);let execution=execution_route();let actual=CurrentSourceRevoke{ddl_owner:CurrentDdlOwner{identity:&ddl,anchor:&anchor,execution_route:&execution},route:&revoke.route,effective_at:at(10),activation_version:1,subject:&s,current_issuer:issuer(&revoke.route,&s,&enrolled,&root_route),authorization_revision:1,
            acl:security.admin_acl(&owner),target_role:&security.writer_grants,selected_children:&children,selected_parent_children:&parents};
        assert!(revoke.plan_revoke(&actual,None,11).is_err());
        let bytes=cmd.encode_payload(MAX_CELL).unwrap();assert_eq!(SourceAuthorityCommand::decode_payload(&bytes,1,MAX_CELL).unwrap(),cmd);
        let mut bad=bytes;bad.push(0);assert!(SourceAuthorityCommand::decode_payload(&bad,1,MAX_CELL).is_err());
        let cell=AclCell::RoleGrants(security.writer_grants.clone());let bytes=cell.encode(11).unwrap();assert_eq!(AclCell::decode(&bytes).unwrap().1,cell);
    }
    #[test]
    fn source_intent_preimage_keeps_exact_original_digest_and_stable_session_projection(){
        use crate::source_sql_session_model::{SessionActor,SqlOwner,SqlProperties,SqlSessionIntent,SqlSessionMutation};
        let route=route();let owner=SqlOwner{tenant:"tenant".into(),principal:"alice".into()};
        let intent=SourceIntent::SqlSession(SqlSessionIntent{actor:SessionActor{owner,issuer_certificate_sha256:[1;32],enrollment_revision:1},
            mutation:SqlSessionMutation::Open{session_id:[9;16],open_key_sha256:[2;32],properties:SqlProperties(vec![]),lifetime_ms:1_000}});
        let preimage=SourceIntentPreimage{scope_id:route.scope_id.clone(),operation_id:b"source-op".to_vec(),absolute_deadline:at(10),intent:intent.clone()};
        let command=SourceAuthorityCommand{transport_actor:test_transport_actor(&intent,&route),route,operation_id:b"source-op".to_vec(),absolute_deadline:at(10),intent:intent.clone(),intent_sha256:preimage.digest().unwrap(),observed_at:at(5),activation_version:1,archive_evidence:None};
        assert_eq!(preimage.digest().unwrap(),command.digest().unwrap());
        let canonical=preimage.encode().unwrap();assert_eq!(SourceIntentPreimage::decode(&canonical).unwrap(),preimage);
        let mut changed=intent.clone();if let SourceIntent::SqlSession(i)=&mut changed{if let SqlSessionMutation::Open{session_id,..}=&mut i.mutation{*session_id=[8;16];}}
        assert_eq!(SourceIntentPreimage{intent:changed,..preimage.clone()}.digest().unwrap(),preimage.digest().unwrap());
        let mut corrupt=canonical;corrupt.push(0);assert!(SourceIntentPreimage::decode(&corrupt).is_err());
    }
}

/// Decode exactly one original source/security primary snapshot row. This is
/// structural; the sole snapshot closure must separately prove full linked
/// grants/lineage, session rosters, source reservations/journal/head and actor
/// authority before activating a restored scope.
#[derive(Debug)]
pub enum SourceRelativeValue {
    Budget(crate::source_domain_budget::SourceDomainBudget),
    Acl(crate::source_acl_model::AclCell),
    Source(SourceCell),
    Subject(crate::source_subject_model::SourceSubjectAttestation),
    Session(crate::source_sql_session_model::SqlSessionCell),
    Admission(crate::source_sql_session_model::OriginalQueryAdmission),
    Catalog(crate::source_catalog_model::CatalogCell),
}
#[derive(Debug)]
pub struct SourceRelativeRecord {
    pub revision:u64,
    pub scope_id:Vec<u8>,
    pub value:SourceRelativeValue,
}
pub fn validate_source_relative_record(auxiliary:bool,key:&[u8],raw:&[u8])->Result<SourceRelativeRecord,CodecError>{
    use crate::{source_acl_model::AclCell,source_subject_model::{SourceSubjectAttestation,source_subject_key},
        source_sql_session_model::{SqlSessionCell,OriginalQueryAdmission,sql_query_admission_key},source_catalog_model::CatalogCell};
    if auxiliary{return Err(CodecError::Kind);}
    let (revision,canonical,value)=match key.first(){
        Some(30)=>{let(r,v)=AclCell::decode(raw)?;(r,v.identity().key(1)?,SourceRelativeValue::Acl(v))},
        Some(31..=34)=>{let(r,v)=SourceCell::decode(raw)?;(r,v.key(1)?,SourceRelativeValue::Source(v))},
        Some(35)=>{let(r,v)=SourceSubjectAttestation::decode(raw)?;(r,source_subject_key(1,&v.query_operation_id)?,SourceRelativeValue::Subject(v))},
        Some(36)=>{let(r,v)=SqlSessionCell::decode(raw)?;(r,v.key(1)?,SourceRelativeValue::Session(v))},
        Some(37)=>{let(r,v)=OriginalQueryAdmission::decode(raw)?;(r,sql_query_admission_key(1,&v.query_operation_id)?,SourceRelativeValue::Admission(v))},
        Some(38)=>{let(r,v)=CatalogCell::decode(raw)?;(r,v.key(1)?,SourceRelativeValue::Catalog(v))},
        Some(41)=>{let(r,v)=crate::source_domain_budget::SourceDomainBudget::decode(raw)?;(r,crate::source_domain_budget::source_domain_budget_key(1)?,SourceRelativeValue::Budget(v))},
        _=>return Err(CodecError::Kind),
    };
    if canonical.get(9..)!=Some(key){return Err(CodecError::Inconsistent);}
    Ok(SourceRelativeRecord{revision,scope_id:crate::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),value})
}
#[cfg(test)]
mod source_snapshot_tests {
    use super::*;
    use crate::source_acl_model::AclCell;
    #[test]fn original_snapshot_key_scope_kind_and_revision(){
        let v=AclCell::AuthorizationRevision(19);
        let bytes=v.encode(10).unwrap();
        let key=v.identity().key(1).unwrap();
        let actual=validate_source_relative_record(false,&key[9..],&bytes).unwrap();
        assert_eq!(actual.revision,10);
        assert_eq!(actual.scope_id,crate::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE);
        let mut corrupt=key[9..].to_vec();corrupt[6]^=1;
        assert!(validate_source_relative_record(false,&corrupt,&bytes).is_err());
        assert!(validate_source_relative_record(true,&key[9..],&bytes).is_err());
        assert!(validate_source_relative_record(false,&key[10..],&bytes).is_err());
    }
}
