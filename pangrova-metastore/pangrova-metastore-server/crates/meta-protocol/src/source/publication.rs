//! First original nonadmin INSERT-only source accept and exact RESTRICT
//! privilege revoke. One co-located security/publication authority; external
//! native/provider I/O must be positively retained before this typed command.
//! No other format or authorization mode is silently admitted.

use crate::{
    command::{framed, opaque, read_frame, text, InstantValue, MetaScopeRoute},
    index::Hash,
    object::{ImmutableObjectRef, ObjectProvider},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::acl::{TableIdentity, FEATURE_SOURCE_PUBLICATION},
    source::catalog::{CatalogMutation, CatalogMutationIntent},
    source::query::FreezeQueryIntent,
    source::session::{SqlProperties, SqlSessionIntent},
    source::subject::SourceSubjectAttestation,
    state::AnchorState,
    storage::{self, CodecError, Cursor, Kind},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

pub const REQUIRED_FEATURES: u64 =
    crate::managed::format::MANAGED_SOURCE_FEATURES | 8 | crate::watch::FEATURE_WATCH_JOURNAL;
pub const MAX_SOURCE_CELL_BYTES: usize = 64 * 1024;
pub const MAX_SOURCE_COMMAND_BYTES: usize = 512 * 1024;
const MAX_NATIVE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_TEXT: usize = 4096;
const INTENT_DOMAIN: &[u8] = b"PANGROVA-META-ORIGINAL-SOURCE-PUBLICATION-V17\0";
fn string(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > MAX_TEXT || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, MAX_TEXT)?).map_err(|_| CodecError::Utf8)?;
    string(&mut Vec::new(), &s)?;
    Ok(s)
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nonzero(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
pub fn hex(h: &Hash) -> String {
    meta_common::hex::encode_lower(h)
}
fn require_scope(route: &MetaScopeRoute) -> Result<(), CodecError> {
    route.validate()?;
    if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceIdentity {
    pub table: TableIdentity,
    pub table_id: String,
    pub dataset_uri: String,
    pub generation: u64,
    pub deployment_incarnation: String,
    pub deployment_revision: u64,
    pub exact_storage_scope_sha256: Hash,
}
mod lance;

impl SourceIdentity {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.table.append(p)?;
        string(p, &self.table_id)?;
        string(p, &self.dataset_uri)?;
        string(p, &self.deployment_incarnation)?;
        if self.generation == 0
            || self.generation > i64::MAX as u64
            || self.deployment_revision == 0
            || self.deployment_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        self.remote_dataset_prefix()?;
        nonzero(&self.exact_storage_scope_sha256)?;
        p.extend(self.generation.to_be_bytes());
        p.extend(self.deployment_revision.to_be_bytes());
        p.extend(self.exact_storage_scope_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            table: TableIdentity::read(r)?,
            table_id: read_string(r)?,
            dataset_uri: read_string(r)?,
            deployment_incarnation: read_string(r)?,
            generation: r.u64()?,
            deployment_revision: r.u64()?,
            exact_storage_scope_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn provider(&self) -> ObjectProvider {
        if self.dataset_uri.starts_with("s3://") {
            ObjectProvider::S3
        } else {
            ObjectProvider::Oss
        }
    }
    /// Exact original Lance stable source identity (LanceBlobExtentProfile.sourceScope).
    pub fn stable_scope(&self, schema: &Hash) -> Result<Hash, CodecError> {
        self.append(&mut Vec::new())?;
        nonzero(schema)?;
        let mut p = b"pangrova.lance.managed-blob.stable-source.v1\0".to_vec();
        let put = |p: &mut Vec<u8>, v: &str| -> Result<(), CodecError> {
            p.extend(
                u32::try_from(v.len())
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
            p.extend(v.as_bytes());
            Ok(())
        };
        put(&mut p, &self.table.catalog)?;
        put(&mut p, &self.deployment_incarnation)?;
        p.extend(self.deployment_revision.to_be_bytes());
        put(&mut p, &self.table.tenant)?;
        put(&mut p, &self.table_id)?;
        p.extend(self.generation.to_be_bytes());
        put(&mut p, &self.dataset_uri)?;
        p.extend(schema);
        p.extend(self.exact_storage_scope_sha256);
        Ok(Sha256::digest(p).into())
    }
}
/// Native Lance remains the original owner of manifest + extent pack bytes.
/// Meta retains only the exact accepted immutable reference, scalar version,
/// and semantic closure root/count; not copied native payload or member rows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeAcceptedRoot {
    pub membership_id: Hash,
    pub manifest_relative_path: String,
    pub manifest: ImmutableObjectRef,
    pub extent_pack: ImmutableObjectRef,
    pub extent_root_sha256: Hash,
    pub extent_member_count: u64,
    pub extent_row_root_sha256: Hash,
    pub extent_data_bytes: u64,
    pub blob_field_id: u32,
    pub pack_index_sha256: Hash,
    pub pack_index_bytes: u64,
    pub parent_pack_sha256: Option<Hash>,
    pub version: u64,
    pub rows: u64,
    pub schema_sha256: Hash,
    pub semantic_schema_sha256: Hash,
    pub native_metadata_sha256: Hash,
}
impl NativeAcceptedRoot {
    pub(crate) fn append(
        &self,
        p: &mut Vec<u8>,
        source: &SourceIdentity,
    ) -> Result<(), CodecError> {
        for h in [
            &self.membership_id,
            &self.extent_root_sha256,
            &self.extent_row_root_sha256,
            &self.pack_index_sha256,
            &self.schema_sha256,
            &self.semantic_schema_sha256,
            &self.native_metadata_sha256,
        ] {
            nonzero(h)?;
        }
        if self.version == 0
            || self.version > i64::MAX as u64
            || self.rows == 0
            || self.rows > (1u64 << 32)
            || self.extent_member_count == 0
            || self.extent_member_count > 4096 * 512
            || self.extent_data_bytes == 0
            || self.extent_data_bytes > i64::MAX as u64
            || self.blob_field_id > i32::MAX as u32
            || self.pack_index_bytes == 0
            || self.pack_index_bytes > 64 * 1024
            || self.extent_pack.size_bytes <= self.pack_index_bytes as i64
            || self.extent_pack.size_bytes > 1024 * 1024
            || self.version == 1
                && (self.parent_pack_sha256.is_some()
                    || self.rows > 4096
                    || self.extent_member_count > 256
                    || self.extent_data_bytes > 256 * 1024 * 1024)
            || self.manifest_relative_path
                != format!("_pangrova/prepared/{}.manifest", hex(&self.membership_id))
            || self.manifest.object_key != source.source_object_key(&self.manifest_relative_path)?
            || self.extent_pack.object_key
                != source.source_object_key(&format!(
                    "_pangrova/blob-extents/{}/{}.bin",
                    hex(&self.membership_id),
                    hex(&self.extent_pack.content_sha256)
                ))?
            || self.manifest.provider != source.provider()
            || self.extent_pack.provider != source.provider()
            || self.manifest.scope_sha256 != source.exact_storage_scope_sha256
            || self.extent_pack.scope_sha256 != source.exact_storage_scope_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.membership_id);
        string(p, &self.manifest_relative_path)?;
        self.manifest.append(p, MAX_NATIVE_BYTES)?;
        self.extent_pack.append(p, MAX_NATIVE_BYTES)?;
        p.extend(source.stable_scope(&self.schema_sha256)?);
        p.extend(self.extent_root_sha256);
        p.extend(self.extent_member_count.to_be_bytes());
        p.extend(self.extent_row_root_sha256);
        p.extend(self.extent_data_bytes.to_be_bytes());
        p.extend(self.blob_field_id.to_be_bytes());
        p.extend(self.pack_index_sha256);
        p.extend(self.pack_index_bytes.to_be_bytes());
        optional_hash(p, self.parent_pack_sha256)?;
        p.extend(self.version.to_be_bytes());
        p.extend(self.rows.to_be_bytes());
        p.extend(self.schema_sha256);
        p.extend(self.semantic_schema_sha256);
        p.extend(self.native_metadata_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, source: &SourceIdentity) -> Result<Self, CodecError> {
        let membership_id = hash(r)?;
        let manifest_relative_path = read_string(r)?;
        let manifest = ImmutableObjectRef::read(r, MAX_NATIVE_BYTES)?;
        let extent_pack = ImmutableObjectRef::read(r, MAX_NATIVE_BYTES)?;
        let stable_scope = hash(r)?;
        let v = Self {
            membership_id,
            manifest_relative_path,
            manifest,
            extent_pack,
            extent_root_sha256: hash(r)?,
            extent_member_count: r.u64()?,
            extent_row_root_sha256: hash(r)?,
            extent_data_bytes: r.u64()?,
            blob_field_id: r.u32()?,
            pack_index_sha256: hash(r)?,
            pack_index_bytes: r.u64()?,
            parent_pack_sha256: read_optional_hash(r)?,
            version: r.u64()?,
            rows: r.u64()?,
            schema_sha256: hash(r)?,
            semantic_schema_sha256: hash(r)?,
            native_metadata_sha256: hash(r)?,
        };
        if stable_scope != source.stable_scope(&v.schema_sha256)? {
            return Err(CodecError::Inconsistent);
        }
        v.append(&mut Vec::new(), source)?;
        Ok(v)
    }
    pub fn commitment(&self, source: &SourceIdentity) -> Result<Hash, CodecError> {
        let mut p = b"native-source-root-v1\0".to_vec();
        self.append(&mut p, source)?;
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceHead {
    pub source: SourceIdentity,
    pub head_revision: u64,
    pub version: u64,
    pub rows: u64,
    pub schema_sha256: Hash,
    pub accepted: Option<NativeAcceptedRoot>,
    pub ordinary: Option<Box<crate::source::ordinary::OrdinaryRoot>>,
}
impl SourceHead {
    /// Check the canonical representation of each selected publication record.
    pub fn validate_records(
        &self,
        reservation: &OriginalPublicationReservation,
        journal: &OriginalWriteJournal,
    ) -> Result<(), CodecError> {
        let mut scratch = Vec::new();
        self.append(&mut scratch)?;
        scratch.clear();
        reservation.append(&mut scratch)?;
        scratch.clear();
        journal.append(&mut scratch)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        if self.head_revision == 0
            || self.head_revision > i64::MAX as u64
            || self.version > i64::MAX as u64
            || self.rows > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.schema_sha256)?;
        p.extend(self.head_revision.to_be_bytes());
        p.extend(self.version.to_be_bytes());
        p.extend(self.rows.to_be_bytes());
        p.extend(self.schema_sha256);
        if let Some(root) = &self.ordinary {
            if self.accepted.is_some() || self.version == 0 {
                return Err(CodecError::Inconsistent);
            }
            p.push(2);
            return root.append(p);
        }
        match &self.accepted {
            None if self.version == 0 && self.rows == 0 => p.push(0),
            Some(a)
                if a.version == self.version
                    && a.rows == self.rows
                    && a.schema_sha256 == self.schema_sha256 =>
            {
                p.push(1);
                a.append(p, &self.source)?;
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let head_revision = r.u64()?;
        let version = r.u64()?;
        let rows = r.u64()?;
        let schema_sha256 = hash(r)?;
        let (accepted, ordinary) = match r.u8()? {
            0 => (None, None),
            1 => (Some(NativeAcceptedRoot::read(r, &source)?), None),
            2 => (None, Some(Box::new(crate::source::ordinary::OrdinaryRoot::read(r)?))),
            _ => return Err(CodecError::NonCanonical),
        };
        let v = Self {
            source,
            head_revision,
            version,
            rows,
            schema_sha256,
            accepted,
            ordinary,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteState {
    Pending = 1,
    Accepted = 2,
    Aborted = 3,
}
impl WriteState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Pending),
            2 => Ok(Self::Accepted),
            3 => Ok(Self::Aborted),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalPublicationReservation {
    pub source: SourceIdentity,
    pub execution_id: String,
    pub fingerprint: Hash,
    pub base_head_revision: u64,
    pub base_version: u64,
    pub candidate: NativeAcceptedRoot,
    pub original_allocation_sha256: Hash,
    pub seal_receipt_sha256: Hash,
    pub elected_objects_sha256: Hash,
    pub original_preparation_sha256: Hash,
    pub original_source_hold_sha256: Option<Hash>,
    pub state: WriteState,
}
fn optional_hash(p: &mut Vec<u8>, h: Option<Hash>) -> Result<(), CodecError> {
    match h {
        None => p.push(0),
        Some(h) => {
            nonzero(&h)?;
            p.push(1);
            p.extend(h);
        }
    }
    Ok(())
}
fn read_optional_hash(r: &mut Cursor<'_>) -> Result<Option<Hash>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(hash(r)?)),
        _ => Err(CodecError::NonCanonical),
    }
}
impl OriginalPublicationReservation {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        string(p, &self.execution_id)?;
        nonzero(&self.fingerprint)?;
        if self.base_head_revision == 0
            || self.base_version.checked_add(1) != Some(self.candidate.version)
            || self.candidate.membership_id != self.fingerprint
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.fingerprint);
        p.extend(self.base_head_revision.to_be_bytes());
        p.extend(self.base_version.to_be_bytes());
        self.candidate.append(p, &self.source)?;
        for h in [
            &self.original_allocation_sha256,
            &self.seal_receipt_sha256,
            &self.elected_objects_sha256,
            &self.original_preparation_sha256,
        ] {
            nonzero(h)?;
            p.extend(h);
        }
        optional_hash(p, self.original_source_hold_sha256)?;
        p.push(self.state as u8);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let execution_id = read_string(r)?;
        let fingerprint = hash(r)?;
        let base_head_revision = r.u64()?;
        let base_version = r.u64()?;
        let candidate = NativeAcceptedRoot::read(r, &source)?;
        let v = Self {
            source,
            execution_id,
            fingerprint,
            base_head_revision,
            base_version,
            candidate,
            original_allocation_sha256: hash(r)?,
            seal_receipt_sha256: hash(r)?,
            elected_objects_sha256: hash(r)?,
            original_preparation_sha256: hash(r)?,
            original_source_hold_sha256: read_optional_hash(r)?,
            state: WriteState::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeWriteFinalization {
    pub published_version: u64,
    pub manifest_sha256: Hash,
}
impl NativeWriteFinalization {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.published_version == 0 || self.published_version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.manifest_sha256)?;
        p.extend(self.published_version.to_be_bytes());
        p.extend(self.manifest_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            published_version: r.u64()?,
            manifest_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalWriteJournal {
    pub source: SourceIdentity,
    pub execution_id: String,
    pub principal: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fence: i64,
    pub fingerprint: Hash,
    pub authorization_receipt_sha256: Hash,
    pub elected_fragments_sha256: Hash,
    pub elected_cohort_sha256: Hash,
    pub elected_rows: u64,
    pub source_hold_sha256: Option<Hash>,
    pub source_hold_released: bool,
    pub state: WriteState,
    pub finalization: Option<NativeWriteFinalization>,
}
impl OriginalWriteJournal {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        for s in [
            &self.execution_id,
            &self.principal,
            &self.owner_id,
            &self.owner_incarnation,
        ] {
            string(p, s)?;
        }
        if self.fence <= 0
            || self.elected_rows == 0
            || self.elected_rows > 4096
            || (self.state == WriteState::Accepted) != self.finalization.is_some()
            || self.source_hold_released && self.source_hold_sha256.is_none()
            || (self.source_hold_sha256.is_some()
                && self.state == WriteState::Accepted
                && !self.source_hold_released)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.fence.to_be_bytes());
        for h in [
            &self.fingerprint,
            &self.authorization_receipt_sha256,
            &self.elected_fragments_sha256,
            &self.elected_cohort_sha256,
        ] {
            nonzero(h)?;
            p.extend(h);
        }
        p.extend(self.elected_rows.to_be_bytes());
        optional_hash(p, self.source_hold_sha256)?;
        p.push(u8::from(self.source_hold_released));
        p.push(self.state as u8);
        match &self.finalization {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                v.append(p)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let execution_id = read_string(r)?;
        let principal = read_string(r)?;
        let owner_id = read_string(r)?;
        let owner_incarnation = read_string(r)?;
        let fence = r.u64()? as i64;
        let fingerprint = hash(r)?;
        let authorization_receipt_sha256 = hash(r)?;
        let elected_fragments_sha256 = hash(r)?;
        let elected_cohort_sha256 = hash(r)?;
        let elected_rows = r.u64()?;
        let source_hold_sha256 = read_optional_hash(r)?;
        let source_hold_released = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(CodecError::NonCanonical),
        };
        let v = Self {
            source,
            execution_id,
            principal,
            owner_id,
            owner_incarnation,
            fence,
            fingerprint,
            authorization_receipt_sha256,
            elected_fragments_sha256,
            elected_cohort_sha256,
            elected_rows,
            source_hold_sha256,
            source_hold_released,
            state: WriteState::read(r)?,
            finalization: match r.u8()? {
                0 => None,
                1 => Some(NativeWriteFinalization::read(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"original-elected-write-journal-v17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
// Keep the actual new large native values on their own bounded heap owner.
// Decode the complete original canonical value in a noninlined factory so
// the shared consensus/snapshot decoder does not carry its inline temporary.
#[inline(never)]
fn read_large_native_owner<'a, T>(
    r: &mut Cursor<'a>,
    read: impl FnOnce(&mut Cursor<'a>) -> Result<T, CodecError>,
) -> Result<Box<T>, CodecError> {
    Ok(Box::new(read(r)?))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceCell {
    Head(SourceHead),
    Reservation(OriginalPublicationReservation),
    Journal(OriginalWriteJournal),
    Allocated(crate::source::prepare::OriginalPublicationAllocation),
    ObservedStage(crate::source::prepare::OriginalQualifiedStageSeal),
    Stage(crate::source::stage::state::SourceStageState),
    StageSlot(crate::source::stage::inventory::OriginalStageSlot),
    SourceQualification(crate::source::qualification::InstallSourceQualification),
    StageInputFrame(crate::source::input::OriginalStageInputFrame),
    FrameTransfer(crate::source::input::OriginalFrameTransfer),
    TaskPlan(crate::source::task::OriginalSourceTaskPlan),
    Task(crate::source::task::OriginalSourceTask),
    TaskPartition(crate::source::task::OriginalTaskPartition),
    TaskFrame(crate::source::task::OriginalTaskFrame),
    IcebergHead(Box<crate::managed::format::IcebergHead>),
    PaimonHead(Box<crate::managed::format::PaimonHead>),
    NativeNameIndex(crate::managed::format::NativeNameIndex),
    ManagedFormatJournal(Box<crate::managed::format::ManagedFormatJournal>),
    ManagedIcebergNamespace(Box<crate::managed::iceberg::ManagedIcebergNamespace>),
    IcebergCreateSeedSlot(Box<crate::managed::iceberg::OrdinarySeedSlot>),
    IcebergCreateSeedClaim(Box<crate::managed::iceberg::OrdinarySeedClaim>),
    IcebergMembershipArchive(Box<crate::managed::format::IcebergMembershipArchive>),
    NativeOriginInspection(Box<crate::managed::origin::observation::NativeOriginInspection>),
    OrdinaryNativeAdmission(Box<crate::managed::format::OrdinaryNativeAdmission>),
    PrivateNativeAdmission(Box<crate::managed::format::PrivateNativeAdmission>),
    NativeFreshOrigin(Box<crate::managed::origin::fresh::FreshRecord>),
    NativePriorPolicy(Box<crate::managed::origin::NativePriorPolicy>),
    OrdinaryIcebergAppendSlot(Box<crate::managed::iceberg::OrdinaryAppendSlot>),
    OrdinaryIcebergAppendClaim(Box<crate::managed::iceberg::OrdinaryAppendObject>),
    OrdinaryIcebergPositiveHistory(Box<crate::managed::iceberg::OrdinaryPositiveHistory>),
    OrdinaryIcebergFirstHistory(Box<crate::managed::iceberg::OrdinaryFirstHistory>),
    ManagedIcebergTable(Box<crate::managed::iceberg::ManagedIcebergTable>),
    IcebergUuid(Box<crate::managed::iceberg::IcebergIdentity>),
    IcebergRoot(Box<crate::managed::iceberg::IcebergIdentity>),
    NativeNameCustody(Box<crate::managed::names::NativeNameCustody>),
    Index(Box<crate::source::indexing::Directory>),
    Embedding(Box<crate::source::embedding::Model>),
    AiModel(Box<crate::source::ai_model::Model>),
    ModelReference(Box<crate::managed::iceberg::ModelReference>),
    GeneratedPublication(Box<crate::source::generated::Publication>),
    GeneratedWork(Box<crate::managed::iceberg::GeneratedWork>),
    EventHead(Box<crate::source::event::Head>),
    EventDispatch(Box<crate::source::event::dispatch::Dispatch>),
    EventPublication(crate::source::event::publication::Row),
    EventSlot(Box<crate::source::event::slot::Slot>),
    LanceOrdinarySlot(Box<crate::source::ordinary::Slot>),
    LancePublication(Box<crate::source::ordinary::PublicationState>),
    LanceVersion(crate::source::ordinary::Version),
    BlobRetentionOrigin(crate::source::lance::retention::Origin),
    BlobRetentionLive(crate::source::lance::retention::Live),
    BlobRetentionCoverage(crate::source::lance::retention::Coverage),
    BlobMetadataCustody(Box<crate::source::lance::retention::Custody>),
    LanceDeclaration(Box<crate::source::lance::Slot>),
    LanceNamespace(Box<crate::source::lance::namespace::Namespace>),
    TrainingDataset(Box<crate::source::training::Cell>),
    FeatureCatalog(Box<crate::source::feature::Row>),
    StreamCheckpoint(Box<crate::source::stream::checkpoint::Enrollment>),
    Stream(Box<crate::source::stream::Cell>),
    StageImport(Box<crate::source::file::import::Job>),
    StageCopyPage(Box<crate::source::file::import::CopyPage>),
    StageExpiration(crate::source::file::import::Expiration),
    StageExact(Box<crate::source::file::import::exact::Cell>),
    FileDirectory(Box<crate::source::file::import::directory::Cell>),
    FileIdentity(Box<crate::source::file::identity::Identity>),
    CopySource(Box<crate::source::file::import::CopyRow>),
    StageChild(Box<crate::source::file::import::ChildOwner>),
    StagePreparation(Box<crate::source::file::import::Preparation>),
    StagePending(crate::source::file::import::Pending),
    Cdc(Box<crate::source::cdc::Lease>),
    FileSpace(Box<crate::source::file::FileSpaceState>),
    FileSpaceName(Box<crate::source::file::FileSpaceNameIndex>),
    StorageProfile(Box<crate::source::file::StorageProfileState>),
    External(Box<crate::source::external::Cell>),
    SnapshotRegistration(Box<crate::source::file::declaration::SnapshotRegistration>),
    PaimonEvolution(Box<crate::source::paimon::Evolution>),
    LanceBlobReader(Box<crate::source::lance::reader::Cell>),
    LanceOfficialBtree(Box<crate::source::lance::official_btree::claim::Ledger>),
    LanceBlobReadControl(Box<crate::source::lance::read_control::Cell>),
    PaimonReader(Box<crate::source::paimon::reader::Cell>),
    PaimonQualityReader(Box<crate::source::paimon::quality_reader::Cell>),
    LanceQualityReader(Box<crate::source::lance::quality_read::Cell>),
    Paimon(Box<crate::source::paimon::PaimonCell>),
    SecurityAudit(Box<crate::source::security_audit::AuditCell>),
    IndexBuild(Box<crate::source::indexing::build::Build>),
    IndexArtifact(Box<crate::source::indexing::custody::Artifact>),
    IndexRebuildWork(Box<super::indexing::rebuild::Work>),
    IndexReference(Box<super::indexing::reference::Transfer>),
    IndexReferenceAnchor(Box<super::indexing::reference::pointer::Anchor>),
    IndexNativeBinding(Box<super::indexing::native::Binding>),
    IndexNativeDrop(Box<super::indexing::drop_work::DropWork>),
    IndexNativeRetirement(Box<super::indexing::retire::command::Durable>),
    IndexNativeDropLocator(Box<super::indexing::retire::discovery::Locator>),
    IndexPin(Box<crate::source::indexing::pin::Pin>),
    IndexHistory(Box<crate::source::indexing::publication::Published>),
    IndexHead(crate::source::indexing::publication::Head),
    Generation(Box<crate::source::generation::Cell>),
    CompactionPage(Box<crate::source::compaction::Cell>),
    PaimonPointer(crate::source::paimon::publication::Pointer),
    PaimonPublication(Box<crate::source::paimon::publication::Cell>),
    TableMaintenance(Box<crate::source::maintenance::Cell>),
    StorageProfileCurrent(Box<crate::source::file::StorageProfileCurrentIndex>),
}
#[cfg(test)]
#[test]
fn new_native_variants_do_not_expand_shared_consensus_and_snapshot_owners() {
    assert!(std::mem::size_of::<SourceIntent>() <= 1392);
    assert!(std::mem::size_of::<SourceAuthorityCommand>() <= 1904);
    assert!(std::mem::size_of::<SourceCell>() <= 1328);
    assert!(std::mem::size_of::<crate::command::TypedCommand>() <= 1904);
}
impl SourceCell {
    fn max_payload(&self) -> usize {
        if matches!(self, Self::ManagedFormatJournal(_) | Self::LanceOfficialBtree(_)) {
            crate::managed::format::MAX_NATIVE_JOURNAL_BYTES
        } else {
            MAX_SOURCE_CELL_BYTES
        }
    }
    pub fn required_features(&self) -> u64 {
        match self {
            Self::IcebergHead(_)
            | Self::PaimonHead(_)
            | Self::NativeNameIndex(_)
            | Self::ManagedFormatJournal(_)
            | Self::NativeNameCustody(_)
            | Self::TaskPlan(_)
            | Self::TaskFrame(_)
            | Self::ManagedIcebergNamespace(_)
            | Self::IcebergUuid(_)
            | Self::IcebergRoot(_)
            | Self::PaimonEvolution(_)
            | Self::Paimon(_)
            | Self::IcebergCreateSeedSlot(_)
            | Self::IcebergCreateSeedClaim(_)
            | Self::IcebergMembershipArchive(_)
            | Self::NativeOriginInspection(_)
            | Self::OrdinaryNativeAdmission(_)
            | Self::PrivateNativeAdmission(_)
            | Self::NativePriorPolicy(_)
            | Self::NativeFreshOrigin(_)
            | Self::OrdinaryIcebergAppendSlot(_)
            | Self::OrdinaryIcebergAppendClaim(_)
            | Self::OrdinaryIcebergPositiveHistory(_)
            | Self::OrdinaryIcebergFirstHistory(_)
            | Self::ManagedIcebergTable(_) => crate::managed::format::MANAGED_SOURCE_FEATURES,
            _ => FEATURE_SOURCE_PUBLICATION,
        }
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        match self {
            Self::Head(v) => {
                p.push(1);
                v.append(&mut p)?;
            }
            Self::Reservation(v) => {
                p.push(2);
                v.append(&mut p)?;
            }
            Self::Journal(v) => {
                p.push(3);
                v.append(&mut p)?;
            }
            Self::Allocated(v) => {
                p.push(4);
                v.append(&mut p)?;
            }
            Self::ObservedStage(v) => {
                p.push(5);
                v.append(&mut p)?;
            }
            Self::Stage(v) => {
                p.push(6);
                v.append(&mut p)?;
            }
            Self::StageSlot(v) => {
                p.push(7);
                v.append(&mut p)?;
            }
            Self::SourceQualification(v) => {
                p.push(8);
                v.append(&mut p)?;
            }
            Self::StageInputFrame(v) => {
                p.push(9);
                v.append(&mut p)?;
            }
            Self::FrameTransfer(v) => {
                p.push(10);
                v.append(&mut p)?;
            }
            Self::TaskPlan(v) => {
                p.push(11);
                v.append(&mut p)?;
            }
            Self::Task(v) => {
                p.push(12);
                v.append(&mut p)?;
            }
            Self::TaskPartition(v) => {
                p.push(13);
                v.append(&mut p)?;
            }
            Self::TaskFrame(v) => {
                p.push(14);
                v.append(&mut p)?;
            }
            Self::IcebergHead(v) => {
                p.push(15);
                v.append(&mut p)?;
            }
            Self::PaimonHead(v) => {
                p.push(16);
                v.append(&mut p)?;
            }
            Self::NativeNameIndex(v) => {
                p.push(17);
                v.append(&mut p)?;
            }
            Self::ManagedFormatJournal(v) => {
                v.future_domain_reserve()?;
                p.push(18);
                v.append(&mut p)?;
            }
            Self::ManagedIcebergNamespace(v) => {
                p.push(19);
                v.append(&mut p)?;
            }
            Self::IcebergUuid(v) => {
                p.push(26);
                v.append(&mut p)?;
            }
            Self::IcebergRoot(v) => {
                p.push(27);
                v.append(&mut p)?;
            }
            Self::IcebergCreateSeedSlot(v) => { p.push(101); v.append(&mut p, revision)?; }
            Self::IcebergCreateSeedClaim(v) => { p.push(102); v.append(&mut p)?; }
            Self::NativeOriginInspection(v) => { p.push(121); v.append(&mut p, revision)?; }
            Self::OrdinaryNativeAdmission(v)=>{p.push(134);v.append(&mut p,revision)?;}
            Self::PrivateNativeAdmission(v)=>{p.push(135);v.append(&mut p,revision)?;}
            Self::NativePriorPolicy(v) => { p.push(140); v.append(&mut p, revision)?; }
            Self::NativeFreshOrigin(v) => {p.push(131); v.append(&mut p,revision)?;}
            Self::IcebergMembershipArchive(v) => { p.push(123); v.append(&mut p, revision)?; }
            Self::OrdinaryIcebergAppendSlot(v) => { p.push(103); v.append(&mut p, revision)?; }
            Self::OrdinaryIcebergAppendClaim(v) => { p.push(104); v.append(&mut p)?; }
            Self::OrdinaryIcebergPositiveHistory(v) => { p.push(128); v.append(&mut p,revision)?; }
            Self::OrdinaryIcebergFirstHistory(v) => { p.push(105); v.append(&mut p,revision)?; }
            Self::ManagedIcebergTable(v) => {
                p.push(20);
                v.append(&mut p)?;
            }
            Self::NativeNameCustody(v) => {
                if revision != v.changed_at.index {
                    return Err(CodecError::Inconsistent);
                }
                v.future_domain_reserve()?;
                p.push(21);
                v.append(&mut p)?;
            }
            Self::Index(v) => {
                p.push(31);
                v.append(&mut p, revision)?;
            }
            Self::ModelReference(v) => {
                p.push(38);
                v.append(&mut p)?;
            }
            Self::GeneratedPublication(v) => {
                p.push(49);
                v.append(&mut p, revision)?;
            }
            Self::GeneratedWork(v) => {
                p.push(42);
                v.append(&mut p)?;
            }
            Self::Embedding(v) => {
                p.push(35);
                v.append(&mut p)?;
            }
            Self::AiModel(v) => {
                p.push(39);
                v.append(&mut p)?;
            }
            Self::EventHead(v) => {
                p.push(41);
                v.append(&mut p)?;
            }
            Self::EventDispatch(v) => {
                p.push(46);
                v.append(&mut p)?;
            }
            Self::EventPublication(v) => {
                p.push(47);
                v.append(&mut p)?;
            }
            Self::EventSlot(v) => {
                p.push(43);
                v.append(&mut p)?;
            }
            Self::LancePublication(v) => {
                p.push(65);
                v.append(&mut p)?;
            }
            Self::LanceOrdinarySlot(v) => {
                p.push(48);
                v.append(&mut p)?;
            }
            Self::TrainingDataset(v) => {
                p.push(66);
                v.append(&mut p)?;
            }
            Self::FeatureCatalog(v) => {
                p.push(67);
                v.append(&mut p)?;
            }
            Self::LanceDeclaration(v) => {
                p.push(61);
                v.append(&mut p)?;
            }
            Self::LanceNamespace(v) => {
                p.push(76);
                v.append(&mut p)?;
            }
            Self::StreamCheckpoint(v) => {
                p.push(37);
                v.append(&mut p)?;
            }
            Self::Stream(v) => {
                p.push(33);
                v.append(&mut p)?;
            }
            Self::StageExact(v) => {
                p.push(77);
                v.append(&mut p)?;
            }
            Self::FileDirectory(v) => {
                p.push(75);
                v.append(&mut p)?;
            }
            Self::FileIdentity(v) => {
                p.push(73);
                v.append(&mut p)?;
            }
            Self::CopySource(v) => {
                p.push(68);
                v.append(&mut p)?;
            }
            Self::StageChild(v) => {
                p.push(63);
                v.append(&mut p)?;
            }
            Self::StageExpiration(v) => {
                p.push(62);
                v.append(&mut p)?;
            }
            Self::StageCopyPage(v) => {
                p.push(56);
                v.append(&mut p)?;
            }
            Self::StagePreparation(v) => {
                p.push(45);
                v.store(&mut p)?;
            }
            Self::StagePending(v) => {
                p.push(44);
                v.append(&mut p)?;
            }
            Self::StageImport(v) => {
                p.push(40);
                v.append(&mut p)?;
            }
            Self::Cdc(v) => {
                p.push(28);
                v.append(&mut p)?;
            }
            Self::FileSpace(v) => {
                p.push(22);
                v.append(&mut p)?;
            }
            Self::FileSpaceName(v) => {
                p.push(23);
                v.append(&mut p)?;
            }
            Self::StorageProfile(v) => {
                p.push(24);
                v.append(&mut p)?;
            }
            Self::External(v) => {
                p.push(34);
                v.append(&mut p)?;
            }
            Self::SnapshotRegistration(v) => {
                p.push(30);
                v.append(&mut p)?;
            }
            Self::PaimonEvolution(v) => {
                p.push(36);
                v.append(&mut p)?;
            }
            Self::LanceBlobReader(v) => {p.push(125);v.append(&mut p)?;}
            Self::LanceOfficialBtree(v) => { p.push(137); v.append(&mut p)?; }
            Self::LanceBlobReadControl(v) => {p.push(127);v.append(&mut p)?;}
            Self::PaimonReader(v) => {
                p.push(106);
                v.append(&mut p)?;
            }
            Self::PaimonQualityReader(v) => { p.push(132); v.append(&mut p)?; }
            Self::LanceQualityReader(v) => { p.push(136); v.append(&mut p)?; }
            Self::Paimon(v) => {
                p.push(32);
                v.append(&mut p)?;
            }
            Self::SecurityAudit(v) => {
                p.push(29);
                v.append(&mut p)?;
            }
            Self::BlobRetentionLive(v) => {p.extend([120,2]);v.append(&mut p,revision)?;}
            Self::BlobRetentionCoverage(v) => { p.push(120); p.push(1); v.append(&mut p, revision)?; }
            Self::BlobMetadataCustody(v) => { p.push(119); v.append(&mut p)?; }
            Self::BlobRetentionOrigin(v) => { p.push(117); v.append(&mut p, revision)?; }
            Self::LanceVersion(v) => {
                p.push(71);
                v.append(&mut p)?;
            }
            Self::PaimonPointer(v) => {
                p.push(70);
                v.append(&mut p)?;
            }
            Self::PaimonPublication(v) => {
                p.push(64);
                v.append(&mut p)?;
            }
            Self::TableMaintenance(v) => {
                p.push(57);
                v.append(&mut p)?;
            }
            Self::IndexRebuildWork(work) => { p.push(118); work.append(&mut p)?; }
            Self::IndexNativeBinding(row) => {p.push(122);row.append(&mut p)?;}
            Self::IndexNativeDropLocator(l)=>{if l.dropped!=revision{return Err(CodecError::Inconsistent);}p.push(133);l.append(&mut p)?;}
            Self::IndexNativeRetirement(row)=>{if row.revision()!=revision{return Err(CodecError::Inconsistent);}p.push(130);row.append(&mut p)?;}
            Self::IndexNativeDrop(row) => {if row.dropped!=revision{return Err(CodecError::Inconsistent);}p.push(129);row.append(&mut p)?;}
            Self::IndexReference(row) => {p.push(124);row.append(&mut p)?;}
            Self::IndexReferenceAnchor(row)=>{p.push(126);row.append(&mut p)?;}
            Self::IndexPin(v) => { p.push(97); v.append(&mut p)?; }
            Self::IndexArtifact(v) => { p.push(96); v.append(&mut p)?; }
            Self::IndexBuild(v) => {
                p.push(74);
                v.append(&mut p)?;
            }
            Self::IndexHistory(v) => {p.push(90);v.append(&mut p, revision)?;}
            Self::IndexHead(v) => {p.push(91);v.append(&mut p, revision)?;}
            Self::Generation(v) => {
                p.push(69);
                v.append(&mut p)?;
            }
            Self::CompactionPage(v) => {
                p.push(55);
                v.append(&mut p)?;
            }
            Self::StorageProfileCurrent(v) => {
                p.push(25);
                v.append(&mut p)?;
            }
        }
        storage::encode(
            Kind::SourcePublicationState,
            revision,
            self.required_features(),
            &p,
            self.max_payload(),
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, feature, p) = storage::decode(
            Kind::SourcePublicationState,
            bytes,
            crate::managed::format::MANAGED_SOURCE_FEATURES,
            crate::managed::format::MAX_NATIVE_JOURNAL_BYTES,
        )?;
        if !matches!(p.first(),Some(18 | 137)) && p.len() > MAX_SOURCE_CELL_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(p);
        let v = match r.u8()? {
            1 => Self::Head(SourceHead::read(&mut r)?),
            2 => Self::Reservation(OriginalPublicationReservation::read(&mut r)?),
            3 => Self::Journal(OriginalWriteJournal::read(&mut r)?),
            4 => Self::Allocated(crate::source::prepare::OriginalPublicationAllocation::read(
                &mut r,
            )?),
            5 => Self::ObservedStage(crate::source::prepare::OriginalQualifiedStageSeal::read(
                &mut r,
            )?),
            6 => Self::Stage(crate::source::stage::state::SourceStageState::read(&mut r)?),
            7 => Self::StageSlot(crate::source::stage::inventory::OriginalStageSlot::read(
                &mut r,
            )?),
            8 => Self::SourceQualification(
                crate::source::qualification::InstallSourceQualification::read(&mut r)?,
            ),
            9 => {
                Self::StageInputFrame(crate::source::input::OriginalStageInputFrame::read(&mut r)?)
            }
            10 => Self::FrameTransfer(crate::source::input::OriginalFrameTransfer::read(&mut r)?),
            11 => Self::TaskPlan(crate::source::task::OriginalSourceTaskPlan::read(&mut r)?),
            12 => Self::Task(crate::source::task::OriginalSourceTask::read(&mut r)?),
            13 => Self::TaskPartition(crate::source::task::OriginalTaskPartition::read(&mut r)?),
            14 => Self::TaskFrame(crate::source::task::OriginalTaskFrame::read(&mut r)?),
            15 => Self::IcebergHead(read_large_native_owner(&mut r, |r| {
                crate::managed::format::IcebergHead::read(r)
            })?),
            16 => Self::PaimonHead(read_large_native_owner(&mut r, |r| {
                crate::managed::format::PaimonHead::read(r)
            })?),
            17 => Self::NativeNameIndex(crate::managed::format::NativeNameIndex::read(&mut r)?),
            18 => Self::ManagedFormatJournal(read_large_native_owner(&mut r, |r| {
                crate::managed::format::ManagedFormatJournal::read(r)
            })?),
            19 => Self::ManagedIcebergNamespace(Box::new(
                crate::managed::iceberg::ManagedIcebergNamespace::read(&mut r)?,
            )),
            26 => Self::IcebergUuid(Box::new(crate::managed::iceberg::IcebergIdentity::read(
                &mut r,
            )?)),
            27 => Self::IcebergRoot(Box::new(crate::managed::iceberg::IcebergIdentity::read(
                &mut r,
            )?)),
            101 => Self::IcebergCreateSeedSlot(Box::new(crate::managed::iceberg::OrdinarySeedSlot::read(&mut r)?)),
            102 => Self::IcebergCreateSeedClaim(Box::new(crate::managed::iceberg::OrdinarySeedClaim::read(&mut r)?)),
            123 => Self::IcebergMembershipArchive(read_large_native_owner(&mut r,crate::managed::format::IcebergMembershipArchive::read)?),
            134=>Self::OrdinaryNativeAdmission(read_large_native_owner(&mut r,crate::managed::format::OrdinaryNativeAdmission::read)?),
            135=>Self::PrivateNativeAdmission(read_large_native_owner(&mut r,crate::managed::format::PrivateNativeAdmission::read)?),
            140 => Self::NativePriorPolicy(read_large_native_owner(&mut r, crate::managed::origin::NativePriorPolicy::read)?),
            131 => Self::NativeFreshOrigin(read_large_native_owner(&mut r,crate::managed::origin::fresh::FreshRecord::read)?),
            121 => Self::NativeOriginInspection(Box::new(crate::managed::origin::observation::NativeOriginInspection::read(&mut r)?)),
            103 => Self::OrdinaryIcebergAppendSlot(Box::new(crate::managed::iceberg::OrdinaryAppendSlot::read(&mut r)?)),
            104 => Self::OrdinaryIcebergAppendClaim(Box::new(crate::managed::iceberg::OrdinaryAppendObject::read(&mut r)?)),
            128 => Self::OrdinaryIcebergPositiveHistory(read_large_native_owner(&mut r,crate::managed::iceberg::OrdinaryPositiveHistory::read)?),
            105 => Self::OrdinaryIcebergFirstHistory(read_large_native_owner(&mut r,crate::managed::iceberg::OrdinaryFirstHistory::read)?),
            20 => Self::ManagedIcebergTable(Box::new(
                crate::managed::iceberg::ManagedIcebergTable::read(&mut r)?,
            )),
            21 => Self::NativeNameCustody(read_large_native_owner(&mut r, |r| {
                crate::managed::names::NativeNameCustody::read(r)
            })?),
            31 => Self::Index(Box::new(crate::source::indexing::Directory::read(&mut r)?)),
            38 => Self::ModelReference(Box::new(crate::managed::iceberg::ModelReference::read(
                &mut r,
            )?)),
            49 => Self::GeneratedPublication(Box::new(
                crate::source::generated::Publication::read(&mut r)?,
            )),
            42 => Self::GeneratedWork(Box::new(crate::managed::iceberg::GeneratedWork::read(
                &mut r,
            )?)),
            35 => Self::Embedding(Box::new(crate::source::embedding::Model::read(&mut r)?)),
            39 => Self::AiModel(Box::new(crate::source::ai_model::Model::read(&mut r)?)),
            41 => Self::EventHead(Box::new(crate::source::event::Head::read(&mut r)?)),
            46 => Self::EventDispatch(Box::new(crate::source::event::dispatch::Dispatch::read(
                &mut r,
            )?)),
            47 => Self::EventPublication(crate::source::event::publication::Row::read(&mut r)?),
            43 => Self::EventSlot(Box::new(crate::source::event::slot::Slot::read(&mut r)?)),
            65 => Self::LancePublication(Box::new(
                crate::source::ordinary::PublicationState::read(&mut r)?,
            )),
            48 => Self::LanceOrdinarySlot(Box::new(crate::source::ordinary::Slot::read(&mut r)?)),
            61 => Self::LanceDeclaration(Box::new(crate::source::lance::Slot::read(&mut r)?)),
            76 => Self::LanceNamespace(Box::new(crate::source::lance::namespace::Namespace::read(&mut r)?)),
            66 => Self::TrainingDataset(Box::new(crate::source::training::Cell::read(&mut r)?)),
            67 => Self::FeatureCatalog(Box::new(crate::source::feature::Row::read(&mut r)?)),
            37 => Self::StreamCheckpoint(Box::new(
                crate::source::stream::checkpoint::Enrollment::read(&mut r)?,
            )),
            33 => Self::Stream(Box::new(crate::source::stream::Cell::read(&mut r)?)),
            77 => Self::StageExact(Box::new(crate::source::file::import::exact::Cell::read(&mut r)?)),
            75 => Self::FileDirectory(Box::new(crate::source::file::import::directory::Cell::read(&mut r)?)),
            73 => Self::FileIdentity(Box::new(crate::source::file::identity::Identity::read(&mut r)?)),
            68 => Self::CopySource(Box::new(crate::source::file::import::CopyRow::read(&mut r)?)),
            63 => Self::StageChild(Box::new(crate::source::file::import::ChildOwner::read(&mut r)?)),
            62 => Self::StageExpiration(crate::source::file::import::Expiration::read(&mut r)?),
            56 => Self::StageCopyPage(Box::new(crate::source::file::import::CopyPage::read(&mut r)?)),
            45 => Self::StagePreparation(Box::new(
                crate::source::file::import::Preparation::restore(&mut r)?,
            )),
            44 => Self::StagePending(crate::source::file::import::Pending::read(&mut r)?),
            40 => Self::StageImport(Box::new(crate::source::file::import::Job::read(&mut r)?)),
            28 => Self::Cdc(Box::new(crate::source::cdc::Lease::read(&mut r)?)),
            22 => Self::FileSpace(Box::new(crate::source::file::FileSpaceState::read(&mut r)?)),
            23 => Self::FileSpaceName(Box::new(crate::source::file::FileSpaceNameIndex::read(
                &mut r,
            )?)),
            24 => Self::StorageProfile(Box::new(crate::source::file::StorageProfileState::read(
                &mut r,
            )?)),
            34 => Self::External(Box::new(crate::source::external::Cell::read(&mut r)?)),
            30 => Self::SnapshotRegistration(Box::new(
                crate::source::file::declaration::SnapshotRegistration::read(&mut r)?,
            )),
            29 => Self::SecurityAudit(Box::new(crate::source::security_audit::AuditCell::read(
                &mut r,
            )?)),
            118 => Self::IndexRebuildWork(Box::new(super::indexing::rebuild::Work::read(&mut r)?)),
            122 => Self::IndexNativeBinding(Box::new(super::indexing::native::Binding::read(&mut r)?)),
            133=>Self::IndexNativeDropLocator(Box::new(super::indexing::retire::discovery::Locator::read(&mut r)?)),
            130 => Self::IndexNativeRetirement(Box::new(super::indexing::retire::command::Durable::read(&mut r)?)),
            129 => Self::IndexNativeDrop(Box::new(super::indexing::drop_work::DropWork::read(&mut r)?)),
            124 => Self::IndexReference(Box::new(super::indexing::reference::Transfer::read(&mut r)?)),
            126 => Self::IndexReferenceAnchor(Box::new(super::indexing::reference::pointer::Anchor::read(&mut r)?)),
            97 => Self::IndexPin(Box::new(crate::source::indexing::pin::Pin::read(&mut r)?)),
            96 => Self::IndexArtifact(Box::new(crate::source::indexing::custody::Artifact::read(&mut r)?)),
            74 => Self::IndexBuild(Box::new(crate::source::indexing::build::Build::read(&mut r)?)),
            90 => Self::IndexHistory(Box::new(crate::source::indexing::publication::Published::read(&mut r)?)),
            91 => Self::IndexHead(crate::source::indexing::publication::Head::read(&mut r)?),
            69 => Self::Generation(Box::new(crate::source::generation::Cell::read(&mut r)?)),
            55 => Self::CompactionPage(Box::new(crate::source::compaction::Cell::read(&mut r)?)),
            120 => match r.u8()? {
                1=>Self::BlobRetentionCoverage(crate::source::lance::retention::Coverage::read(&mut r)?),
                2=>Self::BlobRetentionLive(crate::source::lance::retention::Live::read(&mut r)?),
                _=>return Err(CodecError::Kind),
            },
            119 => Self::BlobMetadataCustody(Box::new(crate::source::lance::retention::Custody::read(&mut r)?)),
            117 => Self::BlobRetentionOrigin(crate::source::lance::retention::Origin::read(&mut r)?),
            71 => Self::LanceVersion(crate::source::ordinary::Version::read(&mut r)?),
            70 => Self::PaimonPointer(crate::source::paimon::publication::Pointer::read(&mut r)?),
            64 => Self::PaimonPublication(Box::new(crate::source::paimon::publication::Cell::read(&mut r)?)),
            57 => Self::TableMaintenance(Box::new(crate::source::maintenance::Cell::read(&mut r)?)),
            36 => Self::PaimonEvolution(Box::new(crate::source::paimon::Evolution::read(&mut r)?)),
            125 => Self::LanceBlobReader(Box::new(crate::source::lance::reader::Cell::read(&mut r)?)),
            137 => Self::LanceOfficialBtree(Box::new(crate::source::lance::official_btree::claim::Ledger::read(&mut r)?)),
            127 => Self::LanceBlobReadControl(Box::new(crate::source::lance::read_control::Cell::read(&mut r)?)),
            106 => Self::PaimonReader(Box::new(crate::source::paimon::reader::Cell::read(&mut r)?)),
            132 => Self::PaimonQualityReader(Box::new(crate::source::paimon::quality_reader::Cell::read(&mut r)?)),
            136 => Self::LanceQualityReader(Box::new(crate::source::lance::quality_read::Cell::read(&mut r)?)),
            32 => Self::Paimon(Box::new(crate::source::paimon::PaimonCell::read(&mut r)?)),
            25 => Self::StorageProfileCurrent(Box::new(
                crate::source::file::StorageProfileCurrentIndex::read(&mut r)?,
            )),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if feature != v.required_features() {
            return Err(CodecError::Feature);
        }
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}

pub fn source_head_key(generation: u64, source: &SourceIdentity) -> Result<Vec<u8>, CodecError> {
    source.append(&mut Vec::new())?;
    source_head_identity_key(generation, &source.table, &source.deployment_incarnation)
}
/// Sole existing source head key shared by format-specific cells. The
/// exact original native uniqueness indexes are separately derived, not
/// another writable head.
pub fn source_head_identity_key(
    generation: u64,
    table: &TableIdentity,
    incarnation: &str,
) -> Result<Vec<u8>, CodecError> {
    table.append(&mut Vec::new())?;
    let mut key = source_head_prefix(
        generation,
        &table.tenant,
        &table.catalog,
        incarnation,
        Some(&table.schema),
    )?;
    string(&mut key, &table.table)?;
    Ok(key)
}

/// A source head is the only current name binding. Version two frames each
/// component separately so unrelated tenants and deployments fall outside the
/// range, even when table names have different UTF-8 lengths.
pub fn source_head_prefix(
    generation: u64,
    tenant: &str,
    catalog: &str,
    incarnation: &str,
    schema: Option<&str>,
) -> Result<Vec<u8>, CodecError> {
    let mut key = crate::state::generation_prefix(generation)?;
    key.extend([31, 2]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    for field in [tenant, catalog, incarnation].into_iter().chain(schema) {
        if field == "*" {
            return Err(CodecError::NonCanonical);
        }
        string(&mut key, field)?;
    }
    Ok(key)
}
pub fn native_name_index_key(
    generation: u64,
    index: &crate::managed::format::NativeNameIndex,
) -> Result<Vec<u8>, CodecError> {
    let mut identity = vec![7];
    identity.extend(index.identity_digest()?);
    source_key(generation, 32, &identity)
}
pub fn iceberg_membership_archive_key(generation: u64, write: &crate::managed::format::ManagedFormatWrite) -> Result<Vec<u8>, CodecError> {
    let mut id=b"iceberg-membership-archive/v1:".to_vec();
    id.extend(write.commitment()?);
    source_key(generation,32,&id)
}
pub fn native_prior_policy_key(generation: u64, digest: [u8; 32]) -> Result<Vec<u8>, CodecError> {
    crate::source::session::require_hash(&digest)?;
    let mut id = b"native-prior-policy/v1:".to_vec();
    id.extend(digest);
    source_key(generation, 32, &id)
}
pub fn native_fresh_origin_key(generation:u64)->Result<Vec<u8>,CodecError>{source_key(generation,32,b"native-origin-fresh-allocation/v1")}
pub fn native_origin_inspection_key(generation: u64) -> Result<Vec<u8>, CodecError> { source_key(generation, 32, b"native-origin-inspection/v1") }
pub fn native_global_name_custody_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    source_key(generation, 32, &[10])
}
pub fn original_reservation_key(
    generation: u64,
    fingerprint: &Hash,
) -> Result<Vec<u8>, CodecError> {
    nonzero(fingerprint)?;
    source_key(generation, 32, fingerprint)
}
pub fn original_stage_seal_key(generation: u64, fingerprint: &Hash) -> Result<Vec<u8>, CodecError> {
    nonzero(fingerprint)?;
    let mut identity = vec![1];
    identity.extend(fingerprint);
    source_key(generation, 32, &identity)
}
pub fn original_stage_key(generation: u64, fingerprint: &Hash) -> Result<Vec<u8>, CodecError> {
    nonzero(fingerprint)?;
    let mut identity = vec![2];
    identity.extend(fingerprint);
    source_key(generation, 32, &identity)
}
pub fn original_stage_slot_key(
    generation: u64,
    fingerprint: &Hash,
    ordinal: u16,
) -> Result<Vec<u8>, CodecError> {
    nonzero(fingerprint)?;
    if usize::from(ordinal) > crate::source::stage::MAX_PREFIX {
        return Err(CodecError::Bounds);
    }
    let mut identity = vec![3];
    identity.extend(fingerprint);
    identity.extend(ordinal.to_be_bytes());
    source_key(generation, 32, &identity)
}
pub fn original_source_qualification_key(
    generation: u64,
    stable_scope: &Hash,
) -> Result<Vec<u8>, CodecError> {
    nonzero(stable_scope)?;
    let mut identity = vec![4];
    identity.extend(stable_scope);
    source_key(generation, 32, &identity)
}
pub fn original_stage_input_frame_key(
    generation: u64,
    fingerprint: &Hash,
) -> Result<Vec<u8>, CodecError> {
    nonzero(fingerprint)?;
    let mut id = vec![5];
    id.extend(fingerprint);
    source_key(generation, 32, &id)
}
pub fn original_frame_transfer_key(
    generation: u64,
    fingerprint: &Hash,
) -> Result<Vec<u8>, CodecError> {
    nonzero(fingerprint)?;
    let mut id = vec![6];
    id.extend(fingerprint);
    source_key(generation, 32, &id)
}
pub fn ordinary_native_admission_key(generation:u64,execution_id:&str)->Result<Vec<u8>,CodecError>{
    let mut k=b"ordinary-native-redo/v1/".to_vec();string(&mut k,execution_id)?;source_key(generation,32,&k)
}
pub fn materialization_native_admission_key(generation:u64,execution_id:&str)->Result<Vec<u8>,CodecError>{
    let mut k=b"materialization-native-redo/v1/".to_vec();string(&mut k,execution_id)?;source_key(generation,32,&k)
}
pub fn original_journal_key(generation: u64, execution_id: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = Vec::new();
    string(&mut p, execution_id)?;
    source_key(generation, 33, &p)
}
pub fn original_task_plan_key(generation: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = vec![1];
    string(&mut p, execution)?;
    source_key(generation, 33, &p)
}
pub fn original_task_key(
    generation: u64,
    execution: &str,
    task: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut p = vec![2];
    string(&mut p, execution)?;
    string(&mut p, task)?;
    source_key(generation, 33, &p)
}
pub fn original_task_partition_key(
    generation: u64,
    execution: &str,
    stage: i32,
    partition: i32,
) -> Result<Vec<u8>, CodecError> {
    if stage < 0 || partition < 0 {
        return Err(CodecError::Bounds);
    }
    let mut p = vec![3];
    string(&mut p, execution)?;
    p.extend(stage.to_be_bytes());
    p.extend(partition.to_be_bytes());
    source_key(generation, 33, &p)
}
pub fn original_task_frame_key(
    generation: u64,
    execution: &str,
    role: &crate::source::task::TaskFrameRole,
) -> Result<Vec<u8>, CodecError> {
    let mut p = vec![4];
    string(&mut p, execution)?;
    p.push(role.tag());
    if let Some((_, _, task)) = role.task() {
        string(&mut p, task)?;
    }
    source_key(generation, 33, &p)
}
fn source_key(generation: u64, tag: u8, id: &[u8]) -> Result<Vec<u8>, CodecError> {
    let mut p = crate::state::generation_prefix(generation)?;
    p.extend([tag, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut p, id)?;
    Ok(p)
}
impl SourceCell {
    /// Physical identity shared by native Lance tables. Readers still select the concrete head.
    pub fn lance_identity(&self) -> Option<&SourceIdentity> {
        match self {
            Self::Head(head) => Some(&head.source),
            Self::EventHead(head) => Some(&head.source),
            _ => None,
        }
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Head(v) => source_head_key(generation, &v.source),
            Self::EventHead(v) => source_head_key(generation, &v.source),
            Self::IcebergHead(v) => source_head_identity_key(
                generation,
                &v.identity.table,
                &v.identity.deployment_incarnation,
            ),
            Self::PaimonHead(v) => source_head_identity_key(
                generation,
                &v.identity.table,
                &v.identity.deployment_incarnation,
            ),
            Self::NativeNameIndex(v) => native_name_index_key(generation, v),
            Self::ManagedFormatJournal(v) => {
                original_journal_key(generation, &v.write.owner.execution_id)
            }
            Self::IcebergUuid(v) => v.uuid_key(generation),
            Self::IcebergRoot(v) => v.root_key(generation),
            Self::ManagedIcebergNamespace(v) => crate::managed::iceberg::namespace_key(
                generation,
                &v.tenant,
                &v.catalog,
                &v.catalog_incarnation,
                &v.namespace,
            ),
            Self::IcebergCreateSeedSlot(v) => Ok(v.seed.slots(generation)?.execution),
            Self::IcebergCreateSeedClaim(v) => v.key(generation),
            Self::IcebergMembershipArchive(v) => v.key(generation),
            Self::NativeOriginInspection(_) => native_origin_inspection_key(generation),
            Self::OrdinaryNativeAdmission(v)=>ordinary_native_admission_key(generation,&v.request.owner.write.owner.execution_id),
            Self::PrivateNativeAdmission(v)=>materialization_native_admission_key(generation,&v.request.original.owner.execution_id),
            Self::NativePriorPolicy(row) => native_prior_policy_key(generation, row.policy.body.commitment()?),
            Self::NativeFreshOrigin(_) => native_fresh_origin_key(generation),
            Self::OrdinaryIcebergAppendSlot(v) => v.slot.key(generation),
            Self::OrdinaryIcebergAppendClaim(v) => v.claim_key(generation),
            Self::OrdinaryIcebergPositiveHistory(v) => v.key(generation),
            Self::OrdinaryIcebergFirstHistory(v) => v.key(generation),
            Self::ManagedIcebergTable(v) => crate::managed::iceberg::table_key(
                generation,
                &v.tenant,
                &v.catalog,
                &v.catalog_incarnation,
                &v.namespace,
                &v.table,
            ),
            Self::NativeNameCustody(_) => native_global_name_custody_key(generation),
            Self::Reservation(v) => original_reservation_key(generation, &v.fingerprint),
            Self::Journal(v) => original_journal_key(generation, &v.execution_id),
            Self::Allocated(v) => original_reservation_key(generation, &v.fingerprint),
            Self::ObservedStage(v) => original_stage_seal_key(generation, &v.fingerprint),
            Self::Stage(v) => original_stage_key(generation, &v.fingerprint),
            Self::StageSlot(v) => original_stage_slot_key(generation, &v.fingerprint, v.ordinal),
            Self::SourceQualification(v) => {
                original_source_qualification_key(generation, &v.stable_scope()?)
            }
            Self::StageInputFrame(v) => original_stage_input_frame_key(generation, &v.fingerprint),
            Self::FrameTransfer(v) => original_frame_transfer_key(generation, &v.fingerprint),
            Self::TaskPlan(v) => original_task_plan_key(generation, &v.execution),
            Self::Task(v) => original_task_key(generation, &v.execution, &v.task_id),
            Self::TaskPartition(v) => {
                original_task_partition_key(generation, &v.execution, v.stage, v.partition)
            }
            Self::TaskFrame(v) => original_task_frame_key(generation, &v.owner.execution, &v.role),
            Self::Index(v) => crate::source::indexing::key(generation, &v.target),
            Self::Embedding(v) => v.key(generation),
            Self::AiModel(v) => v.key(generation),
            Self::ModelReference(v) => v.key(generation),
            Self::GeneratedPublication(v) => crate::source::generated::key(generation, &v.work),
            Self::GeneratedWork(v) => v.key(generation),
            Self::EventDispatch(v) => v.key(generation),
            Self::EventPublication(v) => v.key(generation),
            Self::EventSlot(v) => v.key(generation),
            Self::LancePublication(v) => v.key(generation),
            Self::LanceVersion(v) => v.key(generation),
            Self::BlobRetentionLive(v) => v.key(generation),
            Self::BlobRetentionOrigin(v) => v.key(generation),
            Self::BlobMetadataCustody(v) => v.key(generation),
            Self::BlobRetentionCoverage(v) => v.key(generation),
            Self::LanceOrdinarySlot(v) => v.key(generation),
            Self::LanceDeclaration(v) => v.key(generation),
            Self::LanceNamespace(v) => v.name.key(generation),
            Self::TrainingDataset(v) => v.key(generation),
            Self::FeatureCatalog(v) => v.key(generation),
            Self::StreamCheckpoint(v) => v.key(generation),
            Self::Stream(v) => v.key(generation),
            Self::StagePending(v) => v.key(generation),
            Self::StagePreparation(v) => v.key(generation),
            Self::StageCopyPage(v) => v.key(generation),
            Self::StageExpiration(v) => v.key(generation),
            Self::StageExact(v) => v.key(generation),
            Self::FileDirectory(v) => v.key(generation),
            Self::FileIdentity(v) => v.key(generation),
            Self::CopySource(v) => v.key(generation),
            Self::StageChild(v) => v.key(generation),
            Self::StageImport(v) => {
                crate::source::file::import::key(generation, &v.original.import_id)
            }
            Self::Cdc(v) => crate::source::cdc::key(generation, &v.owner.stream_id),
            Self::FileSpace(v) => crate::source::file::file_space_key(generation, &v.id),
            Self::FileSpaceName(v) => crate::source::file::file_space_name_key(
                generation,
                v.space_type,
                &v.catalog,
                &v.schema,
                &v.name,
            ),
            Self::External(v) => v.key(generation),
            Self::SnapshotRegistration(v) => v.key(generation),
            Self::SecurityAudit(v) => v.key(generation),
            Self::IndexBuild(v) => v.id.key(generation),
            Self::IndexArtifact(v) => v.key(generation),
            Self::IndexRebuildWork(work) => work.key(generation),
            Self::IndexNativeBinding(row) => row.key(generation),
            Self::IndexNativeDrop(row) => row.key(generation),
            Self::IndexNativeDropLocator(l)=>l.key(generation),
            Self::IndexNativeRetirement(row)=>row.key(generation),
            Self::IndexReference(row) => row.key(generation),
            Self::IndexReferenceAnchor(row)=>row.key(generation),
            Self::IndexPin(v) => v.key(generation),
            Self::IndexHistory(v) => v.key(generation),
            Self::IndexHead(v) => v.key(generation),
            Self::Generation(v) => v.key(generation),
            Self::CompactionPage(v) => v.key(generation),
            Self::PaimonPointer(v) => v.key(generation),
            Self::PaimonPublication(v) => v.key(generation),
            Self::TableMaintenance(v) => v.key(generation),
            Self::PaimonEvolution(v) => crate::source::paimon::evolution_key(generation, v.uuid),
            Self::LanceBlobReader(v) => v.key(generation),
            Self::LanceOfficialBtree(v) => v.key(generation),
            Self::LanceBlobReadControl(v) => v.key(generation),
            Self::PaimonReader(v) => v.key(generation),
            Self::PaimonQualityReader(v) => v.key(generation),
            Self::LanceQualityReader(v) => v.key(generation),
            Self::Paimon(v) => v.key(generation),
            Self::StorageProfile(v) => crate::source::file::storage_profile_key(
                generation,
                &v.definition.name,
                &v.incarnation_id,
                v.revision,
            ),
            Self::StorageProfileCurrent(v) => {
                crate::source::file::storage_profile_current_key(generation, &v.name)
            }
        }
    }
}

/// One original eager INSERT. The journal owner decodes the exact declaration
/// and permits one additional SELECT only for an authenticated Blob or FILE
/// input. Authorization of a retained source is rechecked at acceptance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceAcceptIntent {
    pub source: SourceIdentity,
    pub execution_scope_id: Vec<u8>,
    pub execution_id: String,
    pub principal: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fence: i64,
    pub coordinator_certificate_sha256: Hash,
    pub coordinator_enrollment_revision: u64,
    pub fingerprint: Hash,
    pub authorization_receipt_sha256: Hash,
    pub elected_fragments_sha256: Hash,
    pub seal_receipt_sha256: Hash,
    pub candidate_sha256: Hash,
    pub expected_base_head_revision: u64,
    pub expected_base_version: u64,
    pub genesis_sql: Option<Box<GenesisSqlPermit>>,
}
/// Compact foreground receipt. All other quality subject coordinates are derived from the exact source/owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GenesisSqlPermit {
    pub table_uuid: [u8; 16],
    pub acceptance: Hash,
    pub authorization_revision: u64,
    pub rule_revision: u64,
    pub quality: Option<crate::source::quality::WriteQualityProof>,
}
impl SourceAcceptIntent {
    pub fn genesis_query(&self) -> Result<crate::source::quality::WriteQualityQuery, CodecError> {
        use crate::source::quality::{QualityScope,QualityTarget,WriteQualityQuery};
        let sql=self.genesis_sql.as_ref().ok_or(CodecError::Kind)?;
        if self.expected_base_version.checked_add(1)!=Some(self.expected_base_head_revision) {return Err(CodecError::Inconsistent);}
        if self.source.table_uuid()? != sql.table_uuid {return Err(CodecError::Inconsistent)}
        let t=&self.source.table;
        let q=WriteQualityQuery {
            scope:QualityScope { target:QualityTarget {tenant:t.tenant.clone(),catalog:t.catalog.clone(),schema:t.schema.clone(),
                table:t.table.clone(),catalog_incarnation:self.source.deployment_incarnation.clone(),table_uuid:self.source.table_uuid()?},
                principal:self.principal.clone(),authorization_revision:sql.authorization_revision,catalog_revision:self.source.deployment_revision },
            owner:DdlExecutionOwner { execution_id:self.execution_id.clone(),owner_id:self.owner_id.clone(),owner_incarnation:self.owner_incarnation.clone(),
                fence:self.fence,coordinator_certificate_sha256:self.coordinator_certificate_sha256,coordinator_enrollment_revision:self.coordinator_enrollment_revision },
            acceptance_sha256:sql.acceptance,commit_fingerprint:self.fingerprint,expected_head_revision:self.expected_base_head_revision
        };
        q.statement_sha256()?; Ok(q)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        opaque(&self.execution_scope_id)?;
        if self.execution_scope_id != crate::root::directory::EXECUTION_OWNER_SCOPE
            || crate::state::execution_owner_scope(&self.execution_id)?
                != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.execution_scope_id)?;
        for s in [
            &self.execution_id,
            &self.principal,
            &self.owner_id,
            &self.owner_incarnation,
        ] {
            string(p, s)?;
        }
        if self.fence <= 0
            || self.coordinator_enrollment_revision == 0
            || self.expected_base_head_revision == 0
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.fence.to_be_bytes());
        nonzero(&self.coordinator_certificate_sha256)?;
        p.extend(self.coordinator_certificate_sha256);
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        for h in [
            &self.fingerprint,
            &self.authorization_receipt_sha256,
            &self.elected_fragments_sha256,
            &self.seal_receipt_sha256,
            &self.candidate_sha256,
        ] {
            nonzero(h)?;
            p.extend(h);
        }
        if let Some(sql) = &self.genesis_sql {
            self.genesis_query()?;
            // A legacy candidate always has a *positive* head revision. Reserve 0 for this explicit revision-1 SQL origin.
            p.extend(0u64.to_be_bytes());
            p.extend(self.expected_base_version.to_be_bytes());
            p.push(if self.expected_base_version==0 {1} else {2});
            p.extend(sql.table_uuid);
            p.extend(sql.acceptance);
            p.extend(sql.authorization_revision.to_be_bytes());
            p.extend(sql.rule_revision.to_be_bytes());
            match &sql.quality {
                None => p.push(0),
                Some(q) => {
                    if sql.rule_revision == 0 || q.applied_revision == 0 {return Err(CodecError::Bounds)}
                    p.push(1); nonzero(&q.event_sha256)?; p.extend(q.event_sha256);
                    p.extend(q.applied_revision.to_be_bytes()); nonzero(&q.content_sha256)?;
                    p.extend(q.content_sha256); nonzero(&q.source_sha256)?; p.extend(q.source_sha256);
                }
            }
        } else {
            p.extend(self.expected_base_head_revision.to_be_bytes());
            p.extend(self.expected_base_version.to_be_bytes());
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut v = Self {
            source: SourceIdentity::read(r)?,
            execution_scope_id: read_frame(r, 128)?,
            execution_id: read_string(r)?,
            principal: read_string(r)?,
            owner_id: read_string(r)?,
            owner_incarnation: read_string(r)?,
            fence: r.u64()? as i64,
            coordinator_certificate_sha256: hash(r)?,
            coordinator_enrollment_revision: r.u64()?,
            fingerprint: hash(r)?,
            authorization_receipt_sha256: hash(r)?,
            elected_fragments_sha256: hash(r)?,
            seal_receipt_sha256: hash(r)?,
            candidate_sha256: hash(r)?,
            expected_base_head_revision: r.u64()?,
            expected_base_version: r.u64()?,
            genesis_sql: None,
        };
        if v.expected_base_head_revision == 0 {
            if r.u8()? != (if v.expected_base_version==0 {1} else {2}) {return Err(CodecError::Kind)}
            v.expected_base_head_revision=v.expected_base_version.checked_add(1).ok_or(CodecError::Bounds)?;
            v.genesis_sql=Some(Box::new(GenesisSqlPermit {
                table_uuid:r.take(16)?.try_into().map_err(|_|CodecError::Truncated)?,
                acceptance:hash(r)?,authorization_revision:r.u64()?,rule_revision:r.u64()?,
                quality:match r.u8()? {0=>None,1=>Some(crate::source::quality::WriteQualityProof {
                    event_sha256:hash(r)?,applied_revision:r.u64()?,content_sha256:hash(r)?,source_sha256:hash(r)?
                }),_=>return Err(CodecError::NonCanonical)}
            }));
        }
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
/// Exact original QueryManager queryId is the same execution anchor ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DdlExecutionOwner {
    pub execution_id: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fence: i64,
    pub coordinator_certificate_sha256: Hash,
    pub coordinator_enrollment_revision: u64,
}
impl DdlExecutionOwner {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if crate::state::execution_owner_scope(&self.execution_id)?
            != crate::root::directory::EXECUTION_OWNER_SCOPE
            || self.fence <= 0
            || self.coordinator_enrollment_revision == 0
        {
            return Err(CodecError::Inconsistent);
        }
        for v in [&self.execution_id, &self.owner_id, &self.owner_incarnation] {
            string(p, v)?;
        }
        p.extend(self.fence.to_be_bytes());
        nonzero(&self.coordinator_certificate_sha256)?;
        p.extend(self.coordinator_certificate_sha256);
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            execution_id: read_string(r)?,
            owner_id: read_string(r)?,
            owner_incarnation: read_string(r)?,
            fence: r.u64()? as i64,
            coordinator_certificate_sha256: hash(r)?,
            coordinator_enrollment_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_query(&self, query: &[u8]) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.execution_id.as_bytes() != query {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
pub struct CurrentDdlOwner<'a> {
    pub identity: &'a DdlExecutionOwner,
    pub anchor: &'a AnchorState,
    pub execution_route: &'a MetaScopeRoute,
}
impl CurrentDdlOwner<'_> {
    pub fn require(
        &self,
        expected: &DdlExecutionOwner,
        route: &MetaScopeRoute,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        self.execution_route.validate()?;
        clock.validate()?;
        // The publication cut belongs to the persisted anchor. There is no
        // synthetic log index at this point in a selected owner check.
        self.anchor.validate_transition()?;
        let a = &self.anchor.anchor;
        if self.identity != expected
            || self.execution_route.scope_id != crate::root::directory::EXECUTION_OWNER_SCOPE
            || self.execution_route.cluster_incarnation != route.cluster_incarnation
            || self.execution_route.group_id != route.group_id
            || a.execution_id != expected.execution_id
            || a.owner_id != expected.owner_id
            || a.owner_incarnation != expected.owner_incarnation
            || a.fencing_token != expected.fence
            || clock < a.acquired_at
            || clock >= a.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevokeSourceIntent {
    pub owner: DdlExecutionOwner,
    pub table: TableIdentity,
    pub actor_principal: String,
    pub target_role: String,
    pub subject_attestation_sha256: Hash,
}
impl RevokeSourceIntent {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        self.table.append(p)?;
        string(p, &self.actor_principal)?;
        string(p, &self.target_role)?;
        nonzero(&self.subject_attestation_sha256)?;
        p.extend(self.subject_attestation_sha256);
        Ok(())
    }
    pub fn statement_sha256(&self, query: &[u8]) -> Result<Hash, CodecError> {
        self.owner.require_query(query)?;
        opaque(query)?;
        let mut p = b"PANGROVA-META-ORIGINAL-REVOKE-INSERT-RESTRICT-V17\0".to_vec();
        framed(&mut p, query)?;
        self.table.append(&mut p)?;
        string(&mut p, &self.actor_principal)?;
        string(&mut p, &self.target_role)?;
        Ok(Sha256::digest(p).into())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: DdlExecutionOwner::read(r)?,
            table: TableIdentity::read(r)?,
            actor_principal: read_string(r)?,
            target_role: read_string(r)?,
            subject_attestation_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceIntent {
    Accept(SourceAcceptIntent),
    RevokeInsertRestrict(RevokeSourceIntent),
    AttestSubject(SourceSubjectAttestation),
    SqlSession(SqlSessionIntent),
    FreezeQuery(FreezeQueryIntent),
    Catalog(CatalogMutationIntent),
    Prepare(crate::source::prepare::SourcePrepareIntent),
    Stage(crate::source::stage::state::SourceStageIntent),
    Task(crate::source::task::SourceTaskIntent),
    TaskFrame(crate::source::task::SourceTaskFrameIntent),
    Qualify(crate::source::qualification::InstallSourceQualification),
    QualifyCatalogConfig(crate::source::qualification::InstallCatalogConfigQualification),
    QualifyNativeProofPolicy(Box<crate::managed::origin::InstallNativeProofPolicy>),
    ManagedFormat(crate::managed::format::ManagedFormatIntent),
    Quality(Box<crate::source::quality::QualityIntent>),
    QualityResult(Box<crate::source::quality::QualityResultIntent>),
    QualityAudit(Box<crate::source::quality::QualityAuditIntent>),
    TenantMembership(Box<crate::source::tenant::MembershipIntent>),
    SecurityAudit(Box<crate::source::security_audit::AuditIntent>),
    IndexBuild(Box<crate::source::indexing::build::Intent>),
    IndexPublication(Box<crate::source::indexing::publication::Intent>),
    Generation(Box<crate::source::generation::Intent>),
    CompactionPage(Box<crate::source::compaction::Intent>),
    PaimonPublication(Box<crate::source::paimon::publication::Intent>),
    TableMaintenance(Box<crate::source::maintenance::Intent>),
    Index(Box<crate::source::indexing::Intent>),
    Embedding(Box<crate::source::embedding::Intent>),
    AiModel(Box<crate::source::ai_model::Intent>),
    EventPublication(Box<crate::source::event::publication::Command>),
    EventSlot(Box<crate::source::event::slot::Command>),
    LanceOrdinarySlot(Box<crate::source::ordinary::Command>),
    GeneratedPublication(Box<crate::source::generated::Intent>),
    LanceDeclaration(Box<crate::source::lance::Command>),
    LanceNamespace(Box<crate::source::lance::namespace::Intent>),
    TrainingDataset(Box<crate::source::training::Command>),
    FeatureCatalog(Box<crate::source::feature::Command>),
    StreamCheckpoint(Box<crate::source::stream::checkpoint::Freeze>),
    MaterializationSeed(Box<crate::source::materialization::SeedIntent>),
    MaterializationRefresh(Box<crate::source::materialization::Refresh>),
    IcebergCreateSeed(Box<crate::managed::iceberg::OrdinarySeedIntent>),
    OrdinaryIcebergAppend(Box<crate::managed::iceberg::OrdinaryAppendTransfer>),
    LanceProtectedRead(Box<crate::source::acl::LanceProtectedPolicy>),
    LanceBlobReader(Box<crate::source::lance::reader::Intent>),
    LanceOfficialBtree(Box<crate::source::lance::official_btree::claim::Command>),
    LanceBlobReadControl(Box<crate::source::lance::read_control::Intent>),
    PaimonReader(Box<crate::source::paimon::reader::ReaderIntent>),
    PaimonQualityReader(Box<crate::source::paimon::quality_reader::Intent>),
    LanceQualityReader(Box<crate::source::lance::quality_read::Intent>),
    MaterializationGc(Box<crate::source::materialization::gc::Command>),
    MaterializationReader(Box<crate::source::materialization::ReaderIntent>),
    MaterializationIntervalPreparation(Box<crate::source::materialization::IntervalPreparationIntent>),
    MaterializationModeChange(Box<crate::source::materialization::ModeChangeIntent>),
    Materialization(Box<crate::source::materialization::Intent>),
    Stream(Box<crate::source::stream::Intent>),
    StageImport(Box<crate::source::file::import::Request>),
    Cdc(Box<crate::source::cdc::Intent>),
    PaimonDropEmpty(Box<crate::source::paimon::retirement::DropEmpty>),
    PaimonDropPublished(Box<crate::source::paimon::retirement::DropPublished>),
    PaimonRename(Box<crate::source::paimon::retirement::Rename>),
    PaimonAddColumn(Box<crate::source::paimon::AddColumnIntent>),
    PaimonCreate(Box<crate::source::paimon::CreateIntent>),
    Privilege(Box<crate::source::acl::privilege::PrivilegeIntent>),
    LineageDelivery(Box<crate::source::lineage::LineageIntent>),
    Semantic(Box<crate::source::semantic::SemanticIntent>),
    ManagedIcebergCatalog(crate::managed::iceberg::ManagedIcebergCatalogIntent),
    FileSpace(Box<crate::source::file::FileSpaceIntent>),
    External(Box<crate::source::external::Intent>),
    DeclareSnapshot(Box<crate::source::file::declaration::DeclareSnapshotIntent>),
    StorageProfile(Box<crate::source::file::StorageProfileIntent>),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceAuthorityCommand {
    pub transport_actor: crate::source::transport::SourceTransportActor,
    pub route: MetaScopeRoute,
    pub operation_id: Vec<u8>,
    pub absolute_deadline: InstantValue,
    pub intent: SourceIntent,
    pub intent_sha256: Hash,
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
}
impl SourceIntent {
    /// The ordinary source API is shared by proposals and receipt lookup.
    /// Knowing how to decode a historical or signed intent does not establish
    /// the external custody required to execute it. Catalog qualification
    /// has a separate authenticated bootstrap entry.
    pub fn require_ordinary_authority(&self) -> Result<(), SourceAuthorityRejection> {
        match self {
            Self::QualifyNativeProofPolicy(i) if i.inspection_operation().is_ok_and(|v|v.is_some()) || i.install_operation().is_ok_and(|v|v.is_some()) => Ok(()),
            Self::ManagedFormat(i) if matches!(&i.action,crate::managed::format::ManagedFormatAction::AdmitOrdinary(_))=>Ok(()),
            Self::ManagedFormat(i) if matches!(&i.action,crate::managed::format::ManagedFormatAction::Control(_)|crate::managed::format::ManagedFormatAction::BoundEffect{..})=>Ok(()),
            Self::ManagedFormat(i) if matches!(&i.action,crate::managed::format::ManagedFormatAction::AdmitMaterialization(_))=>Ok(()),
            Self::ManagedFormat(_)
            | Self::QualifyNativeProofPolicy(_)
            | Self::QualifyCatalogConfig(_) => Err(SourceAuthorityRejection::Unsupported),
            Self::Accept(_)
            | Self::RevokeInsertRestrict(_)
            | Self::AttestSubject(_)
            | Self::SqlSession(_)
            | Self::FreezeQuery(_)
            | Self::Catalog(_)
            | Self::Prepare(_)
            | Self::Stage(_)
            | Self::Task(_)
            | Self::TaskFrame(_)
            | Self::Qualify(_)
            | Self::ManagedIcebergCatalog(_)
            | Self::FileSpace(_)
            | Self::Quality(_)
            | Self::QualityResult(_)
            | Self::QualityAudit(_)
            | Self::TenantMembership(_)
            | Self::SecurityAudit(_)
            | Self::IndexBuild(_)
            | Self::IndexPublication(_)
            | Self::Generation(_)
            | Self::CompactionPage(_)
            | Self::PaimonPublication(_)
            | Self::TableMaintenance(_)
            | Self::Index(_)
            | Self::Embedding(_)
            | Self::AiModel(_)
            | Self::EventPublication(_)
            | Self::EventSlot(_)
            | Self::LanceOrdinarySlot(_)
            | Self::GeneratedPublication(_)
            | Self::LanceDeclaration(_)
            | Self::LanceNamespace(_)
            | Self::TrainingDataset(_)
            | Self::FeatureCatalog(_)
            | Self::StreamCheckpoint(_)
            | Self::MaterializationSeed(_)
            | Self::MaterializationRefresh(_)
            | Self::IcebergCreateSeed(_)
            | Self::OrdinaryIcebergAppend(_)
            | Self::LanceProtectedRead(_)
            | Self::LanceBlobReader(_)
            | Self::LanceOfficialBtree(_)
            | Self::LanceBlobReadControl(_)
            | Self::PaimonReader(_)
            | Self::PaimonQualityReader(_)
            | Self::LanceQualityReader(_)
            | Self::MaterializationGc(_)
            | Self::MaterializationReader(_)
            | Self::MaterializationIntervalPreparation(_)
            | Self::MaterializationModeChange(_)
            | Self::Materialization(_)
            | Self::Stream(_)
            | Self::StageImport(_)
            | Self::Cdc(_)
            | Self::PaimonDropEmpty(_)
            | Self::PaimonDropPublished(_)
            | Self::PaimonRename(_)
            | Self::PaimonAddColumn(_)
            | Self::PaimonCreate(_)
            | Self::Privilege(_)
            | Self::LineageDelivery(_)
            | Self::Semantic(_)
            | Self::External(_)
            | Self::DeclareSnapshot(_)
            | Self::StorageProfile(_) => Ok(()),
        }
    }

    pub fn discriminator(&self) -> u16 {
        match self {
            SourceIntent::Accept(_) => 22,
            SourceIntent::RevokeInsertRestrict(_) => 23,
            SourceIntent::AttestSubject(_) => 24,
            SourceIntent::SqlSession(_) => 25,
            SourceIntent::FreezeQuery(_) => 26,
            SourceIntent::Catalog(_) => 27,
            SourceIntent::Prepare(_) => 28,
            SourceIntent::Stage(_) => 29,
            SourceIntent::Task(_) | SourceIntent::TaskFrame(_) => 30,
            SourceIntent::Qualify(_)
            | SourceIntent::QualifyCatalogConfig(_)
            | SourceIntent::QualifyNativeProofPolicy(_) => 31,
            SourceIntent::ManagedFormat(_) => 37,
            SourceIntent::Quality(_) => 44,
            SourceIntent::QualityResult(_) => 45,
            SourceIntent::QualityAudit(_) => 46,
            SourceIntent::TenantMembership(_) => 49,
            SourceIntent::SecurityAudit(_) => 52,
            SourceIntent::IndexBuild(_) => 79,
            SourceIntent::IndexPublication(_) => 95,
            SourceIntent::Generation(_) => 78,
            SourceIntent::CompactionPage(_) => 70,
            SourceIntent::PaimonPublication(_) => 74,
            SourceIntent::TableMaintenance(_) => 71,
            SourceIntent::Index(_) => 54,
            SourceIntent::Embedding(_) => 58,
            SourceIntent::AiModel(_) => 108,
            SourceIntent::EventPublication(_) => 68,
            SourceIntent::EventSlot(_) => 65,
            SourceIntent::LanceOrdinarySlot(_) => 67,
            SourceIntent::GeneratedPublication(_) => 69,
            SourceIntent::LanceDeclaration(_) => 72,
            SourceIntent::LanceNamespace(_) => 80,
            SourceIntent::TrainingDataset(_) => 75,
            SourceIntent::FeatureCatalog(_) => 76,
            SourceIntent::StreamCheckpoint(_) => 60,
            SourceIntent::MaterializationSeed(_) => 66,
            SourceIntent::MaterializationRefresh(_) => 63,
            SourceIntent::IcebergCreateSeed(_) => 97,
            SourceIntent::OrdinaryIcebergAppend(_) => 98,
            SourceIntent::LanceProtectedRead(_) => 100,
            SourceIntent::LanceBlobReader(_) => 101,
            SourceIntent::LanceOfficialBtree(_) => 107,
            SourceIntent::LanceBlobReadControl(_) => 102,
            SourceIntent::PaimonReader(_) => 99,
            SourceIntent::PaimonQualityReader(_) => 105,
            SourceIntent::LanceQualityReader(_) => 106,
            SourceIntent::MaterializationGc(_) => 109,
            SourceIntent::MaterializationReader(_) => 96,
            SourceIntent::MaterializationIntervalPreparation(_) => 103,
            SourceIntent::MaterializationModeChange(_) => 104,
            SourceIntent::Materialization(_) => 61,
            SourceIntent::Stream(_) => 56,
            SourceIntent::StageImport(_) => 64,
            SourceIntent::Cdc(_) => 51,
            SourceIntent::PaimonDropEmpty(_) => 110,
            SourceIntent::PaimonDropPublished(_) => 111,
            SourceIntent::PaimonRename(_) => 112,
            SourceIntent::PaimonAddColumn(_) => 59,
            SourceIntent::PaimonCreate(_) => 55,
            SourceIntent::Privilege(_) => 50,
            SourceIntent::LineageDelivery(_) => 48,
            SourceIntent::Semantic(_) => 43,
            SourceIntent::ManagedIcebergCatalog(_) => {
                crate::managed::iceberg::MANAGED_ICEBERG_INTENT_TAG
            }
            SourceIntent::FileSpace(_) => crate::source::file::FILE_SPACE_INTENT_TAG,
            SourceIntent::External(_) => 57,
            SourceIntent::DeclareSnapshot(_) => 53,
            SourceIntent::StorageProfile(_) => crate::source::file::STORAGE_PROFILE_INTENT_TAG,
        }
    }
    fn append_body(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            SourceIntent::Accept(i) => {
                i.append(p)?;
            }
            SourceIntent::RevokeInsertRestrict(i) => {
                i.append(p)?;
            }
            SourceIntent::AttestSubject(i) => {
                i.append(p)?;
            }
            SourceIntent::SqlSession(i) => {
                i.append(p)?;
            }
            SourceIntent::FreezeQuery(i) => {
                i.append(p)?;
            }
            SourceIntent::Catalog(i) => {
                i.append(p)?;
            }
            SourceIntent::Prepare(i) => {
                i.append(p)?;
            }
            SourceIntent::Stage(i) => {
                i.append(p)?;
            }
            SourceIntent::Task(i) => {
                p.push(1);
                i.append(p)?;
            }
            SourceIntent::TaskFrame(i) => {
                p.push(2);
                i.append(p)?;
            }
            SourceIntent::Qualify(i) => {
                p.push(1);
                i.append(p)?;
            }
            SourceIntent::QualifyCatalogConfig(i) => {
                p.push(2);
                i.append(p)?;
            }
            SourceIntent::QualifyNativeProofPolicy(i) => {
                p.push(3);
                i.append(p)?;
            }
            SourceIntent::ManagedFormat(i) => i.append(p)?,
            SourceIntent::Quality(i) => i.append(p)?,
            SourceIntent::QualityResult(i) => i.append(p)?,
            SourceIntent::QualityAudit(i) => i.append(p)?,
            SourceIntent::TenantMembership(i) => i.append(p)?,
            SourceIntent::SecurityAudit(i) => i.append(p)?,
            SourceIntent::IndexBuild(i) => i.append(p)?,
            SourceIntent::IndexPublication(i) => i.append(p)?,
            SourceIntent::Generation(i) => i.append(p)?,
            SourceIntent::CompactionPage(i) => i.append(p)?,
            SourceIntent::PaimonPublication(i) => i.append(p)?,
            SourceIntent::TableMaintenance(i) => i.append(p)?,
            SourceIntent::Index(i) => i.append(p)?,
            SourceIntent::Embedding(i) => i.append(p)?,
            SourceIntent::AiModel(i) => i.append(p)?,
            SourceIntent::EventPublication(i) => i.append(p)?,
            SourceIntent::EventSlot(i) => i.append(p)?,
            SourceIntent::LanceOrdinarySlot(i) => i.append(p)?,
            SourceIntent::GeneratedPublication(i) => i.append(p)?,
            SourceIntent::LanceDeclaration(i) => i.append(p)?,
            SourceIntent::LanceNamespace(i) => i.append(p)?,
            SourceIntent::TrainingDataset(i) => i.append(p)?,
            SourceIntent::FeatureCatalog(i) => i.append(p)?,
            SourceIntent::StreamCheckpoint(i) => i.append(p)?,
            SourceIntent::MaterializationSeed(i) => i.append(p)?,
            SourceIntent::MaterializationRefresh(i) => i.append(p)?,
            SourceIntent::IcebergCreateSeed(i) => i.append(p)?,
            SourceIntent::OrdinaryIcebergAppend(i) => { p.push(1);i.append(p)?; }
            SourceIntent::LanceProtectedRead(i) => i.append(p)?,
            SourceIntent::LanceBlobReader(i) => i.append(p)?,
            SourceIntent::LanceOfficialBtree(i) => i.append(p)?,
            SourceIntent::LanceBlobReadControl(i) => i.append(p)?,
            SourceIntent::PaimonReader(i) => i.append(p)?,
            SourceIntent::PaimonQualityReader(i) => i.append(p)?,
            SourceIntent::LanceQualityReader(i) => i.append(p)?,
            SourceIntent::MaterializationGc(i) => i.append(p)?,
            SourceIntent::MaterializationReader(i) => i.append(p)?,
            SourceIntent::MaterializationIntervalPreparation(i)=>i.append(p)?,
            SourceIntent::MaterializationModeChange(i)=>i.append(p)?,
            SourceIntent::Materialization(i) => i.append(p)?,
            SourceIntent::Stream(i) => i.append(p)?,
            SourceIntent::StageImport(i) => i.append(p)?,
            SourceIntent::Cdc(i) => i.append(p)?,
            SourceIntent::PaimonDropEmpty(i) => i.append(p)?,
            SourceIntent::PaimonDropPublished(i) => i.append(p)?,
            SourceIntent::PaimonRename(i) => i.append(p)?,
            SourceIntent::PaimonAddColumn(i) => i.append(p)?,
            SourceIntent::PaimonCreate(i) => i.append(p)?,
            SourceIntent::Privilege(i) => i.append(p)?,
            SourceIntent::LineageDelivery(i) => i.append(p)?,
            SourceIntent::Semantic(i) => i.append(p)?,
            SourceIntent::ManagedIcebergCatalog(i) => i.append(p)?,
            SourceIntent::FileSpace(i) => {
                i.append(p)?;
            }
            SourceIntent::External(i) => i.append(p)?,
            SourceIntent::DeclareSnapshot(i) => i.append(p)?,
            SourceIntent::StorageProfile(i) => {
                i.append(p)?;
            }
        }
        Ok(())
    }
    fn read_body(tag: u8, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let intent = match tag {
            22 => SourceIntent::Accept(SourceAcceptIntent::read(r)?),
            23 => SourceIntent::RevokeInsertRestrict(RevokeSourceIntent::read(r)?),
            24 => SourceIntent::AttestSubject(SourceSubjectAttestation::read(r)?),
            25 => SourceIntent::SqlSession(SqlSessionIntent::read(r)?),
            26 => SourceIntent::FreezeQuery(FreezeQueryIntent::read(r)?),
            27 => SourceIntent::Catalog(CatalogMutationIntent::read(r)?),
            28 => SourceIntent::Prepare(crate::source::prepare::SourcePrepareIntent::read(r)?),
            29 => SourceIntent::Stage(crate::source::stage::state::SourceStageIntent::read(r)?),
            30 => match r.u8()? {
                1 => SourceIntent::Task(crate::source::task::SourceTaskIntent::read(r)?),
                2 => SourceIntent::TaskFrame(crate::source::task::SourceTaskFrameIntent::read(r)?),
                _ => return Err(CodecError::Kind),
            },
            37 => {
                SourceIntent::ManagedFormat(crate::managed::format::ManagedFormatIntent::read(r)?)
            }
            41 => SourceIntent::FileSpace(Box::new(crate::source::file::FileSpaceIntent::read(r)?)),
            44 => SourceIntent::Quality(Box::new(crate::source::quality::QualityIntent::read(r)?)),
            49 => SourceIntent::TenantMembership(Box::new(
                crate::source::tenant::MembershipIntent::read(r)?,
            )),
            52 => SourceIntent::SecurityAudit(Box::new(
                crate::source::security_audit::AuditIntent::read(r)?,
            )),
            74 => SourceIntent::PaimonPublication(Box::new(crate::source::paimon::publication::Intent::read(r)?)),
            71 => SourceIntent::TableMaintenance(Box::new(crate::source::maintenance::Intent::read(r)?)),
            79 => SourceIntent::IndexBuild(Box::new(crate::source::indexing::build::Intent::read(r)?)),
            95 => SourceIntent::IndexPublication(Box::new(crate::source::indexing::publication::Intent::read(r)?)),
            78 => SourceIntent::Generation(Box::new(crate::source::generation::Intent::read(r)?)),
            70 => {
                SourceIntent::CompactionPage(Box::new(crate::source::compaction::Intent::read(r)?))
            }
            54 => SourceIntent::Index(Box::new(crate::source::indexing::Intent::read(r)?)),
            58 => SourceIntent::Embedding(Box::new(crate::source::embedding::Intent::read(r)?)),
            108 => SourceIntent::AiModel(Box::new(crate::source::ai_model::Intent::read(r)?)),
            68 => SourceIntent::EventPublication(Box::new(
                crate::source::event::publication::Command::read(r)?,
            )),
            65 => SourceIntent::EventSlot(Box::new(crate::source::event::slot::Command::read(r)?)),
            67 => SourceIntent::LanceOrdinarySlot(Box::new(
                crate::source::ordinary::Command::read(r)?,
            )),
            69 => SourceIntent::GeneratedPublication(Box::new(
                crate::source::generated::Intent::read(r)?,
            )),
            72 => SourceIntent::LanceDeclaration(Box::new(crate::source::lance::Command::read(r)?)),
            80 => SourceIntent::LanceNamespace(Box::new(crate::source::lance::namespace::Intent::read(r)?)),
            75 => SourceIntent::TrainingDataset(Box::new(crate::source::training::Command::read(r)?)),
            76 => SourceIntent::FeatureCatalog(Box::new(crate::source::feature::Command::read(r)?)),
            60 => SourceIntent::StreamCheckpoint(Box::new(
                crate::source::stream::checkpoint::Freeze::read(r)?,
            )),
            66 => SourceIntent::MaterializationSeed(Box::new(
                crate::source::materialization::SeedIntent::read(r)?,
            )),
            63 => SourceIntent::MaterializationRefresh(Box::new(
                crate::source::materialization::Refresh::read(r)?,
            )),
            97 => SourceIntent::IcebergCreateSeed(Box::new(crate::managed::iceberg::OrdinarySeedIntent::read(r)?)),
            98 if r.u8()? == 1 => SourceIntent::OrdinaryIcebergAppend(Box::new(crate::managed::iceberg::OrdinaryAppendTransfer::read(r)?)),
            100 => SourceIntent::LanceProtectedRead(Box::new(crate::source::acl::LanceProtectedPolicy::read(r)?)),
            101 => SourceIntent::LanceBlobReader(Box::new(crate::source::lance::reader::Intent::read(r)?)),
            107 => SourceIntent::LanceOfficialBtree(Box::new(crate::source::lance::official_btree::claim::Command::read(r)?)),
            102 => SourceIntent::LanceBlobReadControl(Box::new(crate::source::lance::read_control::Intent::read(r)?)),
            99 => SourceIntent::PaimonReader(Box::new(crate::source::paimon::reader::ReaderIntent::read(r)?)),
            105 => SourceIntent::PaimonQualityReader(Box::new(crate::source::paimon::quality_reader::Intent::read(r)?)),
            106 => SourceIntent::LanceQualityReader(Box::new(crate::source::lance::quality_read::Intent::read(r)?)),
            103=>SourceIntent::MaterializationIntervalPreparation(Box::new(crate::source::materialization::IntervalPreparationIntent::read(r)?)),
            104=>SourceIntent::MaterializationModeChange(Box::new(crate::source::materialization::ModeChangeIntent::read(r)?)),
            109 => SourceIntent::MaterializationGc(Box::new(crate::source::materialization::gc::Command::read(r)?)),
            96 => SourceIntent::MaterializationReader(Box::new(
                crate::source::materialization::ReaderIntent::read(r)?,
            )),
            61 => SourceIntent::Materialization(Box::new(
                crate::source::materialization::Intent::read(r)?,
            )),
            56 => SourceIntent::Stream(Box::new(crate::source::stream::Intent::read(r)?)),
            64 => {
                SourceIntent::StageImport(Box::new(crate::source::file::import::Request::read(r)?))
            }
            51 => SourceIntent::Cdc(Box::new(crate::source::cdc::Intent::read(r)?)),
            110 => SourceIntent::PaimonDropEmpty(Box::new(crate::source::paimon::retirement::DropEmpty::read(r)?)),
            111 => SourceIntent::PaimonDropPublished(Box::new(crate::source::paimon::retirement::DropPublished::read(r)?)),
            112 => SourceIntent::PaimonRename(Box::new(crate::source::paimon::retirement::Rename::read(r)?)),
            59 => SourceIntent::PaimonAddColumn(Box::new(
                crate::source::paimon::AddColumnIntent::read(r)?,
            )),
            55 => {
                SourceIntent::PaimonCreate(Box::new(crate::source::paimon::CreateIntent::read(r)?))
            }
            50 => SourceIntent::Privilege(Box::new(
                crate::source::acl::privilege::PrivilegeIntent::read(r)?,
            )),
            48 => SourceIntent::LineageDelivery(Box::new(
                crate::source::lineage::LineageIntent::read(r)?,
            )),
            46 => SourceIntent::QualityAudit(Box::new(
                crate::source::quality::QualityAuditIntent::read(r)?,
            )),
            45 => SourceIntent::QualityResult(Box::new(
                crate::source::quality::QualityResultIntent::read(r)?,
            )),
            43 => {
                SourceIntent::Semantic(Box::new(crate::source::semantic::SemanticIntent::read(r)?))
            }
            57 => SourceIntent::External(Box::new(crate::source::external::Intent::read(r)?)),
            53 => SourceIntent::DeclareSnapshot(Box::new(
                crate::source::file::declaration::DeclareSnapshotIntent::read(r)?,
            )),
            42 => SourceIntent::StorageProfile(Box::new(
                crate::source::file::StorageProfileIntent::read(r)?,
            )),
            40 => SourceIntent::ManagedIcebergCatalog(
                crate::managed::iceberg::ManagedIcebergCatalogIntent::read(r)?,
            ),
            31 => match r.u8()? {
                1 => SourceIntent::Qualify(
                    crate::source::qualification::InstallSourceQualification::read(r)?,
                ),
                2 => SourceIntent::QualifyCatalogConfig(
                    crate::source::qualification::InstallCatalogConfigQualification::read(r)?,
                ),
                3 => SourceIntent::QualifyNativeProofPolicy(read_large_native_owner(r, |r| {
                    crate::managed::origin::InstallNativeProofPolicy::read(r)
                })?),
                _ => return Err(CodecError::Kind),
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(intent)
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append_body(&mut p)?;
        if p.len() > MAX_SOURCE_COMMAND_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_body(discriminator: u16, bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > MAX_SOURCE_COMMAND_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let v = Self::read_body(
            u8::try_from(discriminator).map_err(|_| CodecError::Kind)?,
            &mut r,
        )?;
        r.finish()?;
        if v.encode_body()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_outcome(&self, outcome: &SourceOutcome) -> Result<(), CodecError> {
        use crate::source::prepare::SourcePrepareAction;
        use crate::source::session::SqlSessionMutation;
        let valid = match (self, outcome) {
            (Self::Accept(_), SourceOutcome::Accepted { .. })
            | (Self::RevokeInsertRestrict(_), SourceOutcome::RevokedInsert { .. })
            | (Self::AttestSubject(_), SourceOutcome::SubjectAttested { .. })
            | (Self::FreezeQuery(_), SourceOutcome::QueryFrozen { .. })
            | (Self::Qualify(_), SourceOutcome::Qualified { .. })
            | (Self::QualifyCatalogConfig(_), SourceOutcome::CatalogConfigQualified { .. }) => true,
            (
                Self::SqlSession(i),
                SourceOutcome::SqlSession {
                    session_id,
                    revision,
                    properties,
                    assigned_property_rank,
                    closed,
                    ..
                },
            ) => match &i.mutation {
                SqlSessionMutation::Open { .. } => {
                    !*closed && *revision == 0 && assigned_property_rank.is_none()
                }
                SqlSessionMutation::Set {
                    session_id: expected,
                    expected_revision,
                    property,
                    ..
                } => {
                    session_id == expected
                        && expected_revision.checked_add(1) == Some(*revision)
                        && assigned_property_rank
                            .is_some_and(|rank| properties.by_rank(rank) == Ok(property))
                        && !*closed
                }
                SqlSessionMutation::Close {
                    session_id: expected,
                } => session_id == expected && *closed && assigned_property_rank.is_none(),
            },
            (Self::Catalog(i), SourceOutcome::CatalogConfigProgress { action, phase, .. }) => {
                i.action.number() == *action && action == phase && (1..=4).contains(action)
            }
            (
                Self::Catalog(i),
                SourceOutcome::CatalogChanged {
                    descriptor_sha256: Some(_),
                    revision,
                },
            ) => matches!(&i.action,CatalogMutation::Save(d) if d.projection.revision==*revision),
            (Self::Catalog(i), SourceOutcome::CatalogChanged { descriptor_sha256: None, revision }) =>
                matches!(&i.action, CatalogMutation::Drop {revision: expected, ..} if revision == expected),
            (Self::Prepare(i), SourceOutcome::SourceAllocated { .. }) => {
                matches!(i.action, SourcePrepareAction::Allocate)
            }
            (Self::Prepare(i), SourceOutcome::SourcePrepared { .. }) => {
                matches!(i.action, SourcePrepareAction::Seal { .. } | SourcePrepareAction::SealGenesisObservation {..})
            }
            (
                Self::Stage(i),
                SourceOutcome::StageProgress {
                    action, ordinal, ..
                },
            ) => *action == i.action.tag() && *ordinal == i.action.ordinal(),
            (Self::Task(i), SourceOutcome::TaskProgress { action, .. }) => *action == i.tag(),
            (Self::TaskFrame(i), SourceOutcome::TaskProgress { action, .. }) => *action == i.tag(),
            (
                Self::QualifyNativeProofPolicy(i),
                SourceOutcome::NativeProofPolicyQualified {
                    policy_sha256,
                    exclusive_namespace_sha256,
                    ..
                },
            ) => {
                i.inspection_operation()?.is_none() && i.qualification.body.commitment()? == *policy_sha256
                    && i.qualification.body.exclusive_namespace_sha256
                        == *exclusive_namespace_sha256
            }
            (
                Self::ManagedFormat(i),
                SourceOutcome::ManagedFormat {
                    format,
                    action,
                    effect_state_sha256,
                    ..
                },
            ) => {
                *format == i.write.format
                    && *action == i.action_tag()
                    && effect_state_sha256.is_some()
                        == matches!(
                            &i.action,
                            crate::managed::format::ManagedFormatAction::SlotEffect(_)|crate::managed::format::ManagedFormatAction::BoundEffect{..}
                        )
            }
            (
                Self::FileSpace(i),
                SourceOutcome::FileSpace {
                    action,
                    space,
                    changed,
                },
            ) => crate::source::file::require_file_space_outcome(
                &i.action,
                *action,
                space.as_deref(),
                *changed,
            )
            .is_ok(),
            (Self::External(i), SourceOutcome::External(v)) => i.outcome().ok().as_ref() == Some(v),
            (Self::DeclareSnapshot(i), SourceOutcome::SnapshotRegistration(v, _)) => {
                i.snapshot == v.snapshot
            }
            (
                Self::StorageProfile(i),
                SourceOutcome::StorageProfile {
                    action,
                    profile,
                    changed,
                },
            ) => crate::source::file::require_storage_profile_outcome(
                &i.action,
                *action,
                profile.as_deref(),
                *changed,
            )
            .is_ok(),
            (Self::Quality(i), SourceOutcome::Quality(o)) => i.matches_outcome(o),
            (Self::QualityResult(i), SourceOutcome::QualityResult(o)) => i.matches_outcome(o),
            (Self::QualityAudit(i), SourceOutcome::QualityAudit(o)) => i.matches_outcome(o),
            (Self::TenantMembership(i), SourceOutcome::TenantMembership(o)) => i.matches_outcome(o),
            (Self::SecurityAudit(i), SourceOutcome::SecurityAudit(d)) => i.event.digest()? == *d,
            (Self::IndexBuild(i), SourceOutcome::IndexBuild(o)) => {
                i.digest()? == o.operation && crate::source::indexing::build::receipt_shape(i.opcode(),o.accepted,o.heartbeat.is_some())
            }
            (Self::IndexPublication(i), SourceOutcome::IndexPublication(d)) => i.digest()? == *d,
            (Self::Generation(i), SourceOutcome::Generation(d)) => i.digest()? == *d,
            (Self::CompactionPage(i), SourceOutcome::CompactionPage(d)) => i.digest()? == *d,
            (Self::PaimonPublication(i), SourceOutcome::PaimonPublication(d)) => i.digest()? == *d,
            (Self::TableMaintenance(i), SourceOutcome::TableMaintenance(d)) => i.digest()? == *d,
            (Self::Index(i), SourceOutcome::Index(o)) => &i.outcome() == o,
            (Self::Embedding(i), SourceOutcome::Embedding(d)) => i.model.digest()? == *d,
            (Self::AiModel(i), SourceOutcome::AiModel(d)) => i.model.digest()? == *d,
            (Self::EventPublication(i), SourceOutcome::EventPublication(o)) => {
                i.operation_id()? == *o
            }
            (Self::EventSlot(i), SourceOutcome::EventSlot(o)) => i.operation_id()? == *o,
            (Self::LanceOrdinarySlot(i), SourceOutcome::LanceOrdinarySlot(o)) => {
                i.operation_id()? == *o
            }
            (Self::GeneratedPublication(i), SourceOutcome::GeneratedPublication(o)) => {
                i.operation_id()? == *o
            }
            (Self::TrainingDataset(i), SourceOutcome::TrainingDataset(o)) => i.operation_id()? == *o,
            (Self::FeatureCatalog(i), SourceOutcome::FeatureCatalog(o)) => i.operation_id()? == *o,
            (Self::LanceDeclaration(i), SourceOutcome::LanceDeclaration(o)) => {
                i.operation_id()? == *o
            }
            (Self::LanceNamespace(i), SourceOutcome::LanceNamespace(o)) => {
                i.operation_id()? == *o
            }
            (Self::StreamCheckpoint(i), SourceOutcome::StreamCheckpoint(o)) => {
                i.operation_id()? == *o
            }
            (Self::MaterializationSeed(i), SourceOutcome::Materialization(o)) => {
                i.matches_outcome(o)
            }
            (Self::MaterializationRefresh(i), SourceOutcome::MaterializationRefresh(o)) => {
                i.operation_id()? == *o
            }
            (Self::IcebergCreateSeed(i), SourceOutcome::IcebergCreateSeed(o)) => i.operation_id()? == *o,
            (Self::QualifyNativeProofPolicy(i), SourceOutcome::NativeOriginInspection(o)) => i.inspection_operation()? == Some(*o),
            (Self::OrdinaryIcebergAppend(i), SourceOutcome::OrdinaryIcebergAppend(o)) => i.operation_id()? == *o,
            (Self::LanceProtectedRead(i), SourceOutcome::LanceProtectedRead(o)) => i.digest()? == *o,
            (Self::LanceBlobReader(i),SourceOutcome::LanceBlobReader(o)) => i.digest()?==o.0 && o.1!=[0;32],
            (Self::LanceOfficialBtree(i), SourceOutcome::LanceOfficialBtree(o)) => i.digest()? == o.0 && o.1 != [0; 32],
            (Self::LanceBlobReadControl(i),SourceOutcome::LanceBlobReadControl(o)) => i.digest()?==o.0 && i.ticket.digest()?==o.1,
            (Self::PaimonReader(i), SourceOutcome::PaimonReader(o)) => i.digest()? == o.0 && o.1 != [0; 32],
            (Self::PaimonQualityReader(i), SourceOutcome::PaimonQualityReader(o)) => i.digest()? == o.0 && o.1 != [0; 32],
            (Self::LanceQualityReader(i), SourceOutcome::LanceQualityReader(o)) => i.digest()? == o.0 && o.1 != [0; 32],
            (Self::MaterializationIntervalPreparation(i),SourceOutcome::MaterializationIntervalPreparation(o))=>i.digest()?==*o,
            (Self::MaterializationModeChange(i),SourceOutcome::MaterializationModeChange(o))=>i.original.matches_outcome(o),
            (Self::MaterializationGc(i), SourceOutcome::MaterializationGc(o)) => i.digest()? == *o,
            (Self::MaterializationReader(i), SourceOutcome::MaterializationReaderSelected(o)) => {
                o.require()?;i.digest()?==o.intent_sha256
            }
            (Self::MaterializationReader(i), SourceOutcome::MaterializationReader(o)) => {
                i.digest()? == *o
            }
            (Self::Materialization(i), SourceOutcome::Materialization(o)) => i.matches_outcome(o),
            (Self::Stream(i), SourceOutcome::Stream(o)) => i.matches_outcome(o),
            (Self::StageImport(i), SourceOutcome::StageImport(d)) => i.digest()? == *d,
            (Self::Cdc(i), SourceOutcome::Cdc(o)) => {
                i.owner.stream_id == o.stream_id && i.registration.is_some() == o.registered
            }
            (Self::PaimonDropEmpty(i), SourceOutcome::PaimonDropEmpty(d)) => i.statement_sha256()? == *d,
            (Self::PaimonDropPublished(i), SourceOutcome::PaimonDropPublished(d)) => i.statement_sha256()? == *d,
            (Self::PaimonRename(i), SourceOutcome::PaimonRename(d)) => i.statement_sha256()? == *d,
            (Self::PaimonAddColumn(i), SourceOutcome::PaimonAddColumn(d)) => {
                i.evolution.commitment()? == *d
            }
            (Self::PaimonCreate(i), SourceOutcome::PaimonCreate(d)) => {
                i.declaration.commitment()? == *d
            }
            (Self::Privilege(i), SourceOutcome::Privilege(o)) => i.matches_outcome(o),
            (Self::LineageDelivery(i), SourceOutcome::LineageDelivery(o)) => i.matches_outcome(o),
            (Self::Semantic(i), SourceOutcome::Semantic(o)) => i.matches_outcome(o),
            (Self::ManagedIcebergCatalog(i), SourceOutcome::ManagedIcebergCatalog(o)) => {
                i.matches_outcome(o)
            }
            _ => false,
        };
        if !valid {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn transport_subject(&self) -> (crate::root::directory::RootActorRole, Hash, Option<u64>) {
        use crate::root::directory::RootActorRole as Role;
        use crate::source::stage::state::SourceStageAction as Stage;
        use crate::source::task::SourceTaskAction as Task;
        match self {
            Self::Accept(i) => (
                Role::Coordinator,
                i.coordinator_certificate_sha256,
                Some(i.coordinator_enrollment_revision),
            ),
            Self::RevokeInsertRestrict(i) => (
                Role::Coordinator,
                i.owner.coordinator_certificate_sha256,
                Some(i.owner.coordinator_enrollment_revision),
            ),
            Self::AttestSubject(i) => (
                Role::AuthenticationIssuer,
                i.issuer_certificate_sha256,
                Some(i.issuer_enrollment_revision),
            ),
            Self::SqlSession(i) => (
                Role::AuthenticationIssuer,
                i.actor.issuer_certificate_sha256,
                Some(i.actor.enrollment_revision),
            ),
            Self::FreezeQuery(i) => (
                Role::AuthenticationIssuer,
                i.actor.issuer_certificate_sha256,
                Some(i.actor.enrollment_revision),
            ),
            Self::Catalog(i) => {
                if let Some(a) = i.action.actor() {
                    (
                        Role::CatalogConfigProvider,
                        a.certificate_sha256,
                        Some(a.enrollment_revision),
                    )
                } else {
                    (
                        Role::Coordinator,
                        i.owner.coordinator_certificate_sha256,
                        Some(i.owner.coordinator_enrollment_revision),
                    )
                }
            }
            Self::Prepare(i) => (
                Role::Coordinator,
                i.coordinator_certificate_sha256,
                Some(i.coordinator_enrollment_revision),
            ),
            Self::Stage(i) => {
                if i.action.is_frame()
                    || matches!(
                        i.action,
                        Stage::Issue(_) | Stage::Start { .. } | Stage::IssueObserver { .. }
                    )
                {
                    (
                        Role::Coordinator,
                        i.accepted_actor_certificate_sha256,
                        Some(i.write.coordinator_enrollment_revision),
                    )
                } else {
                    (Role::Worker, i.accepted_actor_certificate_sha256, None)
                }
            }
            Self::Task(i) => {
                if matches!(i.action, Task::Finish { .. } | Task::FinishOriginal { .. }) {
                    (Role::Worker, i.accepted_actor_certificate_sha256, None)
                } else {
                    (
                        Role::Coordinator,
                        i.accepted_actor_certificate_sha256,
                        Some(i.plan.coordinator_enrollment_revision),
                    )
                }
            }
            Self::TaskFrame(i) => (
                Role::Coordinator,
                i.accepted_actor_certificate_sha256,
                Some(i.owner.coordinator_enrollment_revision),
            ),
            Self::ManagedFormat(i) => match &i.action {
                crate::managed::format::ManagedFormatAction::Control(c)=>(Role::Coordinator,c.actor.certificate_sha256,Some(c.actor.enrollment_revision)),
                crate::managed::format::ManagedFormatAction::BoundEffect{effect,..}=>(Role::Coordinator,effect.provider().certificate_sha256,Some(effect.provider().enrollment_revision)),
                crate::managed::format::ManagedFormatAction::SlotEffect(e) => (
                    Role::Coordinator,
                    e.provider().certificate_sha256,
                    Some(e.provider().enrollment_revision),
                ),
                _ => (
                    Role::Coordinator,
                    i.write.owner.coordinator_certificate_sha256,
                    Some(i.write.owner.coordinator_enrollment_revision),
                ),
            },
            Self::Qualify(i) => (
                Role::Administrator,
                i.administrator_certificate_sha256,
                Some(i.administrator_enrollment_revision),
            ),
            Self::QualifyCatalogConfig(i) => (
                Role::Administrator,
                i.administrator_certificate_sha256,
                Some(i.administrator_enrollment_revision),
            ),
            Self::QualifyNativeProofPolicy(i) if matches!(i.action,crate::managed::origin::NativeProofPolicyInstallAction::WitnessOriginalBytes{..}|crate::managed::origin::NativeProofPolicyInstallAction::WitnessFreshAllocation(_)) => (Role::Coordinator,i.qualification.body.observer.certificate_sha256,Some(i.qualification.body.observer.enrollment_revision)),
            Self::QualifyNativeProofPolicy(i) => (
                Role::Administrator,
                i.administrator_certificate_sha256,
                Some(i.administrator_enrollment_revision),
            ),
            Self::FileSpace(i) => (
                Role::Coordinator,
                i.coordinator_certificate_sha256,
                Some(i.coordinator_enrollment_revision),
            ),
            Self::External(i) => (
                Role::Coordinator,
                i.owner.coordinator_certificate_sha256,
                Some(i.owner.coordinator_enrollment_revision),
            ),
            Self::DeclareSnapshot(i) => (
                Role::Coordinator,
                i.coordinator_certificate_sha256,
                Some(i.coordinator_enrollment_revision),
            ),
            Self::StorageProfile(i) => (
                Role::Coordinator,
                i.coordinator_certificate_sha256,
                Some(i.coordinator_enrollment_revision),
            ),
            Self::Quality(i) => i.transport_subject(),
            Self::QualityResult(i) => i.transport_subject(),
            Self::QualityAudit(i) => i.transport_subject(),
            Self::TenantMembership(i) => i.transport_subject(),
            Self::SecurityAudit(i) => i.transport_subject(),
            Self::IndexBuild(i) => i.transport_subject(),
            Self::IndexPublication(i) => i.transport_subject(),
            Self::Generation(i) => i.transport_subject(),
            Self::CompactionPage(i) => i.transport_subject(),
            Self::PaimonPublication(i) => i.transport_subject(),
            Self::TableMaintenance(i) => i.transport_subject(),
            Self::Index(i) => (
                Role::Coordinator,
                i.owner.coordinator_certificate_sha256,
                Some(i.owner.coordinator_enrollment_revision),
            ),
            Self::Embedding(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::AiModel(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::EventPublication(i) => {
                let owner = i.authority().owner;
                (Role::Coordinator, owner.coordinator_certificate_sha256,
                    Some(owner.coordinator_enrollment_revision))
            }
            Self::EventSlot(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::LanceOrdinarySlot(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::GeneratedPublication(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::LanceDeclaration(i) => i.transport_subject(),
            Self::LanceNamespace(i) => i.transport_subject(),
            Self::TrainingDataset(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::FeatureCatalog(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::StreamCheckpoint(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::MaterializationSeed(i) => (
                Role::Coordinator,
                i.seed.request.owner.coordinator_certificate_sha256,
                Some(i.seed.request.owner.coordinator_enrollment_revision),
            ),
            Self::IcebergCreateSeed(i) => (Role::Coordinator, i.seed.prepared.coordinator_certificate_sha256,
                i.seed.prepared.ddl_permit().map(|p| p.owner.coordinator_enrollment_revision)),
            Self::OrdinaryIcebergAppend(i) => (Role::Coordinator, i.slot.owner.write.owner.coordinator_certificate_sha256, Some(i.slot.owner.write.owner.coordinator_enrollment_revision)),
            Self::LanceProtectedRead(i) => i.transport_subject(),
            Self::LanceBlobReader(i) => i.transport_subject(),
            Self::LanceOfficialBtree(i) => i.transport_subject(),
            Self::LanceBlobReadControl(i) => i.transport_subject(),
            Self::PaimonReader(i) => i.transport_subject(),
            Self::PaimonQualityReader(i) => i.transport_subject(),
            Self::LanceQualityReader(i) => i.transport_subject(),
            Self::MaterializationGc(i) => i.transport_subject(),
            Self::MaterializationReader(i) => i.transport_subject(),
            Self::MaterializationIntervalPreparation(i)=>i.transport_subject(),
            Self::MaterializationModeChange(i)=>i.transport_subject(),
            Self::MaterializationRefresh(i) => (
                Role::Coordinator,
                i.request.owner.coordinator_certificate_sha256,
                Some(i.request.owner.coordinator_enrollment_revision),
            ),
            Self::Materialization(i) => i.transport_subject(),
            Self::Stream(i) => i.transport_subject(),
            Self::StageImport(i) => {
                let (certificate, enrollment) = i.issuer();
                (Role::Coordinator, certificate, Some(enrollment))
            }
            Self::Cdc(i) => (Role::Coordinator, i.certificate, Some(i.enrollment)),
            Self::PaimonDropEmpty(i) => i.transport_subject(),
            Self::PaimonDropPublished(i) => i.transport_subject(),
            Self::PaimonRename(i) => i.transport_subject(),
            Self::PaimonAddColumn(i) => i.transport_subject(),
            Self::PaimonCreate(i) => i.transport_subject(),
            Self::Privilege(i) => i.transport_subject(),
            Self::LineageDelivery(i) => i.transport_subject(),
            Self::Semantic(i) => i.transport_subject(),
            Self::ManagedIcebergCatalog(i) => {
                (Role::Coordinator, i.coordinator_certificate_sha256, None)
            }
        }
    }
}
/// Bounded canonical original SourceAuthority intent carrier for cold
/// admission. It carries the complete original typed intent for outcome and
/// policy validation while binding the exact stable original digest.
pub const MAX_SOURCE_INTENT_PREIMAGE_BYTES: usize =
    MAX_SOURCE_COMMAND_BYTES + 2 * 2 + 2 * 128 + 12 + 1;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceIntentPreimage {
    pub scope_id: Vec<u8>,
    pub operation_id: Vec<u8>,
    pub absolute_deadline: InstantValue,
    pub intent: SourceIntent,
}
impl SourceIntentPreimage {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        self.intent.encode_body()?;
        let mut p = Vec::new();
        framed(&mut p, &self.scope_id)?;
        framed(&mut p, &self.operation_id)?;
        self.absolute_deadline.append(&mut p);
        p.push(u8::try_from(self.intent.discriminator()).map_err(|_| CodecError::Kind)?);
        self.intent.append_body(&mut p)?;
        if p.len() > MAX_SOURCE_INTENT_PREIMAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > MAX_SOURCE_INTENT_PREIMAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let scope_id = read_frame(&mut r, 128)?;
        let operation_id = read_frame(&mut r, 128)?;
        let absolute_deadline = InstantValue::read(&mut r)?;
        let tag = r.u8()?;
        let body_len = r.rest.len();
        let body = r.take(body_len)?;
        r.finish()?;
        let intent = SourceIntent::decode_body(u16::from(tag), body)?;
        let v = Self {
            scope_id,
            operation_id,
            absolute_deadline,
            intent,
        };
        if v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        SourceAuthorityCommand::intent_digest(
            &self.scope_id,
            &self.operation_id,
            self.absolute_deadline,
            &self.intent,
        )
    }
}
impl SourceAuthorityCommand {
    pub fn discriminator(&self) -> u16 {
        self.intent.discriminator()
    }
    fn append_intent(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        framed(p, &self.route.scope_id)?;
        framed(p, &self.operation_id)?;
        self.absolute_deadline.append(p);
        p.push(u8::try_from(self.discriminator()).map_err(|_| CodecError::Kind)?);
        self.intent.append_body(p)?;
        Ok(())
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        Self::intent_digest(
            &self.route.scope_id,
            &self.operation_id,
            self.absolute_deadline,
            &self.intent,
        )
    }
    /// Exact stable digest of the original source intent preimage. The wire
    /// carrier encodes the complete original intent body; this digest uses the
    /// original SqlSession stable projection, never the wire carrier bytes.
    pub fn intent_digest(
        scope_id: &[u8],
        operation_id: &[u8],
        absolute_deadline: InstantValue,
        intent: &SourceIntent,
    ) -> Result<Hash, CodecError> {
        opaque(operation_id)?;
        let required_operation = match intent {
            SourceIntent::EventPublication(i) => Some(i.operation_id()?),
            SourceIntent::EventSlot(i) => Some(i.operation_id()?),
            SourceIntent::LanceOrdinarySlot(i) => Some(i.operation_id()?),
            SourceIntent::GeneratedPublication(i) => Some(i.operation_id()?),
            SourceIntent::PaimonPublication(i) => Some(i.digest()?.to_vec()),
            SourceIntent::TableMaintenance(i) => Some(i.digest()?.to_vec()),
            SourceIntent::LanceDeclaration(i) => Some(i.operation_id()?),
            SourceIntent::LanceNamespace(i) => Some(i.operation_id()?),
            SourceIntent::TrainingDataset(i) => Some(i.operation_id()?),
            SourceIntent::IndexBuild(i) => Some(i.digest()?.to_vec()),
            SourceIntent::IndexPublication(i) => Some(i.digest()?.to_vec()),
            SourceIntent::Generation(i) => Some(i.digest()?.to_vec()),
            SourceIntent::FeatureCatalog(i) => Some(i.operation_id()?),
            SourceIntent::StreamCheckpoint(i) => Some(i.operation_id()?),
            SourceIntent::MaterializationSeed(i) => Some(i.operation_id()?),
            SourceIntent::MaterializationRefresh(i) => Some(i.operation_id()?),
            SourceIntent::IcebergCreateSeed(i) => Some(i.operation_id()?.to_vec()),
            SourceIntent::ManagedFormat(i)=>match &i.action{
                crate::managed::format::ManagedFormatAction::AdmitOrdinary(o)=>Some(o.operation(&i.write)?.to_vec()),
                crate::managed::format::ManagedFormatAction::Control(c)=>Some(c.operation(&i.write)?.to_vec()),
                crate::managed::format::ManagedFormatAction::BoundEffect{original_admission,effect}=>Some(crate::managed::format::native_effect_operation(*original_admission,effect,&i.write)?.to_vec()),
                crate::managed::format::ManagedFormatAction::AdmitMaterialization(o)=>Some(o.operation(&i.write)?.to_vec()),
                _=>None,
            },
            SourceIntent::QualifyNativeProofPolicy(i) => i.inspection_operation()?.or(i.install_operation()?).map(|hash|hash.to_vec()),
            SourceIntent::OrdinaryIcebergAppend(i) => Some(i.operation_id()?.to_vec()),
            SourceIntent::LanceProtectedRead(i) => Some(i.operation_id()?),
            SourceIntent::LanceBlobReader(i) => Some(i.operation_id()?),
            SourceIntent::LanceOfficialBtree(i) => Some(i.operation_id()?),
            SourceIntent::LanceBlobReadControl(i) => Some(i.operation_id()?),
            SourceIntent::PaimonReader(i) => Some(i.operation_id()?),
            SourceIntent::PaimonQualityReader(i) => Some(i.operation_id()?),
            SourceIntent::LanceQualityReader(i) => Some(i.operation_id()?),
            SourceIntent::MaterializationGc(i) => Some(i.operation_id()?),
            SourceIntent::MaterializationReader(i) => Some(i.operation_id()?),
            SourceIntent::MaterializationIntervalPreparation(i)=>Some(i.operation_id()?),
            SourceIntent::MaterializationModeChange(i)=>Some(i.operation_id()?),
            SourceIntent::Materialization(i) => Some(i.operation_id()?),
            SourceIntent::Stream(i) => Some(i.operation_id()?),
            SourceIntent::Semantic(i) => Some(i.operation_id()?),
            SourceIntent::PaimonDropEmpty(i) => Some(i.operation_id()?),
            SourceIntent::PaimonDropPublished(i) => Some(i.operation_id()?),
            SourceIntent::PaimonRename(i) => Some(i.operation_id()?),
            SourceIntent::PaimonAddColumn(i) => Some(i.operation_id()?),
            SourceIntent::PaimonCreate(i) => Some(i.operation_id()?),
            SourceIntent::TenantMembership(i) => Some(i.operation_id()?),
            SourceIntent::Privilege(i) => Some(i.operation_id()?),
            SourceIntent::Index(i) => Some(i.operation_id()?),
            SourceIntent::External(i) => Some(i.operation_id()?),
            SourceIntent::Quality(i) => Some(i.operation_id()?),
            SourceIntent::QualityResult(i) => Some(i.operation_id()?),
            SourceIntent::QualityAudit(i) => Some(i.operation_id()),
            _ => None,
        };
        if required_operation.is_some_and(|id| operation_id != id) {
            return Err(CodecError::Inconsistent);
        }
        absolute_deadline.validate()?;
        let mut p = INTENT_DOMAIN.to_vec();
        framed(&mut p, scope_id)?;
        framed(&mut p, operation_id)?;
        absolute_deadline.append(&mut p);
        if let SourceIntent::SqlSession(i) = intent {
            p.push(25);
            i.append_stable(&mut p)?;
        } else {
            p.push(u8::try_from(intent.discriminator()).map_err(|_| CodecError::Kind)?);
            intent.append_body(&mut p)?;
        }
        Ok(Sha256::digest(p).into())
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        require_scope(&self.route)?;
        self.observed_at.validate()?;
        self.transport_actor.append(&mut Vec::new())?;
        let (role, cert, revision) = self.intent.transport_subject();
        if self.transport_actor.certificate_sha256 != cert
            || revision.is_some_and(|v| v != self.transport_actor.enrollment_revision)
            || self.transport_actor.registry_route.scope_id
                != crate::source::transport::registry_scope(&role)?
            || self.transport_actor.root_route.group_id != self.route.group_id
            || self.transport_actor.root_route.cluster_incarnation != self.route.cluster_incarnation
        {
            return Err(CodecError::Inconsistent);
        }

        if self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.observed_at >= self.absolute_deadline
            || self.digest()? != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        self.append_intent(&mut p)?;
        self.transport_actor.append(&mut p)?;
        p.extend(self.intent_sha256);
        self.observed_at.append(&mut p);
        crate::receipt::archive::retention::ArchiveAdmissionEvidence::append_optional(
            self.archive_evidence.as_ref(),
            &mut p,
            max,
        )?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        bytes: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if bytes.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let route = MetaScopeRoute::read(&mut r)?;
        let scope = read_frame(&mut r, 128)?;
        if scope != route.scope_id {
            return Err(CodecError::Inconsistent);
        }
        let operation_id = read_frame(&mut r, 128)?;
        let absolute_deadline = InstantValue::read(&mut r)?;
        let tag = r.u8()?;
        let intent = SourceIntent::read_body(tag, &mut r)?;
        let transport_actor = crate::source::transport::SourceTransportActor::read(&mut r)?;
        let intent_sha256 = hash(&mut r)?;
        let observed_at = InstantValue::read(&mut r)?;
        let archive_evidence =
            crate::receipt::archive::retention::ArchiveAdmissionEvidence::read_optional(
                &mut r, max,
            )?;
        let v = Self {
            transport_actor,
            route,
            operation_id,
            absolute_deadline,
            intent,
            intent_sha256,
            observed_at,
            activation_version,
            archive_evidence,
        };
        r.finish()?;
        if v.encode_payload(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

// OpenRaft's serde carrier retains the sole canonical payload codec, never
// an independently authoritative field layout. Activation version is checked
// by the canonical decoder just as in the shared outer command envelope.
impl Serialize for SourceAuthorityCommand {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let bytes = self
            .encode_payload(MAX_SOURCE_COMMAND_BYTES)
            .map_err(serde::ser::Error::custom)?;
        (self.activation_version, bytes).serialize(s)
    }
}
impl<'de> Deserialize<'de> for SourceAuthorityCommand {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (activation, bytes) = <(u64, Vec<u8>)>::deserialize(d)?;
        Self::decode_payload(&bytes, activation, MAX_SOURCE_COMMAND_BYTES)
            .map_err(serde::de::Error::custom)
    }
}

/// One existing shared operation receipt variant; no second receipt key.
/// A historical success is never itself permission for a public retry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceOutcome {
    Accepted {
        native_root_sha256: Hash,
        version: u64,
        head_revision: u64,
        manifest_sha256: Hash,
    },
    RevokedInsert {
        removed_count: u32,
        authorization_revision: u64,
        recorded_at: InstantValue,
    },
    SubjectAttested {
        attestation_sha256: Hash,
    },
    SqlSession {
        session_id: [u8; 16],
        revision: u64,
        expires_at: InstantValue,
        properties: SqlProperties,
        // Only SET carries the canonical key of its original assignment.
        assigned_property_rank: Option<u8>,
        closed: bool,
    },
    QueryFrozen {
        admission_sha256: Hash,
        admitted_at: InstantValue,
        expires_at: InstantValue,
    },
    CatalogChanged {
        descriptor_sha256: Option<Hash>,
        revision: u64,
    },
    SourceAllocated {
        allocation_sha256: Hash,
    },
    SourcePrepared {
        allocation_sha256: Hash,
        stage_sha256: Hash,
        candidate_sha256: Hash,
    },
    StageProgress {
        action: u8,
        phase: u8,
        ordinal: Option<u16>,
        state_sha256: Hash,
    },
    TaskProgress {
        action: u8,
        state_sha256: Hash,
    },
    Qualified {
        stable_scope_sha256: Hash,
        native_acceptance_sha256: Hash,
        frame_authority_sha256: Hash,
    },
    CatalogConfigQualified {
        policy_sha256: Hash,
        acceptance_sha256: Hash,
    },
    BootstrapPage {
        progress_sha256: Hash,
    },
    BootstrapComplete {
        receipt_sha256: Hash,
    },
    CatalogConfigProgress {
        action: u8,
        phase: u8,
        transfer_sha256: Hash,
    },
    ManagedFormat {
        format: crate::managed::format::ManagedFormat,
        action: u8,
        journal_sha256: Hash,
        head_sha256: Hash,
        effect_state_sha256: Option<Hash>,
    },
    NativeProofPolicyQualified {
        policy_sha256: Hash,
        exclusive_namespace_sha256: Hash,
        custody_root_sha256: Hash,
    },
    Quality(crate::source::quality::QualityOutcome),
    QualityResult(crate::source::quality::QualityResultOutcome),
    QualityAudit(crate::source::quality::QualityAuditOutcome),
    TenantMembership(crate::source::tenant::MembershipOutcome),
    SecurityAudit(Hash),
    IndexBuild(crate::source::indexing::build::Outcome),
    IndexPublication(Hash),
    Generation(Hash),
    CompactionPage(Hash),
    PaimonPublication(Hash),
    TableMaintenance(Hash),
    Index(crate::source::indexing::Outcome),
    Embedding(Hash),
    AiModel(Hash),
    MaterializationRefresh([u8; 32]),
    IcebergCreateSeed([u8; 32]),
    NativeOriginInspection([u8; 32]),
    OrdinaryIcebergAppend([u8; 32]),
    LanceProtectedRead([u8; 32]),
    LanceBlobReader((Hash,Hash)),
    LanceOfficialBtree(([u8; 32], [u8; 32])),
    LanceBlobReadControl((Hash,Hash)),
    PaimonReader(([u8; 32], [u8; 32])),
    PaimonQualityReader(([u8; 32], [u8; 32])),
    LanceQualityReader(([u8; 32], [u8; 32])),
    MaterializationGc([u8;32]),
    MaterializationReader([u8; 32]),
    MaterializationReaderSelected(crate::source::materialization::ReaderAcquisition),
    MaterializationIntervalPreparation([u8;32]),
    MaterializationModeChange(crate::source::materialization::Outcome),
    EventPublication([u8; 32]),
    EventSlot([u8; 32]),
    LanceOrdinarySlot([u8; 32]),
    GeneratedPublication([u8; 32]),
    LanceDeclaration([u8; 32]),
    LanceNamespace([u8; 32]),
    TrainingDataset([u8; 32]),
    FeatureCatalog([u8; 32]),
    StreamCheckpoint([u8; 32]),
    Materialization(crate::source::materialization::Outcome),
    Stream(crate::source::stream::Outcome),
    StageImport(Hash),
    Cdc(crate::source::cdc::Outcome),
    PaimonDropEmpty(Hash),
    PaimonDropPublished(Hash),
    PaimonRename(Hash),
    PaimonAddColumn(Hash),
    PaimonCreate(Hash),
    Privilege(crate::source::acl::privilege::PrivilegeOutcome),
    LineageDelivery(crate::source::lineage::DeliveryOutcome),
    Semantic(crate::source::semantic::SemanticOutcome),
    ManagedIcebergCatalog(crate::managed::iceberg::ManagedIcebergCatalogOutcome),
    FileSpace {
        action: u8,
        space: Option<Box<crate::source::file::FileSpaceState>>,
        changed: bool,
    },
    External(Hash),
    SnapshotRegistration(
        Box<crate::source::file::declaration::SnapshotRegistration>,
        bool,
    ),
    StorageProfile {
        action: u8,
        profile: Option<Box<crate::source::file::StorageProfileState>>,
        changed: bool,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceAuthorityReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: Hash,
    pub applied_revision: u64,
    pub absolute_deadline: InstantValue,
    pub outcome: SourceOutcome,
}
impl SourceAuthorityReceipt {
    pub fn required_features(&self) -> u64 {
        if matches!(
            self.outcome,
            SourceOutcome::ManagedFormat { .. }
                | SourceOutcome::NativeOriginInspection(_)
                | SourceOutcome::NativeProofPolicyQualified { .. }
                | SourceOutcome::ManagedIcebergCatalog(_)
                | SourceOutcome::PaimonDropEmpty(_)
                | SourceOutcome::PaimonDropPublished(_)
                | SourceOutcome::PaimonRename(_)
                | SourceOutcome::PaimonAddColumn(_)
                | SourceOutcome::PaimonCreate(_)
        ) {
            crate::managed::format::MANAGED_SOURCE_FEATURES
        } else {
            FEATURE_SOURCE_PUBLICATION
        }
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        nonzero(&self.intent_sha256)?;
        self.absolute_deadline.validate()?;
        if self.applied_revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        match self.outcome {
            SourceOutcome::Accepted {
                native_root_sha256,
                version,
                head_revision,
                manifest_sha256,
            } => {
                if version == 0 || head_revision == 0 {
                    return Err(CodecError::Bounds);
                }
                nonzero(&native_root_sha256)?;
                nonzero(&manifest_sha256)?;
                p.push(1);
                p.extend(native_root_sha256);
                p.extend(version.to_be_bytes());
                p.extend(head_revision.to_be_bytes());
                p.extend(manifest_sha256);
            }
            SourceOutcome::RevokedInsert {
                removed_count,
                authorization_revision,
                recorded_at,
            } => {
                if authorization_revision == 0 || authorization_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                recorded_at.validate()?;
                p.push(2);
                p.extend(removed_count.to_be_bytes());
                p.extend(authorization_revision.to_be_bytes());
                recorded_at.append(&mut p);
            }
            SourceOutcome::SubjectAttested { attestation_sha256 } => {
                nonzero(&attestation_sha256)?;
                p.push(3);
                p.extend(attestation_sha256);
            }
            SourceOutcome::SqlSession {
                session_id,
                revision,
                expires_at,
                ref properties,
                assigned_property_rank,
                closed,
            } => {
                if session_id == [0; 16] || revision > 4096 {
                    return Err(CodecError::Bounds);
                }
                match (assigned_property_rank, !closed && revision > 0) {
                    (Some(rank), true) => {
                        properties.by_rank(rank)?;
                    }
                    (None, false) => {}
                    _ => return Err(CodecError::Inconsistent),
                }
                expires_at.validate()?;
                p.push(4);
                p.extend(session_id);
                p.extend(revision.to_be_bytes());
                expires_at.append(&mut p);
                properties.append(&mut p)?;
                p.push(u8::from(closed));
                p.push(assigned_property_rank.unwrap_or(0));
            }
            SourceOutcome::QueryFrozen {
                admission_sha256,
                admitted_at,
                expires_at,
            } => {
                nonzero(&admission_sha256)?;
                admitted_at.validate()?;
                expires_at.validate()?;
                if admitted_at >= expires_at {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                p.extend(admission_sha256);
                admitted_at.append(&mut p);
                expires_at.append(&mut p);
            }
            SourceOutcome::CatalogChanged {
                descriptor_sha256,
                revision,
            } => {
                if revision == 0 {
                    return Err(CodecError::Bounds);
                }
                p.push(6);
                optional_hash(&mut p, descriptor_sha256)?;
                p.extend(revision.to_be_bytes());
            }
            SourceOutcome::SourceAllocated { allocation_sha256 } => {
                nonzero(&allocation_sha256)?;
                p.push(7);
                p.extend(allocation_sha256);
            }
            SourceOutcome::SourcePrepared {
                allocation_sha256,
                stage_sha256,
                candidate_sha256,
            } => {
                p.push(8);
                for h in [&allocation_sha256, &stage_sha256, &candidate_sha256] {
                    nonzero(h)?;
                    p.extend(h);
                }
            }
            SourceOutcome::NativeProofPolicyQualified {
                policy_sha256,
                exclusive_namespace_sha256,
                custody_root_sha256,
            } => {
                for h in [
                    &policy_sha256,
                    &exclusive_namespace_sha256,
                    &custody_root_sha256,
                ] {
                    nonzero(h)?;
                }
                p.extend([16, 0]);
                p.extend(policy_sha256);
                p.extend(exclusive_namespace_sha256);
                p.extend(custody_root_sha256);
            }
            SourceOutcome::ManagedFormat {
                format,
                action,
                journal_sha256,
                head_sha256,
                effect_state_sha256,
            } => {
                let slot = matches!(action, 6 | 7);
                if !slot && !(1..=5).contains(&action) && action!=8 || slot != effect_state_sha256.is_some() {
                    return Err(CodecError::Kind);
                }
                nonzero(&journal_sha256)?;
                nonzero(&head_sha256)?;
                p.extend([16, format.tag(), action]);
                p.extend(journal_sha256);
                p.extend(head_sha256);
                if let Some(h) = effect_state_sha256 {
                    nonzero(&h)?;
                    p.extend(h);
                }
            }
            SourceOutcome::CatalogConfigProgress {
                action,
                phase,
                transfer_sha256,
            } => {
                if !(1..=4).contains(&action) || phase != action {
                    return Err(CodecError::Inconsistent);
                }
                nonzero(&transfer_sha256)?;
                p.extend([15, action, phase]);
                p.extend(transfer_sha256);
            }
            SourceOutcome::BootstrapPage { progress_sha256 } => {
                p.push(13);
                nonzero(&progress_sha256)?;
                p.extend(progress_sha256);
            }
            SourceOutcome::BootstrapComplete { receipt_sha256 } => {
                p.push(14);
                nonzero(&receipt_sha256)?;
                p.extend(receipt_sha256);
            }
            SourceOutcome::CatalogConfigQualified {
                policy_sha256,
                acceptance_sha256,
            } => {
                p.push(12);
                for h in [&policy_sha256, &acceptance_sha256] {
                    nonzero(h)?;
                    p.extend(h);
                }
            }
            SourceOutcome::Qualified {
                stable_scope_sha256,
                native_acceptance_sha256,
                frame_authority_sha256,
            } => {
                p.push(11);
                for h in [
                    &stable_scope_sha256,
                    &native_acceptance_sha256,
                    &frame_authority_sha256,
                ] {
                    nonzero(h)?;
                    p.extend(h);
                }
            }
            SourceOutcome::TaskProgress {
                action,
                state_sha256,
            } => {
                if !(1..=9).contains(&action) {
                    return Err(CodecError::Bounds);
                }
                nonzero(&state_sha256)?;
                p.extend([10, action]);
                p.extend(state_sha256);
            }
            SourceOutcome::TenantMembership(ref outcome) => {
                p.push(26);
                outcome.append(&mut p)?;
            }
            SourceOutcome::SecurityAudit(d) => {
                p.push(29);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::PaimonPublication(d) => {
                p.push(64);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::TableMaintenance(d) => {
                p.push(57);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::IndexBuild(ref o) => {
                p.push(72);
                o.append(&mut p)?;
            }
            SourceOutcome::IndexPublication(d) => {
                p.push(87);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::Generation(d) => {
                p.push(69);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::CompactionPage(d) => {
                p.push(55);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::Index(ref o) => {
                p.push(31);
                o.append(&mut p)?;
            }
            SourceOutcome::Embedding(d) => {
                p.push(35);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::AiModel(d) => {
                p.push(105);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::EventPublication(d) => {
                p.push(44);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::EventSlot(d) => {
                p.push(42);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::LanceOrdinarySlot(d) => {
                p.push(43);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::GeneratedPublication(d) => {
                p.push(52);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::TrainingDataset(d) => {
                p.push(66);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::FeatureCatalog(d) => {
                p.push(67);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::LanceDeclaration(d) => {
                p.push(61);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::LanceNamespace(d) => {
                p.push(73);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::StreamCheckpoint(d) => {
                p.push(37);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::IcebergCreateSeed(d) => { p.push(89); crate::source::session::require_hash(&d)?; p.extend(d); }
            SourceOutcome::LanceProtectedRead(d) => { p.push(93); crate::source::session::require_hash(&d)?; p.extend(d); }
            SourceOutcome::NativeOriginInspection(d) => { p.push(92); crate::source::session::require_hash(&d)?; p.extend(d); }
            SourceOutcome::OrdinaryIcebergAppend(d) => { p.push(90); crate::source::session::require_hash(&d)?; p.extend(d); }
            SourceOutcome::LanceBlobReader(d) => {p.push(94);crate::source::session::require_hash(&d.0)?;crate::source::session::require_hash(&d.1)?;p.extend(d.0);p.extend(d.1);}
            SourceOutcome::PaimonQualityReader(d) => { p.push(98); crate::source::session::require_hash(&d.0)?; crate::source::session::require_hash(&d.1)?; p.extend(d.0); p.extend(d.1); }
            SourceOutcome::LanceQualityReader(d) => { p.push(99); crate::source::session::require_hash(&d.0)?; crate::source::session::require_hash(&d.1)?; p.extend(d.0); p.extend(d.1); }
            SourceOutcome::LanceOfficialBtree(d) => { p.push(100); crate::source::session::require_hash(&d.0)?; crate::source::session::require_hash(&d.1)?; p.extend(d.0); p.extend(d.1); }
            SourceOutcome::LanceBlobReadControl(d) => {p.push(95);crate::source::session::require_hash(&d.0)?;crate::source::session::require_hash(&d.1)?;p.extend(d.0);p.extend(d.1);}
            SourceOutcome::PaimonReader(d) => {
                p.push(91);
                crate::source::session::require_hash(&d.0)?;
                crate::source::session::require_hash(&d.1)?;
                p.extend(d.0);
                p.extend(d.1);
            }
            SourceOutcome::MaterializationIntervalPreparation(d)=>{p.push(96);crate::source::session::require_hash(&d)?;p.extend(d);}
            SourceOutcome::MaterializationModeChange(ref o)=>{p.push(97);o.append(&mut p)?;}
            SourceOutcome::MaterializationReaderSelected(ref o) => {
                p.push(88);p.extend(o.intent_sha256);o.append_extension(&mut p)?;
            }
            SourceOutcome::MaterializationGc(d) => {p.push(106);crate::source::session::require_hash(&d)?;p.extend(d);}
            SourceOutcome::MaterializationReader(d) => {
                p.push(88);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::MaterializationRefresh(d) => {
                p.push(40);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::Materialization(ref o) => {
                p.push(38);
                o.append(&mut p)?;
            }
            SourceOutcome::Stream(ref o) => {
                if o.action > 8 {
                    return Err(CodecError::Kind);
                }
                p.push(33);
                o.append(&mut p)?;
            }
            SourceOutcome::StageImport(d) => {
                p.push(41);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::Cdc(ref o) => {
                p.push(28);
                o.append(&mut p)?;
            }
            SourceOutcome::PaimonDropEmpty(d) => {
                p.push(107);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::PaimonRename(d) => {
                p.push(109);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::PaimonDropPublished(d) => {
                p.push(108);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::PaimonAddColumn(d) => {
                p.push(36);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::PaimonCreate(d) => {
                p.push(32);
                crate::source::session::require_hash(&d)?;
                p.extend(d);
            }
            SourceOutcome::Privilege(ref outcome) => {
                p.push(27);
                outcome.append(&mut p)?;
            }
            SourceOutcome::LineageDelivery(ref outcome) => {
                p.push(25);
                outcome.append(&mut p, self.applied_revision)?;
            }
            SourceOutcome::QualityAudit(ref outcome) => {
                p.push(23);
                outcome.append(&mut p, self.applied_revision, self.absolute_deadline)?;
            }
            SourceOutcome::QualityResult(ref outcome) => {
                p.push(22);
                outcome.append(&mut p)?;
            }
            SourceOutcome::Quality(ref outcome) => {
                p.push(21);
                outcome.append(&mut p, self.applied_revision)?;
            }
            SourceOutcome::Semantic(ref outcome) => {
                p.push(20);
                outcome.append(&mut p)?;
            }
            SourceOutcome::ManagedIcebergCatalog(ref outcome) => {
                p.push(crate::managed::iceberg::MANAGED_ICEBERG_OUTCOME_TAG);
                outcome.append(&mut p)?;
            }
            SourceOutcome::StageProgress {
                action,
                phase,
                ordinal,
                state_sha256,
            } => {
                if !(1..=13).contains(&action)
                    || !(1..=6).contains(&phase)
                    || (3..=5).contains(&action) != ordinal.is_some()
                    || ordinal.is_some_and(|n| usize::from(n) > crate::source::stage::MAX_PREFIX)
                {
                    return Err(CodecError::Inconsistent);
                }
                p.extend([9, action, phase]);
                match ordinal {
                    None => p.push(0),
                    Some(v) => {
                        p.push(1);
                        p.extend(v.to_be_bytes());
                    }
                }
                nonzero(&state_sha256)?;
                p.extend(state_sha256);
            }
            SourceOutcome::FileSpace {
                action,
                changed,
                ref space,
            } => {
                crate::source::file::validate_file_space_outcome(action, space, changed)?;
                p.push(crate::source::file::FILE_SPACE_OUTCOME_TAG);
                p.push(action);
                p.push(u8::from(changed));
                match space {
                    None => p.push(0),
                    Some(v) => {
                        p.push(1);
                        v.append(&mut p)?;
                    }
                }
            }
            SourceOutcome::External(v) => {
                p.push(34);
                nonzero(&v)?;
                p.extend(v);
            }
            SourceOutcome::SnapshotRegistration(ref v, created) => {
                p.extend([30, u8::from(created)]);
                v.append(&mut p)?;
            }
            SourceOutcome::StorageProfile {
                action,
                changed,
                ref profile,
            } => {
                crate::source::file::validate_storage_profile_outcome(action, profile, changed)?;
                p.push(crate::source::file::STORAGE_PROFILE_OUTCOME_TAG);
                p.push(action);
                p.push(u8::from(changed));
                match profile {
                    None => p.push(0),
                    Some(v) => {
                        p.push(1);
                        v.append(&mut p)?;
                    }
                }
            }
        }
        storage::encode(
            Kind::SourceAuthorityReceipt,
            self.applied_revision,
            self.required_features(),
            &p,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, feature, p) = storage::decode(
            Kind::SourceAuthorityReceipt,
            bytes,
            crate::managed::format::MANAGED_SOURCE_FEATURES,
            max,
        )?;
        let mut r = Cursor::new(p);
        let operation_id = read_frame(&mut r, 128)?;
        let intent_sha256 = hash(&mut r)?;
        let absolute_deadline = InstantValue::read(&mut r)?;
        let outcome = match r.u8()? {
            1 => SourceOutcome::Accepted {
                native_root_sha256: hash(&mut r)?,
                version: r.u64()?,
                head_revision: r.u64()?,
                manifest_sha256: hash(&mut r)?,
            },
            2 => SourceOutcome::RevokedInsert {
                removed_count: r.u32()?,
                authorization_revision: r.u64()?,
                recorded_at: InstantValue::read(&mut r)?,
            },
            3 => SourceOutcome::SubjectAttested {
                attestation_sha256: hash(&mut r)?,
            },
            4 => SourceOutcome::SqlSession {
                session_id: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                revision: r.u64()?,
                expires_at: InstantValue::read(&mut r)?,
                properties: SqlProperties::read(&mut r)?,
                closed: match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                },
                assigned_property_rank: match r.u8()? {
                    0 => None,
                    rank => Some(rank),
                },
            },
            5 => SourceOutcome::QueryFrozen {
                admission_sha256: hash(&mut r)?,
                admitted_at: InstantValue::read(&mut r)?,
                expires_at: InstantValue::read(&mut r)?,
            },
            6 => SourceOutcome::CatalogChanged {
                descriptor_sha256: read_optional_hash(&mut r)?,
                revision: r.u64()?,
            },
            7 => SourceOutcome::SourceAllocated {
                allocation_sha256: hash(&mut r)?,
            },
            8 => SourceOutcome::SourcePrepared {
                allocation_sha256: hash(&mut r)?,
                stage_sha256: hash(&mut r)?,
                candidate_sha256: hash(&mut r)?,
            },
            9 => SourceOutcome::StageProgress {
                action: r.u8()?,
                phase: r.u8()?,
                ordinal: match r.u8()? {
                    0 => None,
                    1 => Some(r.u16()?),
                    _ => return Err(CodecError::NonCanonical),
                },
                state_sha256: hash(&mut r)?,
            },
            10 => SourceOutcome::TaskProgress {
                action: r.u8()?,
                state_sha256: hash(&mut r)?,
            },
            11 => SourceOutcome::Qualified {
                stable_scope_sha256: hash(&mut r)?,
                native_acceptance_sha256: hash(&mut r)?,
                frame_authority_sha256: hash(&mut r)?,
            },
            12 => SourceOutcome::CatalogConfigQualified {
                policy_sha256: hash(&mut r)?,
                acceptance_sha256: hash(&mut r)?,
            },
            13 => SourceOutcome::BootstrapPage {
                progress_sha256: hash(&mut r)?,
            },
            14 => SourceOutcome::BootstrapComplete {
                receipt_sha256: hash(&mut r)?,
            },
            16 => {
                let discriminator = r.u8()?;
                if discriminator == 0 {
                    SourceOutcome::NativeProofPolicyQualified {
                        policy_sha256: hash(&mut r)?,
                        exclusive_namespace_sha256: hash(&mut r)?,
                        custody_root_sha256: hash(&mut r)?,
                    }
                } else {
                    let format = match discriminator {
                        1 => crate::managed::format::ManagedFormat::Iceberg,
                        2 => crate::managed::format::ManagedFormat::Paimon,
                        _ => return Err(CodecError::Kind),
                    };
                    let action = r.u8()?;
                    let journal_sha256 = hash(&mut r)?;
                    let head_sha256 = hash(&mut r)?;
                    let effect_state_sha256 = if matches!(action, 6 | 7) {
                        Some(hash(&mut r)?)
                    } else {
                        None
                    };
                    SourceOutcome::ManagedFormat {
                        format,
                        action,
                        journal_sha256,
                        head_sha256,
                        effect_state_sha256,
                    }
                }
            }
            15 => SourceOutcome::CatalogConfigProgress {
                action: r.u8()?,
                phase: r.u8()?,
                transfer_sha256: hash(&mut r)?,
            },
            17 => {
                let action = r.u8()?;
                let changed = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                };
                let space = match r.u8()? {
                    0 => None,
                    1 => Some(Box::new(crate::source::file::FileSpaceState::read(&mut r)?)),
                    _ => return Err(CodecError::NonCanonical),
                };
                crate::source::file::validate_file_space_outcome(action, &space, changed)?;
                SourceOutcome::FileSpace {
                    action,
                    space,
                    changed,
                }
            }
            18 => {
                let action = r.u8()?;
                let changed = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                };
                let profile = match r.u8()? {
                    0 => None,
                    1 => Some(Box::new(crate::source::file::StorageProfileState::read(
                        &mut r,
                    )?)),
                    _ => return Err(CodecError::NonCanonical),
                };
                crate::source::file::validate_storage_profile_outcome(action, &profile, changed)?;
                SourceOutcome::StorageProfile {
                    action,
                    profile,
                    changed,
                }
            }
            21 => SourceOutcome::Quality(crate::source::quality::QualityOutcome::read(&mut r)?),
            26 => SourceOutcome::TenantMembership(crate::source::tenant::MembershipOutcome::read(
                &mut r,
            )?),
            29 => SourceOutcome::SecurityAudit(hash(&mut r)?),
            72 => SourceOutcome::IndexBuild(crate::source::indexing::build::Outcome::read(&mut r)?),
            87 => SourceOutcome::IndexPublication(hash(&mut r)?),
            69 => SourceOutcome::Generation(hash(&mut r)?),
            55 => SourceOutcome::CompactionPage(hash(&mut r)?),
            64 => SourceOutcome::PaimonPublication(hash(&mut r)?),
            57 => SourceOutcome::TableMaintenance(hash(&mut r)?),
            31 => SourceOutcome::Index(crate::source::indexing::Outcome::read(&mut r)?),
            35 => SourceOutcome::Embedding(hash(&mut r)?),
            106 => SourceOutcome::MaterializationGc(hash(&mut r)?),
            105 => SourceOutcome::AiModel(hash(&mut r)?),
            44 => SourceOutcome::EventPublication(hash(&mut r)?),
            42 => SourceOutcome::EventSlot(hash(&mut r)?),
            43 => SourceOutcome::LanceOrdinarySlot(hash(&mut r)?),
            52 => SourceOutcome::GeneratedPublication(hash(&mut r)?),
            61 => SourceOutcome::LanceDeclaration(hash(&mut r)?),
            73 => SourceOutcome::LanceNamespace(hash(&mut r)?),
            66 => SourceOutcome::TrainingDataset(hash(&mut r)?),
            67 => SourceOutcome::FeatureCatalog(hash(&mut r)?),
            37 => SourceOutcome::StreamCheckpoint(hash(&mut r)?),
            40 => SourceOutcome::MaterializationRefresh(hash(&mut r)?),
            89 => SourceOutcome::IcebergCreateSeed(hash(&mut r)?),
            93 => SourceOutcome::LanceProtectedRead(hash(&mut r)?),
            92 => SourceOutcome::NativeOriginInspection(hash(&mut r)?),
            90 => SourceOutcome::OrdinaryIcebergAppend(hash(&mut r)?),
            94 => SourceOutcome::LanceBlobReader((hash(&mut r)?,hash(&mut r)?)),
            100 => SourceOutcome::LanceOfficialBtree((hash(&mut r)?, hash(&mut r)?)),
            95 => SourceOutcome::LanceBlobReadControl((hash(&mut r)?,hash(&mut r)?)),
            91 => SourceOutcome::PaimonReader((hash(&mut r)?, hash(&mut r)?)),
            98 => SourceOutcome::PaimonQualityReader((hash(&mut r)?, hash(&mut r)?)),
            99 => SourceOutcome::LanceQualityReader((hash(&mut r)?, hash(&mut r)?)),
            88 => {let digest=hash(&mut r)?;if r.rest.is_empty(){SourceOutcome::MaterializationReader(digest)}
                else{SourceOutcome::MaterializationReaderSelected(crate::source::materialization::ReaderAcquisition::read_extension(&mut r,digest)?)}},
            96=>SourceOutcome::MaterializationIntervalPreparation(hash(&mut r)?),
            97=>SourceOutcome::MaterializationModeChange(crate::source::materialization::Outcome::read(&mut r)?),
            38 => SourceOutcome::Materialization(crate::source::materialization::Outcome::read(
                &mut r,
            )?),
            33 => SourceOutcome::Stream(crate::source::stream::Outcome::read(&mut r)?),
            41 => SourceOutcome::StageImport(hash(&mut r)?),
            28 => SourceOutcome::Cdc(crate::source::cdc::Outcome::read(&mut r)?),
            107 => SourceOutcome::PaimonDropEmpty(hash(&mut r)?),
            108 => SourceOutcome::PaimonDropPublished(hash(&mut r)?),
            109 => SourceOutcome::PaimonRename(hash(&mut r)?),
            36 => SourceOutcome::PaimonAddColumn(hash(&mut r)?),
            32 => SourceOutcome::PaimonCreate(hash(&mut r)?),
            27 => SourceOutcome::Privilege(crate::source::acl::privilege::PrivilegeOutcome::read(
                &mut r,
            )?),
            25 => SourceOutcome::LineageDelivery(crate::source::lineage::DeliveryOutcome::read(
                &mut r,
            )?),
            23 => SourceOutcome::QualityAudit(crate::source::quality::QualityAuditOutcome::read(
                &mut r,
            )?),
            30 => {
                let created = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                };
                SourceOutcome::SnapshotRegistration(
                    Box::new(crate::source::file::declaration::SnapshotRegistration::read(&mut r)?),
                    created,
                )
            }
            34 => SourceOutcome::External(hash(&mut r)?),
            22 => SourceOutcome::QualityResult(crate::source::quality::QualityResultOutcome::read(
                &mut r,
            )?),
            20 => SourceOutcome::Semantic(crate::source::semantic::SemanticOutcome::read(&mut r)?),
            19 => SourceOutcome::ManagedIcebergCatalog(
                crate::managed::iceberg::ManagedIcebergCatalogOutcome::read(&mut r)?,
            ),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            operation_id,
            intent_sha256,
            applied_revision: rev,
            absolute_deadline,
            outcome,
        };
        r.finish()?;
        if feature != v.required_features() {
            return Err(CodecError::Feature);
        }
        if v.encode(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

impl Serialize for SourceAuthorityReceipt {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.encode(MAX_SOURCE_CELL_BYTES)
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
}
impl<'de> Deserialize<'de> for SourceAuthorityReceipt {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let bytes = Vec::<u8>::deserialize(d)?;
        Self::decode(&bytes, MAX_SOURCE_CELL_BYTES).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[repr(u8)]
pub enum SourceAuthorityRejection {
    StaleRoute = 1,
    PermissionDenied = 2,
    Conflict = 3,
    Capacity = 4,
    Unsupported = 5,
    ClockRegression = 6,
    StalePublicationEpoch = 7,
    SqlSessionActiveQuota = 8,
}
impl SourceAuthorityRejection {
    pub fn read_tag(tag: u8) -> Result<Self, CodecError> {
        match tag {
            1 => Ok(Self::StaleRoute),
            2 => Ok(Self::PermissionDenied),
            3 => Ok(Self::Conflict),
            4 => Ok(Self::Capacity),
            5 => Ok(Self::Unsupported),
            6 => Ok(Self::ClockRegression),
            7 => Ok(Self::StalePublicationEpoch),
            8 => Ok(Self::SqlSessionActiveQuota),
            _ => Err(CodecError::Kind),
        }
    }
}

#[cfg(test)]
use crate as protocol;
#[cfg(test)]
#[path = "../../../testing/source_actor.rs"]
mod source_actor;
#[cfg(test)]
pub(crate) use source_actor::test_transport_actor;

/// Decode exactly one original source/security primary snapshot row. This is
/// structural; the sole snapshot closure must separately prove full linked
/// grants/lineage, session rosters, source reservations/journal/head and actor
/// authority before activating a restored scope.
#[derive(Debug)]
pub enum SourceRelativeValue {
    Budget(crate::source::budget::SourceDomainBudget),
    Acl(crate::source::acl::AclCell),
    Source(SourceCell),
    Subject(crate::source::subject::SourceSubjectAttestation),
    Session(crate::source::session::SqlSessionCell),
    Admission(crate::source::query::OriginalQueryAdmission),
    Catalog(crate::source::catalog::CatalogCell),
    Semantic(crate::source::semantic::SemanticCell),
    Quality(crate::source::quality::QualityCell),
    Materialization(crate::source::materialization::MaterializationCell),
    Lineage(crate::source::lineage::LineageCell),
}
#[derive(Debug)]
pub struct SourceRelativeRecord {
    pub revision: u64,
    pub scope_id: Vec<u8>,
    pub value: SourceRelativeValue,
}
/// Primary state families scanned at activation and decoded during recovery.
pub const SOURCE_TAGS: &[u8] = &[
    30,
    31,
    32,
    33,
    35,
    36,
    37,
    38,
    41,
    63,
    65,
    68,
    69,
    crate::source::file::import::exact::TAG,
    crate::source::file::import::directory::DIRECTORY_TAG,
    crate::source::file::identity::TAG,
    crate::source::file::import::COPY_TAG,
    crate::source::file::import::TAG,
    crate::source::file::import::QUEUE_TAG,
    crate::source::file::import::PREPARATION_TAG,
    crate::source::file::FILE_REGISTRY_TAG,
    71,
    crate::source::indexing::TAG,
    crate::source::paimon::EVOLUTION_TAG,
    crate::source::paimon::SCHEMA_TAG,
    crate::source::security_audit::AUDIT_TAG,
    crate::source::training::TAG,
    crate::source::feature::TAG,
    crate::source::indexing::build::TAG,
    crate::source::indexing::publication::HISTORY,
    crate::source::indexing::publication::HEAD,
    crate::source::generation::TAG,
    crate::source::compaction::TAG,
    98, 99, 100, 101,
    crate::source::paimon::publication::TAG,
    crate::source::file::declaration::DECLARATION_TAG,
    crate::source::external::TAG,
    crate::source::embedding::TAG,
    crate::managed::iceberg::MODEL_REFERENCE_TAG,
    crate::managed::iceberg::GENERATED_WORK_TAG,
    crate::source::event::dispatch::TAG,
    crate::source::event::publication::TAG,
    crate::source::generated::TAG,
    crate::source::event::slot::TAG,
    crate::source::ordinary::TAG,
    crate::source::lance::TAG,
    crate::source::lance::namespace::TAG,
    crate::source::ordinary::VERSION_TAG,
    crate::source::lance::retention::TAG,
    crate::source::stream::checkpoint::KEY_TAG,
    crate::source::stream::TAG,
];

pub fn validate_source_relative_record(
    auxiliary: bool,
    key: &[u8],
    raw: &[u8],
) -> Result<SourceRelativeRecord, CodecError> {
    use crate::{
        source::acl::AclCell,
        source::catalog::CatalogCell,
        source::query::{admission_key, OriginalQueryAdmission},
        source::session::SqlSessionCell,
        source::subject::{source_subject_key, SourceSubjectAttestation},
    };
    if auxiliary {
        return Err(CodecError::Kind);
    }
    let (revision, canonical, value) = match key.first().copied() {
        Some(30) => {
            let (r, v) = AclCell::decode(raw)?;
            (r, v.identity().key(1)?, SourceRelativeValue::Acl(v))
        }
        Some(
            31..=33
            | crate::source::file::import::exact::TAG
            | crate::source::file::import::directory::DIRECTORY_TAG
            | crate::source::file::identity::TAG
            | crate::source::file::import::COPY_TAG
            | crate::source::file::import::TAG
            | crate::source::file::import::QUEUE_TAG
            | crate::source::file::import::PREPARATION_TAG
            | crate::source::file::FILE_REGISTRY_TAG
            | crate::source::file::declaration::DECLARATION_TAG
            | crate::source::external::TAG
            | crate::source::event::publication::TAG
            | crate::source::event::slot::TAG
            | crate::source::ordinary::TAG
            | crate::source::lance::TAG
            | crate::source::lance::namespace::TAG
            | crate::source::ordinary::VERSION_TAG
            | crate::source::lance::retention::TAG
            | crate::source::stream::checkpoint::KEY_TAG
            | crate::source::stream::TAG
            | 71
            | crate::source::indexing::TAG
            | crate::source::paimon::EVOLUTION_TAG
            | crate::source::paimon::SCHEMA_TAG
            | crate::source::embedding::TAG
            | crate::managed::iceberg::MODEL_REFERENCE_TAG
            | crate::managed::iceberg::GENERATED_WORK_TAG
            | crate::source::generated::TAG
            | crate::source::security_audit::AUDIT_TAG
            | crate::source::training::TAG
            | crate::source::feature::TAG
            | 98..=101
            | crate::source::paimon::publication::TAG
            | crate::source::indexing::build::TAG
            | crate::source::indexing::publication::HISTORY
            | crate::source::indexing::publication::HEAD
            | crate::source::generation::TAG
            | crate::source::compaction::TAG,
        ) => {
            let (r, v) = SourceCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Source(v))
        }
        Some(35) => {
            let (r, v) = SourceSubjectAttestation::decode(raw)?;
            (
                r,
                source_subject_key(1, &v.query_operation_id)?,
                SourceRelativeValue::Subject(v),
            )
        }
        Some(36) => {
            let (r, v) = SqlSessionCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Session(v))
        }
        Some(37) => {
            let (r, v) = OriginalQueryAdmission::decode(raw)?;
            (
                r,
                admission_key(1, &v.query_operation_id)?,
                SourceRelativeValue::Admission(v),
            )
        }
        Some(69) => {
            let (r, v) = crate::source::lineage::LineageCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Lineage(v))
        }
        Some(68) => {
            let (r, v) = crate::source::materialization::MaterializationCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Materialization(v))
        }
        Some(65) => {
            let (r, v) = crate::source::quality::QualityCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Quality(v))
        }
        Some(63) => {
            let (r, v) = crate::source::semantic::SemanticCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Semantic(v))
        }
        Some(38) => {
            let (r, v) = CatalogCell::decode(raw)?;
            (r, v.key(1)?, SourceRelativeValue::Catalog(v))
        }
        Some(41) => {
            let (r, v) = crate::source::budget::SourceDomainBudget::decode(raw)?;
            (
                r,
                crate::source::budget::source_domain_budget_key(1)?,
                SourceRelativeValue::Budget(v),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    if canonical.get(9..) != Some(key) {
        return Err(CodecError::Inconsistent);
    }
    Ok(SourceRelativeRecord {
        revision,
        scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        value,
    })
}
#[cfg(test)]
mod tests {
    mod interop;
    use super::*;
    use crate::source::acl::AclCell;
    #[test]
    fn current_owner_preserves_the_original_publication_cut() {
        let at = |epoch_second| InstantValue { epoch_second, nano: 0 };
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            authority_epoch: 1,
            directory_revision: 1,
        };
        let identity = DdlExecutionOwner {
            execution_id: "read".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "inc".into(),
            fence: 7,
            coordinator_certificate_sha256: [1; 32],
            coordinator_enrollment_revision: 2,
        };
        let mut anchor = AnchorState {
            anchor: crate::command::AnchorReceipt {
                execution_id: identity.execution_id.clone(),
                owner_id: identity.owner_id.clone(),
                owner_incarnation: identity.owner_incarnation.clone(),
                fencing_token: identity.fence,
                acquired_at: at(1),
                expires_at: at(5),
            },
            version: 1,
            query_tenant: Some("tenant".into()),
            publication_revision: Some(11),
            quality_parent: None,
            coordinator_work: None,
            recovery_drain_state: 0,
            retired: false,
            shuffle_sealed: false,
        };
        let persisted = anchor.encode(12).unwrap();
        let (_, selected) = AnchorState::decode(&persisted).unwrap();
        let owner = CurrentDdlOwner { identity: &identity, anchor: &selected, execution_route: &route };
        owner.require(&identity, &route, at(2)).unwrap();
        assert!(owner.require(&identity, &route, at(5)).is_err());
        assert!(anchor.encode(11).is_err());
        anchor.query_tenant = None;
        assert!(CurrentDdlOwner { anchor: &anchor, ..owner }.require(&identity, &route, at(2)).is_err());
    }

    #[test]
    fn source_activation_families_are_unique_and_have_an_exclusive_end() {
        let mut seen = std::collections::BTreeSet::new();
        for &tag in SOURCE_TAGS {
            assert_ne!(tag, u8::MAX);
            assert!(seen.insert(tag), "duplicate source family {tag}");
        }
    }

    #[test]
    fn original_snapshot_key_scope_kind_and_revision() {
        let v = AclCell::AuthorizationRevision(19);
        let bytes = v.encode(10).unwrap();
        let key = v.identity().key(1).unwrap();
        let actual = validate_source_relative_record(false, &key[9..], &bytes).unwrap();
        assert_eq!(actual.revision, 10);
        assert_eq!(
            actual.scope_id,
            crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
        );
        let mut corrupt = key[9..].to_vec();
        corrupt[6] ^= 1;
        assert!(validate_source_relative_record(false, &corrupt, &bytes).is_err());
        assert!(validate_source_relative_record(true, &key[9..], &bytes).is_err());
        assert!(validate_source_relative_record(false, &key[10..], &bytes).is_err());
    }
}
