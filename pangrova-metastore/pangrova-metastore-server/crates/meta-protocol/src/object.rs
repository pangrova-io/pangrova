//! Shared exact immutable object identity for V17 registered domain roots.
//! This is typed proof identity only: original current registry/provider
//! authority, verified transfer receipt, original owner/ACL and root CAS must
//! be applied in the same domain command. Neither an object URI nor a
//! content digest can substitute for the provider's immutable version.
pub mod transfer;

use crate::command::{framed, opaque, read_frame, text};
use crate::index::Hash;
use crate::storage::{CodecError, Cursor};
use sha2::{Digest, Sha256};

pub const MAX_OBJECT_TEXT_BYTES: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ObjectProvider {
    S3 = 1,
    Oss = 2,
}
impl ObjectProvider {
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::S3),
            2 => Ok(Self::Oss),
            _ => Err(CodecError::Kind),
        }
    }
}

/// Exact original ExactObjectRevision validation: nonblank bounded UTF-8
/// and the original canonical literal path and immutable version semantics.
fn object_text(s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > MAX_OBJECT_TEXT_BYTES || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
pub(crate) fn require_object_key(s: &str) -> Result<(), CodecError> {
    object_text(s)?;
    if s.chars().any(|c| matches!(c, '%' | '\\' | '?' | '#' | ' '))
        || s.split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(CodecError::NonCanonical);
    }
    Ok(())
}
pub(crate) fn require_object_version(s: &str) -> Result<(), CodecError> {
    object_text(s)?;
    if s == "null" || s.contains(' ') {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn read_hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn read_object_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, MAX_OBJECT_TEXT_BYTES)?).map_err(|_| CodecError::Utf8)
}

/// Canonical original provider scope (includes original provider/namespace
/// routing identity), literal key, immutable version and byte identity. A
/// successful original provider ACK/readback is not inferred from this value.
#[derive(Clone, Eq, PartialEq)]
pub struct ImmutableObjectRef {
    pub provider: ObjectProvider,
    pub scope_sha256: Hash,
    pub object_key: String,
    pub version_id: String,
    pub size_bytes: i64,
    pub content_sha256: Hash,
}
impl std::fmt::Debug for ImmutableObjectRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImmutableObjectRef")
            .field("provider", &self.provider)
            .field("size_bytes", &self.size_bytes)
            .finish_non_exhaustive()
    }
}
impl ImmutableObjectRef {
    /// Consume exactly one canonical object frame, rejecting a trailing suffix.
    pub fn decode(bytes: &[u8], max_object_bytes: u64) -> Result<Self, CodecError> {
        let mut cursor = Cursor::new(bytes);
        let value = Self::read(&mut cursor, max_object_bytes)?;
        cursor.finish()?;
        Ok(value)
    }

    pub fn validate(&self, max_object_bytes: u64) -> Result<(), CodecError> {
        self.validate_min(max_object_bytes, 1)
    }
    pub(crate) fn validate_native_slot(&self, max_object_bytes: u64) -> Result<(), CodecError> {
        self.validate_min(max_object_bytes, 0)
    }
    fn validate_min(&self, max_object_bytes: u64, minimum: i64) -> Result<(), CodecError> {
        require_object_key(&self.object_key)?;
        require_object_version(&self.version_id)?;
        if self.size_bytes < minimum || self.size_bytes as u64 > max_object_bytes {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(
        &self,
        out: &mut Vec<u8>,
        max_object_bytes: u64,
    ) -> Result<(), CodecError> {
        self.append_min(out, max_object_bytes, 1)
    }
    pub(crate) fn append_native_slot(
        &self,
        out: &mut Vec<u8>,
        max_object_bytes: u64,
    ) -> Result<(), CodecError> {
        self.append_min(out, max_object_bytes, 0)
    }
    fn append_min(
        &self,
        out: &mut Vec<u8>,
        max_object_bytes: u64,
        minimum: i64,
    ) -> Result<(), CodecError> {
        self.validate_min(max_object_bytes, minimum)?;
        out.push(self.provider as u8);
        out.extend(self.scope_sha256);
        framed(out, self.object_key.as_bytes())?;
        framed(out, self.version_id.as_bytes())?;
        out.extend(self.size_bytes.to_be_bytes());
        out.extend(self.content_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max_object_bytes: u64) -> Result<Self, CodecError> {
        Self::read_min(r, max_object_bytes, 1)
    }
    pub(crate) fn read_native_slot(
        r: &mut Cursor<'_>,
        max_object_bytes: u64,
    ) -> Result<Self, CodecError> {
        Self::read_min(r, max_object_bytes, 0)
    }
    fn read_min(
        r: &mut Cursor<'_>,
        max_object_bytes: u64,
        minimum: i64,
    ) -> Result<Self, CodecError> {
        let value = Self {
            provider: ObjectProvider::read(r)?,
            scope_sha256: read_hash(r)?,
            object_key: read_object_text(r)?,
            version_id: read_object_text(r)?,
            size_bytes: r.u64()? as i64,
            content_sha256: read_hash(r)?,
        };
        value.validate_min(max_object_bytes, minimum)?;
        Ok(value)
    }
}

/// Immutable-object write target frozen by the original owner before START.
/// It cannot represent an acknowledged object or create a version. Original
/// durable START/ACK, current authority, and exact provider verification are
/// still mandatory; absent provider ACK stays UNKNOWN.
#[derive(Clone, Eq, PartialEq)]
pub struct ImmutableObjectTarget {
    pub provider: ObjectProvider,
    pub scope_sha256: Hash,
    pub object_key: String,
    pub size_bytes: i64,
    pub content_sha256: Hash,
}
impl std::fmt::Debug for ImmutableObjectTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImmutableObjectTarget")
            .field("provider", &self.provider)
            .field("size_bytes", &self.size_bytes)
            .finish_non_exhaustive()
    }
}
impl ImmutableObjectTarget {
    /// Consume exactly one canonical object frame, rejecting a trailing suffix.
    pub fn decode(bytes: &[u8], max_object_bytes: u64) -> Result<Self, CodecError> {
        let mut cursor = Cursor::new(bytes);
        let value = Self::read(&mut cursor, max_object_bytes)?;
        cursor.finish()?;
        Ok(value)
    }

    pub fn validate(&self, max_object_bytes: u64) -> Result<(), CodecError> {
        self.validate_min(max_object_bytes, 1)
    }
    pub(crate) fn validate_native_slot(&self, max_object_bytes: u64) -> Result<(), CodecError> {
        self.validate_min(max_object_bytes, 0)
    }
    fn validate_min(&self, max_object_bytes: u64, minimum: i64) -> Result<(), CodecError> {
        require_object_key(&self.object_key)?;
        if self.size_bytes < minimum || self.size_bytes as u64 > max_object_bytes {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(
        &self,
        out: &mut Vec<u8>,
        max_object_bytes: u64,
    ) -> Result<(), CodecError> {
        self.append_min(out, max_object_bytes, 1)
    }
    pub(crate) fn append_native_slot(
        &self,
        out: &mut Vec<u8>,
        max_object_bytes: u64,
    ) -> Result<(), CodecError> {
        self.append_min(out, max_object_bytes, 0)
    }
    fn append_min(
        &self,
        out: &mut Vec<u8>,
        max_object_bytes: u64,
        minimum: i64,
    ) -> Result<(), CodecError> {
        self.validate_min(max_object_bytes, minimum)?;
        out.push(self.provider as u8);
        out.extend(self.scope_sha256);
        framed(out, self.object_key.as_bytes())?;
        out.extend(self.size_bytes.to_be_bytes());
        out.extend(self.content_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max_object_bytes: u64) -> Result<Self, CodecError> {
        Self::read_min(r, max_object_bytes, 1)
    }
    pub(crate) fn read_native_slot(
        r: &mut Cursor<'_>,
        max_object_bytes: u64,
    ) -> Result<Self, CodecError> {
        Self::read_min(r, max_object_bytes, 0)
    }
    fn read_min(
        r: &mut Cursor<'_>,
        max_object_bytes: u64,
        minimum: i64,
    ) -> Result<Self, CodecError> {
        let value = Self {
            provider: ObjectProvider::read(r)?,
            scope_sha256: read_hash(r)?,
            object_key: read_object_text(r)?,
            size_bytes: r.u64()? as i64,
            content_sha256: read_hash(r)?,
        };
        value.validate_min(max_object_bytes, minimum)?;
        Ok(value)
    }
    /// Verify only that a real immutable reference matches its frozen target.
    /// No new version is manufactured, and no provider ACK is inferred.
    pub fn require_matches(
        &self,
        original: &ImmutableObjectRef,
        max_object_bytes: u64,
    ) -> Result<(), CodecError> {
        self.validate(max_object_bytes)?;
        original.validate(max_object_bytes)?;
        if self.provider != original.provider
            || self.scope_sha256 != original.scope_sha256
            || self.object_key != original.object_key
            || self.size_bytes != original.size_bytes
            || self.content_sha256 != original.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// Original Dataset lifecycle key: its four original names and positive
/// signed version, not URI/native object identity. One canonical value model
/// is shared by every typed media/physical Dataset root and custody holder.
#[derive(Clone, Eq, PartialEq)]
pub struct DatasetVersion {
    pub tenant: String,
    pub catalog: String,
    pub schema: String,
    pub dataset: String,
    pub version: u64,
}
impl DatasetVersion {
    fn name(value: &str) -> Result<(), CodecError> {
        text(value)?;
        if value.chars().count() > 255 || value.len() > 1020 || value.contains('\0') {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn canonical(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        for value in [&self.tenant, &self.catalog, &self.schema, &self.dataset] {
            Self::name(value)?;
            out.extend(
                u32::try_from(value.len())
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
            out.extend(value.as_bytes());
        }
        if self.version == 0 || self.version > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        out.extend(self.version.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        fn name(r: &mut Cursor<'_>) -> Result<String, CodecError> {
            let n = r.u32()? as usize;
            if n > 1020 {
                return Err(CodecError::Bounds);
            }
            let s = String::from_utf8(r.take(n)?.to_vec()).map_err(|_| CodecError::Utf8)?;
            DatasetVersion::name(&s)?;
            Ok(s)
        }
        let v = Self {
            tenant: name(r)?,
            catalog: name(r)?,
            schema: name(r)?,
            dataset: name(r)?,
            version: r.u64()?,
        };
        v.canonical(&mut Vec::new())?;
        Ok(v)
    }
}

const ROOT_REF_DOMAIN: &[u8] = b"PANGROVA-META-IMMUTABLE-ROOT-REF-V17\0";
const WRITER_SCHEMA_VERSION: u16 = 1;
const FORMAT_VERSION: u16 = 1;
const MAX_PHYSICAL_MEMBERS: u64 = 500_000;
/// Original DatasetMediaPageDeclaration.MAX_MEMBERS.
pub(crate) const MAX_MEDIA_MEMBERS: u32 = 100_000_000;
/// Bounded reference only: largest original Dataset names plus exact
/// 1024-byte provider key/version and fixed digests. Never contains a roster.
pub const MAX_ROOT_REF_BYTES: usize = 8192;
/// Exact upper bound for a native immutable object reference given the
/// canonical key byte bound and original version maximum. Same wire codec.
pub(crate) fn native_object_ref_max_bytes(key_bytes: usize) -> Result<usize, CodecError> {
    if key_bytes == 0 || key_bytes > MAX_OBJECT_TEXT_BYTES {
        return Err(CodecError::Bounds);
    }
    Ok(1 + 32 + 2 + key_bytes + 2 + MAX_OBJECT_TEXT_BYTES + 8 + 32)
}
pub(crate) fn native_slot_checkpoint_root_max_bytes(key_bytes: usize) -> Result<usize, CodecError> {
    // Slot-roster roots forbid ancestor; same ManagedFormat owner encoding.
    Ok(ROOT_REF_DOMAIN.len()
        + 1
        + 2
        + 2
        + 1
        + 2
        + crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.len()
        + 1
        + 32
        + 32
        + native_object_ref_max_bytes(key_bytes)?
        + 8
        + 8
        + 32
        + 1)
}

/// Global native custody root has no format byte and retains one exact
/// previous root commitment (32 bytes). All existing domain bounds unchanged.
pub(crate) fn native_global_name_root_max_bytes(key_bytes: usize) -> Result<usize, CodecError> {
    native_slot_checkpoint_root_max_bytes(key_bytes)?
        .checked_add(31)
        .ok_or(CodecError::Bounds)
}

/// Registered known domain root types only. Individual archive chunks and
/// individual physical/media pages are ordinary ImmutableObjectRef objects;
/// they do not become separate current authority roots.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RootType {
    DatasetPhysicalDirectory = 1,
    DatasetExternalMediaDirectory = 2,
    ReceiptArchiveIndex = 3,
    NativeFormatMembership = 4,
    NativeFormatSlotRoster = 5,
    NativePhysicalNameCustody = 6,
    DatasetCustodyIndex = 7,
}
impl RootType {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::DatasetPhysicalDirectory),
            2 => Ok(Self::DatasetExternalMediaDirectory),
            3 => Ok(Self::ReceiptArchiveIndex),
            4 => Ok(Self::NativeFormatMembership),
            5 => Ok(Self::NativeFormatSlotRoster),
            6 => Ok(Self::NativePhysicalNameCustody),
            7 => Ok(Self::DatasetCustodyIndex),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub enum RootOwner {
    Dataset {
        scope_id: Vec<u8>,
        dataset: DatasetVersion,
    },
    ReceiptArchive {
        scope_id: Vec<u8>,
    },
    ManagedFormat {
        scope_id: Vec<u8>,
        format: u8,
        stable_table_sha256: Hash,
    },
    NativePhysicalNames {
        scope_id: Vec<u8>,
        exclusive_namespace_sha256: Hash,
    },
    ObjectVersionCustody {
        scope_id: Vec<u8>,
    },
}
impl RootOwner {
    fn append(&self, kind: RootType, out: &mut Vec<u8>) -> Result<(), CodecError> {
        match (kind, self) {
            (
                RootType::DatasetPhysicalDirectory | RootType::DatasetExternalMediaDirectory,
                Self::Dataset { scope_id, dataset },
            ) => {
                opaque(scope_id)?;
                out.push(1);
                framed(out, scope_id)?;
                dataset.canonical(out)?;
            }
            (RootType::ReceiptArchiveIndex, Self::ReceiptArchive { scope_id }) => {
                opaque(scope_id)?;
                out.push(2);
                framed(out, scope_id)?;
            }
            (
                RootType::NativeFormatMembership | RootType::NativeFormatSlotRoster,
                Self::ManagedFormat {
                    scope_id,
                    format,
                    stable_table_sha256,
                },
            ) => {
                if scope_id != crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
                    || !matches!(*format, 1 | 2)
                    || *stable_table_sha256 == [0; 32]
                {
                    return Err(CodecError::Inconsistent);
                }
                out.push(3);
                framed(out, scope_id)?;
                out.push(*format);
                out.extend(stable_table_sha256);
            }
            (RootType::DatasetCustodyIndex, Self::ObjectVersionCustody { scope_id }) => {
                if scope_id != crate::root::directory::DATASET_CUSTODY_SCOPE {
                    return Err(CodecError::Inconsistent);
                }
                out.push(4);
                framed(out, scope_id)?;
            }
            (
                RootType::NativePhysicalNameCustody,
                Self::NativePhysicalNames {
                    scope_id,
                    exclusive_namespace_sha256,
                },
            ) => {
                if scope_id != crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
                    || *exclusive_namespace_sha256 == [0; 32]
                {
                    return Err(CodecError::Inconsistent);
                }
                out.push(5);
                framed(out, scope_id)?;
                out.extend(exclusive_namespace_sha256);
            }
            _ => return Err(CodecError::Kind),
        }
        Ok(())
    }
    fn read(kind: RootType, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = match r.u8()? {
            1 => Self::Dataset {
                scope_id: read_frame(r, 128)?,
                dataset: DatasetVersion::read(r)?,
            },
            2 => Self::ReceiptArchive {
                scope_id: read_frame(r, 128)?,
            },
            3 => Self::ManagedFormat {
                scope_id: read_frame(r, 128)?,
                format: r.u8()?,
                stable_table_sha256: read_hash(r)?,
            },
            4 => Self::ObjectVersionCustody {
                scope_id: read_frame(r, 128)?,
            },
            5 => Self::NativePhysicalNames {
                scope_id: read_frame(r, 128)?,
                exclusive_namespace_sha256: read_hash(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        value.append(kind, &mut Vec::new())?;
        Ok(value)
    }
    pub fn scope_id(&self) -> &[u8] {
        match self {
            Self::Dataset { scope_id, .. }
            | Self::ReceiptArchive { scope_id }
            | Self::ManagedFormat { scope_id, .. }
            | Self::NativePhysicalNames { scope_id, .. }
            | Self::ObjectVersionCustody { scope_id } => scope_id,
        }
    }
}

/// Domain-specific limits from the actual current committed policy, never
/// caller-selected admission or a cache. Type-specific hard original bounds
/// below still apply even if policy proposes a larger count.
#[derive(Clone, Copy)]
pub struct RootLimits {
    pub max_object_bytes: u64,
    pub max_member_count: u64,
    pub activated_features: u64,
}

/// One exact small canonical registered root pointer. It conveys neither
/// original object verification nor active owner privilege. Same ApplyCore
/// must compare actual current route/owner/ACL/source/ancestor/transfer
/// receipt and exact prior root, then commit new root and operation receipt.
#[derive(Clone, Eq, PartialEq)]
pub struct ImmutableRootRef {
    pub root_type: RootType,
    pub owner: RootOwner,
    pub writer_schema_version: u16,
    pub format_version: u16,
    pub semantic_root_sha256: Hash,
    pub object: ImmutableObjectRef,
    pub member_count: u64,
    pub required_features: u64,
    pub accepted_source_sha256: Hash,
    pub ancestor_sha256: Option<Hash>,
}
impl std::fmt::Debug for ImmutableRootRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImmutableRootRef")
            .field("root_type", &self.root_type)
            .field("member_count", &self.member_count)
            .field("writer_schema_version", &self.writer_schema_version)
            .field("format_version", &self.format_version)
            .finish_non_exhaustive()
    }
}
impl ImmutableRootRef {
    pub fn encode(&self, limits: RootLimits) -> Result<Vec<u8>, CodecError> {
        if self.writer_schema_version != WRITER_SCHEMA_VERSION
            || self.format_version != FORMAT_VERSION
        {
            return Err(CodecError::Schema);
        }
        if limits.max_object_bytes == 0
            || limits.max_member_count == 0
            || self.member_count > limits.max_member_count
            || self.member_count > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        if self.required_features & !limits.activated_features != 0 {
            return Err(CodecError::Feature);
        }
        match self.root_type {
            RootType::DatasetPhysicalDirectory if self.member_count > MAX_PHYSICAL_MEMBERS => {
                return Err(CodecError::Bounds)
            }
            RootType::DatasetExternalMediaDirectory
                if self.member_count == 0 || self.member_count > MAX_MEDIA_MEMBERS as u64 =>
            {
                return Err(CodecError::Bounds)
            }
            RootType::ReceiptArchiveIndex if self.member_count == 0 => {
                return Err(CodecError::Bounds)
            }
            RootType::NativeFormatMembership | RootType::NativeFormatSlotRoster => {
                let RootOwner::ManagedFormat { format, .. } = &self.owner else {
                    return Err(CodecError::Kind);
                };
                let max = match format {
                    1 => 100_000,
                    2 => 1_048_576,
                    _ => return Err(CodecError::Kind),
                };
                if self.member_count == 0
                    || self.member_count > max
                    || self.required_features != crate::managed::format::MANAGED_SOURCE_FEATURES
                {
                    return Err(CodecError::Bounds);
                }
            }
            RootType::DatasetCustodyIndex
                if self.member_count == 0 || self.required_features & 16 == 0 =>
            {
                return Err(CodecError::Bounds)
            }
            RootType::NativePhysicalNameCustody
                if self.member_count == 0
                    || self.required_features
                        != crate::managed::format::MANAGED_SOURCE_FEATURES =>
            {
                return Err(CodecError::Bounds)
            }
            _ => {}
        }
        let mut out = ROOT_REF_DOMAIN.to_vec();
        out.push(self.root_type as u8);
        out.extend(self.writer_schema_version.to_be_bytes());
        out.extend(self.format_version.to_be_bytes());
        self.owner.append(self.root_type, &mut out)?;
        out.extend(self.semantic_root_sha256);
        self.object.append(&mut out, limits.max_object_bytes)?;
        out.extend(self.member_count.to_be_bytes());
        out.extend(self.required_features.to_be_bytes());
        out.extend(self.accepted_source_sha256);
        match &self.ancestor_sha256 {
            None => out.push(0),
            Some(digest) => {
                out.push(1);
                out.extend(digest);
            }
        }
        if out.len() > MAX_ROOT_REF_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    pub fn decode(bytes: &[u8], limits: RootLimits) -> Result<Self, CodecError> {
        if bytes.len() > MAX_ROOT_REF_BYTES || !bytes.starts_with(ROOT_REF_DOMAIN) {
            return Err(CodecError::Schema);
        }
        let mut r = Cursor::new(&bytes[ROOT_REF_DOMAIN.len()..]);
        let root_type = RootType::read(&mut r)?;
        let value = Self {
            root_type,
            writer_schema_version: r.u16()?,
            format_version: r.u16()?,
            owner: RootOwner::read(root_type, &mut r)?,
            semantic_root_sha256: read_hash(&mut r)?,
            object: ImmutableObjectRef::read(&mut r, limits.max_object_bytes)?,
            member_count: r.u64()?,
            required_features: r.u64()?,
            accepted_source_sha256: read_hash(&mut r)?,
            ancestor_sha256: match r.u8()? {
                0 => None,
                1 => Some(read_hash(&mut r)?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        r.finish()?;
        if value.encode(limits)?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
    /// Exact canonical typed root identity, distinct from semantic and
    /// immutable full-object content digests.
    pub fn commitment(&self, limits: RootLimits) -> Result<Hash, CodecError> {
        Ok(Sha256::digest(self.encode(limits)?).into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn object(provider: ObjectProvider) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider,
            scope_sha256: [1; 32],
            object_key: "immutable/pages/object".into(),
            version_id: "original-version".into(),
            size_bytes: 372,
            content_sha256: [2; 32],
        }
    }
    fn target(reference: &ImmutableObjectRef) -> ImmutableObjectTarget {
        ImmutableObjectTarget {
            provider: reference.provider,
            scope_sha256: reference.scope_sha256,
            object_key: reference.object_key.clone(),
            size_bytes: reference.size_bytes,
            content_sha256: reference.content_sha256,
        }
    }
    #[test]
    fn exact_original_ref_and_target_roundtrip_same_byte_contract() {
        for provider in [ObjectProvider::S3, ObjectProvider::Oss] {
            let reference = object(provider);
            let expected = target(&reference);
            let mut bytes = Vec::new();
            reference.append(&mut bytes, 1024).unwrap();
            let mut cursor = Cursor::new(&bytes);
            assert_eq!(
                ImmutableObjectRef::read(&mut cursor, 1024).unwrap(),
                reference
            );
            cursor.finish().unwrap();
            let mut target_bytes = Vec::new();
            expected.append(&mut target_bytes, 1024).unwrap();
            let mut cursor = Cursor::new(&target_bytes);
            assert_eq!(
                ImmutableObjectTarget::read(&mut cursor, 1024).unwrap(),
                expected
            );
            cursor.finish().unwrap();
            assert!(expected.require_matches(&reference, 1024).is_ok());
            assert_ne!(bytes, target_bytes); // unversioned reservation cannot be decoded as acknowledged ref
            assert!(ImmutableObjectRef::read(&mut Cursor::new(&target_bytes), 1024).is_err());
        }
    }
    #[test]
    fn no_fake_or_unqualified_version_or_noncanonical_key() {
        let mut reference = object(ObjectProvider::S3);
        for bad in ["", "null", "bad version", "\u{0000}", "\u{0085}"] {
            reference.version_id = bad.into();
            assert!(reference.validate(1024).is_err());
        }
        reference.version_id = "actual".into();
        for bad in [
            "",
            "/root/object",
            "root//object",
            "root/../object",
            "root/./object",
            "root/%2f",
            "root/bad?key",
            "root/a b",
            "root/\\",
        ] {
            reference.object_key = bad.into();
            assert!(reference.validate(1024).is_err());
        }
        reference.object_key = "对象/实际".into();
        assert!(reference.validate(372).is_ok());
        assert!(reference.validate(371).is_err());
        reference.size_bytes = 0;
        assert!(reference.validate(1024).is_err());
        reference.size_bytes = -1;
        assert!(reference.validate(1024).is_err());
    }
    #[test]
    fn every_original_target_fact_matches_exact_acknowledged_ref() {
        let reference = object(ObjectProvider::S3);
        let expected = target(&reference);
        let mutations: Vec<fn(&mut ImmutableObjectRef)> = vec![
            |r| r.provider = ObjectProvider::Oss,
            |r| r.scope_sha256 = [9; 32],
            |r| r.object_key.push('x'),
            |r| r.size_bytes += 1,
            |r| r.content_sha256 = [9; 32],
            |r| r.version_id = "null".into(),
        ];
        for mutate in mutations {
            let mut wrong = reference.clone();
            mutate(&mut wrong);
            assert!(expected.require_matches(&wrong, 1024).is_err());
        }
        // A different valid immutable version can match the target shape only.
        // The ORIGINAL durable ACK owner selects actual version, never this model.
        let mut another = reference.clone();
        another.version_id = "different-valid-version".into();
        assert!(expected.require_matches(&another, 1024).is_ok());
    }

    fn dataset() -> DatasetVersion {
        DatasetVersion {
            tenant: "tenant".into(),
            catalog: "catalog".into(),
            schema: "schema".into(),
            dataset: "dataset".into(),
            version: 1,
        }
    }
    fn limits() -> RootLimits {
        RootLimits {
            max_object_bytes: 8 * 1024 * 1024,
            max_member_count: 100_000_000,
            activated_features: 7,
        }
    }
    fn root(kind: RootType) -> ImmutableRootRef {
        let owner = match kind {
            RootType::DatasetPhysicalDirectory | RootType::DatasetExternalMediaDirectory => {
                RootOwner::Dataset {
                    scope_id: b"tenant-dataset".to_vec(),
                    dataset: dataset(),
                }
            }
            RootType::ReceiptArchiveIndex => RootOwner::ReceiptArchive {
                scope_id: b"original-ledger".to_vec(),
            },
            RootType::NativeFormatMembership | RootType::NativeFormatSlotRoster => {
                RootOwner::ManagedFormat {
                    scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                    format: 1,
                    stable_table_sha256: [7; 32],
                }
            }
            RootType::DatasetCustodyIndex => RootOwner::ObjectVersionCustody {
                scope_id: crate::root::directory::DATASET_CUSTODY_SCOPE.to_vec(),
            },
            RootType::NativePhysicalNameCustody => RootOwner::NativePhysicalNames {
                scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                exclusive_namespace_sha256: [8; 32],
            },
        };
        ImmutableRootRef {
            root_type: kind,
            owner,
            writer_schema_version: 1,
            format_version: 1,
            semantic_root_sha256: [3; 32],
            object: object(ObjectProvider::S3),
            member_count: 1,
            required_features: 2,
            accepted_source_sha256: [4; 32],
            ancestor_sha256: None,
        }
    }
    #[test]
    fn exact_registered_root_types_and_distinct_object_semantic_and_reference_hash() {
        for kind in [
            RootType::DatasetPhysicalDirectory,
            RootType::DatasetExternalMediaDirectory,
            RootType::ReceiptArchiveIndex,
        ] {
            let mut v = root(kind);
            let encoded = v.encode(limits()).unwrap();
            assert!(ImmutableRootRef::decode(&encoded, limits()).unwrap() == v);
            let digest = v.commitment(limits()).unwrap();
            assert_ne!(digest, v.semantic_root_sha256);
            assert_ne!(digest, v.object.content_sha256);
            v.ancestor_sha256 = Some([5; 32]);
            assert_ne!(digest, v.commitment(limits()).unwrap());
            let encoded = v.encode(limits()).unwrap();
            assert!(ImmutableRootRef::decode(&encoded, limits()).unwrap() == v);
        }
    }
    #[test]
    fn registered_types_round_trip_the_same_canonical_bytes_as_java() {
        let limits = RootLimits {
            activated_features: 31 | crate::managed::format::MANAGED_SOURCE_FEATURES,
            ..limits()
        };
        let vectors=include_str!("../../../../pangrova-metastore-client/src/test/resources/immutable-root-wire-registry.tsv").lines().collect::<Vec<_>>();
        assert_eq!(vectors.len(), 10);
        for row in vectors {
            let parts = row.split('\t').collect::<Vec<_>>();
            let tag: u8 = parts[1].parse().unwrap();
            let body = parts[3]
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>();
            if tag == 0 {
                assert!(ImmutableRootRef::decode(&body, limits).is_err());
                continue;
            }
            let value = ImmutableRootRef::decode(&body, limits).unwrap();
            assert_eq!(value.root_type as u8, tag);
            if matches!(tag, 4 | 5) {
                match &value.owner {
                    RootOwner::ManagedFormat {
                        format,
                        stable_table_sha256,
                        ..
                    } => {
                        assert_eq!(*format, parts[2].parse::<u8>().unwrap());
                        assert_eq!(*stable_table_sha256, [7; 32]);
                    }
                    _ => panic!("wrong native root owner"),
                }
            }
            assert_eq!(value.encode(limits).unwrap(), body);
        }
    }

    #[test]
    fn owner_scope_and_all_original_identity_fields_bound() {
        let v = root(RootType::DatasetExternalMediaDirectory);
        let digest = v.commitment(limits()).unwrap();
        let mut changed = v.clone();
        changed.owner = RootOwner::ReceiptArchive {
            scope_id: b"tenant-dataset".to_vec(),
        };
        assert_eq!(changed.encode(limits()).err(), Some(CodecError::Kind));
        let changes: Vec<fn(&mut ImmutableRootRef)> = vec![
            |r| r.object.provider = ObjectProvider::Oss,
            |r| r.object.scope_sha256 = [9; 32],
            |r| r.object.object_key.push('x'),
            |r| r.object.version_id.push('x'),
            |r| r.object.size_bytes += 1,
            |r| r.object.content_sha256 = [9; 32],
            |r| r.semantic_root_sha256 = [9; 32],
            |r| r.member_count += 1,
            |r| r.accepted_source_sha256 = [9; 32],
            |r| r.required_features = 1,
            |r| r.ancestor_sha256 = Some([9; 32]),
            |r| {
                if let RootOwner::Dataset { scope_id, .. } = &mut r.owner {
                    scope_id.push(99);
                }
            },
            |r| {
                if let RootOwner::Dataset { dataset, .. } = &mut r.owner {
                    dataset.version += 1;
                }
            },
        ];
        for mutate in changes {
            let mut other = v.clone();
            mutate(&mut other);
            assert_ne!(digest, other.commitment(limits()).unwrap());
        }
    }
    #[test]
    fn fail_closed_unknown_type_schema_feature_noncanonical_and_policy_bound() {
        let v = root(RootType::DatasetExternalMediaDirectory);
        let mut bytes = v.encode(limits()).unwrap();
        bytes[ROOT_REF_DOMAIN.len()] = 99;
        assert_eq!(
            ImmutableRootRef::decode(&bytes, limits()).err(),
            Some(CodecError::Kind)
        );
        let mut bytes = v.encode(limits()).unwrap();
        bytes.push(0);
        assert!(ImmutableRootRef::decode(&bytes, limits()).is_err());
        let mut bad = v.clone();
        bad.writer_schema_version = 2;
        assert_eq!(bad.encode(limits()).err(), Some(CodecError::Schema));
        bad = v.clone();
        bad.required_features = 8;
        assert_eq!(bad.encode(limits()).err(), Some(CodecError::Feature));
        bad = v.clone();
        bad.member_count = MAX_MEDIA_MEMBERS as u64 + 1;
        assert_eq!(
            bad.encode(RootLimits {
                max_member_count: u64::MAX,
                ..limits()
            })
            .err(),
            Some(CodecError::Bounds)
        );
        bad = root(RootType::DatasetPhysicalDirectory);
        bad.member_count = 0;
        assert!(bad.encode(limits()).is_ok());
        bad.member_count = MAX_PHYSICAL_MEMBERS + 1;
        assert_eq!(bad.encode(limits()).err(), Some(CodecError::Bounds));
        bad = root(RootType::ReceiptArchiveIndex);
        bad.member_count = 0;
        assert_eq!(bad.encode(limits()).err(), Some(CodecError::Bounds));
    }
    #[test]
    fn largest_original_identity_fits_one_small_reference_without_member_payload() {
        let mut v = root(RootType::DatasetExternalMediaDirectory);
        let name = "\u{10000}".repeat(255);
        v.owner = RootOwner::Dataset {
            scope_id: vec![9; 128],
            dataset: DatasetVersion {
                tenant: name.clone(),
                catalog: name.clone(),
                schema: name.clone(),
                dataset: name,
                version: i64::MAX as u64,
            },
        };
        v.member_count = MAX_MEDIA_MEMBERS as u64;
        v.object.object_key = "k".repeat(1024);
        v.object.version_id = "v".repeat(1024);
        v.ancestor_sha256 = Some([9; 32]);
        let bytes = v.encode(limits()).unwrap();
        assert!(bytes.len() < MAX_ROOT_REF_BYTES);
        assert!(ImmutableRootRef::decode(&bytes, limits()).unwrap() == v);
    }
}
