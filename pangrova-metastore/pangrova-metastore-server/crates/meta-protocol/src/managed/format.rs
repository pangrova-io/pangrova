//! Original managed Iceberg/Paimon catalog pointer identities. The SDK owns
//! native metadata, snapshots/manifests and file selection. Meta holds one
//! current typed pointer and the original accepted immutable membership root,
//! never one authoritative row per file/snapshot or external writable catalog.
mod iceberg;
mod membership_archive;
mod iceberg_prepare;
pub use iceberg_prepare::{IcebergSdkCandidate,IcebergWriterVote};
mod ordinary_admit;
mod native_control;
mod native_probe;
mod native_reserve;
mod native_checkpoint;
pub use native_checkpoint::NativeWindowWitness;
pub use native_reserve::NativeOriginalReservation;
pub use native_probe::ManagedNativeSlotQuery;
pub use native_control::{NativeSlotControl, NativeControlStep, SelectedNativePages, native_effect_operation};
pub use ordinary_admit::{OrdinaryNativeAdmission,OrdinaryNativeRequest,OrdinaryNativeQuery,reserve_first_original};
mod private_materialization_admit;
pub use private_materialization_admit::{PrivateNativeAdmission,PrivateNativeRequest,PrivateNativeQuery,PrivateNativeObservation,PrivateNativePreparedQuery,PrivateNativeTerminal,private_native_declaration};

pub use membership_archive::IcebergMembershipArchive;
mod paimon;

pub use iceberg::{IcebergAccepted, IcebergHead};
pub use paimon::{PaimonAccepted, PaimonHead};

use crate::{
    command::{framed, read_frame},
    index::Hash,
    object::{
        self, ImmutableObjectRef, ImmutableRootRef, ObjectProvider, RootLimits, RootOwner, RootType,
    },
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::acl::{TableIdentity, FEATURE_SOURCE_PUBLICATION},
    source::catalog::{CatalogDescriptor, CatalogState, CatalogType, DeploymentUse, RoutePolicy},
    source::publication::{self as source, DdlExecutionOwner},
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};
pub const FEATURE_MANAGED_FORMAT: u64 = 2048;
pub const MANAGED_SOURCE_FEATURES: u64 = FEATURE_SOURCE_PUBLICATION | FEATURE_MANAGED_FORMAT;
/// Current original source schema and the managed-format capability are one
/// inseparable activation pair; no old source-only decoder or deployment.
pub fn require_source_feature_pair(features: u64) -> Result<(), CodecError> {
    if !matches!(
        features & MANAGED_SOURCE_FEATURES,
        0 | MANAGED_SOURCE_FEATURES
    ) {
        return Err(CodecError::Feature);
    }
    Ok(())
}
#[cfg(test)]
#[test]
fn source_feature_pair_has_no_legacy_activation() {
    assert!(require_source_feature_pair(0).is_ok());
    assert!(require_source_feature_pair(MANAGED_SOURCE_FEATURES).is_ok());
    assert!(require_source_feature_pair(FEATURE_SOURCE_PUBLICATION).is_err());
    assert!(require_source_feature_pair(FEATURE_MANAGED_FORMAT).is_err());
}

pub const MAX_ICEBERG_MEMBERS: u64 = 100_000;
pub const MAX_PAIMON_MEMBERS: u64 = 1_048_576;
pub const MAX_NATIVE_METADATA_BYTES: u64 = i64::MAX as u64;
pub const MAX_PAIMON_WIRE_BYTES: u64 = 4 * 1024 * 1024;
pub const MAX_NATIVE_MEMBERSHIP_BYTES: u64 = 64 * 1024 * 1024 * 1024;
pub const MAX_NATIVE_JOURNAL_BYTES: usize = crate::source::acl::MAX_ACL_CELL_BYTES;
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nonzero(v: &Hash) -> Result<(), CodecError> {
    if v == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn digest(domain: &[u8], p: &[u8]) -> Hash {
    let mut h = Sha256::new();
    h.update(domain);
    h.update(p);
    h.finalize().into()
}
fn text(p: &mut Vec<u8>, v: &str) -> Result<(), CodecError> {
    crate::command::text(v)?;
    if v.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, v.as_bytes())
}
fn read_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let v = String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?;
    text(&mut Vec::new(), &v)?;
    Ok(v)
}
fn uuid(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
fn require_uuid(v: &[u8; 16]) -> Result<(), CodecError> {
    if *v == [0; 16] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn optional_hash(p: &mut Vec<u8>, v: Option<Hash>) -> Result<(), CodecError> {
    match v {
        None => p.push(0),
        Some(h) => {
            nonzero(&h)?;
            p.push(1);
            p.extend(h)
        }
    }
    Ok(())
}
fn read_optional_hash(r: &mut Cursor<'_>) -> Result<Option<Hash>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(hash(r)?)),
        _ => Err(CodecError::Kind),
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ManagedFormat {
    Iceberg,
    Paimon,
}
impl ManagedFormat {
    pub fn tag(self) -> u8 {
        match self {
            Self::Iceberg => 1,
            Self::Paimon => 2,
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Iceberg),
            2 => Ok(Self::Paimon),
            _ => Err(CodecError::Kind),
        }
    }
    pub fn connector(self) -> &'static str {
        match self {
            Self::Iceberg => "iceberg",
            Self::Paimon => "paimon",
        }
    }
    pub fn max_members(self) -> u64 {
        match self {
            Self::Iceberg => MAX_ICEBERG_MEMBERS,
            Self::Paimon => MAX_PAIMON_MEMBERS,
        }
    }
}
/// The original verified catalog configuration must select this mode; a
/// wire caller cannot declare a writable external SDK catalog as managed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedNativeAuthority {
    InternalMetaManaged { namespace_id: Vec<u8> },
    ExternalProvider,
}
impl ManagedNativeAuthority {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::InternalMetaManaged { namespace_id } => {
                crate::command::opaque(namespace_id)?;
                p.push(1);
                framed(p, namespace_id)?;
            }
            Self::ExternalProvider => p.push(2),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => {
                let namespace_id = read_frame(r, 128)?;
                crate::command::opaque(&namespace_id)?;
                Ok(Self::InternalMetaManaged { namespace_id })
            }
            2 => Ok(Self::ExternalProvider),
            _ => Err(CodecError::Kind),
        }
    }
}
pub(crate) fn canonical_root(uri: &str) -> Result<(ObjectProvider, &str, &str), CodecError> {
    let (provider, rest) = if let Some(s) = uri.strip_prefix("s3://") {
        (ObjectProvider::S3, s)
    } else if let Some(s) = uri.strip_prefix("oss://") {
        (ObjectProvider::Oss, s)
    } else {
        return Err(CodecError::Inconsistent);
    };
    let (host, key) = rest.split_once('/').ok_or(CodecError::Inconsistent)?;
    if host.is_empty()
        || host.len() > 253
        || host.split('.').any(|v| {
            v.is_empty()
                || v.starts_with('-')
                || v.ends_with('-')
                || !v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        || uri.len() > 8192
    {
        return Err(CodecError::NonCanonical);
    }
    object::require_object_key(key)?;
    Ok((provider, host, key))
}
/// Exact externally signed source-private proof namespace. This typed
/// value is not a grant: actual selected source policy and provider role
/// must prove the same immutable policy SHA before either read or effect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeProofNamespace {
    pub root_uri: String,
    pub provider_scope_sha256: Hash,
    pub exclusive_namespace_sha256: Hash,
    pub signed_policy_sha256: Hash,
    pub original_signed_policy: ImmutableObjectRef,
}
impl NativeProofNamespace {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let (provider, _, root) = canonical_root(&self.root_uri)?;
        text(p, &self.root_uri)?;
        nonzero(&self.provider_scope_sha256)?;
        nonzero(&self.exclusive_namespace_sha256)?;
        nonzero(&self.signed_policy_sha256)?;
        p.extend(self.provider_scope_sha256);
        p.extend(self.exclusive_namespace_sha256);
        p.extend(self.signed_policy_sha256);
        let key = format!(
            "{root}/native-policy/{}.bin",
            source::hex(&self.signed_policy_sha256)
        );
        if self.original_signed_policy.provider != provider
            || self.original_signed_policy.scope_sha256 != self.provider_scope_sha256
            || self.original_signed_policy.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        self.original_signed_policy.append(
            p,
            crate::managed::policy::MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES,
        )
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            root_uri: read_text(r)?,
            provider_scope_sha256: hash(r)?,
            exclusive_namespace_sha256: hash(r)?,
            signed_policy_sha256: hash(r)?,
            original_signed_policy: ImmutableObjectRef::read(
                r,
                crate::managed::policy::MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES,
            )?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_disjoint(&self, identity: &ManagedFormatIdentity) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        identity.append(&mut Vec::new())?;
        let (p, h, key) = canonical_root(&self.root_uri)?;
        let (other, host, data) = canonical_root(&identity.table_root)?;
        let overlaps = |a: &str, b: &str| {
            a == b
                || a.strip_prefix(b).is_some_and(|r| r.starts_with('/'))
                || b.strip_prefix(a).is_some_and(|r| r.starts_with('/'))
        };
        if p == other
            && (h.eq_ignore_ascii_case(host)
                || self.provider_scope_sha256 == identity.storage_namespace_sha256)
            && overlaps(key, data)
        {
            return Err(CodecError::Inconsistent);
        }
        if self.provider_scope_sha256 == identity.storage_namespace_sha256
            && (p != other || !h.eq_ignore_ascii_case(host))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn key(&self, relative: &str) -> Result<String, CodecError> {
        self.append(&mut Vec::new())?;
        object::require_object_key(relative)?;
        let (_, _, root) = canonical_root(&self.root_uri)?;
        let key = format!("{root}/{relative}");
        object::require_object_key(&key)?;
        Ok(key)
    }
    pub fn require_object(
        &self,
        object: &ImmutableObjectRef,
        expected_key: &str,
        max: u64,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        object.validate(max)?;
        let (provider, _, root) = canonical_root(&self.root_uri)?;
        if object.provider != provider
            || object.scope_sha256 != self.provider_scope_sha256
            || object.object_key != expected_key
            || object
                .object_key
                .strip_prefix(root)
                .is_none_or(|r| !r.starts_with('/') || r.len() < 2)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn membership_key(
        &self,
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
        fingerprint: Hash,
    ) -> Result<String, CodecError> {
        self.require_disjoint(identity)?;
        self.key(&format!(
            "native-membership/{}/{}.bin",
            source::hex(&identity.stable_identity(format)?),
            source::hex(&fingerprint)
        ))
    }
    pub(crate) fn request_key(
        &self,
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
        fingerprint: Hash,
    ) -> Result<String, CodecError> {
        self.require_disjoint(identity)?;
        self.key(&format!(
            "native-request/{}/{}.bin",
            source::hex(&identity.stable_identity(format)?),
            source::hex(&fingerprint)
        ))
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedFormatIdentity {
    pub table: TableIdentity,
    pub deployment_incarnation: String,
    pub deployment_revision: u64,
    pub table_uuid: [u8; 16],
    pub table_root: String,
    pub storage_namespace_sha256: Hash,
    pub native_catalog_namespace_id: Vec<u8>,
}
impl ManagedFormatIdentity {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.table.append(p)?;
        text(p, &self.deployment_incarnation)?;
        if self.deployment_revision == 0 || self.deployment_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        require_uuid(&self.table_uuid)?;
        canonical_root(&self.table_root)?;
        nonzero(&self.storage_namespace_sha256)?;
        crate::command::opaque(&self.native_catalog_namespace_id)?;
        p.extend(self.deployment_revision.to_be_bytes());
        p.extend(self.table_uuid);
        text(p, &self.table_root)?;
        p.extend(self.storage_namespace_sha256);
        framed(p, &self.native_catalog_namespace_id)?;
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            table: TableIdentity::read(r)?,
            deployment_incarnation: read_text(r)?,
            deployment_revision: r.u64()?,
            table_uuid: uuid(r)?,
            table_root: read_text(r)?,
            storage_namespace_sha256: hash(r)?,
            native_catalog_namespace_id: read_frame(r, 128)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Stable original table/physical-root identity, independent of mutable
    /// table name or descriptor revision, for immutable historical membership.
    pub fn stable_identity(&self, format: ManagedFormat) -> Result<Hash, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = vec![format.tag()];
        for v in [
            &self.table.catalog,
            &self.deployment_incarnation,
            &self.table.tenant,
            &self.table_root,
        ] {
            text(&mut p, v)?;
        }
        p.extend(self.table_uuid);
        p.extend(self.storage_namespace_sha256);
        framed(&mut p, &self.native_catalog_namespace_id)?;
        Ok(digest(
            b"PANGROVA-META-MANAGED-FORMAT-STABLE-OWNER-V1\0",
            &p,
        ))
    }
    pub fn require_original_object(
        &self,
        object: &ImmutableObjectRef,
        max: u64,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        object.validate(max)?;
        let (provider, _, prefix) = canonical_root(&self.table_root)?;
        if object.provider != provider
            || object.scope_sha256 != self.storage_namespace_sha256
            || object
                .object_key
                .strip_prefix(prefix)
                .is_none_or(|rest| !rest.starts_with('/') || rest.len() < 2)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn object_uri(&self, object: &ImmutableObjectRef, max: u64) -> Result<String, CodecError> {
        self.require_original_object(object, max)?;
        let (_, host, _) = canonical_root(&self.table_root)?;
        Ok(format!(
            "{}://{host}/{}",
            if object.provider == ObjectProvider::S3 {
                "s3"
            } else {
                "oss"
            },
            object.object_key
        ))
    }
    /// Exact current catalog projection; managed ownership separately must be
    /// installed by original independently verified configuration, never this
    /// structural validation or a provider string.
    pub fn require_catalog_projection(
        &self,
        format: ManagedFormat,
        catalog: &CatalogDescriptor,
    ) -> Result<(), CodecError> {
        self.require_catalog_use(format, catalog, DeploymentUse::Serving)
    }

    /// Original retained-only deployment, not an ordinary table, SQL reader, or native writer grant.
    /// The current and immutable original revision must agree, including native owner and config receipt.
    pub fn require_private_paimon_projection(
        &self,
        current: &CatalogDescriptor,
        history: &CatalogDescriptor,
    ) -> Result<(), CodecError> {
        if current != history {
            return Err(CodecError::Inconsistent);
        }
        self.require_catalog_use(ManagedFormat::Paimon, current, DeploymentUse::PrivateRetainedMetadata)
    }

    fn require_catalog_use(
        &self,
        format: ManagedFormat,
        catalog: &CatalogDescriptor,
        required: DeploymentUse,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        catalog.commitment()?;
        if catalog.name != self.table.catalog
            || catalog.incarnation != self.deployment_incarnation
            || catalog.revision != self.deployment_revision
            || catalog.catalog_type != CatalogType::Connector
            || catalog.provider != format.connector()
            || catalog.state != CatalogState::Active
            || catalog.deployment_use != required
            || !catalog.allowed_tenants.is_empty()
                && !catalog.allowed_tenants.contains(&self.table.tenant)
        {
            return Err(CodecError::Inconsistent);
        }
        let storage = catalog.storage.as_ref().ok_or(CodecError::Inconsistent)?;
        let provider = canonical_root(&self.table_root)?.0;
        if (if provider == ObjectProvider::S3 {
            storage.s3
        } else {
            storage.oss
        }) != RoutePolicy::RequireStandardBinding
            || catalog.native_format_owner.as_ref()
                != Some(&ManagedNativeAuthority::InternalMetaManaged {
                    namespace_id: self.native_catalog_namespace_id.clone(),
                })
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Original Java CatalogObjectMembership v1 semantic digest. Exact unsigned
/// UTF-8 order, no whole member roster or native metadata copies in Meta.
/// Pure structural accumulator only: selected original SDK closure and
/// actual independently verified provider receipt stream are required.
pub struct NativeMembershipDigest {
    namespace: String,
    root: String,
    format: ManagedFormat,
    last: Option<Vec<u8>>,
    count: u64,
    bytes: u64,
    hash: Sha256,
}
impl NativeMembershipDigest {
    fn field(h: &mut Sha256, b: &[u8]) -> Result<(), CodecError> {
        h.update(
            u32::try_from(b.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        h.update(b);
        Ok(())
    }
    fn bytes(v: &str) -> Result<&[u8], CodecError> {
        if v.is_empty()
            || v.contains('\0')
            || v.chars().all(char::is_whitespace)
            || v.encode_utf16().count() > 8192
        {
            return Err(CodecError::Bounds);
        }
        Ok(v.as_bytes())
    }
    pub fn new(
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
    ) -> Result<Self, CodecError> {
        identity.append(&mut Vec::new())?;
        Self::from_scope(
            source::hex(&identity.storage_namespace_sha256),
            identity.table_root.clone(),
            format,
        )
    }
    fn from_scope(
        namespace: String,
        root: String,
        format: ManagedFormat,
    ) -> Result<Self, CodecError> {
        canonical_root(&root)?;
        let mut hash = Sha256::new();
        Self::field(&mut hash, b"pangrova-catalog-object-members-v1")?;
        Self::field(&mut hash, Self::bytes(&namespace)?)?;
        Self::field(&mut hash, Self::bytes(&root)?)?;
        Ok(Self {
            namespace,
            root,
            format,
            last: None,
            count: 0,
            bytes: 0,
            hash,
        })
    }
    pub fn observe(
        &mut self,
        selected_uri: &str,
        expected_bytes: Option<u64>,
        namespace: &str,
        uri: &str,
        version: &str,
        size: u64,
        sha256: Hash,
    ) -> Result<(), CodecError> {
        if selected_uri != uri
            || namespace != self.namespace
            || expected_bytes.is_some_and(|v| v != size)
            || size > i64::MAX as u64
            || version == "null"
        {
            return Err(CodecError::Inconsistent);
        }
        let (provider, host, prefix) = canonical_root(&self.root)?;
        let (p, h, key) = canonical_root(uri)?;
        if p != provider
            || h != host
            || key
                .strip_prefix(prefix)
                .is_none_or(|v| !v.starts_with('/') || v.len() < 2)
        {
            return Err(CodecError::Inconsistent);
        }
        object::require_object_version(version)?;
        let path = Self::bytes(uri)?;
        if self.last.as_ref().is_some_and(|v| v.as_slice() >= path)
            || self.count >= self.format.max_members()
        {
            return Err(CodecError::Inconsistent);
        }
        Self::field(&mut self.hash, path)?;
        Self::field(&mut self.hash, Self::bytes(version)?)?;
        self.hash.update(size.to_be_bytes());
        self.hash.update(sha256);
        self.last = Some(path.to_vec());
        self.count += 1;
        self.bytes = self.bytes.checked_add(size).ok_or(CodecError::Bounds)?;
        Ok(())
    }
    pub fn finish(self, expected_count: u64) -> Result<(Hash, u64, u64), CodecError> {
        if self.count == 0 || self.count != expected_count {
            return Err(CodecError::Inconsistent);
        }
        Ok((self.hash.finalize().into(), self.count, self.bytes))
    }
}
/// Original old reference_revision values are generated UUID v4. New v8
/// values reserve two high counter bits outside RFC variant; injective over
/// every positive u64 under the sole global source scope. Actual issuance
/// requires the selected never-reused counter (not this codec alone).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct PaimonReferenceRevision(pub [u8; 16]);
impl PaimonReferenceRevision {
    pub fn from_original_v4(v: [u8; 16]) -> Result<Self, CodecError> {
        require_uuid(&v)?;
        if v[6] >> 4 != 4 || v[8] >> 6 != 2 {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self(v))
    }
    pub fn from_sequence(sequence: u64) -> Result<Self, CodecError> {
        if sequence == 0 {
            return Err(CodecError::Bounds);
        }
        let mut v = [0u8; 16];
        v[..8].copy_from_slice(&[
            b'P',
            b'A',
            b'N',
            b'G',
            b'R',
            b'O',
            0x80,
            (sequence >> 62) as u8,
        ]);
        v[8..].copy_from_slice(&(sequence & ((1u64 << 62) - 1)).to_be_bytes());
        v[8] |= 0x80;
        Ok(Self(v))
    }
    pub fn sequence(self) -> Result<Option<u64>, CodecError> {
        if self.0[6] >> 4 == 4 {
            Self::from_original_v4(self.0)?;
            return Ok(None);
        }
        if self.0[..7] != [b'P', b'A', b'N', b'G', b'R', b'O', 0x80]
            || self.0[7] > 3
            || self.0[8] >> 6 != 2
        {
            return Err(CodecError::Inconsistent);
        }
        let mut low: [u8; 8] = self.0[8..].try_into().map_err(|_| CodecError::Truncated)?;
        low[0] &= 0x3f;
        let seq = (u64::from(self.0[7]) << 62) | u64::from_be_bytes(low);
        if Self::from_sequence(seq)? != self {
            return Err(CodecError::NonCanonical);
        }
        Ok(Some(seq))
    }
    fn append(self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.sequence()?;
        p.extend(self.0);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self(uuid(r)?);
        v.sequence()?;
        Ok(v)
    }
}

/// Original accepted format-independent membership seal, backed by the
/// separately verified immutable external exact-receipt stream. Native SDK
/// metadata remains original owner; pointer root is proof, not payload cache.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FormatMembership {
    pub root: ImmutableRootRef,
    pub proof_namespace: NativeProofNamespace,
    pub original_sdk_closure_sha256: Hash,
    pub original_verified_slots_sha256: Hash,
}
impl FormatMembership {
    fn limits(format: ManagedFormat) -> RootLimits {
        RootLimits {
            max_object_bytes: MAX_NATIVE_MEMBERSHIP_BYTES,
            max_member_count: format.max_members(),
            activated_features: MANAGED_SOURCE_FEATURES,
        }
    }
    fn append(
        &self,
        p: &mut Vec<u8>,
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
        fingerprint: Hash,
    ) -> Result<(), CodecError> {
        nonzero(&self.original_sdk_closure_sha256)?;
        nonzero(&self.original_verified_slots_sha256)?;
        nonzero(&fingerprint)?;
        let owner = RootOwner::ManagedFormat {
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            format: format.tag(),
            stable_table_sha256: identity.stable_identity(format)?,
        };
        let expected_key = self
            .proof_namespace
            .membership_key(identity, format, fingerprint)?;
        if self.root.root_type != RootType::NativeFormatMembership
            || self.root.owner != owner
            || self.root.required_features != MANAGED_SOURCE_FEATURES
            || self.root.object.object_key != expected_key
            || self.root.accepted_source_sha256 != fingerprint
            || self.root.member_count == 0
            || self.root.member_count > format.max_members()
        {
            return Err(CodecError::Inconsistent);
        }
        nonzero(&self.root.semantic_root_sha256)?;
        self.proof_namespace.require_object(
            &self.root.object,
            &expected_key,
            MAX_NATIVE_MEMBERSHIP_BYTES,
        )?;
        self.proof_namespace.append(p)?;
        framed(p, &self.root.encode(Self::limits(format))?)?;
        p.extend(self.original_sdk_closure_sha256);
        p.extend(self.original_verified_slots_sha256);
        Ok(())
    }
    fn read(
        r: &mut Cursor<'_>,
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
        fingerprint: Hash,
    ) -> Result<Self, CodecError> {
        let proof_namespace = NativeProofNamespace::read(r)?;
        let v = Self {
            root: ImmutableRootRef::decode(
                &read_frame(r, object::MAX_ROOT_REF_BYTES)?,
                Self::limits(format),
            )?,
            proof_namespace,
            original_sdk_closure_sha256: hash(r)?,
            original_verified_slots_sha256: hash(r)?,
        };
        v.append(&mut Vec::new(), identity, format, fingerprint)?;
        Ok(v)
    }
    /// Canonical existing membership record, for a private exact native read cut only.
    /// No object bytes or credentials are stored; the root pins one immutable delivery.
    pub fn observation(&self, identity:&ManagedFormatIdentity, format:ManagedFormat, fingerprint:Hash)
        ->Result<Vec<u8>,CodecError>{
        let mut bytes=Vec::new();
        self.append(&mut bytes,identity,format,fingerprint)?;
        if bytes.len()>32*1024{return Err(CodecError::Bounds)}
        Ok(bytes)
    }
    pub fn commitment(
        &self,
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
        fingerprint: Hash,
    ) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p, identity, format, fingerprint)?;
        Ok(digest(b"PANGROVA-META-NATIVE-FORMAT-MEMBERSHIP-V1\0", &p))
    }
}
/// Original native uniqueness indexes, derived from the one current selected
/// source head. The original Paimon name includes tenant (already the same
/// source head key), but UUID/main and physical namespace/root are global.
/// Iceberg native JDBC SDK key excludes tenant within the exact physical
/// catalog namespace. None is a second head or query/commit authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeIndexKind {
    IcebergName,
    PaimonUuid,
    PaimonExclusiveRoot,
}
impl NativeIndexKind {
    fn tag(self) -> u8 {
        match self {
            Self::IcebergName => 1,
            Self::PaimonUuid => 2,
            Self::PaimonExclusiveRoot => 3,
        }
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::IcebergName),
            2 => Ok(Self::PaimonUuid),
            3 => Ok(Self::PaimonExclusiveRoot),
            _ => Err(CodecError::Kind),
        }
    }
    fn format(self) -> ManagedFormat {
        match self {
            Self::IcebergName => ManagedFormat::Iceberg,
            _ => ManagedFormat::Paimon,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameIndex {
    pub kind: NativeIndexKind,
    pub identity: ManagedFormatIdentity,
}
impl NativeNameIndex {
    pub fn format(&self) -> ManagedFormat {
        self.kind.format()
    }
    pub fn for_head(
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
    ) -> Result<Vec<Self>, CodecError> {
        identity.append(&mut Vec::new())?;
        Ok(match format {
            ManagedFormat::Iceberg => vec![Self {
                kind: NativeIndexKind::IcebergName,
                identity: identity.clone(),
            }],
            ManagedFormat::Paimon => vec![
                Self {
                    kind: NativeIndexKind::PaimonUuid,
                    identity: identity.clone(),
                },
                Self {
                    kind: NativeIndexKind::PaimonExclusiveRoot,
                    identity: identity.clone(),
                },
            ],
        })
    }
    pub fn identity_digest(&self) -> Result<Hash, CodecError> {
        self.identity.append(&mut Vec::new())?;
        let mut p = vec![self.kind.tag()];
        match self.kind {
            NativeIndexKind::IcebergName => {
                framed(&mut p, &self.identity.native_catalog_namespace_id)?;
                for v in [
                    &self.identity.table.catalog,
                    &self.identity.table.schema,
                    &self.identity.table.table,
                ] {
                    text(&mut p, v)?;
                }
            }
            NativeIndexKind::PaimonUuid => {
                p.extend(self.identity.table_uuid);
                text(&mut p, "main")?;
            }
            NativeIndexKind::PaimonExclusiveRoot => {
                p.extend(self.identity.storage_namespace_sha256);
                text(&mut p, &self.identity.table_root)?;
            }
        }
        Ok(digest(
            b"PANGROVA-META-ORIGINAL-NATIVE-UNIQUE-INDEX-V1\0",
            &p,
        ))
    }
    pub fn require_head(
        &self,
        identity: &ManagedFormatIdentity,
        format: ManagedFormat,
    ) -> Result<(), CodecError> {
        if self.kind.format() != format || &self.identity != identity {
            return Err(CodecError::Inconsistent);
        }
        self.identity_digest()?;
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.kind.tag());
        self.identity.append(p)?;
        p.extend(self.identity_digest()?);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            kind: NativeIndexKind::read(r)?,
            identity: ManagedFormatIdentity::read(r)?,
        };
        if hash(r)? != v.identity_digest()? {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedFormatHead {
    Iceberg(IcebergHead),
    Paimon(PaimonHead),
}
impl ManagedFormatHead {
    pub fn format(&self) -> ManagedFormat {
        match self {
            Self::Iceberg(_) => ManagedFormat::Iceberg,
            Self::Paimon(_) => ManagedFormat::Paimon,
        }
    }
    pub fn identity(&self) -> &ManagedFormatIdentity {
        match self {
            Self::Iceberg(v) => &v.identity,
            Self::Paimon(v) => &v.identity,
        }
    }
    pub fn revision(&self) -> u64 {
        match self {
            Self::Iceberg(v) => v.head_revision,
            Self::Paimon(v) => v.head_revision,
        }
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        match self {
            Self::Iceberg(v) => v.commitment(),
            Self::Paimon(v) => v.commitment(),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn identity(tenant: &str) -> ManagedFormatIdentity {
        ManagedFormatIdentity {
            table: TableIdentity {
                tenant: tenant.into(),
                catalog: "native".into(),
                schema: "db".into(),
                table: "t".into(),
            },
            deployment_incarnation: "catalog-incarnation".into(),
            deployment_revision: 1,
            table_uuid: [7; 16],
            table_root: "s3://bucket/db/t".into(),
            storage_namespace_sha256: [8; 32],
            native_catalog_namespace_id: b"original-owned-sdk-namespace".to_vec(),
        }
    }
    fn object(id: &ManagedFormatIdentity, relative: &str, content: Hash) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: id.storage_namespace_sha256,
            object_key: format!("db/t/{relative}"),
            version_id: "original-sdk-version".into(),
            size_bytes: 100,
            content_sha256: content,
        }
    }
    #[test]
    fn native_proof_namespace_distinct_from_original_sdk_data_even_alias_scope() {
        let id = identity("tenant");
        let good = proof_namespace();
        good.require_disjoint(&id).unwrap();
        let mut alias = good.clone();
        alias.root_uri = "s3://bucket/db/t/private".into();
        assert!(alias.require_disjoint(&id).is_err());
        alias.root_uri = "s3://bucket/db".into();
        assert!(alias.require_disjoint(&id).is_err());
        alias.root_uri = "s3://BUCKET/db/t/private".into();
        assert!(alias.require_disjoint(&id).is_err());
    }
    fn proof_namespace() -> NativeProofNamespace {
        NativeProofNamespace {
            root_uri: "s3://control/private/native-proof".into(),
            provider_scope_sha256: [90; 32],
            exclusive_namespace_sha256: [92; 32],
            signed_policy_sha256: [91; 32],
            original_signed_policy: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [90; 32],
                object_key: format!(
                    "private/native-proof/native-policy/{}.bin",
                    crate::source::publication::hex(&[91; 32])
                ),
                version_id: "original-signed-policy-version".into(),
                size_bytes: 100,
                content_sha256: [93; 32],
            },
        }
    }
    fn proof_object(key: String, sha: Hash) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [90; 32],
            object_key: key,
            version_id: "original-proof-version".into(),
            size_bytes: 100,
            content_sha256: sha,
        }
    }
    fn membership(id: &ManagedFormatIdentity, format: ManagedFormat, fp: Hash) -> FormatMembership {
        FormatMembership {
            proof_namespace: proof_namespace(),
            root: ImmutableRootRef {
                root_type: RootType::NativeFormatMembership,
                owner: RootOwner::ManagedFormat {
                    scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                    format: format.tag(),
                    stable_table_sha256: id.stable_identity(format).unwrap(),
                },
                writer_schema_version: 1,
                format_version: 1,
                semantic_root_sha256: [3; 32],
                object: proof_object(
                    proof_namespace().membership_key(id, format, fp).unwrap(),
                    [4; 32],
                ),
                member_count: 2,
                required_features: MANAGED_SOURCE_FEATURES,
                accepted_source_sha256: fp,
                ancestor_sha256: None,
            },
            original_sdk_closure_sha256: [5; 32],
            original_verified_slots_sha256: [6; 32],
        }
    }
    #[test]
    fn internal_native_catalog_mode_is_explicit_and_external_denied() {
        use crate::source::catalog::{CatalogCell, CatalogStorageContract};
        let id = identity("tenant");
        let mut descriptor = CatalogDescriptor {
            name: id.table.catalog.clone(),
            catalog_type: CatalogType::Connector,
            provider: "iceberg".into(),
            state: CatalogState::Active,
            deployment_use: DeploymentUse::Serving,
            incarnation: id.deployment_incarnation.clone(),
            revision: id.deployment_revision,
            allowed_tenants: vec!["tenant".into()],
            storage: Some(CatalogStorageContract {
                provider: "iceberg".into(),
                revision: 1,
                s3: RoutePolicy::RequireStandardBinding,
                oss: RoutePolicy::RequireStandardBinding,
                other: RoutePolicy::ValidateOnly,
            }),
            native_format_owner: Some(ManagedNativeAuthority::InternalMetaManaged {
                namespace_id: id.native_catalog_namespace_id.clone(),
            }),
            content: object(&id, "config/descriptor", [10; 32]),
            configuration_fingerprint_sha256: [11; 32],
            verified_descriptor_receipt: [12; 32],
        };
        id.require_catalog_projection(ManagedFormat::Iceberg, &descriptor)
            .unwrap();
        let cell = CatalogCell::Current(descriptor.clone());
        let raw = cell.encode(2).unwrap();
        assert_eq!(CatalogCell::decode(&raw).unwrap(), (2, cell));
        descriptor.native_format_owner = Some(ManagedNativeAuthority::ExternalProvider);
        assert!(id
            .require_catalog_projection(ManagedFormat::Iceberg, &descriptor)
            .is_err());
        assert!(descriptor.commitment().is_ok());
        descriptor.native_format_owner = None;
        assert!(descriptor.commitment().is_err());
        descriptor.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
            namespace_id: b"foreign-sdk-owner".to_vec(),
        });
        assert!(id
            .require_catalog_projection(ManagedFormat::Iceberg, &descriptor)
            .is_err());
    }
    #[test]
    fn original_java_catalog_membership_vectors_and_exact_order() {
        for (scheme, expected) in [
            (
                "s3",
                "5ee1d74a72c0506020fb7201efdebdebfdf3467399c8af83881f24af8a178d12",
            ),
            (
                "oss",
                "996450d2ec669991683b1465c9b3392f22a6def1daf38439435d1f22310bfde4",
            ),
        ] {
            let root = format!("{scheme}://bucket/db/t");
            let uri = format!("{root}/data");
            let mut acc =
                NativeMembershipDigest::from_scope("route".into(), root, ManagedFormat::Iceberg)
                    .unwrap();
            assert!(acc
                .observe(
                    &uri,
                    Some(5),
                    "route",
                    &uri,
                    "v1",
                    4,
                    Sha256::digest(b"data").into()
                )
                .is_err());
            acc.observe(
                &uri,
                Some(4),
                "route",
                &uri,
                "v1",
                4,
                Sha256::digest(b"data").into(),
            )
            .unwrap();
            assert!(acc
                .observe(
                    &uri,
                    Some(4),
                    "route",
                    &uri,
                    "v1",
                    4,
                    Sha256::digest(b"data").into()
                )
                .is_err());
            assert_eq!(source::hex(&acc.finish(1).unwrap().0), expected);
        }
    }
    #[test]
    fn original_sdk_pointer_cas_and_global_derived_name_uniqueness() {
        let id = identity("tenant-a");
        let mut other = identity("tenant-b");
        let a = NativeNameIndex::for_head(&id, ManagedFormat::Iceberg)
            .unwrap()
            .remove(0);
        let b = NativeNameIndex::for_head(&other, ManagedFormat::Iceberg)
            .unwrap()
            .remove(0);
        assert_eq!(a.identity_digest().unwrap(), b.identity_digest().unwrap());
        assert!(a.require_head(&other, ManagedFormat::Iceberg).is_err());
        let indexes = NativeNameIndex::for_head(&id, ManagedFormat::Paimon).unwrap();
        let others = NativeNameIndex::for_head(&other, ManagedFormat::Paimon).unwrap();
        assert_eq!(
            indexes[0].identity_digest().unwrap(),
            others[0].identity_digest().unwrap()
        );
        assert_eq!(
            indexes[1].identity_digest().unwrap(),
            others[1].identity_digest().unwrap()
        );
        other.table_uuid = [9; 16];
        assert_ne!(
            indexes[0].identity_digest().unwrap(),
            NativeNameIndex::for_head(&other, ManagedFormat::Paimon).unwrap()[0]
                .identity_digest()
                .unwrap()
        );
        assert_eq!(
            indexes[1].identity_digest().unwrap(),
            NativeNameIndex::for_head(&other, ManagedFormat::Paimon).unwrap()[1]
                .identity_digest()
                .unwrap()
        );
        let seed = object(&id, "metadata/v0.json", [1; 32]);
        let next = object(&id, "metadata/v1.json", [2; 32]);
        let fp = [10; 32];
        let head = IcebergHead {
            identity: id.clone(),
            head_revision: 1,
            metadata: seed.clone(),
            previous_metadata: None,
            declaration_sha256: [11; 32],
            accepted: None,
        };
        let accepted = IcebergAccepted {
            fingerprint: fp,
            parent_fingerprint: None,
            snapshot_id: 1,
            sequence_number: 1,
            membership: membership(&id, ManagedFormat::Iceberg, fp),
            declaration_sha256: [11; 32],
        };
        let published = head
            .publish(
                head.commitment().unwrap(),
                &seed,
                next.clone(),
                accepted.clone(),
            )
            .unwrap();
        assert_eq!(published.metadata, next);
        assert_eq!(published.previous_metadata, Some(seed.clone()));
        assert!(published
            .publish(
                head.commitment().unwrap(),
                &seed,
                object(&id, "metadata/v2.json", [4; 32]),
                accepted.clone()
            )
            .is_err());
        let mut wrong = accepted;
        wrong.membership.root.owner = RootOwner::ManagedFormat {
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            format: 2,
            stable_table_sha256: id.stable_identity(ManagedFormat::Paimon).unwrap(),
        };
        assert!(head
            .publish(
                head.commitment().unwrap(),
                &seed,
                object(&id, "metadata/v3.json", [5; 32]),
                wrong
            )
            .is_err());
        let mut raw = Vec::new();
        published.append(&mut raw).unwrap();
        let mut r = Cursor::new(&raw);
        assert_eq!(IcebergHead::read(&mut r).unwrap(), published);
        r.finish().unwrap();
        // Original tag/feature/envelope bytes are independent of the new heap owner.
        let mut original = vec![15];
        original.extend(&raw);
        let expected = crate::storage::encode(
            crate::storage::Kind::SourcePublicationState,
            2,
            MANAGED_SOURCE_FEATURES,
            &original,
            64 * 1024,
        )
        .unwrap();
        let cell = crate::source::publication::SourceCell::IcebergHead(Box::new(published));
        assert_eq!(cell.encode(2).unwrap(), expected);
        assert_eq!(
            crate::source::publication::SourceCell::decode(&expected).unwrap(),
            (2, cell)
        );
    }
    #[test]
    fn iceberg_changes_location_not_just_the_provider_version() {
        let id = identity("tenant");
        let base = object(&id, "metadata/v0.json", [1; 32]);
        let head = IcebergHead {
            identity: id.clone(),
            head_revision: 1,
            metadata: base.clone(),
            previous_metadata: None,
            declaration_sha256: [11; 32],
            accepted: None,
        };
        let expected = head.commitment().unwrap();
        let accepted = IcebergAccepted {
            fingerprint: [10; 32],
            parent_fingerprint: None,
            snapshot_id: 1,
            sequence_number: 1,
            membership: membership(&id, ManagedFormat::Iceberg, [10; 32]),
            declaration_sha256: [11; 32],
        };
        let changed_at_same_uri = ImmutableObjectRef {
            version_id: "new-version".into(),
            content_sha256: [2; 32],
            ..base.clone()
        };
        assert!(head
            .publish(
                expected,
                &base,
                changed_at_same_uri.clone(),
                accepted.clone()
            )
            .is_err());
        let invalid = IcebergHead {
            head_revision: 2,
            metadata: changed_at_same_uri.clone(),
            previous_metadata: Some(base.clone()),
            accepted: Some(accepted.clone()),
            ..head.clone()
        };
        assert!(invalid.commitment().is_err());
        // Physical location identity is independent of the content hash. The SDK proves the
        // authored metadata bytes; the head binds exact prior and current provider members.
        let next = object(&id, "metadata/v1.json", base.content_sha256);
        assert!(head
            .publish(
                expected,
                &changed_at_same_uri,
                next.clone(),
                accepted.clone()
            )
            .is_err());
        let good = head
            .publish(expected, &base, next.clone(), accepted)
            .unwrap();
        let projection = crate::managed::iceberg::IcebergSnapshot {
            head_revision: good.head_revision,
            snapshot_id: 1,
            head_sha256: good.commitment().unwrap(),
        };
        let table = crate::managed::iceberg::ManagedIcebergTable {
            ordinary: None,
            generated: None,
            column_tags: Default::default(),
            tenant: id.table.tenant.clone(),
            catalog: id.table.catalog.clone(),
            namespace: id.table.schema.clone(),
            table: id.table.table.clone(),
            table_uuid: id.table_uuid,
            catalog_incarnation: id.deployment_incarnation.clone(),
            catalog_revision: id.deployment_revision,
            location: id.table_root.clone(),
            metadata_location: id.object_uri(&next, MAX_NATIVE_METADATA_BYTES).unwrap(),
            previous_metadata_location: Some(
                id.object_uri(&base, MAX_NATIVE_METADATA_BYTES).unwrap(),
            ),
            format_version: 2,
            head_revision: good.head_revision,
        };
        projection.require_head(&table, &good).unwrap();
        for changed in 0..9 {
            let mut candidate = good.clone();
            let mut bound = table.clone();
            match changed {
                0 => candidate.metadata.version_id = "other".into(),
                1 => {
                    candidate
                        .accepted
                        .as_mut()
                        .unwrap()
                        .membership
                        .original_verified_slots_sha256 = [0x82; 32]
                }
                2 => candidate.accepted.as_mut().unwrap().snapshot_id += 1,
                3 => bound.catalog_incarnation = "replaced".into(),
                4 => bound.table_uuid[0] ^= 1,
                5 => bound.head_revision += 1,
                6 => bound.previous_metadata_location = None,
                7 => bound.metadata_location.push('x'),
                _ => candidate.accepted = None,
            }
            assert!(projection.require_head(&bound, &candidate).is_err());
        }
        assert_eq!(good.previous_metadata, Some(base));
        assert_eq!(good.metadata, next);
        let mut wire = Vec::new();
        good.append(&mut wire).unwrap();
        let mut r = Cursor::new(&wire);
        assert_eq!(IcebergHead::read(&mut r).unwrap(), good);
        r.finish().unwrap();
    }
    #[test]
    fn paimon_points_to_the_exact_main_branch_sdk_schema_object() {
        let id = identity("tenant");
        let mut head = PaimonHead {
            identity: id.clone(),
            head_revision: 1,
            reference_revision: PaimonReferenceRevision::from_sequence(2).unwrap(),
            snapshot_id: 0,
            schema_id: 0,
            schema_fingerprint: [5; 32],
            initial_schema: object(&id, "schema/schema-0", [6; 32]),
            accepted: None,
        };
        assert!(head.commitment().is_ok());
        for bad in [
            "manifest/manifest-0",
            "schema/schema-1",
            "schema/schema-00",
            "schema/schema-0.data",
            "branch/branch_other/schema/schema-0",
        ] {
            let mut wrong = head.clone();
            wrong.initial_schema = object(&id, bad, [6; 32]);
            assert!(
                wrong.commitment().is_err(),
                "unexpected schema reference: {bad}"
            );
        }
        head.schema_id = 27;
        assert!(head.commitment().is_err());
        head.initial_schema = object(&id, "schema/schema-27", [6; 32]);
        assert!(head.commitment().is_ok());
        let mut wrong = head.clone();
        wrong.initial_schema.provider = ObjectProvider::Oss;
        assert!(wrong.commitment().is_err());
        let mut wrong = head.clone();
        wrong.initial_schema.scope_sha256 = [9; 32];
        assert!(wrong.commitment().is_err());
        let mut wrong = head.clone();
        wrong.initial_schema.size_bytes = 0;
        assert!(wrong.commitment().is_err());
        let mut wrong = head.clone();
        wrong.initial_schema.size_bytes = i64::try_from(MAX_PAIMON_WIRE_BYTES + 1).unwrap();
        assert!(wrong.commitment().is_err());
        head.identity.table_root = "oss://bucket/db/t".into();
        head.initial_schema.provider = ObjectProvider::Oss;
        assert!(head.commitment().is_ok());
    }
    #[test]
    fn managed_format_journal_exact_prepared_candidate_and_accepted_reference() {
        use crate::storage::PersistedLogId;
        let id = identity("tenant");
        let mut v4 = [1; 16];
        v4[6] = 0x40;
        v4[8] = 0x80;
        let original = PaimonReferenceRevision::from_original_v4(v4).unwrap();
        let head = ManagedFormatHead::Paimon(PaimonHead {
            identity: id.clone(),
            head_revision: 1,
            reference_revision: original,
            snapshot_id: 0,
            schema_id: 0,
            schema_fingerprint: [5; 32],
            initial_schema: object(&id, "schema/schema-0", [4; 32]),
            accepted: None,
        });
        let fp = [9; 32];
        let write = ManagedFormatWrite {
            format: ManagedFormat::Paimon,
            identity: id.clone(),
            proof_namespace: proof_namespace(),
            owner: DdlExecutionOwner {
                execution_id: "query".into(),
                owner_id: "coordinator".into(),
                owner_incarnation: "process".into(),
                fence: 1,
                coordinator_certificate_sha256: [6; 32],
                coordinator_enrollment_revision: 1,
            },
            principal: "writer".into(),
            fingerprint: fp,
            subject_attestation_sha256: [11; 32],
            query_admission_sha256: [12; 32],
            authorization_receipt_sha256: [13; 32],
            declaration_sha256: [14; 32],
            elected_fragments_sha256: [15; 32],
            write_output_binding_sha256: [16; 32],
            base_head_sha256: head.commitment().unwrap(),
            base_head_revision: 1,
        };
        let log = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let verified_slots = crate::managed::slots::tests::verified_checkpoint_fixture(&write);
        let mut original_membership = membership(&id, ManagedFormat::Paimon, fp);
        original_membership.original_verified_slots_sha256 =
            verified_slots.commitment(&write).unwrap();
        let prep = NativeFormatPreparation {
            original_write_sha256: write.commitment().unwrap(),
            verified_slots,
            producer: crate::managed::slots::NativeSlotActor {
                certificate_sha256: write.owner.coordinator_certificate_sha256,
                permanent_process_sha256: [17; 32],
                enrollment_revision: write.owner.coordinator_enrollment_revision,
            },
            observer: crate::managed::slots::NativeSlotActor {
                certificate_sha256: [18; 32],
                permanent_process_sha256: [19; 32],
                enrollment_revision: 1,
            },
            independent_observation_sha256: [19; 32],
            original_sdk_preparation_sha256: [20; 32],
            prepared_at: log(130),
            candidate: NativePreparedCandidate::Paimon {
                parent_revision: original,
                parent_snapshot: 0,
                request_wire: proof_object(
                    proof_namespace()
                        .request_key(&id, ManagedFormat::Paimon, fp)
                        .unwrap(),
                    [21; 32],
                ),
                request_digest: [22; 32],
                membership: original_membership,
            },
        };
        let reference =
            PaimonReferenceRevision::from_sequence(prep.verified_slots.issued_highwater + 1)
                .unwrap();
        assert!(prep
            .publish(
                &write,
                &head,
                Some(PaimonReferenceRevision::from_sequence(1).unwrap())
            )
            .is_err());
        let next = prep.publish(&write, &head, Some(reference)).unwrap();
        prep.require_published_head(&write, &next, Some(reference))
            .unwrap();
        let ManagedFormatHead::Paimon(paimon) = &next else {
            panic!("original Paimon head")
        };
        let mut original = vec![16];
        paimon.append(&mut original).unwrap();
        let expected = crate::storage::encode(
            crate::storage::Kind::SourcePublicationState,
            2,
            MANAGED_SOURCE_FEATURES,
            &original,
            64 * 1024,
        )
        .unwrap();
        let cell = crate::source::publication::SourceCell::PaimonHead(Box::new(paimon.clone()));
        assert_eq!(cell.encode(2).unwrap(), expected);
        assert_eq!(
            crate::source::publication::SourceCell::decode(&expected).unwrap(),
            (2, cell)
        );
        assert!(prep
            .require_published_head(
                &write,
                &next,
                Some(PaimonReferenceRevision::from_sequence(2).unwrap())
            )
            .is_err());
        assert!(prep
            .require_published_head(&write, &head, Some(reference))
            .is_err());
        let mut wrong = prep.clone();
        wrong.observer = wrong.producer.clone();
        assert!(wrong.commitment(&write).is_err());
        let journal = ManagedFormatJournal {
            window_witness:None,write,
            created: log(1),
            phase: ManagedFormatJournalPhase::Accepted {
                preparation: prep,
                head_sha256: next.commitment().unwrap(),
                published_reference: Some(reference),
                accepted_at: log(140),
                operation_id: b"publish".to_vec(),
                intent_sha256: [23; 32],
            },
        };
        let cell = crate::source::publication::SourceCell::ManagedFormatJournal(Box::new(journal));
        let bytes = cell.encode(140).unwrap();
        assert_eq!(
            crate::source::publication::SourceCell::decode(&bytes).unwrap(),
            (140, cell.clone())
        );
        let k = cell.key(9).unwrap();
        assert_eq!(
            crate::source::publication::validate_source_relative_record(false, &k[9..], &bytes)
                .unwrap()
                .revision,
            140
        );
        let wrong = crate::source::publication::original_journal_key(9, "other").unwrap();
        assert!(crate::source::publication::validate_source_relative_record(
            false,
            &wrong[9..],
            &bytes
        )
        .is_err());
        assert!(
            crate::source::bootstrap::import::SourceBootstrapCell::Source(cell)
                .encode_selected(9, 5)
                .is_err()
        );
    }
    #[test]
    fn opaque_original_paimon_reference_parent_cas_and_v8_injection() {
        let mut v4 = [1; 16];
        v4[6] = 0x40;
        v4[8] = 0x80;
        let original = PaimonReferenceRevision::from_original_v4(v4).unwrap();
        assert_eq!(original.sequence().unwrap(), None);
        let mut seen = std::collections::BTreeSet::new();
        for n in [1, 2, (1u64 << 62) - 1, 1u64 << 62, (1u64 << 63), u64::MAX] {
            let v = PaimonReferenceRevision::from_sequence(n).unwrap();
            assert_eq!(v.sequence().unwrap(), Some(n));
            assert!(seen.insert(v.0));
            assert_ne!(v, original);
        }
        assert!(PaimonReferenceRevision::from_sequence(0).is_err());
        let id = identity("tenant");
        let initial = object(&id, "schema/schema-0", [12; 32]);
        let head = PaimonHead {
            identity: id.clone(),
            head_revision: 1,
            reference_revision: original,
            snapshot_id: 0,
            schema_id: 0,
            schema_fingerprint: [13; 32],
            initial_schema: initial,
            accepted: None,
        };
        let fp = [14; 32];
        let accepted = PaimonAccepted {
            fingerprint: fp,
            parent_revision: original,
            parent_snapshot: 0,
            reference_revision: PaimonReferenceRevision::from_sequence(1).unwrap(),
            snapshot_id: 1,
            request_wire: proof_object(
                proof_namespace()
                    .request_key(&id, ManagedFormat::Paimon, fp)
                    .unwrap(),
                [15; 32],
            ),
            request_digest: [16; 32],
            membership: membership(&id, ManagedFormat::Paimon, fp),
        };
        let next = head
            .publish(head.commitment().unwrap(), accepted.clone())
            .unwrap();
        assert_eq!(next.snapshot_id, 1);
        assert!(next.publish(head.commitment().unwrap(), accepted).is_err());
        let mut raw = Vec::new();
        next.append(&mut raw).unwrap();
        let mut r = Cursor::new(&raw);
        assert_eq!(PaimonHead::read(&mut r).unwrap(), next);
        r.finish().unwrap();
    }
}

/// Original exact eager write authorization receipt, selected authenticated
/// query and elected fragments. Actual owner must independently decode the
/// genuine original DeferredAuthorizationScope and require the complete
/// single-target INSERT/NONE (no generated/read/COPY/CDC/unresolved effect)
/// profile before admitting this journal. No caller claims authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedFormatWrite {
    pub format: ManagedFormat,
    pub identity: ManagedFormatIdentity,
    pub proof_namespace: NativeProofNamespace,
    pub owner: DdlExecutionOwner,
    pub principal: String,
    pub fingerprint: Hash,
    pub subject_attestation_sha256: Hash,
    pub query_admission_sha256: Hash,
    pub authorization_receipt_sha256: Hash,
    pub declaration_sha256: Hash,
    pub elected_fragments_sha256: Hash,
    pub write_output_binding_sha256: Hash,
    pub base_head_sha256: Hash,
    pub base_head_revision: u64,
}
impl ManagedFormatWrite {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.format.tag());
        self.identity.append(p)?;
        self.proof_namespace.require_disjoint(&self.identity)?;
        self.proof_namespace.append(p)?;
        self.owner.append(p)?;
        text(p, &self.principal)?;
        for h in [
            self.fingerprint,
            self.subject_attestation_sha256,
            self.query_admission_sha256,
            self.authorization_receipt_sha256,
            self.declaration_sha256,
            self.elected_fragments_sha256,
            self.write_output_binding_sha256,
            self.base_head_sha256,
        ] {
            nonzero(&h)?;
            p.extend(h)
        }
        if self.base_head_revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.base_head_revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            format: ManagedFormat::read(r)?,
            identity: ManagedFormatIdentity::read(r)?,
            proof_namespace: NativeProofNamespace::read(r)?,
            owner: DdlExecutionOwner::read(r)?,
            principal: read_text(r)?,
            fingerprint: hash(r)?,
            subject_attestation_sha256: hash(r)?,
            query_admission_sha256: hash(r)?,
            authorization_receipt_sha256: hash(r)?,
            declaration_sha256: hash(r)?,
            elected_fragments_sha256: hash(r)?,
            write_output_binding_sha256: hash(r)?,
            base_head_sha256: hash(r)?,
            base_head_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(b"PANGROVA-META-ORIGINAL-NATIVE-WRITE-V17\0", &p))
    }
    pub fn require_head(&self, head: &ManagedFormatHead) -> Result<(), CodecError> {
        if self.format != head.format()
            || self.identity != *head.identity()
            || self.base_head_revision != head.revision()
            || self.base_head_sha256 != head.commitment()?
        {
            return Err(CodecError::Inconsistent);
        }
        if let ManagedFormatHead::Iceberg(h) = head {
            if h.declaration_sha256 != self.declaration_sha256 {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}
/// Selected SDK prepare. No generated reference_revision in Paimon prepare:
/// the original catalog allocates its unique opaque revision at commit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativePreparedCandidate {
    Iceberg {
        base: ImmutableObjectRef,
        next: ImmutableObjectRef,
        accepted: IcebergAccepted,
    },
    Paimon {
        parent_revision: PaimonReferenceRevision,
        parent_snapshot: u64,
        request_wire: ImmutableObjectRef,
        request_digest: Hash,
        membership: FormatMembership,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeFormatPreparation {
    pub original_write_sha256: Hash,
    pub prepared_at: crate::storage::PersistedLogId,
    pub producer: crate::managed::slots::NativeSlotActor,
    pub observer: crate::managed::slots::NativeSlotActor,
    pub independent_observation_sha256: Hash,
    pub original_sdk_preparation_sha256: Hash,
    pub verified_slots: crate::managed::slots::NativeSlotCheckpoint,
    pub candidate: NativePreparedCandidate,
}
impl NativeFormatPreparation {
    fn append(&self, p: &mut Vec<u8>, write: &ManagedFormatWrite) -> Result<(), CodecError> {
        if self.original_write_sha256 != write.commitment()?
            || self.prepared_at.index == 0
            || self.producer.certificate_sha256 != write.owner.coordinator_certificate_sha256
            || self.producer.enrollment_revision != write.owner.coordinator_enrollment_revision
            || self.producer.certificate_sha256 == self.observer.certificate_sha256
            || self.producer.permanent_process_sha256 == self.observer.permanent_process_sha256
            || self.producer.enrollment_revision > self.prepared_at.index
            || self.observer.enrollment_revision > self.prepared_at.index
        {
            return Err(CodecError::Inconsistent);
        }
        nonzero(&self.original_write_sha256)?;
        p.extend(self.original_write_sha256);
        self.producer.append(p)?;
        self.observer.append(p)?;
        for h in [
            self.independent_observation_sha256,
            self.original_sdk_preparation_sha256,
        ] {
            nonzero(&h)?;
            p.extend(h)
        }
        self.prepared_at.append_payload(p);
        if self.verified_slots.original_verified_count == 0
            || self.verified_slots.completed_at.is_none_or(|at| {
                at.index >= self.prepared_at.index || !at.at_or_before(self.prepared_at)
            })
        {
            return Err(CodecError::Inconsistent);
        }
        self.verified_slots.append(p, write)?;
        let slots_sha = self.verified_slots.commitment(write)?;

        match &self.candidate {
            NativePreparedCandidate::Iceberg {
                base,
                next,
                accepted,
            } if write.format == ManagedFormat::Iceberg => {
                if base == next
                    || accepted.fingerprint != write.fingerprint
                    || accepted.declaration_sha256 != write.declaration_sha256
                    || accepted.membership.original_verified_slots_sha256 != slots_sha
                    || accepted.membership.proof_namespace != write.proof_namespace
                {
                    return Err(CodecError::Inconsistent);
                }
                write
                    .identity
                    .require_original_object(base, MAX_NATIVE_METADATA_BYTES)?;
                write
                    .identity
                    .require_original_object(next, MAX_NATIVE_METADATA_BYTES)?;
                p.push(1);
                base.append(p, MAX_NATIVE_METADATA_BYTES)?;
                next.append(p, MAX_NATIVE_METADATA_BYTES)?;
                accepted.append(p, &write.identity)?;
            }
            NativePreparedCandidate::Paimon {
                parent_revision,
                parent_snapshot,
                request_wire,
                request_digest,
                membership,
            } if write.format == ManagedFormat::Paimon => {
                if *parent_snapshot >= i64::MAX as u64
                    || membership.original_verified_slots_sha256 != slots_sha
                    || membership.proof_namespace != write.proof_namespace
                {
                    return Err(CodecError::Inconsistent);
                }
                nonzero(request_digest)?;
                let key = write.proof_namespace.request_key(
                    &write.identity,
                    write.format,
                    write.fingerprint,
                )?;
                write
                    .proof_namespace
                    .require_object(request_wire, &key, MAX_PAIMON_WIRE_BYTES)?;
                p.push(2);
                parent_revision.append(p)?;
                p.extend(parent_snapshot.to_be_bytes());
                request_wire.append(p, MAX_PAIMON_WIRE_BYTES)?;
                p.extend(request_digest);
                membership.append(p, &write.identity, ManagedFormat::Paimon, write.fingerprint)?;
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, write: &ManagedFormatWrite) -> Result<Self, CodecError> {
        let original_write_sha256 = hash(r)?;
        let producer = crate::managed::slots::NativeSlotActor::read(r)?;
        let observer = crate::managed::slots::NativeSlotActor::read(r)?;
        let independent_observation_sha256 = hash(r)?;
        let original_sdk_preparation_sha256 = hash(r)?;
        let prepared_at = crate::storage::PersistedLogId::read_payload(r)?;
        let verified_slots = crate::managed::slots::NativeSlotCheckpoint::read(r, write)?;
        let candidate = match r.u8()? {
            1 => NativePreparedCandidate::Iceberg {
                base: ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?,
                next: ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?,
                accepted: IcebergAccepted::read(r, &write.identity)?,
            },
            2 => NativePreparedCandidate::Paimon {
                parent_revision: PaimonReferenceRevision::read(r)?,
                parent_snapshot: r.u64()?,
                request_wire: ImmutableObjectRef::read(r, MAX_PAIMON_WIRE_BYTES)?,
                request_digest: hash(r)?,
                membership: FormatMembership::read(
                    r,
                    &write.identity,
                    ManagedFormat::Paimon,
                    write.fingerprint,
                )?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            original_write_sha256,
            prepared_at,
            producer,
            observer,
            independent_observation_sha256,
            original_sdk_preparation_sha256,
            verified_slots,
            candidate,
        };
        v.append(&mut Vec::new(), write)?;
        Ok(v)
    }
    pub fn commitment(&self, write: &ManagedFormatWrite) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p, write)?;
        Ok(digest(
            b"PANGROVA-META-ORIGINAL-NATIVE-SDK-PREPARED-V17\0",
            &p,
        ))
    }
    pub fn require_published_head(
        &self,
        write: &ManagedFormatWrite,
        head: &ManagedFormatHead,
        published_reference: Option<PaimonReferenceRevision>,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), write)?;
        if head.identity() != &write.identity
            || head.format() != write.format
            || write.base_head_revision.checked_add(1) != Some(head.revision())
        {
            return Err(CodecError::Inconsistent);
        }
        match (&self.candidate, head, published_reference) {
            (
                NativePreparedCandidate::Iceberg {
                    base,
                    next,
                    accepted,
                },
                ManagedFormatHead::Iceberg(h),
                None,
            ) if h.metadata == *next
                && h.previous_metadata.as_ref() == Some(base)
                && h.accepted.as_ref() == Some(accepted)
                && h.declaration_sha256 == write.declaration_sha256 =>
            {
                Ok(())
            }
            (
                NativePreparedCandidate::Paimon {
                    parent_revision,
                    parent_snapshot,
                    request_wire,
                    request_digest,
                    membership,
                },
                ManagedFormatHead::Paimon(h),
                Some(reference),
            ) => {
                let accepted = h.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
                if reference
                    .sequence()?
                    .is_none_or(|n| n <= self.verified_slots.issued_highwater)
                    || parent_revision.sequence()?.is_some_and(|old| {
                        reference
                            .sequence()
                            .is_ok_and(|v| v.is_none_or(|n| n <= old))
                    })
                    || h.reference_revision != reference
                    || h.snapshot_id != parent_snapshot.checked_add(1).ok_or(CodecError::Bounds)?
                    || accepted.fingerprint != write.fingerprint
                    || accepted.parent_revision != *parent_revision
                    || accepted.parent_snapshot != *parent_snapshot
                    || accepted.request_wire != *request_wire
                    || accepted.request_digest != *request_digest
                    || accepted.membership != *membership
                {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn publish(
        &self,
        write: &ManagedFormatWrite,
        head: &ManagedFormatHead,
        paimon_revision: Option<PaimonReferenceRevision>,
    ) -> Result<ManagedFormatHead, CodecError> {
        self.append(&mut Vec::new(), write)?;
        write.require_head(head)?;
        match (&self.candidate, head, paimon_revision) {
            (
                NativePreparedCandidate::Iceberg {
                    base,
                    next,
                    accepted,
                },
                ManagedFormatHead::Iceberg(h),
                None,
            ) => Ok(ManagedFormatHead::Iceberg(h.publish(
                write.base_head_sha256,
                base,
                next.clone(),
                accepted.clone(),
            )?)),
            (
                NativePreparedCandidate::Paimon {
                    parent_revision,
                    parent_snapshot,
                    request_wire,
                    request_digest,
                    membership,
                },
                ManagedFormatHead::Paimon(h),
                Some(reference_revision),
            ) => {
                if reference_revision
                    .sequence()?
                    .is_none_or(|n| n <= self.verified_slots.issued_highwater)
                    || parent_revision.sequence()?.is_some_and(|old| {
                        reference_revision
                            .sequence()
                            .is_ok_and(|v| v.is_none_or(|n| n <= old))
                    })
                {
                    return Err(CodecError::Inconsistent);
                }
                let accepted = PaimonAccepted {
                    fingerprint: write.fingerprint,
                    parent_revision: *parent_revision,
                    parent_snapshot: *parent_snapshot,
                    reference_revision,
                    snapshot_id: parent_snapshot.checked_add(1).ok_or(CodecError::Bounds)?,
                    request_wire: request_wire.clone(),
                    request_digest: *request_digest,
                    membership: membership.clone(),
                };
                Ok(ManagedFormatHead::Paimon(
                    h.publish(write.base_head_sha256, accepted)?,
                ))
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedFormatJournalPhase {
    PendingNeverDispatched,
    Prepared(NativeFormatPreparation),
    Staging {
        window: crate::managed::slots::NativeSlotWindow,
        fold: Option<crate::managed::slots::NativeSlotFold>,
        changed_at: crate::storage::PersistedLogId,
    },
    Accepted {
        preparation: NativeFormatPreparation,
        head_sha256: Hash,
        published_reference: Option<PaimonReferenceRevision>,
        accepted_at: crate::storage::PersistedLogId,
        operation_id: Vec<u8>,
        intent_sha256: Hash,
    },
    Aborted {
        at: crate::storage::PersistedLogId,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedFormatJournal {
    pub window_witness:Option<Box<NativeWindowWitness>>,
    pub write: ManagedFormatWrite,
    pub created: crate::storage::PersistedLogId,
    pub phase: ManagedFormatJournalPhase,
}
impl ManagedFormatJournal {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.write.append(p)?;
        if self.created.index == 0 {
            return Err(CodecError::Inconsistent);
        }
        self.created.append_payload(p);
        match &self.phase {
            ManagedFormatJournalPhase::PendingNeverDispatched => p.push(1),
            ManagedFormatJournalPhase::Staging {
                window,
                fold,
                changed_at,
            } => {
                if !self.created.at_or_before(*changed_at)
                    || self.created.index >= changed_at.index
                    || window.checkpoint.first_reserved_at.is_some_and(|at| {
                        self.created.index >= at.index || !self.created.at_or_before(at)
                    })
                    || window
                        .checkpoint
                        .completed_at
                        .is_some_and(|at| !at.at_or_before(*changed_at))
                    || window.active.iter().any(|s| {
                        self.created.index >= s.reserved_at.index
                            || !self.created.at_or_before(s.reserved_at)
                            || !s.current_applied().at_or_before(*changed_at)
                    })
                    || fold.as_ref().is_some_and(|f| {
                        !f.begun_at.at_or_before(*changed_at)
                            || f.last_confirmed
                                .is_some_and(|at| !at.at_or_before(*changed_at))
                            || f.pending_page
                                .as_ref()
                                .is_some_and(|s| !s.current_applied().at_or_before(*changed_at))
                    })
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                changed_at.append_payload(p);
                window.append(p, &self.write)?;
                match fold {
                    None => p.push(0),
                    Some(f) => {
                        p.push(1);
                        f.append(p, &self.write, window)?;
                    }
                }
            }
            ManagedFormatJournalPhase::Prepared(v) => {
                if !self.created.at_or_before(v.prepared_at)
                    || self.created.index >= v.prepared_at.index
                    || v.verified_slots.first_reserved_at.is_none_or(|at| {
                        self.created.index >= at.index || !self.created.at_or_before(at)
                    })
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                v.append(p, &self.write)?;
            }
            ManagedFormatJournalPhase::Accepted {
                preparation,
                head_sha256,
                published_reference,
                accepted_at,
                operation_id,
                intent_sha256,
            } => {
                if !self.created.at_or_before(preparation.prepared_at)
                    || self.created.index >= preparation.prepared_at.index
                    || preparation
                        .verified_slots
                        .first_reserved_at
                        .is_none_or(|at| {
                            self.created.index >= at.index || !self.created.at_or_before(at)
                        })
                    || !preparation.prepared_at.at_or_before(*accepted_at)
                    || preparation.prepared_at.index >= accepted_at.index
                {
                    return Err(CodecError::Inconsistent);
                }
                nonzero(head_sha256)?;
                nonzero(intent_sha256)?;
                crate::command::opaque(operation_id)?;
                p.push(3);
                preparation.append(p, &self.write)?;
                p.extend(head_sha256);
                match (self.write.format, published_reference) {
                    (ManagedFormat::Iceberg, None) => p.push(0),
                    (ManagedFormat::Paimon, Some(v)) if v.sequence()?.is_some() => {
                        p.push(1);
                        v.append(p)?;
                    }
                    _ => return Err(CodecError::Inconsistent),
                }
                accepted_at.append_payload(p);
                framed(p, operation_id)?;
                p.extend(intent_sha256);
            }
            ManagedFormatJournalPhase::Aborted { at } => {
                if !self.created.at_or_before(*at) || self.created.index >= at.index {
                    return Err(CodecError::Inconsistent);
                }
                p.push(4);
                at.append_payload(p);
            }
        }
        if let Some(proof)=&self.window_witness{proof.require(&self.write,&self.phase)?;proof.append(p,&self.write)?;}
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let write = ManagedFormatWrite::read(r)?;
        let created = crate::storage::PersistedLogId::read_payload(r)?;
        let phase = match r.u8()? {
            1 => ManagedFormatJournalPhase::PendingNeverDispatched,
            2 => ManagedFormatJournalPhase::Prepared(NativeFormatPreparation::read(r, &write)?),
            3 => ManagedFormatJournalPhase::Accepted {
                preparation: NativeFormatPreparation::read(r, &write)?,
                head_sha256: hash(r)?,
                published_reference: match r.u8()? {
                    0 => None,
                    1 => Some(PaimonReferenceRevision::read(r)?),
                    _ => return Err(CodecError::Kind),
                },
                accepted_at: crate::storage::PersistedLogId::read_payload(r)?,
                operation_id: read_frame(r, 128)?,
                intent_sha256: hash(r)?,
            },
            4 => ManagedFormatJournalPhase::Aborted {
                at: crate::storage::PersistedLogId::read_payload(r)?,
            },
            5 => {
                let changed_at = crate::storage::PersistedLogId::read_payload(r)?;
                let window = crate::managed::slots::NativeSlotWindow::read(r, &write)?;
                let fold = match r.u8()? {
                    0 => None,
                    1 => Some(crate::managed::slots::NativeSlotFold::read(
                        r, &write, &window,
                    )?),
                    _ => return Err(CodecError::Kind),
                };
                ManagedFormatJournalPhase::Staging {
                    window,
                    fold,
                    changed_at,
                }
            }
            _ => return Err(CodecError::Kind),
        };
        let window_witness=if r.rest.is_empty(){None}else{Some(Box::new(NativeWindowWitness::read(r,&write)?))};
        let v = Self {
            window_witness,write,
            created,
            phase,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(
            b"PANGROVA-META-ORIGINAL-MANAGED-FORMAT-JOURNAL-V17\0",
            &p,
        ))
    }
    /// Reserve the exact same source domain bytes needed to finish the
    /// current custody, not a caller estimate or a second quota owner.
    pub fn future_domain_reserve(&self) -> Result<u64, CodecError> {
        let scope =
            crate::managed::slots::NativeSlotWindow::maximum_checkpoint_key_bytes(&self.write)?;
        let checkpoint = 77 + object::native_slot_checkpoint_root_max_bytes(scope)?;
        let original = object::native_object_ref_max_bytes(1024)?;
        let mut proof = Vec::new();
        self.write.proof_namespace.append(&mut proof)?;
        let membership = proof.len() + 2 + object::MAX_ROOT_REF_BYTES + 64;
        let candidate = match self.write.format {
            ManagedFormat::Iceberg => 2 * original + 32 + 33 + 8 + 8 + membership + 32,
            ManagedFormat::Paimon => 16 + 8 + original + 32 + membership,
        };
        let prep = 264 + checkpoint + 1 + candidate;
        let accepted_growth = 32
            + 1
            + (if self.write.format == ManagedFormat::Paimon {
                16
            } else {
                0
            })
            + 24
            + 2
            + 128
            + 32;
        let maximum_terminal = (1 + prep + accepted_growth) as u64;
        let reserve = match &self.phase {
            ManagedFormatJournalPhase::PendingNeverDispatched => maximum_terminal - 1,
            ManagedFormatJournalPhase::Staging {
                window,
                fold,
                changed_at,
            } => {
                let mut raw = vec![5];
                changed_at.append_payload(&mut raw);
                window.append(&mut raw, &self.write)?;
                match fold {
                    None => raw.push(0),
                    Some(f) => {
                        raw.push(1);
                        f.append(&mut raw, &self.write, window)?;
                    }
                }
                window
                    .future_growth(&self.write, fold.as_ref())?
                    .max(maximum_terminal.saturating_sub(raw.len() as u64))
            }
            ManagedFormatJournalPhase::Prepared(_) => accepted_growth as u64,
            ManagedFormatJournalPhase::Accepted { .. }
            | ManagedFormatJournalPhase::Aborted { .. } => 0,
        };
        let reserve=if matches!(self.phase,ManagedFormatJournalPhase::Staging{..}) && self.write.format==ManagedFormat::Iceberg{
            let mut used=vec![];if let Some(v)=&self.window_witness{v.append(&mut used,&self.write)?;}
            reserve.checked_add((native_checkpoint::WITNESS_BOUND-used.len()) as u64).ok_or(CodecError::Bounds)?
        }else{reserve};
        let mut body = vec![18];
        self.append(&mut body)?;
        if (body.len() as u64)
            .checked_add(reserve)
            .is_none_or(|n| n > MAX_NATIVE_JOURNAL_BYTES as u64)
        {
            return Err(CodecError::Bounds);
        }
        Ok(reserve)
    }
    pub fn future_receipt_count(&self) -> Result<u64, CodecError> {
        match &self.phase {
            ManagedFormatJournalPhase::PendingNeverDispatched => Ok(2),
            ManagedFormatJournalPhase::Staging { window, fold, .. } => {
                window.future_receipts(&self.write, fold.as_ref())
            }
            ManagedFormatJournalPhase::Prepared(_) => Ok(1),
            ManagedFormatJournalPhase::Accepted { .. }
            | ManagedFormatJournalPhase::Aborted { .. } => Ok(0),
        }
    }
    pub fn native_issued_highwater(&self) -> Result<u64, CodecError> {
        match &self.phase {
            ManagedFormatJournalPhase::Staging { window, fold, .. } => Ok(fold
                .as_ref()
                .map_or(window.issued_highwater()?, |f| f.issued_highwater)),
            ManagedFormatJournalPhase::Prepared(p)
            | ManagedFormatJournalPhase::Accepted { preparation: p, .. } => {
                Ok(p.verified_slots.issued_highwater)
            }
            _ => Ok(0),
        }
    }
    /// No live imported/prepared journal. First actual selected original
    /// producer must admit it and then complete this exact window proof.
    pub fn seal_original_preparation(
        &self,
        preparation: NativeFormatPreparation,
    ) -> Result<Self, CodecError> {
        let ManagedFormatJournalPhase::Staging {
            window,
            fold,
            changed_at,
        } = &self.phase
        else {
            return Err(CodecError::Inconsistent);
        };
        if !window.active.is_empty()
            || fold.is_some()
            || window.checkpoint != preparation.verified_slots
            || changed_at.index >= preparation.prepared_at.index
            || !changed_at.at_or_before(preparation.prepared_at)
        {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            phase: ManagedFormatJournalPhase::Prepared(preparation),
            ..self.clone()
        };
        v.append(&mut Vec::new())?;
        v.future_domain_reserve()?;
        Ok(v)
    }
    pub fn current_applied(&self) -> crate::storage::PersistedLogId {
        match &self.phase {
            ManagedFormatJournalPhase::PendingNeverDispatched => self.created,
            ManagedFormatJournalPhase::Prepared(v) => v.prepared_at,
            ManagedFormatJournalPhase::Staging { changed_at, .. } => *changed_at,
            ManagedFormatJournalPhase::Accepted { accepted_at, .. } => *accepted_at,
            ManagedFormatJournalPhase::Aborted { at } => *at,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedFormatAction {
    Admit,
    AdmitOrdinary(Box<OrdinaryNativeRequest>),
    AdmitMaterialization(Box<PrivateNativeRequest>),
    Publish { expected_preparation_sha256: Hash },
    AbortNeverDispatched { expected_journal_sha256: Hash },
    SlotEffect(crate::managed::slots::effects::NativeSlotEffectIntent),
    Control(Box<NativeSlotControl>),
    BoundEffect { original_admission: Hash, effect:Box<crate::managed::slots::effects::NativeSlotEffectIntent> },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedFormatIntent {
    pub write: ManagedFormatWrite,
    pub action: ManagedFormatAction,
}
impl ManagedFormatIntent {
    pub fn action_tag(&self) -> u8 {
        match &self.action {
            ManagedFormatAction::Admit => 1,
            ManagedFormatAction::AdmitOrdinary(_) => 4,
            ManagedFormatAction::AdmitMaterialization(_) => 8,
            ManagedFormatAction::Publish { .. } => 2,
            ManagedFormatAction::AbortNeverDispatched { .. } => 3,
            ManagedFormatAction::SlotEffect(effect) => effect.tag(),
            ManagedFormatAction::Control(_) => 5,
            ManagedFormatAction::BoundEffect{effect,..} => effect.tag(),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.write.append(p)?;
        p.push(self.action_tag());
        match &self.action {
            ManagedFormatAction::Admit => (),
            ManagedFormatAction::AdmitOrdinary(o)=>{if !o.matches(&self.write)?{return Err(CodecError::Inconsistent);}o.append(p)?;},
            ManagedFormatAction::AdmitMaterialization(o)=>{if !o.matches(&self.write)?{return Err(CodecError::Inconsistent);}o.append(p)?;},
            ManagedFormatAction::Publish {
                expected_preparation_sha256: h,
            }
            | ManagedFormatAction::AbortNeverDispatched {
                expected_journal_sha256: h,
            } => {
                nonzero(h)?;
                p.extend(h);
            }
            ManagedFormatAction::SlotEffect(effect) => effect.append(p)?,
            ManagedFormatAction::Control(c)=>c.append(p)?,
            ManagedFormatAction::BoundEffect{original_admission,effect}=>{
                nonzero(original_admission)?;p.push(0xa5);p.extend(original_admission);effect.append(p)?;
            },
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let write = ManagedFormatWrite::read(r)?;
        let action = match r.u8()? {
            1 => ManagedFormatAction::Admit,
            4 => ManagedFormatAction::AdmitOrdinary(Box::new(OrdinaryNativeRequest::read(r)?)),
            8 => ManagedFormatAction::AdmitMaterialization(Box::new(PrivateNativeRequest::read(r)?)),
            2 => ManagedFormatAction::Publish {
                expected_preparation_sha256: hash(r)?,
            },
            3 => ManagedFormatAction::AbortNeverDispatched {
                expected_journal_sha256: hash(r)?,
            },
            5 => ManagedFormatAction::Control(Box::new(NativeSlotControl::read(r)?)),
            tag @ (6 | 7) if r.rest.first()==Some(&0xa5) =>{
                r.u8()?; ManagedFormatAction::BoundEffect{original_admission:hash(r)?,effect:Box::new(crate::managed::slots::effects::NativeSlotEffectIntent::read(r,tag)?)}
            },
            tag @ (6 | 7) => ManagedFormatAction::SlotEffect(
                crate::managed::slots::effects::NativeSlotEffectIntent::read(r, tag)?,
            ),
            _ => return Err(CodecError::Kind),
        };
        let v = Self { write, action };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
