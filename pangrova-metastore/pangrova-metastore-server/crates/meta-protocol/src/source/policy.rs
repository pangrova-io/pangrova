//! The single committed Security/Source domain scope policy. No implicit
//! ACL or migration fallback: scope provisioning remains inactive until
//! the exact independently verified original authority roster is restored.
use crate::{
    command::framed,
    index::Hash,
    object::ImmutableObjectRef,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::acl::FEATURE_SOURCE_PUBLICATION,
    source::budget::SourceDomainBudget,
    source::input::FrameProviderPolicy,
    storage::{self, CodecError, Cursor, Kind},
    watch::WatchWatermark,
};
use sha2::{Digest, Sha256};

const MAX_BOOTSTRAP_MANIFEST_BYTES: u64 = 8 * 1024 * 1024;
const MAX_POLICY_BYTES: usize = 8192;
const MAX_BOOTSTRAP_ROWS: u64 = 4096;
const MAX_BOOTSTRAP_PRIMARY_BYTES: u64 = 16 * 1024 * 1024;
const MAX_BOOTSTRAP_REFERENCE_ROWS: u64 = 1_000_000;
const MAX_BOOTSTRAP_REFERENCE_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_SOURCE_SELECTED_RECORDS: usize = 512;
pub const MAX_SOURCE_SELECTED_BYTES: usize = 8 * 1024 * 1024;
/// Actual longest source primary key is the exact original table head:
/// generation+tag/schema+scope frame+identity frame, four original ACL
/// table fields and the maximum original deployment incarnation.
pub fn max_source_key_bytes() -> usize {
    9 + 2 + 2 + SECURITY_SOURCE_PUBLICATION_SCOPE.len() + 2 + 4 * (2 + 1024) + 2 + 4096
}
/// Largest admitted primary cell is the existing bounded original ACL
/// aggregate (not an immutable provider payload).
pub fn max_source_value_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(crate::source::acl::MAX_ACL_CELL_BYTES)
}
/// A genuinely new SQL OPEN charges the worst original selected footprint:
/// 128 compact-index members plus 17 distinct route/actor/ACL/roster and
/// candidate keys. Root/source share one exact group and selected key cache;
/// CLOSE needs one fewer candidate key. Archive/floor comparisons are owned
/// by the existing separate fixed ApplyCore batch reservation.
pub fn sql_roster_required_scan_bounds() -> Result<(usize, usize), CodecError> {
    use crate::{root::directory as root, source::acl::AclIdentity, source::session as sql, state};
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let root_scope = root::ROOT_DIRECTORY_SCOPE;
    let state_value = state::max_state_value_bytes()?;
    let owner = sql::SqlOwner {
        tenant: "界".repeat(512),
        principal: "界".repeat(512),
    };
    let acl_name = "a".repeat(1024);
    let member_value = storage::max_encoded_envelope_bytes(1 + 3 * (2 + 1024))?;
    let session_value = sql::max_sql_session_cell_bytes()?;
    let member_head = sql::max_sql_session_head_bytes()?;
    let head_key = sql::sql_head_key(1, [1; 16])?.len();
    // For current general route/directory envelopes, use their existing
    // bounded common state encoding maximum; no increase to that codec.
    let rows = [
        (state::route_key(1, scope)?.len(), state_value),
        (state::route_key(1, root_scope)?.len(), state_value),
        (root::scope_key(1, scope)?.len(), state_value),
        (root::scope_key(1, root_scope)?.len(), state_value),
        (
            root::group_key(1, &[1; 128])?.len(),
            root::max_group_encoded_bytes()?,
        ),
        (
            crate::scope::recovery::release::scope_recovery_qualified_key(1, scope)?.len(),
            crate::scope::recovery::release::ScopeRecoveryQualified::max_encoded_bytes()?,
        ),
        (
            root::actor_enrollment_key(1, [1; 32])?.len(),
            root::max_encoded_actor_bytes()?,
        ),
        (
            state::max_state_key_bytes(),
            root::max_encoded_actor_process_bytes()?,
        ),
        (
            crate::source::budget::source_domain_budget_key(1)?.len(),
            storage::max_encoded_envelope_bytes(64)?,
        ),
        (
            source_scope_policy_key(1)?.len(),
            storage::max_encoded_envelope_bytes(MAX_POLICY_BYTES)?,
        ),
        (
            crate::source::qualification::catalog_config_qualification_key(1)?.len(),
            storage::max_encoded_envelope_bytes(
                crate::source::qualification::MAX_CATALOG_CONFIG_QUALIFICATION_BYTES,
            )?,
        ),
        (
            AclIdentity::Tenant(acl_name.clone()).key(1)?.len(),
            max_source_value_bytes()?,
        ),
        (
            AclIdentity::Membership(acl_name.clone(), acl_name)
                .key(1)?
                .len(),
            member_value,
        ),
        (
            sql::sql_open_index_key(1, &owner, &[1; 32])?.len(),
            session_value,
        ),
        (head_key, member_head),
        (sql::sql_revision_key(1, [1; 16], 0)?.len(), session_value),
        (
            sql::sql_tenant_roster_key(1, "tenant")?.len(),
            session_value,
        ),
    ];
    let bytes = rows.iter().try_fold(0usize, |n, (k, v)| {
        n.checked_add(*k)
            .and_then(|x| x.checked_add(*v))
            .ok_or(CodecError::Bounds)
    })?;
    let bytes = bytes
        .checked_add(
            128usize
                .checked_mul(
                    head_key
                        .checked_add(member_head)
                        .ok_or(CodecError::Bounds)?,
                )
                .ok_or(CodecError::Bounds)?,
        )
        .ok_or(CodecError::Bounds)?;
    Ok((rows.len() + 128, bytes))
}
pub fn require_sql_roster_scan_capacity(records: usize, bytes: usize) -> Result<(), CodecError> {
    let (required_records, required_bytes) = sql_roster_required_scan_bounds()?;
    if records.min(MAX_SOURCE_SELECTED_RECORDS) < required_records
        || bytes.min(MAX_SOURCE_SELECTED_BYTES) < required_bytes
    {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
fn nz(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}

/// Shared canonical initial source roster writer for original offline
/// exporter and same-view activation scanner. Only exact canonical typed
/// source primary payloads are admitted; physical generation and delivery
/// envelope revision/checksum never enter semantic commitment.
pub struct InitialSourceRoster {
    digest: Sha256,
    records: u64,
    bytes: u64,
    last_key: Option<Vec<u8>>,
}
impl InitialSourceRoster {
    pub fn new() -> Self {
        let mut digest = Sha256::new();
        digest.update(b"PANGROVA-META-INITIAL-SOURCE-AUTHORITY-ROSTER-V17\0");
        Self {
            digest,
            records: 0,
            bytes: 0,
            last_key: None,
        }
    }
    pub fn observe(&mut self, relative: &[u8], raw: &[u8]) -> Result<(), CodecError> {
        let record =
            crate::source::publication::validate_source_relative_record(false, relative, raw)?;
        if matches!(
            record.value,
            crate::source::publication::SourceRelativeValue::Budget(_)
        ) || self
            .last_key
            .as_deref()
            .is_some_and(|last| last >= relative)
        {
            return Err(CodecError::Inconsistent);
        }
        let end = raw.len().checked_sub(32).ok_or(CodecError::Bounds)?;
        if end < 24 {
            return Err(CodecError::Bounds);
        }
        let semantic_len = end.checked_sub(8).ok_or(CodecError::Bounds)?;
        self.digest.update(
            u32::try_from(relative.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        self.digest.update(relative);
        self.digest.update(
            u32::try_from(semantic_len)
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        self.digest.update(&raw[..12]);
        self.digest.update(&raw[20..end]);
        self.records = self.records.checked_add(1).ok_or(CodecError::Bounds)?;
        let size = 9usize
            .checked_add(relative.len())
            .and_then(|n| n.checked_add(raw.len()))
            .ok_or(CodecError::Bounds)?;
        self.bytes = self
            .bytes
            .checked_add(u64::try_from(size).map_err(|_| CodecError::Bounds)?)
            .ok_or(CodecError::Bounds)?;
        if self.records > MAX_BOOTSTRAP_ROWS || self.bytes > MAX_BOOTSTRAP_PRIMARY_BYTES {
            return Err(CodecError::Bounds);
        }
        self.last_key = Some(relative.to_vec());
        Ok(())
    }
    pub fn finish(mut self) -> (Hash, u64, u64) {
        self.digest.update(self.records.to_be_bytes());
        self.digest.update(self.bytes.to_be_bytes());
        (self.digest.finalize().into(), self.records, self.bytes)
    }
}
impl Default for InitialSourceRoster {
    fn default() -> Self {
        Self::new()
    }
}

/// Positive original authority checkpoint. The immutable manifest is only
/// provenance, not an ACL grant. The actual inactive-group scanner must
/// prove the same canonical primary roster, revision, bytes and commitment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InitialSourceAuthority {
    pub exact_manifest: ImmutableObjectRef,
    pub semantic_roster_sha256: Hash,
    pub origin_authority_sha256: Hash,
    pub records: u64,
    pub bytes: u64,
    pub authorization_revision: u64,
    pub pages: u32,
    pub max_key_bytes: u64,
    pub max_value_bytes: u64,
    pub reference_records: u64,
    pub reference_bytes: u64,
}
impl InitialSourceAuthority {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.exact_manifest
            .append(p, MAX_BOOTSTRAP_MANIFEST_BYTES)?;
        for h in [&self.semantic_roster_sha256, &self.origin_authority_sha256] {
            nz(h)?;
            p.extend(h);
        }
        if self.records == 0
            || self.records > MAX_BOOTSTRAP_ROWS
            || self.pages == 0
            || u64::from(self.pages) > self.records
            || u64::from(self.pages)
                < self.records.div_ceil(
                    crate::source::bootstrap::import::MAX_SOURCE_BOOTSTRAP_PAGE_ROWS as u64,
                )
            || self.bytes == 0
            || self.bytes > MAX_BOOTSTRAP_PRIMARY_BYTES
            || self.authorization_revision == 0
            || self.authorization_revision > i64::MAX as u64
            || self.max_key_bytes == 0
            || self.max_value_bytes == 0
            || self.max_key_bytes > self.bytes
            || self.max_value_bytes > self.bytes
            || self.max_key_bytes > max_source_key_bytes() as u64
            || self.max_value_bytes > max_source_value_bytes()? as u64
            || self.reference_records == 0
            || self.reference_records > MAX_BOOTSTRAP_REFERENCE_ROWS
            || self.reference_bytes == 0
            || self.reference_bytes > MAX_BOOTSTRAP_REFERENCE_BYTES
        {
            return Err(CodecError::Bounds);
        }
        for n in [
            self.records,
            self.bytes,
            self.authorization_revision,
            self.max_key_bytes,
            self.max_value_bytes,
            self.reference_records,
            self.reference_bytes,
        ] {
            p.extend(n.to_be_bytes());
        }
        p.extend(self.pages.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            exact_manifest: ImmutableObjectRef::read(r, MAX_BOOTSTRAP_MANIFEST_BYTES)?,
            semantic_roster_sha256: hash(r)?,
            origin_authority_sha256: hash(r)?,
            records: r.u64()?,
            bytes: r.u64()?,
            authorization_revision: r.u64()?,
            max_key_bytes: r.u64()?,
            max_value_bytes: r.u64()?,
            reference_records: r.u64()?,
            reference_bytes: r.u64()?,
            pages: r.u32()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_verified(&self, actual: &Self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        actual.append(&mut Vec::new())?;
        if actual != self {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// Dedicated original configuration provider namespace. The immutable
/// reference identifies bytes, never grants access to an arbitrary object.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogConfigProviderPolicy {
    pub provider: crate::object::ObjectProvider,
    pub scope_sha256: Hash,
    pub key_prefix: String,
}
pub fn private_prefixes_disjoint(a: &str, b: &str) -> bool {
    a != b
        && !a.strip_prefix(b).is_some_and(|s| s.starts_with('/'))
        && !b.strip_prefix(a).is_some_and(|s| s.starts_with('/'))
}
impl CatalogConfigProviderPolicy {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.key_prefix.is_empty()
            || self.key_prefix.len() > 800
            || self
                .key_prefix
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
            || !self
                .key_prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'='))
        {
            return Err(CodecError::Inconsistent);
        }
        nz(&self.scope_sha256)?;
        p.push(self.provider as u8);
        p.extend(self.scope_sha256);
        framed(p, self.key_prefix.as_bytes())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let provider = match r.u8()? {
            1 => crate::object::ObjectProvider::S3,
            2 => crate::object::ObjectProvider::Oss,
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            provider,
            scope_sha256: hash(r)?,
            key_prefix: String::from_utf8(crate::command::read_frame(r, 800)?)
                .map_err(|_| CodecError::Utf8)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-CONFIG-PROVIDER-POLICY-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    fn expected_key(
        &self,
        name: &str,
        incarnation: &str,
        revision: u64,
        content: &Hash,
    ) -> Result<String, CodecError> {
        self.append(&mut Vec::new())?;
        let name: Hash = Sha256::digest(name.as_bytes()).into();
        let incarnation: Hash = Sha256::digest(incarnation.as_bytes()).into();
        Ok(format!(
            "{}/{}/{}/{}/{}.json",
            self.key_prefix,
            crate::source::publication::hex(&name),
            crate::source::publication::hex(&incarnation),
            revision,
            crate::source::publication::hex(content)
        ))
    }
    pub fn require_descriptor(
        &self,
        d: &crate::source::catalog::CatalogDescriptor,
    ) -> Result<(), CodecError> {
        d.commitment()?;
        let key = self.expected_key(
            &d.name,
            &d.incarnation,
            d.revision,
            &d.content.content_sha256,
        )?;
        if d.content.provider != self.provider
            || d.content.scope_sha256 != self.scope_sha256
            || d.content.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_draft(
        &self,
        d: &crate::source::catalog::CatalogDraft,
    ) -> Result<(), CodecError> {
        d.commitment()?;
        let n = &d.projection;
        let key = self.expected_key(
            &n.name,
            &n.incarnation,
            n.revision,
            &d.target.content_sha256,
        )?;
        if d.target.provider != self.provider
            || d.target.scope_sha256 != self.scope_sha256
            || d.target.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceScopePolicy {
    pub maximum_records: u64,
    pub maximum_bytes: u64,
    pub watch_events: u64,
    pub catalog_baseline_max_records: u64,
    pub catalog_baseline_max_bytes: u64,
    pub frame_provider: FrameProviderPolicy,
    pub native_release_signer_sha256: Hash,
    pub frame_provider_signer_sha256: Hash,
    pub catalog_config_provider: CatalogConfigProviderPolicy,
    pub catalog_config_signer_sha256: Hash,
    pub bootstrap_authority_signer_sha256: Hash,
    pub initial_authority: InitialSourceAuthority,
}
/// Worst-case exact original initial activation compare+scan bounds.
/// The root recovery owner adds its own membership/recovery writes before
/// preflighting every voter. These are not caller-selected physical limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceActivationBounds {
    pub primary_records: usize,
    pub primary_bytes: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub reference_records: usize,
    pub reference_bytes: usize,
}
impl SourceScopePolicy {
    pub fn activation_bounds(&self) -> Result<SourceActivationBounds, CodecError> {
        self.initial_authority.append(&mut Vec::new())?;
        let n = |v: u64| usize::try_from(v).map_err(|_| CodecError::Bounds);
        let a = &self.initial_authority;
        let policy_key = source_scope_policy_key(1)?.len();
        let receipt_key = crate::source::bootstrap::receipt::source_bootstrap_receipt_key(1)?.len();
        let budget_key = crate::source::budget::source_domain_budget_key(1)?.len();
        let progress_key =
            crate::source::bootstrap::import::source_bootstrap_import_progress_key(1)?.len();
        let config_key = crate::source::qualification::catalog_config_qualification_key(1)?.len();
        let native_key = crate::managed::policy::native_proof_policy_key(1)?.len();
        let native_value = storage::max_encoded_envelope_bytes(
            crate::managed::policy::MAX_NATIVE_PROOF_POLICY_BYTES,
        )?;
        let config_value = storage::max_encoded_envelope_bytes(
            crate::source::qualification::MAX_CATALOG_CONFIG_QUALIFICATION_BYTES,
        )?;
        let policy_value = storage::max_encoded_envelope_bytes(MAX_POLICY_BYTES)?;
        let receipt_value = storage::max_encoded_envelope_bytes(
            crate::source::bootstrap::receipt::MAX_RECEIPT_BYTES,
        )?;
        let budget_value = storage::max_encoded_envelope_bytes(80)?;
        let progress_value = crate::source::bootstrap::import::max_encoded_progress_bytes()?;
        let overhead = policy_key
            + receipt_key
            + budget_key
            + progress_key
            + policy_value
            + receipt_value
            + budget_value
            + progress_value
            + config_key
            + config_value
            + native_key
            + native_value;
        Ok(SourceActivationBounds {
            primary_records: n(a.records)?.checked_add(6).ok_or(CodecError::Bounds)?,
            primary_bytes: n(a.bytes)?
                .checked_add(overhead)
                .ok_or(CodecError::Bounds)?,
            max_key_bytes: n(a.max_key_bytes)?
                .max(policy_key)
                .max(receipt_key)
                .max(budget_key)
                .max(progress_key)
                .max(config_key)
                .max(native_key),
            max_value_bytes: n(a.max_value_bytes)?
                .max(policy_value)
                .max(receipt_value)
                .max(budget_value)
                .max(progress_value)
                .max(config_value)
                .max(native_value),
            reference_records: n(a.reference_records)?,
            reference_bytes: n(a.reference_bytes)?,
        })
    }
    pub fn domain_budget(&self) -> Result<SourceDomainBudget, CodecError> {
        let b = SourceDomainBudget {
            max_records: self.maximum_records,
            max_bytes: self.maximum_bytes,
            used_records: 0,
            used_bytes: 0,
            max_catalog_records: self.catalog_baseline_max_records,
            max_catalog_bytes: self.catalog_baseline_max_bytes,
            used_catalog_records: 0,
            used_catalog_bytes: 0,
            native_identity_highwater: 0,
            reserved_native_bytes: 0,
        };
        b.validate()?;
        Ok(b)
    }
    pub fn initial_watch(&self) -> Result<WatchWatermark, CodecError> {
        WatchWatermark::initial(self.watch_events)
    }
    pub fn frame_policy_sha256(&self) -> Result<Hash, CodecError> {
        frame_policy_sha256(&self.frame_provider)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.domain_budget()?;
        self.initial_watch()?;
        self.activation_bounds()?;
        if self.initial_authority.records > self.maximum_records
            || self.initial_authority.bytes > self.maximum_bytes
        {
            return Err(CodecError::Bounds);
        }
        // Every original frame role is explicitly required for the complete
        // source task+stage product. No partial or provider-only activation.
        if self.frame_provider.purpose_mask != 15
            || (self.frame_provider.provider == self.catalog_config_provider.provider
                && !private_prefixes_disjoint(
                    &self.frame_provider.key_prefix,
                    &self.catalog_config_provider.key_prefix,
                ))
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.maximum_records.to_be_bytes());
        p.extend(self.maximum_bytes.to_be_bytes());
        p.extend(self.watch_events.to_be_bytes());
        p.extend(self.catalog_baseline_max_records.to_be_bytes());
        p.extend(self.catalog_baseline_max_bytes.to_be_bytes());
        self.frame_provider.append(p)?;
        self.catalog_config_provider.append(p)?;
        for h in [
            &self.native_release_signer_sha256,
            &self.frame_provider_signer_sha256,
            &self.bootstrap_authority_signer_sha256,
            &self.catalog_config_signer_sha256,
        ] {
            nz(h)?;
            p.extend(h);
        }
        self.initial_authority.append(p)?;
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            maximum_records: r.u64()?,
            maximum_bytes: r.u64()?,
            watch_events: r.u64()?,
            catalog_baseline_max_records: r.u64()?,
            catalog_baseline_max_bytes: r.u64()?,
            frame_provider: FrameProviderPolicy::read(r)?,
            catalog_config_provider: CatalogConfigProviderPolicy::read(r)?,
            native_release_signer_sha256: hash(r)?,
            frame_provider_signer_sha256: hash(r)?,
            bootstrap_authority_signer_sha256: hash(r)?,
            catalog_config_signer_sha256: hash(r)?,
            initial_authority: InitialSourceAuthority::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-SECURITY-SOURCE-SCOPE-POLICY-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = vec![1];
        self.append(&mut p)?;
        storage::encode(
            Kind::SourceScopePolicy,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_POLICY_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) = storage::decode(
            Kind::SourceScopePolicy,
            raw,
            FEATURE_SOURCE_PUBLICATION,
            MAX_POLICY_BYTES,
        )?;
        if features != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self::read(&mut r)?;
        r.finish()?;
        if v.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
}
pub fn source_scope_policy_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([51, 1]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(k)
}
pub fn frame_policy_sha256(policy: &FrameProviderPolicy) -> Result<Hash, CodecError> {
    let mut p = b"PANGROVA-META-ORIGINAL-SOURCE-FRAME-PROVIDER-POLICY-V17\0".to_vec();
    policy.append(&mut p)?;
    Ok(Sha256::digest(p).into())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::object::ObjectProvider;
    pub(crate) fn policy() -> SourceScopePolicy {
        SourceScopePolicy {
            maximum_records: 512,
            maximum_bytes: 8 * 1024 * 1024,
            watch_events: 16,
            catalog_baseline_max_records: 32,
            catalog_baseline_max_bytes: 512 * 1024,
            frame_provider: FrameProviderPolicy {
                provider: ObjectProvider::S3,
                scope_sha256: [0x22; 32],
                key_prefix: "private/source-frames".into(),
                purpose_mask: 15,
            },
            catalog_config_provider: CatalogConfigProviderPolicy {
                provider: ObjectProvider::S3,
                scope_sha256: [0x44; 32],
                key_prefix: "private/catalog-config".into(),
            },
            catalog_config_signer_sha256: [10; 32],
            native_release_signer_sha256: [3; 32],
            frame_provider_signer_sha256: [4; 32],
            bootstrap_authority_signer_sha256: [5; 32],
            initial_authority: InitialSourceAuthority {
                exact_manifest: ImmutableObjectRef {
                    provider: ObjectProvider::S3,
                    scope_sha256: [6; 32],
                    object_key: "private/import/manifest.pb".into(),
                    version_id: "exact-version".into(),
                    size_bytes: 100,
                    content_sha256: [7; 32],
                },
                semantic_roster_sha256: [8; 32],
                origin_authority_sha256: [9; 32],
                records: 12,
                bytes: 2048,
                authorization_revision: 5,
                pages: 1,
                max_key_bytes: 128,
                max_value_bytes: 1024,
                reference_records: 256,
                reference_bytes: 65536,
            },
        }
    }
    #[test]
    fn selected_sql_roster_preflight_covers_full_128_heads_before_provisioning() {
        let (records, bytes) = sql_roster_required_scan_bounds().unwrap();
        assert_eq!(records, 145);
        assert!(bytes < MAX_SOURCE_SELECTED_BYTES);
        require_sql_roster_scan_capacity(records, bytes).unwrap();
        assert!(require_sql_roster_scan_capacity(64, bytes).is_err());
        assert!(require_sql_roster_scan_capacity(records - 1, bytes).is_err());
        assert!(require_sql_roster_scan_capacity(records, bytes - 1).is_err());
        println!("SQL_ROSTER_SCAN_RECORDS={records} SQL_ROSTER_SCAN_BYTES={bytes}");
    }
    #[test]
    fn exact_scope_policy_canonical_and_roster_capacity() {
        let p = policy();
        assert_eq!(
            crate::source::publication::hex(&p.frame_policy_sha256().unwrap()),
            "aca4b029511deff89373501b43f8bfa65ff9bb28d944f68e145f10cbe47333d9"
        );
        assert_eq!(
            SourceScopePolicy::decode(&p.encode(8).unwrap()).unwrap(),
            (8, p.clone())
        );
        let mut changed = p.clone();
        changed.catalog_baseline_max_records = 513;
        assert!(changed.encode(8).is_err());
        let mut invalid = p.clone();
        invalid.initial_authority.pages = 0;
        assert!(invalid.encode(8).is_err());
        let mut invalid = p.clone();
        invalid.initial_authority.pages = 13;
        assert!(invalid.encode(8).is_err());
        let mut changed = p.clone();
        changed.initial_authority.records = 513;
        assert!(changed.encode(8).is_err());
        let mut collision = p.clone();
        collision.catalog_config_provider.key_prefix = "private/source-frames/catalog".into();
        assert!(collision.encode(8).is_err());
        let mut changed = p.clone();
        changed.frame_provider.purpose_mask = 1;
        assert!(changed.encode(8).is_err());
        let mut changed = p.clone();
        changed.initial_authority.authorization_revision += 1;
        assert_ne!(changed.commitment().unwrap(), p.commitment().unwrap());
        assert!(p
            .initial_authority
            .require_verified(&changed.initial_authority)
            .is_err());
    }
}

/// Canonical one source scope policy/provenance/progress relative family.
/// All three exact rows belong to the same original source scope; never
/// accept an auxiliary row, unknown subtype, or foreign copied key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceScopeRelativeValue {
    Policy(SourceScopePolicy),
    BootstrapReceipt(crate::source::bootstrap::receipt::SourceBootstrapReceipt),
    ImportProgress(crate::source::bootstrap::import::SourceBootstrapImportProgress),
    CatalogConfigQualification(crate::source::qualification::InstallCatalogConfigQualification),
    NativeProofPolicy(crate::managed::policy::SignedNativeProofPolicy),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceScopeRelativeRecord {
    pub revision: u64,
    pub value: SourceScopeRelativeValue,
}
pub fn validate_source_scope_relative_record(
    auxiliary: bool,
    key: &[u8],
    raw: &[u8],
) -> Result<SourceScopeRelativeRecord, CodecError> {
    if auxiliary || key.first() != Some(&51) {
        return Err(CodecError::Kind);
    }
    let (revision, canonical, value) = match key.get(1) {
        Some(1) => {
            let (r, v) = SourceScopePolicy::decode(raw)?;
            (
                r,
                source_scope_policy_key(1)?,
                SourceScopeRelativeValue::Policy(v),
            )
        }
        Some(2) => {
            let v = crate::source::bootstrap::receipt::SourceBootstrapReceipt::decode(raw)?;
            (
                v.admitted.index,
                crate::source::bootstrap::receipt::source_bootstrap_receipt_key(1)?,
                SourceScopeRelativeValue::BootstrapReceipt(v),
            )
        }
        Some(3) => {
            let (r, v) =
                crate::source::bootstrap::import::SourceBootstrapImportProgress::decode(raw)?;
            (
                r,
                crate::source::bootstrap::import::source_bootstrap_import_progress_key(1)?,
                SourceScopeRelativeValue::ImportProgress(v),
            )
        }
        Some(4) => {
            let (r, v) =
                crate::source::qualification::InstallCatalogConfigQualification::decode(raw)?;
            (
                r,
                crate::source::qualification::catalog_config_qualification_key(1)?,
                SourceScopeRelativeValue::CatalogConfigQualification(v),
            )
        }
        Some(5) => {
            let (r, v) = crate::managed::policy::SignedNativeProofPolicy::decode(raw)?;
            (
                r,
                crate::managed::policy::native_proof_policy_key(1)?,
                SourceScopeRelativeValue::NativeProofPolicy(v),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    if canonical.get(9..) != Some(key) {
        return Err(CodecError::Inconsistent);
    }
    Ok(SourceScopeRelativeRecord { revision, value })
}
