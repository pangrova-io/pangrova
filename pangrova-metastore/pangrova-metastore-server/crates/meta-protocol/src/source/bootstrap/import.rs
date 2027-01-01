//! The one inactive original source import authority. Imported content is
//! bounded typed M-domain state, not arbitrary KV or native/object bytes.
//! A signed page cannot grant ordinary serving until the complete selected
//! roster and independently verified original manifest have been checked.
use crate::{
    command::{framed, read_frame},
    index::Hash,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    root::scope::ScopeRecoveryPending,
    source::acl::{AclCell, FEATURE_SOURCE_PUBLICATION},
    source::catalog::CatalogCell,
    source::policy::{
        max_source_key_bytes, max_source_value_bytes, InitialSourceAuthority, SourceScopePolicy,
    },
    source::publication::{validate_source_relative_record, SourceCell},
    source::query::OriginalQueryAdmission,
    source::session::SqlSessionCell,
    source::subject::SourceSubjectAttestation,
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
use sha2::{Digest, Sha256};
pub const MAX_SOURCE_BOOTSTRAP_PAGE_BYTES: usize = 1280 * 1024;
/// Existing configured original Raft command cap (not a new wider ingress).
pub const MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES: usize = 2 * 1024 * 1024;
/// Dedicated exact outer root control header reservation. The sole outer
/// encoder must also check its actual header against this finite cap.
pub const MAX_SOURCE_BOOTSTRAP_ROOT_HEADER_BYTES: usize = 4096;
pub fn max_encoded_progress_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(MAX_SOURCE_BOOTSTRAP_PROGRESS_BYTES)
}
/// Exact shared archive logical proof upper bound plus the original
/// configured root receipt/leaf maxima, one typed page, and the finite
/// dedicated root header. Reject before provisioning if it cannot fit.
pub fn source_bootstrap_command_required_bytes(
    max_receipt_payload: usize,
    max_leaf_bytes: usize,
) -> Result<usize, CodecError> {
    if max_receipt_payload == 0
        || max_leaf_bytes == 0
        || max_leaf_bytes > crate::index::MAX_LEAF_BYTES
    {
        return Err(CodecError::Bounds);
    }
    let receipt = storage::max_encoded_envelope_bytes(max_receipt_payload)?;
    let archive = 32usize
        .checked_add(crate::index::PROOF_BYTES)
        .and_then(|n| n.checked_add(10))
        .and_then(|n| n.checked_add(max_leaf_bytes))
        .and_then(|n| n.checked_add(receipt))
        .ok_or(CodecError::Bounds)?;
    let total = MAX_SOURCE_BOOTSTRAP_PAGE_BYTES
        .checked_add(5)
        .and_then(|n| n.checked_add(MAX_SOURCE_BOOTSTRAP_ROOT_HEADER_BYTES))
        .and_then(|n| n.checked_add(5))
        .and_then(|n| n.checked_add(archive))
        .ok_or(CodecError::Bounds)?;
    if total > MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES {
        return Err(CodecError::Bounds);
    }
    Ok(total)
}
pub const MAX_SOURCE_BOOTSTRAP_PAGE_ROWS: usize = 128;
pub const MAX_SOURCE_BOOTSTRAP_PROGRESS_BYTES: usize = 16 * 1024;
const DOMAIN: &[u8] = b"PANGROVA-META-ORIGINAL-SOURCE-BOOTSTRAP-PAGE-V17\0";
fn h(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}

/// Existing original typed primary cells only. This enum is the import
/// transport projection of the same source records, not a second authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceBootstrapCell {
    Acl(AclCell),
    Source(SourceCell),
    Subject(SourceSubjectAttestation),
    Session(SqlSessionCell),
    Admission(OriginalQueryAdmission),
    Catalog(CatalogCell),
}
// Only a foreground command can publish a delegation and its original receipt.
fn require_original_acl(row: &AclCell) -> Result<(), CodecError> {
    match row {
        AclCell::LanceProtectedRead(_) => Err(CodecError::Inconsistent),
        AclCell::PrivatePaimon(v) if v.claimed.is_some() => Err(CodecError::Inconsistent),
        AclCell::PaimonRead(v) if v.claimed.is_some() => Err(CodecError::Inconsistent),
        AclCell::PaimonRestrictedRead(v) if v.claimed.is_some() => Err(CodecError::Inconsistent),
        AclCell::OrdinaryFirstWrite(v) if v.claimed.is_some() => Err(CodecError::Inconsistent),
        AclCell::OrdinaryRead(v) if v.claimed.is_some() => Err(CodecError::Inconsistent),
        AclCell::GeneratedWrite(v) if v.claimed.is_some() => Err(CodecError::Inconsistent),
        AclCell::Delegations(_)
        | AclCell::GrantLocation { .. }
        | AclCell::PrivilegeRecord { .. } => Err(CodecError::Inconsistent),
        _ => Ok(()),
    }
}

impl SourceBootstrapCell {
    pub fn encode_selected(
        &self,
        generation: u64,
        revision: u64,
    ) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
        let (key, raw) = match self {
            Self::Acl(v) => {
                require_original_acl(v)?;
                (v.identity().key(generation)?, v.encode(revision)?)
            }
            // No baseline importer may manufacture a live format journal or a
            // destination full LogId. A verified native SDK migration/retained
            // historical proof is a separate qualification not yet installed.
            Self::Source(
                SourceCell::IcebergHead(_)
                | SourceCell::PaimonHead(_)
                | SourceCell::NativeNameIndex(_)
                | SourceCell::ManagedFormatJournal(_)
                | SourceCell::NativeNameCustody(_)
                | SourceCell::ManagedIcebergNamespace(_)
                | SourceCell::IcebergRoot(_)
                | SourceCell::Embedding(_)
                | SourceCell::AiModel(_)
                | SourceCell::ModelReference(_)
                | SourceCell::GeneratedWork(_)
                | SourceCell::IcebergCreateSeedSlot(_)
                | SourceCell::IcebergCreateSeedClaim(_)
                | SourceCell::OrdinaryNativeAdmission(_)
                    | SourceCell::NativePriorPolicy(_)
                    | SourceCell::NativeFreshOrigin(_)
                | SourceCell::NativeOriginInspection(_)
                | SourceCell::OrdinaryIcebergAppendSlot(_)
                | SourceCell::OrdinaryIcebergAppendClaim(_)
                | SourceCell::OrdinaryIcebergPositiveHistory(_)
                | SourceCell::OrdinaryIcebergFirstHistory(_)
                | SourceCell::EventDispatch(_)
                | SourceCell::EventPublication(_)
                | SourceCell::GeneratedPublication(_)
                | SourceCell::EventSlot(_)
                | SourceCell::LanceOfficialBtree(_)
                | SourceCell::LanceOrdinarySlot(_)
                | SourceCell::LancePublication(_)
                | SourceCell::LanceVersion(_)
                | SourceCell::BlobRetentionOrigin(_) | SourceCell::BlobRetentionLive(_)
                | SourceCell::BlobMetadataCustody(_)
                | SourceCell::BlobRetentionCoverage(_)
                | SourceCell::LanceDeclaration(_)
                | SourceCell::LanceNamespace(_)
                | SourceCell::TrainingDataset(_)
                | SourceCell::FeatureCatalog(_)
                | SourceCell::EventHead(_)
                | SourceCell::StreamCheckpoint(_)
                | SourceCell::Stream(_)
                | SourceCell::StageImport(_)
                | SourceCell::StagePending(_)
                | SourceCell::StageCopyPage(_)
                | SourceCell::StageExpiration(_)
                | SourceCell::StageExact(_)
                | SourceCell::FileDirectory(_)
                | SourceCell::CopySource(_)
                | SourceCell::StageChild(_)
                | SourceCell::StagePreparation(_)
                | SourceCell::SecurityAudit(_)
                | SourceCell::Index(_)
                | SourceCell::IndexHead(_)
                | SourceCell::IndexHistory(_)
                | SourceCell::IndexBuild(_)
                | SourceCell::IndexArtifact(_)
                | SourceCell::IndexPin(_)
                | SourceCell::IndexRebuildWork(_)
                | SourceCell::IndexNativeBinding(_) | SourceCell::IndexNativeDrop(_) | SourceCell::IndexNativeRetirement(_) | SourceCell::IndexNativeDropLocator(_)
                | SourceCell::IndexReference(_)
                | SourceCell::IndexReferenceAnchor(_)
                | SourceCell::Generation(_)
                | SourceCell::CompactionPage(_)
                | SourceCell::PaimonPointer(_) | SourceCell::PaimonPublication(_)
                | SourceCell::TableMaintenance(_)
                | SourceCell::PaimonEvolution(_)
                | SourceCell::Paimon(_)
                | SourceCell::IcebergUuid(_)
                | SourceCell::ManagedIcebergTable(_),
            ) => return Err(CodecError::Inconsistent),
            Self::Source(SourceCell::TaskPlan(v)) if !matches!(v.source, crate::source::task::OriginalTaskSource::Lance(_)) => {
                return Err(CodecError::Inconsistent)
            }
            Self::Source(SourceCell::TaskFrame(v)) if !matches!(v.owner.source, crate::source::task::OriginalTaskSource::Lance(_)) => {
                return Err(CodecError::Inconsistent)
            }
            Self::Source(v) => (v.key(generation)?, v.encode(revision)?),
            Self::Subject(v) => (
                crate::source::subject::source_subject_key(generation, &v.query_operation_id)?,
                v.encode(revision)?,
            ),
            Self::Session(v) => (v.key(generation)?, v.encode(revision)?),
            Self::Admission(v) => (
                crate::source::query::admission_key(generation, &v.query_operation_id)?,
                v.encode(revision)?,
            ),
            Self::Catalog(v) => (v.key(generation)?, v.encode(revision)?),
        };
        if key.len() > max_source_key_bytes() || raw.len() > max_source_value_bytes()? {
            return Err(CodecError::Bounds);
        }
        validate_source_relative_record(false, key.get(9..).ok_or(CodecError::Bounds)?, &raw)?;
        Ok((key, raw))
    }
    fn tag(&self) -> u8 {
        match self {
            Self::Acl(_) => 1,
            Self::Source(_) => 2,
            Self::Subject(_) => 3,
            Self::Session(_) => 4,
            Self::Admission(_) => 5,
            Self::Catalog(_) => 6,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        // Fixed canonical delivery envelope revision 1 on the signed transport;
        // actual selected destination encode uses the committed applied revision.
        let (_, raw) = self.encode_selected(1, 1)?;
        p.push(self.tag());
        p.extend(
            u32::try_from(raw.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        p.extend(raw);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let size = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        if size > max_source_value_bytes()? {
            return Err(CodecError::Bounds);
        }
        let raw = r.take(size)?;
        let (revision, v) = match tag {
            1 => {
                let (rev, v) = AclCell::decode(raw)?;
                (rev, Self::Acl(v))
            }
            2 => {
                let (rev, v) = SourceCell::decode(raw)?;
                (rev, Self::Source(v))
            }
            3 => {
                let (rev, v) = SourceSubjectAttestation::decode(raw)?;
                (rev, Self::Subject(v))
            }
            4 => {
                let (rev, v) = SqlSessionCell::decode(raw)?;
                (rev, Self::Session(v))
            }
            5 => {
                let (rev, v) = OriginalQueryAdmission::decode(raw)?;
                (rev, Self::Admission(v))
            }
            6 => {
                let (rev, v) = CatalogCell::decode(raw)?;
                (rev, Self::Catalog(v))
            }
            _ => return Err(CodecError::Kind),
        };
        if revision != 1 || v.encode_selected(1, 1)?.1 != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn is_current_catalog(&self) -> bool {
        matches!(self, Self::Catalog(CatalogCell::Current(_)))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceBootstrapImportPage {
    pub pending: ScopeRecoveryPending,
    pub policy_sha256: Hash,
    pub verified_original_authority: InitialSourceAuthority,
    pub ordinal: u32,
    pub rows: Vec<SourceBootstrapCell>,
    pub signer_key: Hash,
    pub signature: [u8; 64],
}
impl SourceBootstrapImportPage {
    fn append_fields(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.pending.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.rows.is_empty()
            || self.rows.len() > MAX_SOURCE_BOOTSTRAP_PAGE_ROWS
        {
            return Err(CodecError::Bounds);
        }
        nz(&self.policy_sha256)?;
        framed(p, &self.pending.encode()?)?;
        p.extend(self.policy_sha256);
        self.verified_original_authority.append(p)?;
        p.extend(self.ordinal.to_be_bytes());
        p.extend(
            u16::try_from(self.rows.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        let mut last = None::<Vec<u8>>;
        for row in &self.rows {
            let (key, _) = row.encode_selected(1, 1)?;
            if last.as_ref().is_some_and(|k| k >= &key) {
                return Err(CodecError::Inconsistent);
            }
            row.append(p)?;
            last = Some(key);
            if p.len() > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES {
                return Err(CodecError::Bounds);
            }
        }
        Ok(())
    }
    pub fn canonical_signed_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = DOMAIN.to_vec();
        self.append_fields(&mut p)?;
        if p.len().checked_add(96).ok_or(CodecError::Bounds)? > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-SOURCE-BOOTSTRAP-PAGE-OPERATION-V17\0".to_vec();
        framed(&mut p, &self.pending.encode()?)?;
        p.extend(self.policy_sha256);
        p.extend(self.ordinal.to_be_bytes());
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        Ok(Sha256::digest(self.canonical_signed_body()?).into())
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.canonical_signed_body()?;
        nz(&self.signer_key)?;
        if self.signature == [0; 64] {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        self.append_fields(&mut p)?;
        p.extend(self.signer_key);
        p.extend(self.signature);
        if p.len() > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let pending = ScopeRecoveryPending::decode(&read_frame(&mut r, 2048)?)?;
        let policy_sha256 = h(&mut r)?;
        let verified_original_authority = InitialSourceAuthority::read(&mut r)?;
        let ordinal = r.u32()?;
        let count = usize::from(r.u16()?);
        if count == 0 || count > MAX_SOURCE_BOOTSTRAP_PAGE_ROWS {
            return Err(CodecError::Bounds);
        }
        let mut rows = Vec::with_capacity(count);
        for _ in 0..count {
            rows.push(SourceBootstrapCell::read(&mut r)?);
        }
        let v = Self {
            pending,
            policy_sha256,
            verified_original_authority,
            ordinal,
            rows,
            signer_key: h(&mut r)?,
            signature: r.take(64)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        r.finish()?;
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_current(
        &self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.encode()?;
        if &self.pending != pending
            || !pending.created.at_or_before(previous)
            || self.ordinal >= policy.initial_authority.pages
            || self.policy_sha256 != policy.commitment()?
            || <Hash>::from(Sha256::digest(self.signer_key))
                != policy.bootstrap_authority_signer_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        policy
            .initial_authority
            .require_verified(&self.verified_original_authority)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        previous: PersistedLogId,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<(), CodecError> {
        self.require_current(pending, policy, previous)?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.signer_key,
            policy.bootstrap_authority_signer_sha256,
            &self.canonical_signed_body()?,
            &self.signature,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceBootstrapImportProgress {
    pub pending_sha256: Hash,
    pub policy_sha256: Hash,
    pub next_ordinal: u32,
    pub records: u64,
    pub bytes: u64,
    pub last_relative_key: Vec<u8>,
    pub last_page_sha256: Hash,
}
impl SourceBootstrapImportProgress {
    pub fn pending_sha256(pending: &ScopeRecoveryPending) -> Result<Hash, CodecError> {
        Ok(Sha256::digest(pending.encode()?).into())
    }
    pub fn require_current(
        &self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
    ) -> Result<(), CodecError> {
        self.encode(1)?;
        if self.pending_sha256 != Self::pending_sha256(pending)?
            || self.policy_sha256 != policy.commitment()?
            || self.next_ordinal > policy.initial_authority.pages
            || self.records > policy.initial_authority.records
            || self.bytes > policy.initial_authority.bytes
        {
            return Err(CodecError::Inconsistent);
        }
        let authority = &policy.initial_authority;
        authority.require_remaining(
            authority.pages - self.next_ordinal,
            authority.records - self.records,
            authority.bytes - self.bytes,
        )
    }
    pub fn complete(
        &self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
    ) -> Result<bool, CodecError> {
        self.require_current(pending, policy)?;
        Ok(self.next_ordinal == policy.initial_authority.pages
            && self.records == policy.initial_authority.records
            && self.bytes == policy.initial_authority.bytes)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0
            || self.next_ordinal == 0
            || self.records == 0
            || u64::from(self.next_ordinal) > self.records
            || self.bytes == 0
            || self.last_relative_key.is_empty()
            || self.last_relative_key.len() > max_source_key_bytes() - 9
        {
            return Err(CodecError::Bounds);
        }
        for h in [
            &self.pending_sha256,
            &self.policy_sha256,
            &self.last_page_sha256,
        ] {
            nz(h)?;
        }
        let mut p = vec![3];
        p.extend(self.pending_sha256);
        p.extend(self.policy_sha256);
        p.extend(self.next_ordinal.to_be_bytes());
        p.extend(self.records.to_be_bytes());
        p.extend(self.bytes.to_be_bytes());
        framed(&mut p, &self.last_relative_key)?;
        p.extend(self.last_page_sha256);
        storage::encode(
            Kind::SourceScopePolicy,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_SOURCE_BOOTSTRAP_PROGRESS_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::SourceScopePolicy,
            raw,
            FEATURE_SOURCE_PUBLICATION,
            MAX_SOURCE_BOOTSTRAP_PROGRESS_BYTES,
        )?;
        if f != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        if r.u8()? != 3 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            pending_sha256: h(&mut r)?,
            policy_sha256: h(&mut r)?,
            next_ordinal: r.u32()?,
            records: r.u64()?,
            bytes: r.u64()?,
            last_relative_key: read_frame(&mut r, max_source_key_bytes() - 9)?,
            last_page_sha256: h(&mut r)?,
        };
        r.finish()?;
        if v.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
pub fn source_bootstrap_import_progress_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([51, 3]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(k)
}

/// Sole command32 inactive source action. The outer shared root command
/// retains original actor/process, route, clock and operation receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceBootstrapAction {
    ImportPage(SourceBootstrapImportPage),
    VerifyComplete(crate::source::bootstrap::receipt::SourceBootstrapEvidence),
}
impl SourceBootstrapAction {
    /// Shared original operation replay must be exact; current partial progress
    /// is not an operation receipt and cannot authorize a missing hot/cold receipt.
    pub fn require_replay(
        &self,
        receipt: &crate::source::publication::SourceAuthorityReceipt,
        intent_sha256: &Hash,
        absolute_deadline: crate::command::InstantValue,
    ) -> Result<(), CodecError> {
        use crate::source::publication::SourceOutcome;
        if receipt.operation_id != self.operation_id()?
            || &receipt.intent_sha256 != intent_sha256
            || receipt.absolute_deadline != absolute_deadline
            || !matches!(
                (self, &receipt.outcome),
                (Self::ImportPage(_), SourceOutcome::BootstrapPage { .. })
                    | (
                        Self::VerifyComplete(_),
                        SourceOutcome::BootstrapComplete { .. }
                    )
            )
        {
            return Err(CodecError::Inconsistent);
        }
        receipt.encode(65536)?;
        Ok(())
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::ImportPage(v) => v.operation_id(),
            Self::VerifyComplete(v) => v.operation_id(),
        }
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let (tag, body) = match self {
            Self::ImportPage(v) => (1, v.encode()?),
            Self::VerifyComplete(v) => (2, v.encode()?),
        };
        let mut p = vec![tag];
        p.extend(
            u32::try_from(body.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        p.extend(body);
        if p.len() > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES + 5 {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES + 5 {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let tag = r.u8()?;
        let len = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        let body = r.take(len)?;
        let v = match tag {
            1 => Self::ImportPage(SourceBootstrapImportPage::decode(body)?),
            2 => Self::VerifyComplete(
                crate::source::bootstrap::receipt::SourceBootstrapEvidence::decode(body)?,
            ),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{InstantValue, MetaScopeRoute},
        object::{ImmutableObjectRef, ObjectProvider},
        source::acl::{
            DirectRoleAssignments, GrantChildren, OriginalGrant, RoleGrants, TenantAuthority,
            TenantMembership,
        },
        source::bootstrap::receipt::SourceBootstrapEvidence,
        source::catalog::{
            CatalogDescriptor, CatalogState, CatalogStorageContract, CatalogType, DeploymentUse,
            RoutePolicy,
        },
        source::policy::InitialSourceRoster,
    };
    #[test]
    fn bootstrap_cannot_manufacture_runtime_delegations_or_receipts() {
        use crate::source::acl::{privilege::PrivilegeRecord, Delegations};
        for row in [
            AclCell::Delegations(Delegations::new("tenant", "reader")),
            AclCell::GrantLocation {
                id: 20,
                tenant: "tenant".into(),
                role: "reader".into(),
            },
            AclCell::PrivilegeRecord {
                tenant: "tenant".into(),
                principal: "admin".into(),
                request: "original".into(),
                record: PrivilegeRecord {
                    authorization_revision: 1,
                    changed: 2,
                    recorded_at: InstantValue {
                        epoch_second: 1,
                        nano: 0,
                    },
                },
            },
        ] {
            let raw = row.encode(1).unwrap();
            let key = row.identity().key(1).unwrap();
            assert!(SourceBootstrapCell::Acl(row).encode_selected(1, 1).is_err());
            assert!(PendingSourceImportProof::new()
                .observe(&key[9..], &raw)
                .is_err());
        }
    }

    fn fixture() -> (
        SourceScopePolicy,
        ScopeRecoveryPending,
        Vec<SourceBootstrapCell>,
        Hash,
    ) {
        let mut policy = crate::source::policy::tests::policy();
        let signer: [u8; 32] = [
            0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64,
            0x07, 0x3a, 0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68,
            0xf7, 0x07, 0x51, 0x1a,
        ];
        policy.bootstrap_authority_signer_sha256 = Sha256::digest(signer).into();
        policy.catalog_config_signer_sha256 = Sha256::digest(signer).into();
        let created = PersistedLogId {
            term: 1,
            node_id: 1,
            index: 2,
        };
        let pending = ScopeRecoveryPending {
            route: MetaScopeRoute {
                cluster_incarnation: b"test-cluster".to_vec(),
                scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                group_id: vec![1],
                owner_epoch: 1,
                authority_epoch: 1,
                directory_revision: 2,
            },
            created,
            membership: PersistedLogId {
                index: 1,
                ..created
            },
            group_descriptor_sha256: [10; 32],
        };
        let grant = OriginalGrant {
            id: 1,
            privilege: "INSERT".into(),
            object_type: "TABLE".into(),
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            table: Some("events".into()),
            column: None,
            with_grant_option: true,
            cascade_revoke: false,
            granted_by: Some("owner".into()),
            granted_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            parent_grant_id: None,
        };
        let mut catalog = CatalogDescriptor {
            native_format_owner: None,
            name: "lake".into(),
            catalog_type: CatalogType::Connector,
            provider: "lance".into(),
            state: CatalogState::Active,
            deployment_use: DeploymentUse::Serving,
            incarnation: "catalog-inc".into(),
            revision: 1,
            allowed_tenants: vec!["tenant-a".into()],
            storage: Some(CatalogStorageContract {
                provider: "lance".into(),
                revision: 1,
                s3: RoutePolicy::RequireStandardBinding,
                oss: RoutePolicy::RequireStandardBinding,
                other: RoutePolicy::ValidateOnly,
            }),
            content: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [6; 32],
                object_key: "private/config".into(),
                version_id: "config-version".into(),
                size_bytes: 42,
                content_sha256: [7; 32],
            },
            configuration_fingerprint_sha256: [8; 32],
            verified_descriptor_receipt: [9; 32],
        };
        let n: Hash = Sha256::digest(catalog.name.as_bytes()).into();
        let i: Hash = Sha256::digest(catalog.incarnation.as_bytes()).into();
        catalog.content.scope_sha256 = policy.catalog_config_provider.scope_sha256;
        catalog.content.object_key = format!(
            "{}/{}/{}/{}/{}.json",
            policy.catalog_config_provider.key_prefix,
            crate::source::publication::hex(&n),
            crate::source::publication::hex(&i),
            catalog.revision,
            crate::source::publication::hex(&catalog.content.content_sha256)
        );
        policy
            .catalog_config_provider
            .require_descriptor(&catalog)
            .unwrap();

        let mut rows = vec![
            SourceBootstrapCell::Acl(AclCell::Tenant(TenantAuthority {
                tenant: "tenant-a".into(),
                active: true,
                allowed_catalogs: vec!["lake".into()],
                allowed_schemas: vec!["raw".into()],
                query_limits: crate::source::acl::TenantQueryLimits {
                    max_concurrent_queries: 32,
                    max_queued_queries: 64,
                    max_daily_query_count: 10_000,
                    max_daily_scan_bytes: 1_099_511_627_776,
                },
            })),
            // Controlled fixture starts with no original active sessions; the positive
            // empty roster is part of the original signed import, not synthesized at OPEN.
            SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
                crate::source::session::SqlTenantRoster::empty("tenant-a").unwrap(),
            )),
            SourceBootstrapCell::Acl(AclCell::Membership(TenantMembership {
                tenant: "tenant-a".into(),
                principal: "alice".into(),
                role: "writer".into(),
            })),
            SourceBootstrapCell::Acl(AclCell::DirectRoles(DirectRoleAssignments {
                principal: "alice".into(),
                roles: vec!["writer".into()],
            })),
            SourceBootstrapCell::Acl(AclCell::RoleGrants(RoleGrants {
                role: "writer".into(),
                grants: vec![grant],
            })),
            SourceBootstrapCell::Acl(AclCell::GrantChildren(GrantChildren {
                parent: 1,
                children: vec![],
            })),
            SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(5)),
            SourceBootstrapCell::Catalog(CatalogCell::Current(catalog.clone())),
            SourceBootstrapCell::Catalog(CatalogCell::Revision(catalog)),
        ];
        rows.sort_by_key(|r| r.encode_selected(1, 1).unwrap().0);
        let mut roster = InitialSourceRoster::new();
        let (mut max_key, mut max_value) = (0, 0);
        for row in &rows {
            let (key, raw) = row.encode_selected(1, 1).unwrap();
            roster.observe(&key[9..], &raw).unwrap();
            max_key = max_key.max(key.len());
            max_value = max_value.max(raw.len());
        }
        let (root, records, bytes) = roster.finish();
        // Rebuild the controlled original fixture manifest identity from its
        // exact sorted canonical typed rows. Never reuse an earlier object
        // version/checksum after changing the signed authority roster.
        let mut manifest = b"PANGROVA-CONTROLLED-ORIGINAL-SOURCE-FIXTURE-V17\0".to_vec();
        manifest.extend(records.to_be_bytes());
        for row in &rows {
            let (key, raw) = row.encode_selected(1, 1).unwrap();
            let relative = &key[9..];
            manifest.extend((relative.len() as u32).to_be_bytes());
            manifest.extend(relative);
            manifest.extend((raw.len() as u32).to_be_bytes());
            manifest.extend(raw);
        }
        let manifest_sha: Hash = Sha256::digest(&manifest).into();
        let manifest_hex = crate::source::publication::hex(&manifest_sha);
        policy.initial_authority.exact_manifest.object_key =
            format!("private/import/fixture/{manifest_hex}.pb");
        policy.initial_authority.exact_manifest.version_id = format!("fixture-{manifest_hex}");
        policy.initial_authority.exact_manifest.size_bytes = i64::try_from(manifest.len()).unwrap();
        policy.initial_authority.exact_manifest.content_sha256 = manifest_sha;
        policy.initial_authority.semantic_roster_sha256 = root;
        policy.initial_authority.records = records;
        policy.initial_authority.bytes = bytes;
        policy.initial_authority.max_key_bytes = max_key as u64;
        policy.initial_authority.max_value_bytes = max_value as u64;
        (policy, pending, rows, signer)
    }
    #[test]
    fn completed_import_must_match_the_signed_roster_before_provenance_arrives() {
        use crate::source::budget::source_domain_budget_key;
        let (policy, pending, rows, _) = fixture();
        let check = |policy: &SourceScopePolicy| {
            let mut proof = PendingSourceImportProof::new();
            let mut last_relative_key = Vec::new();
            let mut changes = Vec::new();
            for row in &rows {
                let (key, raw) = row.encode_selected(7, 10).unwrap();
                last_relative_key = key[9..].to_vec();
                proof.observe(&last_relative_key, &raw).unwrap();
                changes.push((
                    None,
                    Some((key.len() + raw.len()) as u64),
                    row.is_current_catalog(),
                ));
            }
            let budget = policy
                .domain_budget()
                .unwrap()
                .apply(&changes)
                .unwrap()
                .unwrap();
            let budget_key = source_domain_budget_key(7).unwrap();
            proof
                .observe(&budget_key[9..], &budget.encode(10).unwrap())
                .unwrap();
            let progress = SourceBootstrapImportProgress {
                pending_sha256: SourceBootstrapImportProgress::pending_sha256(&pending).unwrap(),
                policy_sha256: policy.commitment().unwrap(),
                records: budget.used_records,
                bytes: budget.used_bytes,
                next_ordinal: policy.initial_authority.pages,
                last_relative_key,
                last_page_sha256: [1; 32],
            };
            proof.finish(&pending, policy, Some(&progress), None)
        };
        assert_eq!(check(&policy), Ok(false));
        let mut other = policy.clone();
        other.initial_authority.semantic_roster_sha256[0] ^= 1;
        assert_eq!(check(&other), Err(CodecError::Inconsistent));
        let mut other = policy;
        other.initial_authority.authorization_revision += 1;
        assert_eq!(check(&other), Err(CodecError::Inconsistent));
    }

    #[test]
    fn signed_page_and_complete_fixture_for_real_two_generation_restart() {
        let (policy, pending, rows, signer) = fixture();
        use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
        let raw="302e020100300506032b6570042204209d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60".as_bytes().chunks_exact(2)
   .map(|b|u8::from_str_radix(std::str::from_utf8(b).unwrap(),16).unwrap()).collect::<Vec<_>>();
        let key = Ed25519KeyPair::from_pkcs8(&raw).unwrap();
        assert_eq!(key.public_key().as_ref(), &signer);
        let mut page = SourceBootstrapImportPage {
            pending: pending.clone(),
            policy_sha256: policy.commitment().unwrap(),
            verified_original_authority: policy.initial_authority.clone(),
            ordinal: 0,
            rows,
            signer_key: signer,
            signature: [1; 64],
        };
        page.signature = key
            .sign(&page.canonical_signed_body().unwrap())
            .as_ref()
            .try_into()
            .unwrap();
        let mut complete = SourceBootstrapEvidence {
            pending: pending.clone(),
            observed_cut: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 10,
            },
            policy_sha256: policy.commitment().unwrap(),
            verified_original_authority: policy.initial_authority.clone(),
            signer_key: signer,
            signature: [1; 64],
        };
        complete.signature = key
            .sign(&complete.canonical_signed_body().unwrap())
            .as_ref()
            .try_into()
            .unwrap();
        #[cfg(feature = "bootstrap-signature")]
        {
            let provider = rustls::crypto::aws_lc_rs::default_provider();
            let prior = PersistedLogId {
                term: 1,
                node_id: 1,
                index: 10,
            };
            page.verify(&pending, &policy, prior, &provider).unwrap();
            let mut substituted = page.clone();
            let tenant = substituted
                .rows
                .iter_mut()
                .find_map(|row| match row {
                    SourceBootstrapCell::Acl(AclCell::Tenant(tenant)) => Some(tenant),
                    _ => None,
                })
                .unwrap();
            tenant.query_limits.max_queued_queries += 1;
            assert_eq!(
                substituted.encode().unwrap().len(),
                page.encode().unwrap().len()
            );
            assert!(substituted
                .verify(&pending, &policy, prior, &provider)
                .is_err());
            complete
                .verify(&pending, &policy, prior, &provider)
                .unwrap();
        }
        let hex = |v: &[u8]| v.iter().map(|b| format!("{b:02x}")).collect::<String>();
        println!("IMPORT_POLICY={}\nIMPORT_PAGE_BODY={}\nIMPORT_PAGE_RAW={}\nIMPORT_COMPLETE_BODY={}\nIMPORT_COMPLETE_RAW={}",
   hex(&policy.encode(2).unwrap()),hex(&page.canonical_signed_body().unwrap()),hex(&page.encode().unwrap()),
   hex(&complete.canonical_signed_body().unwrap()),hex(&complete.encode().unwrap()));
        let mut config_body = Vec::new();
        for v in [
            "pangrova-independent-role-acceptance-v1",
            "META_CATALOG_CONFIG_PROVIDER",
            &"e".repeat(40),
            "fixture",
            "linux-x86_64",
            "49",
            "1",
            &"01".repeat(32),
            &"02".repeat(32),
            &"03".repeat(32),
            &"04".repeat(32),
            "fixture-role",
            &"09".repeat(32),
        ] {
            crate::command::framed(&mut config_body, v.as_bytes()).unwrap();
        }
        config_body.extend(1u32.to_be_bytes());
        crate::command::framed(
            &mut config_body,
            format!(
                "META_CATALOG_CONFIG_V17:{}",
                crate::source::publication::hex(
                    &policy.catalog_config_provider.commitment().unwrap()
                )
            )
            .as_bytes(),
        )
        .unwrap();
        let config = crate::source::qualification::InstallCatalogConfigQualification {
            scope_policy_sha256: policy.commitment().unwrap(),
            administrator_certificate_sha256: [13; 32],
            administrator_enrollment_revision: 2,
            evidence: crate::source::qualification::SignedOriginalReleaseRole {
                signer_key: signer,
                body: config_body.clone(),
                signature: key.sign(&config_body).as_ref().try_into().unwrap(),
            },
        };
        config.require_policy(&policy).unwrap();
        #[cfg(feature = "bootstrap-signature")]
        config
            .verify(&policy, &rustls::crypto::aws_lc_rs::default_provider())
            .unwrap();
        println!(
            "IMPORT_CONFIG_BODY={}\nIMPORT_CONFIG_RAW={}",
            hex(&config_body),
            hex(&config.encode(3).unwrap())
        );
        assert_eq!(
            SourceBootstrapImportPage::decode(&page.encode().unwrap()).unwrap(),
            page
        );
        let action = SourceBootstrapAction::ImportPage(page.clone());
        assert_eq!(
            SourceBootstrapAction::decode(&action.encode().unwrap()).unwrap(),
            action
        );
        let mut foreign = page.clone();
        foreign.rows.reverse();
        assert!(foreign.encode().is_err());
        let mut next = page.clone();
        next.ordinal = 1;
        assert_ne!(next.operation_id().unwrap(), page.operation_id().unwrap());
        assert!(next
            .require_current(
                &pending,
                &policy,
                PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 10
                }
            )
            .is_err());
        let mut changed_policy = policy.clone();
        changed_policy.initial_authority.pages = 2;
        assert_ne!(
            changed_policy.commitment().unwrap(),
            policy.commitment().unwrap()
        );
        let deadline = InstantValue {
            epoch_second: 20,
            nano: 0,
        };
        let receipt = crate::source::publication::SourceAuthorityReceipt {
            operation_id: action.operation_id().unwrap(),
            intent_sha256: [33; 32],
            applied_revision: 10,
            absolute_deadline: deadline,
            outcome: crate::source::publication::SourceOutcome::BootstrapPage {
                progress_sha256: [34; 32],
            },
        };
        action
            .require_replay(&receipt, &[33; 32], deadline)
            .unwrap();
        let mut wrong = receipt.clone();
        wrong.outcome = crate::source::publication::SourceOutcome::BootstrapComplete {
            receipt_sha256: [34; 32],
        };
        assert!(action.require_replay(&wrong, &[33; 32], deadline).is_err());
        assert!(action
            .require_replay(&receipt, &[35; 32], deadline)
            .is_err());
        let mut changed = page.clone();
        changed.rows.pop();
        assert_eq!(
            changed.operation_id().unwrap(),
            page.operation_id().unwrap()
        );
        assert_ne!(changed.commitment().unwrap(), page.commitment().unwrap());
        let mut first = InitialSourceRoster::new();
        let mut second = InitialSourceRoster::new();
        for row in &page.rows {
            let (k, v) = row.encode_selected(7, 10).unwrap();
            first.observe(&k[9..], &v).unwrap();
            let (k, v) = row.encode_selected(19, 10).unwrap();
            second.observe(&k[9..], &v).unwrap();
        }
        assert_eq!(first.finish(), second.finish());
    }
    #[test]
    fn original_large_acl_cell_fits_single_typed_page_without_generic_kv() {
        let (policy, pending, _, signer) = fixture();
        let text = "a".repeat(1000);
        let grants = (1..=250)
            .map(|id| OriginalGrant {
                id,
                privilege: "INSERT".into(),
                object_type: "TABLE".into(),
                catalog: Some(text.clone()),
                schema: Some(text.clone()),
                table: Some(text.clone()),
                column: None,
                with_grant_option: false,
                cascade_revoke: false,
                granted_by: Some(text.clone()),
                granted_at: InstantValue {
                    epoch_second: 1,
                    nano: 0,
                },
                parent_grant_id: None,
            })
            .collect();
        let row = SourceBootstrapCell::Acl(AclCell::RoleGrants(RoleGrants {
            role: "writer".into(),
            grants,
        }));
        let (_, raw) = row.encode_selected(1, 1).unwrap();
        assert!(raw.len() > 512 * 1024);
        assert!(raw.len() <= max_source_value_bytes().unwrap());
        let page = SourceBootstrapImportPage {
            pending,
            policy_sha256: policy.commitment().unwrap(),
            verified_original_authority: policy.initial_authority,
            ordinal: 0,
            rows: vec![row],
            signer_key: signer,
            signature: [1; 64],
        };
        let encoded = page.encode().unwrap();
        assert!(encoded.len() < MAX_SOURCE_BOOTSTRAP_PAGE_BYTES);
        assert!(
            source_bootstrap_command_required_bytes(128 * 1024, crate::index::MAX_LEAF_BYTES)
                .unwrap()
                < MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES
        );
        assert!(
            source_bootstrap_command_required_bytes(1024 * 1024, crate::index::MAX_LEAF_BYTES)
                .is_err()
        );
        assert_eq!(SourceBootstrapImportPage::decode(&encoded).unwrap(), page);
    }
}

/// Pending-only physical reopen consistency. Never used to authorize an
/// ordinary scope or a new recoverability floor. Actual later-page FK and
/// lineage checks occur only after complete original signed roster proof.
pub struct PendingSourceImportProof {
    roster: crate::source::policy::InitialSourceRoster,
    last_relative_key: Option<Vec<u8>>,
    budget: Option<crate::source::budget::SourceDomainBudget>,
    catalog_records: u64,
    catalog_bytes: u64,
    authorization_revision: Option<u64>,
}
impl PendingSourceImportProof {
    pub fn new() -> Self {
        Self {
            roster: crate::source::policy::InitialSourceRoster::new(),
            last_relative_key: None,
            budget: None,
            catalog_records: 0,
            catalog_bytes: 0,
            authorization_revision: None,
        }
    }
    pub fn observe(&mut self, relative: &[u8], raw: &[u8]) -> Result<(), CodecError> {
        let record = validate_source_relative_record(false, relative, raw)?;
        if let crate::source::publication::SourceRelativeValue::Acl(row) = &record.value {
            require_original_acl(row)?;
        }
        if let crate::source::publication::SourceRelativeValue::Budget(v) = record.value {
            if self.budget.replace(v).is_some() {
                return Err(CodecError::Inconsistent);
            }
            return Ok(());
        }
        if matches!(
            record.value,
            crate::source::publication::SourceRelativeValue::Subject(_)
                | crate::source::publication::SourceRelativeValue::Materialization(_)
                | crate::source::publication::SourceRelativeValue::Source(
                    SourceCell::EventDispatch(_)
                        | SourceCell::EventPublication(_)
                        | SourceCell::EventSlot(_)
                        | SourceCell::LanceOfficialBtree(_)
                        | SourceCell::LanceOrdinarySlot(_)
                        | SourceCell::LancePublication(_)
                        | SourceCell::LanceVersion(_)
                        | SourceCell::BlobRetentionOrigin(_) | SourceCell::BlobRetentionLive(_)
                        | SourceCell::BlobMetadataCustody(_)
                        | SourceCell::BlobRetentionCoverage(_)
                        | SourceCell::LanceDeclaration(_)
                        | SourceCell::LanceNamespace(_)
                        | SourceCell::TrainingDataset(_)
                        | SourceCell::FeatureCatalog(_)
                        | SourceCell::EventHead(_)
                        | SourceCell::StreamCheckpoint(_)
                )
                | crate::source::publication::SourceRelativeValue::Source(SourceCell::Stream(_))
                | crate::source::publication::SourceRelativeValue::Source(
                    SourceCell::PaimonEvolution(_)
                        | SourceCell::Paimon(_)
                        | SourceCell::Embedding(_)
                        | SourceCell::AiModel(_)
                        | SourceCell::ModelReference(_)
                        | SourceCell::GeneratedWork(_)
                        | SourceCell::IcebergCreateSeedSlot(_)
                        | SourceCell::IcebergCreateSeedClaim(_)
                | SourceCell::OrdinaryNativeAdmission(_)
                    | SourceCell::NativePriorPolicy(_)
                    | SourceCell::NativeFreshOrigin(_)
                | SourceCell::NativeOriginInspection(_)
                | SourceCell::OrdinaryIcebergAppendSlot(_)
                | SourceCell::OrdinaryIcebergAppendClaim(_)
                | SourceCell::OrdinaryIcebergPositiveHistory(_)
                | SourceCell::OrdinaryIcebergFirstHistory(_)
                        | SourceCell::GeneratedPublication(_)
                        | SourceCell::StageImport(_)
                        | SourceCell::StagePending(_)
                        | SourceCell::StageCopyPage(_)
                        | SourceCell::StageExpiration(_)
                        | SourceCell::StageExact(_)
                        | SourceCell::FileDirectory(_)
                | SourceCell::CopySource(_)
                        | SourceCell::StageChild(_)
                        | SourceCell::StagePreparation(_)
                        | SourceCell::SecurityAudit(_)
                        | SourceCell::Index(_)
                        | SourceCell::IndexHead(_)
                        | SourceCell::IndexHistory(_)
                        | SourceCell::IndexBuild(_)
                        | SourceCell::IndexArtifact(_)
                        | SourceCell::IndexPin(_)
                        | SourceCell::IndexRebuildWork(_)
                        | SourceCell::IndexNativeBinding(_) | SourceCell::IndexNativeDrop(_) | SourceCell::IndexNativeRetirement(_) | SourceCell::IndexNativeDropLocator(_)
                        | SourceCell::IndexReference(_)
                        | SourceCell::IndexReferenceAnchor(_)
                        | SourceCell::Generation(_)
                        | SourceCell::CompactionPage(_)
                        | SourceCell::PaimonPointer(_) | SourceCell::PaimonPublication(_)
                        | SourceCell::TableMaintenance(_)
                )
                | crate::source::publication::SourceRelativeValue::Lineage(_)
                | crate::source::publication::SourceRelativeValue::Semantic(_)
                | crate::source::publication::SourceRelativeValue::Quality(_)
        ) {
            return Err(CodecError::Inconsistent);
        }
        if matches!(
            record.value,
            crate::source::publication::SourceRelativeValue::Catalog(CatalogCell::Current(_))
        ) {
            self.catalog_records = self
                .catalog_records
                .checked_add(1)
                .ok_or(CodecError::Bounds)?;
            let bytes = 9usize
                .checked_add(relative.len())
                .and_then(|n| n.checked_add(raw.len()))
                .ok_or(CodecError::Bounds)?;
            self.catalog_bytes = self
                .catalog_bytes
                .checked_add(u64::try_from(bytes).map_err(|_| CodecError::Bounds)?)
                .ok_or(CodecError::Bounds)?;
        }
        if let crate::source::publication::SourceRelativeValue::Acl(
            AclCell::AuthorizationRevision(v),
        ) = record.value
        {
            if self.authorization_revision.replace(v).is_some() {
                return Err(CodecError::Inconsistent);
            }
        }
        self.roster.observe(relative, raw)?;
        self.last_relative_key = Some(relative.to_vec());
        Ok(())
    }
    pub fn finish(
        self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        progress: Option<&SourceBootstrapImportProgress>,
        complete: Option<&crate::source::bootstrap::receipt::SourceBootstrapReceipt>,
    ) -> Result<bool, CodecError> {
        let budget = self.budget.ok_or(CodecError::Inconsistent)?;
        let initial_rows_sha256 = self.roster.initial_rows_sha256();
        let (root, records, bytes) = self.roster.finish();
        if budget.max_records != policy.maximum_records
            || budget.max_bytes != policy.maximum_bytes
            || budget.max_catalog_records != policy.catalog_baseline_max_records
            || budget.max_catalog_bytes != policy.catalog_baseline_max_bytes
            || budget.used_records != records
            || budget.used_bytes != bytes
            || budget.used_catalog_records != self.catalog_records
            || budget.used_catalog_bytes != self.catalog_bytes
        {
            return Err(CodecError::Inconsistent);
        }
        let Some(progress) = progress else {
            if records != 0 || bytes != 0 || complete.is_some() {
                return Err(CodecError::Inconsistent);
            }
            return Ok(false);
        };
        let all_rows = progress.complete(pending, policy)?;
        if progress.records != records
            || progress.bytes != bytes
            || self.last_relative_key.as_deref() != Some(&progress.last_relative_key)
        {
            return Err(CodecError::Inconsistent);
        }
        policy.initial_authority.require_authorization_span(
            None,
            &progress.last_relative_key,
            self.authorization_revision,
        )?;
        if all_rows
            && (root != policy.initial_authority.semantic_roster_sha256
                || self.authorization_revision
                    != Some(policy.initial_authority.authorization_revision))
        {
            return Err(CodecError::Inconsistent);
        }
        // A complete row roster without the separately signed original verified
        // provider manifest is still pending; never count it as recoverable.
        let Some(receipt) = complete else {
            return Ok(false);
        };
        if !all_rows
            || receipt.initial_rows_sha256 != initial_rows_sha256
            || receipt.evidence.pending != *pending
            || receipt.evidence.policy_sha256 != policy.commitment()?
            || receipt.evidence.verified_original_authority != policy.initial_authority
        {
            return Err(CodecError::Inconsistent);
        }
        // True here is *structural completeness only*. The current root caller
        // independently verifies actual signer proof and all source references.
        Ok(true)
    }
}
impl Default for PendingSourceImportProof {
    fn default() -> Self {
        Self::new()
    }
}
