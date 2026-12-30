//! One original current catalog descriptor owner in the same security-source
//! authority scope. Native provider and immutable config payload remain
//! independently owned. A current directory route is NOT a business catalog.
use crate::object::transfer::{OriginalTransferCuts, OriginalTransferPhase};
use crate::{
    command::{framed, opaque, read_frame, text},
    index::Hash,
    object::ImmutableObjectRef,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::acl::{CurrentAcl, TableIdentity, FEATURE_SOURCE_PUBLICATION},
    source::subject::{CurrentSubjectIssuer, SourceSubjectAttestation},
    storage::{self, CodecError, Cursor, Kind},
};
use sha2::{Digest, Sha256};
const MAX: usize = 64 * 1024;
fn string(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > 2048 || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let v = String::from_utf8(read_frame(r, 2048)?).map_err(|_| CodecError::Utf8)?;
    string(&mut Vec::new(), &v)?;
    Ok(v)
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum CatalogType {
    Internal = 1,
    Connector = 2,
    Federation = 3,
}
impl CatalogType {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Internal),
            2 => Ok(Self::Connector),
            3 => Ok(Self::Federation),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum CatalogState {
    Creating = 1,
    Active = 2,
    Degraded = 3,
    Suspended = 4,
    Dropping = 5,
}
impl CatalogState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Creating),
            2 => Ok(Self::Active),
            3 => Ok(Self::Degraded),
            4 => Ok(Self::Suspended),
            5 => Ok(Self::Dropping),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum DeploymentUse {
    Serving = 1,
    PrivateRetainedMetadata = 2,
}
impl DeploymentUse {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Serving),
            2 => Ok(Self::PrivateRetainedMetadata),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RoutePolicy {
    OutsideStandardRouting = 1,
    ValidateOnly = 2,
    RequireStandardBinding = 3,
}
impl RoutePolicy {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::OutsideStandardRouting),
            2 => Ok(Self::ValidateOnly),
            3 => Ok(Self::RequireStandardBinding),
            _ => Err(CodecError::Kind),
        }
    }
}
/// Connector-owned exact current original storage routing declaration, not
/// qualification or credentials. All three original routes compulsory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogStorageContract {
    pub provider: String,
    pub revision: u32,
    pub s3: RoutePolicy,
    pub oss: RoutePolicy,
    pub other: RoutePolicy,
}
impl CatalogStorageContract {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        string(p, &self.provider)?;
        if self.revision == 0 || self.revision > i32::MAX as u32 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.revision.to_be_bytes());
        p.extend([self.s3 as u8, self.oss as u8, self.other as u8]);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            provider: read_string(r)?,
            revision: r.u32()?,
            s3: RoutePolicy::read(r)?,
            oss: RoutePolicy::read(r)?,
            other: RoutePolicy::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogProjection {
    pub name: String,
    pub catalog_type: CatalogType,
    pub provider: String,
    pub state: CatalogState,
    pub deployment_use: DeploymentUse,
    pub incarnation: String,
    pub revision: u64,
    pub allowed_tenants: Vec<String>,
    pub storage: Option<CatalogStorageContract>,
    pub native_format_owner: Option<crate::managed::format::ManagedNativeAuthority>,
}
impl CatalogProjection {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for s in [&self.name, &self.provider, &self.incarnation] {
            string(p, s)?;
        }
        if self.revision == 0
            || self.revision > i64::MAX as u64
            || self.allowed_tenants.len() > 4096
            || self
                .allowed_tenants
                .windows(2)
                .any(|w| w[0].as_bytes() >= w[1].as_bytes())
            || (self.deployment_use == DeploymentUse::PrivateRetainedMetadata
                && (self.catalog_type != CatalogType::Connector || self.provider != "paimon"))
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend([
            self.catalog_type as u8,
            self.state as u8,
            self.deployment_use as u8,
        ]);
        p.extend(self.revision.to_be_bytes());
        p.extend((self.allowed_tenants.len() as u16).to_be_bytes());
        for tenant in &self.allowed_tenants {
            string(p, tenant)?;
        }
        match &self.storage {
            None => p.push(0),
            Some(storage) => {
                if self.catalog_type != CatalogType::Connector || storage.provider != self.provider
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                storage.append(p)?;
            }
        }
        // Existing provider discriminator chooses exact format-specific
        // required canonical bytes. Non-native providers keep their own
        // original signed projection, not a compatibility interpretation.
        match (self.provider.as_str(), &self.native_format_owner) {
            ("iceberg" | "paimon", Some(owner)) if self.catalog_type == CatalogType::Connector => {
                owner.append(p)?
            }
            ("iceberg" | "paimon", _) | (_, Some(_)) => return Err(CodecError::Inconsistent),
            (_, None) => (),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let name = read_string(r)?;
        let provider = read_string(r)?;
        let incarnation = read_string(r)?;
        let catalog_type = CatalogType::read(r)?;
        let state = CatalogState::read(r)?;
        let deployment_use = DeploymentUse::read(r)?;
        let revision = r.u64()?;
        let n = r.u16()? as usize;
        if n > 4096 {
            return Err(CodecError::Bounds);
        }
        let mut allowed_tenants = Vec::with_capacity(n);
        for _ in 0..n {
            allowed_tenants.push(read_string(r)?);
        }
        let storage = match r.u8()? {
            0 => None,
            1 => Some(CatalogStorageContract::read(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let native_format_owner = if matches!(provider.as_str(), "iceberg" | "paimon") {
            Some(crate::managed::format::ManagedNativeAuthority::read(r)?)
        } else {
            None
        };
        let v = Self {
            name,
            catalog_type,
            provider,
            state,
            deployment_use,
            incarnation,
            revision,
            allowed_tenants,
            storage,
            native_format_owner,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

/// Exact current descriptor with original immutable config/property/comment
/// payload pointer. The original verified canonical descriptor bytes own the
/// private config; current M fields are checked when accepting the pointer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogDescriptor {
    pub name: String,
    pub catalog_type: CatalogType,
    pub provider: String,
    pub state: CatalogState,
    pub deployment_use: DeploymentUse,
    pub incarnation: String,
    pub revision: u64,
    pub allowed_tenants: Vec<String>,
    pub storage: Option<CatalogStorageContract>,
    pub native_format_owner: Option<crate::managed::format::ManagedNativeAuthority>,
    pub content: ImmutableObjectRef,
    pub configuration_fingerprint_sha256: Hash,
    pub verified_descriptor_receipt: Hash,
}
impl CatalogDescriptor {
    pub fn projection(&self) -> CatalogProjection {
        CatalogProjection {
            name: self.name.clone(),
            catalog_type: self.catalog_type,
            provider: self.provider.clone(),
            state: self.state,
            deployment_use: self.deployment_use,
            incarnation: self.incarnation.clone(),
            revision: self.revision,
            allowed_tenants: self.allowed_tenants.clone(),
            storage: self.storage.clone(),
            native_format_owner: self.native_format_owner.clone(),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.projection().append(p)?;
        if self.verified_descriptor_receipt == [0; 32]
            || self.configuration_fingerprint_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        self.content.append(p, 4 * 1024 * 1024)?;
        p.extend(self.configuration_fingerprint_sha256);
        p.extend(self.verified_descriptor_receipt);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = CatalogProjection::read(r)?;
        let d = Self {
            name: v.name,
            catalog_type: v.catalog_type,
            provider: v.provider,
            state: v.state,
            deployment_use: v.deployment_use,
            incarnation: v.incarnation,
            revision: v.revision,
            allowed_tenants: v.allowed_tenants,
            storage: v.storage,
            native_format_owner: v.native_format_owner,
            content: ImmutableObjectRef::read(r, 4 * 1024 * 1024)?,
            configuration_fingerprint_sha256: hash(r)?,
            verified_descriptor_receipt: hash(r)?,
        };
        d.append(&mut Vec::new())?;
        Ok(d)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn require_lance_source(
        &self,
        table: &TableIdentity,
        incarnation: &str,
        revision: u64,
        dataset_uri: &str,
    ) -> Result<(), CodecError> {
        self.commitment()?;
        if self.name != table.catalog
            || self.incarnation != incarnation
            || self.revision != revision
            || self.catalog_type != CatalogType::Connector
            || self.provider != "lance"
            || self.state != CatalogState::Active
            || self.deployment_use != DeploymentUse::Serving
            || (!self.allowed_tenants.is_empty() && !self.allowed_tenants.contains(&table.tenant))
        {
            return Err(CodecError::Inconsistent);
        }
        // Strict original exact-profile source publication requires actual
        // connector storage contract; absent contract is not a granting route.
        let contract = self.storage.as_ref().ok_or(CodecError::Inconsistent)?;
        let route = if dataset_uri.starts_with("s3://") {
            contract.s3
        } else if dataset_uri.starts_with("oss://") {
            contract.oss
        } else {
            contract.other
        };
        if route != RoutePolicy::RequireStandardBinding {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Original foreground DDL intent before provider I/O. No fabricated
/// immutable version or receipt may enter its stable authorization digest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogDraft {
    pub projection: CatalogProjection,
    pub target: crate::object::ImmutableObjectTarget,
    pub configuration_fingerprint_sha256: Hash,
}
impl CatalogDraft {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.projection.append(p)?;
        self.target.append(p, 4 * 1024 * 1024)?;
        if self.configuration_fingerprint_sha256 == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.configuration_fingerprint_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            projection: CatalogProjection::read(r)?,
            target: crate::object::ImmutableObjectTarget::read(r, 4 * 1024 * 1024)?,
            configuration_fingerprint_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-DRAFT-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn require_predecessor(
        &self,
        prior: Option<&CatalogDescriptor>,
        expected: Option<Hash>,
    ) -> Result<(), CodecError> {
        let n = &self.projection;
        match prior {
            None if n.revision == 1
                && expected.is_none()
                && n.state == CatalogState::Active
                && n.catalog_type == CatalogType::Connector
                && n.deployment_use == DeploymentUse::Serving => {}
            Some(old)
                if old.name == n.name
                    && old.incarnation == n.incarnation
                    && old.revision.checked_add(1) == Some(n.revision)
                    && old.catalog_type == n.catalog_type
                    && old.provider == n.provider
                    && old.native_format_owner == n.native_format_owner
                    && old.state == n.state
                    && old.deployment_use == n.deployment_use
                    && old.allowed_tenants == n.allowed_tenants
                    && expected == Some(old.commitment()?) => {}
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub fn finish(
        &self,
        content: &ImmutableObjectRef,
        receipt: Hash,
    ) -> Result<CatalogDescriptor, CodecError> {
        self.target.require_matches(content, 4 * 1024 * 1024)?;
        let n = &self.projection;
        let d = CatalogDescriptor {
            name: n.name.clone(),
            catalog_type: n.catalog_type,
            provider: n.provider.clone(),
            state: n.state,
            deployment_use: n.deployment_use,
            incarnation: n.incarnation.clone(),
            revision: n.revision,
            allowed_tenants: n.allowed_tenants.clone(),
            storage: n.storage.clone(),
            native_format_owner: n.native_format_owner.clone(),
            content: content.clone(),
            configuration_fingerprint_sha256: self.configuration_fingerprint_sha256,
            verified_descriptor_receipt: receipt,
        };
        d.commitment()?;
        Ok(d)
    }
}
/// Same one-shot original phase machine. The slot is keyed by catalog,
/// not per-attempt or per-version, so unknown START holds its exact slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogConfigTransfer {
    pub query_operation_id: Vec<u8>,
    pub owner: crate::source::publication::DdlExecutionOwner,
    pub subject_sha256: Hash,
    pub expected_previous_sha256: Option<Hash>,
    pub draft: CatalogDraft,
    pub provider_policy_sha256: Hash,
    pub provider_acceptance_sha256: Hash,
    pub phase: crate::source::input::FrameTransferPhase,
    pub start_actor: Option<CatalogConfigActor>,
    pub verified_actor: Option<CatalogConfigActor>,
    pub reserved_at: crate::storage::PersistedLogId,
    pub cuts: OriginalTransferCuts,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogConfigReadPurpose {
    LiveOriginalDdl,
    OriginalStartedCustody,
}
impl CatalogConfigTransfer {
    fn cut_phase(&self) -> OriginalTransferPhase {
        use crate::source::input::FrameTransferPhase::*;
        match self.phase {
            Reserved => OriginalTransferPhase::Reserved,
            Started { .. } => OriginalTransferPhase::Started,
            Acknowledged { .. } => OriginalTransferPhase::Acknowledged,
            Verified { .. } => OriginalTransferPhase::Verified,
        }
    }
    pub fn require_at(&self, applied: crate::storage::PersistedLogId) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        self.cuts.require_reservation(self.reserved_at, applied)
    }
    fn latest_cut(&self) -> crate::storage::PersistedLogId {
        self.cuts
            .verified_cut()
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved_at)
    }
    pub fn require_revision(&self, revision: u64) -> Result<(), CodecError> {
        if self.latest_cut().index != revision {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_original(
        &self,
        intent: &CatalogMutationIntent,
        policy: Hash,
        acceptance: Hash,
    ) -> Result<(), CodecError> {
        let draft = intent.action.draft().ok_or(CodecError::Kind)?;
        if self.query_operation_id != intent.query_operation_id
            || self.owner != intent.owner
            || self.subject_sha256 != intent.subject_attestation_sha256
            || self.expected_previous_sha256 != intent.expected_previous_sha256
            || &self.draft != draft
            || self.provider_policy_sha256 != policy
            || self.provider_acceptance_sha256 != acceptance
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_read_purpose(
        &self,
        intent: &CatalogMutationIntent,
        policy: Hash,
        acceptance: Hash,
        purpose: CatalogConfigReadPurpose,
    ) -> Result<(), CodecError> {
        use crate::source::input::FrameTransferPhase;
        self.append(&mut Vec::new())?;
        self.require_original(intent, policy, acceptance)?;
        match (&intent.action, purpose, &self.phase) {
            (CatalogMutation::Reserve(_), CatalogConfigReadPurpose::LiveOriginalDdl, _) => Ok(()),
            (
                CatalogMutation::Start { .. },
                CatalogConfigReadPurpose::LiveOriginalDdl,
                FrameTransferPhase::Reserved
                | FrameTransferPhase::Acknowledged { .. }
                | FrameTransferPhase::Verified { .. },
            ) => Ok(()),
            (
                CatalogMutation::Start { actor, .. },
                CatalogConfigReadPurpose::LiveOriginalDdl,
                FrameTransferPhase::Started { .. },
            ) if self.start_actor.as_ref() == Some(actor) => Ok(()),
            (
                CatalogMutation::Start { actor, .. },
                CatalogConfigReadPurpose::OriginalStartedCustody,
                FrameTransferPhase::Started { .. }
                | FrameTransferPhase::Acknowledged { .. }
                | FrameTransferPhase::Verified { .. },
            ) if self.start_actor.as_ref() == Some(actor) => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.query_operation_id)?;
        self.owner.require_query(&self.query_operation_id)?;
        framed(p, &self.query_operation_id)?;
        self.owner.append(p)?;
        for h in [
            &self.subject_sha256,
            &self.provider_policy_sha256,
            &self.provider_acceptance_sha256,
        ] {
            if *h == [0; 32] {
                return Err(CodecError::Inconsistent);
            }
            p.extend(h);
        }
        match self.expected_previous_sha256 {
            None => p.push(0),
            Some(h) => {
                if h == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                p.extend(h);
            }
        }
        self.draft.append(p)?;
        self.phase.append(p, &self.draft.target, 4 * 1024 * 1024)?;
        self.cuts
            .require_reservation(self.reserved_at, self.latest_cut())?;
        self.reserved_at.append_payload(p);
        self.cuts.append(self.cut_phase(), p)?;
        match (&self.phase, &self.start_actor) {
            (crate::source::input::FrameTransferPhase::Reserved, None) => p.push(0),
            (crate::source::input::FrameTransferPhase::Reserved, _) | (_, None) => {
                return Err(CodecError::Inconsistent)
            }
            (_, Some(actor)) => {
                p.push(1);
                actor.append(p)?;
            }
        }
        match (&self.phase, &self.verified_actor) {
            (crate::source::input::FrameTransferPhase::Verified { .. }, Some(actor)) => {
                p.push(1);
                actor.append(p)?;
            }
            (crate::source::input::FrameTransferPhase::Verified { .. }, _) => {
                return Err(CodecError::Inconsistent)
            }
            (_, None) => p.push(0),
            _ => return Err(CodecError::Inconsistent),
        }
        if let Some(actor) = &self.start_actor {
            use crate::source::input::FrameTransferPhase;
            let start = match self.phase {
                FrameTransferPhase::Started { start_sha256 }
                | FrameTransferPhase::Acknowledged { start_sha256, .. }
                | FrameTransferPhase::Verified { start_sha256, .. } => start_sha256,
                _ => return Err(CodecError::Inconsistent),
            };
            if start != self.start_digest(actor)? {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    fn start_digest(&self, actor: &CatalogConfigActor) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-CONFIG-START-V17\0".to_vec();
        p.extend(self.draft.commitment()?);
        actor.append(&mut p)?;
        framed(
            &mut p,
            &catalog_config_operation_id(&self.query_operation_id, 2)?,
        )?;
        Ok(Sha256::digest(p).into())
    }
    fn verified_receipt(
        &self,
        actor: &CatalogConfigActor,
        start: &Hash,
        revision: &ImmutableObjectRef,
    ) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-CONFIG-VERIFIED-V17\0".to_vec();
        p.extend(self.draft.commitment()?);
        revision.append(&mut p, 4 * 1024 * 1024)?;
        p.extend(start);
        p.extend(self.provider_policy_sha256);
        p.extend(self.provider_acceptance_sha256);
        actor.append(&mut p)?;
        framed(
            &mut p,
            &catalog_config_operation_id(&self.query_operation_id, 4)?,
        )?;
        Ok(Sha256::digest(p).into())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let query_operation_id = read_frame(r, 128)?;
        let owner = crate::source::publication::DdlExecutionOwner::read(r)?;
        let subject_sha256 = hash(r)?;
        let provider_policy_sha256 = hash(r)?;
        let provider_acceptance_sha256 = hash(r)?;
        let expected_previous_sha256 = match r.u8()? {
            0 => None,
            1 => Some(hash(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let draft = CatalogDraft::read(r)?;
        let phase = crate::source::input::FrameTransferPhase::read(r, 4 * 1024 * 1024)?;
        let reserved_at = crate::storage::PersistedLogId::read_payload(r)?;
        let cuts = OriginalTransferCuts::read(
            match &phase {
                crate::source::input::FrameTransferPhase::Reserved => {
                    OriginalTransferPhase::Reserved
                }
                crate::source::input::FrameTransferPhase::Started { .. } => {
                    OriginalTransferPhase::Started
                }
                crate::source::input::FrameTransferPhase::Acknowledged { .. } => {
                    OriginalTransferPhase::Acknowledged
                }
                crate::source::input::FrameTransferPhase::Verified { .. } => {
                    OriginalTransferPhase::Verified
                }
            },
            r,
        )?;
        let start_actor = match r.u8()? {
            0 => None,
            1 => Some(CatalogConfigActor::read(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let verified_actor = match r.u8()? {
            0 => None,
            1 => Some(CatalogConfigActor::read(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let v = Self {
            query_operation_id,
            owner,
            subject_sha256,
            expected_previous_sha256,
            draft,
            provider_policy_sha256,
            provider_acceptance_sha256,
            phase,
            start_actor,
            verified_actor,
            reserved_at,
            cuts,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn canonical_target_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = Vec::new();
        self.draft.target.append(&mut p, 4 * 1024 * 1024)?;
        Ok(p)
    }
    pub fn canonical_acknowledged_ref_bytes(&self) -> Result<Option<Vec<u8>>, CodecError> {
        self.append(&mut Vec::new())?;
        use crate::source::input::FrameTransferPhase;
        match &self.phase {
            FrameTransferPhase::Acknowledged { revision, .. }
            | FrameTransferPhase::Verified { revision, .. } => {
                let mut p = Vec::new();
                revision.append(&mut p, 4 * 1024 * 1024)?;
                Ok(Some(p))
            }
            _ => Ok(None),
        }
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-CONFIG-TRANSFER-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn descriptor(&self) -> Result<CatalogDescriptor, CodecError> {
        self.append(&mut Vec::new())?;
        let (
            crate::source::input::FrameTransferPhase::Verified {
                revision,
                start_sha256,
            },
            Some(actor),
        ) = (&self.phase, &self.verified_actor)
        else {
            return Err(CodecError::Inconsistent);
        };
        self.draft.finish(
            revision,
            self.verified_receipt(actor, start_sha256, revision)?,
        )
    }
}
/// Current and immutable historical descriptor identity under one original
/// catalog owner; history value is bounded pointer, not full config payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogCell {
    Current(CatalogDescriptor),
    Revision(CatalogDescriptor),
    ConfigTransfer(CatalogConfigTransfer),
}
impl CatalogCell {
    pub fn required_features(&self) -> u64 {
        let native = match self {
            Self::Current(c) | Self::Revision(c) => c.native_format_owner.is_some(),
            Self::ConfigTransfer(t) => t.draft.projection.native_format_owner.is_some(),
        };
        if native {
            crate::managed::format::MANAGED_SOURCE_FEATURES
        } else {
            FEATURE_SOURCE_PUBLICATION
        }
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        match self {
            Self::Current(v) => {
                p.push(1);
                v.append(&mut p)?;
            }
            Self::Revision(v) => {
                p.push(2);
                v.append(&mut p)?;
            }
            Self::ConfigTransfer(v) => {
                v.require_revision(revision)?;
                p.push(4);
                v.append(&mut p)?;
            }
        }
        storage::encode(
            Kind::SourceCatalogDescriptor,
            revision,
            self.required_features(),
            &p,
            MAX,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::SourceCatalogDescriptor,
            bytes,
            crate::managed::format::MANAGED_SOURCE_FEATURES,
            MAX,
        )?;
        let mut r = Cursor::new(p);
        let v = match r.u8()? {
            1 => Self::Current(CatalogDescriptor::read(&mut r)?),
            2 => Self::Revision(CatalogDescriptor::read(&mut r)?),
            4 => Self::ConfigTransfer(CatalogConfigTransfer::read(&mut r)?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if f != v.required_features() {
            return Err(CodecError::Feature);
        }
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Current(v) => catalog_current_key(g, &v.name),
            Self::Revision(v) => catalog_revision_key(g, &v.name, &v.incarnation, v.revision),
            Self::ConfigTransfer(v) => catalog_config_transfer_key(g, &v.draft.projection.name),
        }
    }
}
fn key(g: u64, fields: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    let mut p = crate::state::generation_prefix(g)?;
    p.extend([38, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    for f in fields {
        framed(&mut p, f)?;
    }
    Ok(p)
}
pub fn catalog_current_prefix(g: u64) -> Result<Vec<u8>, CodecError> {
    key(g, &[&[1]])
}
pub fn catalog_current_key(g: u64, name: &str) -> Result<Vec<u8>, CodecError> {
    string(&mut Vec::new(), name)?;
    key(g, &[&[1], name.as_bytes()])
}
pub fn catalog_config_transfer_key(g: u64, name: &str) -> Result<Vec<u8>, CodecError> {
    string(&mut Vec::new(), name)?;
    key(g, &[&[4], name.as_bytes()])
}
pub fn catalog_revision_key(
    g: u64,
    name: &str,
    inc: &str,
    revision: u64,
) -> Result<Vec<u8>, CodecError> {
    string(&mut Vec::new(), name)?;
    string(&mut Vec::new(), inc)?;
    if revision == 0 {
        return Err(CodecError::Bounds);
    }
    key(
        g,
        &[
            &[2],
            name.as_bytes(),
            inc.as_bytes(),
            &revision.to_be_bytes(),
        ],
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogConfigActor {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
}
impl CatalogConfigActor {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.certificate_sha256 == [0; 32] || self.enrollment_revision == 0 {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogMutation {
    Reserve(CatalogDraft),
    Start {
        draft: CatalogDraft,
        actor: CatalogConfigActor,
    },
    Ack {
        draft: CatalogDraft,
        actor: CatalogConfigActor,
        start: Hash,
        revision: ImmutableObjectRef,
    },
    Verify {
        draft: CatalogDraft,
        actor: CatalogConfigActor,
        start: Hash,
        revision: ImmutableObjectRef,
        observed_projection: CatalogProjection,
        observed_fingerprint: Hash,
    },
    Save(CatalogDraft),
    Drop {
        name: String,
        incarnation: String,
        revision: u64,
    },
}
impl CatalogMutation {
    pub fn number(&self) -> u8 {
        match self {
            Self::Reserve(_) => 1,
            Self::Start { .. } => 2,
            Self::Ack { .. } => 3,
            Self::Verify { .. } => 4,
            Self::Save(_) => 5,
            Self::Drop { .. } => 6,
        }
    }
    pub fn draft(&self) -> Option<&CatalogDraft> {
        match self {
            Self::Reserve(d)
            | Self::Save(d)
            | Self::Start { draft: d, .. }
            | Self::Ack { draft: d, .. }
            | Self::Verify { draft: d, .. } => Some(d),
            Self::Drop { .. } => None,
        }
    }
    pub fn privilege(&self) -> &'static str {
        match self {
            Self::Drop { .. } => "DROP_CATALOG",
            _ if self.target().2 == 1 => "CREATE_CATALOG",
            _ => "ALTER_CATALOG",
        }
    }

    pub fn target(&self) -> (&str, &str, u64) {
        match self {
            Self::Drop {
                name,
                incarnation,
                revision,
            } => (name, incarnation, *revision),
            Self::Reserve(d)
            | Self::Save(d)
            | Self::Start { draft: d, .. }
            | Self::Ack { draft: d, .. }
            | Self::Verify { draft: d, .. } => {
                let p = &d.projection;
                (&p.name, &p.incarnation, p.revision)
            }
        }
    }
    pub fn actor(&self) -> Option<&CatalogConfigActor> {
        match self {
            Self::Start { actor, .. } | Self::Ack { actor, .. } | Self::Verify { actor, .. } => {
                Some(actor)
            }
            _ => None,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogMutationIntent {
    pub query_operation_id: Vec<u8>,
    pub owner: crate::source::publication::DdlExecutionOwner,
    pub tenant: String,
    pub actor_principal: String,
    pub subject_attestation_sha256: Hash,
    pub expected_previous_sha256: Option<Hash>,
    pub action: CatalogMutation,
}
impl CatalogMutationIntent {
    fn append_stable(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.query_operation_id)?;
        self.owner.require_query(&self.query_operation_id)?;
        framed(p, &self.query_operation_id)?;
        string(p, &self.tenant)?;
        string(p, &self.actor_principal)?;
        match self.expected_previous_sha256 {
            None => p.push(0),
            Some(h) => {
                if h == [0; 32] {
                    return Err(CodecError::Bounds);
                }
                p.push(1);
                p.extend(h);
            }
        }
        if let Some(d) = self.action.draft() {
            p.push(1);
            d.append(p)?;
        } else if let CatalogMutation::Drop {
            name,
            incarnation,
            revision,
        } = &self.action
        {
            if *revision == 0 {
                return Err(CodecError::Bounds);
            }
            p.push(2);
            string(p, name)?;
            string(p, incarnation)?;
            p.extend(revision.to_be_bytes());
        } else {
            return Err(CodecError::Kind);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.append_stable(p)?;
        self.owner.append(p)?;
        if self.subject_attestation_sha256 == [0; 32] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.subject_attestation_sha256);
        p.push(self.action.number());
        if let Some(actor) = self.action.actor() {
            actor.append(p)?;
        }
        match &self.action {
            CatalogMutation::Ack {
                start, revision, ..
            }
            | CatalogMutation::Verify {
                start, revision, ..
            } => {
                if *start == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(start);
                revision.append(p, 4 * 1024 * 1024)?;
            }
            _ => {}
        }
        if let CatalogMutation::Verify {
            observed_projection,
            observed_fingerprint,
            ..
        } = &self.action
        {
            observed_projection.append(p)?;
            if *observed_fingerprint == [0; 32] {
                return Err(CodecError::Inconsistent);
            }
            p.extend(observed_fingerprint);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let query_operation_id = read_frame(r, 128)?;
        let tenant = read_string(r)?;
        let actor_principal = read_string(r)?;
        let expected_previous_sha256 = match r.u8()? {
            0 => None,
            1 => Some(hash(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let kind = r.u8()?;
        let action = match kind {
            1 => {
                let draft = CatalogDraft::read(r)?;
                let owner = crate::source::publication::DdlExecutionOwner::read(r)?;
                let subject_attestation_sha256 = hash(r)?;
                let action = match r.u8()? {
                    1 => CatalogMutation::Reserve(draft),
                    2 => CatalogMutation::Start {
                        draft,
                        actor: CatalogConfigActor::read(r)?,
                    },
                    3 => CatalogMutation::Ack {
                        draft,
                        actor: CatalogConfigActor::read(r)?,
                        start: hash(r)?,
                        revision: ImmutableObjectRef::read(r, 4 * 1024 * 1024)?,
                    },
                    4 => CatalogMutation::Verify {
                        draft,
                        actor: CatalogConfigActor::read(r)?,
                        start: hash(r)?,
                        revision: ImmutableObjectRef::read(r, 4 * 1024 * 1024)?,
                        observed_projection: CatalogProjection::read(r)?,
                        observed_fingerprint: hash(r)?,
                    },
                    5 => CatalogMutation::Save(draft),
                    _ => return Err(CodecError::Kind),
                };
                let v = Self {
                    query_operation_id,
                    owner,
                    tenant,
                    actor_principal,
                    expected_previous_sha256,
                    action,
                    subject_attestation_sha256,
                };
                v.append(&mut Vec::new())?;
                return Ok(v);
            }
            2 => CatalogMutation::Drop {
                name: read_string(r)?,
                incarnation: read_string(r)?,
                revision: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        let owner = crate::source::publication::DdlExecutionOwner::read(r)?;
        let subject_attestation_sha256 = hash(r)?;
        if r.u8()? != 6 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            query_operation_id,
            owner,
            tenant,
            actor_principal,
            expected_previous_sha256,
            action,
            subject_attestation_sha256,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn statement_sha256(&self, query: &[u8]) -> Result<Hash, CodecError> {
        if query != self.query_operation_id {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-DDL-V17\0".to_vec();
        self.append_stable(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        catalog_config_operation_id(&self.query_operation_id, self.action.number())
    }
}
fn catalog_config_operation_id(query: &[u8], action: u8) -> Result<Vec<u8>, CodecError> {
    opaque(query)?;
    if !(1..=6).contains(&action) {
        return Err(CodecError::Kind);
    }
    let mut p = b"PANGROVA-META-ORIGINAL-CATALOG-CONFIG-OP-V17\0".to_vec();
    framed(&mut p, query)?;
    p.push(action);
    Ok(Sha256::digest(p).to_vec())
}
pub struct CurrentCatalogProof<'a> {
    pub route: &'a crate::command::MetaScopeRoute,
    pub observed_at: crate::command::InstantValue,
    pub ddl_owner: Option<crate::source::publication::CurrentDdlOwner<'a>>,
    pub acl: Option<CurrentAcl<'a>>,
    pub subject: &'a SourceSubjectAttestation,
    pub issuer: Option<CurrentSubjectIssuer<'a>>,
    pub private_first: Option<(&'a crate::source::acl::PrivatePaimonCatalog, u64)>,
    pub current: Option<&'a CatalogDescriptor>,
    pub transfer: Option<&'a CatalogConfigTransfer>,
    pub candidate_revision_absent: bool,
    pub provider_policy: &'a crate::source::policy::CatalogConfigProviderPolicy,
    pub provider_acceptance_sha256: Hash,
    pub provider_actor: Option<&'a CatalogConfigActor>,
}
pub struct CatalogMutationPlan {
    pub changes: Vec<CatalogCell>,
    pub delete_transfer: bool,
    pub descriptor_sha256: Option<Hash>,
    pub revision: u64,
    pub entered_now: bool,
    pub phase: u8,
    pub transfer_sha256: Option<Hash>,
}
impl CatalogMutationIntent {
    pub fn require_subject(
        &self,
        current: &CurrentCatalogProof<'_>,
        route: &crate::command::MetaScopeRoute,
    ) -> Result<(), CodecError> {
        if current.subject.principal != self.actor_principal
            || current.subject.tenant != self.tenant
            || current.subject.query_operation_id != self.query_operation_id
            || current.subject.statement_sha256
                != self.statement_sha256(&self.query_operation_id)?
            || current.subject.commitment()? != self.subject_attestation_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let (name, _, _) = self.action.target();
        if let Some(draft) = self.action.draft() {
            current.provider_policy.require_draft(draft)?;
        } else if self.expected_previous_sha256.is_none() {
            return Err(CodecError::Inconsistent);
        }
        // Late ACK is custody-only under the exact original START actor and
        // current dedicated provider qualification, not a renewed DDL grant.
        self.owner.require_query(&self.query_operation_id)?;
        if !matches!(self.action, CatalogMutation::Ack { .. }) {
            current
                .ddl_owner
                .as_ref()
                .ok_or(CodecError::Inconsistent)?
                .require(&self.owner, route, current.observed_at)?;
            current
                .issuer
                .as_ref()
                .ok_or(CodecError::Inconsistent)?
                .require(route, current.subject)?;
            current
                .acl
                .as_ref()
                .ok_or(CodecError::Inconsistent)?
                .require_catalog(
                    &self.actor_principal,
                    &self.tenant,
                    name,
                    self.action.privilege(),
                )?;
        }
        if self.action.actor() != current.provider_actor {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn plan(
        &self,
        current: &CurrentCatalogProof<'_>,
        route: &crate::command::MetaScopeRoute,
        operation: &[u8],
        applied: crate::storage::PersistedLogId,
    ) -> Result<CatalogMutationPlan, CodecError> {
        use crate::source::input::FrameTransferPhase;
        self.require_subject(current, route)?;
        if operation != self.operation_id()? {
            return Err(CodecError::Inconsistent);
        }
        if let CatalogMutation::Drop {
            name,
            incarnation,
            revision,
        } = &self.action
        {
            // Detach only the exact serving binding. Immutable revisions, native
            // roots and the provider's original custody remain available to recovery.
            let old = current.current.ok_or(CodecError::Inconsistent)?;
            if current.transfer.is_some()
                || current.candidate_revision_absent
                || old.name != *name
                || old.incarnation != *incarnation
                || old.revision != *revision
                || old.state != CatalogState::Active
                || old.catalog_type != CatalogType::Connector
                || old.deployment_use != DeploymentUse::Serving
                || old.allowed_tenants.as_slice() != std::slice::from_ref(&self.tenant)
                || self.expected_previous_sha256 != Some(old.commitment()?)
            {
                return Err(CodecError::Inconsistent);
            }
            return Ok(CatalogMutationPlan {
                changes: Vec::new(),
                delete_transfer: false,
                descriptor_sha256: None,
                revision: *revision,
                entered_now: false,
                phase: 0,
                transfer_sha256: None,
            });
        }
        let draft = self.action.draft().ok_or(CodecError::Kind)?;
        if !matches!(self.action, CatalogMutation::Ack { .. }) {
            if draft.projection.deployment_use == DeploymentUse::PrivateRetainedMetadata {
                // Never convert a serving binding. A historical config receipt cannot be fabricated:
                // the exact original provider still has to reserve, write, reread its version and publish.
                let (grant, revision) = current.private_first.ok_or(CodecError::Inconsistent)?;
                let p = &draft.projection;
                if current.current.is_some() || !current.candidate_revision_absent || self.expected_previous_sha256.is_some()
                    || p.revision != 1 || p.state != CatalogState::Active || p.catalog_type != CatalogType::Connector
                    || p.provider != "paimon" || p.allowed_tenants.as_slice() != [self.tenant.as_str()]
                    || !matches!(p.native_format_owner, Some(crate::managed::format::ManagedNativeAuthority::InternalMetaManaged{..}))
                    || p.storage.as_ref().is_none_or(|s| s.oss != RoutePolicy::RequireStandardBinding)
                    || grant.tenant != self.tenant || grant.catalog != p.name || grant.incarnation != p.incarnation
                    || grant.operator != self.actor_principal || grant.draft != draft.commitment()?
                { return Err(CodecError::Inconsistent); }
                if !matches!(self.action, CatalogMutation::Ack{..}) {
                    let acl = current.acl.as_ref().ok_or(CodecError::Inconsistent)?;
                    if revision != grant.auth_revision || acl.direct_roles.principal != grant.operator || acl.direct_roles.roles != grant.roles {
                        return Err(CodecError::Inconsistent);
                    }
                }
            } else {
                draft.require_predecessor(current.current, self.expected_previous_sha256)?;
            }
        }
        let provider_policy_sha256 = current.provider_policy.commitment()?;
        let r = draft.projection.revision;
        let t = match &self.action {
            CatalogMutation::Reserve(_) => {
                if current.transfer.is_some() || !current.candidate_revision_absent {
                    return Err(CodecError::Inconsistent);
                }
                CatalogConfigTransfer {
                    query_operation_id: self.query_operation_id.clone(),
                    owner: self.owner.clone(),
                    subject_sha256: self.subject_attestation_sha256,
                    expected_previous_sha256: self.expected_previous_sha256,
                    draft: draft.clone(),
                    provider_policy_sha256,
                    provider_acceptance_sha256: current.provider_acceptance_sha256,
                    phase: FrameTransferPhase::Reserved,
                    start_actor: None,
                    verified_actor: None,
                    reserved_at: applied,
                    cuts: OriginalTransferCuts::reserved(),
                }
            }
            _ => {
                let t = current.transfer.ok_or(CodecError::Inconsistent)?;
                t.require_original(
                    self,
                    provider_policy_sha256,
                    current.provider_acceptance_sha256,
                )?;
                match &self.action {
                    CatalogMutation::Start { actor, .. } => CatalogConfigTransfer {
                        phase: t.phase.start(t.start_digest(actor)?)?,
                        start_actor: Some(actor.clone()),
                        cuts: t.cuts.started(applied)?,
                        ..t.clone()
                    },
                    CatalogMutation::Ack {
                        start,
                        revision,
                        actor,
                        ..
                    } => {
                        if t.start_actor.as_ref() != Some(actor) {
                            return Err(CodecError::Inconsistent);
                        }
                        draft.target.require_matches(revision, 4 * 1024 * 1024)?;
                        CatalogConfigTransfer {
                            phase: t.phase.ack(*start, revision.clone())?,
                            cuts: t.cuts.acknowledged(applied)?,
                            ..t.clone()
                        }
                    }
                    CatalogMutation::Verify {
                        start,
                        revision,
                        observed_projection,
                        observed_fingerprint,
                        actor,
                        ..
                    } => {
                        draft.target.require_matches(revision, 4 * 1024 * 1024)?;
                        if observed_projection != &draft.projection
                            || *observed_fingerprint != draft.configuration_fingerprint_sha256
                        {
                            return Err(CodecError::Inconsistent);
                        }
                        CatalogConfigTransfer {
                            phase: t.phase.verify(*start, revision)?,
                            verified_actor: Some(actor.clone()),
                            cuts: t.cuts.verified(applied)?,
                            ..t.clone()
                        }
                    }
                    CatalogMutation::Save(_) => {
                        let verified = t.cuts.verified_cut().ok_or(CodecError::Inconsistent)?;
                        if !current.candidate_revision_absent
                            || verified.index >= applied.index
                            || !verified.at_or_before(applied)
                        {
                            return Err(CodecError::Inconsistent);
                        }
                        let d = t.descriptor()?;
                        let commitment = d.commitment()?;
                        return Ok(CatalogMutationPlan {
                            changes: vec![
                                CatalogCell::Current(d.clone()),
                                CatalogCell::Revision(d),
                            ],
                            delete_transfer: true,
                            descriptor_sha256: Some(commitment),
                            revision: r,
                            entered_now: false,
                            phase: 5,
                            transfer_sha256: None,
                        });
                    }
                    _ => return Err(CodecError::Kind),
                }
            }
        };
        let transfer_sha256 = t.commitment()?;
        Ok(CatalogMutationPlan {
            phase: t.phase.number(),
            changes: vec![CatalogCell::ConfigTransfer(t)],
            delete_transfer: false,
            descriptor_sha256: None,
            revision: r,
            entered_now: matches!(self.action, CatalogMutation::Start { .. }),
            transfer_sha256: Some(transfer_sha256),
        })
    }
}

#[cfg(test)]
mod interop_current_catalog {
    use super::*;
    use crate::object::ObjectProvider;
    #[test]
    fn exact_current_catalog_java_fixture() {
        let d = CatalogDescriptor {
            native_format_owner: None,
            name: "lake-地".into(),
            catalog_type: CatalogType::Connector,
            provider: "lance".into(),
            state: CatalogState::Active,
            deployment_use: DeploymentUse::Serving,
            incarnation: "catalog-inc".into(),
            revision: 7,
            allowed_tenants: vec!["tenant-a".into(), "租户".into()],
            storage: Some(CatalogStorageContract {
                provider: "lance".into(),
                revision: 2,
                s3: RoutePolicy::RequireStandardBinding,
                oss: RoutePolicy::RequireStandardBinding,
                other: RoutePolicy::ValidateOnly,
            }),
            content: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [0x22; 32],
                object_key: "private/config/descriptor".into(),
                version_id: "immutable-version".into(),
                size_bytes: 42,
                content_sha256: [0x33; 32],
            },
            configuration_fingerprint_sha256: [0x44; 32],
            verified_descriptor_receipt: [0x55; 32],
        };
        let cell = CatalogCell::Current(d.clone());
        let raw = cell.encode(19).unwrap();
        let key = cell.key(1).unwrap();
        assert_eq!(CatalogCell::decode(&raw).unwrap(), (19, cell));
        println!(
            "CELL={}\nCOMMITMENT={}\nKEY={}",
            raw.iter().map(|b| format!("{b:02x}")).collect::<String>(),
            crate::source::publication::hex(&d.commitment().unwrap()),
            key[9..]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        let event = crate::watch::WatchEvent::catalog(
            crate::watch::WatchPosition {
                sequence: 1,
                log: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 19,
                },
            },
            d.name.clone(),
            d.incarnation.clone(),
            d.revision,
            d.commitment().unwrap(),
        )
        .unwrap();
        let event_raw = event.encode().unwrap();
        assert_eq!(crate::watch::WatchEvent::decode(&event_raw).unwrap(), event);
        println!(
            "MATCHED_EVENT={}",
            event_raw
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        let mut changed = d;
        changed.storage.as_mut().unwrap().revision = i32::MAX as u32 + 1;
        assert!(changed.commitment().is_err());
    }
    fn managed_catalog() -> CatalogDescriptor {
        CatalogDescriptor {
            native_format_owner: Some(
                crate::managed::format::ManagedNativeAuthority::InternalMetaManaged {
                    namespace_id: b"native-ns".to_vec(),
                },
            ),
            name: "lake".into(),
            catalog_type: CatalogType::Connector,
            provider: "iceberg".into(),
            state: CatalogState::Active,
            deployment_use: DeploymentUse::Serving,
            incarnation: "iceberg-inc".into(),
            revision: 1,
            allowed_tenants: vec!["tenant-a".into()],
            storage: Some(CatalogStorageContract {
                provider: "iceberg".into(),
                revision: 1,
                s3: RoutePolicy::RequireStandardBinding,
                oss: RoutePolicy::RequireStandardBinding,
                other: RoutePolicy::ValidateOnly,
            }),
            content: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [0x22; 32],
                object_key: "private/config/descriptor".into(),
                version_id: "immutable-version".into(),
                size_bytes: 42,
                content_sha256: [0x33; 32],
            },
            configuration_fingerprint_sha256: [0x44; 32],
            verified_descriptor_receipt: [0x55; 32],
        }
    }

    #[test]
    fn same_incarnation_preserves_native_authority_and_namespace() {
        use crate::managed::format::ManagedNativeAuthority::{
            ExternalProvider, InternalMetaManaged,
        };
        let original = managed_catalog();
        let replacement = InternalMetaManaged {
            namespace_id: b"different-ns".to_vec(),
        };
        for provider in ["iceberg", "paimon"] {
            let mut prior = original.clone();
            prior.provider = provider.into();
            prior.storage.as_mut().unwrap().provider = provider.into();
            let internal = prior.native_format_owner.clone().unwrap();
            for owner in [internal.clone(), ExternalProvider] {
                prior.native_format_owner = Some(owner.clone());
                let expected = Some(prior.commitment().unwrap());
                let mut draft = CatalogDraft {
                    projection: prior.projection(),
                    target: crate::object::ImmutableObjectTarget {
                        provider: prior.content.provider,
                        scope_sha256: prior.content.scope_sha256,
                        object_key: "private/config/next".into(),
                        size_bytes: 51,
                        content_sha256: [0x66; 32],
                    },
                    configuration_fingerprint_sha256: [0x77; 32],
                };
                draft.projection.revision += 1;
                for next in [internal.clone(), ExternalProvider, replacement.clone()] {
                    draft.projection.native_format_owner = Some(next.clone());
                    draft.commitment().unwrap();
                    assert_eq!(
                        draft.require_predecessor(Some(&prior), expected).is_ok(),
                        owner == next,
                        "{provider}: {owner:?} -> {next:?}",
                    );
                }
            }
        }
    }

    #[test]
    fn exact_managed_iceberg_catalog_java_fixture() {
        let d = managed_catalog();
        let cell = CatalogCell::Current(d.clone());
        let raw = cell.encode(19).unwrap();
        let key = cell.key(1).unwrap();
        assert_eq!(CatalogCell::decode(&raw).unwrap(), (19, cell));
        assert_eq!(
            u64::from_be_bytes(raw[4..12].try_into().unwrap()),
            crate::managed::format::MANAGED_SOURCE_FEATURES
        );
        println!(
            "MANAGED_CELL={}\nMANAGED_COMMITMENT={}\nMANAGED_KEY={}",
            raw.iter().map(|b| format!("{b:02x}")).collect::<String>(),
            crate::source::publication::hex(&d.commitment().unwrap()),
            key[9..]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        let mut external = d;
        external.native_format_owner =
            Some(crate::managed::format::ManagedNativeAuthority::ExternalProvider);
        let external_cell = CatalogCell::Current(external.clone()).encode(19).unwrap();
        assert_eq!(CatalogCell::decode(&external_cell).unwrap().0, 19);
        println!(
            "EXTERNAL_CELL={}\nEXTERNAL_COMMITMENT={}",
            external_cell
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            crate::source::publication::hex(&external.commitment().unwrap())
        );
    }
}
