//! Original root-admin source bootstrap action, with one shared source
//! operation identity. Canonical signed page payload is explicitly bounded;
//! no generic raw record command or public ordinary source authority.
use crate::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::retention::ArchiveAdmissionEvidence,
    root::directory::{ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::bootstrap::import::{
        SourceBootstrapAction, MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES, MAX_SOURCE_BOOTSTRAP_PAGE_BYTES,
        MAX_SOURCE_BOOTSTRAP_ROOT_HEADER_BYTES,
    },
    storage::{CodecError, Cursor},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
/// Exact maximum canonical SourceBootstrapIntent wire body: the bounded
/// original action plus the bounded root header enforced by `canonical_bytes`.
pub const MAX_SOURCE_BOOTSTRAP_INTENT_BYTES: usize =
    MAX_SOURCE_BOOTSTRAP_ROOT_HEADER_BYTES / 2 + MAX_SOURCE_BOOTSTRAP_PAGE_BYTES + 5;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceBootstrapIntent {
    pub administrator_certificate: [u8; 32],
    pub administrator_revision: u64,
    pub absolute_deadline: InstantValue,
    pub target_route: MetaScopeRoute,
    pub action: SourceBootstrapAction,
}
impl SourceBootstrapIntent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.action.operation_id()
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.target_route.validate()?;
        self.absolute_deadline.validate()?;
        if self.target_route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.administrator_certificate == [0; 32]
            || self.administrator_revision == 0
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-META-SOURCE-BOOTSTRAP-ROOT-INTENT-V17\0".to_vec();
        p.extend(self.administrator_certificate);
        p.extend(self.administrator_revision.to_be_bytes());
        self.absolute_deadline.append(&mut p);
        self.target_route.append(&mut p)?;
        let action = self.action.encode()?;
        p.extend(
            u32::try_from(action.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        if p.len() > MAX_SOURCE_BOOTSTRAP_ROOT_HEADER_BYTES / 2 {
            return Err(CodecError::Bounds);
        }
        p.extend(action);
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(
            raw.strip_prefix(b"PANGROVA-META-SOURCE-BOOTSTRAP-ROOT-INTENT-V17\0")
                .ok_or(CodecError::NonCanonical)?,
        );
        let administrator_certificate =
            c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let administrator_revision = c.u64()?;
        let absolute_deadline = InstantValue::read(&mut c)?;
        let target_route = MetaScopeRoute::read(&mut c)?;
        let n = c.u32()? as usize;
        if n > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES + 5 {
            return Err(CodecError::Bounds);
        }
        let action = SourceBootstrapAction::decode(c.take(n)?)?;
        c.finish()?;
        let v = Self {
            administrator_certificate,
            administrator_revision,
            absolute_deadline,
            target_route,
            action,
        };
        if v.canonical_bytes()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceBootstrapCommand {
    pub root_route: MetaScopeRoute,
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl SourceBootstrapCommand {
    pub const REQUIRED_FEATURES: u64 = crate::managed::format::MANAGED_SOURCE_FEATURES
        | crate::root::directory::FEATURE_ROOT_DIRECTORY
        | crate::receipt::archive::retention::FEATURE_ARCHIVE;
    pub fn from_intent(
        intent: &SourceBootstrapIntent,
        root_route: MetaScopeRoute,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let v = Self {
            root_route,
            canonical_intent: intent.canonical_bytes()?,
            intent_sha256: intent.digest()?,
            observed_at,
            activation_version,
            archive_evidence,
        };
        v.intent()?;
        Ok(v)
    }
    pub fn intent(&self) -> Result<SourceBootstrapIntent, CodecError> {
        self.root_route.validate()?;
        self.observed_at.validate()?;
        let v = SourceBootstrapIntent::decode(&self.canonical_intent)?;
        if self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.root_route.group_id != v.target_route.group_id
            || self.root_route.cluster_incarnation != v.target_route.cluster_incarnation
            || self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.observed_at >= v.absolute_deadline
            || v.digest()? != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let max = max.min(MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES);
        let mut p = Vec::new();
        self.root_route.append(&mut p)?;
        p.extend(
            u32::try_from(self.canonical_intent.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        if p.len().checked_add(44).ok_or(CodecError::Bounds)?
            > MAX_SOURCE_BOOTSTRAP_ROOT_HEADER_BYTES / 2
        {
            return Err(CodecError::Bounds);
        }
        p.extend(&self.canonical_intent);
        p.extend(self.intent_sha256);
        self.observed_at.append(&mut p);
        ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(), &mut p, max)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        raw: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        let max = max.min(MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES);
        if raw.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(raw);
        let root_route = MetaScopeRoute::read(&mut c)?;
        let n = c.u32()? as usize;
        if n > max {
            return Err(CodecError::Bounds);
        }
        let canonical_intent = c.take(n)?.to_vec();
        let intent_sha256 = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let observed_at = InstantValue::read(&mut c)?;
        let archive_evidence = ArchiveAdmissionEvidence::read_optional(&mut c, max)?;
        c.finish()?;
        let v = Self {
            root_route,
            canonical_intent,
            intent_sha256,
            observed_at,
            activation_version,
            archive_evidence,
        };
        if v.encode_payload(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
