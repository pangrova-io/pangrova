// SPDX-License-Identifier: Apache-2.0
//! Manual quality events. The statement issuer authenticates both the frozen input
//! vector and the exact bytes. Diagnostics and observations stay in that object.
use super::{field, framed, identifier, positive, string, QualityTarget};
use crate::{
    command::{opaque, InstantValue},
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    root::directory::RootActorRole,
    source::{
        input::FrameProviderPolicy,
        publication::{hex, DdlExecutionOwner},
        session::{hash, require_hash},
    },
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};
mod event;
mod gate;
pub use crate::object::transfer::{
    OriginalAction as QualityResultAction, OriginalProof as QualityResultProof,
};
pub use event::*;
pub use gate::*;

#[derive(Clone, Debug)]
pub struct QualityResultQuery {
    pub scope: super::QualityScope,
    pub execution_id: String,
    pub rule_id: u64,
    /// The shared write object can contain measurements owned by other users.
    pub write_measurement: bool,
}

impl QualityResultQuery {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.scope.validate()?;
        opaque(self.execution_id.as_bytes())?;
        positive(self.rule_id)
    }
}

pub struct QualityResultRead {
    pub valid_through: InstantValue,
    pub state: QualityResultState,
}

pub enum QualityResultState {
    Absent,
    Pending(u64),
    WriteMeasurement {
        rule_revision: u64,
        committed_revision: u64,
        committed_at: InstantValue,
        total_rows: u64,
        failed_rows: u64,
    },
    Committed {
        receipt: Box<crate::source::publication::SourceAuthorityReceipt>,
        canonical_object_ref: Vec<u8>,
        acceptance_sha256: [u8; 32],
        source_sha256: [u8; 32],
        rule_revision: u64,
        rule_ids: Vec<u64>,
    },
    Unavailable,
}

pub const MAX_RUN_RULES: usize = super::MAX_RULE_PAGE as usize;
pub const RESULT_PURPOSE: u16 = 64;
pub const MAX_QUALITY_RESULT_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityResultRequest {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub principal: String,
    pub authorization_revision: u64,
    pub target: QualityTarget,
    pub rule_revision: u64,
    pub rule_ids: Vec<u64>,
    pub write_gate: Option<WriteQualityEvidence>,
    pub scheduled_issuer: Option<(Hash, u64)>,
}

impl QualityResultRequest {
    pub fn result_issuer(&self) -> Option<(Hash, u64)> {
        self.scheduled_issuer.or_else(|| {
            self.write_gate
                .as_ref()
                .map(|g| (g.issuer_certificate_sha256, g.issuer_enrollment_revision))
        })
    }

    fn append_selection(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        positive(self.rule_revision)?;
        if self.rule_ids.is_empty() || self.rule_ids.len() > MAX_RUN_RULES {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.rule_revision.to_be_bytes());
        p.extend((self.rule_ids.len() as u16).to_be_bytes());
        let mut previous = 0;
        for &id in &self.rule_ids {
            if id <= previous || id > self.rule_revision {
                return Err(CodecError::Inconsistent);
            }
            p.extend(id.to_be_bytes());
            previous = id;
        }
        Ok(())
    }

    /// The complete set of immutable CREATE revisions shares one event and transfer.
    pub fn event_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-QUALITY-RESULT-EVENT-V17\0".to_vec();
        identifier(&self.target.tenant)?;
        framed(&mut bytes, self.target.tenant.as_bytes())?;
        opaque(self.owner.execution_id.as_bytes())?;
        framed(&mut bytes, self.owner.execution_id.as_bytes())?;
        self.append_selection(&mut bytes)?;
        bytes.push(1);
        Ok(Sha256::digest(bytes).into())
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        field(&self.principal, 512)?;
        framed(p, self.principal.as_bytes())?;
        positive(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.target.append(p)?;
        self.append_selection(p)?;
        if let Some(gate) = &self.write_gate {
            p.push(2);
            gate.append(p, self)?;
        } else if let Some((cert, revision)) = self.scheduled_issuer {
            if self.rule_ids.len() != 1 || cert == self.owner.coordinator_certificate_sha256 {
                return Err(CodecError::Inconsistent);
            }
            require_hash(&cert)?;
            positive(revision)?;
            p.push(1);
            p.extend(cert);
            p.extend(revision.to_be_bytes());
        } else {
            p.push(0);
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut result = Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            principal: string(r, 1536)?,
            authorization_revision: r.u64()?,
            target: QualityTarget::read(r)?,
            rule_revision: r.u64()?,
            rule_ids: {
                let count = r.u16()? as usize;
                if !(1..=MAX_RUN_RULES).contains(&count) {
                    return Err(CodecError::Inconsistent);
                }
                (0..count).map(|_| r.u64()).collect::<Result<_, _>>()?
            },
            scheduled_issuer: None,
            write_gate: None,
        };
        match r.u8()? {
            0 => (),
            1 => result.scheduled_issuer = Some((hash(r)?, r.u64()?)),
            2 => result.write_gate = Some(WriteQualityEvidence::read(r, result.rule_ids.len())?),
            _ => return Err(CodecError::NonCanonical),
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityResultDraft {
    pub target: ImmutableObjectTarget,
    pub source_sha256: Hash,
    pub provider_certificate_sha256: Hash,
    pub provider_enrollment_revision: u64,
}

impl QualityResultDraft {
    fn append(&self, p: &mut Vec<u8>, request: &QualityResultRequest) -> Result<(), CodecError> {
        require_hash(&self.target.scope_sha256)?;
        require_hash(&self.target.content_sha256)?;
        self.target.append(p, MAX_QUALITY_RESULT_BYTES)?;
        require_hash(&self.source_sha256)?;
        p.extend(self.source_sha256);
        require_hash(&self.provider_certificate_sha256)?;
        if self.provider_certificate_sha256 == request.owner.coordinator_certificate_sha256
            || request
                .result_issuer()
                .is_some_and(|(cert, _)| cert == self.provider_certificate_sha256)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.provider_certificate_sha256);
        positive(self.provider_enrollment_revision)?;
        p.extend(self.provider_enrollment_revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            target: ImmutableObjectTarget::read(r, MAX_QUALITY_RESULT_BYTES)?,
            source_sha256: hash(r)?,
            provider_certificate_sha256: hash(r)?,
            provider_enrollment_revision: r.u64()?,
        })
    }
    pub fn require_policy(
        &self,
        request: &QualityResultRequest,
        policy: &FrameProviderPolicy,
    ) -> Result<(), CodecError> {
        policy.append(&mut Vec::new())?;
        let key = format!(
            "{}/governance/quality/{}/{}.bin",
            policy.key_prefix,
            hex(&request.event_sha256()?),
            hex(&self.target.content_sha256)
        );
        if policy.purpose_mask & RESULT_PURPOSE == 0
            || policy.provider != self.target.provider
            || policy.scope_sha256 != self.target.scope_sha256
            || self.target.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityResultIntent {
    pub request: QualityResultRequest,
    pub draft: QualityResultDraft,
    pub action: QualityResultAction,
}

impl QualityResultIntent {
    pub fn number(&self) -> u8 {
        self.action.number()
    }
    pub fn custody_only(&self) -> bool {
        matches!(self.action, QualityResultAction::Ack(_))
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-QUALITY-RESULT-OP-V17\0".to_vec();
        bytes.extend(self.request.event_sha256()?);
        bytes.push(self.number());
        Ok(Sha256::digest(bytes).to_vec())
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-QUALITY-RESULT-V17\0".to_vec();
        bytes.push(QualityResultAction::Reserve.number());
        self.request.append(&mut bytes)?;
        self.draft.append(&mut bytes, &self.request)?;
        Ok(Sha256::digest(bytes).into())
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        if let (QualityResultAction::Reserve, Some((cert, revision))) =
            (&self.action, self.request.result_issuer())
        {
            return (RootActorRole::AuthenticationIssuer, cert, Some(revision));
        }
        match self.action {
            QualityResultAction::Reserve | QualityResultAction::Commit(_) => (
                RootActorRole::Coordinator,
                self.request.owner.coordinator_certificate_sha256,
                Some(self.request.owner.coordinator_enrollment_revision),
            ),
            _ => (
                RootActorRole::QualityResultProvider,
                self.draft.provider_certificate_sha256,
                Some(self.draft.provider_enrollment_revision),
            ),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.number());
        self.request.append(p)?;
        self.draft.append(p, &self.request)?;
        if let Some(proof) = self.action.proof() {
            require_hash(&proof.start_sha256)?;
            p.extend(proof.start_sha256);
            self.draft
                .target
                .require_matches(&proof.revision, MAX_QUALITY_RESULT_BYTES)?;
            proof.revision.append(p, MAX_QUALITY_RESULT_BYTES)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let request = QualityResultRequest::read(r)?;
        let draft = QualityResultDraft::read(r)?;
        let proof = |r: &mut Cursor<'_>| -> Result<QualityResultProof, CodecError> {
            Ok(QualityResultProof {
                start_sha256: hash(r)?,
                revision: ImmutableObjectRef::read(r, MAX_QUALITY_RESULT_BYTES)?,
            })
        };
        let action = match tag {
            1 => QualityResultAction::Reserve,
            2 => QualityResultAction::Start,
            3 => QualityResultAction::Ack(proof(r)?),
            4 => QualityResultAction::Verify(proof(r)?),
            5 => QualityResultAction::Commit(proof(r)?),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            request,
            draft,
            action,
        })
    }
    pub fn matches_outcome(&self, outcome: &QualityResultOutcome) -> bool {
        outcome.append(&mut Vec::new()).is_ok()
            && self.number() == outcome.action
            && self.request.event_sha256().ok() == Some(outcome.event_sha256)
            && self.draft.target.content_sha256 == outcome.content_sha256
            && self
                .action
                .proof()
                .is_none_or(|proof| Some(proof.start_sha256) == outcome.start_sha256)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityResultOutcome {
    pub action: u8,
    pub event_sha256: Hash,
    pub content_sha256: Hash,
    pub start_sha256: Option<Hash>,
    pub committed_at: Option<InstantValue>,
}

impl QualityResultOutcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=5).contains(&self.action)
            || (self.action >= 2) != self.start_sha256.is_some()
            || (self.action == 5) != self.committed_at.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(self.action);
        for digest in [
            Some(self.event_sha256),
            Some(self.content_sha256),
            self.start_sha256,
        ]
        .into_iter()
        .flatten()
        {
            require_hash(&digest)?;
            p.extend(digest);
        }
        if let Some(at) = self.committed_at {
            at.validate_micros()?;
            at.append(p);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        Ok(Self {
            action,
            event_sha256: hash(r)?,
            content_sha256: hash(r)?,
            start_sha256: (action >= 2).then(|| hash(r)).transpose()?,
            committed_at: (action == 5).then(|| InstantValue::read(r)).transpose()?,
        })
    }
}

#[cfg(test)]
mod tests;
