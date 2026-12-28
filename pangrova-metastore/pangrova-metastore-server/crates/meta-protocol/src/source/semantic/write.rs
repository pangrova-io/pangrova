// SPDX-License-Identifier: Apache-2.0
//! Exact authenticated statement and operation identities. The issuer attests one RESERVE
//! projection across CREATE phases; an immutable object version is learned only from ACK.
use super::*;
use crate::{
    object::ImmutableObjectTarget,
    root::directory::RootActorRole,
    source::{
        input::FrameProviderPolicy,
        publication::{hex, DdlExecutionOwner},
    },
};
use sha2::{Digest, Sha256};

/// A separate opt-in to the protected definition namespace. None of the four frame
/// purposes alone confers permission to create a definition.
pub const DEFINITION_PURPOSE: u8 = 16;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticDraft {
    pub target: ImmutableObjectTarget,
    pub if_not_exists: bool,
    pub sources: Vec<TableIdentity>,
    pub provider_certificate_sha256: Hash,
    pub provider_enrollment_revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticRequest {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub principal: String,
    pub authorization_revision: u64,
    pub id: SemanticViewId,
    pub version: u64,
}

impl SemanticRequest {
    pub fn subject(&self) -> SqlOwner {
        SqlOwner {
            tenant: self.id.tenant.clone(),
            principal: self.principal.clone(),
        }
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        self.subject().append(p)?;
        positive(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        identifier(&self.id.tenant)?;
        for name in [&self.id.catalog, &self.id.schema, &self.id.view] {
            identifier(name)?;
            framed(p, name.as_bytes())?;
        }
        positive(self.version)?;
        p.extend(self.version.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let subject = SqlOwner::read(r)?;
        Ok(Self {
            owner,
            acceptance_sha256,
            principal: subject.principal,
            authorization_revision: r.u64()?,
            id: SemanticViewId {
                tenant: subject.tenant,
                catalog: string(r, MAX_IDENTIFIER)?,
                schema: string(r, MAX_IDENTIFIER)?,
                view: string(r, MAX_IDENTIFIER)?,
            },
            version: r.u64()?,
        })
    }
}

fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}

impl SemanticDraft {
    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        request: &SemanticRequest,
    ) -> Result<(), CodecError> {
        require_hash(&self.target.scope_sha256)?;
        require_hash(&self.target.content_sha256)?;
        self.target.append(p, MAX_DEFINITION_BYTES)?;
        p.push(u8::from(self.if_not_exists));
        append_sources(p, &request.id, &self.sources)?;
        require_hash(&self.provider_certificate_sha256)?;
        if self.provider_certificate_sha256 == request.owner.coordinator_certificate_sha256 {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.provider_certificate_sha256);
        positive(self.provider_enrollment_revision)?;
        p.extend(self.provider_enrollment_revision.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            target: ImmutableObjectTarget::read(r, MAX_DEFINITION_BYTES)?,
            if_not_exists: flag(r)?,
            sources: read_sources(r)?,
            provider_certificate_sha256: hash(r)?,
            provider_enrollment_revision: r.u64()?,
        })
    }
    pub fn require_policy(
        &self,
        request: &SemanticRequest,
        policy: &FrameProviderPolicy,
    ) -> Result<(), CodecError> {
        policy.append(&mut Vec::new())?;
        let path = format!(
            "{}/semantic/definitions/{}/{}/{}.json",
            policy.key_prefix,
            hex(&Sha256::digest(request.id.tenant.as_bytes()).into()),
            hex(&Sha256::digest(request.owner.execution_id.as_bytes()).into()),
            hex(&self.target.content_sha256)
        );
        if policy.purpose_mask & DEFINITION_PURPOSE == 0
            || policy.provider != self.target.provider
            || policy.scope_sha256 != self.target.scope_sha256
            || self.target.object_key != path
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticProof {
    pub start_sha256: Hash,
    pub revision: ImmutableObjectRef,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticAction {
    Reserve,
    Start,
    Ack(SemanticProof),
    Verify(SemanticProof),
    Commit(SemanticProof),
}

impl SemanticAction {
    pub fn number(&self) -> u8 {
        match self {
            Self::Reserve => 1,
            Self::Start => 2,
            Self::Ack(_) => 3,
            Self::Verify(_) => 4,
            Self::Commit(_) => 5,
        }
    }
    pub fn proof(&self) -> Option<&SemanticProof> {
        match self {
            Self::Ack(p) | Self::Verify(p) | Self::Commit(p) => Some(p),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticMutation {
    Create {
        draft: Box<SemanticDraft>,
        action: SemanticAction,
    },
    Publish {
        definition_sha256: Hash,
        expected_epoch: Option<u64>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticIntent {
    pub request: SemanticRequest,
    pub mutation: SemanticMutation,
}

impl SemanticIntent {
    pub fn custody_only(&self) -> bool {
        matches!(
            &self.mutation,
            SemanticMutation::Create {
                action: SemanticAction::Ack(_),
                ..
            }
        )
    }
    pub fn number(&self) -> u8 {
        match &self.mutation {
            SemanticMutation::Create { action, .. } => action.number(),
            SemanticMutation::Publish { .. } => 6,
        }
    }
    pub fn definition_sha256(&self) -> Hash {
        match &self.mutation {
            SemanticMutation::Create { draft, .. } => draft.target.content_sha256,
            SemanticMutation::Publish {
                definition_sha256, ..
            } => *definition_sha256,
        }
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-SEMANTIC-OP-V17\0".to_vec();
        let query = self.request.owner.execution_id.as_bytes();
        crate::command::opaque(query)?;
        framed(&mut p, query)?;
        p.push(self.number());
        Ok(Sha256::digest(&p).to_vec())
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        if let SemanticMutation::Create {
            draft,
            action: SemanticAction::Start | SemanticAction::Ack(_) | SemanticAction::Verify(_),
        } = &self.mutation
        {
            return (
                RootActorRole::SemanticDefinitionProvider,
                draft.provider_certificate_sha256,
                Some(draft.provider_enrollment_revision),
            );
        }
        let owner = &self.request.owner;
        (
            RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            Some(owner.coordinator_enrollment_revision),
        )
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-SEMANTIC-DDL-V17\0".to_vec();
        match &self.mutation {
            SemanticMutation::Create { draft, .. } => {
                p.push(1);
                self.request.append(&mut p)?;
                draft.append(&mut p, &self.request)?;
            }
            SemanticMutation::Publish { .. } => self.append(&mut p)?,
        }
        Ok(Sha256::digest(&p).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.number());
        self.request.append(p)?;
        match &self.mutation {
            SemanticMutation::Create { draft, action } => {
                draft.append(p, &self.request)?;
                if let Some(proof) = action.proof() {
                    require_hash(&proof.start_sha256)?;
                    p.extend(proof.start_sha256);
                    draft
                        .target
                        .require_matches(&proof.revision, MAX_DEFINITION_BYTES)?;
                    proof.revision.append(p, MAX_DEFINITION_BYTES)?;
                }
            }
            SemanticMutation::Publish {
                definition_sha256,
                expected_epoch,
            } => {
                require_hash(definition_sha256)?;
                p.extend(definition_sha256);
                p.push(u8::from(expected_epoch.is_some()));
                if let Some(epoch) = expected_epoch {
                    positive(*epoch)?;
                    positive(epoch.checked_add(1).ok_or(CodecError::Bounds)?)?;
                    p.extend(epoch.to_be_bytes());
                }
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let request = SemanticRequest::read(r)?;
        let mutation = match tag {
            1..=5 => {
                let draft = Box::new(SemanticDraft::read(r)?);
                let proof = |r: &mut Cursor<'_>| -> Result<SemanticProof, CodecError> {
                    Ok(SemanticProof {
                        start_sha256: hash(r)?,
                        revision: ImmutableObjectRef::read(r, MAX_DEFINITION_BYTES)?,
                    })
                };
                let action = match tag {
                    1 => SemanticAction::Reserve,
                    2 => SemanticAction::Start,
                    3 => SemanticAction::Ack(proof(r)?),
                    4 => SemanticAction::Verify(proof(r)?),
                    5 => SemanticAction::Commit(proof(r)?),
                    _ => return Err(CodecError::Kind),
                };
                SemanticMutation::Create { draft, action }
            }
            6 => SemanticMutation::Publish {
                definition_sha256: hash(r)?,
                expected_epoch: flag(r)?.then(|| r.u64()).transpose()?,
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(Self { request, mutation })
    }
    pub fn matches_outcome(&self, o: &SemanticOutcome) -> bool {
        if o.append(&mut Vec::new()).is_err()
            || o.action != self.number()
            || o.version != self.request.version
            || o.definition_sha256 != self.definition_sha256()
        {
            return false;
        }
        match &self.mutation {
            SemanticMutation::Create { draft, action } => {
                (!o.existing || draft.if_not_exists)
                    && action
                        .proof()
                        .is_none_or(|p| Some(p.start_sha256) == o.start_sha256)
            }
            SemanticMutation::Publish { expected_epoch, .. } => {
                o.publication_epoch == expected_epoch.unwrap_or(0).checked_add(1)
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticOutcome {
    pub action: u8,
    pub version: u64,
    pub definition_sha256: Hash,
    pub start_sha256: Option<Hash>,
    pub publication_epoch: Option<u64>,
    pub existing: bool,
    pub committed_at: Option<InstantValue>,
}

impl SemanticOutcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=6).contains(&self.action)
            || (self.existing && !matches!(self.action, 1 | 5))
            || (self.action == 6) != self.publication_epoch.is_some()
            || (2..=5).contains(&self.action) != self.start_sha256.is_some()
            || (self.action >= 5 || self.existing) != self.committed_at.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        positive(self.version)?;
        require_hash(&self.definition_sha256)?;
        p.push(self.action);
        p.extend(self.version.to_be_bytes());
        p.extend(self.definition_sha256);
        p.push(u8::from(self.existing));
        if let Some(start) = &self.start_sha256 {
            require_hash(start)?;
            p.extend(start);
        }
        if let Some(epoch) = self.publication_epoch {
            positive(epoch)?;
            p.extend(epoch.to_be_bytes());
        }
        if let Some(at) = self.committed_at {
            at.validate_micros()?;
            at.append(p);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        let version = r.u64()?;
        let definition_sha256 = hash(r)?;
        let existing = flag(r)?;
        Ok(Self {
            action,
            version,
            definition_sha256,
            existing,
            start_sha256: (2..=5).contains(&action).then(|| hash(r)).transpose()?,
            publication_epoch: (action == 6).then(|| r.u64()).transpose()?,
            committed_at: (action >= 5 || existing)
                .then(|| InstantValue::read(r))
                .transpose()?,
        })
    }
}
