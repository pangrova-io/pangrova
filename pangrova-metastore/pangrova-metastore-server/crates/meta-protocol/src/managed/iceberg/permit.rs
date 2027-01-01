// SPDX-License-Identifier: Apache-2.0
//! One-use evidence for a single table head. Reconstruct the quality target
//! from the actual catalog mutation so the wire cannot carry a second target.
use super::{catalog::revision, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent};
use crate::{
    index::Hash,
    source::{
        publication::DdlExecutionOwner,
        quality::{QualityScope, QualityTarget, WriteQualityProof, WriteQualityQuery},
    },
    storage::{CodecError, Cursor},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergWritePermit {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub authorization_revision: u64,
    pub commit_fingerprint: Hash,
    pub rule_revision: u64,
    pub stream: Option<crate::source::stream::commit::Commit>,
    pub generated: Option<Box<GeneratedAppend>>,
    pub proof: Option<WriteQualityProof>,
    pub native_preparation_sha256: Option<Hash>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedAppend {
    pub parent: Hash,
    pub policy: Hash,
    pub head: super::GeneratedColumns,
}

impl GeneratedAppend {
    pub fn matches(
        &self,
        parent: &super::ManagedIcebergTable,
        policy: Hash,
        next: &str,
        version: u8,
    ) -> Result<bool, CodecError> {
        let Some(original) = parent.generated.as_ref() else {
            return Ok(false);
        };
        let Some((id, sequence)) = self.head.snapshot else {
            return Ok(false);
        };
        let commitment = super::IcebergSnapshot::generated_write(parent, policy)?;
        Ok(self.policy == policy
            && self.parent == commitment.head_sha256
            && id != commitment.snapshot_id
            && sequence == original.snapshot.map_or(0, |(_, seq)| seq) + 1
            && self.head.declaration == original.declaration
            && self.head.models == original.models
            && self.head.metadata.scope_sha256 == original.metadata.scope_sha256
            && self.head.metadata.object_key != original.metadata.object_key
            && self
                .head
                .require_location(&parent.location, next, version)
                .is_ok())
    }
}

impl IcebergWritePermit {
    pub fn selection(
        &self,
        intent: &ManagedIcebergCatalogIntent,
    ) -> Result<WriteQualityQuery, CodecError> {
        let ManagedIcebergCatalogAction::CommitTable {
            namespace,
            table,
            table_uuid,
            expected_head_revision,
            ..
        } = &intent.action
        else {
            return Err(CodecError::Kind);
        };
        if self.owner.coordinator_certificate_sha256 != intent.coordinator_certificate_sha256 {
            return Err(CodecError::Inconsistent);
        }
        Ok(WriteQualityQuery {
            scope: QualityScope {
                target: QualityTarget {
                    tenant: intent.tenant.clone(),
                    catalog: intent.catalog.clone(),
                    catalog_incarnation: intent.catalog_incarnation.clone(),
                    schema: namespace.clone(),
                    table: table.clone(),
                    table_uuid: *table_uuid,
                },
                principal: intent.principal.clone(),
                authorization_revision: self.authorization_revision,
                catalog_revision: intent.catalog_revision,
            },
            owner: self.owner.clone(),
            acceptance_sha256: self.acceptance_sha256,
            commit_fingerprint: self.commit_fingerprint,
            expected_head_revision: *expected_head_revision,
        })
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(out)?;
        digest(out, self.acceptance_sha256)?;
        out.extend(revision(self.authorization_revision)?.to_be_bytes());
        digest(out, self.commit_fingerprint)?;
        if self.rule_revision != 0 || self.proof.is_some() {
            revision(self.rule_revision)?;
        }
        out.extend(self.rule_revision.to_be_bytes());
        out.push(u8::from(self.proof.is_some()));
        if let Some(proof) = &self.proof {
            digest(out, proof.event_sha256)?;
            out.extend(revision(proof.applied_revision)?.to_be_bytes());
            digest(out, proof.content_sha256)?;
            digest(out, proof.source_sha256)?;
        }
        if let Some(generated) = &self.generated {
            if self.stream.is_some() || generated.head.snapshot.is_none() {
                return Err(CodecError::Inconsistent);
            }
            digest(out, generated.parent)?;
            digest(out, generated.policy)?;
            generated.head.append(out)?;
        }
        if let Some(stream) = &self.stream {
            stream.append(out, self.commit_fingerprint)?;
        }
        if let Some(preparation) = self.native_preparation_sha256 {
            if self.stream.is_some() || self.generated.is_some() {
                return Err(CodecError::Inconsistent);
            }
            digest(out, preparation)?;
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>, tag: u8) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            authorization_revision: r.u64()?,
            commit_fingerprint: hash(r)?,
            rule_revision: r.u64()?,
            proof: match r.u8()? {
                0 => None,
                1 => Some(WriteQualityProof {
                    event_sha256: hash(r)?,
                    applied_revision: r.u64()?,
                    content_sha256: hash(r)?,
                    source_sha256: hash(r)?,
                }),
                _ => return Err(CodecError::Kind),
            },
            generated: if tag == 13 {
                Some(Box::new(GeneratedAppend {
                    parent: hash(r)?,
                    policy: hash(r)?,
                    head: super::GeneratedColumns::read(r)?,
                }))
            } else {
                None
            },
            stream: if tag == 11 {
                Some(crate::source::stream::commit::Commit::read(r)?)
            } else {
                None
            },
            native_preparation_sha256: if tag == 18 { Some(hash(r)?) } else { None },
        })
    }
}

fn digest(out: &mut Vec<u8>, bytes: Hash) -> Result<(), CodecError> {
    if bytes == [0; 32] {
        return Err(CodecError::Bounds);
    }
    out.extend(bytes);
    Ok(())
}

fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}

/// Statement owner and acceptance bound to the exact catalog action. Only CREATE carries generated columns.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergDdlPermit {
    pub ordinary: Option<Box<super::OrdinaryInitial>>,
    pub generated: Option<Box<super::GeneratedColumns>>,
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub authorization_revision: u64,
}

impl IcebergDdlPermit {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.ordinary.is_some() && self.generated.is_some() {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(out)?;
        digest(out, self.acceptance_sha256)?;
        out.extend(revision(self.authorization_revision)?.to_be_bytes());
        if let Some(value) = &self.generated {
            value.append(out)?;
        }
        if let Some(value) = &self.ordinary {
            value.append(out)?;
        }
        Ok(())
    }

    pub(super) fn read(
        r: &mut Cursor<'_>,
        generated: bool,
        ordinary: bool,
    ) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            authorization_revision: r.u64()?,
            ordinary: if ordinary {
                Some(Box::new(super::OrdinaryInitial::read(r)?))
            } else {
                None
            },
            generated: if generated {
                Some(Box::new(super::GeneratedColumns::read(r)?))
            } else {
                None
            },
        })
    }
}
