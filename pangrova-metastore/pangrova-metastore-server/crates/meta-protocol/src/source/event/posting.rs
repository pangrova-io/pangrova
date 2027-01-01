// SPDX-License-Identifier: Apache-2.0
//! A publisher is a separate physical actor from the staging Worker. Only one
//! authenticated Native request may consume a verified stage.
use super::{publication::Issuer, slot::bytes, *};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Permit {
    pub issuer: Issuer,
    pub commit: Hash,
    pub stage: Hash,
    pub deadline_ms: u64,
}

impl Permit {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.commit == [0;32] || self.stage == [0;32]
            || !(1..=i64::MAX as u64).contains(&self.deadline_ms) {
            return Err(CodecError::Inconsistent);
        }
        self.issuer.append(p)?;
        p.extend(self.commit);
        p.extend(self.stage);
        p.extend(self.deadline_ms.to_be_bytes());
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self,CodecError> {
        Ok(Self {
            issuer: Issuer::read(r)?,
            commit: bytes(r)?,
            stage: bytes(r)?,
            deadline_ms: r.u64()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultVersion {
    pub permit: Permit,
    pub version: u64,
    pub epoch: u64,
    pub inserted: u64,
}

impl ResultVersion {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=i64::MAX as u64).contains(&self.version)
            || !(1..=i64::MAX as u64).contains(&self.epoch)
            || self.inserted > 10_000 {
            return Err(CodecError::Inconsistent);
        }
        self.permit.append(p)?;
        p.extend(self.version.to_be_bytes());
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.inserted.to_be_bytes());
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self,CodecError> {
        Ok(Self {
            permit: Permit::read(r)?,
            version: r.u64()?,
            epoch: r.u64()?,
            inserted: r.u64()?,
        })
    }
}

/// A privilege check exposes no publication. Base metadata additionally requires
/// one admitted operation on the authenticated Dataset.
#[derive(Clone, Debug)]
pub enum History {
    Check { merge: bool },
    Base {
        owner: crate::source::publication::DdlExecutionOwner,
        acceptance: Hash,
        dataset: crate::source::training::Key,
        manifest: Hash,
    },
}

impl History {
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        match raw {
            [0, 0, 5, mode @ (0 | 1)] => Ok(Self::Check { merge: *mode == 1 }),
            [0, 0, 6, body @ ..] => {
                let mut r = Cursor::new(body);
                let owner = crate::source::publication::DdlExecutionOwner::read(&mut r)?;
                let acceptance = bytes(&mut r)?;
                let dataset = crate::source::training::Key::read(&mut r)?;
                let manifest = bytes(&mut r)?;
                r.finish()?;
                let mut canonical = Vec::new();
                owner.append(&mut canonical)?;
                canonical.extend(acceptance);
                dataset.append(&mut canonical)?;
                canonical.extend(manifest);
                if canonical != body || acceptance == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                Ok(Self::Base { owner, acceptance, dataset, manifest })
            }
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone,Debug)]
pub struct Query {
    pub actor: String,
    pub incarnation: String,
    pub principal: String,
    pub table: crate::source::acl::TableIdentity,
    pub resolve_revision: Option<u64>,
    pub history: Option<Box<History>>,
    pub retained:Option<Box<super::merge::RetainedRead>>,
    pub original_step: Option<Box<publication::Command>>,
    pub table_id: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub membership: Hash,
    pub manifest: Hash,
    pub commit: Option<(String,Hash)>,
}

#[derive(Clone, Debug)]
pub struct Observation {
    pub valid_through: crate::command::InstantValue,
    pub state: Publication,
    pub assignment: Option<Box<dispatch::Dispatch>>,
    pub slots: Vec<slot::Slot>,
}

/// Private CREATE progress never discloses a readable head or a publication assignment.
#[derive(Clone, Debug)]
pub enum Publication {
    HistoryAllowed,
    Head(Box<Head>),
    Retained(Box<Head>,Vec<u8>),
    Step(Box<publication::Command>),
}

/// Publication binds the original accepted query to the stream transcript.
/// Its source head remains immutable. The new position and query receipt
/// share a log index with the stream's historical publication.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Commit {
    pub query: crate::source::quality::WriteQualityQuery,
    pub rule_revision: u64,
    pub stream: crate::source::stream::commit::Commit,
}

impl Commit {
    pub(super) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        let q=&self.query;
        q.statement_sha256()?;
        q.owner.append(p)?;
        p.extend(q.acceptance_sha256);
        slot::encode(p,&q.scope.principal)?;
        p.extend(q.scope.authorization_revision.to_be_bytes());
        q.scope.target.append(p)?;
        p.extend(q.scope.catalog_revision.to_be_bytes());
        p.extend(q.expected_head_revision.to_be_bytes());
        p.extend(q.commit_fingerprint);
        p.extend(self.rule_revision.to_be_bytes());
        self.stream.append(p,q.commit_fingerprint)
    }

    pub(super) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        use crate::source::{publication::DdlExecutionOwner, quality::{QualityScope,QualityTarget,WriteQualityQuery}};
        Ok(Self {
            query:WriteQualityQuery {
                owner:DdlExecutionOwner::read(r)?,
                acceptance_sha256:bytes(r)?,
                scope:QualityScope {
                    principal:slot::decode(r)?,
                    authorization_revision:r.u64()?,
                    target:QualityTarget::read(r)?,
                    catalog_revision:r.u64()?,
                },
                expected_head_revision:r.u64()?,
                commit_fingerprint:bytes(r)?,
            },
            rule_revision:r.u64()?,
            stream:crate::source::stream::commit::Commit::read(r)?,
        })
    }
}
