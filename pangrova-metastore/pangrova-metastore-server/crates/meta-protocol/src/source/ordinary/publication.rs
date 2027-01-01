// SPDX-License-Identifier: Apache-2.0
//! Ordinary Lance has SDK transaction and manifest receipts, distinct from blob extent packs.
use super::*;
use crate::source::{
    publication::DdlExecutionOwner,
    quality::{QualityScope, QualityTarget, WriteQualityProof, WriteQualityQuery},
};

pub const METADATA_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Winner {
    pub seal: Hash,
    pub rows: u64,
    pub transaction: Hash,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Publication {
    pub query: WriteQualityQuery,
    pub rule_revision: u64,
    pub proof: Option<WriteQualityProof>,
    pub invocation: [u8; 16],
    pub request: Hash,
    pub worker: String,
    pub endpoint: String,
    pub domain: String,
    pub incarnation: String,
    pub timestamp: u64,
    pub version: u64,
    pub rows: u64,
    pub next_payload_sha256: Hash,
    pub winners: Vec<Winner>,
    /// (durable expected, independently returned by the joined Native reader); both absent on ordinary writes.
    pub stage_projection: Option<(Hash, Hash)>,
    pub joined: Hash,
    pub transaction_bytes: u64,
    pub transaction_sha256: Hash,
    pub manifest_bytes: u64,
    pub manifest_sha256: Hash,
}

fn check(ok: bool) -> Result<(), CodecError> {
    ok.then_some(()).ok_or(CodecError::Inconsistent)
}

impl Publication {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        publication_key(g, &self.query.owner.execution_id)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(&p))
    }
    pub fn source_matches(&self, p: &Allocation) -> Result<bool, CodecError> {
        let source = &p.source;
        let s = &self.query.scope;
        let t = &s.target;
        Ok(self.query.expected_head_revision == p.revision
            && p.base_version == self.version
            && s.principal == p.principal
            && s.catalog_revision == source.deployment_revision
            && t.tenant == source.table.tenant
            && t.catalog == source.table.catalog
            && t.schema == source.table.schema
            && t.table == source.table.table
            && t.catalog_incarnation == source.deployment_incarnation
            && t.table_uuid == source.table_uuid()?)
    }
    pub fn target(
        &self,
        source: &SourceIdentity,
        index: u32,
    ) -> Result<ImmutableObjectTarget, CodecError> {
        let f = self.query.commit_fingerprint;
        let (path, bytes, sha) = match index {
            0 => {
                let mut id: [u8; 16] = f[..16].try_into().map_err(|_| CodecError::Bounds)?;
                id[6] = id[6] & 15 | 64;
                id[8] = id[8] & 63 | 128;
                let v = hex16(id);
                (
                    format!("_transactions/{}-{v}.txn", self.version),
                    self.transaction_bytes,
                    self.transaction_sha256,
                )
            }
            1 => (
                format!("_pangrova/prepared/{}.manifest", hex(&f)),
                self.manifest_bytes,
                self.manifest_sha256,
            ),
            _ => return Err(CodecError::Bounds),
        };
        Ok(ImmutableObjectTarget {
            provider: source.provider(),
            scope_sha256: source.exact_storage_scope_sha256,
            object_key: source.source_object_key(&path)?,
            size_bytes: bytes as i64,
            content_sha256: sha,
        })
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let q = &self.query;
        q.statement_sha256()?;
        q.owner.append(p)?;
        p.extend(q.acceptance_sha256);
        encode(p, &q.scope.principal)?;
        p.extend(q.scope.authorization_revision.to_be_bytes());
        q.scope.target.append(p)?;
        p.extend(q.scope.catalog_revision.to_be_bytes());
        p.extend(q.expected_head_revision.to_be_bytes());
        p.extend(q.commit_fingerprint);
        p.extend(self.rule_revision.to_be_bytes());
        p.push(self.proof.is_some().into());
        if let Some(proof) = &self.proof {
            check(
                self.rule_revision > 0
                    && proof.applied_revision > 0
                    && ![
                        proof.event_sha256,
                        proof.content_sha256,
                        proof.source_sha256,
                    ]
                    .contains(&[0; 32]),
            )?;
            p.extend(proof.event_sha256);
            p.extend(proof.applied_revision.to_be_bytes());
            p.extend(proof.content_sha256);
            p.extend(proof.source_sha256);
        }
        check(
            self.invocation != [0; 16]
                && self.timestamp > 0
                && self.timestamp <= i64::MAX as u64
                && self.rows <= i64::MAX as u64
                && self.version < i64::MAX as u64
                && self.request != [0; 32]
                && (1..=256).contains(&self.winners.len()),
        )?;
        p.extend(self.invocation);
        p.extend(self.request);
        for v in [
            &self.worker,
            &self.endpoint,
            &self.domain,
            &self.incarnation,
        ] {
            encode(p, v)?;
        }
        p.extend(self.timestamp.to_be_bytes());
        p.extend(self.version.to_be_bytes());
        p.extend(self.rows.to_be_bytes());
        check(self.next_payload_sha256 != [0; 32])?;
        p.extend(self.next_payload_sha256);
        let marker = if self.stage_projection.is_some() {
            0x8000
        } else {
            0
        };
        p.extend(((self.winners.len() as u16) | marker).to_be_bytes());
        let mut unique = std::collections::BTreeSet::new();
        for w in &self.winners {
            check(
                unique.insert(w.seal)
                    && w.seal != [0; 32]
                    && w.transaction != [0; 32]
                    && w.rows <= self.rows,
            )?;
            p.extend(w.seal);
            p.extend(w.rows.to_be_bytes());
            p.extend(w.transaction);
        }
        if let Some((expected, observed)) = self.stage_projection {
            check(
                self.version > 0
                    && expected != [0; 32]
                    && if self.joined == [0; 32] {
                        observed == [0; 32]
                    } else {
                        observed == expected
                    },
            )?;
            p.extend(expected);
            p.extend(observed);
        }
        check(if self.joined == [0; 32] {
            self.transaction_bytes == 0
                && self.manifest_bytes == 0
                && self.manifest_sha256 == [0; 32]
                && self.transaction_sha256 == [0; 32]
        } else {
            self.transaction_bytes > 0
                && self.manifest_bytes > 0
                && self
                    .transaction_bytes
                    .checked_add(self.manifest_bytes)
                    .is_some_and(|n| n <= METADATA_BYTES)
                && ![self.transaction_sha256, self.manifest_sha256].contains(&[0; 32])
        })?;
        p.extend(self.joined);
        p.extend(self.transaction_bytes.to_be_bytes());
        p.extend(self.transaction_sha256);
        p.extend(self.manifest_bytes.to_be_bytes());
        p.extend(self.manifest_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let principal = decode(r)?;
        let authorization_revision = r.u64()?;
        let target = QualityTarget::read(r)?;
        let catalog_revision = r.u64()?;
        let query = WriteQualityQuery {
            owner,
            acceptance_sha256,
            scope: QualityScope {
                target,
                principal,
                authorization_revision,
                catalog_revision,
            },
            expected_head_revision: r.u64()?,
            commit_fingerprint: hash(r)?,
        };
        let rule_revision = r.u64()?;
        let proof = match r.u8()? {
            0 => None,
            1 => Some(WriteQualityProof {
                event_sha256: hash(r)?,
                applied_revision: r.u64()?,
                content_sha256: hash(r)?,
                source_sha256: hash(r)?,
            }),
            _ => return Err(CodecError::NonCanonical),
        };
        let invocation = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let request = hash(r)?;
        let worker = decode(r)?;
        let endpoint = decode(r)?;
        let domain = decode(r)?;
        let incarnation = decode(r)?;
        let timestamp = r.u64()?;
        let version = r.u64()?;
        let rows = r.u64()?;
        let next_payload_sha256 = hash(r)?;
        let encoded_count = r.u16()?;
        let n = encoded_count & 0x7fff;
        check((1..=256).contains(&n))?;
        let mut winners = vec![];
        for _ in 0..n {
            winners.push(Winner {
                seal: hash(r)?,
                rows: r.u64()?,
                transaction: hash(r)?,
            });
        }
        let v = Self {
            query,
            rule_revision,
            proof,
            invocation,
            request,
            worker,
            endpoint,
            domain,
            incarnation,
            timestamp,
            version,
            rows,
            next_payload_sha256,
            winners,
            stage_projection: if encoded_count & 0x8000 != 0 {
                Some((hash(r)?, hash(r)?))
            } else {
                None
            },
            joined: hash(r)?,
            transaction_bytes: r.u64()?,
            transaction_sha256: hash(r)?,
            manifest_bytes: r.u64()?,
            manifest_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn issued(&self) -> Self {
        Self {
            stage_projection: self
                .stage_projection
                .map(|(expected, _)| (expected, [0; 32])),
            joined: [0; 32],
            transaction_bytes: 0,
            manifest_bytes: 0,
            transaction_sha256: [0; 32],
            manifest_sha256: [0; 32],
            ..self.clone()
        }
    }
}

fn hex16(id: [u8; 16]) -> String {
    let s = meta_common::hex::encode_lower(&id);
    format!(
        "{}-{}-{}-{}-{}",
        &s[..8],
        &s[8..12],
        &s[12..16],
        &s[16..20],
        &s[20..]
    )
}

pub const VERSION_TAG: u8 = 110;

/// Ordered reverse lookup for an immutable publication, scoped by the stable table identifier.
pub fn version_key(g: u64, table: [u8; 16], version: u64) -> Result<Vec<u8>, CodecError> {
    if table == [0; 16] || version == 0 || version > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([VERSION_TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(table);
    p.extend(version.to_be_bytes());
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Version {
    pub table: [u8; 16],
    pub version: u64,
    pub execution: String,
}

impl Version {
    pub fn accepted(row: &PublicationState) -> Result<Self, CodecError> {
        let root = row.root()?;
        Ok(Self {
            table: row.source.table_uuid()?,
            version: row
                .original
                .version
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            execution: root.execution,
        })
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        version_key(g, self.table, self.version)
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.key(1)?;
        p.extend(self.table);
        p.extend(self.version.to_be_bytes());
        encode(p, &self.execution)
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            version: r.u64()?,
            execution: decode(r)?,
        })
    }
}

pub fn publication_key(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 2]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    encode(&mut p, execution)?;
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Finish {
    Issue,
    Reserve,
    Start,
    Ack(ImmutableObjectRef),
    Verify(ImmutableObjectRef),
    Seal,
    Publish(Box<[ImmutableObjectRef; 2]>),
}
impl Finish {
    pub fn entered(&self) -> bool {
        matches!(self, Self::Issue | Self::Start)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Issue => p.push(1),
            Self::Reserve => p.push(2),
            Self::Start => p.push(3),
            Self::Ack(v) | Self::Verify(v) => {
                p.push(if matches!(self, Self::Ack(_)) { 4 } else { 5 });
                v.append(p, METADATA_BYTES)?;
            }
            Self::Seal => p.push(6),
            Self::Publish(objects) => {
                p.push(7);
                for o in objects.iter() {
                    o.append(p, METADATA_BYTES)?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(match r.u8()? {
            1 => Self::Issue,
            2 => Self::Reserve,
            3 => Self::Start,
            4 => Self::Ack(ImmutableObjectRef::read(r, METADATA_BYTES)?),
            5 => Self::Verify(ImmutableObjectRef::read(r, METADATA_BYTES)?),
            6 => Self::Seal,
            7 => Self::Publish(Box::new([
                ImmutableObjectRef::read(r, METADATA_BYTES)?,
                ImmutableObjectRef::read(r, METADATA_BYTES)?,
            ])),
            _ => return Err(CodecError::Kind),
        })
    }
}

/// Only the two closed SDK outputs are ordinary final objects. The source slots
/// remain the authority for every DATA member and winning task transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationState {
    /// Present only when the signed logical target resolved through a name
    /// binding. The physical source remains the original immutable identity.
    pub name_revision: Option<u64>,
    pub original: Publication,
    pub source: SourceIdentity,
    pub phases: [Phase; 2],
    pub sealed: bool,
    pub published: bool,
}
impl PublicationState {
    pub fn logical_source(&self) -> SourceIdentity {
        let mut current = self.source.clone();
        current
            .table
            .table
            .clone_from(&self.original.query.scope.target.table);
        current
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.original.key(g)
    }
    pub fn root(&self) -> Result<OrdinaryRoot, CodecError> {
        let [Phase::Verified(transaction), Phase::Verified(manifest)] = &self.phases else {
            return Err(CodecError::Inconsistent);
        };
        check(self.published && self.sealed)?;
        Ok(OrdinaryRoot {
            execution: self.original.query.owner.execution_id.clone(),
            fingerprint: self.original.query.commit_fingerprint,
            payload_sha256: self.original.next_payload_sha256,
            transaction: transaction.clone(),
            manifest: manifest.clone(),
        })
    }
    pub fn require_pair(
        &self,
        v: &Publication,
        objects: &[ImmutableObjectRef; 2],
    ) -> Result<(), CodecError> {
        let root = self.root()?;
        check(&self.original == v && root.transaction == objects[0] && root.manifest == objects[1])
    }
    pub fn advance(
        mut self,
        v: &Publication,
        index: u32,
        step: &Finish,
    ) -> Result<Self, CodecError> {
        check(!self.published && index < 2)?;
        if let Finish::Reserve = step {
            check(self.original == v.issued())?;
            self.original = v.clone();
        } else {
            check(&self.original == v && v.joined != [0; 32])?;
            let phase = &mut self.phases[index as usize];
            match step {
                Finish::Start if *phase == Phase::Reserved => *phase = Phase::Started,
                Finish::Ack(obj) if *phase == Phase::Started => {
                    *phase = Phase::Acknowledged(obj.clone())
                }
                Finish::Verify(obj) if *phase == Phase::Acknowledged(obj.clone()) => {
                    *phase = Phase::Verified(obj.clone())
                }
                Finish::Seal if !self.sealed => self.sealed = true,
                Finish::Publish(objects) if self.sealed => {
                    self.published = true;
                    self.require_pair(v, objects)?;
                }
                _ => return Err(CodecError::Inconsistent),
            }
        }
        self.append(&mut vec![])?;
        Ok(self)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let v = &self.original;
        let t = &v.query.scope.target;
        let s = &self.source;
        check(
            t.tenant == s.table.tenant
                && t.catalog == s.table.catalog
                && t.schema == s.table.schema
                && match self.name_revision {
                    None => t.table == s.table.table,
                    Some(at) => at > 0 && at <= i64::MAX as u64 && !t.table.is_empty(),
                }
                && t.catalog_incarnation == s.deployment_incarnation
                && t.table_uuid == s.table_uuid()?
                && v.query.scope.catalog_revision == s.deployment_revision,
        )?;
        v.append(p)?;
        s.append(p)?;
        p.extend(self.name_revision.unwrap_or_default().to_be_bytes());
        check(
            (v.joined != [0; 32] || self.phases[0] == Phase::Reserved)
                && (self.phases[1] == Phase::Reserved
                    || matches!(self.phases[0], Phase::Verified(_)))
                && (!self.sealed || matches!(self.phases[1], Phase::Verified(_)))
                && (!self.published || self.sealed),
        )?;
        for (i, phase) in self.phases.iter().enumerate() {
            match phase {
                Phase::Reserved => p.push(1),
                Phase::Started => p.push(2),
                Phase::Acknowledged(obj) | Phase::Verified(obj) => {
                    p.push(if matches!(phase, Phase::Verified(_)) {
                        4
                    } else {
                        3
                    });
                    v.target(s, i as u32)?
                        .require_matches(obj, METADATA_BYTES)?;
                    obj.append(p, METADATA_BYTES)?;
                }
            }
        }
        p.push(self.sealed.into());
        p.push(self.published.into());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let original = Publication::read(r)?;
        let source = SourceIdentity::read(r)?;
        let name_revision = match r.u64()? {
            0 => None,
            at => Some(at),
        };
        let mut phases = [Phase::Reserved, Phase::Reserved];
        for v in &mut phases {
            *v = match r.u8()? {
                1 => Phase::Reserved,
                2 => Phase::Started,
                3 => Phase::Acknowledged(ImmutableObjectRef::read(r, METADATA_BYTES)?),
                4 => Phase::Verified(ImmutableObjectRef::read(r, METADATA_BYTES)?),
                _ => return Err(CodecError::Kind),
            };
        }
        let v = Self {
            original,
            source,
            name_revision,
            phases,
            sealed: flag(r)?,
            published: flag(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryRoot {
    pub execution: String,
    pub fingerprint: Hash,
    pub payload_sha256: Hash,
    pub transaction: ImmutableObjectRef,
    pub manifest: ImmutableObjectRef,
}
impl OrdinaryRoot {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        check(self.fingerprint != [0; 32] && self.payload_sha256 != [0; 32])?;
        encode(p, &self.execution)?;
        p.extend(self.fingerprint);
        p.extend(self.payload_sha256);
        self.transaction.append(p, METADATA_BYTES)?;
        self.manifest.append(p, METADATA_BYTES)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            execution: decode(r)?,
            fingerprint: hash(r)?,
            payload_sha256: hash(r)?,
            transaction: ImmutableObjectRef::read(r, METADATA_BYTES)?,
            manifest: ImmutableObjectRef::read(r, METADATA_BYTES)?,
        })
    }
}
