// SPDX-License-Identifier: Apache-2.0
//! Exact foreground overlay read. Neither the write principal nor an artifact job name authorizes a reader.
use super::*;
use crate::{
    managed::iceberg::GeneratedWork,
    object::ImmutableObjectRef,
    source::{acl::TableIdentity, session::SqlOwner},
};

const MAX_MANIFEST: u64 = 1024 * 1024;
pub const MAX_READS: usize = 256;

#[derive(Clone, Eq, PartialEq, Debug)]
pub struct Request {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub subject: SqlOwner,
    pub authorization_revision: u64,
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub uuid: [u8; 16],
    pub snapshot: u64,
    pub declaration: Hash,
    pub target: String,
}
impl Request {
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Cursor::new(bytes);
        let value = Self::read(&mut r)?;
        r.finish()?;
        if value.canonical()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.table.tenant != self.subject.tenant
            || self.uuid == [0; 16]
            || self.declaration == [0; 32]
            || self.acceptance == [0; 32]
            || [
                self.authorization_revision,
                self.catalog_revision,
                self.snapshot,
            ]
            .iter()
            .any(|v| *v == 0 || *v > i64::MAX as u64)
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        p.extend(self.acceptance);
        self.subject.append(p)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.table.append(p)?;
        text(p, &self.incarnation)?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.uuid);
        p.extend(self.snapshot.to_be_bytes());
        p.extend(self.declaration);
        text(p, &self.target)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: digest(r)?,
            subject: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            table: TableIdentity::read(r)?,
            incarnation: string(r)?,
            catalog_revision: r.u64()?,
            uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            snapshot: r.u64()?,
            declaration: digest(r)?,
            target: string(r)?,
        })
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        let mut k = prefix_by_execution(g, &self.owner.execution_id)?;
        self.table.append(&mut k)?;
        k.extend(self.snapshot.to_be_bytes());
        text(&mut k, &self.target)?;
        Ok(k)
    }
}
pub fn prefix_by_execution(g: u64, execution: &str) -> Result<Vec<u8>> {
    let mut k = prefix(g, 15)?;
    text(&mut k, execution)?;
    Ok(k)
}
pub fn prefix_by_job(g: u64, b: &Binding) -> Result<Vec<u8>> {
    let mut k = prefix(g, 16)?;
    text(&mut k, &b.tenant)?;
    text(&mut k, &b.job)?;
    Ok(k)
}

/// Both sides are immutable: the exact physical table snapshot and the original published object version.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct Hold {
    /// Retained internal security projection; wire readers never receive this grant.
    pub grant_shape: Option<Hash>,
    pub request: Request,
    pub work: GeneratedWork,
    pub source_metadata: Hash,
    pub generation_owner: Hash,
    pub native_manifest: Hash,
    pub reports: Hash,
    pub source_publication_revision: u64,
    pub native_publication_revision: u64,
    pub native_published_at: crate::command::InstantValue,
    pub manifest: ImmutableObjectRef,
}
impl Hold {
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.grant_shape == Some([0; 32])
            || self.work.tenant != self.request.subject.tenant
            || self.work.table_uuid != self.request.uuid
            || self.source_publication_revision <= self.native_publication_revision
            || self.native_publication_revision == 0
            || [
                self.source_metadata,
                self.generation_owner,
                self.native_manifest,
                self.reports,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.request.append(p)?;
        self.work.append(p)?;
        p.extend(self.source_metadata);
        p.extend(self.generation_owner);
        p.extend(self.native_manifest);
        p.extend(self.reports);
        p.extend(self.source_publication_revision.to_be_bytes());
        p.extend(self.native_publication_revision.to_be_bytes());
        self.native_published_at.validate()?;
        self.native_published_at.append(p);
        self.manifest.append(p, MAX_MANIFEST)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            grant_shape: None,
            request: Request::read(r)?,
            work: GeneratedWork::read(r)?,
            source_metadata: digest(r)?,
            generation_owner: digest(r)?,
            native_manifest: digest(r)?,
            reports: digest(r)?,
            source_publication_revision: r.u64()?,
            native_publication_revision: r.u64()?,
            native_published_at: crate::command::InstantValue::read(r)?,
            manifest: ImmutableObjectRef::read(r, MAX_MANIFEST)?,
        })
    }
    pub fn key(&self, g: u64, b: &Binding, reverse: bool) -> Result<Vec<u8>> {
        if self.work.tenant != b.tenant {
            return Err(CodecError::Inconsistent);
        }
        if !reverse {
            return self.request.key(g);
        }
        let mut k = prefix_by_job(g, b)?;
        k.extend(sha256(&self.request.key(g)?));
        Ok(k)
    }
}

/// Only an exact reader can request one bounded Native receipt; no unauthenticated rank lookup.
#[derive(Clone, Eq, PartialEq, Debug)]
pub enum Selection {
    Availability {
        request: Request,
        definitions: Vec<u8>,
    },
    Exact {
        request: Request,
        rank: Option<u16>,
    },
    Held {
        owner: DdlExecutionOwner,
        acceptance: Hash,
        subject: SqlOwner,
        revision: u64,
        artifact: String,
        generation: String,
        manifest: Hash,
    },
}
impl Selection {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Availability {
                request,
                definitions,
            } => {
                request.canonical()?;
                if definitions.is_empty()
                    || definitions.len() > MAX_BLOB
                    || sha256(definitions) != request.declaration
                {
                    return Err(CodecError::Bounds);
                }
            }
            Self::Exact { request, rank } => {
                request.canonical()?;
                if rank.is_some_and(|n| usize::from(n) >= MAX_PAGES) {
                    return Err(CodecError::Bounds);
                }
            }
            Self::Held {
                owner,
                acceptance,
                subject,
                revision,
                artifact,
                generation,
                manifest,
            } => {
                let mut v = vec![];
                owner.append(&mut v)?;
                subject.append(&mut v)?;
                text(&mut v, artifact)?;
                text(&mut v, generation)?;
                if *acceptance == [0; 32]
                    || *manifest == [0; 32]
                    || *revision == 0
                    || *revision > i64::MAX as u64
                {
                    return Err(CodecError::Bounds);
                }
            }
        }
        Ok(())
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Cursor::new(bytes);
        let s = match r.u8()? {
            code @ (1 | 2) => {
                let request = Request::read(&mut r)?;
                let rank = if code == 2 {
                    Some(u16::from_be_bytes(
                        r.take(2)?.try_into().map_err(|_| CodecError::Truncated)?,
                    ))
                } else {
                    None
                };
                Self::Exact { request, rank }
            }
            4 => Self::Availability {
                request: Request::read(&mut r)?,
                definitions: data(&mut r)?,
            },
            3 => Self::Held {
                owner: DdlExecutionOwner::read(&mut r)?,
                acceptance: digest(&mut r)?,
                subject: SqlOwner::read(&mut r)?,
                revision: r.u64()?,
                artifact: string(&mut r)?,
                generation: string(&mut r)?,
                manifest: digest(&mut r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        s.validate()?;
        Ok(s)
    }
}
