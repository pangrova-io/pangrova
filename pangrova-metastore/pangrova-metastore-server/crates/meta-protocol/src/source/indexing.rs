// SPDX-License-Identifier: Apache-2.0
//! Original index build declarations, scoped to one immutable physical table.
use crate::{
    command::{framed, read_frame, InstantValue},
    managed::iceberg::{IcebergSnapshot, ManagedTableTarget},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        publication::DdlExecutionOwner,
        session::{hash, require_hash},
    },
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
pub mod build;
pub mod custody;
pub mod drop_work;
pub mod pin;
pub mod publication;
pub mod remote;
pub mod retire;
pub mod native;
pub mod rebuild;
pub mod reference;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub const TAG: u8 = 74;
pub const MAX_ENTRIES: usize = 64;
pub type Id = [u8; 16];
fn bytes<const N: usize>(r: &mut Cursor<'_>) -> Result<[u8; N], CodecError> {
    r.take(N)?.try_into().map_err(|_| CodecError::Truncated)
}
fn field(p: &mut Vec<u8>, s: &str, max: usize) -> Result<(), CodecError> {
    if s.trim().is_empty() || s.len() > max || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn text(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, max)?).map_err(|_| CodecError::NonCanonical)
}
fn count(r: &mut Cursor<'_>, max: usize) -> Result<usize, CodecError> {
    let n = usize::from(r.u8()?);
    if n > max {
        return Err(CodecError::Bounds);
    }
    Ok(n)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Definition {
    pub name: String,
    pub kind: u8,
    pub columns: Vec<String>,
    pub properties: Vec<(String, String)>,
    pub snapshot: IcebergSnapshot,
}
impl Definition {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        field(p, &self.name, 256)?;
        if !(1..=11).contains(&self.kind)
            || !(1..=32).contains(&self.columns.len())
            || self.properties.len() > 32
        {
            return Err(CodecError::Bounds);
        }
        p.extend([self.kind, self.columns.len() as u8]);
        let mut seen = BTreeSet::new();
        for column in &self.columns {
            field(p, column, 256)?;
            if !seen.insert(column) {
                return Err(CodecError::NonCanonical);
            }
        }
        p.push(self.properties.len() as u8);
        if self.properties.windows(2).any(|w| w[0].0 >= w[1].0) {
            return Err(CodecError::NonCanonical);
        }
        for (k, v) in &self.properties {
            field(p, k, 256)?;
            field(p, v, 1024)?;
        }
        for version in [self.snapshot.head_revision, self.snapshot.snapshot_id] {
            if !(1..=i64::MAX as u64).contains(&version) {
                return Err(CodecError::Bounds);
            }
            p.extend(version.to_be_bytes());
        }
        require_hash(&self.snapshot.head_sha256)?;
        p.extend(self.snapshot.head_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: text(r, 256)?,
            kind: r.u8()?,
            columns: (0..count(r, 32)?)
                .map(|_| text(r, 256))
                .collect::<Result<_, _>>()?,
            properties: (0..count(r, 32)?)
                .map(|_| Ok((text(r, 256)?, text(r, 1024)?)))
                .collect::<Result<_, CodecError>>()?,
            snapshot: IcebergSnapshot {
                head_revision: r.u64()?,
                snapshot_id: r.u64()?,
                head_sha256: hash(r)?,
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: [u8; 32],
    pub principal: String,
    pub authorization_revision: u64,
    pub target: ManagedTableTarget,
    pub catalog_revision: u64,
    pub expected_revision: u64,
    pub index_id: Id,
    pub generation: u32,
    pub definition: Option<Definition>,
    pub native: Option<Box<native::Launch>>,
}
impl Intent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-INDEX-DDL-OP-V1\0".to_vec();
        framed(&mut p, self.owner.execution_id.as_bytes())?;
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn statement_sha256(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-INDEX-DDL-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.catalog_revision == 0
            || self.authorization_revision == 0
            || self.index_id == [0; 16]
            || self.generation > i32::MAX as u32
        {
            return Err(CodecError::Bounds);
        }
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        field(p, &self.principal, 1024)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.target.append(p)?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.expected_revision.to_be_bytes());
        p.extend(self.index_id);
        p.extend(self.generation.to_be_bytes());
        if self.native.is_some() && self.definition.is_none() {return Err(CodecError::Inconsistent);}
        p.push(if self.native.is_some(){2}else{u8::from(self.definition.is_some())});
        if let Some(def) = &self.definition {
            def.append(p)?;
        }
        if let Some(launch)=&self.native {launch.append(self,p)?;}
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut code=0;
        let mut value=Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            principal: text(r, 1024)?,
            authorization_revision: r.u64()?,
            target: ManagedTableTarget::read(r)?,
            catalog_revision: r.u64()?,
            expected_revision: r.u64()?,
            index_id: bytes(r)?,
            generation: u32::from_be_bytes(bytes(r)?),
            definition: match r.u8()? {
                slot @ (1|2) => {code=slot;Some(Definition::read(r)?)},
                0 => None,
                _ => return Err(CodecError::Kind),
            },
            native:None,
        };
        if code==2 {value.native=Some(Box::new(native::Launch::read(r)?));value.append(&mut Vec::new())?;}
        Ok(value)
    }
    pub fn outcome(&self) -> Outcome {
        Outcome {
            index_id: self.index_id,
            generation: self.generation,
            dropped: self.definition.is_none(),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Outcome {
    pub index_id: Id,
    pub generation: u32,
    pub dropped: bool,
}
impl Outcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.index_id == [0; 16] || self.generation > i32::MAX as u32 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.index_id);
        p.extend(self.generation.to_be_bytes());
        p.push(u8::from(self.dropped));
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            index_id: bytes(r)?,
            generation: u32::from_be_bytes(bytes(r)?),
            dropped: match r.u8()? {
                1 => true,
                0 => false,
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub identity: Outcome,
    pub definition: Definition,
    pub principal: String,
    pub created: InstantValue,
    pub updated: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Directory {
    pub target: ManagedTableTarget,
    pub root_sha256: [u8; 32],
    pub revision: u64,
    pub rows: Vec<Entry>,
}
pub fn key(g: u64, target: &ManagedTableTarget) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(g)?;
    k.extend([TAG, 1]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    for s in [&target.tenant, &target.catalog, &target.catalog_incarnation] {
        field(&mut k, s, 256)?;
    }
    k.extend(target.table_uuid);
    Ok(k)
}
impl Directory {
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        if revision == 0
            || self.revision != revision
            || !(1..=MAX_ENTRIES).contains(&self.rows.len())
        {
            return Err(CodecError::Inconsistent);
        }
        self.target.append(p)?;
        require_hash(&self.root_sha256)?;
        p.extend(self.root_sha256);
        p.extend(self.revision.to_be_bytes());
        p.push(self.rows.len() as u8);
        let mut active = BTreeSet::new();
        let mut prior = [0; 16];
        for row in &self.rows {
            if row.identity.index_id <= prior
                || (!row.identity.dropped && !active.insert(&row.definition.name))
                || row.created > row.updated
            {
                return Err(CodecError::Inconsistent);
            }
            prior = row.identity.index_id;
            row.identity.append(p)?;
            row.definition.append(p)?;
            field(p, &row.principal, 1024)?;
            row.created.validate()?;
            row.updated.validate()?;
            row.created.append(p);
            row.updated.append(p);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            target: ManagedTableTarget::read(r)?,
            root_sha256: hash(r)?,
            revision: r.u64()?,
            rows: (0..count(r, MAX_ENTRIES)?)
                .map(|_| {
                    Ok(Entry {
                        identity: Outcome::read(r)?,
                        definition: Definition::read(r)?,
                        principal: text(r, 1024)?,
                        created: InstantValue::read(r)?,
                        updated: InstantValue::read(r)?,
                    })
                })
                .collect::<Result<_, CodecError>>()?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub reference_base:Option<reference::base::Lookup>,
    pub reference: Option<reference::observation::Lookup>,
    pub retained: bool,
    pub detail: Option<build::Id>,
    pub name: crate::source::acl::TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub principal: String,
    pub authorization_revision: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Retention {
    pub reference: Option<Vec<u8>>,
    pub dropped: bool,
    pub current_generation: u32,
    pub source_through: Option<InstantValue>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Observation {
    pub reference_base:Option<Vec<u8>>,
    pub reference: Option<Vec<u8>>,
    pub native:Option<native::ResultPointer>,
    pub retention: Option<Retention>,
    pub active: Vec<publication::Head>,
    pub publication: Option<publication::Published>,
    pub table_uuid: Id,
    pub revision: u64,
    pub rows: Vec<Entry>,
    pub valid_through: InstantValue,
}
