// SPDX-License-Identifier: Apache-2.0
//! The defining SQL and its session context are immutable provider objects.
//! An admitted declaration owns its name but is not a readable generation.
use super::*;
pub use crate::source::definition::{Action, Outcome};
use crate::{
    index::Hash,
    object::transfer::{OriginalTransferCuts, OriginalTransferPhase},
    source::{
        definition::{Decode, Parameters},
        publication::DdlExecutionOwner,
        session::{SqlOwner, hash},
    },
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};
pub type Intent = crate::source::definition::Intent<Request>;
pub type Pending = crate::source::definition::Pending<Request>;

pub fn pending_key(g: u64, query: &str) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(g, PENDING)?;
    framed(&mut key, query.as_bytes())?;
    Ok(key)
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub subject: SqlOwner,
    pub name: TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub incarnation: [u8; 16],
    pub dynamic_table: bool,
    pub sources: Vec<ManagedTableTarget>,
}
impl Identity {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        head_key(g, &self.catalog_incarnation, &self.name)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.key(1)?;
        if self.name.tenant != self.subject.tenant
            || !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || self.incarnation == [0; 16]
            || !(1..=MAX_SOURCES).contains(&self.sources.len())
        {
            return Err(CodecError::Bounds);
        }
        self.subject.append(p)?;
        self.name.append(p)?;
        framed(p, self.catalog_incarnation.as_bytes())?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.incarnation);
        p.push(u8::from(self.dynamic_table));
        p.extend((self.sources.len() as u16).to_be_bytes());
        let mut prior = None;
        for source in &self.sources {
            let key = (&source.catalog, &source.schema, &source.table);
            if source.tenant != self.name.tenant
                || prior.is_some_and(|k| k >= key)
                || key == (&self.name.catalog, &self.name.schema, &self.name.table)
            {
                return Err(CodecError::Inconsistent);
            }
            prior = Some(key);
            source.append(p)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            subject: SqlOwner::read(r)?,
            name: TableIdentity::read(r)?,
            catalog_incarnation: string(r)?,
            catalog_revision: r.u64()?,
            incarnation: id(r)?,
            dynamic_table: flag(r)?,
            sources: {
                let n = usize::from(r.u16()?);
                if n > MAX_SOURCES {
                    return Err(CodecError::Bounds);
                }
                (0..n)
                    .map(|_| ManagedTableTarget::read(r))
                    .collect::<Result<_, _>>()?
            },
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub identity: Identity,
    pub epoch: u64,
    pub initial_lag_ms: Option<u64>,
}
impl Parameters for Request {
    const TARGET_LAG: bool = true;
    const PURPOSE: u16 = 256;
    const PATH: &'static str = "materializations";
    const OP: &'static [u8] = b"PANGROVA-META-MATERIALIZATION-OP-V17\0";
    const DDL: &'static [u8] = b"PANGROVA-META-MATERIALIZATION-DDL-V17\0";
    fn owner(&self) -> &DdlExecutionOwner {
        &self.owner
    }
    fn actor(&self) -> &SqlOwner {
        &self.identity.subject
    }
    fn incarnation(&self) -> [u8; 16] {
        self.identity.incarnation
    }
    fn epoch(&self) -> u64 {
        self.epoch
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=i64::MAX as u64).contains(&self.revision)
            || self.epoch > i64::MAX as u64
            || self.epoch == 0
                && self.identity.incarnation
                    != Sha256::digest(self.owner.execution_id.as_bytes())[..16]
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        p.extend(self.revision.to_be_bytes());
        self.identity.append(p)?;
        p.extend(self.epoch.to_be_bytes());
        if let Some(lag) = self.initial_lag_ms {
            if self.epoch != 0 || !(1..=MAX_LAG_MS).contains(&lag) {
                return Err(CodecError::Inconsistent);
            }
            p.push(0x7f);
            p.extend(lag.to_be_bytes());
        }
        Ok(())
    }
}
impl Decode for Request {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance = hash(r)?;
        let revision = r.u64()?;
        let identity = Identity::read(r)?;
        let epoch = r.u64()?;
        let initial_lag_ms = if epoch == 0 && r.rest.first() == Some(&0x7f) {
            r.u8()?;
            Some(r.u64()?)
        } else {
            None
        };
        let value = Self {
            owner,
            acceptance,
            revision,
            identity,
            epoch,
            initial_lag_ms,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveGeneration {
    pub id: [u8; 16],
    pub revision: u64,
    pub published_at: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Declaration {
    pub active: Option<ActiveGeneration>,
    pub identity: Identity,
    pub epoch: u64,
    pub suspended: bool,
    pub target_lag_override_ms: Option<u64>,
    pub created: InstantValue,
    pub updated: InstantValue,
    pub original: ImmutableObjectRef,
    pub reserved: PersistedLogId,
    pub cuts: OriginalTransferCuts,
}
pub fn retired_key(g: u64, incarnation: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    if *incarnation == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = prefix(g, RETIRED)?;
    key.extend(incarnation);
    Ok(key)
}
impl Declaration {
    pub fn retired_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        retired_key(g, &self.identity.incarnation)
    }
    pub fn reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.original.append(&mut p, MAX_BODY)?;
        Ok(p)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.epoch > i64::MAX as u64 || self.created > self.updated {
            return Err(CodecError::Inconsistent);
        }
        self.identity.append(p)?;
        p.extend(self.epoch.to_be_bytes());
        let flags =
            u8::from(self.suspended) | (u8::from(self.target_lag_override_ms.is_some()) << 1);
        p.push(flags);
        if let Some(millis) = self.target_lag_override_ms {
            if self.epoch == 0 {
                return Err(CodecError::Inconsistent);
            }
            crate::source::definition::require_target_lag(millis)?;
            p.extend(millis.to_be_bytes());
        }
        self.created.validate()?;
        self.updated.validate()?;
        self.created.append(p);
        self.updated.append(p);
        self.original.append(p, MAX_BODY)?;
        self.cuts.require_reservation(
            self.reserved,
            self.cuts.verified_cut().ok_or(CodecError::Inconsistent)?,
        )?;
        self.reserved.append_payload(p);
        self.cuts.append(OriginalTransferPhase::Verified, p)?;
        p.push(u8::from(self.active.is_some()));
        if let Some(active) = &self.active {
            if active.id == [0; 16]
                || self.epoch == 0
                || active.revision <= self.reserved.index
                || active.revision > i64::MAX as u64
                || active.published_at < self.created
                || active.published_at > self.updated
            {
                return Err(CodecError::Inconsistent);
            }
            active.published_at.validate()?;
            p.extend(active.id);
            p.extend(active.revision.to_be_bytes());
            active.published_at.append(p);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = Identity::read(r)?;
        let epoch = r.u64()?;
        let flags = r.u8()?;
        if flags > 3 {
            return Err(CodecError::Kind);
        }
        Ok(Self {
            identity,
            epoch,
            suspended: flags & 1 != 0,
            target_lag_override_ms: (flags & 2 != 0).then(|| r.u64()).transpose()?,
            created: InstantValue::read(r)?,
            updated: InstantValue::read(r)?,
            original: ImmutableObjectRef::read(r, MAX_BODY)?,
            reserved: PersistedLogId::read_payload(r)?,
            cuts: OriginalTransferCuts::read(OriginalTransferPhase::Verified, r)?,
            active: if flag(r)? {
                Some(ActiveGeneration {
                    id: id(r)?,
                    revision: r.u64()?,
                    published_at: InstantValue::read(r)?,
                })
            } else {
                None
            },
        })
    }
}
