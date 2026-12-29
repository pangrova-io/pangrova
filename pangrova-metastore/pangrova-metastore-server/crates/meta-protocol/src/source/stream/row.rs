// SPDX-License-Identifier: Apache-2.0
//! The active key is (tenant,name). A retired definition remains pinned by (checkpoint,epoch).
use super::*;
use crate::object::transfer::OriginalTransferPhase;

fn prefix(g: u64, kind: u8) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, kind]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}
pub fn receipt_key(g: u64, checkpoint: &Id, ordinal: u64) -> Result<Vec<u8>, CodecError> {
    positive(ordinal)?;
    let mut p = prefix(g, 6)?;
    p.extend(checkpoint);
    p.extend(ordinal.to_be_bytes());
    Ok(p)
}
pub fn position_key(g: u64, query: &str) -> Result<Vec<u8>, CodecError> {
    crate::state::execution_owner_scope(query)?;
    let mut p = prefix(g, 7)?;
    framed(&mut p, query.as_bytes())?;
    Ok(p)
}
pub fn progress_key(g: u64, checkpoint: &Id) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, 5)?;
    p.extend(checkpoint);
    Ok(p)
}
pub fn running_prefix(g: u64) -> Result<Vec<u8>, CodecError> {
    prefix(g, 4)
}
pub fn running_key(g: u64, id: &Id) -> Result<Vec<u8>, CodecError> {
    let mut p = running_prefix(g)?;
    p.extend(id);
    Ok(p)
}
pub struct RunningQuery {
    pub holder: crate::coordinator::CoordinatorFence,
    pub term: i64,
    pub after: Option<Id>,
}
pub struct RunningPage {
    pub valid_through: InstantValue,
    pub revision: u64,
    pub next: Option<Id>,
    pub streams: Vec<(Identity, u64)>,
}
pub fn tenant_prefix(g: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, 1)?;
    framed(&mut p, tenant.as_bytes())?;
    Ok(p)
}
pub fn head_key(g: u64, tenant: &str, key: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = tenant_prefix(g, tenant)?;
    name(&mut Vec::new(), key)?;
    p.extend(key.as_bytes());
    Ok(p)
}
pub fn pending_key(g: u64, query: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = prefix(g, 2)?;
    framed(&mut p, query.as_bytes())?;
    Ok(p)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub identity: Identity,
    pub epoch: u64,
    pub suspended: bool,
    pub created: InstantValue,
    pub updated: InstantValue,
    pub original: ImmutableObjectRef,
    pub reserved: PersistedLogId,
    pub cuts: OriginalTransferCuts,
}
impl Head {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.append(p)?;
        if self.epoch > i64::MAX as u64 || self.created > self.updated {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.epoch.to_be_bytes());
        p.push(u8::from(self.suspended));
        self.created.append(p);
        self.updated.append(p);
        self.original.append(p, MAX_BYTES)?;
        self.cuts.require_reservation(
            self.reserved,
            self.cuts.verified_cut().ok_or(CodecError::Inconsistent)?,
        )?;
        self.reserved.append_payload(p);
        self.cuts.append(OriginalTransferPhase::Verified, p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            identity: Identity::read(r)?,
            epoch: r.u64()?,
            suspended: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
            created: InstantValue::read(r)?,
            updated: InstantValue::read(r)?,
            original: ImmutableObjectRef::read(r, MAX_BYTES)?,
            reserved: PersistedLogId::read_payload(r)?,
            cuts: OriginalTransferCuts::read(OriginalTransferPhase::Verified, r)?,
        })
    }
    pub fn reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.original.append(&mut p, MAX_BYTES)?;
        Ok(p)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Head(Head),
    Pending(Box<Pending>),
    Progress(Box<progress::Progress>),
    Running(Identity),
    Retired(Head),
    Receipt(Box<history::Receipt>),
    Position(history::Position),
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Receipt(row) => receipt_key(g, &row.position.checkpoint, row.position.ordinal),
            Self::Position(row) => position_key(g, &row.query_id),
            Self::Head(h) => head_key(g, &h.identity.subject.tenant, &h.identity.name),
            Self::Pending(p) => pending_key(g, &p.request.owner.execution_id),
            Self::Progress(row) => progress_key(g, &row.identity.checkpoint),
            Self::Running(id) => running_key(g, &id.checkpoint),
            Self::Retired(h) => {
                let mut key = prefix(g, 3)?;
                key.extend(h.identity.checkpoint);
                key.extend(h.epoch.to_be_bytes());
                Ok(key)
            }
        }
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Head(h) => {
                p.push(1);
                h.append(p)
            }
            Self::Pending(t) => {
                p.push(2);
                t.append(p)
            }
            Self::Receipt(row) => {
                p.push(6);
                row.append(p)
            }
            Self::Position(row) => {
                p.push(7);
                row.append(p)
            }
            Self::Progress(row) => {
                p.push(5);
                row.append(p)
            }
            Self::Running(id) => {
                p.push(4);
                id.append(p)
            }
            Self::Retired(h) => {
                p.push(3);
                h.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            6 => Ok(Self::Receipt(Box::new(history::Receipt::read(r)?))),
            7 => Ok(Self::Position(history::Position::read(r)?)),
            1 => Ok(Self::Head(Head::read(r)?)),
            2 => Ok(Self::Pending(Box::new(Pending::read(r)?))),
            5 => Ok(Self::Progress(Box::new(progress::Progress::read(r)?))),
            4 => Ok(Self::Running(Identity::read(r)?)),
            3 => Ok(Self::Retired(Head::read(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}
