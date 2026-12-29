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
pub struct Pending {
    pub request: Request,
    pub draft: Draft,
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
}
impl Pending {
    pub fn advance(
        &mut self,
        act: &OriginalAction,
        digest: Hash,
        cut: PersistedLogId,
    ) -> Result<(), CodecError> {
        let (phase, cuts) = self.phase.advance_original(
            self.cuts,
            act,
            digest,
            cut,
            &self.draft.target,
            MAX_BYTES,
        )?;
        cuts.require_reservation(self.reserved, cut)?;
        self.phase = phase;
        self.cuts = cuts;
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.request.append(p)?;
        self.draft.append(p, &self.request)?;
        self.reserved.append_payload(p);
        self.phase.append(p, &self.draft.target, MAX_BYTES)?;
        self.cuts.append(self.phase.chronology(), p)?;
        self.cuts.require_reservation(
            self.reserved,
            self.cuts
                .verified_cut()
                .or(self.cuts.ack_cut())
                .or(self.cuts.start_cut())
                .unwrap_or(self.reserved),
        )
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let request = Request::read(r)?;
        let draft = Draft::read(r)?;
        let reserved = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_BYTES)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        Ok(Self {
            request,
            draft,
            reserved,
            phase,
            cuts,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Head(Head),
    Pending(Box<Pending>),
    Running(Identity),
    Retired(Head),
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Head(h) => head_key(g, &h.identity.subject.tenant, &h.identity.name),
            Self::Pending(p) => pending_key(g, &p.request.owner.execution_id),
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
            1 => Ok(Self::Head(Head::read(r)?)),
            2 => Ok(Self::Pending(Box::new(Pending::read(r)?))),
            4 => Ok(Self::Running(Identity::read(r)?)),
            3 => Ok(Self::Retired(Head::read(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}
