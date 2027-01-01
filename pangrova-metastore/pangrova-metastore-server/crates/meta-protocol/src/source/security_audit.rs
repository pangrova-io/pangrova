// SPDX-License-Identifier: Apache-2.0
//! Immutable deployment security events. Only a currently leased Coordinator
//! may append or inspect them. A read is never an end-user access grant.
use crate::{
    command::{framed, read_frame, InstantValue},
    index::Hash,
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::session::{hash, require_hash},
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub const AUDIT_TAG: u8 = 72;
pub const MAX_EVENT: usize = 48 * 1024;
pub const MAX_PAGE: usize = 8;

fn label(p: &mut Vec<u8>, v: &str, max: usize) -> Result<(), CodecError> {
    if v.trim().is_empty() || v.contains('\0') || v.len() > max {
        return Err(CodecError::Bounds);
    }
    framed(p, v.as_bytes())
}
fn string(r: &mut Cursor<'_>, bound: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, bound)?).map_err(|_| CodecError::Utf8)
}
fn prefix(generation: u64, family: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([AUDIT_TAG, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.push(family);
    Ok(key)
}
pub fn primary_key(generation: u64, id: &str) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(generation, 1)?;
    label(&mut key, id, 256)?;
    Ok(key)
}
pub fn ordered_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    prefix(generation, 2)
}
pub fn order_time(at: InstantValue) -> Result<Vec<u8>, CodecError> {
    at.validate()?;
    // Flip the sign bit before inverting so epochs before 1970 retain order.
    let mut key = (!(at.epoch_second as u64 ^ (1 << 63)))
        .to_be_bytes()
        .to_vec();
    key.extend((!at.nano).to_be_bytes());
    Ok(key)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventHeader {
    pub id: String,
    pub at: InstantValue,
    pub event_type: String,
    pub principal: Option<String>,
}
impl EventHeader {
    pub fn cursor(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = order_time(self.at)?;
        label(&mut p, &self.id, 256)?;
        Ok(p)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        label(p, &self.id, 256)?;
        self.at.validate()?;
        self.at.append(p);
        label(p, &self.event_type, 96)?;
        p.push(self.principal.is_some().into());
        if let Some(value) = &self.principal {
            label(p, value, 1024)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            id: string(r, 256)?,
            at: InstantValue::read(r)?,
            event_type: string(r, 96)?,
            principal: match r.u8()? {
                0 => None,
                1 => Some(string(r, 1024)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub header: EventHeader,
    pub body: Vec<u8>,
}
impl Event {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.header.append(p)?;
        if self.body.is_empty() || self.body.len() > MAX_EVENT {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.body)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            header: EventHeader::read(r)?,
            body: read_frame(r, MAX_EVENT)?,
        })
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-SECURITY-AUDIT-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuditCell {
    Event(Event),
    Order(EventHeader),
}
impl AuditCell {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Event(e) => primary_key(generation, &e.header.id),
            Self::Order(h) => {
                let mut p = ordered_prefix(generation)?;
                p.extend(h.cursor()?);
                Ok(p)
            }
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Event(e) => {
                p.push(1);
                e.append(p)
            }
            Self::Order(h) => {
                p.push(2);
                h.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Event(Event::read(r)?)),
            2 => Ok(Self::Order(EventHeader::read(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuditIntent {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
    pub event: Event,
}
impl AuditIntent {
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.certificate_sha256,
            Some(self.enrollment_revision),
        )
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate_sha256)?;
        if self.enrollment_revision == 0 || self.enrollment_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        self.event.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
            event: Event::read(r)?,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct AuditQuery {
    pub principal: Option<String>,
    pub event_type: Option<String>,
    pub from: Option<InstantValue>,
    pub through: Option<InstantValue>,
    pub limit: usize,
    pub at_revision: u64,
    pub after: Vec<u8>,
}
impl AuditQuery {
    pub fn valid(&self) -> bool {
        (1..=MAX_PAGE).contains(&self.limit)
            && self
                .principal
                .as_ref()
                .is_none_or(|s| !s.is_empty() && s.len() <= 1024)
            && self
                .event_type
                .as_ref()
                .is_none_or(|s| !s.is_empty() && s.len() <= 96)
            && self.from.zip(self.through).is_none_or(|(lo, hi)| lo <= hi)
            && ((self.after.is_empty() && self.at_revision == 0)
                || ((15..=270).contains(&self.after.len()) && self.at_revision > 0))
    }
    pub fn matches(&self, h: &EventHeader) -> bool {
        self.principal
            .as_ref()
            .is_none_or(|v| h.principal.as_ref() == Some(v))
            && self.event_type.as_ref().is_none_or(|v| &h.event_type == v)
            && self.from.is_none_or(|v| h.at >= v)
            && self.through.is_none_or(|v| h.at <= v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn event_order_is_newest_first_with_distinct_ties_and_stable_identity() {
        let row = |id: &str, epoch_second, nano| EventHeader {
            id: id.into(),
            at: InstantValue { epoch_second, nano },
            event_type: "ACCESS_DENIED".into(),
            principal: Some("测试".into()),
        };
        let a = row("a", 0, 0);
        let b = row("b", 0, 0);
        let c = row("c", -1, 999_999_999);
        assert!(a.cursor().unwrap() < b.cursor().unwrap());
        assert!(b.cursor().unwrap() < c.cursor().unwrap());
        assert!(row("d", 0, 1).cursor().unwrap() < a.cursor().unwrap());
        let event = Event {
            header: a.clone(),
            body: vec![1, 2, 3],
        };
        let value = AuditCell::Event(event.clone());
        let index = AuditCell::Order(a);
        assert_ne!(value.key(1), index.key(1));
        for cell in [value, index] {
            let mut p = Vec::new();
            cell.append(&mut p).unwrap();
            let mut r = Cursor::new(&p);
            assert_eq!(cell, AuditCell::read(&mut r).unwrap());
            r.finish().unwrap();
        }
        let mut other = event.clone();
        other.body[0] ^= 1;
        assert_ne!(event.digest(), other.digest());
    }
}
