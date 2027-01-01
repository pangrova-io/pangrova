// SPDX-License-Identifier: Apache-2.0
//! Bounded CDC consumer leases under the selected source authority.
use crate::{
    command::{framed, read_frame, InstantValue},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    state::{generation_prefix, plus_millis},
    storage::{CodecError, Cursor},
};
pub type Id = [u8; 16];
fn text(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.trim().is_empty() || s.len() > 1024 || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::NonCanonical)
}
fn bytes<const N: usize>(r: &mut Cursor<'_>) -> Result<[u8; N], CodecError> {
    r.take(N)?.try_into().map_err(|_| CodecError::Truncated)
}
pub fn key(g: u64, id: &Id) -> Result<Vec<u8>, CodecError> {
    if *id == [0; 16] {
        return Err(CodecError::Bounds);
    }
    let mut k = generation_prefix(g)?;
    k.extend([71, 1]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    k.extend(id);
    Ok(k)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Registration {
    pub consumer: String,
    pub concurrent: u32,
    pub pending_bytes: u64,
}
impl Registration {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=i32::MAX as u32).contains(&self.concurrent)
            || !(1..=i64::MAX as u64).contains(&self.pending_bytes)
        {
            return Err(CodecError::Bounds);
        }
        text(p, &self.consumer)?;
        p.extend(self.concurrent.to_be_bytes());
        p.extend(self.pending_bytes.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            consumer: string(r)?,
            concurrent: u32::from_be_bytes(bytes(r)?),
            pending_bytes: r.u64()?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Consumer {
    pub tenant: String,
    pub principal: String,
    pub stream_id: Id,
}
impl Consumer {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        text(p, &self.tenant)?;
        text(p, &self.principal)?;
        if self.stream_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.stream_id);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: string(r)?,
            principal: string(r)?,
            stream_id: bytes(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub certificate: [u8; 32],
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub owner: Consumer,
    pub registration: Option<Registration>,
}
impl Intent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.certificate == [0; 32] || !(1..=i64::MAX as u64).contains(&self.enrollment) {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        text(p, &self.coordinator)?;
        text(p, &self.incarnation)?;
        self.owner.append(p)?;
        p.push(u8::from(self.registration.is_some()));
        if let Some(row) = &self.registration {
            row.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            certificate: bytes(r)?,
            enrollment: r.u64()?,
            coordinator: string(r)?,
            incarnation: string(r)?,
            owner: Consumer::read(r)?,
            registration: match r.u8()? {
                0 => None,
                1 => Some(Registration::read(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lease {
    pub owner: Consumer,
    pub registration: Registration,
    pub created: InstantValue,
    pub renewed: InstantValue,
}
impl Lease {
    pub fn expires(&self) -> Result<InstantValue, CodecError> {
        plus_millis(self.renewed, 90_000)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        self.registration.append(p)?;
        self.created.validate()?;
        self.renewed.validate()?;
        self.expires()?;
        if self.created > self.renewed {
            return Err(CodecError::Inconsistent);
        }
        self.created.append(p);
        self.renewed.append(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: Consumer::read(r)?,
            registration: Registration::read(r)?,
            created: InstantValue::read(r)?,
            renewed: InstantValue::read(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Outcome {
    pub stream_id: Id,
    pub registered: bool,
    pub observed: InstantValue,
}
impl Outcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.stream_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        self.observed.validate()?;
        plus_millis(self.observed, 90_000)?;
        p.extend(self.stream_id);
        p.push(u8::from(self.registered));
        self.observed.append(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            stream_id: bytes(r)?,
            registered: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Kind),
            },
            observed: InstantValue::read(r)?,
        })
    }
}
