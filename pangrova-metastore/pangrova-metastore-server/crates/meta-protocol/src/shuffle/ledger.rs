//! Immutable pages form a digest-addressed metadata tree. Only a fenced
//! compare-and-swap of the selected root grants access to its contents.
use super::registration::{fixed, identifier, valid_id, Digest, Owner};
use crate::{
    codec::{CodecError, Cursor},
    command::{framed, read_frame, read_text},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

pub const MAX_ALLOCATIONS: usize = 128;
pub const MAX_PAGE: usize = 8192;
pub const ACTIVE: u8 = 1;
pub const CLEANING: u8 = 2;
pub const CLEANED: u8 = 3;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Book {
    pub query: String,
    pub ids: Vec<String>,
    pub phase: u8,
    pub root: Digest,
}
impl Book {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        identifier(p, &self.query)?;
        if !(ACTIVE..=CLEANED).contains(&self.phase)
            || self.ids.is_empty()
            || self.ids.len() > MAX_ALLOCATIONS
            || self.ids.windows(2).any(|pair| pair[0] >= pair[1])
            || (self.root == [0; 32] && self.phase != ACTIVE)
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(self.phase);
        p.extend(self.root);
        p.push(self.ids.len() as u8);
        for id in &self.ids {
            if !valid_id(id) {
                return Err(CodecError::Inconsistent);
            }
            identifier(p, id)?;
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let query = read_text(r)?;
        let phase = r.u8()?;
        let root = fixed(r)?;
        let ids = (0..r.u8()?)
            .map(|_| read_text(r))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            query,
            ids,
            phase,
            root,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Page {
    pub query: String,
    pub data: Vec<u8>,
}
impl Page {
    pub fn digest(&self) -> Digest {
        Sha256::digest(&self.data).into()
    }
    pub fn children(&self) -> Result<Vec<Digest>, CodecError> {
        match self.data.split_first() {
            Some((&0, bytes)) if (1..=MAX_PAGE).contains(&bytes.len()) => Ok(Vec::new()),
            Some((&1, bytes)) if (32..=512).contains(&bytes.len()) && bytes.len() % 32 == 0 => {
                bytes
                    .chunks_exact(32)
                    .map(|b| b.try_into().map_err(|_| CodecError::Bounds))
                    .collect()
            }
            _ => Err(CodecError::Bounds),
        }
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        identifier(p, &self.query)?;
        self.children()?;
        framed(p, &self.data)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            query: read_text(r)?,
            data: read_frame(r, MAX_PAGE + 1)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Publish {
    pub query: String,
    pub expected: u64,
    pub valid_until_ms: u64,
    pub expires_ms: u64,
    pub proof_revision: Option<u64>,
    pub mode: u8,
    pub owner: Option<Owner>,
    pub root: Digest,
}
impl Publish {
    pub fn transition(&self) -> Result<(u8, u8), CodecError> {
        if (self.mode == 10) != self.proof_revision.is_some() || self.proof_revision == Some(0) {
            return Err(CodecError::Inconsistent);
        }
        match self.mode {
            1 if self.owner.is_some() => Ok((ACTIVE, ACTIVE)),
            2 if self.owner.is_some() => Ok((ACTIVE, CLEANING)),
            3 if self.owner.is_none() => Ok((ACTIVE, CLEANING)),
            4 if self.owner.is_none() => Ok((CLEANING, CLEANING)),
            5 if self.owner.is_none() => Ok((CLEANING, CLEANED)),
            6 if self.owner.is_none() => Ok((CLEANED, CLEANED)),
            7 if self.owner.is_none() => Ok((ACTIVE, ACTIVE)),
            8 if self.owner.is_some() => Ok((ACTIVE, ACTIVE)),
            10 if self.owner.is_some() => Ok((ACTIVE, ACTIVE)),
            9 if self.owner.is_some() => Ok((CLEANING, CLEANING)),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Change {
    Stage(Page),
    Publish(Publish),
}
impl Change {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Stage(page) => {
                p.push(3);
                page.append(p)
            }
            Self::Publish(v) => {
                v.transition()?;
                if v.expected == 0
                    || v.expires_ms == 0
                    || v.valid_until_ms == 0
                    || v.root == [0; 32]
                    || v.expires_ms > i64::MAX as u64
                    || v.valid_until_ms > i64::MAX as u64
                {
                    return Err(CodecError::Bounds);
                }
                p.push(4);
                identifier(p, &v.query)?;
                p.extend(v.expected.to_be_bytes());
                p.extend(v.valid_until_ms.to_be_bytes());
                p.extend(v.expires_ms.to_be_bytes());
                p.push(v.mode);
                if let Some(owner) = &v.owner {
                    if owner.query != v.query {
                        return Err(CodecError::Inconsistent);
                    }
                    owner.append(p)?;
                }
                if let Some(rev) = v.proof_revision {
                    p.extend(rev.to_be_bytes());
                }
                p.extend(v.root);
                Ok(())
            }
        }
    }
    pub(super) fn read(tag: u8, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match tag {
            3 => Ok(Self::Stage(Page::read(r)?)),
            4 => {
                let query = read_text(r)?;
                let expected = r.u64()?;
                let valid_until_ms = r.u64()?;
                let expires_ms = r.u64()?;
                let mode = r.u8()?;
                let owner = if matches!(mode, 1 | 2 | 8 | 9 | 10) {
                    Some(Owner::read(r)?)
                } else {
                    None
                };
                let proof_revision = if mode == 10 { Some(r.u64()?) } else { None };
                Ok(Self::Publish(Publish {
                    proof_revision,
                    query,
                    expected,
                    valid_until_ms,
                    expires_ms,
                    mode,
                    owner,
                    root: fixed(r)?,
                }))
            }
            _ => Err(CodecError::Kind),
        }
    }
}
