// SPDX-License-Identifier: Apache-2.0
//! Format-owned preparation and retained publication. Published versions and
//! objects share the same indexes as SQL INSERT without fabricating SQL ownership.
use super::objects::Claim;
use super::*;
use crate::{
    managed::format::PaimonReferenceRevision,
    source::paimon::publication::{self as model, Commit},
};

type Result<T> = std::result::Result<T, CodecError>;

pub const ABANDONED: &str = "RETIRED_BEFORE_METADATA_SUBMISSION";

pub fn retirement_key(g:u64,id:&PageId)->Result<Vec<u8>>{
    if id.ordinal!=0{return Err(CodecError::Bounds);}
    let mut p=generation_prefix(g)?;
    p.extend([TAG,1]);framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;p.push(12);id.append(&mut p)?;Ok(p)
}

/// Request parts are addressed only through the original table run. Part zero
/// is the sealed membership, and parts 1..=86 hold the exact SDK bytes.
pub fn part_key(g: u64, id: &PageId, part: u32) -> Result<Vec<u8>> {
    if id.ordinal != 0 || part > 86 {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.push(7);
    id.append(&mut p)?;
    p.extend(part.to_be_bytes());
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Evidence {
    Chunk(u32, Vec<u8>),
    Seal(Commit),
    Publish(Hash),
    Skip,
    Abandon,
    Retired(i64, Claim),
    Object(ImmutableObjectRef),
    Accepted(Commit, PaimonReferenceRevision),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub id: PageId,
    pub fingerprint: Hash,
    pub parent_snapshot: u64,
    pub value: Evidence,
}

impl Record {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        match &self.value {
            Evidence::Chunk(n, _) => part_key(g, &self.id, *n),
            Evidence::Seal(_) => part_key(g, &self.id, 0),
            Evidence::Retired(..) => retirement_key(g,&self.id),
            Evidence::Object(o) => {
                model::slot_key(g, &model::slot_id(o.scope_sha256, &o.object_key))
            }
            Evidence::Accepted(..) => model::version_key(
                g,
                &self.id.table,
                self.parent_snapshot
                    .checked_add(1)
                    .ok_or(CodecError::Bounds)?,
            ),
            _ => Err(CodecError::Kind),
        }
    }

    pub fn digest(&self) -> Result<Hash> {
        let mut bytes = b"PANGROVA-META-PAIMON-COMPACTION-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(sha256(&bytes))
    }

    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.id.ordinal != 0
            || self.parent_snapshot == 0
            || self.parent_snapshot >= i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        self.id.append(p)?;
        require_hash(&self.fingerprint)?;
        p.extend(self.fingerprint);
        p.extend(self.parent_snapshot.to_be_bytes());
        match &self.value {
            Evidence::Chunk(n, data) => {
                if !(1..=86).contains(n) || data.is_empty() || data.len() > model::CHUNK {
                    return Err(CodecError::Bounds);
                }
                p.push(1);
                p.extend(n.to_be_bytes());
                framed(p, data)?;
            }
            Evidence::Seal(commit) | Evidence::Accepted(commit, _) => {
                if commit.parent_snapshot != self.parent_snapshot || commit.membership.is_none() {
                    return Err(CodecError::Inconsistent);
                }
                if let Evidence::Accepted(_, reference) = &self.value {
                    if reference.sequence()? <= commit.parent.sequence()? {
                        return Err(CodecError::Inconsistent);
                    }
                    p.push(6);
                    p.extend(reference.0);
                } else {
                    p.push(2)
                }
                commit.append(p)?;
            }
            Evidence::Publish(digest) => {
                require_hash(digest)?;
                p.push(3);
                p.extend(digest);
            }
            Evidence::Skip => p.push(4),
            Evidence::Abandon => p.push(7),
            Evidence::Retired(fence,claim) => {
                if *fence<=0 {return Err(CodecError::Bounds);}
                p.push(8);p.extend(fence.to_be_bytes());Claim::append(p,Some(*claim),&self.id)?;
            }
            Evidence::Object(o) => {
                p.push(5);
                o.append(p, i64::MAX as u64)?;
            }
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let id = PageId::read(r)?;
        let fingerprint = hash(r)?;
        let parent_snapshot = r.u64()?;
        let value = match r.u8()? {
            1 => Evidence::Chunk(
                r.u32()?,
                crate::command::read_frame(r, model::CHUNK)?.to_vec(),
            ),
            2 => Evidence::Seal(Commit::read(r, false, parent_snapshot)?),
            3 => Evidence::Publish(hash(r)?),
            4 => Evidence::Skip,
            7 => Evidence::Abandon,
            8 => Evidence::Retired(r.u64()? as i64,Claim::read(r)?.ok_or(CodecError::Kind)?),
            5 => Evidence::Object(ImmutableObjectRef::read(r, i64::MAX as u64)?),
            6 => {
                let reference = PaimonReferenceRevision(
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                );
                Evidence::Accepted(Commit::read(r, false, parent_snapshot)?, reference)
            }
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            id,
            fingerprint,
            parent_snapshot,
            value,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub record: Record,
    pub claim: Option<Claim>,
}
impl Intent {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if matches!(
            self.record.value,
            Evidence::Object(_) | Evidence::Accepted(..) | Evidence::Retired(..)
        ) {
            return Err(CodecError::Kind);
        }
        if matches!(self.record.value,Evidence::Abandon) && self.claim.is_none(){return Err(CodecError::Kind);}
        self.record.append(p)?;
        Claim::append(p, self.claim, &self.record.id)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            record: Record::read(r)?,
            claim: Claim::read(r)?,
        })
    }
}
