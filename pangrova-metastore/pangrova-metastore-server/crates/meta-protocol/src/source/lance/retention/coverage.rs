// SPDX-License-Identifier: Apache-2.0
//! Completeness of the *new* Blob protocol, tracked at the actual DDL/allocation/publication cuts.
//! A missing cell is unknown; pre-existing deployments may never initialize one from their current head.
use super::*;
use crate::source::lance::Declaration;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Coverage {
    pub table: [u8; 16],
    pub declaration: Hash,
    pub declared_revision: u64,
    pub allocated: u64,
    pub accepted: u64,
}
impl Coverage {
    pub fn at_creation(d: &Declaration, revision: u64) -> Result<Self, CodecError> {
        let result = Self {
            table: d.source.table_uuid()?,
            declaration: d.declaration_sha256,
            declared_revision: revision,
            allocated: 0,
            accepted: 0,
        };
        result.append(&mut Vec::new(), revision)?;
        Ok(result)
    }
    pub fn key_for(g: u64, table: [u8; 16]) -> Result<Vec<u8>, CodecError> {
        if table == [0; 16] {
            return Err(CodecError::Bounds);
        }
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 4]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(table);
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(g, self.table)
    }
    pub fn allocated(&mut self, head: &SourceHead) -> Result<(), CodecError> {
        if self.table != head.source.table_uuid()?
            || self.accepted != head.version
            || head.ordinary.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        self.allocated = self.allocated.checked_add(1).ok_or(CodecError::Bounds)?;
        Ok(())
    }
    pub fn accepted(&mut self, head: &SourceHead) -> Result<(), CodecError> {
        if self.table != head.source.table_uuid()?
            || self.accepted != head.version
            || head.ordinary.is_some()
            || self.accepted >= self.allocated
        {
            return Err(CodecError::Inconsistent);
        }
        self.accepted = self.accepted.checked_add(1).ok_or(CodecError::Bounds)?;
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.key(1)?;
        require_hash(&self.declaration)?;
        if self.declared_revision == 0
            || self.declared_revision > revision
            || self.allocated < self.accepted
            || self.allocated > revision - self.declared_revision
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.table);
        p.extend(self.declaration);
        for v in [self.declared_revision, self.allocated, self.accepted] {
            p.extend(v.to_be_bytes())
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            declaration: hash(r)?,
            declared_revision: r.u64()?,
            allocated: r.u64()?,
            accepted: r.u64()?,
        })
    }
}
