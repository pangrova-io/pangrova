// SPDX-License-Identifier: Apache-2.0
//! A name may move. A publication continues to refer to the exact original
//! source, schema, physical root and apply revision. A move transfers the head,
//! never duplicates it. The reverse key survives a move back to the birth name.
use super::*;
use crate::source::publication::source_head_identity_key;

pub fn current_key(generation: u64, uuid: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut key = declaration_key(generation, uuid)?;
    key.push(1);
    Ok(key)
}

/// Closed interval of a previous logical name. The record revision is
/// its exclusive upper bound. This never serves as a live lookup.
pub fn previous_key(generation: u64, uuid: [u8; 16], bound_at: u64) -> Result<Vec<u8>, CodecError> {
    revision(bound_at)?;
    let mut key = current_key(generation, uuid)?;
    key.extend(bound_at.to_be_bytes());
    Ok(key)
}

/// A grant on a spelling has no physical incarnation. Keep the first
/// departure even through DROP SCHEMA, subsequent reuses or moves back.
pub fn vacated_key(generation: u64, table: &TableIdentity) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([TAG, 3]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    table.append(&mut key)?;
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Name {
    pub table: TableIdentity,
    pub incarnation: String,
    pub uuid: [u8; 16],
}

impl Name {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        source_head_identity_key(generation, &self.table, &self.incarnation)
    }

    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.incarnation.len() > 512
            || self.table.table.len() > 512
            || self.uuid == [0; 16]
            || crate::managed::iceberg::VisibleNames::reserved_table(&self.table.table)
        {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(p)?;
        crate::command::text(&self.incarnation)?;
        framed(p, self.incarnation.as_bytes())?;
        p.extend(self.uuid);
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: TableIdentity::read(r)?,
            incarnation: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            uuid: crate::source::session::id(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Current {
    pub name: Name,
    pub published: u64,
    pub head: SourceHead,
}

impl Current {
    pub fn commitment(&self, declaration: Hash, bound_at: u64) -> Result<Hash, CodecError> {
        revision(bound_at)?;
        require_hash(&declaration)?;
        let mut p = b"PANGROVA-LANCE-NAME-BINDING-V17\0".to_vec();
        p.extend(declaration);
        framed(&mut p, self.name.table.table.as_bytes())?;
        p.extend(bound_at.to_be_bytes());
        Ok(Sha256::digest(p).into())
    }

    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let src = &self.head.source;
        if src.table.tenant != self.name.table.tenant
            || src.table.catalog != self.name.table.catalog
            || src.table.schema != self.name.table.schema
            || src.table_uuid()? != self.name.uuid
            || src.deployment_incarnation != self.name.incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        self.name.append(p)?;
        revision(self.published)?;
        p.extend(self.published.to_be_bytes());
        self.head.append(p)
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: Name::read(r)?,
            published: r.u64()?,
            head: SourceHead::read(r)?,
        })
    }
}
