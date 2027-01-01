// SPDX-License-Identifier: Apache-2.0
//! Both views require the one original signed CREATE. A logical read has no physical authority.
use super::{digest, input::Capture, Hash};
use crate::{
    command::{framed, read_frame},
    source::{
        acl::TableIdentity,
        publication::DdlExecutionOwner,
        session::{hash, require_hash, SqlOwner},
    },
    storage::{CodecError, Cursor},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Seed {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub actor: SqlOwner,
    pub revision: u64,
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub index: String,
    pub version: u64,
}
fn string(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, max)?).map_err(|_| CodecError::Utf8)
}
impl Seed {
    pub fn from_capture(c: &Capture) -> Self {
        Self {
            owner: c.owner.clone(),
            acceptance: c.acceptance,
            actor: c.actor.clone(),
            revision: c.authorization_revision,
            table: c.source.table.clone(),
            incarnation: c.source.deployment_incarnation.clone(),
            catalog_revision: c.source.deployment_revision,
            index: c.index.clone(),
            version: c.version,
        }
    }
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = b"LOB0".to_vec();
        self.owner.append(&mut out)?;
        require_hash(&self.acceptance)?;
        out.extend(self.acceptance);
        self.actor.append(&mut out)?;
        self.table.append(&mut out)?;
        if self.actor.tenant != self.table.tenant
            || !(1..=i64::MAX as u64).contains(&self.revision)
            || !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || !(1..=256).contains(&self.version)
            || self.incarnation.is_empty()
            || self.incarnation.len() > 512
            || self.incarnation == "*"
            || self.incarnation.chars().any(char::is_control)
            || self.index.is_empty()
            || self.index.len() > 256
            || !self
                .index
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(CodecError::Bounds);
        }
        out.extend(self.revision.to_be_bytes());
        framed(&mut out, self.incarnation.as_bytes())?;
        out.extend(self.catalog_revision.to_be_bytes());
        framed(&mut out, self.index.as_bytes())?;
        out.extend(self.version.to_be_bytes());
        if out.len() > 16 * 1024 {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > 16 * 1024 {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        if r.take(4)? != b"LOB0" {
            return Err(CodecError::Kind);
        }
        let v = Self {
            owner: DdlExecutionOwner::read(&mut r)?,
            acceptance: hash(&mut r)?,
            actor: SqlOwner::read(&mut r)?,
            table: TableIdentity::read(&mut r)?,
            revision: r.u64()?,
            incarnation: string(&mut r, 512)?,
            catalog_revision: r.u64()?,
            index: string(&mut r, 256)?,
            version: r.u64()?,
        };
        r.finish()?;
        if v.canonical()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut b = b"PANGROVA-META-LANCE-OSS-BTREE-ORIGINAL-LOGICAL-DDL-V1\0".to_vec();
        b.extend(self.canonical()?);
        Ok(digest(&b))
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Selection {
    Logical(Seed),
    Pinned(Capture),
}
impl Selection {
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.starts_with(b"LOB0") {
            Seed::decode(raw).map(Self::Logical)
        } else if raw.starts_with(b"LOB1") {
            Capture::decode(raw).map(Self::Pinned)
        } else {
            Err(CodecError::Kind)
        }
    }
    pub fn by_name(&self) -> bool {
        matches!(self, Self::Logical(_))
    }
    pub fn seed(&self) -> Seed {
        match self {
            Self::Logical(s) => s.clone(),
            Self::Pinned(c) => Seed::from_capture(c),
        }
    }
    pub fn physical(&self) -> Option<&Capture> {
        match self {
            Self::Pinned(c) => Some(c),
            Self::Logical(_) => None,
        }
    }
}
