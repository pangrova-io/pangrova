// SPDX-License-Identifier: Apache-2.0
//! Query-owned original positive Lance Blob version. Neither current head nor a lease timeout releases a hold.
use super::*;
use sha2::{Digest, Sha256};
pub const MAX_PER_EXECUTION: usize = 128;
const OWNER: u8 = 5;
const VERSION: u8 = 6;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub execution: String,
    pub acceptance: Hash,
    pub pin: Hash,
    pub version: u64,
    pub field: u32,
    /// Identity-only original foreground SQL preflight. Never a held root.
    pub logical_field: Option<String>,
    /// Positive historical receipt proof only; never a new reader or a read token.
    pub released: Option<(u64,Hash)>,
    /// None selects only the original held root when a pin is present.
    pub exact: Option<(u64, super::AppendExact)>,
}
pub fn selected_key(
    g: u64,
    id: &str,
    table: &TableIdentity,
    version: u64,
    field: u32,
    purpose: u8,
) -> Result<Vec<u8>, CodecError> {
    positive(version)?;
    let mut p = owner_prefix(g, id)?;
    table.append(&mut p)?;
    p.extend(version.to_be_bytes());
    p.extend(field.to_be_bytes());
    p.push(purpose);
    Ok(p)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub uuid: [u8; 16],
    pub version: u64,
    pub field: u32,
    /// 1 = exact public original cell; 2 = same statement's single retained media input.
    pub purpose: u8,
}
fn positive(n: u64) -> Result<(), CodecError> {
    if n == 0 || n > i64::MAX as u64 {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
impl Intent {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        self.actor.append(p)?;
        positive(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.table.append(p)?;
        if self.actor.tenant != self.table.tenant
            || self.uuid == [0; 16]
            || self.incarnation.len() > 128
            || !matches!(self.purpose, 1 | 2)
            || self.field > i32::MAX as u32
        {
            return Err(CodecError::Inconsistent);
        }
        opaque(self.incarnation.as_bytes())?;
        framed(p, self.incarnation.as_bytes())?;
        positive(self.catalog_revision)?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.uuid);
        positive(self.version)?;
        p.extend(self.version.to_be_bytes());
        p.extend(self.field.to_be_bytes());
        p.push(self.purpose);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let i = Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            table: TableIdentity::read(r)?,
            incarnation: String::from_utf8(read_frame(r, 128)?)
                .map_err(|_| CodecError::NonCanonical)?,
            catalog_revision: r.u64()?,
            uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            version: r.u64()?,
            field: r.u32()?,
            purpose: r.u8()?,
        };
        i.append(&mut Vec::new())?;
        Ok(i)
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-LANCE-ORIGINAL-BLOB-READER-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = b"PANGROVA-META-LANCE-ORIGINAL-BLOB-READER-OP-V17\0".to_vec();
        framed(&mut p, self.owner.execution_id.as_bytes())?;
        self.table.append(&mut p)?;
        p.extend(self.version.to_be_bytes());
        p.extend(self.field.to_be_bytes());
        p.push(self.purpose);
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = owner_prefix(g, &self.owner.execution_id)?;
        self.table.append(&mut p)?;
        p.extend(self.version.to_be_bytes());
        p.extend(self.field.to_be_bytes());
        p.push(self.purpose);
        Ok(p)
    }
}
pub fn owner_prefix(g: u64, id: &str) -> Result<Vec<u8>, CodecError> {
    if crate::state::execution_owner_scope(id)? != crate::root::directory::EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let mut p = generation_prefix(g)?;
    p.extend([super::retention::TAG, OWNER]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut p, id.as_bytes())?;
    Ok(p)
}
pub fn version_prefix(g: u64, id: [u8; 16], v: u64) -> Result<Vec<u8>, CodecError> {
    positive(v)?;
    if id == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut p = generation_prefix(g)?;
    p.extend([super::retention::TAG, VERSION]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(id);
    p.extend(v.to_be_bytes());
    Ok(p)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub intent: Intent,
    pub fingerprint: Hash,
    pub root: Hash,
    pub manifest: Hash,
    pub declaration: Hash,
    pub schema: Hash,
    pub accepted_at: u64,
}
impl Pin {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.intent.append(p)?;
        for h in [
            self.fingerprint,
            self.root,
            self.manifest,
            self.declaration,
            self.schema,
        ] {
            require_hash(&h)?;
            p.extend(h);
        }
        positive(self.accepted_at)?;
        p.extend(self.accepted_at.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let x = Self {
            intent: Intent::read(r)?,
            fingerprint: hash(r)?,
            root: hash(r)?,
            manifest: hash(r)?,
            declaration: hash(r)?,
            schema: hash(r)?,
            accepted_at: r.u64()?,
        };
        x.append(&mut Vec::new())?;
        Ok(x)
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-LANCE-ORIGINAL-BLOB-PIN-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Owner(Pin),
    Version(Pin),
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Owner(x) => x.intent.key(g),
            Self::Version(x) => {
                let mut p = version_prefix(g, x.intent.uuid, x.intent.version)?;
                p.extend(x.intent.operation_id()?);
                Ok(p)
            }
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Owner(x) => {
                p.push(1);
                x.append(p)
            }
            Self::Version(x) => {
                p.push(2);
                x.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Owner(Pin::read(r)?)),
            2 => Ok(Self::Version(Pin::read(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}
