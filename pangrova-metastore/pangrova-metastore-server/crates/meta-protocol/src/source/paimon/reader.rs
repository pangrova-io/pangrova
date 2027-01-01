// SPDX-License-Identifier: Apache-2.0
//! An ordinary query holds a real accepted Paimon version, not a Training Dataset lease.
//! No SDK manifests, provider credentials, or mutable head are stored in a reader row.
use super::*;
use crate::managed::iceberg::VisibleNames;

pub const MAX_PER_EXECUTION: usize = 128;
const OWNER_KEY: u8 = 6;
const VERSION_KEY: u8 = 7;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub uuid: [u8; 16],
    pub snapshot: u64,
}
impl ReaderIntent {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        self.actor.append(p)?;
        revision(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.table.append(p)?;
        if self.actor.tenant != self.table.tenant
            || self.table.schema.eq_ignore_ascii_case(VisibleNames::RESERVED)
            || VisibleNames::reserved_table(&self.table.table)
            || self.uuid == [0; 16]
        {
            return Err(CodecError::Inconsistent);
        }
        if self.incarnation.len() > 128 { return Err(CodecError::Bounds); }
        opaque(self.incarnation.as_bytes())?;
        framed(p, self.incarnation.as_bytes())?;
        revision(self.catalog_revision)?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.uuid);
        revision(self.snapshot)?;
        p.extend(self.snapshot.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            table: TableIdentity::read(r)?,
            incarnation: String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::NonCanonical)?,
            catalog_revision: r.u64()?,
            uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            snapshot: r.u64()?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }

    pub fn decode(body: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(body);
        let value = Self::read(&mut r)?;
        r.finish()?;
        Ok(value)
    }

    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-READER-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    // A retry for the original query/name/snapshot cannot mint another claim for a changed UUID or ACL.
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = b"PANGROVA-META-PAIMON-READER-OP-V17\0".to_vec();
        framed(&mut p, self.owner.execution_id.as_bytes())?;
        self.table.append(&mut p)?;
        p.extend(self.snapshot.to_be_bytes());
        Ok(Sha256::digest(p).to_vec())
    }

    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (RootActorRole::Coordinator, self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision))
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        owner_key(g, &self.owner.execution_id, &self.table, self.snapshot)
    }
}

pub fn owner_key(g: u64, execution: &str, table: &TableIdentity, snapshot: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = owner_prefix(g, execution)?;
    table.append(&mut k)?;
    revision(snapshot)?;
    k.extend(snapshot.to_be_bytes());
    Ok(k)
}

pub fn owner_prefix(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    if crate::state::execution_owner_scope(execution)? != crate::root::directory::EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let mut k = publication::key(g, OWNER_KEY, &[])?;
    framed(&mut k, execution.as_bytes())?;
    Ok(k)
}

pub fn version_prefix(g: u64, uuid: [u8; 16], snapshot: u64) -> Result<Vec<u8>, CodecError> {
    if uuid == [0; 16] { return Err(CodecError::Inconsistent); }
    revision(snapshot)?;
    let mut k = publication::key(g, VERSION_KEY, &uuid)?;
    k.extend(snapshot.to_be_bytes());
    Ok(k)
}

/// The selected accepted native object generation is derived at Apply, never supplied by the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub intent: ReaderIntent,
    pub head_revision: u64,
    pub reference: PaimonReferenceRevision,
    pub request_sha256: Hash,
    pub membership_sha256: Hash,
    pub declaration_sha256: Hash,
    pub schema_sha256: Hash,
}

impl Pin {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.intent.append(p)?;
        revision(self.head_revision)?;
        if self.reference.sequence()?.is_none() { return Err(CodecError::Inconsistent); }
        p.extend(self.head_revision.to_be_bytes());
        p.extend(self.reference.0);
        for hash in [self.request_sha256, self.membership_sha256, self.declaration_sha256, self.schema_sha256] {
            require_hash(&hash)?;
            p.extend(hash);
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            intent: ReaderIntent::read(r)?, head_revision: r.u64()?,
            reference: PaimonReferenceRevision(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?),
            request_sha256: hash(r)?, membership_sha256: hash(r)?, declaration_sha256: hash(r)?, schema_sha256: hash(r)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }

    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-QUERY-PIN-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}

/// Both compact rows must be installed and removed in the same Raft Apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Owner(Pin),
    Version(Pin),
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Owner(p) => p.intent.key(g),
            Self::Version(p) => {
                let mut k = version_prefix(g, p.intent.uuid, p.intent.snapshot)?;
                k.extend(p.intent.operation_id()?);
                Ok(k)
            }
        }
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Owner(v) => { p.push(1); v.append(p) }
            Self::Version(v) => { p.push(2); v.append(p) }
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
