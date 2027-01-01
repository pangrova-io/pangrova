// SPDX-License-Identifier: Apache-2.0
//! Initial unpublished Paimon SDK schema. This reserves the name, UUID and
//! physical root. It is not an externally committed snapshot or I/O permit.
pub use super::publication::source_head_prefix as table_prefix;
pub mod logical_reader;
pub mod mutation;
pub mod publication;
pub mod retirement;
pub mod reader;
pub mod quality_reader;
use super::{
    acl::TableIdentity,
    publication::{native_name_index_key, source_head_identity_key, DdlExecutionOwner},
    session::{hash, require_hash, SqlOwner},
};
use crate::{
    command::{framed, opaque, read_frame},
    index::Hash,
    managed::format::{
        ManagedFormat, ManagedFormatIdentity, NativeNameIndex, PaimonReferenceRevision,
    },
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub const SCHEMA_TAG: u8 = 75;
pub const MAX_INITIAL_SCHEMA: usize = 48 * 1024;

/// A single exact retained native split. The ordinal selects a committed
/// member independently of path ordering and the storage provider's current head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonReadTarget {
    /// Exact foreground logical bucket sizes, absent on physical reads.
    pub logical_groups: Option<Vec<u16>>,
    pub quality: Option<Box<quality_reader::Task>>,
    pub authorization_revision: u64,
    pub catalog: String,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub schema: String,
    pub table: String,
    pub uuid: [u8; 16],
    pub head_revision: u64,
    pub snapshot: u64,
    pub request_sha256: Hash,
    pub members: Vec<(u32, Hash)>,
}

/// Signed, statement-local identity of an unpublished first append. No catalog-head read may substitute for this.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonAppendTarget {
    /// Same-task, current fixed-PK matched DELETE source. Never populated by an ordinary INSERT.
    /// None for a regular writer or matched DELETE; only a signed ordered MERGE has a SQL action mask.
    pub merge_actions: Option<u8>,
    pub mutation_oss:bool,
    pub mutation_read: Option<Box<PaimonReadTarget>>,
    pub cohort: Option<PaimonWriterCohort>,
    pub parent_snapshot:u64,
    pub authorization_revision: u64,
    pub catalog: String,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub schema: String,
    pub table: String,
    pub uuid: [u8; 16],
    pub schema_id: u64,
    pub reference_revision: PaimonReferenceRevision,
    pub declaration_sha256: Hash,
    pub schema_sha256: Hash,
    pub output_sha256: Hash,
    pub authorization_sha256: Hash,
}

/// Signed extension of an original ordinary append; never a PK or sequence writer grant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PaimonWriterCohort {
    pub count: u8,
    pub ordinal: u8,
    pub roster: Hash,
    pub participants: Hash,
    pub allocation: Hash,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonDeclaration {
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub uuid: [u8; 16],
    pub root: String,
    pub storage_namespace_sha256: Hash,
    pub native_namespace: Vec<u8>,
    pub fingerprint: Hash,
    pub schema_sha256: Hash,
    pub owner: String,
    pub execution_id: String,
}
impl PaimonDeclaration {
    pub fn identity(&self) -> ManagedFormatIdentity {
        ManagedFormatIdentity {
            table: self.table.clone(),
            deployment_incarnation: self.incarnation.clone(),
            deployment_revision: self.catalog_revision,
            table_uuid: self.uuid,
            table_root: self.root.clone(),
            storage_namespace_sha256: self.storage_namespace_sha256,
            native_catalog_namespace_id: self.native_namespace.clone(),
        }
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-DECLARATION-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity().append(p)?;
        let id = format!("{:032x}", u128::from_be_bytes(self.uuid));
        let suffix = format!(
            "/pg-{}-{}-{}-{}-{}",
            &id[..8],
            &id[8..12],
            &id[12..16],
            &id[16..20],
            &id[20..]
        );
        if !self.root.ends_with(&suffix) {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.fingerprint)?;
        require_hash(&self.schema_sha256)?;
        p.extend(self.fingerprint);
        p.extend(self.schema_sha256);
        crate::command::text(&self.owner)?;
        opaque(self.execution_id.as_bytes())?;
        framed(p, self.owner.as_bytes())?;
        framed(p, self.execution_id.as_bytes())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let i = ManagedFormatIdentity::read(r)?;
        Ok(Self {
            table: i.table,
            incarnation: i.deployment_incarnation,
            catalog_revision: i.deployment_revision,
            uuid: i.table_uuid,
            root: i.table_root,
            storage_namespace_sha256: i.storage_namespace_sha256,
            native_namespace: i.native_catalog_namespace_id,
            fingerprint: hash(r)?,
            schema_sha256: hash(r)?,
            owner: String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?,
            execution_id: String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::Utf8)?,
        })
    }
    pub fn schema_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        schema_key(g, self.uuid)
    }
    pub fn name_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        source_head_identity_key(g, &self.table, &self.incarnation)
    }
}
fn schema(p: &mut Vec<u8>, body: &[u8], digest: Hash) -> Result<(), CodecError> {
    if body.is_empty()
        || body.len() > MAX_INITIAL_SCHEMA
        || Hash::from(Sha256::digest(body)) != digest
    {
        return Err(CodecError::Inconsistent);
    }
    std::str::from_utf8(body).map_err(|_| CodecError::Utf8)?;
    framed(p, body)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PaimonCell {
    Declaration(Box<PaimonDeclaration>),
    Binding(Box<PaimonDeclaration>, TableIdentity),
    CurrentName(Box<PaimonDeclaration>, TableIdentity),
    HistoricalName(Box<PaimonDeclaration>, TableIdentity),
    Schema(Box<PaimonDeclaration>, Vec<u8>, PaimonReferenceRevision),
    Retired(Box<PaimonDeclaration>, u64),
    RetiredPublished(Box<PaimonDeclaration>, u64, retirement::PublishedHead),
    Reservation(NativeNameIndex),
}
impl PaimonCell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Declaration(d) => d.name_key(g),
            Self::Binding(d, name) => source_head_identity_key(g, name, &d.incarnation),
            Self::CurrentName(d, _) => retirement::current_name_key(g, d.uuid),
            Self::HistoricalName(d, name) => retirement::historical_name_key(g, d.uuid, name),
            Self::Schema(d, _, _) => d.schema_key(g),
            Self::Retired(d, _) | Self::RetiredPublished(d, _, _) => retirement::retired_key(g, d.uuid),
            Self::Reservation(i) => native_name_index_key(g, i),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Binding(d, n) | Self::CurrentName(d, n) | Self::HistoricalName(d, n) => {
                retirement::validate_name(&d.table, n)?;
                p.push(match self { Self::Binding(..) => 7, Self::CurrentName(..) => 8, _ => 9 });
                d.append(p)?;
                n.append(p)
            }
            Self::Declaration(d) => {
                p.push(1);
                d.append(p)
            }
            Self::Schema(d, body, reference) => {
                // Tag 2 carried no issued identity and cannot authorize an SDK append.
                p.push(4);
                d.append(p)?;
                if reference.sequence()?.is_none() {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(reference.0);
                schema(p, body, d.schema_sha256)
            }
            Self::RetiredPublished(d, schema_revision, head) => {
                p.push(6);
                d.append(p)?;
                revision(*schema_revision)?;
                p.extend(schema_revision.to_be_bytes());
                head.append(p, *schema_revision)
            }
            Self::Retired(d, schema_revision) => {
                p.push(5);
                d.append(p)?;
                revision(*schema_revision)?;
                p.extend(schema_revision.to_be_bytes());
                Ok(())
            }
            Self::Reservation(i) => {
                if i.format() != ManagedFormat::Paimon {
                    return Err(CodecError::Kind);
                }
                p.push(3);
                i.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Declaration(Box::new(PaimonDeclaration::read(r)?))),
            tag @ 7..=9 => {
                let d = Box::new(PaimonDeclaration::read(r)?);
                let n = TableIdentity::read(r)?;
                retirement::validate_name(&d.table, &n)?;
                Ok(match tag {
                    7 => Self::Binding(d, n),
                    8 => Self::CurrentName(d, n),
                    _ => Self::HistoricalName(d, n),
                })
            }
            4 => {
                let declaration = Box::new(PaimonDeclaration::read(r)?);
                let reference = PaimonReferenceRevision(
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                );
                if reference.sequence()?.is_none() {
                    return Err(CodecError::Inconsistent);
                }
                Ok(Self::Schema(
                    declaration,
                    read_frame(r, MAX_INITIAL_SCHEMA)?,
                    reference,
                ))
            }
            6 => {
                let declaration = Box::new(PaimonDeclaration::read(r)?);
                let schema = r.u64()?;
                let head = retirement::PublishedHead::read(r, schema)?;
                Ok(Self::RetiredPublished(declaration, schema, head))
            }
            5 => Ok(Self::Retired(Box::new(PaimonDeclaration::read(r)?), r.u64()?)),
            3 => Ok(Self::Reservation(NativeNameIndex::read(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub declaration: PaimonDeclaration,
    pub schema_json: Vec<u8>,
}
fn revision(value: u64) -> Result<(), CodecError> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

impl CreateIntent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-CREATE-OP-V17\0".to_vec();
        let query = self.owner.execution_id.as_bytes();
        opaque(query)?;
        framed(&mut bytes, query)?;
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-CREATE-DDL-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        self.actor.append(p)?;
        revision(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        let d = &self.declaration;
        if self.actor.tenant != d.table.tenant
            || self.actor.principal != d.owner
            || self.owner.execution_id != d.execution_id
        {
            return Err(CodecError::Inconsistent);
        }
        d.append(p)?;
        schema(p, &self.schema_json, d.schema_sha256)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            declaration: PaimonDeclaration::read(r)?,
            schema_json: read_frame(r, MAX_INITIAL_SCHEMA)?,
        })
    }
}

/// A single conditional schema-zero to schema-one transition. The original
/// row and all reservations remain immutable for receipts and recovery.
pub const EVOLUTION_TAG: u8 = 79;
pub fn schema_key(generation: u64, uuid: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([SCHEMA_TAG, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.extend(uuid);
    Ok(key)
}
pub fn evolution_key(generation: u64, uuid: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    if uuid == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = generation_prefix(generation)?;
    key.extend([EVOLUTION_TAG, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.extend(uuid);
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Evolution {
    pub declaration_sha256: Hash,
    pub uuid: [u8; 16],
    pub column: String,
    pub fingerprint: Hash,
    pub schema_sha256: Hash,
    pub schema_json: Vec<u8>,
}
impl Evolution {
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-PAIMON-EVOLUTION-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    pub fn require_parent(&self, d: &PaimonDeclaration) -> Result<(), CodecError> {
        if d.uuid != self.uuid
            || d.commitment()? != self.declaration_sha256
            || d.schema_sha256 == self.schema_sha256
            || d.fingerprint == self.fingerprint
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.declaration_sha256)?;
        require_hash(&self.fingerprint)?;
        require_hash(&self.schema_sha256)?;
        if self.uuid == [0; 16]
            || self.column.is_empty()
            || self.column.len() > 128
            || self.column.bytes().enumerate().any(|(i, c)| {
                !(c == b'_' || c.is_ascii_alphabetic() || i > 0 && c.is_ascii_digit())
            })
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.declaration_sha256);
        p.extend(self.uuid);
        framed(p, self.column.as_bytes())?;
        p.extend(self.fingerprint);
        p.extend(self.schema_sha256);
        schema(p, &self.schema_json, self.schema_sha256)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let d = Self {
            declaration_sha256: hash(r)?,
            uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            column: String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::Utf8)?,
            fingerprint: hash(r)?,
            schema_sha256: hash(r)?,
            schema_json: read_frame(r, MAX_INITIAL_SCHEMA)?,
        };
        d.append(&mut Vec::new())?;
        Ok(d)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AddColumnIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub table: TableIdentity,
    pub evolution: Evolution,
}
impl AddColumnIntent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-ADD-OP-V17\0".to_vec();
        let query = self.owner.execution_id.as_bytes();
        opaque(query)?;
        framed(&mut bytes, query)?;
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-PAIMON-ADD-DDL-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        self.actor.append(p)?;
        revision(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        if self.table.tenant != self.actor.tenant {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(&mut Vec::new())?;
        for v in [&self.table.catalog, &self.table.schema, &self.table.table] {
            framed(p, v.as_bytes())?;
        }
        self.evolution.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let actor = SqlOwner::read(r)?;
        let authorization_revision = r.u64()?;
        let mut name = || String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8);
        let table = TableIdentity {
            tenant: actor.tenant.clone(),
            catalog: name()?,
            schema: name()?,
            table: name()?,
        };
        Ok(Self {
            owner,
            acceptance_sha256,
            actor,
            authorization_revision,
            table,
            evolution: Evolution::read(r)?,
        })
    }
}
