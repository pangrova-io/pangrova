// SPDX-License-Identifier: Apache-2.0
//! Initial unpublished Paimon SDK schema. This reserves the name, UUID and
//! physical root. It is not an externally committed snapshot or I/O permit.
pub use super::publication::source_head_prefix as table_prefix;
use super::{
    acl::TableIdentity,
    publication::{native_name_index_key, source_head_identity_key, DdlExecutionOwner},
    session::{hash, require_hash, SqlOwner},
};
use crate::{
    command::{framed, opaque, read_frame},
    index::Hash,
    managed::format::{ManagedFormat, ManagedFormatIdentity, NativeNameIndex},
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub const SCHEMA_TAG: u8 = 75;
pub const MAX_INITIAL_SCHEMA: usize = 48 * 1024;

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
        let mut key = generation_prefix(g)?;
        key.extend([SCHEMA_TAG, 1]);
        framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        key.extend(self.uuid);
        Ok(key)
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
    Schema(Box<PaimonDeclaration>, Vec<u8>),
    Reservation(NativeNameIndex),
}
impl PaimonCell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Declaration(d) => d.name_key(g),
            Self::Schema(d, _) => d.schema_key(g),
            Self::Reservation(i) => native_name_index_key(g, i),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Declaration(d) => {
                p.push(1);
                d.append(p)
            }
            Self::Schema(d, body) => {
                p.push(2);
                d.append(p)?;
                schema(p, body, d.schema_sha256)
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
            2 => Ok(Self::Schema(
                Box::new(PaimonDeclaration::read(r)?),
                read_frame(r, MAX_INITIAL_SCHEMA)?,
            )),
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
