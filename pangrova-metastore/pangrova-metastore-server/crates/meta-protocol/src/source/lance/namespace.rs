// SPDX-License-Identifier: Apache-2.0
//! Namespace generation and conditional DDL. SourceHead is the sole current name index.
use super::*;
use crate::command::text;

pub const TAG: u8 = 115;
const NAME_BYTES: usize = 512;

fn field(out: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    text(value)?;
    if value.len() > NAME_BYTES || value == "*" || value.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(out, value.as_bytes())
}

fn read_field(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let v = String::from_utf8(read_frame(r, NAME_BYTES)?).map_err(|_| CodecError::Utf8)?;
    field(&mut Vec::new(), &v)?;
    Ok(v)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Name {
    pub tenant: String,
    pub catalog: String,
    pub incarnation: String,
    pub schema: String,
}
impl Name {
    pub fn for_source(source: &SourceIdentity) -> Self {
        Self {
            tenant: source.table.tenant.clone(),
            catalog: source.table.catalog.clone(),
            incarnation: source.deployment_incarnation.clone(),
            schema: source.table.schema.clone(),
        }
    }

    pub fn prefix(
        generation: u64,
        tenant: &str,
        catalog: &str,
        incarnation: &str,
    ) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(generation)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        Self::deployment(&mut p, tenant, catalog, incarnation)?;
        Ok(p)
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Self::prefix(generation, &self.tenant, &self.catalog, &self.incarnation)?;
        self.append_schema(&mut p)?;
        Ok(p)
    }

    fn deployment(
        p: &mut Vec<u8>,
        tenant: &str,
        catalog: &str,
        incarnation: &str,
    ) -> Result<(), CodecError> {
        field(p, tenant)?;
        field(p, catalog)?;
        field(p, incarnation)
    }

    fn append_schema(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.schema == crate::managed::iceberg::VisibleNames::RESERVED {
            return Err(CodecError::Inconsistent);
        }
        field(p, &self.schema)
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        Self::deployment(p, &self.tenant, &self.catalog, &self.incarnation)?;
        self.append_schema(p)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: read_field(r)?,
            catalog: read_field(r)?,
            incarnation: read_field(r)?,
            schema: read_field(r)?,
        })
    }
}

/// Retain the last generation across DROP, so a delayed CREATE cannot replace a later schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Namespace {
    pub name: Name,
    pub generation: u64,
    pub live: bool,
}
impl Namespace {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.name.append(p)?;
        revision(self.generation)?;
        p.extend(self.generation.to_be_bytes());
        p.push(u8::from(self.live));
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: Name::read(r)?,
            generation: r.u64()?,
            live: match r.u8()? {
                1 => true,
                0 => false,
                _ => return Err(CodecError::NonCanonical),
            },
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Change {
    Create,
    Drop,
    DropEmpty { table: String, uuid: [u8; 16], declaration: Hash },
    Rename { table: String, uuid: [u8; 16], declaration: Hash, version: u64,
        head: Option<Hash>, schema: String, target: String },
    DropPublished { table: String, uuid: [u8; 16], declaration: Hash, version: u64, head: Hash },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub name: Name,
    pub catalog_revision: u64,
    pub expected: u64,
    pub change: Change,
}
impl Intent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-LANCE-NAMESPACE-OP-V17\0".to_vec();
        let id = self.owner.execution_id.as_bytes();
        opaque(id)?;
        framed(&mut p, id)?;
        Ok(Sha256::digest(p).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-LANCE-NAMESPACE-DDL-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (RootActorRole::Coordinator, self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision))
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        self.actor.append(p)?;
        revision(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.name.append(p)?;
        revision(self.catalog_revision)?;
        p.extend(self.catalog_revision.to_be_bytes());
        if self.name.tenant != self.actor.tenant || self.expected > i64::MAX as u64
            || self.expected == 0 && self.change != Change::Create
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.expected.to_be_bytes());
        match &self.change {
            Change::Create => p.push(1),
            Change::Drop => p.push(2),
            Change::DropEmpty {table, uuid, declaration}
            | Change::DropPublished {table, uuid, declaration, ..}
            | Change::Rename {table, uuid, declaration, ..} => {
                if *uuid == [0; 16] || crate::managed::iceberg::VisibleNames::reserved_table(table) {
                    return Err(CodecError::Inconsistent);
                }
                require_hash(declaration)?;
                p.push(match &self.change {
                    Change::DropEmpty { .. } => 3,
                    Change::DropPublished { .. } => 6,
                    Change::Rename { .. } => 7,
                    _ => return Err(CodecError::Kind),
                });
                field(p, table)?;
                p.extend(uuid);
                p.extend(declaration);
                if let Change::DropPublished { version, head, .. } = &self.change {
                    revision(*version)?;
                    require_hash(head)?;
                    p.extend(version.to_be_bytes());
                    p.extend(head);
                }
                if let Change::Rename { version, head, schema, target, .. } = &self.change {
                    if *version > i64::MAX as u64 || (*version > 0) != head.is_some()
                        || schema != &self.name.schema || target == table
                        || crate::managed::iceberg::VisibleNames::reserved_table(target)
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    p.extend(version.to_be_bytes());
                    if let Some(digest) = head {
                        require_hash(digest)?;
                        p.extend(digest);
                    }
                    field(p, schema)?;
                    field(p, target)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            name: Name::read(r)?,
            catalog_revision: r.u64()?,
            expected: r.u64()?,
            change: match r.u8()? {
                1 => Change::Create,
                2 => Change::Drop,
                3 => Change::DropEmpty {
                    table: read_field(r)?,
                    uuid: crate::source::session::id(r)?,
                    declaration: hash(r)?,
                },
                7 => {
                    let table = read_field(r)?;
                    let uuid = crate::source::session::id(r)?;
                    let declaration = hash(r)?;
                    let version = r.u64()?;
                    let head = if version > 0 { Some(hash(r)?) } else { None };
                    Change::Rename { table, uuid, declaration, version, head,
                        schema: read_field(r)?, target: read_field(r)? }
                }
                6 => Change::DropPublished {
                    table: read_field(r)?,
                    uuid: crate::source::session::id(r)?,
                    declaration: hash(r)?,
                    version: r.u64()?,
                    head: hash(r)?,
                },
                _ => return Err(CodecError::NonCanonical),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::SourceCell;

    #[test]
    fn generation_survives_a_drop_and_exact_names_remain_distinct() {
        let name = Name {
            tenant: "a".into(), catalog: "lake".into(), incarnation: "c1".into(), schema: "Exact".into(),
        };
        let other = Name {schema:"exact".into(), ..name.clone()};
        let key = name.key(2).unwrap();
        let prefix = Name::prefix(2, "a", "lake", "c1").unwrap();
        assert!(key.starts_with(&prefix));
        assert!(other.key(2).unwrap().starts_with(&prefix));
        assert_ne!(key, other.key(2).unwrap());
        for foreign in [
            Name::prefix(3, "a", "lake", "c1"),
            Name::prefix(2, "ab", "lake", "c1"),
            Name::prefix(2, "a", "lake2", "c1"),
            Name::prefix(2, "a", "lake", "c12"),
        ] {
            assert!(!key.starts_with(&foreign.unwrap()));
        }
        let mut row = Namespace {name, generation: 3, live:false};
        let cell = SourceCell::LanceNamespace(Box::new(row.clone()));
        assert_eq!(SourceCell::decode(&cell.encode(5).unwrap()).unwrap(), (5, cell));
        row.generation = 0;
        assert!(SourceCell::LanceNamespace(Box::new(row)).encode(5).is_err());
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lookup {
    pub selected: Query,
    pub change: Purpose,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Purpose {
    CreateSchema,
    DropSchema,
    RenameTable,
    DropEmptyTable,
    DropTable,
    CreateTable,
    DescribeTable,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Observed {
    pub valid_through: InstantValue,
    pub generation: u64,
    pub live: bool,
    pub table: Option<Binding>,
    pub description: Option<Description>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    pub uuid: [u8; 16],
    pub declaration: Hash,
    pub version: u64,
    pub head_sha256: Option<Hash>,
}

/// This commitment is opaque to the SQL client. It covers the exact publication,
/// its original apply revision, storage scope, row count and immutable members.
pub fn head_sha256(head: &SourceHead, published: u64) -> Result<Hash, CodecError> {
    revision(published)?;
    revision(head.version)?;
    let mut p = b"PANGROVA-META-LANCE-DROP-HEAD-V17\0".to_vec();
    p.extend(published.to_be_bytes());
    head.append(&mut p)?;
    Ok(Sha256::digest(p).into())
}

/// Only the column declaration is returned. The handle, storage location and properties stay private.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Description {
    pub columns: Vec<u8>,
    pub digest: Hash,
}

impl Description {
    pub fn project(d: &Declaration) -> Result<Self, CodecError> {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use serde::{Deserialize, Serialize};

        #[derive(Deserialize)]
        struct Table {
            schema: String,
            table: String,
        }
        #[derive(Deserialize, Serialize)]
        #[serde(deny_unknown_fields)]
        struct Column {
            name: String,
            #[serde(rename = "type")]
            kind: String,
            signature: Signature,
        }
        #[derive(Deserialize, Serialize)]
        #[serde(deny_unknown_fields)]
        struct Signature {
            base: String,
            parameters: Vec<Parameter>,
        }
        #[derive(Deserialize, Serialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Parameter {
            long_value: Option<i64>,
            type_signature: Option<Signature>,
            field_name: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Document {
            catalog: String,
            tenant_id: String,
            table: Table,
            table_id: String,
            dataset_uri: String,
            schema_fence: String,
            version: u64,
            revision: u64,
            row_count: u64,
            columns: Vec<Column>,
        }
        if d.document.len() > MAX_DECLARATION || Hash::from(Sha256::digest(&d.document)) != d.declaration_sha256 {
            return Err(CodecError::Inconsistent);
        }
        let doc: Document = serde_json::from_slice(&d.document).map_err(|_| CodecError::Inconsistent)?;
        let id = &d.source;
        if doc.catalog != id.table.catalog || doc.tenant_id != id.table.tenant
            || doc.table.schema != id.table.schema || doc.table.table != id.table.table
            || doc.table_id != id.table_id || doc.dataset_uri != id.dataset_uri
            || doc.schema_fence != STANDARD.encode(d.schema_sha256)
            || doc.version != 0 || doc.revision != 1 || doc.row_count != 0 || doc.columns.is_empty()
        {
            return Err(CodecError::Inconsistent);
        }
        let columns = serde_json::to_vec(&doc.columns).map_err(|_| CodecError::Inconsistent)?;
        if columns.len() > MAX_DECLARATION {
            return Err(CodecError::Bounds);
        }
        Ok(Self { digest: Sha256::digest(&columns).into(), columns })
    }
}
