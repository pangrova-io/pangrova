// SPDX-License-Identifier: Apache-2.0
//! Complete signed security decision for one immutable Iceberg metadata file.
//! These are additional restrictions on existing role grants, never independent grants.
use super::*;
use crate::{
    managed::{
        format::{canonical_root, MAX_NATIVE_METADATA_BYTES},
        iceberg::MAX_LOCATION_BYTES,
    },
    object::ImmutableObjectRef,
};

const MAX_COLUMNS: usize = 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadColumn {
    pub field_id: u32,
    pub name: String,
    pub readable: bool,
    pub mask: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergReadPolicy {
    pub table: TableIdentity,
    pub catalog_incarnation: String,
    pub table_uuid: [u8; 16],
    pub principal: String,
    pub authorization_revision: u64,
    pub direct_roles: Vec<String>,
    pub head_revision: u64,
    pub metadata_location: String,
    pub snapshot_id: u64,
    pub metadata: ImmutableObjectRef,
    pub row_filter: Option<String>,
    pub columns: Vec<ReadColumn>,
}

impl IcebergReadPolicy {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let (provider, _, key) = canonical_root(&self.metadata_location)?;
        if self.table_uuid == [0; 16]
            || self.metadata.scope_sha256 == [0; 32]
            || self.metadata.content_sha256 == [0; 32]
            || provider != self.metadata.provider
            || key != self.metadata.object_key
            || !(1..=i64::MAX as u64).contains(&self.head_revision)
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || !(1..=i64::MAX as u64).contains(&self.snapshot_id)
            || self.direct_roles.is_empty()
            || self.direct_roles.iter().any(|role| role == "*")
            || !(1..=MAX_COLUMNS).contains(&self.columns.len())
            || self.principal == "*"
            || self.catalog_incarnation == "*"
        {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(out)?;
        string(out, &self.catalog_incarnation)?;
        out.extend(self.table_uuid);
        string(out, &self.principal)?;
        out.extend(self.authorization_revision.to_be_bytes());
        texts(out, &self.direct_roles, MAX_ROLE_ROSTER)?;
        out.extend(self.head_revision.to_be_bytes());
        framed(out, self.metadata_location.as_bytes())?;
        out.extend(self.snapshot_id.to_be_bytes());
        self.metadata.append(out, MAX_NATIVE_METADATA_BYTES)?;
        option_text(out, &self.row_filter)?;
        out.extend((self.columns.len() as u16).to_be_bytes());
        let mut previous = 0;
        let mut names = BTreeSet::new();
        for column in &self.columns {
            if column.field_id <= previous
                || column.field_id > i32::MAX as u32
                || !column.readable && column.mask.is_some()
                || column.name == "*"
                || column.name.bytes().any(|c| c.is_ascii_control())
                || column.name.trim().is_empty()
                || !names.insert(column.name.to_lowercase())
            {
                return Err(CodecError::Inconsistent);
            }
            previous = column.field_id;
            out.extend(column.field_id.to_be_bytes());
            string(out, &column.name)?;
            out.push(u8::from(column.readable));
            option_text(out, &column.mask)?;
            if out.len() > MAX_ACL_CELL_BYTES {
                return Err(CodecError::Bounds);
            }
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let table = TableIdentity::read(r)?;
        let catalog_incarnation = read_string(r)?;
        let table_uuid = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let principal = read_string(r)?;
        let authorization_revision = r.u64()?;
        let direct_roles = read_texts(r, MAX_ROLE_ROSTER)?;
        let head_revision = r.u64()?;
        let metadata_location =
            String::from_utf8(read_frame(r, MAX_LOCATION_BYTES)?).map_err(|_| CodecError::Utf8)?;
        let snapshot_id = r.u64()?;
        let metadata = ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?;
        let row_filter = read_option_text(r)?;
        let count = r.u16()? as usize;
        if !(1..=MAX_COLUMNS).contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            columns.push(ReadColumn {
                field_id: r.u32()?,
                name: read_string(r)?,
                readable: boolean(r)?,
                mask: read_option_text(r)?,
            });
        }
        Ok(Self {
            table,
            catalog_incarnation,
            table_uuid,
            principal,
            authorization_revision,
            direct_roles,
            head_revision,
            metadata_location,
            snapshot_id,
            metadata,
            row_filter,
            columns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::validate_source_relative_record;
    use sha2::{Digest, Sha256};

    fn original() -> IcebergReadPolicy {
        IcebergReadPolicy {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            catalog_incarnation: "d1".into(),
            table_uuid: [7; 16],
            principal: "alex".into(),
            authorization_revision: 3,
            direct_roles: vec!["ddl".into(), "reader".into()],
            head_revision: 2,
            metadata_location: "s3://bucket/warehouse/events/metadata/v2.metadata.json".into(),
            snapshot_id: 19,
            metadata: ImmutableObjectRef {
                provider: crate::object::ObjectProvider::S3,
                scope_sha256: [8; 32],
                object_key: "warehouse/events/metadata/v2.metadata.json".into(),
                version_id: "v2".into(),
                size_bytes: 512,
                content_sha256: [9; 32],
            },
            row_filter: Some("id>3".into()),
            columns: vec![
                ReadColumn {
                    field_id: 1,
                    name: "id".into(),
                    readable: false,
                    mask: None,
                },
                ReadColumn {
                    field_id: 4,
                    name: "name".into(),
                    readable: true,
                    mask: Some("hide(name)".into()),
                },
            ],
        }
    }

    #[test]
    fn iceberg_read_policy_matches_java_original_and_rejects_key_drift() {
        let cell = AclCell::IcebergRead(Box::new(original()));
        let raw = cell.encode(1).unwrap();
        let mut key = cell.identity().key(1).unwrap().split_off(9);
        assert_eq!(
            format!("{:x}", Sha256::digest(&key)),
            "14d14f617e01fcdf7a0d28730cde5ba22027d96ad180124d63579330bac2f700"
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(&raw)),
            "706ca22592705bd62240c65ffa6366db07f4e09614d6bb78c392e486431ad743"
        );
        assert_eq!(AclCell::decode(&raw).unwrap(), (1, cell));
        validate_source_relative_record(false, &key, &raw).unwrap();
        *key.last_mut().unwrap() ^= 1;
        assert!(validate_source_relative_record(false, &key, &raw).is_err());
    }

    #[test]
    fn iceberg_read_policy_rejects_partial_rosters_and_unbound_originals() {
        let reject = |alter: fn(&mut IcebergReadPolicy)| {
            let mut p = original();
            alter(&mut p);
            assert!(AclCell::IcebergRead(Box::new(p)).encode(1).is_err());
        };
        reject(|p| p.direct_roles.clear());
        reject(|p| p.direct_roles.reverse());
        reject(|p| p.direct_roles = vec!["*".into()]);
        reject(|p| p.authorization_revision = 0);
        reject(|p| p.table_uuid = [0; 16]);
        reject(|p| p.snapshot_id = i64::MAX as u64 + 1);
        reject(|p| p.head_revision = 0);
        reject(|p| p.metadata.content_sha256 = [0; 32]);
        reject(|p| p.metadata.scope_sha256 = [0; 32]);
        reject(|p| p.metadata.size_bytes = 0);
        reject(|p| p.metadata.version_id = "null".into());
        reject(|p| p.metadata.provider = crate::object::ObjectProvider::Oss);
        reject(|p| p.metadata.object_key = "warehouse/other/metadata/v2.metadata.json".into());
        reject(|p| p.metadata_location.push_str("?versionId=v2"));
        reject(|p| p.catalog_incarnation = "*".into());
        reject(|p| p.principal = "*".into());
        reject(|p| p.table.table = "*".into());
        reject(|p| p.columns.clear());
        reject(|p| p.columns.reverse());
        reject(|p| p.columns[1].field_id = 1);
        reject(|p| p.columns[1].field_id = i32::MAX as u32 + 1);
        reject(|p| p.columns[1].name = "Id".into());
        reject(|p| p.columns[1].mask = Some(" ".into()));
        reject(|p| p.columns[1].name = "name\n".into());
        reject(|p| p.columns[1].readable = false);
        reject(|p| p.columns[1].mask = Some("界".repeat(342)));
        reject(|p| p.row_filter = Some("界".repeat(342)));
        reject(|p| p.columns.resize(MAX_COLUMNS + 1, p.columns[0].clone()));
        reject(|p| p.row_filter = Some(String::new()));
    }
}
