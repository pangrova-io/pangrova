// SPDX-License-Identifier: Apache-2.0
//! Additional signed security decisions for exact table declarations and retained metadata.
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
    pub members: Vec<IcebergReadMember>,
    pub row_filter: Option<String>,
    pub columns: Vec<ReadColumn>,
}

/// Explicit unrestricted row read for one exact Paimon schema. This cannot
/// represent masked data. A role grant alone never confers raw access.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonReadPolicy {
    pub table: TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub principal: String,
    pub authorization_revision: u64,
    pub direct_roles: Vec<String>,
    pub fingerprint: [u8; 32],
    pub claimed: Option<([u8; 16], [u8; 32])>,
}

/// Explicit restricted row read for one exact Paimon schema and subject.
/// A role grant alone never confers access, and a restriction is never
/// inherited from an earlier schema or a different principal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonRestrictedReadPolicy {
    pub table: TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub principal: String,
    pub authorization_revision: u64,
    pub direct_roles: Vec<String>,
    pub fingerprint: [u8; 32],
    pub claimed: Option<([u8; 16], [u8; 32])>,
    pub row_filter: Option<String>,
    pub columns: Vec<ReadColumn>,
}

impl PaimonRestrictedReadPolicy {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || self.claimed.is_some_and(|(uuid, hash)| uuid == [0; 16] || hash == [0; 32])
            || self.fingerprint == [0; 32]
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || self.direct_roles.is_empty()
            || self.direct_roles.iter().any(|role| role == "*")
            || self.principal == "*"
            || self.catalog_incarnation == "*"
        {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(out)?;
        string(out, &self.catalog_incarnation)?;
        out.extend(self.catalog_revision.to_be_bytes());
        string(out, &self.principal)?;
        out.extend(self.authorization_revision.to_be_bytes());
        texts(out, &self.direct_roles, MAX_ROLE_ROSTER)?;
        out.extend(self.fingerprint);
        out.push(u8::from(self.claimed.is_some()));
        if let Some((uuid, digest)) = self.claimed {
            out.extend(uuid);
            out.extend(digest);
        }
        option_text(out, &self.row_filter)?;
        append_paimon_columns(out, &self.columns)?;
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: TableIdentity::read(r)?,
            catalog_incarnation: read_string(r)?,
            catalog_revision: r.u64()?,
            principal: read_string(r)?,
            authorization_revision: r.u64()?,
            direct_roles: read_texts(r, MAX_ROLE_ROSTER)?,
            fingerprint: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            claimed: if boolean(r)? {
                Some((
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                ))
            } else {
                None
            },
            row_filter: read_option_text(r)?,
            columns: read_paimon_columns(r)?,
        })
    }
}

impl PaimonReadPolicy {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || self.claimed.is_some_and(|(uuid, hash)| uuid == [0; 16] || hash == [0; 32])
            || self.fingerprint == [0; 32]
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || self.direct_roles.is_empty()
            || self.direct_roles.iter().any(|role| role == "*")
            || self.principal == "*"
            || self.catalog_incarnation == "*"
        {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(out)?;
        string(out, &self.catalog_incarnation)?;
        out.extend(self.catalog_revision.to_be_bytes());
        string(out, &self.principal)?;
        out.extend(self.authorization_revision.to_be_bytes());
        texts(out, &self.direct_roles, MAX_ROLE_ROSTER)?;
        out.extend(self.fingerprint);
        out.push(u8::from(self.claimed.is_some()));
        if let Some((uuid, digest)) = self.claimed {
            out.extend(uuid);
            out.extend(digest);
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: TableIdentity::read(r)?,
            catalog_incarnation: read_string(r)?,
            catalog_revision: r.u64()?,
            principal: read_string(r)?,
            authorization_revision: r.u64()?,
            direct_roles: read_texts(r, MAX_ROLE_ROSTER)?,
            fingerprint: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            claimed: if boolean(r)? {
                Some((
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                ))
            } else {
                None
            },
        })
    }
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
        self.append_members(out)?;
        option_text(out, &self.row_filter)?;
        append_columns(out, &self.columns)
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
        let members = Self::read_members(r)?;
        let row_filter = read_option_text(r)?;
        let columns = read_columns(r)?;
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
            members,
            row_filter,
            columns,
        })
    }
}

pub(super) fn append_columns(out: &mut Vec<u8>, columns: &[ReadColumn]) -> Result<(), CodecError> {
    if !(1..=MAX_COLUMNS).contains(&columns.len()) {
        return Err(CodecError::Bounds);
    }
    out.extend((columns.len() as u16).to_be_bytes());
    let mut previous = 0;
    let mut names = BTreeSet::new();
    for column in columns {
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

pub(super) fn read_columns(r: &mut Cursor<'_>) -> Result<Vec<ReadColumn>, CodecError> {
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

    Ok(columns)
}

fn check_paimon_columns(columns: &[ReadColumn]) -> Result<(), CodecError> {
    if !(1..=MAX_COLUMNS).contains(&columns.len()) {
        return Err(CodecError::Bounds);
    }
    let mut previous: Option<u32> = None;
    let mut names = BTreeSet::new();
    for column in columns {
        if previous.is_some_and(|prior| column.field_id <= prior)
            || column.field_id > i32::MAX as u32
            || !column.readable && column.mask.is_some()
            || column.name == "*"
            || column.name.bytes().any(|c| c.is_ascii_control())
            || column.name.trim().is_empty()
            || !names.insert(column.name.to_lowercase())
        {
            return Err(CodecError::Inconsistent);
        }
        previous = Some(column.field_id);
    }
    Ok(())
}

fn append_paimon_columns(out: &mut Vec<u8>, columns: &[ReadColumn]) -> Result<(), CodecError> {
    check_paimon_columns(columns)?;
    out.extend((columns.len() as u16).to_be_bytes());
    for column in columns {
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

fn read_paimon_columns(r: &mut Cursor<'_>) -> Result<Vec<ReadColumn>, CodecError> {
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
    check_paimon_columns(&columns)?;
    Ok(columns)
}

/// Validate the exact Paimon restricted column roster and optional expression.
pub(crate) fn validate_paimon_read_policy(
    row_filter: &Option<String>,
    columns: &[ReadColumn],
) -> Result<(), CodecError> {
    check_paimon_columns(columns)?;
    option_text(&mut Vec::new(), row_filter)
}

/// An administrator may authorize a specific declaration for one future CREATE.
/// Its first UUID is consumed atomically and survives removal of the live name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedWritePolicy {
    pub table: TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub declaration: [u8; 32],
    pub principal: String,
    pub authorization_revision: u64,
    pub direct_roles: Vec<String>,
    pub row_filter: Option<String>,
    pub columns: Vec<ReadColumn>,
    pub claimed: Option<[u8; 16]>,
}

impl GeneratedWritePolicy {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.principal == "*"
            || self.catalog_incarnation == "*"
            || self.declaration == [0; 32]
            || !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || self.direct_roles.is_empty()
            || self.direct_roles.iter().any(|role| role == "*")
            || self.claimed == Some([0; 16])
        {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(out)?;
        string(out, &self.catalog_incarnation)?;
        out.extend(self.catalog_revision.to_be_bytes());
        out.extend(self.declaration);
        string(out, &self.principal)?;
        out.extend(self.authorization_revision.to_be_bytes());
        texts(out, &self.direct_roles, MAX_ROLE_ROSTER)?;
        option_text(out, &self.row_filter)?;
        append_columns(out, &self.columns)?;
        out.push(u8::from(self.claimed.is_some()));
        if let Some(uuid) = self.claimed {
            out.extend(uuid);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: TableIdentity::read(r)?,
            catalog_incarnation: read_string(r)?,
            catalog_revision: r.u64()?,
            declaration: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            principal: read_string(r)?,
            authorization_revision: r.u64()?,
            direct_roles: read_texts(r, MAX_ROLE_ROSTER)?,
            row_filter: read_option_text(r)?,
            columns: read_columns(r)?,
            claimed: if boolean(r)? {
                Some(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?)
            } else {
                None
            },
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
            members: Vec::new(),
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
    fn paimon_claim_changes_the_value_but_never_the_signed_name() {
        let subject = original();
        let mut policy = PaimonReadPolicy {
            table: subject.table,
            catalog_incarnation: subject.catalog_incarnation,
            catalog_revision: 4,
            principal: subject.principal,
            authorization_revision: subject.authorization_revision,
            direct_roles: subject.direct_roles,
            fingerprint: [9; 32],
            claimed: None,
        };
        let before = AclCell::PaimonRead(Box::new(policy.clone()));
        let bytes = before.encode(1).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), "3e2464e64aed0ad7b422fa6e47d4043bdebf1ca68144a6dc59037dec933d004f");
        assert_eq!(AclCell::decode(&bytes).unwrap(), (1, before.clone()));
        policy.claimed = Some(([7; 16], [3; 32]));
        let bound = AclCell::PaimonRead(Box::new(policy.clone()));
        assert_eq!(before.identity(), bound.identity());
        assert_eq!(AclCell::decode(&bound.encode(6).unwrap()).unwrap(), (6, bound));
        policy.claimed = Some(([0; 16], [3; 32]));
        assert!(AclCell::PaimonRead(Box::new(policy)).encode(6).is_err());
    }

    fn covered() -> IcebergReadPolicy {
        use IcebergReadRole::*;
        let mut policy = original();
        policy.members = [
            (Data, "data/a.parquet"),
            (Delete, "data/b.delete.parquet"),
            (ManifestList, "metadata/list.avro"),
            (Manifest, "metadata/part.avro"),
        ]
        .into_iter()
        .map(|(role, name)| {
            let id = role as u8;
            IcebergReadMember {
                role,
                revision: ImmutableObjectRef {
                    object_key: format!("warehouse/events/{name}"),
                    version_id: format!("v{id}"),
                    size_bytes: 100 + i64::from(id),
                    content_sha256: [id; 32],
                    ..policy.metadata.clone()
                },
            }
        })
        .collect();
        policy
    }

    #[test]
    fn iceberg_read_policy_signs_the_same_member_versions_as_java() {
        assert!(original().roster_sha256().is_err());
        let policy = covered();
        let digest = policy.roster_sha256().unwrap();
        assert_eq!(
            crate::source::publication::hex(&digest),
            "ecedfc760f4132b3e9e81c5ef7dfd27adb4edc9593778e19f9837b19925cd30f"
        );
        let cell = AclCell::IcebergRead(Box::new(policy.clone()));
        let bytes = cell.encode(1).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&bytes)),
            "552dc75aacd04a55f7afaec93065fc5ca84b82ed3037450cc9bc936aebe31bdc"
        );
        assert_eq!(AclCell::decode(&bytes).unwrap(), (1, cell));
        let differs = |change: fn(&mut IcebergReadPolicy)| {
            let mut p = policy.clone();
            change(&mut p);
            assert_ne!(p.roster_sha256().unwrap(), digest);
        };
        differs(|p| p.snapshot_id += 1);
        differs(|p| p.head_revision += 1);
        differs(|p| p.table_uuid[0] ^= 1);
        differs(|p| p.metadata.version_id.push('x'));
        differs(|p| p.members[0].revision.version_id.push('x'));
        differs(|p| p.members[0].revision.size_bytes += 1);
        differs(|p| p.members[0].revision.content_sha256[0] ^= 1);
        differs(|p| p.members[0].role = IcebergReadRole::Delete);
        differs(|p| {
            p.members.remove(1);
        });
    }

    #[test]
    fn iceberg_read_policy_denies_ambiguous_or_cross_table_membership() {
        let reject = |change: fn(&mut IcebergReadPolicy)| {
            let mut p = covered();
            change(&mut p);
            assert!(p.roster_sha256().is_err());
            assert!(AclCell::IcebergRead(Box::new(p)).encode(1).is_err());
        };
        reject(|p| p.members[0].revision.object_key = "warehouse/events-old/data/a.parquet".into());
        reject(|p| p.members[0].revision.provider = crate::object::ObjectProvider::Oss);
        reject(|p| p.members[0].revision.scope_sha256[0] ^= 1);
        reject(|p| p.members[0].revision.content_sha256 = [0; 32]);
        reject(|p| p.members[1].revision = p.members[0].revision.clone());
        reject(|p| p.members[3].revision = p.metadata.clone());
        reject(|p| p.members[0].role = IcebergReadRole::ManifestList);
        reject(|p| p.members[2].role = IcebergReadRole::Manifest);
        reject(|p| p.members[3].role = IcebergReadRole::Data);
        reject(|p| p.members.swap(0, 1));
        reject(|p| p.members.resize(1025, p.members[0].clone()));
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
            "f8a1f09bac0ab58e9faf342f40d50e312266e3c639b503db20e488faef5c7207"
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

    fn restricted_paimon() -> PaimonRestrictedReadPolicy {
        PaimonRestrictedReadPolicy {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            catalog_incarnation: "d1".into(),
            catalog_revision: 4,
            principal: "alex".into(),
            authorization_revision: 3,
            direct_roles: vec!["ddl".into(), "reader".into()],
            fingerprint: [9; 32],
            claimed: Some(([7; 16], [3; 32])),
            row_filter: Some("id>3".into()),
            columns: vec![
                ReadColumn {
                    field_id: 0,
                    name: "id".into(),
                    readable: true,
                    mask: None,
                },
                ReadColumn {
                    field_id: 1,
                    name: "name".into(),
                    readable: true,
                    mask: Some("hide(name)".into()),
                },
            ],
        }
    }

    #[test]
    fn restricted_paimon_policy_round_trips_and_rejects_malformed_bounds() {
        let policy = restricted_paimon();
        let cell = AclCell::PaimonRestrictedRead(Box::new(policy.clone()));
        let bytes = cell.encode(2).unwrap();
        assert_eq!(AclCell::decode(&bytes).unwrap(), (2, cell.clone()));
        let mut unclaimed = policy.clone();
        unclaimed.claimed = None;
        assert_eq!(
            format!("{:x}", Sha256::digest(&AclCell::PaimonRestrictedRead(Box::new(unclaimed)).encode(1).unwrap())),
            "0f0bc0d66ffce09a45e803216a99978c9978772f952526922211cd9968a2279a"
        );
        // The old whole-table cell remains decodable and has a distinct identity key.
        let mut old = PaimonReadPolicy {
            table: policy.table.clone(),
            catalog_incarnation: "d1".into(),
            catalog_revision: 4,
            principal: "alex".into(),
            authorization_revision: 3,
            direct_roles: vec!["ddl".into(), "reader".into()],
            fingerprint: [9; 32],
            claimed: None,
        };
        let old_bytes = AclCell::PaimonRead(Box::new(old.clone())).encode(1).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&old_bytes)),
            "3e2464e64aed0ad7b422fa6e47d4043bdebf1ca68144a6dc59037dec933d004f"
        );
        assert_ne!(cell.identity().key(2).unwrap(), AclCell::PaimonRead(Box::new(old.clone())).identity().key(2).unwrap());
        old.claimed = Some(([7; 16], [3; 32]));
        assert_ne!(cell.identity().key(2).unwrap(), AclCell::PaimonRead(Box::new(old)).identity().key(2).unwrap());
        let reject = |change: fn(&mut PaimonRestrictedReadPolicy)| {
            let mut p = policy.clone();
            change(&mut p);
            assert!(AclCell::PaimonRestrictedRead(Box::new(p)).encode(2).is_err());
        };
        reject(|p| p.principal = "*".into());
        reject(|p| p.catalog_incarnation = "*".into());
        reject(|p| p.direct_roles.clear());
        reject(|p| p.direct_roles = vec!["*".into()]);
        reject(|p| p.catalog_revision = 0);
        reject(|p| p.authorization_revision = 0);
        reject(|p| p.fingerprint = [0; 32]);
        reject(|p| p.claimed = Some(([0; 16], [3; 32])));
        reject(|p| p.claimed = Some(([7; 16], [0; 32])));
        reject(|p| p.row_filter = Some(String::new()));
        reject(|p| p.row_filter = Some(" ".into()));
        reject(|p| p.row_filter = Some("id\0>3".into()));
        reject(|p| p.columns.clear());
        reject(|p| p.columns.resize(MAX_COLUMNS + 1, p.columns[0].clone()));
        reject(|p| p.columns[0].field_id = 1);
        reject(|p| p.columns[1].field_id = 0);
        reject(|p| p.columns[1].field_id = i32::MAX as u32 + 1);
        reject(|p| p.columns[1].name = "*".into());
        reject(|p| p.columns[1].name = "name\n".into());
        reject(|p| p.columns[1].name = " ".into());
        reject(|p| p.columns[1].name = "ID".into());
        reject(|p| p.columns[1].readable = false);
        reject(|p| p.columns[1].mask = Some(" ".into()));
        reject(|p| p.columns[1].mask = Some("界".repeat(342)));
    }
}
