// SPDX-License-Identifier: Apache-2.0
//! The operator's complete immutable SDK roster for one signed snapshot.
//! This is separate from native format membership and from execution authority.
use super::{CodecError, Cursor, IcebergReadPolicy, MAX_ACL_CELL_BYTES};
use crate::{
    managed::format::{canonical_root, MAX_NATIVE_METADATA_BYTES},
    object::ImmutableObjectRef,
};
use sha2::{Digest, Sha256};

const MAX_MEMBERS: usize = 1024;
const DOMAIN: &[u8] = b"PANGROVA-SIGNED-ICEBERG-MEMBERS-V1\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum IcebergReadRole {
    ManifestList = 1,
    Manifest = 2,
    Data = 3,
    Delete = 4,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergReadMember {
    pub role: IcebergReadRole,
    pub revision: ImmutableObjectRef,
}

impl IcebergReadMember {
    pub fn canonical_reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        self.revision.append(&mut out, MAX_NATIVE_METADATA_BYTES)?;
        Ok(out)
    }
}

impl IcebergReadPolicy {
    pub(super) fn append_members(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.members.len() > MAX_MEMBERS {
            return Err(CodecError::Bounds);
        }
        out.extend((self.members.len() as u16).to_be_bytes());
        if self.members.is_empty() {
            return Ok(());
        }
        // A roster has no independent provider/bucket. Bind its primary and
        // every member to the one signed metadata location and immutable scope.
        let (provider, _, primary) = canonical_root(&self.metadata_location)?;
        let (root, _) = primary
            .rsplit_once("/metadata/")
            .ok_or(CodecError::Inconsistent)?;
        if provider != self.metadata.provider
            || primary != self.metadata.object_key
            || self.metadata.scope_sha256 == [0; 32]
            || self.metadata.content_sha256 == [0; 32]
            || root.is_empty()
        {
            return Err(CodecError::Inconsistent);
        }
        let mut previous = "";
        let mut lists = 0;
        let mut manifests = 0;
        for member in &self.members {
            let exact = &member.revision;
            let key = exact.object_key.as_str();
            if exact.provider != self.metadata.provider
                || exact.scope_sha256 != self.metadata.scope_sha256
                || exact.content_sha256 == [0; 32]
                || key == self.metadata.object_key
                || key <= previous
                || !key
                    .strip_prefix(root)
                    .is_some_and(|suffix| suffix.starts_with('/'))
            {
                return Err(CodecError::Inconsistent);
            }
            previous = key;
            match member.role {
                IcebergReadRole::ManifestList => lists += 1,
                IcebergReadRole::Manifest => manifests += 1,
                IcebergReadRole::Data | IcebergReadRole::Delete => {}
            }
            out.push(member.role as u8);
            exact.append(out, MAX_NATIVE_METADATA_BYTES)?;
            if out.len() > MAX_ACL_CELL_BYTES {
                return Err(CodecError::Bounds);
            }
        }
        if lists != 1 || manifests == 0 {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub(super) fn read_members(r: &mut Cursor<'_>) -> Result<Vec<IcebergReadMember>, CodecError> {
        let count = r.u16()? as usize;
        if count > MAX_MEMBERS {
            return Err(CodecError::Bounds);
        }
        let mut members = Vec::with_capacity(count);
        for _ in 0..count {
            let role = match r.u8()? {
                1 => IcebergReadRole::ManifestList,
                2 => IcebergReadRole::Manifest,
                3 => IcebergReadRole::Data,
                4 => IcebergReadRole::Delete,
                _ => return Err(CodecError::Kind),
            };
            members.push(IcebergReadMember {
                role,
                revision: ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?,
            });
        }
        Ok(members)
    }

    /// Absence is not an empty scan. A signed metadata pointer has no roster proof.
    pub fn roster_sha256(&self) -> Result<[u8; 32], CodecError> {
        if self.members.is_empty() {
            return Err(CodecError::Inconsistent);
        }
        let mut body = DOMAIN.to_vec();
        body.extend(self.table_uuid);
        body.extend(self.head_revision.to_be_bytes());
        body.extend(self.snapshot_id.to_be_bytes());
        self.metadata.append(&mut body, MAX_NATIVE_METADATA_BYTES)?;
        self.append_members(&mut body)?;
        Ok(Sha256::digest(body).into())
    }
}

#[cfg(test)]
mod location_tests {
    use super::*;
    use crate::{
        object::ObjectProvider,
        source::acl::{AclCell, ReadColumn, TableIdentity},
    };

    #[test]
    fn signed_oss_roster_keeps_original_provider_scope_and_table() {
        let primary = ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: [8; 32],
            object_key: "db/t/metadata/v2.json".into(),
            version_id: "v2".into(),
            size_bytes: 512,
            content_sha256: [9; 32],
        };
        let members = [
            ("db/t/data/file.parquet", IcebergReadRole::Data),
            ("db/t/metadata/list.avro", IcebergReadRole::ManifestList),
            ("db/t/metadata/m.avro", IcebergReadRole::Manifest),
        ]
        .into_iter()
        .map(|(key, role)| IcebergReadMember {
            role,
            revision: ImmutableObjectRef {
                object_key: key.into(),
                ..primary.clone()
            },
        })
        .collect();
        let policy = IcebergReadPolicy {
            table: TableIdentity {
                tenant: "a".into(),
                catalog: "cat".into(),
                schema: "db".into(),
                table: "t".into(),
            },
            catalog_incarnation: "deployment".into(),
            table_uuid: [1; 16],
            principal: "reader".into(),
            authorization_revision: 4,
            direct_roles: vec!["role".into()],
            head_revision: 2,
            metadata_location: "oss://bucket/db/t/metadata/v2.json".into(),
            snapshot_id: 37,
            metadata: primary,
            members,
            row_filter: None,
            columns: vec![ReadColumn {
                field_id: 1,
                name: "i".into(),
                readable: true,
                mask: None,
            }],
        };
        let cell = AclCell::IcebergRead(Box::new(policy.clone()));
        let wire = cell.encode(1).unwrap();
        assert_eq!(AclCell::decode(&wire).unwrap(), (1, cell));
        let commitment = policy.roster_sha256().unwrap();
        let mut changed = policy.clone();
        changed.members[0].revision.version_id = "v3".into();
        assert_ne!(changed.roster_sha256().unwrap(), commitment);
        for change in [
            (|p: &mut IcebergReadPolicy| p.members[0].revision.provider = ObjectProvider::S3)
                as fn(&mut IcebergReadPolicy),
            |p| p.members[0].revision.scope_sha256 = [4; 32],
            |p| p.members[0].revision.object_key = "db/t-other/data/file.parquet".into(),
            |p| p.metadata_location = "s3://bucket/db/t/metadata/v2.json".into(),
            |p| p.metadata_location = "oss://bucket/db/t/metadata/v1.json".into(),
        ] {
            let mut changed = policy.clone();
            change(&mut changed);
            assert!(changed.roster_sha256().is_err());
            assert!(AclCell::IcebergRead(Box::new(changed)).encode(1).is_err());
        }
    }
}
