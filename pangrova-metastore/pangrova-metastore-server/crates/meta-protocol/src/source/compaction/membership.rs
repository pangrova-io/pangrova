// SPDX-License-Identifier: Apache-2.0
//! Versioned SDK closure for a published compaction head. This row is evidence
//! only: lookup never creates an ACL, role, table name or Worker capability.
use super::*;
use crate::{
    command::read_frame,
    source::acl::{AclCell, IcebergReadPolicy},
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Closure {
    pub page: PageId,
    pub original_policy: Hash,
    pub projection: Box<IcebergReadPolicy>,
    pub membership: Hash,
}
pub fn key(g: u64, tenant: &str, table: &Id, head: u64) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.push(6);
    framed(&mut p, tenant.as_bytes())?;
    p.extend(table);
    p.extend(head.to_be_bytes());
    Ok(p)
}
pub fn digest(policy: &IcebergReadPolicy) -> Result<Hash, CodecError> {
    Ok(sha256(
        &AclCell::IcebergRead(Box::new(policy.clone())).encode(1)?,
    ))
}
impl Closure {
    /// Only immutable physical fields may change through the verified REPLACE
    /// receipt. A different subject, revision, role, filter, mask or scope cannot
    /// inherit even one path. The caller must still validate the live table head.
    pub fn preserves(&self, grant: &IcebergReadPolicy) -> Result<bool, CodecError> {
        let v = &self.projection;
        Ok(self.original_policy == digest(grant)?
            && v.head_revision > grant.head_revision
            && !grant.members.is_empty()
            && grant.table_uuid == self.page.table
            && v.table_uuid == grant.table_uuid
            && v.table == grant.table
            && v.catalog_incarnation == grant.catalog_incarnation
            && v.principal == grant.principal
            && v.authorization_revision == grant.authorization_revision
            && v.direct_roles == grant.direct_roles
            && v.row_filter.is_none()
            && grant.row_filter.is_none()
            && v.columns == grant.columns
            && v.columns.iter().all(|c| c.readable && c.mask.is_none())
            && v.metadata.scope_sha256 == grant.metadata.scope_sha256
            && v.metadata.provider == grant.metadata.provider
            && v.metadata_location.rsplit_once("/metadata/").map(|v| v.0)
                == grant
                    .metadata_location
                    .rsplit_once("/metadata/")
                    .map(|v| v.0))
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        key(
            g,
            &self.projection.table.tenant,
            &self.page.table,
            self.projection.head_revision,
        )
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let policy = &self.projection;
        let root = policy
            .metadata_location
            .rsplit_once("/metadata/")
            .ok_or(CodecError::Inconsistent)?
            .0;
        let prefix = policy
            .metadata_location
            .strip_suffix(&policy.metadata.object_key)
            .ok_or(CodecError::Inconsistent)?;
        fn field(h: &mut Sha256, s: &str) {
            h.update((s.len() as u32).to_be_bytes());
            h.update(s.as_bytes());
        }
        let mut hash = Sha256::new();
        field(&mut hash, "pangrova-catalog-object-members-v1");
        field(
            &mut hash,
            &meta_common::hex::encode_lower(&policy.metadata.scope_sha256),
        );
        field(&mut hash, root);
        let mut refs = policy
            .members
            .iter()
            .map(|v| &v.revision)
            .chain(std::iter::once(&policy.metadata))
            .collect::<Vec<_>>();
        refs.sort_unstable_by(|a, b| a.object_key.cmp(&b.object_key));
        for object in refs {
            field(&mut hash, &format!("{}{}", prefix, object.object_key));
            field(&mut hash, &object.version_id);
            hash.update(object.size_bytes.to_be_bytes());
            hash.update(object.content_sha256);
        }
        Ok(hash.finalize().into())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.page.ordinal != 0
            || self.page.table != self.projection.table_uuid
            || self.projection.members.is_empty()
            || self.projection.head_revision < 2
            || self.commitment()? != self.membership
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.original_policy)?;
        self.page.append(p)?;
        p.extend(self.original_policy);
        p.extend(self.membership);
        framed(p, &AclCell::IcebergRead(self.projection.clone()).encode(1)?)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let page = PageId::read(r)?;
        let original_policy = hash(r)?;
        let membership = hash(r)?;
        let (1, AclCell::IcebergRead(projection)) = AclCell::decode(&read_frame(r, 65535)?)? else {
            return Err(CodecError::Inconsistent);
        };
        let v = Self {
            page,
            original_policy,
            projection,
            membership,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::acl::{IcebergReadMember, IcebergReadRole, ReadColumn, TableIdentity};
    fn object(key: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: crate::object::ObjectProvider::S3,
            scope_sha256: [9; 32],
            object_key: format!("warehouse/docs/{key}"),
            version_id: "v1".into(),
            size_bytes: 50,
            content_sha256: [8; 32],
        }
    }
    fn policy() -> IcebergReadPolicy {
        IcebergReadPolicy {
            table: TableIdentity {
                tenant: "one".into(),
                catalog: "lake".into(),
                schema: "db".into(),
                table: "docs".into(),
            },
            catalog_incarnation: "c1".into(),
            table_uuid: [1; 16],
            principal: "alice".into(),
            authorization_revision: 4,
            direct_roles: vec!["reader".into()],
            head_revision: 1,
            metadata_location: "s3://bucket/warehouse/docs/metadata/m.json".into(),
            snapshot_id: 3,
            metadata: object("metadata/m.json"),
            members: vec![
                IcebergReadMember {
                    role: IcebergReadRole::Data,
                    revision: object("data/a"),
                },
                IcebergReadMember {
                    role: IcebergReadRole::ManifestList,
                    revision: object("metadata/list"),
                },
                IcebergReadMember {
                    role: IcebergReadRole::Manifest,
                    revision: object("metadata/part"),
                },
            ],
            row_filter: None,
            columns: vec![ReadColumn {
                field_id: 1,
                name: "v".into(),
                readable: true,
                mask: None,
            }],
        }
    }
    #[test]
    fn compaction_closure_cannot_transfer_a_read_grant_or_rebind_its_versions() {
        let original = policy();
        let mut proof = Closure {
            page: PageId {
                table: [1; 16],
                run: [2; 16],
                epoch: 5,
                ordinal: 0,
            },
            original_policy: digest(&original).unwrap(),
            projection: Box::new(original.clone()),
            membership: [0; 32],
        };
        proof.projection.head_revision += 1;
        proof.projection.snapshot_id += 1;
        proof.projection.metadata_location = "s3://bucket/warehouse/docs/metadata/next.json".into();
        proof.projection.metadata = object("metadata/next.json");
        proof.membership = proof.commitment().unwrap();
        assert!(proof.preserves(&original).unwrap());
        let mut other = original.clone();
        other.principal = "bob".into();
        assert!(!proof.preserves(&other).unwrap());
        other = original.clone();
        other.authorization_revision += 1;
        assert!(!proof.preserves(&other).unwrap());
        other = original.clone();
        other.direct_roles = vec!["modified".into()];
        assert!(!proof.preserves(&other).unwrap());
        let mut changed = proof.clone();
        changed.projection.columns[0].mask = Some("deny".into());
        assert!(!changed.preserves(&original).unwrap());
        let mut raw = Vec::new();
        proof.append(&mut raw).unwrap();
        assert_eq!(Closure::read(&mut Cursor::new(&raw)).unwrap(), proof);
        proof.projection.members[0].revision.version_id = "v2".into();
        assert!(proof.append(&mut Vec::new()).is_err());
    }
}
