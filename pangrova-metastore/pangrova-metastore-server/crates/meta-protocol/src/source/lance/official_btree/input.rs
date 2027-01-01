// SPDX-License-Identifier: Apache-2.0
//! Original SQL "CREATE INDEX ... (id) USING BTREE WITH ('storage'='format','snapshot'=...)"
//! source capture. This is a read of an already-authorized immutable parent, not an I/O permit.
use super::{digest, membership, Hash, ImmutableObjectRef, ObjectProvider, SourceIdentity};
use crate::{
    command::{framed, read_frame},
    source::{
        publication::DdlExecutionOwner,
        session::{hash, require_hash, SqlOwner},
    },
    storage::{CodecError, Cursor},
};
use std::collections::BTreeMap;
const MAX: usize = 16 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Capture {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub source: SourceIdentity,
    pub index: String,
    pub version: u64,
    pub fingerprint: Hash,
}
impl Capture {
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = b"LOB1".to_vec();
        self.owner.append(&mut out)?;
        require_hash(&self.acceptance)?;
        out.extend(self.acceptance);
        self.actor.append(&mut out)?;
        self.source.append(&mut out)?;
        if self.actor.tenant != self.source.table.tenant
            || self.source.provider() != ObjectProvider::Oss
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || !(1..=256).contains(&self.version)
            || self.index.is_empty()
            || self.index.len() > 256
            || !self
                .index
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
        {
            return Err(CodecError::Bounds);
        }
        require_hash(&self.fingerprint)?;
        out.extend(self.authorization_revision.to_be_bytes());
        framed(&mut out, self.index.as_bytes())?;
        out.extend(self.version.to_be_bytes());
        out.extend(self.fingerprint);
        if out.len() > MAX {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        if r.take(4)? != b"LOB1" {
            return Err(CodecError::NonCanonical);
        }
        let v = Self {
            owner: DdlExecutionOwner::read(&mut r)?,
            acceptance: hash(&mut r)?,
            actor: SqlOwner::read(&mut r)?,
            source: SourceIdentity::read(&mut r)?,
            authorization_revision: r.u64()?,
            index: String::from_utf8(read_frame(&mut r, 256)?).map_err(|_| CodecError::Utf8)?,
            version: r.u64()?,
            fingerprint: hash(&mut r)?,
        };
        r.finish()?;
        if v.canonical()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut b = b"PANGROVA-META-LANCE-OFFICIAL-OSS-BTREE-CREATE-V1\0".to_vec();
        b.extend(self.canonical()?);
        Ok(digest(&b))
    }
}
/// Exact original pre-mutation closure, sorted by dataset-relative path and rehashed
/// using the original CatalogObjectMembership digest. Reject overlapping or foreign data.
pub fn originals(s: &SourceIdentity, files: &[ImmutableObjectRef]) -> Option<Hash> {
    if files.is_empty() || files.len() > super::MAX_MEMBERS {
        return None;
    }
    let marker = s.source_object_key("data").ok()?;
    let prefix = marker.strip_suffix("data")?;
    let mut m = BTreeMap::new();
    for file in files {
        let name = file.object_key.strip_prefix(prefix)?;
        if !name.starts_with("data/") || m.insert(name.to_owned(), file.clone()).is_some() {
            return None;
        }
    }
    membership(s, &m)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_java_ddl_capture_pins_only_its_exact_oss_table_and_index_definition() {
        let id = "aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff";
        let mut c = Capture {
            owner: DdlExecutionOwner {
                execution_id: "quality".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fence: 3,
                coordinator_certificate_sha256: [0x19; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance: [0x21; 32],
            actor: SqlOwner {
                tenant: "tenant".into(),
                principal: "alice".into(),
            },
            authorization_revision: 8,
            source: SourceIdentity {
                table: crate::source::acl::TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "sales".into(),
                    table: "orders".into(),
                },
                table_id: id.into(),
                dataset_uri: format!("oss://bucket/wh/{id}.lance"),
                deployment_incarnation: "inc-lake".into(),
                generation: 1,
                deployment_revision: 12,
                exact_storage_scope_sha256: [0x17; 32],
            },
            index: "by_id".into(),
            version: 2,
            fingerprint: [0x37; 32],
        };
        let bytes = c.canonical().unwrap();
        let signed = c.statement_sha256().unwrap();
        assert_eq!(bytes.len(), 360);
        assert_eq!(
            crate::source::publication::hex(&signed),
            "c3a02dea6729e58fdb3e8189b712323f3c8bc1e90e43031d5c92478d707906a5"
        );
        assert_eq!(Capture::decode(&bytes).unwrap(), c);
        let seed=super::super::logical::Seed::from_capture(&c);
        let logical=seed.canonical().unwrap();assert_eq!(logical.len(),190);
        assert_eq!(crate::source::publication::hex(&seed.statement_sha256().unwrap()),"7e26beabf2c08ea7b076299a1ccca9cfb85322e714fc9c2b8ebc77d26bba5efd");
        let first=super::super::logical::Selection::decode(&logical).unwrap();
        let second=super::super::logical::Selection::decode(&bytes).unwrap();
        assert!(first.by_name() && !second.by_name());assert_eq!(first.seed(),second.seed());
        assert!(first.physical().is_none());
        let mut newer=seed.clone();newer.catalog_revision+=1;
        assert_ne!(seed.statement_sha256().unwrap(),newer.statement_sha256().unwrap());
        let mut swapped=logical.clone();swapped[3]=b'1';
        assert!(super::super::logical::Selection::decode(&swapped).is_err());
        c.index = "another".into();
        assert_ne!(c.statement_sha256().unwrap(), signed);
        c.source.dataset_uri = c.source.dataset_uri.replace("oss:", "s3:");
        assert!(c.canonical().is_err());
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(Capture::decode(&trailing).is_err());
    }
}
