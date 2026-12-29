// SPDX-License-Identifier: Apache-2.0
//! The native event store has a prepared manifest and a transaction, never a blob extent pack.
use crate::{
    command::{canonical_uuid, framed, read_frame, text},
    index::Hash,
    object::{ImmutableObjectRef, ObjectProvider},
    source::publication::{hex, SourceIdentity},
    storage::{CodecError, Cursor},
};

pub mod slot;
const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
const MAX_DATA_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub source: SourceIdentity,
    pub store_incarnation: String,
    pub membership: Hash,
    pub schema: Hash,
    pub manifest: ImmutableObjectRef,
    pub transaction: ImmutableObjectRef,
    pub rows: u64,
    pub data: Option<ImmutableObjectRef>,
}

impl Head {
    pub fn version(&self) -> u64 {
        if self.data.is_some() {
            3
        } else {
            2
        }
    }

    fn relative<'a>(
        &self,
        object: &'a ImmutableObjectRef,
        prefix: &str,
    ) -> Result<&'a str, CodecError> {
        let start = self.source.source_object_key(prefix)?;
        let leaf = object
            .object_key
            .strip_prefix(&start)
            .and_then(|v| v.strip_prefix('/'))
            .ok_or(CodecError::Inconsistent)?;
        if leaf.is_empty()
            || leaf.contains('/')
            || self.source.source_object_key(&format!("{prefix}/{leaf}"))? != object.object_key
            || object.provider != self.source.provider()
            || object.scope_sha256 != self.source.exact_storage_scope_sha256
            || object.content_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(leaf)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        text(&self.store_incarnation)?;
        if self.store_incarnation.len() > 1024
            || self.store_incarnation.contains('\0')
            || self.membership == [0; 32]
            || self.schema == [0; 32]
            || self.rows > i64::MAX as u64
            || self.data.is_some() != (self.rows != 0)
            || self.relative(&self.manifest, "_pangrova/prepared")?
                != format!("{}.manifest", hex(&self.membership))
            || !self
                .relative(&self.transaction, "_transactions")?
                .strip_prefix(&format!("{}-", self.version() - 1))
                .and_then(|suffix| suffix.strip_suffix(".txn"))
                .is_some_and(canonical_uuid)
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.store_incarnation.as_bytes())?;
        p.extend(self.membership);
        p.extend(self.schema);
        self.manifest.append(p, MAX_METADATA_BYTES)?;
        self.transaction
            .append(p, MAX_METADATA_BYTES - self.manifest.size_bytes as u64)?;
        p.extend(self.rows.to_be_bytes());
        if let Some(data) = &self.data {
            if self.source.provider() != ObjectProvider::S3
                || !self
                    .relative(data, "data")?
                    .strip_suffix(".lance")
                    .is_some_and(|stem| !stem.is_empty())
            {
                return Err(CodecError::Inconsistent);
            }
            data.append(p, MAX_DATA_BYTES)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let store_incarnation =
            String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?;
        let membership = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let schema = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let manifest = ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?;
        let transaction =
            ImmutableObjectRef::read(r, MAX_METADATA_BYTES - manifest.size_bytes as u64)?;
        let rows = r.u64()?;
        let data = (rows > 0)
            .then(|| ImmutableObjectRef::read(r, MAX_DATA_BYTES))
            .transpose()?;
        let head = Self {
            source,
            store_incarnation,
            membership,
            schema,
            manifest,
            transaction,
            rows,
            data,
        };
        head.append(&mut Vec::new())?;
        Ok(head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{
        acl::TableIdentity,
        publication::{source_head_key, SourceCell},
    };

    fn head(merged: bool) -> Head {
        let source = SourceIdentity {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "sales".into(),
                table: "items".into(),
            },
            table_id: "stable".into(),
            generation: 7,
            deployment_incarnation: "deploy".into(),
            deployment_revision: 3,
            dataset_uri: "s3://lake/tables/items".into(),
            exact_storage_scope_sha256: [3; 32],
        };
        let object = |path: &str| ImmutableObjectRef {
            object_key: source.source_object_key(path).unwrap(),
            provider: ObjectProvider::S3,
            version_id: "version_1".into(),
            scope_sha256: source.exact_storage_scope_sha256,
            content_sha256: [7; 32],
            size_bytes: 64,
        };
        let membership = [2; 32];
        let manifest = object(&format!("_pangrova/prepared/{}.manifest", hex(&membership)));
        let transaction = object(&format!(
            "_transactions/{}-12345678-1234-5678-9abc-def123456789.txn",
            if merged { 2 } else { 1 }
        ));
        let data = merged.then(|| object("data/part.lance"));
        Head {
            source,
            store_incarnation: "generation-1".into(),
            membership,
            schema: [9; 32],
            manifest,
            transaction,
            rows: if merged { 7 } else { 0 },
            data,
        }
    }

    #[test]
    fn event_heads_occupy_the_same_native_name_and_preserve_original_versions() {
        let key = source_head_key(4, &head(false).source).unwrap();
        for merged in [false, true] {
            let h = head(merged);
            assert_eq!(h.version(), if merged { 3 } else { 2 });
            let c = SourceCell::EventHead(Box::new(h));
            assert_eq!(c.key(4).unwrap(), key);
            assert_eq!(SourceCell::decode(&c.encode(3).unwrap()).unwrap(), (3, c));
        }
    }

    #[test]
    fn reject_cross_scope_unpinned_or_partial_event_bases() {
        let reject = |h: Head| assert!(SourceCell::EventHead(Box::new(h)).encode(3).is_err());
        let mut other = head(false);
        other.manifest.scope_sha256 = [5; 32];
        reject(other);
        let mut stale = head(true);
        stale.transaction = head(false).transaction;
        reject(stale);
        let mut empty = head(false);
        empty.rows = 3;
        reject(empty);
        let mut unpinned = head(true);
        unpinned.data.as_mut().unwrap().version_id = "null".into();
        reject(unpinned);
        let mut indirect = head(true);
        indirect.data.as_mut().unwrap().object_key = "tables/items/data/nested/part.lance".into();
        reject(indirect);
        let mut oversize = head(false);
        oversize.manifest.size_bytes = MAX_METADATA_BYTES as i64;
        reject(oversize);
    }
}
