// SPDX-License-Identifier: Apache-2.0
//! SQL CREATE binds the SDK declaration to exact models at publication.
//! Only a live table owns a reverse index. A retained native root does not.
use super::{
    catalog::{append_name, read_name},
    table::uuid_bytes,
    ManagedIcebergTable,
};
use crate::{
    command::framed,
    index::Hash,
    managed::format::canonical_root,
    object::ImmutableObjectRef,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::embedding::Model,
    state::generation_prefix,
    storage::{CodecError, Cursor},
};

pub const MODEL_REFERENCE_TAG: u8 = 81;
const MAX_MODELS: usize = 64;

fn bytes<const N: usize>(r: &mut Cursor<'_>) -> Result<[u8; N], CodecError> {
    r.take(N)?.try_into().map_err(|_| CodecError::Truncated)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinnedModelRevision {
    pub name: String,
    pub incarnation: [u8; 16],
    pub version: u32,
    pub dimension: u32,
    pub digest: Hash,
}

impl PinnedModelRevision {
    pub fn matches(&self, model: &Model) -> Result<bool, CodecError> {
        Ok(self.name == model.name
            && self.incarnation == model.incarnation
            && self.dimension == model.dimension
            && self.version == model.version
            && self.digest == model.digest()?)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedColumns {
    pub metadata: ImmutableObjectRef,
    pub snapshot: Option<(u64, u64)>,
    pub declaration: Hash,
    pub models: Vec<PinnedModelRevision>,
}

const MAX_METADATA_BYTES: u64 = 64 * 1024 * 1024;
impl GeneratedColumns {
    pub(super) fn require_location(
        &self,
        root: &str,
        uri: &str,
        version: u8,
    ) -> Result<(), CodecError> {
        let (table_provider, bucket, prefix) = canonical_root(root)?;
        let (provider, metadata_bucket, key) = canonical_root(uri)?;
        self.metadata.validate(MAX_METADATA_BYTES)?;
        if version != 2
            || table_provider != provider
            || provider != self.metadata.provider
            || bucket != metadata_bucket
            || key != self.metadata.object_key
            || key
                .strip_prefix(prefix)
                .is_none_or(|suffix| !suffix.starts_with("/metadata/"))
            || self.metadata.scope_sha256 == [0; 32]
            || self.metadata.content_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.declaration == [0; 32]
            || !(1..=MAX_MODELS).contains(&self.models.len())
            || self.models.windows(2).any(|p| p[0].name >= p[1].name)
        {
            return Err(CodecError::NonCanonical);
        }
        out.extend(self.declaration);
        out.push(self.models.len() as u8);
        for model in &self.models {
            if model.name == "*"
                || model.incarnation == [0; 16]
                || model.version > i32::MAX as u32
                || !(1..=65535).contains(&model.dimension)
                || model.digest == [0; 32]
            {
                return Err(CodecError::Bounds);
            }
            append_name(out, &model.name)?;
            out.extend(model.incarnation);
            out.extend(model.version.to_be_bytes());
            out.extend(model.dimension.to_be_bytes());
            out.extend(model.digest);
        }
        self.metadata.append(out, MAX_METADATA_BYTES)?;
        out.push(u8::from(self.snapshot.is_some()));
        if let Some((snapshot, sequence)) = self.snapshot {
            out.extend(super::revision(snapshot)?.to_be_bytes());
            out.extend(super::revision(sequence)?.to_be_bytes());
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let declaration = bytes(r)?;
        let count = r.u8()? as usize;
        if !(1..=MAX_MODELS).contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut models = Vec::with_capacity(count);
        for _ in 0..count {
            models.push(PinnedModelRevision {
                name: read_name(r)?,
                incarnation: bytes(r)?,
                version: u32::from_be_bytes(bytes(r)?),
                dimension: u32::from_be_bytes(bytes(r)?),
                digest: bytes(r)?,
            });
        }
        let metadata = ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?;
        let snapshot = match r.u8()? {
            0 => None,
            1 => Some((r.u64()?, r.u64()?)),
            _ => return Err(CodecError::NonCanonical),
        };
        let value = Self {
            metadata,
            snapshot,
            declaration,
            models,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelReference {
    pub tenant: String,
    pub name: String,
    pub table_uuid: [u8; 16],
    pub declaration: Hash,
}

impl ManagedIcebergTable {
    pub fn model_references(&self) -> impl Iterator<Item = ModelReference> + '_ {
        self.generated.iter().flat_map(move |generated| {
            generated.models.iter().map(move |model| ModelReference {
                tenant: self.tenant.clone(),
                name: model.name.clone(),
                table_uuid: self.table_uuid,
                declaration: generated.declaration,
            })
        })
    }
}
impl ModelReference {
    pub fn prefix(generation: u64, tenant: &str, name: &str) -> Result<Vec<u8>, CodecError> {
        let mut key = generation_prefix(generation)?;
        key.extend([MODEL_REFERENCE_TAG, 1]);
        framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        // Registry names can exceed the Iceberg identifier limit. Such
        // models still admit a management lookup for the empty prefix.
        framed(&mut key, tenant.as_bytes())?;
        framed(&mut key, name.as_bytes())?;
        Ok(key)
    }
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut key = Self::prefix(generation, &self.tenant, &self.name)?;
        key.extend(uuid_bytes(self.table_uuid)?);
        Ok(key)
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.declaration == [0; 32] || self.name == "*" {
            return Err(CodecError::Bounds);
        }
        append_name(out, &self.tenant)?;
        append_name(out, &self.name)?;
        out.extend(uuid_bytes(self.table_uuid)?);
        out.extend(self.declaration);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: read_name(r)?,
            name: read_name(r)?,
            table_uuid: bytes(r)?,
            declaration: bytes(r)?,
        })
    }
}

#[cfg(test)]
mod location_tests {
    use super::*;
    use crate::object::ObjectProvider;

    #[test]
    fn generated_metadata_binds_original_provider_bucket_root_key_and_version() {
        for (scheme, provider) in [("s3", ObjectProvider::S3), ("oss", ObjectProvider::Oss)] {
            let key = "db/table/metadata/v1.metadata.json";
            let uri = format!("{scheme}://warehouse/{key}");
            let root = format!("{scheme}://warehouse/db/table");
            let mut head = GeneratedColumns {
                metadata: ImmutableObjectRef {
                    provider,
                    scope_sha256: [1; 32],
                    object_key: key.into(),
                    version_id: "original-version".into(),
                    size_bytes: 100,
                    content_sha256: [2; 32],
                },
                snapshot: None,
                declaration: [3; 32],
                models: Vec::new(),
            };
            assert!(head.require_location(&root, &uri, 2).is_ok());
            for alternate in [
                uri.replace("warehouse/", "other/"),
                uri.replace("/table/", "/table2/"),
                uri.replace("v1.metadata", "v2.metadata"),
                uri.replace("/metadata/", "/metadata/../"),
                uri.replace("warehouse/", "actor@warehouse/"),
            ] {
                assert!(head.require_location(&root, &alternate, 2).is_err());
            }
            assert!(head.require_location(&root, &uri, 1).is_err());
            head.metadata.provider = if provider == ObjectProvider::S3 {
                ObjectProvider::Oss
            } else {
                ObjectProvider::S3
            };
            assert!(head.require_location(&root, &uri, 2).is_err());
            head.metadata.provider = provider;
            head.metadata.version_id = "null".into();
            assert!(head.require_location(&root, &uri, 2).is_err());
        }
    }
}
