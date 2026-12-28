// SPDX-License-Identifier: Apache-2.0
//! The UUID identifies an immutable native table. The exact storage root has a second
//! exclusive key, independent of its current tenant/catalog/name. Dropping a name cannot
//! attest physical purge. A retained pair carries only the two small retirement witnesses.
use super::{
    catalog::{append_name, read_name, source_prefix},
    table::{append_location, read_location, require_location, uuid_bytes},
    ManagedIcebergTable,
};
use crate::{
    index::Hash,
    storage::{CodecError, Cursor},
};
use meta_common::digest::sha256;

pub fn table_uuid_key(generation: u64, uuid: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    let mut key = source_prefix(generation, 3)?;
    key.extend(uuid_bytes(uuid)?);
    Ok(key)
}

fn location_key(generation: u64, root: Hash) -> Result<Vec<u8>, CodecError> {
    if root == [0; 32] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = source_prefix(generation, 4)?;
    key.extend(root);
    Ok(key)
}

/// An absolute local path, file:/ and file:/// spellings share one identity. Object
/// storage scheme aliases, host letter case and terminal separators are not new roots.
/// Reject ambiguous components without interpreting them using a server filesystem.
pub(super) fn root_hash(location: &str) -> Result<Hash, CodecError> {
    require_location(location)?;
    let input = location.trim_end_matches('/');
    if input.is_empty() || input.contains(['%', '?', '#', '\\']) || location.trim() != location {
        return Err(CodecError::NonCanonical);
    }
    let (prefix, parts) = if let Some(path) = input
        .strip_prefix("file:///")
        .or_else(|| input.strip_prefix("file:/"))
        .or_else(|| input.strip_prefix('/'))
    {
        (String::from("file:///"), path)
    } else {
        let (scheme, rest) = input.split_once("://").ok_or(CodecError::NonCanonical)?;
        let (host, path) = rest.split_once('/').ok_or(CodecError::NonCanonical)?;
        if host.is_empty()
            || host.split('.').any(|label| {
                label.is_empty()
                    || label.starts_with('-')
                    || label.ends_with('-')
                    || !label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(CodecError::NonCanonical);
        }
        let scheme = match scheme.to_ascii_lowercase().as_str() {
            "s3" | "s3a" | "s3n" => "s3",
            "oss" => "oss",
            _ => return Err(CodecError::NonCanonical),
        };
        (format!("{scheme}://{}/", host.to_ascii_lowercase()), path)
    };
    if parts
        .split('/')
        .any(|component| matches!(component, "" | "." | ".."))
    {
        return Err(CodecError::NonCanonical);
    }
    Ok(sha256(format!("{prefix}{parts}").as_bytes()))
}

pub fn table_root_key(generation: u64, location: &str) -> Result<Vec<u8>, CodecError> {
    location_key(generation, root_hash(location)?)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergTableAddress {
    pub tenant: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub namespace: String,
    pub table: String,
    pub location: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergIdentity {
    Current {
        table_uuid: [u8; 16],
        binding: Box<IcebergTableAddress>,
    },
    Retained {
        table_uuid: [u8; 16],
        root_sha256: Hash,
    },
}

impl ManagedIcebergTable {
    pub fn identity(&self) -> IcebergIdentity {
        IcebergIdentity::Current {
            table_uuid: self.table_uuid,
            binding: Box::new(IcebergTableAddress {
                tenant: self.tenant.clone(),
                catalog: self.catalog.clone(),
                catalog_incarnation: self.catalog_incarnation.clone(),
                namespace: self.namespace.clone(),
                table: self.table.clone(),
                location: self.location.clone(),
            }),
        }
    }
    pub fn retained(&self) -> Result<IcebergIdentity, CodecError> {
        Ok(IcebergIdentity::Retained {
            table_uuid: uuid_bytes(self.table_uuid)?,
            root_sha256: root_hash(&self.location)?,
        })
    }
}

impl IcebergIdentity {
    fn uuid(&self) -> [u8; 16] {
        match self {
            Self::Current { table_uuid, .. } | Self::Retained { table_uuid, .. } => *table_uuid,
        }
    }
    pub fn uuid_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        table_uuid_key(generation, self.uuid())
    }
    pub fn root_key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Current { binding, .. } => table_root_key(generation, &binding.location),
            Self::Retained { root_sha256, .. } => location_key(generation, *root_sha256),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.extend(uuid_bytes(self.uuid())?);
        match self {
            Self::Current { binding: v, .. } => {
                p.push(1);
                for part in [
                    &v.tenant,
                    &v.catalog,
                    &v.catalog_incarnation,
                    &v.namespace,
                    &v.table,
                ] {
                    append_name(p, part)?;
                }
                root_hash(&v.location)?;
                append_location(p, &v.location)?;
            }
            Self::Retained { root_sha256, .. } => {
                if *root_sha256 == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                p.extend(root_sha256);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let table_uuid = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        match r.u8()? {
            1 => Ok(Self::Current {
                table_uuid,
                binding: Box::new(IcebergTableAddress {
                    tenant: read_name(r)?,
                    catalog: read_name(r)?,
                    catalog_incarnation: read_name(r)?,
                    namespace: read_name(r)?,
                    table: read_name(r)?,
                    location: read_location(r)?,
                }),
            }),
            2 => Ok(Self::Retained {
                table_uuid,
                root_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            }),
            _ => Err(CodecError::NonCanonical),
        }
    }
}
