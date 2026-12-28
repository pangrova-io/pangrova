// SPDX-License-Identifier: Apache-2.0
//! The operator's complete immutable SDK roster for one signed snapshot.
//! This is separate from native format membership and from execution authority.
use super::{CodecError, Cursor, IcebergReadPolicy, MAX_ACL_CELL_BYTES};
use crate::{
    managed::format::MAX_NATIVE_METADATA_BYTES,
    object::{ImmutableObjectRef, ObjectProvider},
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
        let (root, _) = self
            .metadata
            .object_key
            .rsplit_once("/metadata/")
            .ok_or(CodecError::Inconsistent)?;
        if self.metadata.provider != ObjectProvider::S3 || root.is_empty() {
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
