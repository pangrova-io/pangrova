// SPDX-License-Identifier: Apache-2.0
//! Bounded evidence from the original empty v2 SDK CREATE. This is not a
//! snapshot, a model declaration, a table-read policy, or permission to write.
mod positive;
pub use positive::{OrdinaryPositiveHistory,require_owner as require_positive_owner};
mod first;
pub use first::{OrdinaryFirstCommit,OrdinaryFirstHistory};
mod append;
pub use append::{OrdinaryAppendPreparation, OrdinaryAppendPage, OrdinaryAppendObservation, OrdinaryAppendOwner, OrdinaryAppendObject, OrdinaryAppendTransfer, OrdinaryAppendSlot};
mod seed;
use super::catalog::{append_name, read_name};
use crate::{
    managed::format::canonical_root,
    object::ImmutableObjectRef,
    storage::{CodecError, Cursor},
};
pub use seed::{OrdinaryCreateSeed, OrdinarySeedClaim, OrdinarySeedIntent, OrdinarySeedSlot};
use std::collections::{BTreeMap, BTreeSet};

const MAX_METADATA_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryInitial {
    pub metadata: ImmutableObjectRef,
    pub fields: BTreeMap<u32, String>,
}

impl OrdinaryInitial {
    pub(super) fn require_location(
        &self,
        table: &str,
        uri: &str,
        format: u8,
    ) -> Result<(), CodecError> {
        let (provider, bucket, root) = canonical_root(table)?;
        let (actual, host, key) = canonical_root(uri)?;
        if format != 2
            || actual != provider
            || self.metadata.provider != provider
            || host != bucket
            || key != self.metadata.object_key
            || !key
                .strip_prefix(root)
                .is_some_and(|p| p.starts_with("/metadata/"))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.metadata.scope_sha256 == [0; 32] || self.metadata.content_sha256 == [0; 32] {
            return Err(CodecError::Bounds);
        }
        self.metadata.append(out, MAX_METADATA_BYTES)?;
        Self::append_fields(out, &self.fields)
    }

    pub(crate) fn fields_sha256(fields: &BTreeMap<u32, String>) -> Result<[u8; 32], CodecError> {
        use sha2::{Digest, Sha256};
        let mut p = b"PANGROVA-META-ORDINARY-ICEBERG-FIELDS-V17\0".to_vec();
        Self::append_fields(&mut p, fields)?;
        Ok(Sha256::digest(p).into())
    }

    fn append_fields(out: &mut Vec<u8>, fields: &BTreeMap<u32, String>) -> Result<(), CodecError> {
        if fields.is_empty() || fields.len() > 1024 {
            return Err(CodecError::Bounds);
        }
        out.extend((fields.len() as u16).to_be_bytes());
        let mut names = BTreeSet::new();
        for (&id, name) in fields {
            if id == 0 || id > i32::MAX as u32 || !names.insert(name) {
                return Err(CodecError::NonCanonical);
            }
            out.extend(id.to_be_bytes());
            append_name(out, name)?;
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let metadata = ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?;
        let count = r.u16()? as usize;
        if !(1..=1024).contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut fields = BTreeMap::new();
        let mut previous = 0;
        for _ in 0..count {
            let id = u32::from_be_bytes(r.take(4)?.try_into().map_err(|_| CodecError::Truncated)?);
            if id <= previous {
                return Err(CodecError::NonCanonical);
            }
            previous = id;
            fields.insert(id, read_name(r)?);
        }
        let value = Self { metadata, fields };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

impl super::ManagedIcebergTable {
    /// Immutable original SQL CREATE declaration, including its exact initial SDK metadata.
    /// Subsequent appends retain this commitment; the current policy is checked separately.
    pub fn ordinary_native_declaration(&self)->Result<[u8;32],CodecError>{
        use sha2::{Digest,Sha256};
        if self.head_revision!=1||self.ordinary.is_none()||self.generated.is_some()||self.previous_metadata_location.is_some(){return Err(CodecError::Inconsistent);}
        let mut b=b"PANGROVA-META-ORIGINAL-ORDINARY-ICEBERG-CREATE-V17\0".to_vec();self.append(&mut b)?;Ok(Sha256::digest(b).into())
    }
}
