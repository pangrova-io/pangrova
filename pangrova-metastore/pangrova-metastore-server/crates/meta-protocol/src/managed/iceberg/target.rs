// SPDX-License-Identifier: Apache-2.0
use super::catalog::{append_name, read_name};
use crate::storage::{CodecError, Cursor};

/// Name is part of the attested statement. Rename resolution follows the UUID,
/// but a command authorized under an earlier name must be selected again.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedTableTarget {
    pub tenant: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub schema: String,
    pub table: String,
    pub table_uuid: [u8; 16],
}

impl ManagedTableTarget {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for name in [
            &self.tenant,
            &self.catalog,
            &self.catalog_incarnation,
            &self.schema,
            &self.table,
        ] {
            append_name(p, name)?;
        }
        if self.table_uuid == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.table_uuid);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: read_name(r)?,
            catalog: read_name(r)?,
            catalog_incarnation: read_name(r)?,
            schema: read_name(r)?,
            table: read_name(r)?,
            table_uuid: super::uuid_bytes(
                r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            )?,
        })
    }
}
