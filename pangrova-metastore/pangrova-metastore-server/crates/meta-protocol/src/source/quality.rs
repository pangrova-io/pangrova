// SPDX-License-Identifier: Apache-2.0
//! Control facts for immutable quality rules. SQL parsing and cron evaluation belong to
//! the authenticated issuer. Measurements and diagnostic history are not state cells.
mod audit;
pub use audit::*;
mod gate;
pub use gate::*;
mod result;
pub use result::*;
mod cell;
mod read;
mod schedule;
pub use read::*;
pub use schedule::*;
mod write;
pub use cell::*;
pub use write::*;

use crate::{
    command::{framed, read_frame, text},
    source::session::id,
    storage::{CodecError, Cursor},
};

fn positive(n: u64) -> Result<(), CodecError> {
    if n == 0 || n > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn field(value: &str, units: usize) -> Result<(), CodecError> {
    text(value)?;
    if value.contains('\0') || value.encode_utf16().count() > units {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn identifier(value: &str) -> Result<(), CodecError> {
    text(value)?;
    if value == "*" || value.len() > 256 || value.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn rule_name(value: &str) -> Result<(), CodecError> {
    field(value, 512)?;
    if value == "*" || value.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn string(r: &mut Cursor<'_>, bytes: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, bytes)?).map_err(|_| CodecError::Utf8)
}

fn optional(r: &mut Cursor<'_>, units: usize) -> Result<Option<String>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(string(r, units * 3)?)),
        _ => Err(CodecError::NonCanonical),
    }
}

/// Name is part of the attested statement. Rename resolution follows the UUID,
/// but a command authorized under an earlier name must be selected again.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityTarget {
    pub tenant: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub schema: String,
    pub table: String,
    pub table_uuid: [u8; 16],
}

impl QualityTarget {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for name in [
            &self.tenant,
            &self.catalog,
            &self.catalog_incarnation,
            &self.schema,
            &self.table,
        ] {
            identifier(name)?;
            framed(p, name.as_bytes())?;
        }
        if self.table_uuid == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.table_uuid);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: string(r, 256)?,
            catalog: string(r, 256)?,
            catalog_incarnation: string(r, 256)?,
            schema: string(r, 256)?,
            table: string(r, 256)?,
            table_uuid: id(r)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum QualitySeverity {
    Info = 1,
    Warning = 2,
    Error = 3,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityDefinition {
    pub name: String,
    pub expression: String,
    pub severity: QualitySeverity,
    pub message: Option<String>,
    pub schedule: Option<String>,
}

impl QualityDefinition {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        rule_name(&self.name)?;
        field(&self.expression, 4096)?;
        framed(p, self.name.as_bytes())?;
        framed(p, self.expression.as_bytes())?;
        p.push(self.severity as u8);
        for (value, units) in [(&self.message, 1024), (&self.schedule, 128)] {
            p.push(u8::from(value.is_some()));
            if let Some(value) = value {
                field(value, units)?;
                framed(p, value.as_bytes())?;
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: string(r, 1536)?,
            expression: string(r, 4096)?,
            severity: match r.u8()? {
                1 => QualitySeverity::Info,
                2 => QualitySeverity::Warning,
                3 => QualitySeverity::Error,
                _ => return Err(CodecError::NonCanonical),
            },
            message: optional(r, 1024)?,
            schedule: optional(r, 128)?,
        })
    }
}
