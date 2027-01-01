//! The native table UUID, location chain and supported Iceberg format versions.
use super::catalog::{printable, read_name, require_name, revision};
use crate::{
    command::{framed, read_frame},
    source::acl::TableIdentity,
    storage::{CodecError, Cursor},
};

pub const MAX_LOCATION_BYTES: usize = 4096;
// Heads are positive signed 64-bit values. The high bit indicates that a
// classification revision follows, including after the final tag is removed.
const TAGS: u64 = 1 << 63;
// Format versions occupy the low seven bits. Ordinary rows keep their exact encoding.
const GENERATED: u8 = 1 << 7;
const ORDINARY: u8 = 1 << 6;

pub(super) fn require_location(value: &str) -> Result<(), CodecError> {
    printable(value, MAX_LOCATION_BYTES)
}

pub(super) fn append_location(out: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    require_location(value)?;
    framed(out, value.as_bytes())
}

pub(super) fn read_location(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let value =
        String::from_utf8(read_frame(r, MAX_LOCATION_BYTES)?).map_err(|_| CodecError::Utf8)?;
    require_location(&value)?;
    Ok(value)
}

pub(super) fn require_advance(previous: &str, next: &str) -> Result<(), CodecError> {
    if previous == next {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

pub(super) fn checked_format(version: u8) -> Result<u8, CodecError> {
    if !(1..=3).contains(&version) {
        return Err(CodecError::Bounds);
    }
    Ok(version)
}

pub(super) fn uuid_bytes(uuid: [u8; 16]) -> Result<[u8; 16], CodecError> {
    if uuid == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    Ok(uuid)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergTable {
    pub ordinary: Option<Box<super::OrdinaryInitial>>,
    pub generated: Option<Box<super::GeneratedColumns>>,
    pub tenant: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub namespace: String,
    pub table: String,
    pub table_uuid: [u8; 16],
    pub location: String,
    pub metadata_location: String,
    pub previous_metadata_location: Option<String>,
    pub format_version: u8,
    pub head_revision: u64,
    pub column_tags: super::ColumnTags,
}

impl ManagedIcebergTable {
    pub(super) fn validate(&self) -> Result<(), CodecError> {
        require_name(&self.tenant)?;
        require_name(&self.catalog)?;
        require_name(&self.catalog_incarnation)?;
        revision(self.catalog_revision)?;
        require_name(&self.namespace)?;
        require_name(&self.table)?;
        uuid_bytes(self.table_uuid)?;
        super::identity::root_hash(&self.location)?;
        require_location(&self.metadata_location)?;
        if let Some(previous) = &self.previous_metadata_location {
            require_location(previous)?;
            require_advance(previous, &self.metadata_location)?;
        }
        checked_format(self.format_version)?;
        if let Some(ordinary) = &self.ordinary {
            if self.generated.is_some() || self.previous_metadata_location.is_some() {
                return Err(CodecError::Inconsistent);
            }
            ordinary.require_location(
                &self.location,
                &self.metadata_location,
                self.format_version,
            )?;
        }
        if let Some(generated) = &self.generated {
            generated.require_location(
                &self.location,
                &self.metadata_location,
                self.format_version,
            )?;
            if generated.snapshot.is_some() != self.previous_metadata_location.is_some() {
                return Err(CodecError::Inconsistent);
            }
        }
        revision(self.head_revision)?;
        Ok(())
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        for value in [
            &self.tenant,
            &self.catalog,
            &self.catalog_incarnation,
            &self.namespace,
            &self.table,
        ] {
            framed(out, value.as_bytes())?;
        }
        out.extend(self.catalog_revision.to_be_bytes());
        out.extend(self.table_uuid);
        framed(out, self.location.as_bytes())?;
        framed(out, self.metadata_location.as_bytes())?;
        match &self.previous_metadata_location {
            None => out.push(0),
            Some(previous) => {
                out.push(1);
                framed(out, previous.as_bytes())?;
            }
        }
        if let Some(generated) = &self.generated {
            out.push(self.format_version | GENERATED);
            generated.append(out)?;
        } else if let Some(ordinary) = &self.ordinary {
            out.push(self.format_version | ORDINARY);
            ordinary.append(out)?;
        } else {
            out.push(self.format_version);
        }
        if self.column_tags.revision == 0 && self.column_tags.bindings.is_empty() {
            out.extend(self.head_revision.to_be_bytes());
            return Ok(());
        }
        out.extend((self.head_revision | TAGS).to_be_bytes());
        self.column_tags.append(out)
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tenant = read_name(r)?;
        let catalog = read_name(r)?;
        let catalog_incarnation = read_name(r)?;
        let namespace = read_name(r)?;
        let table = read_name(r)?;
        let catalog_revision = r.u64()?;
        let table_uuid: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let location = read_location(r)?;
        let metadata_location = read_location(r)?;
        let previous_metadata_location = match r.u8()? {
            0 => None,
            1 => Some(read_location(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let format = r.u8()?;
        let format_version = format & !(GENERATED | ORDINARY);
        if format & GENERATED != 0 && format & ORDINARY != 0 {
            return Err(CodecError::Inconsistent);
        }
        let ordinary = if format & ORDINARY != 0 {
            Some(Box::new(super::OrdinaryInitial::read(r)?))
        } else {
            None
        };
        let generated = if format & GENERATED != 0 {
            Some(Box::new(super::GeneratedColumns::read(r)?))
        } else {
            None
        };
        let encoded = r.u64()?;
        let head_revision = encoded & !TAGS;
        let column_tags = if encoded & TAGS == 0 {
            super::ColumnTags::default()
        } else {
            let tags = super::ColumnTags::read(r)?;
            revision(tags.revision)?;
            tags
        };
        let value = Self {
            tenant,
            catalog,
            catalog_incarnation,
            catalog_revision,
            namespace,
            table,
            table_uuid,
            location,
            metadata_location,
            previous_metadata_location,
            generated,
            ordinary,
            format_version,
            head_revision,
            column_tags,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn table_identity(&self) -> TableIdentity {
        TableIdentity {
            tenant: self.tenant.clone(),
            catalog: self.catalog.clone(),
            schema: self.namespace.clone(),
            table: self.table.clone(),
        }
    }
}
