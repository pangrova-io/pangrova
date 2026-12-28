//! Namespace records and the bounded property sets used in creation and alteration.
use super::catalog::{printable, read_name, require_name, revision};
use crate::{
    command::{framed, read_frame},
    storage::{CodecError, Cursor},
};

pub const MAX_PROPERTIES: usize = 128;
pub const MAX_PROPERTY_BYTES: usize = 1024;
pub const MAX_PROPERTY_TOTAL_BYTES: usize = 16 * 1024;

fn property_count(count: usize) -> Result<u16, CodecError> {
    if count > MAX_PROPERTIES {
        return Err(CodecError::Bounds);
    }
    u16::try_from(count).map_err(|_| CodecError::Bounds)
}

fn read_count(r: &mut Cursor<'_>) -> Result<usize, CodecError> {
    let count = usize::from(r.u16()?);
    property_count(count)?;
    Ok(count)
}

// Only UTF-8 content counts against the aggregate budget, excluding frame headers.
fn property_bytes(total: usize, key: &str, value: &str) -> Result<usize, CodecError> {
    printable(key, MAX_PROPERTY_BYTES)?;
    printable(value, MAX_PROPERTY_BYTES)?;
    total
        .checked_add(key.len())
        .and_then(|n| n.checked_add(value.len()))
        .ok_or(CodecError::Bounds)
}

/// Bound both a single input set and the final set after applying an alteration.
pub fn require_property_budget(entries: &[(String, String)]) -> Result<(), CodecError> {
    property_count(entries.len())?;
    let mut total = 0;
    for (key, value) in entries {
        total = property_bytes(total, key, value)?;
        if total > MAX_PROPERTY_TOTAL_BYTES {
            return Err(CodecError::Bounds);
        }
    }
    Ok(())
}

fn ordered(entries: &[(String, String)]) -> bool {
    entries
        .windows(2)
        .all(|w| w[0].0.as_bytes() < w[1].0.as_bytes())
}

fn write_properties<'a>(
    out: &mut Vec<u8>,
    entries: impl ExactSizeIterator<Item = &'a (String, String)>,
) -> Result<(), CodecError> {
    out.extend(property_count(entries.len())?.to_be_bytes());
    for (key, value) in entries {
        framed(out, key.as_bytes())?;
        framed(out, value.as_bytes())?;
    }
    Ok(())
}

// Requests accept unordered inputs. Sort bounded references for the canonical
// intent without copying the original strings or normalizing persisted cells.
pub(super) fn append_properties(
    out: &mut Vec<u8>,
    entries: &[(String, String)],
) -> Result<(), CodecError> {
    require_property_budget(entries)?;
    let mut sorted: Vec<_> = entries.iter().collect();
    sorted.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    if sorted.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(CodecError::Inconsistent);
    }
    write_properties(out, sorted.into_iter())
}

pub(super) fn read_properties(r: &mut Cursor<'_>) -> Result<Vec<(String, String)>, CodecError> {
    let count = read_count(r)?;
    let mut entries = Vec::with_capacity(count);
    let mut total = 0;
    for _ in 0..count {
        let key =
            String::from_utf8(read_frame(r, MAX_PROPERTY_BYTES)?).map_err(|_| CodecError::Utf8)?;
        let value =
            String::from_utf8(read_frame(r, MAX_PROPERTY_BYTES)?).map_err(|_| CodecError::Utf8)?;
        total = property_bytes(total, &key, &value)?;
        if total > MAX_PROPERTY_TOTAL_BYTES {
            return Err(CodecError::Inconsistent);
        }
        entries.push((key, value));
    }
    if !ordered(&entries) {
        return Err(CodecError::Inconsistent);
    }
    Ok(entries)
}

pub(super) fn append_removals(out: &mut Vec<u8>, removals: &[String]) -> Result<(), CodecError> {
    let count = property_count(removals.len())?;
    for key in removals {
        require_name(key)?;
    }
    let mut sorted: Vec<_> = removals.iter().collect();
    sorted.sort_unstable();
    if sorted.windows(2).any(|w| w[0] == w[1]) {
        return Err(CodecError::Inconsistent);
    }
    out.extend(count.to_be_bytes());
    for key in sorted {
        framed(out, key.as_bytes())?;
    }
    Ok(())
}

pub(super) fn read_removals(r: &mut Cursor<'_>) -> Result<Vec<String>, CodecError> {
    let count = read_count(r)?;
    (0..count).map(|_| read_name(r)).collect()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergNamespace {
    pub tenant: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub namespace: String,
    pub properties: Vec<(String, String)>,
    pub revision: u64,
}

impl ManagedIcebergNamespace {
    pub(super) fn validate(&self) -> Result<(), CodecError> {
        require_name(&self.tenant)?;
        require_name(&self.catalog)?;
        require_name(&self.catalog_incarnation)?;
        revision(self.catalog_revision)?;
        require_name(&self.namespace)?;
        require_property_budget(&self.properties)?;
        if !ordered(&self.properties) {
            return Err(CodecError::NonCanonical);
        }
        revision(self.revision)?;
        Ok(())
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        for name in [
            &self.tenant,
            &self.catalog,
            &self.catalog_incarnation,
            &self.namespace,
        ] {
            framed(out, name.as_bytes())?;
        }
        out.extend(self.catalog_revision.to_be_bytes());
        write_properties(out, self.properties.iter())?;
        out.extend(self.revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            tenant: read_name(r)?,
            catalog: read_name(r)?,
            catalog_incarnation: read_name(r)?,
            namespace: read_name(r)?,
            catalog_revision: revision(r.u64()?)?,
            properties: read_properties(r)?,
            revision: revision(r.u64()?)?,
        };
        Ok(value)
    }
}
