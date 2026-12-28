//! Stable catalog names, revisions and generation-scoped name indexes.
use crate::{
    command::{framed, read_frame, text},
    storage::{CodecError, Cursor},
};

pub const MAX_IDENTIFIER_BYTES: usize = 256;

// Both catalog names and native locations exclude blank/control text.
// The wildcard restriction belongs only to names.
pub(super) fn printable(value: &str, max: usize) -> Result<(), CodecError> {
    text(value)?;
    if value.len() > max || value.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

pub(super) fn require_name(value: &str) -> Result<(), CodecError> {
    printable(value, MAX_IDENTIFIER_BYTES)?;
    if value == "*" {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

pub(super) fn append_name(out: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    require_name(value)?;
    framed(out, value.as_bytes())
}

pub(super) fn read_name(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let value =
        String::from_utf8(read_frame(r, MAX_IDENTIFIER_BYTES)?).map_err(|_| CodecError::Utf8)?;
    require_name(&value)?;
    Ok(value)
}

/// Catalog revisions cross the Java boundary as positive signed longs.
pub(super) fn revision(value: u64) -> Result<u64, CodecError> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(value)
}

/// Namespace and table revisions share one positive signed range. An
/// exhausted revision is valid for reads and drops but cannot advance.
pub fn next_revision(current: u64) -> Result<Option<u64>, CodecError> {
    revision(current)?;
    Ok((current < i64::MAX as u64).then(|| current + 1))
}

// Only the leaf is ordered. All parent names remain framed for exact prefix
// scans, as do names in commands, receipts and state values. NUL is excluded
// by require_name, so a shorter name sorts before every extension. The NUL
// and layout version occupy the same two bytes as the old length prefix.
fn append_ordered_leaf(key: &mut Vec<u8>, name: &str) -> Result<(), CodecError> {
    const ORDERED_NAME_VERSION: u8 = 2;
    require_name(name)?;
    key.extend(name.as_bytes());
    key.extend([0, ORDERED_NAME_VERSION]);
    Ok(())
}

pub fn namespace_key(
    generation: u64,
    tenant: &str,
    catalog: &str,
    incarnation: &str,
    namespace: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = namespace_prefix(generation, tenant, catalog, incarnation)?;
    append_ordered_leaf(&mut key, namespace)?;
    Ok(key)
}

pub fn namespace_prefix(
    generation: u64,
    tenant: &str,
    catalog: &str,
    incarnation: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = source_prefix(generation, 1)?;
    append_name(&mut key, tenant)?;
    append_name(&mut key, catalog)?;
    append_name(&mut key, incarnation)?;
    Ok(key)
}

pub fn table_key(
    generation: u64,
    tenant: &str,
    catalog: &str,
    incarnation: &str,
    namespace: &str,
    table: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = table_prefix(generation, tenant, catalog, incarnation, namespace)?;
    append_ordered_leaf(&mut key, table)?;
    Ok(key)
}

pub fn table_prefix(
    generation: u64,
    tenant: &str,
    catalog: &str,
    incarnation: &str,
    namespace: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = source_prefix(generation, 2)?;
    append_name(&mut key, tenant)?;
    append_name(&mut key, catalog)?;
    append_name(&mut key, incarnation)?;
    append_name(&mut key, namespace)?;
    Ok(key)
}

pub fn managed_iceberg_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    source_prefix(generation, 0)
}

pub(super) fn source_prefix(generation: u64, kind: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = crate::state::generation_prefix(generation)?;
    key.extend([32, 1]);
    framed(
        &mut key,
        crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    )?;
    key.push(kind);
    Ok(key)
}
