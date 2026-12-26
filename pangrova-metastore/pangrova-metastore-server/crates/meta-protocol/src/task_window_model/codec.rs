//! Bounded scalar fields and immutable manifest references shared by window records, actions
//! and receipts.
use super::MAX_TASK_WINDOW_MANIFEST_BYTES;
use crate::codec::{CodecError, Cursor};
use crate::command_model::{framed, read_frame, text};
use crate::immutable_root_ref::ImmutableObjectRef;

pub(super) const MANIFEST_REF_MAX_BYTES: usize = 4096;

pub(super) fn read_digest(r: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
pub(super) fn require_digest(value: &[u8; 32]) -> Result<(), CodecError> {
    if *value == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
pub(super) fn bound_text(value: &str, max_chars: usize) -> Result<(), CodecError> {
    text(value)?;
    if value.chars().count() > max_chars || value.contains('\0') {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
pub(super) fn read_bound_text(
    r: &mut Cursor<'_>,
    max_chars: usize,
    max_bytes: usize,
) -> Result<String, CodecError> {
    let value = String::from_utf8(read_frame(r, max_bytes)?).map_err(|_| CodecError::Utf8)?;
    bound_text(&value, max_chars)?;
    Ok(value)
}
pub(super) fn read_flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
pub(super) fn read_attempt_id(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    let id: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
    require_attempt_id(id)?;
    Ok(id)
}
pub(super) fn require_attempt_id(id: [u8; 16]) -> Result<(), CodecError> {
    if id == [0; 16] {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}

pub fn manifest_ref_canonical_bytes(value: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
    value.validate(MAX_TASK_WINDOW_MANIFEST_BYTES)?;
    require_digest(&value.scope_sha256)?;
    require_digest(&value.content_sha256)?;
    let mut out = Vec::new();
    value.append(&mut out, MAX_TASK_WINDOW_MANIFEST_BYTES)?;
    if out.len() > MANIFEST_REF_MAX_BYTES {
        return Err(CodecError::Bounds);
    }
    Ok(out)
}
pub fn read_manifest_ref_bytes(bytes: &[u8]) -> Result<ImmutableObjectRef, CodecError> {
    if bytes.is_empty() || bytes.len() > MANIFEST_REF_MAX_BYTES {
        return Err(CodecError::Bounds);
    }
    let mut c = Cursor::new(bytes);
    let value = ImmutableObjectRef::read(&mut c, MAX_TASK_WINDOW_MANIFEST_BYTES)?;
    c.finish()?;
    require_digest(&value.scope_sha256)?;
    require_digest(&value.content_sha256)?;
    Ok(value)
}
pub(super) fn write_manifest(
    out: &mut Vec<u8>,
    value: &ImmutableObjectRef,
) -> Result<(), CodecError> {
    let bytes = manifest_ref_canonical_bytes(value)?;
    framed(out, &bytes)?;
    Ok(())
}
pub(super) fn read_manifest(r: &mut Cursor<'_>) -> Result<ImmutableObjectRef, CodecError> {
    read_manifest_ref_bytes(&read_frame(r, MANIFEST_REF_MAX_BYTES)?)
}
pub(super) fn write_manifest_optional(
    out: &mut Vec<u8>,
    value: Option<&ImmutableObjectRef>,
) -> Result<(), CodecError> {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            write_manifest(out, value)?;
        }
    }
    Ok(())
}
pub(super) fn read_manifest_optional(
    r: &mut Cursor<'_>,
) -> Result<Option<ImmutableObjectRef>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(read_manifest(r)?)),
        _ => Err(CodecError::NonCanonical),
    }
}
