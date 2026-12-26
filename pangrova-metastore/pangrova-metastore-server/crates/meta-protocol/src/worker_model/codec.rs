//! Worker text framing and the exact feature gate shared by persisted records.
use super::{FEATURE_WORKER_REGISTRY, MAX_METADATA};
use crate::codec::{CodecError, Cursor};
use crate::storage_model::{decode, Kind};

pub(super) fn opt_text(out: &mut Vec<u8>, s: &Option<String>) -> Result<(), CodecError> {
    match s {
        None => out.push(0),
        Some(s) => {
            out.push(1);
            long_text(out, s)?;
        }
    }
    Ok(())
}
pub(super) fn read_optional_text(r: &mut Cursor<'_>) -> Result<Option<String>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(read_long_text(r, MAX_METADATA)?)),
        _ => Err(CodecError::NonCanonical),
    }
}
pub(super) fn long_text(out: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.len() > MAX_METADATA {
        return Err(CodecError::Bounds);
    }
    out.extend(
        u32::try_from(s.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    out.extend(s.as_bytes());
    Ok(())
}
pub(super) fn read_long_text(r: &mut Cursor<'_>, limit: usize) -> Result<String, CodecError> {
    let n = r.u32()? as usize;
    if n > limit {
        return Err(CodecError::Bounds);
    }
    String::from_utf8(r.take(n)?.to_vec()).map_err(|_| CodecError::Utf8)
}
pub(super) fn decode_envelope(
    kind: Kind,
    bytes: &[u8],
    max: usize,
) -> Result<(u64, &[u8]), CodecError> {
    let (rev, features, p) = decode(kind, bytes, FEATURE_WORKER_REGISTRY, max)?;
    if features != FEATURE_WORKER_REGISTRY || rev == 0 {
        return Err(CodecError::Feature);
    }
    Ok((rev, p))
}
