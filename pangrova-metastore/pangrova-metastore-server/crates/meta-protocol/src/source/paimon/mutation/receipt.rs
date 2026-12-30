// SPDX-License-Identifier: Apache-2.0
//! Original PPD1 exclusively: the immutable SDK receipt digest is compared to its genuine Native
//! completion before any units, effects, seed or seal can count toward a write.
use super::*;
use crate::source::task::frames::{
    encode_task_admission_seal, TaskAdmissionSealRequest, TaskAttemptId,
};
use meta_capability::original_v2::pangrova::protocol::v2::ExactObjectRevisionRef;
use prost::Message;
use std::collections::BTreeSet;

pub(super) fn require(
    bytes: &[u8],
    attempt: &TaskAttemptId,
    seed: Hash,merge:bool,oss:bool,
) -> Result<Hash, CodecError> {
    let mut r = bytes
        .strip_prefix(if merge {b"PPM1"}else{b"PPD1"})
        .ok_or(CodecError::Inconsistent)?;
    let raw_seal = frame(&mut r)?;
    let seal = TaskAdmissionSealRequest::decode(raw_seal).map_err(|_| CodecError::NonCanonical)?;
    if encode_task_admission_seal(&seal) != raw_seal
        || seal.attempt.as_ref() != Some(attempt)
        || !seal.protocol.as_ref().is_some_and(|v| v.major == 2)
        || seal.deadline_epoch_ms <= 0
    {
        return Err(CodecError::Inconsistent);
    }
    let checksum = seal
        .canonical_request_checksum
        .ok_or(CodecError::Inconsistent)?;
    let request: Hash = checksum
        .digest
        .as_slice()
        .try_into()
        .map_err(|_| CodecError::Bounds)?;
    require_hash(&request)?;
    if checksum.algorithm != 1 {
        return Err(CodecError::Inconsistent);
    }
    let _allocation = hex(frame(&mut r)?)?;
    if hex(frame(&mut r)?)? != seed {
        return Err(CodecError::Inconsistent);
    }
    let prefix = std::str::from_utf8(frame(&mut r)?).map_err(|_| CodecError::NonCanonical)?;
    if prefix.len() > 128
        || !prefix.ends_with('-')
        || !prefix.contains("pg-")
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(CodecError::Inconsistent);
    }
    let buckets = num(&mut r)?;
    let slots = num(&mut r)?;
    let count = num(&mut r)?;
    if slots == 0
        || buckets == 0
        || buckets
            .checked_mul(slots)
            .is_none_or(|s| !(2..=256).contains(&s))
        || count > buckets
    {
        return Err(CodecError::Bounds);
    }
    let mut prior = None;
    let mut uris = BTreeSet::new();
    for _ in 0..count {
        let bucket = num(&mut r)?;
        let outputs = num(&mut r)?;
        if bucket >= buckets
            || prior.is_some_and(|old| old >= bucket)
            || outputs == 0
            || outputs > slots
        {
            return Err(CodecError::Inconsistent);
        }
        prior = Some(bucket);
        for ordinal in 0..outputs {
            if num(&mut r)? != ordinal {
                return Err(CodecError::NonCanonical);
            }
            let uri = std::str::from_utf8(frame(&mut r)?).map_err(|_| CodecError::NonCanonical)?;
            let original = frame(&mut r)?;
            let rev =
                ExactObjectRevisionRef::decode(original).map_err(|_| CodecError::NonCanonical)?;
            let key = uri
                .strip_prefix(if oss{"oss://"}else{"s3://"})
                .and_then(|p| p.split_once('/'))
                .map(|(_, k)| k);
            if rev.encode_to_vec() != original
                || rev.provider != if oss {2} else {1}
                || rev.scope_sha256.len() != 32
                || rev.scope_sha256.iter().all(|b| *b == 0)
                || rev.version_id.is_empty()
                || !rev.size_bytes.is_some_and(|v| v > 0)
                || key != Some(rev.object_key.as_str())
                || !rev.object_key.ends_with(&format!(
                    "/bucket-{bucket}/{prefix}{}-{ordinal}.parquet",
                    crate::source::publication::hex(&request)
                ))
                || !uris.insert(uri)
            {
                return Err(CodecError::Inconsistent);
            }
            hex(frame(&mut r)?)?;
        }
        let _sdk = frame(&mut r)?;
        let prior_sequence = signed(&mut r)?;
        let input = signed(&mut r)?;
        let physical = signed(&mut r)?;
        let logical = signed(&mut r)?;
        if prior_sequence < -1
            || input <= 0
            || physical <= 0
            || logical <= 0
            || logical > physical
            || physical > input
            || !merge && logical != input
        {
            return Err(CodecError::Inconsistent);
        }
        hex(frame(&mut r)?)?;
    }
    if !r.is_empty() {
        return Err(CodecError::NonCanonical);
    }
    Ok(request)
}

fn number<const N: usize>(r: &mut &[u8]) -> Result<[u8; N], CodecError> {
    let v = r
        .get(..N)
        .ok_or(CodecError::Truncated)?
        .try_into()
        .map_err(|_| CodecError::Bounds)?;
    *r = &r[N..];
    Ok(v)
}
fn num(r: &mut &[u8]) -> Result<u32, CodecError> {
    Ok(u32::from_be_bytes(number(r)?))
}
fn signed(r: &mut &[u8]) -> Result<i64, CodecError> {
    Ok(i64::from_be_bytes(number(r)?))
}
fn frame<'a>(r: &mut &'a [u8]) -> Result<&'a [u8], CodecError> {
    let n = num(r)? as usize;
    let v = r.get(..n).ok_or(CodecError::Truncated)?;
    if v.is_empty() {
        return Err(CodecError::Bounds);
    }
    *r = &r[n..];
    Ok(v)
}
fn hex(b: &[u8]) -> Result<Hash, CodecError> {
    if b.len() != 64 {
        return Err(CodecError::Bounds);
    }
    fn digit(x: u8) -> Result<u8, CodecError> {
        match x {
            b'0'..=b'9' => Ok(x - b'0'),
            b'a'..=b'f' => Ok(10 + x - b'a'),
            _ => Err(CodecError::NonCanonical),
        }
    }
    let mut out = [0u8; 32];
    for (i, pair) in b.chunks_exact(2).enumerate() {
        out[i] = (digit(pair[0])? << 4) | digit(pair[1])?;
    }
    require_hash(&out)?;
    Ok(out)
}

pub(super) fn empty(raw: &[u8],merge:bool) -> bool {
    let Some(mut bytes) = raw.strip_prefix(if merge {b"PPM1"}else{b"PPD1"}) else {
        return false;
    };
    for _ in 0..4 {
        if frame(&mut bytes).is_err() {
            return false;
        }
    }
    matches!((num(&mut bytes),num(&mut bytes),num(&mut bytes)),(Ok(b),Ok(s),Ok(0))
        if b>0 && s>0 && b.checked_mul(s).is_some_and(|v|(2..=256).contains(&v)))
        && bytes.is_empty()
}
