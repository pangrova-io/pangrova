//! Canonical original version-level segment manifest. Bounded profile only;
//! one exact immutable sidecar, never a row/segment metastore fact.
use sha2::{Digest, Sha256};

use super::row_segment_seal::{ROOT_DOMAIN, SEGMENT_ROWS, SegmentFact};

const DOMAIN: &[u8] = b"pangrova.lance.managed-blob.segment-manifest.v2\0";
const HEADER_BYTES: usize = 4 + 8 + 4 + 32;
const ENTRY_BYTES: usize = 8 + 4 + 32;

/// Preserve the original qualified extent. A different future publication
/// profile must explicitly change this contract and its authority.
const MAX_ROWS: u64 = 4096;

fn validate(field: i32, rows: u64, entries: &[SegmentFact]) -> Option<(u32, [u8; 32])> {
    let id = u32::try_from(field).ok()?;
    if rows == 0 || rows > MAX_ROWS { return None; }
    let count = u32::try_from(rows.div_ceil(SEGMENT_ROWS)).ok()?;
    if entries.len() != count as usize { return None; }
    let mut hash = Sha256::new();
    hash.update(ROOT_DOMAIN);
    hash.update(id.to_be_bytes());
    hash.update(rows.to_be_bytes());
    hash.update(count.to_be_bytes());
    for (ordinal, entry) in entries.iter().enumerate() {
        let first = ordinal as u64 * SEGMENT_ROWS;
        if entry.first != first || u64::from(entry.rows) != (rows - first).min(SEGMENT_ROWS) {
            return None;
        }
        hash.update(entry.first.to_be_bytes());
        hash.update(entry.rows.to_be_bytes());
        hash.update(entry.sha256);
    }
    Some((count, hash.finalize().into()))
}

pub(super) fn encode(field: i32, rows: u64, entries: &[SegmentFact],
        expected: (u32, [u8; 32])) -> Option<Vec<u8>> {
    if validate(field, rows, entries)? != expected { return None; }
    let mut bytes = Vec::with_capacity(DOMAIN.len() + HEADER_BYTES + entries.len() * ENTRY_BYTES);
    bytes.extend_from_slice(DOMAIN);
    bytes.extend_from_slice(&(field as u32).to_be_bytes());
    bytes.extend_from_slice(&rows.to_be_bytes());
    bytes.extend_from_slice(&expected.0.to_be_bytes());
    bytes.extend_from_slice(&expected.1);
    for entry in entries {
        bytes.extend_from_slice(&entry.first.to_be_bytes());
        bytes.extend_from_slice(&entry.rows.to_be_bytes());
        bytes.extend_from_slice(&entry.sha256);
    }
    Some(bytes)
}

/// Parse only the bounded original immutable sidecar. The caller must supply
/// actual accepted field, row extent and the independently observed payload root.
pub(super) fn verify(bytes: &[u8], field: i32, rows: u64, expected: (u32, [u8; 32])) -> bool {
    let Some(body) = bytes.strip_prefix(DOMAIN) else { return false; };
    if field < 0 || rows == 0 || rows > MAX_ROWS
        || u64::from(expected.0) != rows.div_ceil(SEGMENT_ROWS)
        || body.len() != HEADER_BYTES + expected.0 as usize * ENTRY_BYTES {
        return false;
    }
    let read_u32 = |slice: &[u8]| u32::from_be_bytes(slice.try_into().unwrap());
    let read_u64 = |slice: &[u8]| u64::from_be_bytes(slice.try_into().unwrap());
    if read_u32(&body[..4]) != field as u32 || read_u64(&body[4..12]) != rows
        || read_u32(&body[12..16]) != expected.0 || body[16..HEADER_BYTES] != expected.1 {
        return false;
    }
    // At most sixteen descriptors in the existing profile; not row facts.
    let entries = body[HEADER_BYTES..].chunks_exact(ENTRY_BYTES).map(|entry| SegmentFact {
        first: read_u64(&entry[..8]), rows: read_u32(&entry[8..12]),
        sha256: entry[12..].try_into().unwrap(),
    }).collect::<Vec<_>>();
    validate(field, rows, &entries) == Some(expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::row_segment_seal::RowSegmentSeal;

    #[test]
    fn canonical_independently_oracled_manifest_refuses_tamper_and_extent() {
        let mut root = RowSegmentSeal::new(7, 257).unwrap();
        let mut entries = Vec::new();
        for i in 0_u64..257 {
            let (size, hash) = if i % 3 == 1 { (0, Sha256::digest(b"").into()) }
                else { (i, Sha256::digest(i.to_be_bytes()).into()) };
            if let Some(entry) = root.push_segment((i % 3 != 0).then_some((size, &hash))).unwrap() {
                entries.push(entry);
            }
        }
        let root = root.finish().unwrap();
        let bytes = encode(7, 257, &entries, root).unwrap();
        assert_eq!(bytes.len(), 184);
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), [
            0x7d,0x04,0xf0,0xf1,0x83,0xcb,0x35,0x97,0x29,0x30,0xbb,0x8b,0x5d,0x00,0x77,0x14,
            0xb4,0x80,0x30,0xfa,0xcc,0x45,0x92,0x2d,0x87,0x3b,0xbb,0xba,0x97,0x50,0x8b,0xf2]);
        assert!(verify(&bytes, 7, 257, root));
        assert!(!verify(&bytes[..bytes.len()-1], 7, 257, root));
        assert!(!verify(&bytes, 8, 257, root));
        assert!(!verify(&bytes, 7, 256, root));
        let mut altered = bytes.clone();
        *altered.last_mut().unwrap() ^= 1;
        assert!(!verify(&altered, 7, 257, root));
        entries.swap(0, 1);
        assert!(encode(7, 257, &entries, root).is_none());
    }
}
