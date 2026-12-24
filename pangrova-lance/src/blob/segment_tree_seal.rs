//! V3 root-only corroboration of the original bounded stable-row population.
//! It never replaces V1/V2, grants provider access, or authorizes a larger
//! row extent. The frontier fixture codec is test-only, not persisted wire.
use sha2::{Digest, Sha256};
use super::row_segment_seal::SEGMENT_ROWS;

const LEAF_DOMAIN: &[u8] = b"pangrova.lance.managed-blob.segment.v3\0";
const NODE_DOMAIN: &[u8] = b"pangrova.lance.managed-blob.tree-node.v3\0";
const ROOT_DOMAIN: &[u8] = b"pangrova.lance.managed-blob.tree-root.v3\0";
pub(super) const BOUNDED_ROWS: u64 = 4096;
const MAX_PEAKS: usize = 5;
#[cfg(test)]
const FIXTURE_MAGIC: &[u8; 4] = b"PGB3";
#[cfg(test)]
const HEADER_BYTES: usize = 4 + 4 + 8 + 4;
#[cfg(test)]
const PEAK_BYTES: usize = 8 + 8 + 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Peak {
    first: u64,
    rows: u64,
    digest: [u8; 32],
}

pub(super) fn expected_peak_count(rows: u64) -> Option<u32> {
    if rows == 0 || rows > BOUNDED_ROWS { return None; }
    Some((rows / SEGMENT_ROWS).count_ones() + u32::from(rows % SEGMENT_ROWS != 0))
}

fn root(field: u32, rows: u64, peaks: &[Peak]) -> Option<[u8; 32]> {
    if expected_peak_count(rows)? as usize != peaks.len() || peaks.is_empty() || peaks.len() > MAX_PEAKS {
        return None;
    }
    // Canonical descending complete powers-of-two, then at most one partial
    // tail. No alternate coverage, gap, overlap, order or nonminimal frontier.
    let mut first = 0;
    let mut remaining_leaves = rows / SEGMENT_ROWS;
    let tail = rows % SEGMENT_ROWS;
    for (index, peak) in peaks.iter().enumerate() {
        let expected = if remaining_leaves > 0 {
            let leaves = 1_u64 << (63 - remaining_leaves.leading_zeros());
            remaining_leaves -= leaves;
            leaves.checked_mul(SEGMENT_ROWS)?
        } else if index + 1 == peaks.len() { tail } else { return None; };
        if expected == 0 || peak.first != first || peak.rows != expected { return None; }
        first = first.checked_add(expected)?;
    }
    if first != rows || remaining_leaves != 0 { return None; }
    let mut digest = Sha256::new();
    digest.update(ROOT_DOMAIN);
    digest.update(field.to_be_bytes());
    digest.update(rows.to_be_bytes());
    digest.update(u32::try_from(peaks.len()).ok()?.to_be_bytes());
    for peak in peaks {
        digest.update(peak.first.to_be_bytes());
        digest.update(peak.rows.to_be_bytes());
        digest.update(peak.digest);
    }
    Some(digest.finalize().into())
}

/// Bounded complete frontier. Only its independently corroborated root and
/// peak count are carried by the original receipt; no frontier is persisted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TreeProof {
    field: u32,
    rows: u64,
    peaks: Vec<Peak>,
    root: [u8; 32],
}

impl TreeProof {
    pub(super) fn digest(&self) -> [u8; 32] { self.root }

    pub(super) fn peak_count(&self) -> u32 { self.peaks.len() as u32 }

    #[cfg(test)]
    pub(super) fn encode(&self) -> Option<Vec<u8>> {
        if root(self.field, self.rows, &self.peaks)? != self.root { return None; }
        let mut bytes = Vec::with_capacity(HEADER_BYTES + PEAK_BYTES * self.peaks.len() + 32);
        bytes.extend_from_slice(FIXTURE_MAGIC);
        bytes.extend_from_slice(&self.field.to_be_bytes());
        bytes.extend_from_slice(&self.rows.to_be_bytes());
        bytes.extend_from_slice(&u32::try_from(self.peaks.len()).ok()?.to_be_bytes());
        for peak in &self.peaks {
            bytes.extend_from_slice(&peak.first.to_be_bytes());
            bytes.extend_from_slice(&peak.rows.to_be_bytes());
            bytes.extend_from_slice(&peak.digest);
        }
        bytes.extend_from_slice(&self.root);
        Some(bytes)
    }

    #[cfg(test)]
    pub(super) fn decode(bytes: &[u8], expected_root: [u8; 32]) -> Option<Self> {
        if bytes.len() < HEADER_BYTES + PEAK_BYTES + 32
            || bytes.len() > HEADER_BYTES + MAX_PEAKS * PEAK_BYTES + 32
            || bytes.get(..4)? != FIXTURE_MAGIC { return None; }
        let field = u32::from_be_bytes(bytes.get(4..8)?.try_into().ok()?);
        let rows = u64::from_be_bytes(bytes.get(8..16)?.try_into().ok()?);
        let count = usize::try_from(u32::from_be_bytes(bytes.get(16..20)?.try_into().ok()?)).ok()?;
        if field > i32::MAX as u32 || count == 0 || count > MAX_PEAKS
            || bytes.len() != HEADER_BYTES + count * PEAK_BYTES + 32 { return None; }
        let mut peaks = Vec::with_capacity(count);
        for chunk in bytes.get(HEADER_BYTES..HEADER_BYTES + count * PEAK_BYTES)?.chunks_exact(PEAK_BYTES) {
            peaks.push(Peak {
                first: u64::from_be_bytes(chunk.get(..8)?.try_into().ok()?),
                rows: u64::from_be_bytes(chunk.get(8..16)?.try_into().ok()?),
                digest: chunk.get(16..48)?.try_into().ok()?,
            });
        }
        let stored: [u8; 32] = bytes.get(bytes.len()-32..)?.try_into().ok()?;
        if stored != expected_root || root(field, rows, &peaks)? != stored { return None; }
        Some(Self { field, rows, peaks, root: stored })
    }
}

/// One active leaf and a logarithmic canonical frontier. Partial leaves
/// never merge; appending across a partial tail must re-read that tail.
pub(super) struct SegmentTreeSeal {
    field: u32,
    rows: u64,
    next: u64,
    peaks: Vec<Peak>,
    leaf: Option<Sha256>,
}

impl SegmentTreeSeal {
    pub(super) fn new(field: i32, rows: u64) -> Option<Self> {
        if rows == 0 || rows > BOUNDED_ROWS { return None; }
        Some(Self { field: u32::try_from(field).ok()?, rows, next: 0, peaks: Vec::new(), leaf: None })
    }

    /// The original observer has independently re-observed the entire old
    /// proof. Retain only its complete prefix; the caller must provide all
    /// original partial-tail facts followed by the exact appended facts.
    pub(super) fn resume(old: &TreeProof, old_root: [u8; 32], new_rows: u64) -> Option<Self> {
        if old.root != old_root || root(old.field, old.rows, &old.peaks)? != old_root
            || new_rows <= old.rows { return None; }
        let mut next = Self::new(i32::try_from(old.field).ok()?, new_rows)?;
        next.next = old.rows - old.rows % SEGMENT_ROWS;
        next.peaks = old.peaks.iter().copied().filter(|peak| peak.rows >= SEGMENT_ROWS).collect();
        Some(next)
    }

    pub(super) fn next_row(&self) -> u64 { self.next }

    pub(super) fn push(&mut self, fact: Option<(u64, &[u8; 32])>) -> Option<()> {
        if self.next >= self.rows { return None; }
        let first = self.next - self.next % SEGMENT_ROWS;
        let rows = (self.rows - first).min(SEGMENT_ROWS);
        if self.next == first {
            let mut hash = Sha256::new();
            hash.update(LEAF_DOMAIN);
            hash.update(self.field.to_be_bytes());
            hash.update(first.to_be_bytes());
            hash.update(u32::try_from(rows).ok()?.to_be_bytes());
            self.leaf = Some(hash);
        }
        let hash = self.leaf.as_mut()?;
        match fact {
            None => hash.update([0_u8]),
            Some((size, digest)) => {
                hash.update([1_u8]);
                hash.update(size.to_be_bytes());
                hash.update(digest);
            }
        }
        self.next = self.next.checked_add(1)?;
        if self.next - first != rows { return Some(()); }
        let mut peak = Peak { first, rows, digest: self.leaf.take()?.finalize().into() };
        while peak.rows >= SEGMENT_ROWS && peak.rows % SEGMENT_ROWS == 0
            && self.peaks.last().is_some_and(|left| left.rows == peak.rows) {
            let left = self.peaks.pop()?;
            let combined = left.rows.checked_add(peak.rows)?;
            if left.first.checked_add(left.rows)? != peak.first || left.first % combined != 0
                || !(left.rows / SEGMENT_ROWS).is_power_of_two() { return None; }
            let mut digest = Sha256::new();
            digest.update(NODE_DOMAIN);
            digest.update(self.field.to_be_bytes());
            digest.update(left.first.to_be_bytes());
            digest.update(combined.to_be_bytes());
            digest.update(left.digest);
            digest.update(peak.digest);
            peak = Peak { first: left.first, rows: combined, digest: digest.finalize().into() };
        }
        if self.peaks.len() >= MAX_PEAKS { return None; }
        self.peaks.push(peak);
        Some(())
    }

    pub(super) fn finish(self) -> Option<TreeProof> {
        if self.next != self.rows || self.leaf.is_some() { return None; }
        let digest = root(self.field, self.rows, &self.peaks)?;
        Some(TreeProof { field: self.field, rows: self.rows, peaks: self.peaks, root: digest })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn specimen(index: u64) -> Option<(u64, [u8; 32])> {
        match index % 3 {
            0 => None,
            1 => Some((0, Sha256::digest(b"").into())),
            _ => Some((index, Sha256::digest(index.to_be_bytes()).into())),
        }
    }
    fn append(seal: &mut SegmentTreeSeal, end: u64) {
        for id in seal.next_row()..end {
            let fact = specimen(id);
            seal.push(fact.as_ref().map(|(size, digest)| (*size, digest))).unwrap();
        }
    }
    fn full(rows: u64) -> TreeProof {
        let mut seal = SegmentTreeSeal::new(7, rows).unwrap();
        append(&mut seal, rows);
        assert!(seal.push(None).is_none());
        seal.finish().unwrap()
    }
    fn hex(bytes: [u8; 32]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn independent_tree_goldens_and_canonical_frontier() {
        for (rows, expected) in [
            (1, "b3ba9e13dcf5f71f165c9c569fb57c46bbb13171da516d62f1863afdd1cec324"),
            (255, "97634af7d0d2d7bfcdf178087b8690a7b50a4639132272867ffe2040da1e9ca2"),
            (256, "0d8fa56fc94cc346f4598a05a2007badb3522b9929eb228e5ce16f8f5ce206ab"),
            (257, "ffda26392d00a281a8bc41a02b7c3aca88a544cb04999d2121da1ab1f2fb5735"),
            (4095, "7d393f8edb54050f2a8a94cceccc2b2c85aaa2f71a3799a0be73c2d363edfe53"),
            (4096, "4f2ad0f67d9ae13eb1f4d1a284bcfcdb72c785c7601f9e6f20a32acb487aa126"),
        ] {
            let proof = full(rows);
            assert_eq!(hex(proof.digest()), expected);
            let bytes = proof.encode().unwrap();
            assert_eq!(TreeProof::decode(&bytes, proof.digest()), Some(proof));
        }
        assert!(SegmentTreeSeal::new(7, 4097).is_none());
        assert!(SegmentTreeSeal::new(7, u64::MAX).is_none());
        assert!(SegmentTreeSeal::new(-1, 1).is_none());
        assert!(SegmentTreeSeal::new(7, 0).is_none());
    }

    #[test]
    fn partial_tail_must_be_reobserved_and_resealed() {
        let expected = full(4096);
        for old_rows in [1, 255, 256, 257, 511, 512, 1023, 2048, 4095] {
            let old = full(old_rows);
            let mut next = SegmentTreeSeal::resume(&old, old.digest(), 4096).unwrap();
            assert_eq!(next.next_row(), old_rows - old_rows % SEGMENT_ROWS);
            append(&mut next, 4096);
            assert_eq!(next.finish().unwrap(), expected);
            let mut forged = old.digest(); forged[0] ^= 1;
            assert!(SegmentTreeSeal::resume(&old, forged, 4096).is_none());
            assert!(SegmentTreeSeal::resume(&old, old.digest(), old_rows).is_none());
        }
        let old = full(257);
        let mut incomplete = SegmentTreeSeal::resume(&old, old.digest(), 258).unwrap();
        // Omitting the original partial row leaves the original extent incomplete.
        incomplete.push(None).unwrap();
        assert!(incomplete.finish().is_none());
    }

    #[test]
    fn canonical_codec_and_semantic_negatives() {
        let proof = full(257);
        let bytes = proof.encode().unwrap();
        for offset in [0, 4, 15, 19, 20, 36, bytes.len()-1] {
            let mut bad = bytes.clone(); bad[offset] ^= 1;
            assert!(TreeProof::decode(&bad, proof.digest()).is_none());
        }
        let mut trailing = bytes.clone(); trailing.push(0);
        assert!(TreeProof::decode(&trailing, proof.digest()).is_none());
        assert!(TreeProof::decode(&bytes[..bytes.len()-1], proof.digest()).is_none());
        let mut bad = proof.clone(); bad.peaks.swap(0, 1);
        assert!(bad.encode().is_none());
        let mut null = SegmentTreeSeal::new(7, 1).unwrap();
        null.push(None).unwrap();
        let mut empty = SegmentTreeSeal::new(7, 1).unwrap();
        empty.push(Some((0, &Sha256::digest(b"").into()))).unwrap();
        let mut field = SegmentTreeSeal::new(8, 1).unwrap();
        field.push(None).unwrap();
        let null = null.finish().unwrap();
        assert_ne!(null.digest(), empty.finish().unwrap().digest());
        assert_ne!(null.digest(), field.finish().unwrap().digest());
    }
}
