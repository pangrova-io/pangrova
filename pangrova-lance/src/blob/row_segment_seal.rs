//! Streaming V2 stable-row segment commitment. The original V1 seal and
//! independent object/parent closure remain mandatory; this is not a read grant.

use sha2::{Digest, Sha256};

pub(super) const SEGMENT_ROWS: u64 = 256;
const SEGMENT_DOMAIN: &[u8] = b"pangrova.lance.managed-blob.segment.v2\0";
pub(super) const ROOT_DOMAIN: &[u8] = b"pangrova.lance.managed-blob.segment-root.v2\0";

/// One completed stable-ID segment fact. It never contains media payload bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SegmentFact {
    pub(super) first: u64,
    pub(super) rows: u32,
    pub(super) sha256: [u8; 32],
}

/// Bounded independent accumulator: only the current segment and root hash
/// are retained, regardless of the observed row count.
pub(super) struct RowSegmentSeal {
    field: u32,
    rows: u64,
    next: u64,
    segments: u32,
    root: Sha256,
    segment: Option<Sha256>,
}

impl RowSegmentSeal {
    pub(super) fn new(field: i32, rows: u64) -> Option<Self> {
        let field = u32::try_from(field).ok()?;
        let segments = u32::try_from(rows.div_ceil(SEGMENT_ROWS)).ok()?;
        if rows == 0 { return None; }
        let mut root = Sha256::new();
        root.update(ROOT_DOMAIN);
        root.update(field.to_be_bytes());
        root.update(rows.to_be_bytes());
        root.update(segments.to_be_bytes());
        Some(Self { field, rows, next: 0, segments, root, segment: None })
    }

    pub(super) fn push(&mut self, fact: Option<(u64, &[u8; 32])>) -> Option<()> {
        self.push_segment(fact).map(|_| ())
    }

    /// Return exactly one completed segment so the original producer may stream a version manifest.
    pub(super) fn push_segment(&mut self, fact: Option<(u64, &[u8; 32])>)
            -> Option<Option<SegmentFact>> {
        if self.next >= self.rows { return None; }
        let start = self.next - self.next % SEGMENT_ROWS;
        let count = (self.rows - start).min(SEGMENT_ROWS) as u32;
        if self.next == start {
            let mut hash = Sha256::new();
            hash.update(SEGMENT_DOMAIN);
            hash.update(self.field.to_be_bytes());
            hash.update(start.to_be_bytes());
            hash.update(count.to_be_bytes());
            self.segment = Some(hash);
        }
        let hash = self.segment.as_mut()?;
        match fact {
            None => hash.update([0_u8]),
            Some((size, digest)) => {
                hash.update([1_u8]);
                hash.update(size.to_be_bytes());
                hash.update(digest);
            }
        }
        self.next += 1;
        if self.next - start == u64::from(count) {
            let hash = self.segment.take()?;
            let sha256: [u8; 32] = hash.finalize().into();
            self.root.update(start.to_be_bytes());
            self.root.update(count.to_be_bytes());
            self.root.update(sha256);
            return Some(Some(SegmentFact { first: start, rows: count, sha256 }));
        }
        Some(None)
    }

    pub(super) fn finish(self) -> Option<(u32, [u8; 32])> {
        if self.next != self.rows || self.segment.is_some() { return None; }
        Some((self.segments, self.root.finalize().into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn specimen(acc: &mut RowSegmentSeal, index: u64) {
        let (size, digest) = if index % 3 == 1 {
            (0, Sha256::digest(b"").into())
        } else {
            (index, Sha256::digest(index.to_be_bytes()).into())
        };
        acc.push((index % 3 != 0).then_some((size, &digest))).unwrap();
    }

    #[test]
    fn ordered_segments_match_independent_wire_golden() {
        let mut acc = RowSegmentSeal::new(7, 257).unwrap();
        for i in 0..257 { specimen(&mut acc, i); }
        assert!(acc.push(None).is_none());
        let (segments, root) = acc.finish().unwrap();
        assert_eq!(segments, 2);
        assert_eq!(root, [0xb7,0x66,0x95,0x58,0xdd,0x80,0x4d,0xe7,
            0x30,0xd3,0x2b,0x27,0x55,0xf2,0xa5,0x93,
            0xf8,0x01,0x42,0xa9,0x85,0x1b,0x50,0xcb,
            0xe0,0x28,0xb6,0x56,0x9c,0x61,0x0b,0x25]);
    }

    #[test]
    fn incomplete_extent_and_wrong_field_cannot_reuse_commitment() {
        assert!(RowSegmentSeal::new(-1, 1).is_none());
        assert!(RowSegmentSeal::new(0, 0).is_none());
        assert!(RowSegmentSeal::new(0, u64::MAX).is_none());
        let mut incomplete = RowSegmentSeal::new(7, 257).unwrap();
        for i in 0..256 { specimen(&mut incomplete, i); }
        assert!(incomplete.finish().is_none());
        let mut a = RowSegmentSeal::new(7, 1).unwrap();
        let mut b = RowSegmentSeal::new(8, 1).unwrap();
        let mut c = RowSegmentSeal::new(7, 1).unwrap();
        a.push(None).unwrap();
        b.push(None).unwrap();
        c.push(Some((0, &Sha256::digest(b"").into()))).unwrap();
        let a = a.finish().unwrap();
        assert_ne!(a, b.finish().unwrap());
        assert_ne!(a, c.finish().unwrap());
    }
}
