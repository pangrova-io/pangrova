//! Bounded explicit cumulative extent structural profile.
//! These bytes do not grant production authority; actual provider links require original accepted receipts.
use sha2::{Digest, Sha256};
use std::collections::HashSet;

const DOMAIN: &[u8] = b"pangrova.lance.managed-blob.extent-node.candidate.v1\0";
const FANOUT: usize = 16;
const LEAF_ROWS: u64 = 256;
const MAX_LEVEL: u8 = 6;
const MAX_OBJECT_BYTES: u64 = 64 * 1024;
const HEADER: usize = 32 + 4 + 8 + 1 + 8 + 8 + 4;
const ENTRY: usize = 8 + 8 + 8 + 8 + 32 + 32 + 32;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Child {
    pub first: u64,
    pub rows: u64,
    pub version: u64,
    pub bytes: u64,
    // Must ultimately come from the existing exact provider receipt verifier.
    pub receipt: [u8; 32],
    pub content: [u8; 32],
    pub proof: [u8; 32],
}

#[cfg(test)]
pub(super) struct LeafObservation<'a> {
    pub scope: [u8; 32],
    pub field: u32,
    pub version: u64,
    pub first: u64,
    pub rows: u64,
    pub receipt: [u8; 32],
    pub bytes: &'a [u8],
    pub proof: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Extent {
    pub scope: [u8; 32],
    pub field: u32,
    pub version: u64,
    pub level: u8,
    pub first: u64,
    pub rows: u64,
    pub children: Vec<Child>,
}

fn span(level: u8) -> Option<u64> {
    if level > MAX_LEVEL { return None; }
    LEAF_ROWS.checked_mul((FANOUT as u64).checked_pow(u32::from(level))?)
}

impl Extent {
    fn validate(&self) -> Option<()> {
        let child_span = span(self.level.checked_sub(1)?)?;
        let node_span = span(self.level)?;
        let count = self.rows.div_ceil(child_span);
        if self.field > i32::MAX as u32 || self.version == 0 || self.rows == 0
            || self.rows > node_span || self.first % node_span != 0
            || self.first.checked_add(self.rows)? > span(MAX_LEVEL)?
            || count as usize != self.children.len() || self.children.len() > FANOUT {
            return None;
        }
        let mut receipts = HashSet::new();
        let mut first = self.first;
        let end = self.first.checked_add(self.rows)?;
        for child in &self.children {
            if child.first != first || child.rows != (end.checked_sub(first)?).min(child_span)
                || child.rows == 0 || child.version == 0 || child.version > self.version
                || child.bytes == 0 || child.bytes > MAX_OBJECT_BYTES
                || !receipts.insert(child.receipt) {
                return None;
            }
            first = first.checked_add(child.rows)?;
        }
        (first == end).then_some(())
    }

    pub fn encode(&self) -> Option<Vec<u8>> {
        self.validate()?;
        let mut out = Vec::with_capacity(DOMAIN.len() + HEADER + self.children.len() * ENTRY);
        out.extend_from_slice(DOMAIN);
        out.extend_from_slice(&self.scope);
        out.extend_from_slice(&self.field.to_be_bytes());
        out.extend_from_slice(&self.version.to_be_bytes());
        out.push(self.level);
        out.extend_from_slice(&self.first.to_be_bytes());
        out.extend_from_slice(&self.rows.to_be_bytes());
        out.extend_from_slice(&(self.children.len() as u32).to_be_bytes());
        for c in &self.children {
            out.extend_from_slice(&c.first.to_be_bytes());
            out.extend_from_slice(&c.rows.to_be_bytes());
            out.extend_from_slice(&c.version.to_be_bytes());
            out.extend_from_slice(&c.bytes.to_be_bytes());
            out.extend_from_slice(&c.receipt);
            out.extend_from_slice(&c.content);
            out.extend_from_slice(&c.proof);
        }
        Some(out)
    }

    pub fn decode(bytes: &[u8], expected_content: [u8; 32]) -> Option<Self> {
        if bytes.len() > DOMAIN.len() + HEADER + FANOUT * ENTRY
            || <[u8; 32]>::from(Sha256::digest(bytes)) != expected_content {
            return None;
        }
        let body = bytes.strip_prefix(DOMAIN)?;
        fn u64_at(bytes: &[u8], at: usize) -> Option<u64> {
            Some(u64::from_be_bytes(bytes.get(at..at+8)?.try_into().ok()?))
        }
        let count = u32::from_be_bytes(body.get(61..65)?.try_into().ok()?) as usize;
        if count == 0 || count > FANOUT || body.len() != HEADER + count * ENTRY { return None; }
        let mut children = Vec::with_capacity(count);
        for chunk in body.get(HEADER..)?.chunks_exact(ENTRY) {
            children.push(Child { first: u64_at(chunk, 0)?, rows: u64_at(chunk, 8)?,
                version: u64_at(chunk, 16)?, bytes: u64_at(chunk, 24)?,
                receipt: chunk.get(32..64)?.try_into().ok()?,
                content: chunk.get(64..96)?.try_into().ok()?,
                proof: chunk.get(96..128)?.try_into().ok()? });
        }
        let node = Self { scope: body.get(..32)?.try_into().ok()?,
            field: u32::from_be_bytes(body.get(32..36)?.try_into().ok()?),
            version: u64_at(body, 36)?, level: *body.get(44)?, first: u64_at(body, 45)?,
            rows: u64_at(body, 53)?, children };
        node.validate()?;
        Some(node)
    }

    pub fn require_root(bytes: &[u8], expected_content: [u8; 32], scope: [u8; 32],
            field: u32, version: u64, rows: u64) -> Option<Self> {
        let root = Self::decode(bytes, expected_content)?;
        (root.scope == scope && root.field == field && root.version == version
            && root.first == 0 && root.rows == rows
            && (root.level == 1 || rows > span(root.level - 1)?)).then_some(root)
    }

    #[cfg(test)]
    pub fn require_leaf(&self, ordinal: usize, observed: &LeafObservation<'_>) -> bool {
        self.level == 1 && observed.scope == self.scope && observed.field == self.field
            && self.children.get(ordinal).is_some_and(|child| {
                child.first == observed.first && child.rows == observed.rows
                    && child.version == observed.version && child.receipt == observed.receipt
                    && child.bytes == observed.bytes.len() as u64
                    && child.content == <[u8; 32]>::from(Sha256::digest(observed.bytes))
                    && child.proof == observed.proof
            })
    }

    /// Verify exact immutable content and coordinates after the caller's original
    /// receipt verifier has authenticated the selected object. A hash is not a grant.
    pub fn child_node(&self, ordinal: usize, actual_receipt: [u8; 32], bytes: &[u8]) -> Option<Self> {
        if self.level <= 1 { return None; }
        let c = self.children.get(ordinal)?;
        if c.receipt != actual_receipt || c.bytes != bytes.len() as u64 || c.proof != c.content {
            return None;
        }
        let child = Self::decode(bytes, c.content)?;
        (child.scope == self.scope && child.field == self.field && child.version == c.version
            && child.level + 1 == self.level && child.first == c.first && child.rows == c.rows)
            .then_some(child)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn digest(s: &[u8]) -> [u8; 32] { Sha256::digest(s).into() }
    fn leaves(first: u64, rows: u64, version: u64) -> Extent {
        let children = (0..rows.div_ceil(LEAF_ROWS)).map(|i| {
            let at = first+i*LEAF_ROWS;
            Child { first: at, rows: (rows-i*LEAF_ROWS).min(LEAF_ROWS), version, bytes: 184,
                receipt: digest(&at.to_be_bytes()), content: digest(b"test leaf"), proof: digest(b"test rows") }
        }).collect();
        Extent { scope: digest(b"synthetic original scope"), field: 7, version, level: 1, first, rows, children }
    }
    fn link(n: &Extent, receipt: [u8; 32]) -> Child {
        let bytes = n.encode().unwrap();
        let hash = digest(&bytes);
        Child { first: n.first, rows: n.rows, version: n.version, bytes: bytes.len() as u64,
            receipt, content: hash, proof: hash }
    }
    #[test]
    fn scoped_4097_extent_and_exact_child_reopen() {
        let left = leaves(0, 4096, 1);
        let tail = leaves(4096, 1, 2);
        let root = Extent { scope: left.scope, field: 7, version: 2, level: 2, first: 0,
            rows: 4097, children: vec![link(&left, digest(b"v1")), link(&tail, digest(b"v2"))] };
        let bytes = root.encode().unwrap();
        assert_eq!(bytes.len(), 374);
        assert_eq!(digest(&bytes).iter().map(|b| format!("{b:02x}")).collect::<String>(),
            "5f9806fbc59a5faf3e1ef328207bd19601eeecffbf9a9827c8f0a783fc962d8b");
        assert_eq!(Extent::decode(&bytes, digest(&bytes)), Some(root.clone()));
        assert_eq!(Extent::require_root(&bytes, digest(&bytes), root.scope, 7, 2, 4097), Some(root.clone()));
        assert!(Extent::require_root(&bytes, digest(&bytes), root.scope, 7, 1, 4097).is_none());
        assert!(Extent::require_root(&bytes, digest(&bytes), digest(b"foreign"), 7, 2, 4097).is_none());

        assert_eq!(root.child_node(0,digest(b"v1"),&left.encode().unwrap()),Some(left.clone()));
        assert_eq!(root.child_node(1,digest(b"v2"),&tail.encode().unwrap()),Some(tail.clone()));
        assert!(root.child_node(0,digest(b"v2"),&left.encode().unwrap()).is_none());
        assert!(root.child_node(0,digest(b"v1"),&tail.encode().unwrap()).is_none());
        assert!(Extent::decode(&bytes[..bytes.len()-1],digest(&bytes[..bytes.len()-1])).is_none());
        let mut forged = root.clone(); forged.children[1].first -= 1;
        assert!(forged.encode().is_none());
        let mut forged = root.clone(); forged.children[1].receipt = forged.children[0].receipt;
        assert!(forged.encode().is_none());
        let mut forged = root.clone(); forged.children[1].version += 1;
        assert!(forged.encode().is_none());
        let mut other = left.clone(); other.scope = digest(b"other");
        let mut forged = root.clone(); forged.children[0] = link(&other,digest(b"v1"));
        assert!(forged.child_node(0,digest(b"v1"),&other.encode().unwrap()).is_none());
    }
}
