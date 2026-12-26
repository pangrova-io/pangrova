//! One bounded canonical authenticated index hashing/proof primitive for
//! explicit Meta domains. It supplies no root authority, KV service,
//! provider access, command admission, or nonmembership without evidence.
pub mod pages;

use sha2::{Digest, Sha256};
use std::{fmt, sync::OnceLock};

pub use meta_common::digest::Sha256Digest as Hash;
pub const DEPTH: usize = 256;
pub const PROOF_BYTES: usize = DEPTH * 32;
pub const MAX_IDENTITY_BYTES: usize = 4096;
pub const MAX_LEAF_BYTES: usize = 64 * 1024;

const KEY_DOMAIN: &[u8] = b"PANGROVA-META-AUTH-INDEX-V1\0KEY\0";
const LEAF_DOMAIN: &[u8] = b"PANGROVA-META-AUTH-INDEX-V1\0LEAF\0";
const EMPTY_DOMAIN: &[u8] = b"PANGROVA-META-AUTH-INDEX-V1\0EMPTY\0";
const BRANCH_DOMAIN: &[u8] = b"PANGROVA-META-AUTH-INDEX-V1\0BRANCH\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum IndexDomain {
    ReceiptArchive = 1,
    DatasetCustody = 2,
    NativeFormatSlots = 3,
    NativePhysicalNameCustody = 4,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexError {
    Bounds,
    Identity,
    RootMismatch,
}
impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "authenticated index proof rejected: {self:?}")
    }
}
impl std::error::Error for IndexError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexKey {
    domain: IndexDomain,
    path: Hash,
}
impl IndexKey {
    pub fn path(&self) -> Hash {
        self.path
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeafHash {
    key: IndexKey,
    digest: Hash,
}
impl LeafHash {
    pub fn digest(&self) -> Hash {
        self.digest
    }
}

fn digest(context: &[u8], domain: IndexDomain, parts: &[&[u8]]) -> Hash {
    let mut h = Sha256::new();
    h.update(context);
    h.update([domain as u8]);
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}
fn framed_digest(
    context: &[u8],
    domain: IndexDomain,
    prefix: &[&[u8]],
    body: &[u8],
    max: usize,
) -> Result<Hash, IndexError> {
    if body.is_empty() || body.len() > max {
        return Err(IndexError::Bounds);
    }
    let size = u32::try_from(body.len())
        .map_err(|_| IndexError::Bounds)?
        .to_be_bytes();
    let mut h = Sha256::new();
    h.update(context);
    h.update([domain as u8]);
    for p in prefix {
        h.update(p);
    }
    h.update(size);
    h.update(body);
    Ok(h.finalize().into())
}

/// Wrapper must provide its actual complete canonical typed identity. The
/// resulting path is domain-separated and cannot be reinterpreted as another
/// typed index's identity. A leaf body must also bind full identity.
pub fn key(domain: IndexDomain, canonical_identity: &[u8]) -> Result<IndexKey, IndexError> {
    let mut path = framed_digest(
        KEY_DOMAIN,
        domain,
        &[],
        canonical_identity,
        MAX_IDENTITY_BYTES,
    )?;
    // NativeFormatSlots v1 has a typed primary/derived partition within
    // ONE authenticated root. Full leaf identity remains canonical; a
    // path collision never establishes equality or absence.
    if domain == IndexDomain::NativeFormatSlots {
        match canonical_identity.get(32) {
            Some(1) => path[0] &= 0x7f,
            Some(2) => path[0] |= 0x80,
            _ => return Err(IndexError::Identity),
        }
    }
    Ok(IndexKey { domain, path })
}
pub fn leaf(key: IndexKey, canonical_body: &[u8]) -> Result<LeafHash, IndexError> {
    Ok(LeafHash {
        key,
        digest: framed_digest(
            LEAF_DOMAIN,
            key.domain,
            &[&key.path],
            canonical_body,
            MAX_LEAF_BYTES,
        )?,
    })
}
fn empty_leaf(domain: IndexDomain) -> Hash {
    digest(EMPTY_DOMAIN, domain, &[])
}
fn branch(domain: IndexDomain, height: u16, left: &Hash, right: &Hash) -> Hash {
    digest(BRANCH_DOMAIN, domain, &[&height.to_be_bytes(), left, right])
}
// Immutable mathematical constants only. No runtime root, authority,
// provider or state cache; each domain has a single deterministic array.
fn empty_hashes(domain: IndexDomain) -> &'static [Hash; DEPTH + 1] {
    static ARCHIVE: OnceLock<[Hash; DEPTH + 1]> = OnceLock::new();
    static CUSTODY: OnceLock<[Hash; DEPTH + 1]> = OnceLock::new();
    static NATIVE_SLOTS: OnceLock<[Hash; DEPTH + 1]> = OnceLock::new();
    static NATIVE_NAMES: OnceLock<[Hash; DEPTH + 1]> = OnceLock::new();
    let cache = match domain {
        IndexDomain::ReceiptArchive => &ARCHIVE,
        IndexDomain::DatasetCustody => &CUSTODY,
        IndexDomain::NativeFormatSlots => &NATIVE_SLOTS,
        IndexDomain::NativePhysicalNameCustody => &NATIVE_NAMES,
    };
    cache.get_or_init(|| {
        let mut hashes = [[0; 32]; DEPTH + 1];
        hashes[0] = empty_leaf(domain);
        for h in 1..=DEPTH {
            hashes[h] = branch(domain, h as u16, &hashes[h - 1], &hashes[h - 1]);
        }
        hashes
    })
}
pub fn empty_root(domain: IndexDomain) -> Hash {
    empty_hashes(domain)[DEPTH]
}
/// Canonical subtree operations for the typed immutable physical index pages.
pub(crate) fn empty_at(domain: IndexDomain, height: usize) -> Result<Hash, IndexError> {
    empty_hashes(domain)
        .get(height)
        .copied()
        .ok_or(IndexError::Bounds)
}
pub(crate) fn parent_at(
    key: IndexKey,
    height: usize,
    value: &Hash,
    sibling: &Hash,
) -> Result<Hash, IndexError> {
    if height == 0 || height > DEPTH {
        return Err(IndexError::Bounds);
    }
    Ok(if bit(&key.path, DEPTH - height) {
        branch(key.domain, height as u16, sibling, value)
    } else {
        branch(key.domain, height as u16, value, sibling)
    })
}
pub(crate) fn same_child(a: IndexKey, b: IndexKey, height: usize) -> Result<bool, IndexError> {
    if a.domain != b.domain || height >= DEPTH {
        return Err(IndexError::Identity);
    }
    Ok(bit(&a.path, DEPTH - 1 - height) == bit(&b.path, DEPTH - 1 - height))
}
pub(crate) fn subtree_prefix(key: IndexKey, height: usize) -> Result<Hash, IndexError> {
    if height > DEPTH {
        return Err(IndexError::Bounds);
    }
    let mut p = key.path;
    for n in DEPTH - height..DEPTH {
        p[n / 8] &= !(0x80 >> (n % 8));
    }
    Ok(p)
}
pub(crate) fn sibling_prefix(key: IndexKey, height: usize) -> Result<Hash, IndexError> {
    if height >= DEPTH {
        return Err(IndexError::Bounds);
    }
    let mut p = subtree_prefix(key, height)?;
    let n = DEPTH - 1 - height;
    p[n / 8] ^= 0x80 >> (n % 8);
    Ok(p)
}
pub(crate) fn same_subtree(a: IndexKey, b: IndexKey, height: usize) -> Result<bool, IndexError> {
    if a.domain != b.domain || height > DEPTH {
        return Err(IndexError::Identity);
    }
    Ok((0..DEPTH - height).all(|n| bit(&a.path, n) == bit(&b.path, n)))
}

fn bit(path: &Hash, from_root: usize) -> bool {
    (path[from_root / 8] & (0x80 >> (from_root % 8))) != 0
}

/// Exactly 256 siblings from the leaf upwards. Fixed wire length; no
/// default-fill of truncated proofs, no generic domain supplied by wire.
#[derive(Clone, Eq, PartialEq)]
pub struct Proof {
    siblings: Box<[Hash; DEPTH]>,
}
impl fmt::Debug for Proof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Proof").field("depth", &DEPTH).finish()
    }
}
impl Proof {
    /// Exact explicit proof for an all-empty tree. Still MUST verify
    /// against the actual committed root; never infer empty from missing
    /// provider data or unavailable proof.
    pub fn for_empty_tree(domain: IndexDomain) -> Self {
        let mut siblings = Box::new([[0; 32]; DEPTH]);
        siblings.copy_from_slice(&empty_hashes(domain)[..DEPTH]);
        Self { siblings }
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, IndexError> {
        if bytes.len() != PROOF_BYTES {
            return Err(IndexError::Bounds);
        }
        let mut siblings = Box::new([[0; 32]; DEPTH]);
        for (slot, chunk) in siblings.iter_mut().zip(bytes.chunks_exact(32)) {
            slot.copy_from_slice(chunk);
        }
        Ok(Self { siblings })
    }
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(PROOF_BYTES);
        for s in self.siblings.iter() {
            out.extend(s)
        }
        out
    }
    fn fold(&self, key: IndexKey, value: Option<LeafHash>) -> Result<Hash, IndexError> {
        let mut h = match value {
            Some(leaf) if leaf.key == key => leaf.digest,
            Some(_) => return Err(IndexError::Identity),
            None => empty_leaf(key.domain),
        };
        for (i, sibling) in self.siblings.iter().enumerate() {
            let height = (i + 1) as u16;
            h = if bit(&key.path, DEPTH - 1 - i) {
                branch(key.domain, height, sibling, &h)
            } else {
                branch(key.domain, height, &h, sibling)
            };
        }
        Ok(h)
    }
    /// None explicitly claims this exact empty leaf under the supplied root.
    /// The caller has to possess this actual proof; no proof is not absence.
    pub fn verify(
        &self,
        key: IndexKey,
        value: Option<LeafHash>,
        root: &Hash,
    ) -> Result<(), IndexError> {
        if &self.fold(key, value)? != root {
            return Err(IndexError::RootMismatch);
        }
        Ok(())
    }
    /// Return a candidate root only after exact old membership/nonmembership
    /// is proven. Domain owner decides if the semantic transition is lawful;
    /// this primitive never authorizes arbitrary deletion or root selection.
    pub fn replace(
        &self,
        key: IndexKey,
        current: Option<LeafHash>,
        next: Option<LeafHash>,
        root: &Hash,
    ) -> Result<Hash, IndexError> {
        self.verify(key, current, root)?;
        self.fold(key, next)
    }
}

/// Small fixture-only reference tree. Never compiled into product library,
/// stores no authority and cannot replace the external immutable index owner.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    pub(crate) struct Tree {
        domain: IndexDomain,
        leaves: BTreeMap<Hash, LeafHash>,
    }
    fn prefix(mut key: Hash, height: usize) -> Hash {
        for bit_index in DEPTH - height..DEPTH {
            key[bit_index / 8] &= !(0x80 >> (bit_index % 8));
        }
        key
    }
    fn flip(mut key: Hash, bit_index: usize) -> Hash {
        key[bit_index / 8] ^= 0x80 >> (bit_index % 8);
        key
    }
    impl Tree {
        pub(crate) fn new(domain: IndexDomain) -> Self {
            Self {
                domain,
                leaves: BTreeMap::new(),
            }
        }
        pub(crate) fn set(
            &mut self,
            key: IndexKey,
            value: Option<LeafHash>,
        ) -> Result<(), IndexError> {
            if key.domain != self.domain || value.is_some_and(|v| v.key != key) {
                return Err(IndexError::Identity);
            }
            match value {
                Some(v) => {
                    if !self.leaves.contains_key(&key.path) && self.leaves.len() >= 32 {
                        return Err(IndexError::Bounds);
                    }
                    self.leaves.insert(key.path, v);
                }
                None => {
                    self.leaves.remove(&key.path);
                }
            }
            Ok(())
        }
        fn levels(&self) -> (Vec<BTreeMap<Hash, Hash>>, [Hash; DEPTH + 1]) {
            let mut empties = [[0; 32]; DEPTH + 1];
            empties[0] = empty_leaf(self.domain);
            for h in 1..=DEPTH {
                empties[h] = branch(self.domain, h as u16, &empties[h - 1], &empties[h - 1]);
            }
            let mut levels = Vec::with_capacity(DEPTH + 1);
            levels.push(
                self.leaves
                    .iter()
                    .map(|(k, v)| (*k, v.digest))
                    .collect::<BTreeMap<_, _>>(),
            );
            for h in 1..=DEPTH {
                let child = &levels[h - 1];
                let parents = child
                    .keys()
                    .map(|key| prefix(*key, h))
                    .collect::<BTreeSet<_>>();
                let mut level = BTreeMap::new();
                for p in parents {
                    let left = child.get(&p).unwrap_or(&empties[h - 1]);
                    let right = child.get(&flip(p, DEPTH - h)).unwrap_or(&empties[h - 1]);
                    level.insert(p, branch(self.domain, h as u16, left, right));
                }
                levels.push(level);
            }
            (levels, empties)
        }
        pub(crate) fn root(&self) -> Hash {
            let (levels, empty) = self.levels();
            levels[DEPTH].get(&[0; 32]).copied().unwrap_or(empty[DEPTH])
        }
        pub(crate) fn proof(&self, key: IndexKey) -> Result<Proof, IndexError> {
            if key.domain != self.domain {
                return Err(IndexError::Identity);
            }
            let (levels, empty) = self.levels();
            let mut siblings = Box::new([[0; 32]; DEPTH]);
            for height in 0..DEPTH {
                let sibling = flip(prefix(key.path, height), DEPTH - 1 - height);
                siblings[height] = levels[height]
                    .get(&sibling)
                    .copied()
                    .unwrap_or(empty[height]);
            }
            Ok(Proof { siblings })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn empties(domain: IndexDomain) -> [Hash; DEPTH + 1] {
        let mut e = [[0; 32]; DEPTH + 1];
        e[0] = empty_leaf(domain);
        for i in 1..=DEPTH {
            e[i] = branch(domain, i as u16, &e[i - 1], &e[i - 1]);
        }
        e
    }
    fn empty_proof(domain: IndexDomain) -> Proof {
        let e = empties(domain);
        let mut bytes = Vec::new();
        for h in &e[..DEPTH] {
            bytes.extend(h)
        }
        Proof::decode(&bytes).unwrap()
    }
    fn single_leaf_root(l: LeafHash) -> Hash {
        let e = empties(l.key.domain);
        let mut h = l.digest;
        for height in 1..=DEPTH {
            if bit(&l.key.path, DEPTH - height) {
                h = branch(l.key.domain, height as u16, &e[height - 1], &h)
            } else {
                h = branch(l.key.domain, height as u16, &h, &e[height - 1])
            }
        }
        h
    }
    #[test]
    fn explicit_empty_insert_membership_and_stale_absence() {
        let k = key(IndexDomain::ReceiptArchive, b"scope/op-1").unwrap();
        let l = leaf(k, b"exact canonical receipt leaf").unwrap();
        let p = empty_proof(k.domain);
        let empty = empty_root(k.domain);
        p.verify(k, None, &empty).unwrap();
        let root = p.replace(k, None, Some(l), &empty).unwrap();
        assert_eq!(root, single_leaf_root(l));
        p.verify(k, Some(l), &root).unwrap();
        assert_eq!(p.verify(k, None, &root), Err(IndexError::RootMismatch));
        assert_eq!(
            p.replace(k, None, Some(l), &root),
            Err(IndexError::RootMismatch)
        );
    }
    #[test]
    fn wrong_domain_path_body_tamper_and_exact_length() {
        let a = key(IndexDomain::ReceiptArchive, b"identity").unwrap();
        let b = key(IndexDomain::DatasetCustody, b"identity").unwrap();
        let l = leaf(a, b"first").unwrap();
        let wrong = leaf(a, b"other").unwrap();
        let p = empty_proof(a.domain);
        assert_ne!(a.path(), b.path());
        assert_ne!(empty_root(a.domain), empty_root(b.domain));
        let root = p.replace(a, None, Some(l), &empty_root(a.domain)).unwrap();
        assert_eq!(p.verify(b, Some(l), &root), Err(IndexError::Identity));
        assert!(p.verify(a, Some(wrong), &root).is_err());
        let mut wire = p.encode();
        wire[0] ^= 1;
        assert!(Proof::decode(&wire)
            .unwrap()
            .verify(a, Some(l), &root)
            .is_err());
        assert!(Proof::decode(&wire[..wire.len() - 1]).is_err());
        wire.push(0);
        assert!(Proof::decode(&wire).is_err());
        assert!(key(a.domain, &vec![0; MAX_IDENTITY_BYTES + 1]).is_err());
        assert!(leaf(a, &vec![0; MAX_LEAF_BYTES + 1]).is_err());
    }
    #[test]
    fn bounded_fixture_tree_matches_incremental_proofs() {
        use super::test_support::Tree;
        let domain = IndexDomain::DatasetCustody;
        let mut tree = Tree::new(domain);
        for i in 0..8u8 {
            let k = key(domain, &[i + 1]).unwrap();
            let value = leaf(k, &[i + 11]).unwrap();
            let proof = tree.proof(k).unwrap();
            let prior = tree.root();
            proof.verify(k, None, &prior).unwrap();
            let next = proof.replace(k, None, Some(value), &prior).unwrap();
            tree.set(k, Some(value)).unwrap();
            assert_eq!(tree.root(), next);
        }
        for i in 0..8u8 {
            let k = key(domain, &[i + 1]).unwrap();
            let value = leaf(k, &[i + 11]).unwrap();
            tree.proof(k)
                .unwrap()
                .verify(k, Some(value), &tree.root())
                .unwrap();
        }
        let k = key(domain, b"missing").unwrap();
        tree.proof(k)
            .unwrap()
            .verify(k, None, &tree.root())
            .unwrap();
        assert_eq!(
            Proof::for_empty_tree(domain).verify(k, None, &tree.root()),
            Err(IndexError::RootMismatch)
        );
    }
    #[test]
    fn two_distinct_leaves_and_nonmembership_under_nonempty_root() {
        let a = key(IndexDomain::DatasetCustody, b"first holder set").unwrap();
        let b = key(a.domain, b"second holder set").unwrap();
        let la = leaf(a, b"set A").unwrap();
        let lb = leaf(b, b"set B").unwrap();
        // Independent small-tree oracle: first leaf path becomes sibling
        // subtree at the first differing root bit.
        let divergence = (0..DEPTH)
            .find(|i| bit(&a.path, *i) != bit(&b.path, *i))
            .unwrap();
        let sibling_height = DEPTH - 1 - divergence;
        let e = empties(a.domain);
        let mut h = la.digest;
        for height in 1..=sibling_height {
            h = if bit(&a.path, DEPTH - height) {
                branch(a.domain, height as u16, &e[height - 1], &h)
            } else {
                branch(a.domain, height as u16, &h, &e[height - 1])
            };
        }
        let root_a = single_leaf_root(la);
        let mut wire = empty_proof(a.domain).encode();
        wire[sibling_height * 32..(sibling_height + 1) * 32].copy_from_slice(&h);
        let pb = Proof::decode(&wire).unwrap();
        pb.verify(b, None, &root_a).unwrap();
        let both = pb.replace(b, None, Some(lb), &root_a).unwrap();
        pb.verify(b, Some(lb), &both).unwrap();
        assert!(pb.verify(b, None, &both).is_err());
        assert!(pb.verify(b, Some(lb), &root_a).is_err());
    }
}
