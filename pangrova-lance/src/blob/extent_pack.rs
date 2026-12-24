//! Test-only bounded single-object container for the candidate extent profile.
//! Local slots never contain their own provider version or whole-object digest.
//! The original verified outer object receipt must bind the immutable pack.
use sha2::{Digest, Sha256};
use std::ops::Range;

use super::hierarchical_extent::{Child, Extent};

const MAGIC: &[u8] = b"pangrova.lance.managed-blob.extent-pack.candidate.v1\0";
const SLOT_DOMAIN: &[u8] = b"pangrova.lance.managed-blob.extent-pack.local-slot.v1\0";
const MAX_ENTRIES: usize = 64;
const MAX_OBJECT: u64 = 1024 * 1024;
const MAX_ENTRY: u64 = 64 * 1024;
const HEADER: usize = 32+4+8+8+4;
const ENTRY: usize = 1+8+8+8+8+32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub kind: u8, // 1 leaf, 2 extent node
    pub first: u64,
    pub rows: u64,
    pub offset: u64,
    pub bytes: u64,
    pub digest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Index {
    pub scope: [u8; 32],
    pub field: u32,
    pub version: u64,
    pub rows: u64,
    pub entries: Vec<Entry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Seal {
    pub scope: [u8; 32],
    pub field: u32,
    pub version: u64,
    pub rows: u64,
    pub index_bytes: u64,
    pub index_sha: [u8; 32],
    pub object_bytes: u64,
    pub root_sha: [u8; 32],
}

pub(super) fn digest(bytes: &[u8]) -> [u8; 32] { Sha256::digest(bytes).into() }

pub(super) fn local_slot(scope: [u8; 32], field: u32, version: u64, ordinal: usize,
        entry: &Entry) -> Option<[u8; 32]> {
    if ordinal >= MAX_ENTRIES || entry.rows == 0 || entry.bytes == 0 || entry.bytes > MAX_ENTRY {
        return None;
    }
    let mut h = Sha256::new();
    h.update(SLOT_DOMAIN); h.update(scope); h.update(field.to_be_bytes());
    h.update(version.to_be_bytes()); h.update((ordinal as u32).to_be_bytes());
    h.update([entry.kind]); h.update(entry.first.to_be_bytes()); h.update(entry.rows.to_be_bytes());
    h.update(entry.bytes.to_be_bytes()); h.update(entry.digest);
    Some(h.finalize().into())
}

impl Index {
    fn directory_bytes(count: usize) -> Option<usize> {
        if !(2..=MAX_ENTRIES).contains(&count) { return None; }
        Some(MAGIC.len()+HEADER+count*ENTRY)
    }

    fn encode(&self) -> Option<Vec<u8>> {
        let index_bytes = Self::directory_bytes(self.entries.len())?;
        if self.field > i32::MAX as u32 || self.version == 0 || self.rows == 0 { return None; }
        let root = self.entries.last()?;
        if root.kind != 2 || root.first != 0 || root.rows != self.rows { return None; }
        let mut at = index_bytes as u64;
        let mut out = Vec::with_capacity(index_bytes);
        out.extend_from_slice(MAGIC); out.extend_from_slice(&self.scope);
        out.extend_from_slice(&self.field.to_be_bytes()); out.extend_from_slice(&self.version.to_be_bytes());
        out.extend_from_slice(&self.rows.to_be_bytes());
        out.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        for entry in &self.entries {
            if !matches!(entry.kind, 1 | 2) || entry.rows == 0
                || entry.first.checked_add(entry.rows)? > self.rows
                || entry.offset != at || entry.bytes == 0 || entry.bytes > MAX_ENTRY {
                return None;
            }
            at = at.checked_add(entry.bytes)?;
            if at > MAX_OBJECT { return None; }
            out.push(entry.kind);
            for value in [entry.first,entry.rows,entry.offset,entry.bytes] {
                out.extend_from_slice(&value.to_be_bytes());
            }
            out.extend_from_slice(&entry.digest);
        }
        Some(out)
    }

    pub(super) fn verify(bytes: &[u8], seal: &Seal) -> Option<Self> {
        if bytes.len() > Self::directory_bytes(MAX_ENTRIES)?
            || bytes.len() as u64 != seal.index_bytes || digest(bytes) != seal.index_sha
            || seal.object_bytes > MAX_OBJECT { return None; }
        let b = bytes.strip_prefix(MAGIC)?;
        let read_u32 = |s: &[u8]| Some(u32::from_be_bytes(s.try_into().ok()?));
        let read_u64 = |s: &[u8]| Some(u64::from_be_bytes(s.try_into().ok()?));
        let count = read_u32(b.get(52..56)?)? as usize;
        if bytes.len() != Self::directory_bytes(count)? { return None; }
        let mut entries = Vec::with_capacity(count);
        for e in b.get(HEADER..)?.chunks_exact(ENTRY) {
            entries.push(Entry { kind: e[0], first: read_u64(&e[1..9])?, rows: read_u64(&e[9..17])?,
                offset: read_u64(&e[17..25])?, bytes: read_u64(&e[25..33])?,
                digest: e[33..65].try_into().ok()? });
        }
        let index = Self { scope: b.get(..32)?.try_into().ok()?, field: read_u32(b.get(32..36)?)?,
            version: read_u64(b.get(36..44)?)?, rows: read_u64(b.get(44..52)?)?, entries };
        let root = index.entries.last()?;
        (index.scope == seal.scope && index.field == seal.field && index.version == seal.version
            && index.rows == seal.rows && root.digest == seal.root_sha
            && root.offset.checked_add(root.bytes)? == seal.object_bytes && index.encode()? == bytes)
            .then_some(index)
    }

    pub(super) fn range(&self, ordinal: usize) -> Option<Range<u64>> {
        let e = self.entries.get(ordinal)?;
        Some(e.offset..e.offset.checked_add(e.bytes)?)
    }

    pub(super) fn verify_range(&self, ordinal: usize, bytes: &[u8]) -> bool {
        self.entries.get(ordinal).is_some_and(|e| bytes.len() as u64 == e.bytes && digest(bytes) == e.digest)
    }

    /// The indexed root must be read via the outer exact object receipt and
    /// match the independent retained root. No provider authority is created here.
    pub(super) fn root(&self, bytes: &[u8]) -> Option<Extent> {
        let ordinal = self.entries.len().checked_sub(1)?;
        if !self.verify_range(ordinal, bytes) { return None; }
        Extent::require_root(bytes, self.entries[ordinal].digest, self.scope, self.field,
            self.version,self.rows)
    }

    /// Resolve only a prior local slot; external links require their original
    /// distinct accepted pack version/receipt and are not this operation.
    fn resolve_local(&self, parent: usize, ordinal: usize, child: &Child) -> Option<Range<u64>> {
        if ordinal >= parent || parent >= self.entries.len() { return None; }
        let e = self.entries.get(ordinal)?;
        if child.first != e.first || child.rows != e.rows || child.version != self.version
            || child.bytes != e.bytes || child.content != e.digest
            || child.receipt != local_slot(self.scope,self.field,self.version,ordinal,e)? {
            return None;
        }
        self.range(ordinal)
    }

    pub(super) fn resolve_root_leaf(&self, root_bytes: &[u8], slot: usize, child_index: usize)
            -> Option<Range<u64>> {
        let root = self.root(root_bytes)?;
        if root.level != 1 || self.entries.get(slot)?.kind != 1 { return None; }
        self.resolve_local(self.entries.len().checked_sub(1)?,slot,root.children.get(child_index)?)
    }

    /// A prior complete leaf, reachable from the verified retained root of the
    /// single-level pack. The receipt identity must come from the original
    /// accepted version owner; it is never reconstructed from content alone.
    pub(super) fn reuse_prior_leaf(&self, prior_root: &[u8], slot: usize, child_index: usize,
            actual_leaf: &[u8], prior_receipt: [u8;32], target_scope: [u8;32],
            target_field: u32, successor_version: u64) -> Option<Child> {
        if target_scope != self.scope || target_field != self.field || successor_version <= self.version
            || !self.verify_range(slot,actual_leaf) { return None; }
        let range = self.resolve_root_leaf(prior_root,slot,child_index)?;
        let root = self.root(prior_root)?;
        let child = root.children.get(child_index)?;
        if child.rows != 256 || child.first % 256 != 0 { return None; }
        let mut h = Sha256::new();
        h.update(b"pangrova.lance.managed-blob.extent-pack.prior-range.v1\0");
        h.update(prior_receipt); h.update(self.scope); h.update(self.field.to_be_bytes());
        h.update(self.version.to_be_bytes()); h.update(child.first.to_be_bytes());
        h.update(child.rows.to_be_bytes()); h.update(range.start.to_be_bytes());
        h.update(range.end.to_be_bytes()); h.update(child.content);
        Some(Child { receipt: h.finalize().into(), ..child.clone() })
    }
}

/// Build one explicitly bounded pack with one actual leaf and root candidate;
/// general append-tree assembly is a later profile step.
pub(super) fn single_leaf(scope: [u8;32], field: u32, version: u64, rows: u64,
        leaf: &[u8], proof: [u8;32]) -> Option<(Vec<u8>,Seal)> {
    let index_bytes = Index::directory_bytes(2)? as u64;
    let first = Entry { kind:1,first:0,rows,offset:index_bytes,bytes:leaf.len() as u64,digest:digest(leaf) };
    let link = Child { first:0,rows,version,bytes:first.bytes,
        receipt:local_slot(scope,field,version,0,&first)?,content:first.digest,proof };
    let node = Extent { scope,field,version,level:1,first:0,rows,children:vec![link] }.encode()?;
    let root = Entry { kind:2,first:0,rows,offset:first.offset.checked_add(first.bytes)?,
        bytes:node.len() as u64,digest:digest(&node) };
    let index = Index { scope,field,version,rows,entries:vec![first,root] }.encode()?;
    let object_bytes = root.offset.checked_add(root.bytes)?;
    let seal = Seal { scope,field,version,rows,index_bytes,index_sha:digest(&index),
        object_bytes,root_sha:root.digest };
    let mut pack = index;pack.extend_from_slice(leaf);pack.extend_from_slice(&node);
    (pack.len() as u64 == object_bytes).then_some((pack,seal))
}

#[test]
fn exact_index_and_local_ranges_without_self_receipt() {
    let scope = digest(b"fixture"); let proof = digest(b"independent rows");
    let (pack,seal) = single_leaf(scope,7,2,12,b"actual leaf bytes",proof).unwrap();
    let hex = |bytes: [u8;32]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    assert_eq!(seal.index_bytes,239);
    assert_eq!(pack.len(),502);
    assert_eq!(hex(seal.index_sha),"ceba9704417e3ab6edb0be748abdff71c4ceee8d0e33e1e18329f17fb7c5aa94");
    assert_eq!(hex(seal.root_sha),"a0877464fc24ec2212d2ba43f0809c307ee99a8c27f6cc5cd58fa4996c5173b2");
    assert_eq!(hex(digest(&pack)),"a85b1a4fcfb3dd88becd3f3b5bdbcd1895f35be3263eb6349506116d89a9d994");
    let index = Index::verify(&pack[..seal.index_bytes as usize],&seal).unwrap();
    let root_range=index.range(1).unwrap();
    let root=index.root(&pack[root_range.start as usize..root_range.end as usize]).unwrap();
    let leaf_range=index.resolve_local(1,0,&root.children[0]).unwrap();
    assert!(index.verify_range(0,&pack[leaf_range.start as usize..leaf_range.end as usize]));
    assert!(!index.verify_range(0,b"actual leaf byte!"));
    assert!(index.resolve_local(0,0,&root.children[0]).is_none());
    let mut wrong=root.children[0].clone();wrong.receipt=[0;32];
    assert!(index.resolve_local(1,0,&wrong).is_none());
    let mut wrong=seal.clone();wrong.version+=1;
    assert!(Index::verify(&pack[..seal.index_bytes as usize],&wrong).is_none());
    let mut wrong=seal.clone();wrong.object_bytes+=1;
    assert!(Index::verify(&pack[..seal.index_bytes as usize],&wrong).is_none());
    let mut altered=pack.clone();altered[leaf_range.start as usize]^=1;
    assert!(!index.verify_range(0,&altered[leaf_range.start as usize..leaf_range.end as usize]));
}

#[test]
fn only_complete_original_leaf_may_reuse_exact_prior_pack_range() {
    let scope=digest(b"scope"); let proof=digest(b"verified independent leaf");
    let leaf=b"complete leaf";
    let (pack,seal)=single_leaf(scope,7,1,256,leaf,proof).unwrap();
    let index=Index::verify(&pack[..seal.index_bytes as usize],&seal).unwrap();
    let r=index.range(1).unwrap();
    let root_bytes=&pack[r.start as usize..r.end as usize];
    let old_receipt=digest(b"fixture exact old provider receipt");
    let old=index.reuse_prior_leaf(root_bytes,0,0,leaf,old_receipt,scope,7,2).unwrap();
    let different=index.reuse_prior_leaf(root_bytes,0,0,leaf,digest(b"other versioned receipt"),scope,7,2).unwrap();
    assert_ne!(old.receipt,different.receipt);
    assert!(index.reuse_prior_leaf(root_bytes,0,0,leaf,old_receipt,scope,7,1).is_none());
    assert!(index.reuse_prior_leaf(root_bytes,0,0,leaf,old_receipt,[0;32],7,2).is_none());
    assert!(index.reuse_prior_leaf(root_bytes,0,0,b"COMPLETE LEAF",old_receipt,scope,7,2).is_none());
    let (partial,partial_seal)=single_leaf(scope,7,1,255,leaf,proof).unwrap();
    let partial_index=Index::verify(&partial[..partial_seal.index_bytes as usize],&partial_seal).unwrap();
    let r=partial_index.range(1).unwrap();
    assert!(partial_index.reuse_prior_leaf(&partial[r.start as usize..r.end as usize],0,0,
        leaf,old_receipt,scope,7,2).is_none());
}
