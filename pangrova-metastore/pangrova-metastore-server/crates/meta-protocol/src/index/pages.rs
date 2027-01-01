//! Internal canonical immutable physical authenticated index. Registered domain
//! adapters validate original typed identities and bodies. This module offers
//! no public KV, ownership, network authority or provider mutation.
use crate::index::{
    self as index, Hash, IndexDomain, IndexKey, LeafHash, Proof, DEPTH, MAX_IDENTITY_BYTES,
    MAX_LEAF_BYTES,
};
use crate::object::ImmutableObjectRef;
use crate::storage::{CodecError, Cursor};
use meta_common::digest::sha256 as sha;

const MAGIC: &[u8] = b"PANGROVA-META-IMMUTABLE-INDEX-PAGE-V1\0";
pub const MAX_PAGE_BYTES: usize = 1024 * 1024;

pub trait DomainLeaf {
    const DOMAIN: IndexDomain;
    fn max_page_bytes(&self) -> usize;
    fn permits_empty_pivot(&self) -> bool;
    /// Current committed domain object-size and route restrictions.
    fn require_object(&self, object: &ImmutableObjectRef) -> Result<(), CodecError>;
    /// Validate full canonical identity including original typed domain scope.
    fn require_identity(&self, identity: &[u8]) -> Result<(), CodecError>;
    /// Validate canonical typed leaf body and its complete pivot identity.
    fn require_body(&self, identity: &[u8], body: &[u8]) -> Result<(), CodecError>;
}

#[derive(Clone, Copy, Debug)]
pub struct PathReadLimits {
    pub max_page_reads: usize,
    pub max_total_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeRef {
    pub object: ImmutableObjectRef,
    pub height: u16,
    pub tree_sha256: Hash,
}

fn empty(domain: IndexDomain, height: usize) -> Result<Hash, CodecError> {
    index::empty_at(domain, height).map_err(|_| CodecError::Bounds)
}

fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}

impl NodeRef {
    pub fn require(&self, domain: IndexDomain, height: usize) -> Result<(), CodecError> {
        self.object.validate(MAX_PAGE_BYTES as u64)?;
        if usize::from(self.height) != height || self.tree_sha256 == empty(domain, height)? {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append<D: DomainLeaf>(
        &self,
        out: &mut Vec<u8>,
        domain: &D,
        height: usize,
    ) -> Result<(), CodecError> {
        self.require(D::DOMAIN, height)?;
        require_domain_object(domain, &self.object)?;
        self.object.append(out, MAX_PAGE_BYTES as u64)?;
        out.extend(self.height.to_be_bytes());
        out.extend(self.tree_sha256);
        Ok(())
    }
    pub(crate) fn read<D: DomainLeaf>(
        r: &mut Cursor<'_>,
        domain: &D,
        height: usize,
    ) -> Result<Self, CodecError> {
        let node = Self::read_any_height(r, domain)?;
        if usize::from(node.height) != height {
            return Err(CodecError::Inconsistent);
        }
        Ok(node)
    }
    pub(crate) fn read_any_height<D: DomainLeaf>(
        r: &mut Cursor<'_>,
        domain: &D,
    ) -> Result<Self, CodecError> {
        let node = Self {
            object: ImmutableObjectRef::read(r, MAX_PAGE_BYTES as u64)?,
            height: r.u16()?,
            tree_sha256: hash(r)?,
        };
        node.require(D::DOMAIN, usize::from(node.height))?;
        require_domain_object(domain, &node.object)?;
        Ok(node)
    }
}

fn require_domain_object<D: DomainLeaf>(
    domain: &D,
    object: &ImmutableObjectRef,
) -> Result<(), CodecError> {
    let max = domain.max_page_bytes();
    if max == 0 || max > MAX_PAGE_BYTES {
        return Err(CodecError::Bounds);
    }
    object.validate(max as u64)?;
    domain.require_object(object)
}

fn key<D: DomainLeaf>(domain: &D, identity: &[u8]) -> Result<IndexKey, CodecError> {
    domain.require_identity(identity)?;
    index::key(D::DOMAIN, identity).map_err(|_| CodecError::Bounds)
}
fn leaf<D: DomainLeaf>(
    domain: &D,
    identity: &[u8],
    body: Option<&[u8]>,
) -> Result<Option<LeafHash>, CodecError> {
    let key = key(domain, identity)?;
    body.map(|b| {
        domain.require_body(identity, b)?;
        index::leaf(key, b).map_err(|_| CodecError::Bounds)
    })
    .transpose()
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct IndexPage {
    pivot: Vec<u8>,
    body: Option<Vec<u8>>,
    siblings: Vec<Option<NodeRef>>,
}
impl IndexPage {
    fn roots<D: DomainLeaf>(&self, domain: &D) -> Result<Vec<Hash>, CodecError> {
        if self.siblings.len() != DEPTH {
            return Err(CodecError::Bounds);
        }
        if self.body.is_none() && !domain.permits_empty_pivot() {
            return Err(CodecError::Inconsistent);
        }
        let pivot = key(domain, &self.pivot)?;
        let mut roots = Vec::with_capacity(DEPTH + 1);
        roots.push(
            leaf(domain, &self.pivot, self.body.as_deref())?
                .map(|l| l.digest())
                .unwrap_or(empty(D::DOMAIN, 0)?),
        );
        for (height, sibling) in self.siblings.iter().enumerate() {
            let h = match sibling {
                Some(n) => {
                    n.require(D::DOMAIN, height)?;
                    require_domain_object(domain, &n.object)?;
                    n.tree_sha256
                }
                None => empty(D::DOMAIN, height)?,
            };
            roots.push(
                index::parent_at(pivot, height + 1, &roots[height], &h)
                    .map_err(|_| CodecError::Inconsistent)?,
            );
        }
        if roots[DEPTH] == index::empty_root(D::DOMAIN) {
            return Err(CodecError::NonCanonical);
        }
        Ok(roots)
    }
    fn encode<D: DomainLeaf>(&self, domain: &D) -> Result<Vec<u8>, CodecError> {
        self.roots(domain)?;
        let mut out = Vec::new();
        out.extend(MAGIC);
        out.push(D::DOMAIN as u8);
        out.extend((self.pivot.len() as u16).to_be_bytes());
        out.extend(&self.pivot);
        match &self.body {
            None => out.push(0),
            Some(body) => {
                out.push(1);
                out.extend((body.len() as u32).to_be_bytes());
                out.extend(body);
            }
        }
        for (height, sibling) in self.siblings.iter().enumerate() {
            match sibling {
                None => out.push(0),
                Some(n) => {
                    out.push(1);
                    n.append(&mut out, domain, height)?;
                }
            }
        }
        if out.len() > domain.max_page_bytes().min(MAX_PAGE_BYTES) {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    fn decode<D: DomainLeaf>(bytes: &[u8], domain: &D) -> Result<Self, CodecError> {
        if bytes.len() > domain.max_page_bytes().min(MAX_PAGE_BYTES) {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        if r.take(MAGIC.len())? != MAGIC || r.u8()? != D::DOMAIN as u8 {
            return Err(CodecError::Schema);
        }
        let len = usize::from(r.u16()?);
        if len == 0 || len > MAX_IDENTITY_BYTES {
            return Err(CodecError::Bounds);
        }
        let pivot = r.take(len)?.to_vec();
        let body = match r.u8()? {
            0 => None,
            1 => {
                let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
                if n == 0 || n > MAX_LEAF_BYTES {
                    return Err(CodecError::Bounds);
                }
                Some(r.take(n)?.to_vec())
            }
            _ => return Err(CodecError::NonCanonical),
        };
        let mut siblings = Vec::with_capacity(DEPTH);
        for height in 0..DEPTH {
            siblings.push(match r.u8()? {
                0 => None,
                1 => Some(NodeRef::read(&mut r, domain, height)?),
                _ => return Err(CodecError::NonCanonical),
            });
        }
        r.finish()?;
        let page = Self {
            pivot,
            body,
            siblings,
        };
        if page.encode(domain)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(page)
    }
}

/// The original provider actor MUST read the exact version under the current
/// authoritative grant. Missing/broken objects are errors, never absence.
pub trait OriginalIndexReader {
    fn read_original(&mut self, object: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError>;
    /// Physical traversal provides the exact verified-target context as well
    /// as its immutable object. Existing exact-object readers still obtain
    /// the same original object; a witnessed authority reader MUST override
    /// this method to bind the actual selected subtree height and prefix.
    fn read_subtree(
        &mut self,
        node: &NodeRef,
        _expected_prefix: Option<Hash>,
    ) -> Result<Vec<u8>, CodecError> {
        self.read_original(&node.object)
    }
}

/// A checked reachable subtree; no caller-created leaf/provider pointer.
/// Coverage actors must separately charge their admitted aggregate budget
/// before calling this one-object reader.
pub struct VerifiedSubtree {
    page: IndexPage,
    key: IndexKey,
    roots: Vec<Hash>,
}
impl VerifiedSubtree {
    pub fn key(&self) -> IndexKey {
        self.key
    }
    pub fn pivot(&self) -> &[u8] {
        &self.page.pivot
    }
    pub fn body(&self) -> Option<&[u8]> {
        self.page.body.as_deref()
    }
    pub fn sibling(&self, height: usize) -> Option<&NodeRef> {
        self.page.siblings.get(height).and_then(Option::as_ref)
    }
    pub fn root_at(&self, height: usize) -> Option<Hash> {
        self.roots.get(height).copied()
    }
    pub fn sibling_prefix(&self, height: usize) -> Result<Hash, CodecError> {
        index::sibling_prefix(self.key, height).map_err(|_| CodecError::Bounds)
    }
}

pub fn verify_subtree_bytes<D: DomainLeaf>(
    domain: &D,
    node: &NodeRef,
    expected_prefix: Option<Hash>,
    bytes: &[u8],
    admitted_bytes: u64,
) -> Result<VerifiedSubtree, CodecError> {
    let height = usize::from(node.height);
    node.require(D::DOMAIN, height)?;
    require_domain_object(domain, &node.object)?;
    if node.object.size_bytes as u64 > admitted_bytes {
        return Err(CodecError::Bounds);
    }
    if bytes.len() as u64 != node.object.size_bytes as u64
        || sha(bytes) != node.object.content_sha256
    {
        return Err(CodecError::Checksum);
    }
    let page = IndexPage::decode(bytes, domain)?;
    let pivot = key(domain, &page.pivot)?;
    let roots = page.roots(domain)?;
    if roots[height] != node.tree_sha256
        || expected_prefix.is_some_and(|p| index::subtree_prefix(pivot, height) != Ok(p))
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(VerifiedSubtree {
        page,
        key: pivot,
        roots,
    })
}

pub fn read_verified_subtree<D: DomainLeaf>(
    domain: &D,
    node: &NodeRef,
    expected_prefix: Option<Hash>,
    reader: &mut impl OriginalIndexReader,
    admitted_bytes: u64,
) -> Result<VerifiedSubtree, CodecError> {
    let height = usize::from(node.height);
    node.require(D::DOMAIN, height)?;
    require_domain_object(domain, &node.object)?;
    if node.object.size_bytes as u64 > admitted_bytes {
        return Err(CodecError::Bounds);
    }
    let bytes = reader.read_subtree(node, expected_prefix)?;
    verify_subtree_bytes(domain, node, expected_prefix, &bytes, admitted_bytes)
}

#[derive(Clone, Debug)]
pub struct OriginalPath {
    root: Option<NodeRef>,
    identity: Vec<u8>,
    body: Option<Vec<u8>>,
    siblings: Vec<Option<NodeRef>>,
}
impl OriginalPath {
    /// Canonical absence only for a selected root with no immutable page. This method
    /// cannot prove absence for a non-empty root (callers verify exact root equality).
    pub fn empty_tree<D:DomainLeaf>(domain:&D,identity:Vec<u8>)->Result<Self,CodecError>{
        let path=Self{root:None,body:None,identity,siblings:vec![None;DEPTH]};
        path.proof(domain)?;Ok(path)
    }
    pub fn body(&self) -> Option<&[u8]> {
        self.body.as_deref()
    }
    pub fn identity(&self) -> &[u8] {
        &self.identity
    }
    pub fn root(&self) -> Option<&NodeRef> {
        self.root.as_ref()
    }
    pub fn proof<D: DomainLeaf>(&self, domain: &D) -> Result<Proof, CodecError> {
        if self.siblings.len() != DEPTH {
            return Err(CodecError::Bounds);
        }
        if let Some(root) = &self.root {
            root.require(D::DOMAIN, DEPTH)?;
            require_domain_object(domain, &root.object)?;
        }
        let mut raw = Vec::with_capacity(DEPTH * 32);
        for (height, sibling) in self.siblings.iter().enumerate() {
            match sibling {
                Some(n) => {
                    n.require(D::DOMAIN, height)?;
                    require_domain_object(domain, &n.object)?;
                    raw.extend(n.tree_sha256);
                }
                None => raw.extend(empty(D::DOMAIN, height)?),
            }
        }
        let proof = Proof::decode(&raw).map_err(|_| CodecError::Bounds)?;
        let root = self
            .root
            .as_ref()
            .map(|n| n.tree_sha256)
            .unwrap_or(index::empty_root(D::DOMAIN));
        proof
            .verify(
                key(domain, &self.identity)?,
                leaf(domain, &self.identity, self.body.as_deref())?,
                &root,
            )
            .map_err(|_| CodecError::Checksum)?;
        Ok(proof)
    }
    /// Portable evidence of the exact selected old physical root and path.
    /// Decode verifies the logical proof; the original bounded physical read
    /// and receipt are still separately required by the authoritative actor.
    pub fn encode<D: DomainLeaf>(&self, domain: &D) -> Result<Vec<u8>, CodecError> {
        self.proof(domain)?;
        if self.siblings.len() != DEPTH {
            return Err(CodecError::Bounds);
        }
        let mut out = vec![D::DOMAIN as u8];
        match &self.root {
            None => out.push(0),
            Some(n) => {
                out.push(1);
                n.append(&mut out, domain, DEPTH)?;
            }
        }
        out.extend((self.identity.len() as u16).to_be_bytes());
        out.extend(&self.identity);
        match &self.body {
            None => out.push(0),
            Some(b) => {
                out.push(1);
                out.extend((b.len() as u32).to_be_bytes());
                out.extend(b);
            }
        }
        for (height, sibling) in self.siblings.iter().enumerate() {
            match sibling {
                None => out.push(0),
                Some(n) => {
                    out.push(1);
                    n.append(&mut out, domain, height)?;
                }
            }
        }
        if out.len() > MAX_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }

    pub fn decode<D: DomainLeaf>(bytes: &[u8], domain: &D) -> Result<Self, CodecError> {
        if bytes.len() > MAX_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        if r.u8()? != D::DOMAIN as u8 {
            return Err(CodecError::Schema);
        }
        let root = match r.u8()? {
            0 => None,
            1 => Some(NodeRef::read(&mut r, domain, DEPTH)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let len = usize::from(r.u16()?);
        if len == 0 || len > MAX_IDENTITY_BYTES {
            return Err(CodecError::Bounds);
        }
        let identity = r.take(len)?.to_vec();
        let body = match r.u8()? {
            0 => None,
            1 => {
                let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
                if n == 0 || n > MAX_LEAF_BYTES {
                    return Err(CodecError::Bounds);
                }
                Some(r.take(n)?.to_vec())
            }
            _ => return Err(CodecError::NonCanonical),
        };
        let mut siblings = Vec::with_capacity(DEPTH);
        for height in 0..DEPTH {
            siblings.push(match r.u8()? {
                0 => None,
                1 => Some(NodeRef::read(&mut r, domain, height)?),
                _ => return Err(CodecError::NonCanonical),
            });
        }
        r.finish()?;
        let path = Self {
            root,
            identity,
            body,
            siblings,
        };
        if path.encode(domain)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(path)
    }
}

/// Strictly decreasing height; both read count and bytes charged *before* I/O.
pub fn read_path<D: DomainLeaf>(
    domain: &D,
    root: Option<&NodeRef>,
    identity: &[u8],
    reader: &mut impl OriginalIndexReader,
    limits: PathReadLimits,
) -> Result<OriginalPath, CodecError> {
    if limits.max_page_reads == 0
        || limits.max_page_reads > DEPTH + 1
        || limits.max_total_bytes == 0
        || limits.max_total_bytes > (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64
    {
        return Err(CodecError::Bounds);
    }
    if let Some(n) = root {
        n.require(D::DOMAIN, DEPTH)?;
    }
    let target = key(domain, identity)?;
    let mut path = OriginalPath {
        root: root.cloned(),
        identity: identity.to_vec(),
        body: None,
        siblings: vec![None; DEPTH],
    };
    let mut next = root.cloned();
    let mut reads = 0usize;
    let mut charged = 0u64;
    while let Some(node) = next.take() {
        let height = usize::from(node.height);
        node.require(D::DOMAIN, height)?;
        reads = reads.checked_add(1).ok_or(CodecError::Bounds)?;
        charged = charged
            .checked_add(node.object.size_bytes as u64)
            .ok_or(CodecError::Bounds)?;
        if reads > limits.max_page_reads || charged > limits.max_total_bytes {
            return Err(CodecError::Bounds);
        }
        let verified = read_verified_subtree(
            domain,
            &node,
            Some(index::subtree_prefix(target, height).map_err(|_| CodecError::Inconsistent)?),
            reader,
            node.object.size_bytes as u64,
        )?;
        let page = verified.page;
        let pivot = verified.key;
        let roots = verified.roots;
        let mut h = height;
        while h > 0 {
            h -= 1;
            if index::same_child(target, pivot, h).map_err(|_| CodecError::Inconsistent)? {
                path.siblings[h] = page.siblings[h].clone();
            } else {
                // A deleted pivot may leave an empty subtree below the divergence.
                path.siblings[h] = if roots[h] == empty(D::DOMAIN, h)? {
                    None
                } else {
                    Some(NodeRef {
                        object: node.object.clone(),
                        height: h as u16,
                        tree_sha256: roots[h],
                    })
                };
                next = page.siblings[h].clone();
                break;
            }
        }
        if h == 0 && index::same_subtree(target, pivot, 0).map_err(|_| CodecError::Inconsistent)? {
            if page.pivot != identity {
                return Err(CodecError::Inconsistent);
            }
            path.body = page.body;
            break;
        }
    }
    path.proof(domain)?;
    Ok(path)
}

#[derive(Clone, Debug)]
pub struct PageChange {
    domain: IndexDomain,
    root: Hash,
    bytes: Option<Vec<u8>>,
}
impl PageChange {
    pub fn tree_sha256(&self) -> Hash {
        self.root
    }
    pub fn bytes(&self) -> Option<&[u8]> {
        self.bytes.as_deref()
    }
    /// Verify original immutable version readback of exactly the planned page.
    /// No object is permitted for the mathematically empty root.
    pub fn verify_readback<D: DomainLeaf>(
        &self,
        domain: &D,
        object: Option<ImmutableObjectRef>,
        bytes: Option<&[u8]>,
    ) -> Result<Option<NodeRef>, CodecError> {
        if self.domain != D::DOMAIN {
            return Err(CodecError::Inconsistent);
        }
        match (&self.bytes, object, bytes) {
            (None, None, None) => Ok(None),
            (Some(expected), Some(object), Some(bytes)) => {
                require_domain_object(domain, &object)?;
                if expected != bytes
                    || object.size_bytes as u64 != bytes.len() as u64
                    || object.content_sha256 != sha(bytes)
                {
                    return Err(CodecError::Checksum);
                }
                let page = IndexPage::decode(bytes, domain)?;
                if page.roots(domain)?[DEPTH] != self.root {
                    return Err(CodecError::Inconsistent);
                }
                Ok(Some(NodeRef {
                    object,
                    height: DEPTH as u16,
                    tree_sha256: self.root,
                }))
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
}

/// Build one exact immutable path-copy page from the selected current path.
/// The caller must verify the real original provider ACK before admitting its
/// pointer, and compare the same authoritative root in one atomic command.
pub fn prepare_change<D: DomainLeaf>(
    domain: &D,
    root: Option<&NodeRef>,
    path: &OriginalPath,
    expected: Option<&[u8]>,
    replacement: Option<&[u8]>,
) -> Result<PageChange, CodecError> {
    if root != path.root.as_ref()
        || expected != path.body()
        || expected == replacement
        || (replacement.is_none() && !domain.permits_empty_pivot())
    {
        return Err(CodecError::Inconsistent);
    }
    let proof = path.proof(domain)?;
    let key = key(domain, &path.identity)?;
    let current = root
        .map(|n| n.tree_sha256)
        .unwrap_or(index::empty_root(D::DOMAIN));
    let next = proof
        .replace(
            key,
            leaf(domain, &path.identity, expected)?,
            leaf(domain, &path.identity, replacement)?,
            &current,
        )
        .map_err(|_| CodecError::Checksum)?;
    if next == index::empty_root(D::DOMAIN) {
        return Ok(PageChange {
            domain: D::DOMAIN,
            root: next,
            bytes: None,
        });
    }
    let page = IndexPage {
        pivot: path.identity.clone(),
        body: replacement.map(<[u8]>::to_vec),
        siblings: path.siblings.clone(),
    };
    if page.roots(domain)?[DEPTH] != next {
        return Err(CodecError::Inconsistent);
    }
    Ok(PageChange {
        domain: D::DOMAIN,
        root: next,
        bytes: Some(page.encode(domain)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ObjectProvider;
    use std::collections::BTreeMap;
    struct Typed<const ARCHIVE: bool>;
    impl<const A: bool> DomainLeaf for Typed<A> {
        const DOMAIN: IndexDomain = if A {
            IndexDomain::ReceiptArchive
        } else {
            IndexDomain::DatasetCustody
        };
        fn max_page_bytes(&self) -> usize {
            MAX_PAGE_BYTES
        }
        fn permits_empty_pivot(&self) -> bool {
            !A
        }
        fn require_object(&self, object: &ImmutableObjectRef) -> Result<(), CodecError> {
            if object.scope_sha256 != [7; 32] {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        fn require_identity(&self, id: &[u8]) -> Result<(), CodecError> {
            if id.len() != 2 || id[0] != if A { 1 } else { 2 } {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        fn require_body(&self, id: &[u8], body: &[u8]) -> Result<(), CodecError> {
            if body.len() != 3 || &body[..2] != id {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
    }
    #[derive(Default)]
    struct Provider {
        objects: BTreeMap<String, Vec<u8>>,
        reads: usize,
    }
    impl OriginalIndexReader for Provider {
        fn read_original(&mut self, object: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            self.reads += 1;
            self.objects
                .get(&object.version_id)
                .cloned()
                .ok_or(CodecError::Inconsistent)
        }
    }
    impl Provider {
        fn put(&mut self, change: PageChange) -> Option<NodeRef> {
            let Some(bytes) = change.bytes() else {
                return change.verify_readback(&Typed::<false>, None, None).unwrap();
            };
            let id = format!("v{}", self.objects.len());
            let object = ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [7; 32],
                object_key: "fixed/index".into(),
                version_id: id.clone(),
                size_bytes: bytes.len() as i64,
                content_sha256: sha(bytes),
            };
            self.objects.insert(id, bytes.to_vec());
            change
                .verify_readback(&Typed::<false>, Some(object), Some(bytes))
                .unwrap()
        }
    }
    fn limits() -> PathReadLimits {
        PathReadLimits {
            max_page_reads: DEPTH + 1,
            max_total_bytes: (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
        }
    }
    fn mutate(
        p: &mut Provider,
        root: Option<&NodeRef>,
        id: u8,
        value: Option<u8>,
    ) -> Option<NodeRef> {
        let domain = Typed::<false>;
        let identity = [2, id];
        let path = read_path(&domain, root, &identity, p, limits()).unwrap();
        let portable = path.encode(&domain).unwrap();
        let restored = OriginalPath::decode(&portable, &domain).unwrap();
        let next = value.map(|n| [2, id, n]);
        let c = prepare_change(
            &domain,
            root,
            &restored,
            restored.body(),
            next.as_ref().map(|b| &b[..]),
        )
        .unwrap();
        p.put(c)
    }
    #[test]
    fn persistent_replace_delete_pivot_and_reopen_all_remaining_versions() {
        let d = Typed::<false>;
        let mut p = Provider::default();
        let mut root = None;
        let mut independent = index::test_support::Tree::new(IndexDomain::DatasetCustody);
        for id in 0..16u8 {
            root = mutate(&mut p, root.as_ref(), id, Some(id));
            let k = key(&d, &[2, id]).unwrap();
            independent
                .set(k, leaf(&d, &[2, id], Some(&[2, id, id])).unwrap())
                .unwrap();
            assert_eq!(root.as_ref().unwrap().tree_sha256, independent.root());
        }
        // Remove the newest physical pivot first, then diverging old pivots.
        let old = root.clone();
        for id in [15u8, 0, 4, 7, 12, 2, 1, 3, 5, 6, 8, 9, 10, 11, 13, 14] {
            root = mutate(&mut p, root.as_ref(), id, None);
            independent.set(key(&d, &[2, id]).unwrap(), None).unwrap();
            assert_eq!(
                root.as_ref()
                    .map(|n| n.tree_sha256)
                    .unwrap_or(index::empty_root(Typed::<false>::DOMAIN)),
                independent.root()
            );
            for candidate in 0..16u8 {
                let path = read_path(&d, root.as_ref(), &[2, candidate], &mut p, limits()).unwrap();
                path.proof(&d).unwrap();
                if candidate == id {
                    assert_eq!(path.body(), None);
                }
            }
        }
        assert!(root.is_none());
        assert_eq!(
            read_path(&d, old.as_ref(), &[2, 15], &mut p, limits())
                .unwrap()
                .body(),
            Some(&[2, 15, 15][..])
        );
    }
    #[test]
    fn archive_domain_does_not_allow_even_last_leaf_removal() {
        let d = Typed::<true>;
        let mut p = Provider::default();
        let path = read_path(&d, None, &[1, 0], &mut p, limits()).unwrap();
        let change = prepare_change(&d, None, &path, None, Some(&[1, 0, 7])).unwrap();
        let bytes = change.bytes().unwrap().to_vec();
        let object = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            object_key: "fixed/archive".into(),
            version_id: "archive-v1".into(),
            size_bytes: bytes.len() as i64,
            content_sha256: sha(&bytes),
        };
        p.objects.insert(object.version_id.clone(), bytes.clone());
        assert!(change
            .verify_readback(&Typed::<false>, Some(object.clone()), Some(&bytes))
            .is_err());
        let root = change
            .verify_readback(&d, Some(object), Some(&bytes))
            .unwrap()
            .unwrap();
        let path = read_path(&d, Some(&root), &[1, 0], &mut p, limits()).unwrap();
        assert!(prepare_change(&d, Some(&root), &path, Some(&[1, 0, 7]), None).is_err());
        let before = p.reads;
        let mut bad = root.clone();
        bad.object.scope_sha256 = [8; 32];
        assert!(read_path(&d, Some(&bad), &[1, 0], &mut p, limits()).is_err());
        assert_eq!(p.reads, before);
    }
    #[test]
    fn exact_read_budget_corruption_scope_stale_path_and_empty_no_pointer() {
        let d = Typed::<false>;
        let mut p = Provider::default();
        let root = mutate(&mut p, None, 0, Some(7)).unwrap();
        let path = read_path(&d, Some(&root), &[2, 0], &mut p, limits()).unwrap();
        let changed =
            prepare_change(&d, Some(&root), &path, Some(&[2, 0, 7]), Some(&[2, 0, 8])).unwrap();
        let new = p.put(changed).unwrap();
        assert!(prepare_change(&d, Some(&new), &path, Some(&[2, 0, 7]), None).is_err());
        let before = p.reads;
        assert!(read_path(
            &d,
            Some(&root),
            &[2, 0],
            &mut p,
            PathReadLimits {
                max_page_reads: 1,
                max_total_bytes: 1
            }
        )
        .is_err());
        assert_eq!(before, p.reads);
        assert!(read_path(&Typed::<true>, Some(&root), &[1, 0], &mut p, limits()).is_err());
        let encoded = path.encode(&d).unwrap();
        assert!(OriginalPath::decode(&encoded[..encoded.len() - 1], &d).is_err());
        assert!(OriginalPath::decode(&encoded, &Typed::<true>).is_err());
        let change = prepare_change(&d, Some(&root), &path, Some(&[2, 0, 7]), None).unwrap();
        assert!(change.bytes().is_none());
        assert!(change.verify_readback(&Typed::<true>, None, None).is_err());
        assert!(change
            .verify_readback(&d, Some(root.object.clone()), None)
            .is_err());
        p.objects.remove(&root.object.version_id);
        assert!(read_path(&d, Some(&root), &[2, 0], &mut p, limits()).is_err());
        p.objects.insert(
            root.object.version_id.clone(),
            vec![0; root.object.size_bytes as usize],
        );
        assert!(read_path(&d, Some(&root), &[2, 0], &mut p, limits()).is_err());
    }
}
