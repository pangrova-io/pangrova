//! Archive-specific immutable physical index adapter. All physical NodeRef,
//! page encoding, path traversal, COW and readback use one shared implementation.
//! No retained old page parser or compatibility format.
use super::transfer::ArchiveTransferState;
use super::*;
use crate::index::pages::{
    self as physical, DomainLeaf, NodeRef, OriginalIndexReader, PathReadLimits, MAX_PAGE_BYTES,
};
use crate::index::{IndexDomain, DEPTH};

struct ArchiveDomain<'a> {
    scope: &'a [u8],
    limits: ArchiveLimits,
    transfer: Option<&'a ArchiveTransferState>,
}
impl DomainLeaf for ArchiveDomain<'_> {
    const DOMAIN: IndexDomain = DOMAIN;
    fn max_page_bytes(&self) -> usize {
        usize::try_from(self.limits.max_object_bytes.min(MAX_PAGE_BYTES as u64)).unwrap_or(0)
    }
    fn permits_empty_pivot(&self) -> bool {
        false
    }
    fn require_object(&self, object: &ImmutableObjectRef) -> Result<(), CodecError> {
        object.validate(self.limits.max_object_bytes)?;
        if let Some(t) = self.transfer {
            if t.scope_id != self.scope {
                return Err(CodecError::Inconsistent);
            }
            t.namespace.require_index_ref(
                &t.cluster_incarnation,
                &t.scope_id,
                t.prior_committed_sequence()?,
                object,
                self.limits.max_object_bytes,
            )?;
        }
        Ok(())
    }
    fn require_identity(&self, identity: &[u8]) -> Result<(), CodecError> {
        let (scope, _) = decode_identity(identity)?;
        if scope != self.scope {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn require_body(&self, identity: &[u8], body: &[u8]) -> Result<(), CodecError> {
        let (scope, op) = decode_identity(identity)?;
        let leaf = ArchiveLeaf::decode(body, self.limits)?;
        if scope != self.scope
            || leaf.scope_id != scope
            || leaf.operation_id != op
            || leaf.encode(self.limits)? != body
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(t) = self.transfer {
            t.namespace.require_receipt_ref(
                &t.cluster_incarnation,
                &t.scope_id,
                t.prior_committed_sequence()?,
                &leaf.object,
                self.limits.max_object_bytes,
            )?;
        }
        Ok(())
    }
}
fn identity(scope: &[u8], operation: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(scope)?;
    opaque(operation)?;
    let mut p = Vec::new();
    framed(&mut p, scope)?;
    framed(&mut p, operation)?;
    Ok(p)
}
fn decode_identity(bytes: &[u8]) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let mut r = Cursor::new(bytes);
    let scope = read_frame(&mut r, MAX_OP_ID)?;
    let op = read_frame(&mut r, MAX_OP_ID)?;
    r.finish()?;
    if identity(&scope, &op)? != bytes {
        return Err(CodecError::NonCanonical);
    }
    Ok((scope, op))
}
fn node(root: &ArchiveRoot) -> Option<NodeRef> {
    root.index.as_ref().map(|r| NodeRef {
        object: r.object.clone(),
        height: DEPTH as u16,
        tree_sha256: root.tree_sha256,
    })
}

#[derive(Clone, Debug)]
pub struct OriginalPath {
    root_commitment: Hash,
    scope: Vec<u8>,
    operation: Vec<u8>,
    leaf: Option<ArchiveLeaf>,
    path: physical::OriginalPath,
    verified: Proof,
}
impl OriginalPath {
    fn from_shared(
        root_commitment: Hash,
        scope: Vec<u8>,
        path: physical::OriginalPath,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let (actual, operation) = decode_identity(path.identity())?;
        if actual != scope {
            return Err(CodecError::Inconsistent);
        }
        let domain = ArchiveDomain {
            scope: &scope,
            limits,
            transfer: None,
        };
        let verified = path.proof(&domain)?;
        let leaf = path
            .body()
            .map(|v| ArchiveLeaf::decode(v, limits))
            .transpose()?;
        Ok(Self {
            root_commitment,
            scope,
            operation,
            leaf,
            path,
            verified,
        })
    }
    /// Archive wrapper binds full logical retention root commitment to the one
    /// shared portable physical path. The common path includes exact old root ref.
    pub fn encode(&self, limits: ArchiveLimits) -> Result<Vec<u8>, CodecError> {
        let domain = ArchiveDomain {
            scope: &self.scope,
            limits,
            transfer: None,
        };
        let raw = self.path.encode(&domain)?;
        let mut p = Vec::new();
        p.extend(self.root_commitment);
        framed(&mut p, &self.scope)?;
        p.extend(
            u32::try_from(raw.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        p.extend(raw);
        if p.len() > MAX_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(bytes: &[u8], limits: ArchiveLimits) -> Result<Self, CodecError> {
        valid_limits(limits)?;
        if bytes.len() > MAX_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let root_commitment = hash(&mut r)?;
        let scope = read_frame(&mut r, MAX_OP_ID)?;
        let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        if n > MAX_PAGE_BYTES {
            return Err(CodecError::Bounds);
        }
        let raw = r.take(n)?;
        r.finish()?;
        let path = physical::OriginalPath::decode(
            raw,
            &ArchiveDomain {
                scope: &scope,
                limits,
                transfer: None,
            },
        )?;
        let out = Self::from_shared(root_commitment, scope, path, limits)?;
        if out.encode(limits)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(out)
    }
    // Admission consumes the selected path. Move its verified proof and
    // leaf into evidence without cloning the 256 sibling hashes.
    fn into_proof(self) -> ArchiveLookupProof {
        ArchiveLookupProof {
            expected_root: self.root_commitment,
            path: self.verified,
            leaf: self.leaf,
        }
    }
    pub fn proof(&self) -> Result<ArchiveLookupProof, CodecError> {
        Ok(ArchiveLookupProof {
            expected_root: self.root_commitment,
            path: self.verified.clone(),
            leaf: self.leaf.clone(),
        })
    }
    /// Before the original stage accepts a path, prove every old physical node
    /// belongs to the exact committed original archive namespace/sequence. This
    /// cannot substitute for actual provider reads under current role.
    pub fn require_original_namespace(
        &self,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<(), CodecError> {
        if transfer.scope_id != self.scope {
            return Err(CodecError::Inconsistent);
        }
        self.path.proof(&ArchiveDomain {
            scope: &self.scope,
            limits,
            transfer: Some(transfer),
        })?;
        Ok(())
    }
}
/// Single original selected archive root/transfer relationship validator.
/// Pure structure only; it cannot grant provider access.
impl ArchiveRoot {
    pub fn require_original_transfer(
        &self,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<Hash, CodecError> {
        let commitment = self.commitment(limits)?;
        transfer.encode(0, limits.max_object_bytes)?;
        if self.scope_id != transfer.scope_id
            || self.count > transfer.prior_committed_sequence()?
            || transfer
                .active
                .receipt()
                .is_some_and(|a| a.root_commitment != commitment)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(commitment)
    }
}
pub fn read_path(
    root: &ArchiveRoot,
    transfer: &ArchiveTransferState,
    scope: &[u8],
    operation: &[u8],
    reader: &mut impl OriginalIndexReader,
    limits: ArchiveLimits,
    read_limits: PathReadLimits,
) -> Result<OriginalPath, CodecError> {
    let commitment = root.require_original_transfer(transfer, limits)?;
    if root.scope_id != scope {
        return Err(CodecError::Inconsistent);
    }
    let domain = ArchiveDomain {
        scope,
        limits,
        transfer: Some(transfer),
    };
    let path = physical::read_path(
        &domain,
        node(root).as_ref(),
        &identity(scope, operation)?,
        reader,
        read_limits,
    )?;
    let path = OriginalPath::from_shared(commitment, scope.to_vec(), path, limits)?;
    if path.operation != operation {
        return Err(CodecError::Inconsistent);
    }
    Ok(path)
}

/// Prior exact physical bytes are witnesses, never provider authority. The
/// server starts from its own currently authorized selected ArchiveRoot and
/// verifies each actual original ancestor before allowing the next exact
/// immutable ref. A caller namespace/key or logical membership alone cannot
/// grant a physical read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadNext {
    Sibling(u16),
    Receipt,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadAncestor {
    pub bytes: Vec<u8>,
    pub next: ReadNext,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalReadWitness {
    pub root_commitment: Hash,
    pub ancestors: Vec<ReadAncestor>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OriginalReadUse {
    Range { offset: u64, length: u64 },
    FixedRetention,
}
enum ResolvedArchiveRead {
    Page(NodeRef, Hash),
    Receipt(ArchiveLeaf),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalReadEdge {
    pub object: ImmutableObjectRef,
    pub next: ReadNext,
    pub offset: u64,
    pub length: u64,
}
/// Read a sealed exact portable witness from bounded spool. Only one
/// original ancestor page is resident at a time; the same parser validates
/// raw immutable version, parent prefix and strictly decreasing height.
pub trait WitnessProofSource: Send + Sync {
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn sha256(&self) -> Hash;
    fn open_reader(&self) -> Result<Box<dyn std::io::Read + Send>, CodecError>;
}
pub trait WitnessProofBuilder: Send {
    fn append(&mut self, bytes: &[u8], next: ReadNext) -> Result<(), CodecError>;
    fn source(&self) -> Result<Box<dyn WitnessProofSource>, CodecError>;
}
pub fn write_witness_header(
    root: Hash,
    count: usize,
    out: &mut impl std::io::Write,
) -> Result<(), CodecError> {
    if root == [0; 32] || count > DEPTH + 1 {
        return Err(CodecError::Bounds);
    }
    out.write_all(&root).map_err(|_| CodecError::Inconsistent)?;
    out.write_all(
        &u16::try_from(count)
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    )
    .map_err(|_| CodecError::Inconsistent)
}
pub fn write_witness_ancestor(
    bytes: &[u8],
    next: &ReadNext,
    out: &mut impl std::io::Write,
) -> Result<u64, CodecError> {
    if bytes.is_empty() || bytes.len() > MAX_PAGE_BYTES {
        return Err(CodecError::Bounds);
    }
    let tag = match next {
        ReadNext::Sibling(h) if usize::from(*h) < DEPTH => 1u8,
        ReadNext::Sibling(_) => return Err(CodecError::Bounds),
        ReadNext::Receipt => 2u8,
    };
    out.write_all(
        &u32::try_from(bytes.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    )
    .map_err(|_| CodecError::Inconsistent)?;
    out.write_all(bytes).map_err(|_| CodecError::Inconsistent)?;
    out.write_all(&[tag])
        .map_err(|_| CodecError::Inconsistent)?;
    if let ReadNext::Sibling(h) = next {
        out.write_all(&h.to_be_bytes())
            .map_err(|_| CodecError::Inconsistent)?
    }
    Ok(bytes.len() as u64 + if tag == 1 { 7 } else { 5 })
}
struct WitnessSealReader<'a, R: ?Sized> {
    inner: &'a mut R,
    remaining: u64,
    digest: Sha256,
}
impl<R: std::io::Read + ?Sized> WitnessSealReader<'_, R> {
    fn take(&mut self, bytes: &mut [u8]) -> Result<(), CodecError> {
        let len = bytes.len() as u64;
        self.remaining = self
            .remaining
            .checked_sub(len)
            .ok_or(CodecError::Truncated)?;
        self.inner
            .read_exact(bytes)
            .map_err(|_| CodecError::Truncated)?;
        self.digest.update(bytes);
        Ok(())
    }
    fn byte(&mut self) -> Result<u8, CodecError> {
        let mut b = [0; 1];
        self.take(&mut b)?;
        Ok(b[0])
    }
    fn short(&mut self) -> Result<u16, CodecError> {
        let mut b = [0; 2];
        self.take(&mut b)?;
        Ok(u16::from_be_bytes(b))
    }
    fn int(&mut self) -> Result<u32, CodecError> {
        let mut b = [0; 4];
        self.take(&mut b)?;
        Ok(u32::from_be_bytes(b))
    }
    fn finish(self, expected: Hash) -> Result<(), CodecError> {
        if self.remaining != 0 || <[u8; 32]>::from(self.digest.finalize()) != expected {
            return Err(CodecError::Checksum);
        }
        let mut trailing = [0u8; 1];
        if self
            .inner
            .read(&mut trailing)
            .map_err(|_| CodecError::Truncated)?
            != 0
        {
            return Err(CodecError::NonCanonical);
        }
        Ok(())
    }
}
impl OriginalReadWitness {
    fn check_bounds(limits: PathReadLimits) -> Result<(), CodecError> {
        if limits.max_page_reads == 0
            || limits.max_page_reads > DEPTH + 1
            || limits.max_total_bytes == 0
            || limits.max_total_bytes > (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    fn bytes_bound(&self, limits: PathReadLimits) -> Result<u64, CodecError> {
        Self::check_bounds(limits)?;
        if self.ancestors.len() > limits.max_page_reads || self.ancestors.len() > DEPTH + 1 {
            return Err(CodecError::Bounds);
        }
        let mut total = 0u64;
        for (i, a) in self.ancestors.iter().enumerate() {
            if a.bytes.is_empty()
                || a.bytes.len() > MAX_PAGE_BYTES
                || matches!(a.next, ReadNext::Receipt) && i + 1 != self.ancestors.len()
            {
                return Err(CodecError::Bounds);
            }
            total = total
                .checked_add(a.bytes.len() as u64)
                .ok_or(CodecError::Bounds)?;
            if total > limits.max_total_bytes {
                return Err(CodecError::Bounds);
            }
        }
        Ok(total)
    }
    pub fn encode(&self, limits: PathReadLimits) -> Result<Vec<u8>, CodecError> {
        let bytes = self.bytes_bound(limits)?;
        let mut out = Vec::with_capacity(
            usize::try_from(bytes)
                .map_err(|_| CodecError::Bounds)?
                .checked_add(34 + 7 * self.ancestors.len())
                .ok_or(CodecError::Bounds)?,
        );
        write_witness_header(self.root_commitment, self.ancestors.len(), &mut out)?;
        for a in &self.ancestors {
            write_witness_ancestor(&a.bytes, &a.next, &mut out)?;
        }
        Ok(out)
    }
    pub fn decode(raw: &[u8], limits: PathReadLimits) -> Result<Self, CodecError> {
        Self::check_bounds(limits)?;
        if raw.len() as u64
            > limits
                .max_total_bytes
                .checked_add(34 + 7 * limits.max_page_reads as u64)
                .ok_or(CodecError::Bounds)?
        {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let root_commitment = hash(&mut r)?;
        let n = usize::from(r.u16()?);
        if n > limits.max_page_reads {
            return Err(CodecError::Bounds);
        }
        let mut total = 0u64;
        let mut ancestors = Vec::with_capacity(n);
        for i in 0..n {
            let len = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
            total = total.checked_add(len as u64).ok_or(CodecError::Bounds)?;
            if len == 0 || len > MAX_PAGE_BYTES || total > limits.max_total_bytes {
                return Err(CodecError::Bounds);
            }
            let bytes = r.take(len)?.to_vec();
            let next = match r.u8()? {
                1 => {
                    let h = r.u16()?;
                    if usize::from(h) >= DEPTH {
                        return Err(CodecError::Bounds);
                    }
                    ReadNext::Sibling(h)
                }
                2 if i + 1 == n => ReadNext::Receipt,
                _ => return Err(CodecError::NonCanonical),
            };
            ancestors.push(ReadAncestor { bytes, next });
        }
        r.finish()?;
        Ok(Self {
            root_commitment,
            ancestors,
        })
    }
    /// Strict no-I/O proof against the exact current root/namespace selected by
    /// the already-authorized host. Receipt reads are limited to the original
    /// exact leaf range; page reads use the entire original authenticated page.
    fn follow(
        domain: &ArchiveDomain<'_>,
        current: &NodeRef,
        prefix: Hash,
        bytes: &[u8],
        next: ReadNext,
        admitted: u64,
    ) -> Result<ResolvedArchiveRead, CodecError> {
        let verified =
            physical::verify_subtree_bytes(domain, current, Some(prefix), bytes, admitted)?;
        match next {
            ReadNext::Sibling(h) => {
                let h = usize::from(h);
                if h >= usize::from(current.height) {
                    return Err(CodecError::Inconsistent);
                }
                Ok(ResolvedArchiveRead::Page(
                    verified.sibling(h).ok_or(CodecError::Inconsistent)?.clone(),
                    verified.sibling_prefix(h)?,
                ))
            }
            ReadNext::Receipt => Ok(ResolvedArchiveRead::Receipt(ArchiveLeaf::decode(
                verified.body().ok_or(CodecError::Inconsistent)?,
                domain.limits,
            )?)),
        }
    }
    fn require_resolved_target(
        resolved: ResolvedArchiveRead,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
    ) -> Result<(), CodecError> {
        target.validate(limits.max_object_bytes)?;
        let (original, offset, length) = match resolved {
            ResolvedArchiveRead::Page(n, _) => (n.object.clone(), 0, n.object.size_bytes as u64),
            ResolvedArchiveRead::Receipt(leaf) => (leaf.object, leaf.offset, leaf.length),
        };
        if &original != target
            || matches!(usage,OriginalReadUse::Range{offset:o,length:l} if (o,l)!=(offset,length))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn maximum_stream_bytes(budget: PathReadLimits) -> Result<u64, CodecError> {
        Self::check_bounds(budget)?;
        budget
            .max_total_bytes
            .checked_add(34 + 7 * budget.max_page_reads as u64)
            .ok_or(CodecError::Bounds)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn require_target_stream<R: std::io::Read + ?Sized>(
        source: &mut R,
        exact_len: u64,
        expected_sha256: Hash,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        let (resolved, _) = Self::resolve_target_stream(
            source,
            exact_len,
            expected_sha256,
            root,
            transfer,
            limits,
            budget,
        )?;
        Self::require_resolved_target(resolved, target, usage, limits)
    }
    fn resolve_target_stream<R: std::io::Read + ?Sized>(
        source: &mut R,
        exact_len: u64,
        expected_sha256: Hash,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(ResolvedArchiveRead, Option<(NodeRef, Hash)>), CodecError> {
        if exact_len < 34
            || exact_len > Self::maximum_stream_bytes(budget)?
            || expected_sha256 == [0; 32]
        {
            return Err(CodecError::Bounds);
        }
        let mut read = WitnessSealReader {
            inner: source,
            remaining: exact_len,
            digest: Sha256::new(),
        };
        let mut commitment = [0; 32];
        read.take(&mut commitment)?;
        if root.require_original_transfer(transfer, limits)? != commitment {
            return Err(CodecError::Inconsistent);
        }
        let count = usize::from(read.short()?);
        if count > budget.max_page_reads {
            return Err(CodecError::Bounds);
        }
        let domain = ArchiveDomain {
            scope: &root.scope_id,
            limits,
            transfer: Some(transfer),
        };
        let mut resolved =
            ResolvedArchiveRead::Page(node(root).ok_or(CodecError::Inconsistent)?, [0; 32]);
        let mut total = 0u64;
        let mut receipt_parent = None;
        for i in 0..count {
            let len = usize::try_from(read.int()?).map_err(|_| CodecError::Bounds)?;
            total = total.checked_add(len as u64).ok_or(CodecError::Bounds)?;
            let ResolvedArchiveRead::Page(n, prefix) = resolved else {
                return Err(CodecError::NonCanonical);
            };
            if len == 0
                || len > MAX_PAGE_BYTES
                || total > budget.max_total_bytes
                || len as u64 != n.object.size_bytes as u64
            {
                return Err(CodecError::Bounds);
            }
            let mut page = vec![0; len];
            read.take(&mut page)?;
            let next = match read.byte()? {
                1 => {
                    let h = read.short()?;
                    if usize::from(h) >= DEPTH {
                        return Err(CodecError::Bounds);
                    }
                    ReadNext::Sibling(h)
                }
                2 if i + 1 == count => ReadNext::Receipt,
                _ => return Err(CodecError::NonCanonical),
            };
            if matches!(next, ReadNext::Receipt) {
                receipt_parent = Some((n.clone(), prefix));
            }
            resolved = Self::follow(&domain, &n, prefix, &page, next, budget.max_total_bytes)?;
        }
        read.finish(expected_sha256)?;
        Ok((resolved, receipt_parent))
    }
    pub fn require_source(
        source: &dyn WitnessProofSource,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        let len = source.len();
        let hash = source.sha256();
        if len < 34 || len > Self::maximum_stream_bytes(budget)? {
            return Err(CodecError::Bounds);
        }
        Self::require_target_stream(
            source.open_reader()?.as_mut(),
            len,
            hash,
            root,
            transfer,
            target,
            usage,
            limits,
            budget,
        )
    }
    /// Current original terminal receipt index preparation/retirement only.
    /// The same sealed parser resolves exact reachable pages; require each
    /// final page's authenticated prefix to match the selected operation key.
    /// Receipt bytes and FixedRetention are not part of this purpose.
    pub fn require_index_operation_source(
        source: &dyn WitnessProofSource,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        operation: &[u8],
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        let key = operation_key(&root.scope_id, operation)?.path();
        let (resolved, _) = Self::resolve_target_stream(
            source.open_reader()?.as_mut(),
            source.len(),
            source.sha256(),
            root,
            transfer,
            limits,
            budget,
        )?;
        let ResolvedArchiveRead::Page(n, prefix) = &resolved else {
            return Err(CodecError::Inconsistent);
        };
        let bits = DEPTH
            .checked_sub(usize::from(n.height))
            .ok_or(CodecError::Bounds)?;
        if (0..bits).any(|i| prefix[i / 8] & (0x80 >> (i % 8)) != key[i / 8] & (0x80 >> (i % 8)))
            || !matches!(usage,OriginalReadUse::Range{offset:0,length} if length==n.object.size_bytes as u64)
        {
            return Err(CodecError::Inconsistent);
        }
        Self::require_resolved_target(resolved, target, usage, limits)
    }
    /// Current authenticated original operation admission only. A reachable
    /// index page must lie on that precise operation path. A receipt read
    /// additionally matches the leaf scope/kind/stable intent and exact
    /// immutable original byte range; no unrelated body or retention stat.
    pub fn require_receipt_admission_source(
        source: &dyn WitnessProofSource,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        operation: &[u8],
        kind: ReceiptKind,
        intent_sha256: Hash,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        Self::require_receipt_admission_source_bound(
            source,
            root,
            transfer,
            operation,
            kind,
            Some(intent_sha256),
            target,
            usage,
            limits,
            budget,
        )
    }
    /// Historical read proof for one exact operation/kind leaf. The leaf's own
    /// canonical intent digest remains covered by the authenticated leaf and
    /// receipt bytes; no unrelated body or retention stat is permitted.
    pub fn require_historical_receipt_source(
        source: &dyn WitnessProofSource,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        operation: &[u8],
        kind: ReceiptKind,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        Self::require_receipt_admission_source_bound(
            source, root, transfer, operation, kind, None, target, usage, limits, budget,
        )
    }
    fn require_receipt_admission_source_bound(
        source: &dyn WitnessProofSource,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        operation: &[u8],
        kind: ReceiptKind,
        intent_sha256: Option<Hash>,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        kind.require_scope(&root.scope_id)?;
        if intent_sha256.is_some_and(|digest| digest == [0; 32]) {
            return Err(CodecError::Inconsistent);
        }
        let key = operation_key(&root.scope_id, operation)?.path();
        let (resolved, _) = Self::resolve_target_stream(
            source.open_reader()?.as_mut(),
            source.len(),
            source.sha256(),
            root,
            transfer,
            limits,
            budget,
        )?;
        match &resolved {
            ResolvedArchiveRead::Page(n, prefix) => {
                let bits = DEPTH
                    .checked_sub(usize::from(n.height))
                    .ok_or(CodecError::Bounds)?;
                if (0..bits)
                    .any(|i| prefix[i / 8] & (0x80 >> (i % 8)) != key[i / 8] & (0x80 >> (i % 8)))
                    || !matches!(usage,OriginalReadUse::Range{offset:0,length} if length==n.object.size_bytes as u64)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            ResolvedArchiveRead::Receipt(leaf) => {
                if leaf.scope_id != root.scope_id
                    || leaf.operation_id != operation
                    || leaf.kind != kind
                    || intent_sha256.is_some_and(|digest| leaf.intent_sha256 != digest)
                    || !matches!(usage,OriginalReadUse::Range{offset,length} if offset==leaf.offset&&length==leaf.length)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Self::require_resolved_target(resolved, target, usage, limits)
    }
    /// Exact current coverage frontier only. Ancestor pages may be read to
    /// reconstruct the one selected path; retention and receipt targets must
    /// be the actual pending page/pivot, not another reachable subtree.
    fn require_pending_source(
        source: &dyn WitnessProofSource,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        pending: &NodeRef,
        pending_prefix: Hash,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        let (resolved, parent) = Self::resolve_target_stream(
            source.open_reader()?.as_mut(),
            source.len(),
            source.sha256(),
            root,
            transfer,
            limits,
            budget,
        )?;
        match &resolved {
            ResolvedArchiveRead::Page(n, prefix) => {
                let h = usize::from(n.height);
                let wanted = usize::from(pending.height);
                if h < wanted
                    || (0..DEPTH - h).any(|i| {
                        prefix[i / 8] & (0x80 >> (i % 8))
                            != pending_prefix[i / 8] & (0x80 >> (i % 8))
                    })
                    || h == wanted && (n != pending || *prefix != pending_prefix)
                    || matches!(usage, OriginalReadUse::FixedRetention)
                        && (n != pending || *prefix != pending_prefix)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            ResolvedArchiveRead::Receipt(_) => {
                if parent.as_ref() != Some(&(pending.clone(), pending_prefix)) {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Self::require_resolved_target(resolved, target, usage, limits)
    }
    fn resolve_target(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<ResolvedArchiveRead, CodecError> {
        self.bytes_bound(budget)?;
        if root.require_original_transfer(transfer, limits)? != self.root_commitment {
            return Err(CodecError::Inconsistent);
        }
        let domain = ArchiveDomain {
            scope: &root.scope_id,
            limits,
            transfer: Some(transfer),
        };
        let mut current = node(root).ok_or(CodecError::Inconsistent)?;
        let mut prefix = [0; 32];
        for a in &self.ancestors {
            match Self::follow(
                &domain,
                &current,
                prefix,
                &a.bytes,
                a.next.clone(),
                budget.max_total_bytes,
            )? {
                ResolvedArchiveRead::Page(n, p) => {
                    current = n;
                    prefix = p
                }
                resolved @ ResolvedArchiveRead::Receipt(_) => return Ok(resolved),
            }
        }
        domain.require_object(&current.object)?;
        Ok(ResolvedArchiveRead::Page(current, prefix))
    }
    pub fn require_target(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        Self::require_resolved_target(
            self.resolve_target(root, transfer, limits, budget)?,
            target,
            usage,
            limits,
        )
    }
    /// Derive only candidate proof edges from a just-read exact page. The client
    /// may keep bounded parent links/raw bytes as untrusted proof material; the
    /// real provider independently verifies the complete witness on every read.
    /// No clone of ancestor path per sibling and no local authorization cache.
    pub fn discover_edges(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        page: &ImmutableObjectRef,
        bytes: &[u8],
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<Vec<OriginalReadEdge>, CodecError> {
        let ResolvedArchiveRead::Page(node, prefix) =
            self.resolve_target(root, transfer, limits, budget)?
        else {
            return Err(CodecError::Inconsistent);
        };
        if node.object != *page {
            return Err(CodecError::Inconsistent);
        }
        if self
            .bytes_bound(budget)?
            .checked_add(bytes.len() as u64)
            .is_none_or(|n| n > budget.max_total_bytes)
        {
            return Err(CodecError::Bounds);
        }
        let domain = ArchiveDomain {
            scope: &root.scope_id,
            limits,
            transfer: Some(transfer),
        };
        let verified = physical::verify_subtree_bytes(
            &domain,
            &node,
            Some(prefix),
            bytes,
            budget.max_total_bytes,
        )?;
        let leaf = ArchiveLeaf::decode(verified.body().ok_or(CodecError::Inconsistent)?, limits)?;
        let mut edges = Vec::new();
        for h in 0..usize::from(node.height) {
            if let Some(n) = verified.sibling(h) {
                edges.push(OriginalReadEdge {
                    object: n.object.clone(),
                    next: ReadNext::Sibling(h as u16),
                    offset: 0,
                    length: n.object.size_bytes as u64,
                });
            }
        }
        edges.push(OriginalReadEdge {
            object: leaf.object,
            next: ReadNext::Receipt,
            offset: leaf.offset,
            length: leaf.length,
        });
        Ok(edges)
    }
}

/// Concrete service must authenticate the current original business actor
/// and reselect the exact archive root/namespace before each provider read.
/// The portable witness is only reachability evidence; never authority.
pub trait WitnessedArchiveReader {
    fn new_witness(
        &mut self,
        root_commitment: Hash,
        budget: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError>;
    fn read_exact(
        &mut self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError>;
}

pub mod traversal;

// Test-only exact in-memory fixture builder. Production must provide the
// sealed bounded spool through the actual authenticated provider session.
#[cfg(test)]
pub(crate) struct FixtureWitnessBuilder {
    witness: OriginalReadWitness,
    budget: PathReadLimits,
}
#[cfg(test)]
impl FixtureWitnessBuilder {
    pub(crate) fn new(
        root_commitment: Hash,
        budget: PathReadLimits,
    ) -> Box<dyn WitnessProofBuilder> {
        Box::new(Self {
            witness: OriginalReadWitness {
                root_commitment,
                ancestors: Vec::new(),
            },
            budget,
        })
    }
}
#[cfg(test)]
impl WitnessProofBuilder for FixtureWitnessBuilder {
    fn append(&mut self, bytes: &[u8], next: ReadNext) -> Result<(), CodecError> {
        self.witness.ancestors.push(ReadAncestor {
            bytes: bytes.to_vec(),
            next,
        });
        self.witness.bytes_bound(self.budget)?;
        Ok(())
    }
    fn source(&self) -> Result<Box<dyn WitnessProofSource>, CodecError> {
        Ok(Box::new(FixtureWitnessSource(
            self.witness.encode(self.budget)?,
        )))
    }
}
#[cfg(test)]
struct FixtureWitnessSource(Vec<u8>);
#[cfg(test)]
impl WitnessProofSource for FixtureWitnessSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
    fn sha256(&self) -> Hash {
        sha(&self.0)
    }
    fn open_reader(&self) -> Result<Box<dyn std::io::Read + Send>, CodecError> {
        Ok(Box::new(std::io::Cursor::new(self.0.clone())))
    }
}

fn change(
    root: &ArchiveRoot,
    path: &OriginalPath,
    leaf: &ArchiveLeaf,
    limits: ArchiveLimits,
) -> Result<physical::PageChange, CodecError> {
    if root.commitment(limits)? != path.root_commitment
        || root.scope_id != path.scope
        || path.scope != leaf.scope_id
        || path.operation != leaf.operation_id
        || path.leaf.is_some()
    {
        return Err(CodecError::Inconsistent);
    }
    let domain = ArchiveDomain {
        scope: &path.scope,
        limits,
        transfer: None,
    };
    let body = leaf.encode(limits)?;
    physical::prepare_change(&domain, node(root).as_ref(), &path.path, None, Some(&body))
}

pub fn prepare_page(
    root: &ArchiveRoot,
    path: &OriginalPath,
    leaf: &ArchiveLeaf,
    limits: ArchiveLimits,
) -> Result<Vec<u8>, CodecError> {
    Ok(change(root, path, leaf, limits)?
        .bytes()
        .ok_or(CodecError::Inconsistent)?
        .to_vec())
}
pub fn verify_page_insert(
    root: &ArchiveRoot,
    path: &OriginalPath,
    leaf: &ArchiveLeaf,
    live_receipt: &[u8],
    new_index_object: ImmutableObjectRef,
    verified_page_bytes: &[u8],
    coverage: ArchiveInsertCoverage,
    limits: ArchiveLimits,
) -> Result<ArchiveRootCandidate, CodecError> {
    let change = change(root, path, leaf, limits)?;
    let domain = ArchiveDomain {
        scope: &path.scope,
        limits,
        transfer: None,
    };
    let checked = change
        .verify_readback(
            &domain,
            Some(new_index_object.clone()),
            Some(verified_page_bytes),
        )?
        .ok_or(CodecError::Inconsistent)?;
    let candidate = candidate_insert(
        root,
        &path.proof()?,
        leaf,
        live_receipt,
        new_index_object,
        coverage,
        limits,
    )?;
    if checked.tree_sha256 != candidate.next.tree_sha256 {
        return Err(CodecError::Inconsistent);
    }
    Ok(candidate)
}

#[cfg(test)]
mod tests;

pub mod coverage;
