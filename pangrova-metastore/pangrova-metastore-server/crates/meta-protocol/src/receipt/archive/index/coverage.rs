//! Bounded external reachable archive compliance-retention traversal. One
//! exact selected root; cursor stacks disjoint binary subtrees, never scans
//! historical insert log or stores individual leaves in Meta. Actual original
//! provider retention/immutable bytes must be verified for every reachable
//! page and receipt object. Interrupted scans yield only progress, not coverage.
use super::super::safety::FixedRetentionEvidence;
use super::*;
use crate::index::sibling_prefix;

pub trait OriginalCoverageReader: WitnessedArchiveReader {
    /// The original authorized provider actor must use exact immutable revision
    /// fixed COMPLIANCE API, with actual I/O budget and current role check.
    fn fixed_retention_witnessed(
        &mut self,
        object: &ImmutableObjectRef,
        required: InstantValue,
        witness: &dyn WitnessProofSource,
    ) -> Result<FixedRetentionEvidence, CodecError>;
    fn read_known_custody(
        &mut self,
        scope: &super::super::roster::CapturedArchiveScope,
        sequence: u64,
        kind: super::super::transfer::SlotKind,
        object: &ImmutableObjectRef,
    ) -> Result<Vec<u8>, CodecError>;
    fn fixed_retention_known_custody(
        &mut self,
        scope: &super::super::roster::CapturedArchiveScope,
        sequence: u64,
        kind: super::super::transfer::SlotKind,
        object: &ImmutableObjectRef,
        required: InstantValue,
    ) -> Result<FixedRetentionEvidence, CodecError>;
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct Pending {
    node: NodeRef,
    prefix: Hash,
}
#[derive(Clone, Debug)]
pub struct CoverageCursor {
    root_commitment: Hash,
    transfer_commitment: Hash,
    scope: Vec<u8>,
    expected_count: u64,
    required: InstantValue,
    pending: Vec<Pending>,
    seen: u64,
    minimum: Option<InstantValue>,
    captured_custody: bool,
}
#[derive(Clone, Copy, Debug)]
pub struct CoverageBudget {
    pub max_pages: usize,
    pub max_page_bytes: u64,
    pub max_retention_calls: usize,
    pub max_logical_receipt_bytes: u64,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct CoverageUsage {
    pub pages_read: usize,
    pub page_bytes: u64,
    pub retention_calls: usize,
    pub logical_receipt_bytes: u64,
}
#[derive(Clone, Debug)]
pub struct VerifiedCoverage {
    expected_root: Hash,
    expected_transfer: Hash,
    exact_count: u64,
    minimum: InstantValue,
    required: InstantValue,
}
impl VerifiedCoverage {
    pub fn expected_root(&self) -> Hash {
        self.expected_root
    }
    pub fn exact_count(&self) -> u64 {
        self.exact_count
    }
    pub fn minimum(&self) -> InstantValue {
        self.minimum
    }
    /// Coverage renewal does not change logical root/version/count or index
    /// object. It changes the exact current root commitment, invalidating old
    /// admission evidence. The one original actor must commit this CAS with
    /// the actual verified retention/hold/backup barrier; no separate pointer.
    pub fn candidate_root(
        &self,
        current: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<ArchiveRoot, CodecError> {
        if coverage_transfer(current, transfer, limits, false)? != self.expected_transfer
            || current.commitment(limits)? != self.expected_root
            || current.count != self.exact_count
            || current.count == 0
            || self.minimum < self.required
            || current
                .min_retained_through
                .is_none_or(|prior| self.minimum < prior)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = current.clone();
        next.min_retained_through = Some(self.minimum);
        next.commitment(limits)?;
        Ok(next)
    }
}
#[derive(Clone, Debug)]
pub enum CoverageStep {
    More {
        cursor: CoverageCursor,
        usage: CoverageUsage,
    },
    Complete {
        coverage: VerifiedCoverage,
        usage: CoverageUsage,
    },
}
// Exact stable selected transfer state (not a lease or caller authority).
// Coverage cannot be carried across a new/UNKNOWN transfer, a provider route
// change, highwater change or a changed original scope.
fn coverage_transfer(
    root: &ArchiveRoot,
    transfer: &ArchiveTransferState,
    limits: ArchiveLimits,
    captured_custody: bool,
) -> Result<Hash, CodecError> {
    let valid = if captured_custody {
        use super::super::transfer::SlotPhase;
        transfer.active.receipt().is_some_and(|a| {
            a.root_commitment == root.commitment(limits).unwrap_or([0; 32])
                && !matches!(a.receipt.phase, SlotPhase::Started(_))
                && a.index
                    .as_ref()
                    .is_none_or(|s| !matches!(s.phase, SlotPhase::Started(_)))
        })
    } else {
        transfer.active.is_idle()
    };
    if !valid
        || transfer.scope_id != root.scope_id
        || transfer.prior_committed_sequence()? < root.count
    {
        return Err(CodecError::Inconsistent);
    }
    if let Some(index) = &root.index {
        transfer.namespace.require_index_ref(
            &transfer.cluster_incarnation,
            &transfer.scope_id,
            transfer.prior_committed_sequence()?,
            &index.object,
            limits.max_object_bytes,
        )?;
    }
    Ok(sha(&transfer.encode(0, limits.max_object_bytes)?))
}
impl CoverageCursor {
    pub fn begin(
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        required: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        Self::begin_inner(root, transfer, required, limits, false)
    }
    pub fn begin_captured(
        scope: &super::super::roster::CapturedArchiveScope,
        required: InstantValue,
    ) -> Result<Self, CodecError> {
        let active = scope.mode == super::super::roster::CapturedArchiveMode::KnownReceiptCustody;
        if active {
            scope.known_custody_objects()?;
        }
        Self::begin_inner(&scope.root, &scope.transfer, required, scope.limits, active)
    }
    fn begin_inner(
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        required: InstantValue,
        limits: ArchiveLimits,
        captured_custody: bool,
    ) -> Result<Self, CodecError> {
        required.validate()?;
        let root_commitment = root.commitment(limits)?;
        let transfer_commitment = coverage_transfer(root, transfer, limits, captured_custody)?;
        let pending = match &root.index {
            None => Vec::new(),
            Some(index) => vec![Pending {
                node: NodeRef {
                    object: index.object.clone(),
                    height: DEPTH as u16,
                    tree_sha256: root.tree_sha256,
                },
                prefix: [0; 32],
            }],
        };
        if root.count == 0 {
            return Err(CodecError::Inconsistent);
        } // explicit empty root needs no external coverage renewal
        Ok(Self {
            root_commitment,
            transfer_commitment,
            scope: root.scope_id.clone(),
            expected_count: root.count,
            required,
            pending,
            seen: 0,
            minimum: None,
            captured_custody,
        })
    }
    /// Canonical bounded external checkpoint bytes. Current Meta may persist
    /// one immutable exact checkpoint object reference, not one row per leaf.
    /// Restoration requires the original actor's exact *selected* durable
    /// checkpoint reference and independently verified immutable object bytes.
    pub fn checkpoint_bytes(
        &self,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<Vec<u8>, CodecError> {
        if self.captured_custody != transfer.active.receipt().is_some()
            || (!self.captured_custody && !transfer.active.is_idle())
            || transfer.scope_id != self.scope
            || sha(&transfer.encode(0, limits.max_object_bytes)?) != self.transfer_commitment
        {
            return Err(CodecError::Inconsistent);
        }
        // The DFS stack contains one pending sibling at each distinct remaining
        // height; its canonical prefixes are pairwise disjoint and lower stack
        // entries precede smaller subtrees. A malformed cursor cannot overlap or
        // claim arbitrary exhausted coverage merely because bytes checksum.
        if self
            .pending
            .windows(2)
            .any(|w| w[0].node.height <= w[1].node.height)
            || self.pending.iter().enumerate().any(|(i, a)| {
                self.pending[i + 1..].iter().any(|b| {
                    let common = DEPTH - usize::from(a.node.height.max(b.node.height));
                    (0..common).all(|n| {
                        (a.prefix[n / 8] & (0x80 >> (n % 8)))
                            == (b.prefix[n / 8] & (0x80 >> (n % 8)))
                    })
                })
            })
            || self
                .seen
                .checked_add(self.pending.len() as u64)
                .is_none_or(|n| n > self.expected_count)
            || (self.pending.is_empty() != (self.seen == self.expected_count))
        {
            return Err(CodecError::Inconsistent);
        }
        if self.pending.len() > DEPTH + 1
            || self.seen > self.expected_count
            || self.expected_count == 0
            || self.required.validate().is_err()
            || ((self.seen == 0) != self.minimum.is_none())
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-ARCHIVE-COVERAGE-CHECKPOINT-V2\0".to_vec();
        p.extend(self.root_commitment);
        p.extend(self.transfer_commitment);
        p.push(u8::from(self.captured_custody));
        framed(&mut p, &self.scope)?;
        p.extend(self.expected_count.to_be_bytes());
        self.required.append(&mut p);
        p.extend(self.seen.to_be_bytes());
        match self.minimum {
            None => p.push(0),
            Some(t) => {
                t.validate()?;
                if t < self.required {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                t.append(&mut p);
            }
        }
        p.extend(
            u16::try_from(self.pending.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        for pending in &self.pending {
            pending.node.append(
                &mut p,
                &ArchiveDomain {
                    scope: &self.scope,
                    limits,
                    transfer: Some(transfer),
                },
                usize::from(pending.node.height),
            )?;
            p.extend(pending.prefix);
        }
        if p.len() > MAX_COVERAGE_CHECKPOINT_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    /// Physical exact checkpoint verification only. No receipt of arbitrary
    /// bytes may certify work: caller must hold the original selected checkpoint
    /// ref and root from its authenticated durable retention actor.
    pub fn restore_selected_checkpoint(
        current: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        object: &ImmutableObjectRef,
        bytes: &[u8],
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        object.validate(limits.max_object_bytes)?;
        if object.size_bytes as u64 != bytes.len() as u64 || sha(bytes) != object.content_sha256 {
            return Err(CodecError::Checksum);
        }
        Self::restore_committed_checkpoint(current, transfer, bytes, limits)
    }
    pub(crate) fn restore_committed_checkpoint(
        current: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        bytes: &[u8],
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        const MAGIC: &[u8] = b"PANGROVA-ARCHIVE-COVERAGE-CHECKPOINT-V2\0";
        if bytes.len() > MAX_COVERAGE_CHECKPOINT_BYTES || !bytes.starts_with(MAGIC) {
            return Err(CodecError::Checksum);
        }
        let mut r = Cursor::new(&bytes[MAGIC.len()..]);
        let root_commitment = hash(&mut r)?;
        let transfer_commitment = hash(&mut r)?;
        let captured_custody = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(CodecError::NonCanonical),
        };
        let scope = read_frame(&mut r, MAX_OP_ID)?;
        let expected_count = r.u64()?;
        let required = InstantValue::read(&mut r)?;
        let seen = r.u64()?;
        let minimum = match r.u8()? {
            0 => None,
            1 => Some(InstantValue::read(&mut r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let count = usize::from(r.u16()?);
        if count > DEPTH + 1 {
            return Err(CodecError::Bounds);
        }
        let mut pending = Vec::with_capacity(count);
        for _ in 0..count {
            let node = NodeRef::read_any_height(
                &mut r,
                &ArchiveDomain {
                    scope: &scope,
                    limits,
                    transfer: Some(transfer),
                },
            )?;
            let height = node.height;
            let prefix = hash(&mut r)?;
            for bit in DEPTH - usize::from(height)..DEPTH {
                if prefix[bit / 8] & (0x80 >> (bit % 8)) != 0 {
                    return Err(CodecError::NonCanonical);
                }
            }
            pending.push(Pending { node, prefix });
        }
        r.finish()?;
        let cursor = Self {
            root_commitment,
            transfer_commitment,
            scope,
            expected_count,
            required,
            pending,
            seen,
            minimum,
            captured_custody,
        };
        if cursor.seen == 0 {
            let index = current.index.as_ref().ok_or(CodecError::Inconsistent)?;
            if cursor.pending.len() != 1
                || cursor.pending[0].node.object != index.object
                || cursor.pending[0].node.height != DEPTH as u16
                || cursor.pending[0].node.tree_sha256 != current.tree_sha256
                || cursor.pending[0].prefix != [0; 32]
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if cursor.transfer_commitment
            != coverage_transfer(current, transfer, limits, captured_custody)?
            || cursor.root_commitment != current.commitment(limits)?
            || cursor.scope != current.scope_id
            || cursor.expected_count != current.count
            || cursor.checkpoint_bytes(transfer, limits)? != bytes
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(cursor)
    }
    fn advance_frontier(
        &mut self,
        page: &physical::VerifiedSubtree,
        h: usize,
        key: crate::index::IndexKey,
    ) -> Result<(), CodecError> {
        self.pending.pop().ok_or(CodecError::Inconsistent)?;
        self.seen = self.seen.checked_add(1).ok_or(CodecError::Bounds)?;
        if self.seen > self.expected_count {
            return Err(CodecError::Inconsistent);
        }
        for i in (0..h).rev() {
            if let Some(node) = page.sibling(i) {
                self.pending.push(Pending {
                    node: node.clone(),
                    prefix: sibling_prefix(key, i).map_err(|_| CodecError::Inconsistent)?,
                });
            }
        }
        if self.pending.len() > DEPTH + 1 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    /// A consensus-selected previous cursor, exact immutable page and receipt
    /// bytes, and positive original provider retention facts. No provider I/O
    /// occurs here and no caller-provided next cursor is accepted.
    pub(crate) fn advance_committed_page(
        &self,
        current: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        page_bytes: &[u8],
        receipt_bytes: &[u8],
        page_retention: &FixedRetentionEvidence,
        receipt_retention: &FixedRetentionEvidence,
        started: InstantValue,
        now: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        if self.transfer_commitment
            != coverage_transfer(current, transfer, limits, self.captured_custody)?
            || self.root_commitment != current.commitment(limits)?
            || self.scope != current.scope_id
            || self.expected_count != current.count
            || self.required <= now
            || now < started
            || now.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        let pending = self.pending.last().ok_or(CodecError::Inconsistent)?;
        let page = physical::verify_subtree_bytes(
            &ArchiveDomain {
                scope: &self.scope,
                limits,
                transfer: Some(transfer),
            },
            &pending.node,
            Some(pending.prefix),
            page_bytes,
            MAX_PAGE_BYTES as u64,
        )?;
        let leaf = ArchiveLeaf::decode(page.body().ok_or(CodecError::Inconsistent)?, limits)?;
        if leaf.offset != 0
            || leaf.length != leaf.object.size_bytes as u64
            || sha(receipt_bytes) != leaf.object.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        leaf.verify_receipt_bytes(receipt_bytes, limits)?;
        for (o, e) in [
            (&pending.node.object, page_retention),
            (&leaf.object, receipt_retention),
        ] {
            if e.observed_at < started {
                return Err(CodecError::Inconsistent);
            }
            e.require(o, self.required, now, limits.max_object_bytes)?;
        }
        let min = page_retention
            .retained_through
            .min(receipt_retention.retained_through);
        let mut next = self.clone();
        next.minimum = Some(next.minimum.map_or(min, |old| old.min(min)));
        next.advance_frontier(&page, usize::from(pending.node.height), page.key())?;
        next.checkpoint_bytes(transfer, limits)?;
        Ok(next)
    }
    pub(crate) fn complete_minimum(&self) -> Result<InstantValue, CodecError> {
        if !self.pending.is_empty() || self.seen != self.expected_count {
            return Err(CodecError::Inconsistent);
        }
        self.minimum
            .filter(|v| *v >= self.required)
            .ok_or(CodecError::Inconsistent)
    }
    #[cfg(test)]
    pub(crate) fn next_object(&self) -> Option<ImmutableObjectRef> {
        self.pending.last().map(|p| p.node.object.clone())
    }
    #[cfg(test)]
    pub(crate) fn next_node(&self) -> Option<NodeRef> {
        self.pending.last().map(|p| p.node.clone())
    }
    #[cfg(test)]
    pub(crate) fn next_prefix(&self) -> Option<Hash> {
        self.pending.last().map(|p| p.prefix)
    }
    pub(crate) fn exact_count(&self) -> u64 {
        self.expected_count
    }
    pub(crate) fn seen(&self) -> u64 {
        self.seen
    }
    fn charge(bytes: u64, max: u64, used: &mut u64) -> Result<(), CodecError> {
        *used = used.checked_add(bytes).ok_or(CodecError::Bounds)?;
        if *used > max {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    fn observe(
        &mut self,
        object: &ImmutableObjectRef,
        reader: &mut impl OriginalCoverageReader,
        witness: &dyn WitnessProofSource,
        clock: &mut InstantValue,
        initial: InstantValue,
        limits: ArchiveLimits,
        sample: &mut impl FnMut() -> Result<InstantValue, CodecError>,
    ) -> Result<(), CodecError> {
        let evidence = reader.fixed_retention_witnessed(object, self.required, witness)?;
        let now = sample()?;
        now.validate()?;
        if now.nano % 1000 != 0
            || now < *clock
            || now >= self.required
            || evidence.observed_at < initial
        {
            return Err(CodecError::Inconsistent);
        }
        evidence.require(object, self.required, now, limits.max_object_bytes)?;
        *clock = now;
        self.minimum = Some(self.minimum.map_or(evidence.retained_through, |m| {
            m.min(evidence.retained_through)
        }));
        Ok(())
    }
    /// A checkpoint stores only the bounded exact pending subtree frontier.
    /// Reconstruct its original physical witness from the selected root after
    /// resume. All original ancestor reads count against global I/O budget;
    /// immutable proof bytes may be shared within this one step only.
    fn read_witnessed_page(
        current: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        reader: &mut impl OriginalCoverageReader,
        target: &Pending,
        limits: ArchiveLimits,
        budget: CoverageBudget,
        usage: &mut CoverageUsage,
    ) -> Result<
        (
            physical::VerifiedSubtree,
            Box<dyn WitnessProofBuilder>,
            Vec<u8>,
        ),
        CodecError,
    > {
        let witness_budget = PathReadLimits {
            max_page_reads: DEPTH + 1,
            max_total_bytes: (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
        };
        let mut witness = reader.new_witness(current.commitment(limits)?, witness_budget)?;
        let mut n = node(current).ok_or(CodecError::Inconsistent)?;
        let mut prefix = [0; 32];
        let domain = ArchiveDomain {
            scope: &current.scope_id,
            limits,
            transfer: Some(transfer),
        };
        loop {
            let size = u64::try_from(n.object.size_bytes).map_err(|_| CodecError::Bounds)?;
            let read_use = OriginalReadUse::Range {
                offset: 0,
                length: size,
            };
            if usage.pages_read >= budget.max_pages
                || usage
                    .page_bytes
                    .checked_add(size)
                    .is_none_or(|v| v > budget.max_page_bytes)
            {
                return Err(CodecError::Bounds);
            }
            Self::charge(size, budget.max_page_bytes, &mut usage.page_bytes)?;
            usage.pages_read += 1;
            let proof = witness.source()?;
            OriginalReadWitness::require_source(
                proof.as_ref(),
                current,
                transfer,
                &n.object,
                read_use,
                limits,
                witness_budget,
            )?;
            let bytes = reader.read_exact(&n.object, read_use, proof.as_ref())?;
            if bytes.len() as u64 != size {
                return Err(CodecError::Checksum);
            }
            let page = physical::verify_subtree_bytes(&domain, &n, Some(prefix), &bytes, size)?;
            if n == target.node && prefix == target.prefix {
                return Ok((page, witness, bytes));
            }
            let contains = |candidate: Hash, h: usize| {
                h >= usize::from(target.node.height)
                    && (0..DEPTH - h).all(|i| {
                        candidate[i / 8] & (0x80 >> (i % 8))
                            == target.prefix[i / 8] & (0x80 >> (i % 8))
                    })
            };
            let mut chosen = None;
            for h in 0..usize::from(n.height) {
                if let Some(child) = page.sibling(h) {
                    let child_prefix = page.sibling_prefix(h)?;
                    if contains(child_prefix, h) {
                        if chosen.replace((h, child.clone(), child_prefix)).is_some() {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                }
            }
            let (h, child, child_prefix) = chosen.ok_or(CodecError::Inconsistent)?;
            witness.append(&bytes, ReadNext::Sibling(h as u16))?;
            n = child;
            prefix = child_prefix;
        }
    }
    /// Every continuation binds the same current committed root/horizon. The
    /// original actor must retain the exact previous checkpoint; arbitrary
    /// client material cannot construct or skip cursor work. Returns complete
    /// only after all binary subtrees are exhausted and exact leaf count matches.
    pub fn step(
        &self,
        current: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        reader: &mut impl OriginalCoverageReader,
        clock: InstantValue,
        limits: ArchiveLimits,
        budget: CoverageBudget,
        sample: &mut impl FnMut() -> Result<InstantValue, CodecError>,
    ) -> Result<CoverageStep, CodecError> {
        if self.transfer_commitment
            != coverage_transfer(current, transfer, limits, self.captured_custody)?
            || self.root_commitment != current.commitment(limits)?
            || self.scope != current.scope_id
            || self.expected_count != current.count
            || self.required <= clock
            || budget.max_pages == 0
            || budget.max_page_bytes == 0
            || budget.max_retention_calls < 2
            || budget.max_logical_receipt_bytes == 0
        {
            return Err(CodecError::Inconsistent);
        }
        let mut work = self.clone();
        let mut usage = CoverageUsage::default();
        let mut latest = clock;
        while usage.pages_read < budget.max_pages
            && usage
                .retention_calls
                .checked_add(2)
                .is_some_and(|n| n <= budget.max_retention_calls)
        {
            let Some(pending) = work.pending.last().cloned() else {
                break;
            };
            let h = usize::from(pending.node.height);
            if h > DEPTH
                || pending.node.object.size_bytes <= 0
                || pending.node.object.size_bytes > MAX_PAGE_BYTES as i64
            {
                return Err(CodecError::Bounds);
            }
            let (page, mut witness, page_bytes) = match Self::read_witnessed_page(
                current, transfer, reader, &pending, limits, budget, &mut usage,
            ) {
                Ok(v) => v,
                Err(CodecError::Bounds) if work.seen > self.seen => break,
                Err(e) => return Err(e),
            };
            let key = page.key();
            let leaf = ArchiveLeaf::decode(page.body().ok_or(CodecError::Inconsistent)?, limits)?;
            transfer.namespace.require_receipt_ref(
                &transfer.cluster_incarnation,
                &transfer.scope_id,
                transfer.prior_committed_sequence()?,
                &leaf.object,
                limits.max_object_bytes,
            )?;
            // Reading retention assertions does not read whole receipt bytes; charge
            // exact admitted original logical receipt length for each reachable leaf
            // conservatively and include it in the caller's explicit bounded budget.
            let receipt_size =
                u64::try_from(leaf.object.size_bytes).map_err(|_| CodecError::Bounds)?;
            if usage
                .logical_receipt_bytes
                .checked_add(receipt_size)
                .is_none_or(|n| n > budget.max_logical_receipt_bytes)
            {
                if usage.retention_calls == 0 {
                    return Err(CodecError::Bounds);
                }
                break;
            }
            Self::charge(
                receipt_size,
                budget.max_logical_receipt_bytes,
                &mut usage.logical_receipt_bytes,
            )?;
            let page_source = witness.source()?;
            work.observe(
                &pending.node.object,
                reader,
                page_source.as_ref(),
                &mut latest,
                clock,
                limits,
                sample,
            )?;
            usage.retention_calls += 1;
            drop(page_source);
            witness.append(&page_bytes, ReadNext::Receipt)?;
            let receipt_source = witness.source()?;
            let read_use = OriginalReadUse::Range {
                offset: leaf.offset,
                length: leaf.length,
            };
            OriginalReadWitness::require_source(
                receipt_source.as_ref(),
                current,
                transfer,
                &leaf.object,
                read_use,
                limits,
                PathReadLimits {
                    max_page_reads: DEPTH + 1,
                    max_total_bytes: (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
                },
            )?;
            let raw = reader.read_exact(&leaf.object, read_use, receipt_source.as_ref())?;
            leaf.verify_receipt_bytes(&raw, limits)?;
            work.observe(
                &leaf.object,
                reader,
                receipt_source.as_ref(),
                &mut latest,
                clock,
                limits,
                sample,
            )?;
            usage.retention_calls += 1;
            work.advance_frontier(&page, h, key)?;
        }
        if !work.pending.is_empty() {
            return Ok(CoverageStep::More {
                cursor: work,
                usage,
            });
        }
        let minimum = work.minimum.ok_or(CodecError::Inconsistent)?;
        if work.seen != work.expected_count || minimum < work.required {
            return Err(CodecError::Inconsistent);
        }
        Ok(CoverageStep::Complete {
            coverage: VerifiedCoverage {
                expected_root: work.root_commitment,
                expected_transfer: work.transfer_commitment,
                exact_count: work.seen,
                minimum,
                required: work.required,
            },
            usage,
        })
    }
}

// Durable original scope owner: bounded frontier + rolling transcript, not
// one Meta row per historical receipt or an unbounded whole-history scan.
use super::super::{transfer::ArchiveAuthority, transfer::ProviderIdentity};
use crate::{command::MetaScopeRoute, storage::PersistedLogId};
pub const MAX_COVERAGE_CHECKPOINT_BYTES: usize = 512
    + (DEPTH + 1)
        * (1 + 32 + 2 * (2 + crate::object::MAX_OBJECT_TEXT_BYTES) + 8 + 32 + 2 + 32 + 32);
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageIdentity {
    pub route: MetaScopeRoute,
    pub root: Hash,
    pub transfer: Hash,
    pub policy: Hash,
    pub created: PersistedLogId,
    pub started: InstantValue,
    pub required: InstantValue,
    pub actor: ArchiveAuthority,
    pub provider: ProviderIdentity,
}
impl CoverageIdentity {
    pub fn new(
        route: MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        created: PersistedLogId,
        started: InstantValue,
        required: InstantValue,
        actor: ArchiveAuthority,
        provider: ProviderIdentity,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let v = Self {
            route,
            root: root.commitment(limits)?,
            transfer: coverage_transfer(
                root,
                transfer,
                limits,
                transfer.active.receipt().is_some(),
            )?,
            policy,
            created,
            started,
            required,
            actor,
            provider,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.route.validate()?;
        self.started.validate()?;
        self.required.validate()?;
        if self.created.index == 0
            || self.route.directory_revision > self.created.index
            || self.provider.enrollment_revision > self.created.index
            || self.started.nano % 1000 != 0
            || self.required <= self.started
            || [self.root, self.transfer, self.policy].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.route.append(p)?;
        for h in [self.root, self.transfer, self.policy] {
            p.extend(h)
        }
        self.created.append_payload(p);
        self.started.append(p);
        self.required.append(p);
        self.actor.append(p)?;
        self.provider.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            route: MetaScopeRoute::read(r)?,
            root: hash(r)?,
            transfer: hash(r)?,
            policy: hash(r)?,
            created: PersistedLogId::read_payload(r)?,
            started: InstantValue::read(r)?,
            required: InstantValue::read(r)?,
            actor: ArchiveAuthority::read(r)?,
            provider: ProviderIdentity::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn require_cut(
        &self,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        actor: &ArchiveAuthority,
        provider: &ProviderIdentity,
        previous: PersistedLogId,
        now: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<(), CodecError> {
        if &self.route != route
            || root.scope_id != route.scope_id
            || transfer.cluster_incarnation != route.cluster_incarnation
            || self.root != root.commitment(limits)?
            || self.transfer
                != coverage_transfer(root, transfer, limits, transfer.active.receipt().is_some())?
            || self.policy != policy
            || &self.actor != actor
            || &self.provider != provider
            || !self.created.at_or_before(previous)
            || now < self.started
            || now >= self.required
            || now.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageProgress {
    pub identity: CoverageIdentity,
    pub advanced_at: PersistedLogId,
    pub steps: u64,
    pub transcript: Hash,
    checkpoint: Vec<u8>,
    pub extension: Option<extension::CoverageExtension>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompletedCoverage {
    pub identity: CoverageIdentity,
    pub covered_root: Hash,
    pub covered_transfer: Hash,
    pub covered_policy: Hash,
    pub completed_at: PersistedLogId,
    pub count: u64,
    pub minimum: InstantValue,
    pub transcript: Hash,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DurableCoverage {
    pub progress: Option<CoverageProgress>,
    pub completed: Option<CompletedCoverage>,
    pub last_cancelled: Option<CancelledCoverage>,
}
/// One compact known cancellation audit identity, not active permission or a
/// second ledger. Old full evidence remains original committed history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CancelledCoverage {
    pub cancelled_at: PersistedLogId,
    pub prior_progress_sha256: Hash,
    pub prepared_start_sha256: Hash,
}
impl CancelledCoverage {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.cancelled_at.index == 0
            || [self.prior_progress_sha256, self.prepared_start_sha256].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.cancelled_at.append_payload(p);
        p.extend(self.prior_progress_sha256);
        p.extend(self.prepared_start_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            cancelled_at: PersistedLogId::read_payload(r)?,
            prior_progress_sha256: hash(r)?,
            prepared_start_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug)]
pub struct CoveragePageEvidence {
    pub page: Vec<u8>,
    pub receipt: Vec<u8>,
    pub page_retention: FixedRetentionEvidence,
    pub receipt_retention: FixedRetentionEvidence,
}
impl CoveragePageEvidence {
    pub(crate) fn append(&self, p: &mut Vec<u8>, limits: ArchiveLimits) -> Result<(), CodecError> {
        if self.page.is_empty()
            || self.page.len() > MAX_PAGE_BYTES
            || self.receipt.is_empty()
            || self.receipt.len()
                > crate::storage::max_encoded_envelope_bytes(limits.max_receipt_payload)?
        {
            return Err(CodecError::Bounds);
        }
        for raw in [&self.page, &self.receipt] {
            p.extend(
                u32::try_from(raw.len())
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
            p.extend(raw);
        }
        self.page_retention.append(p)?;
        self.receipt_retention.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>, limits: ArchiveLimits) -> Result<Self, CodecError> {
        fn bounded(r: &mut Cursor<'_>, max: usize) -> Result<Vec<u8>, CodecError> {
            let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
            if n == 0 || n > max {
                return Err(CodecError::Bounds);
            }
            Ok(r.take(n)?.to_vec())
        }
        let v = Self {
            page: bounded(r, MAX_PAGE_BYTES)?,
            receipt: bounded(
                r,
                crate::storage::max_encoded_envelope_bytes(limits.max_receipt_payload)?,
            )?,
            page_retention: FixedRetentionEvidence::read(r)?,
            receipt_retention: FixedRetentionEvidence::read(r)?,
        };
        v.append(&mut Vec::new(), limits)?;
        Ok(v)
    }
}
impl CoverageProgress {
    pub fn begin(
        identity: CoverageIdentity,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        identity.append(&mut Vec::new())?;
        identity.require_cut(
            &identity.route,
            root,
            transfer,
            identity.policy,
            &identity.actor,
            &identity.provider,
            identity.created,
            identity.started,
            limits,
        )?;
        let cursor = CoverageCursor::begin_inner(
            root,
            transfer,
            identity.required,
            limits,
            transfer.active.receipt().is_some(),
        )?;
        let checkpoint = cursor.checkpoint_bytes(transfer, limits)?;
        let mut p = b"PANGROVA-DURABLE-COVERAGE-BEGIN-V1\0".to_vec();
        identity.append(&mut p)?;
        p.extend(sha(&checkpoint));
        Ok(Self {
            advanced_at: identity.created,
            identity,
            steps: 0,
            transcript: sha(&p),
            checkpoint,
            extension: None,
        })
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.append(p)?;
        if self.checkpoint.is_empty()
            || self.checkpoint.len() > MAX_COVERAGE_CHECKPOINT_BYTES
            || self.transcript == [0; 32]
            || !self.identity.created.at_or_before(self.advanced_at)
            || (self.identity.created == self.advanced_at
                && (self.steps != 0 || self.extension.is_some()))
            || self.steps > self.advanced_at.index - self.identity.created.index
        {
            return Err(CodecError::Inconsistent);
        }
        self.advanced_at.append_payload(p);
        p.extend(self.steps.to_be_bytes());
        p.extend(self.transcript);
        p.extend(
            u32::try_from(self.checkpoint.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        p.extend(&self.checkpoint);
        match &self.extension {
            None => p.push(0),
            Some(v) => {
                v.require_applied(self.advanced_at)?;
                v.require_claims(
                    &self.identity.route,
                    self.identity.required,
                    &self.identity.actor,
                )?;
                p.push(1);
                v.append(p, self.identity.required)?;
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = CoverageIdentity::read(r)?;
        let advanced_at = PersistedLogId::read_payload(r)?;
        let steps = r.u64()?;
        let transcript = hash(r)?;
        let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        if n == 0 || n > MAX_COVERAGE_CHECKPOINT_BYTES {
            return Err(CodecError::Bounds);
        }
        let checkpoint = r.take(n)?.to_vec();
        let extension = match r.u8()? {
            0 => None,
            1 => Some(extension::CoverageExtension::read(r, identity.required)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            identity,
            advanced_at,
            steps,
            transcript,
            checkpoint,
            extension,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-DURABLE-COVERAGE-PROGRESS-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }
    pub fn require_selected(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        previous: PersistedLogId,
        limits: ArchiveLimits,
    ) -> Result<CoverageCursor, CodecError> {
        self.append(&mut Vec::new())?;
        if !self.advanced_at.at_or_before(previous) {
            return Err(CodecError::Inconsistent);
        }
        let cursor =
            CoverageCursor::restore_committed_checkpoint(root, transfer, &self.checkpoint, limits)?;
        if cursor.root_commitment != self.identity.root
            || cursor.transfer_commitment != self.identity.transfer
            || cursor.required != self.identity.required
            || cursor.seen() != self.steps
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(cursor)
    }
    /// Original provider-side fixed work window. Reconstruct only the
    /// exact currently pending original path, return verified page/receipt
    /// bytes and actual fixed retention for consensus step (not a new grant).
    pub fn require_next_original_read_source(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        selected: PersistedLogId,
        source: &dyn WitnessProofSource,
        target: &ImmutableObjectRef,
        usage: OriginalReadUse,
        limits: ArchiveLimits,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        let cursor = self.require_selected(root, transfer, selected, limits)?;
        let pending = cursor.pending.last().ok_or(CodecError::Inconsistent)?;
        OriginalReadWitness::require_pending_source(
            source,
            root,
            transfer,
            &pending.node,
            pending.prefix,
            target,
            usage,
            limits,
            budget,
        )
    }
    pub fn collect_next(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        selected: PersistedLogId,
        reader: &mut impl OriginalCoverageReader,
        clock: InstantValue,
        limits: ArchiveLimits,
        budget: CoverageBudget,
        sample: &mut impl FnMut() -> Result<InstantValue, CodecError>,
    ) -> Result<(CoveragePageEvidence, CoverageUsage, InstantValue), CodecError> {
        self.collect_material(
            root,
            transfer,
            selected,
            reader,
            clock,
            self.identity.required,
            limits,
            budget,
            sample,
            true,
        )
    }
    /// Same canonical rooted original reads before an extension is reserved.
    /// Existing positive COMPLIANCE must cover a nonzero current deadline;
    /// no permission to extend from absent/expired/mutable retention.
    pub fn collect_extension_preflight(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        selected: PersistedLogId,
        reader: &mut impl OriginalCoverageReader,
        clock: InstantValue,
        minimum_current: InstantValue,
        limits: ArchiveLimits,
        budget: CoverageBudget,
        sample: &mut impl FnMut() -> Result<InstantValue, CodecError>,
    ) -> Result<(CoveragePageEvidence, CoverageUsage, InstantValue), CodecError> {
        if minimum_current <= clock
            || minimum_current > self.identity.required
            || self.extension.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        self.collect_material(
            root,
            transfer,
            selected,
            reader,
            clock,
            minimum_current,
            limits,
            budget,
            sample,
            false,
        )
    }
    fn collect_material(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        selected: PersistedLogId,
        reader: &mut impl OriginalCoverageReader,
        clock: InstantValue,
        observed_required: InstantValue,
        limits: ArchiveLimits,
        budget: CoverageBudget,
        sample: &mut impl FnMut() -> Result<InstantValue, CodecError>,
        qualify_full: bool,
    ) -> Result<(CoveragePageEvidence, CoverageUsage, InstantValue), CodecError> {
        let cursor = self.require_selected(root, transfer, selected, limits)?;
        let pending = cursor.pending.last().ok_or(CodecError::Inconsistent)?;
        if clock < self.identity.started
            || clock >= self.identity.required
            || budget.max_retention_calls < 2
        {
            return Err(CodecError::Inconsistent);
        }
        let mut usage = CoverageUsage::default();
        let (page, mut witness, page_bytes) = CoverageCursor::read_witnessed_page(
            root, transfer, reader, pending, limits, budget, &mut usage,
        )?;
        let leaf = ArchiveLeaf::decode(page.body().ok_or(CodecError::Inconsistent)?, limits)?;
        CoverageCursor::charge(
            leaf.length,
            budget.max_logical_receipt_bytes,
            &mut usage.logical_receipt_bytes,
        )?;
        let source = witness.source()?;
        let page_retention = reader.fixed_retention_witnessed(
            &pending.node.object,
            observed_required,
            source.as_ref(),
        )?;
        usage.retention_calls += 1;
        let first = sample()?;
        if first < clock || first >= self.identity.required {
            return Err(CodecError::Inconsistent);
        }
        drop(source);
        witness.append(&page_bytes, ReadNext::Receipt)?;
        let source = witness.source()?;
        let read_use = OriginalReadUse::Range {
            offset: leaf.offset,
            length: leaf.length,
        };
        OriginalReadWitness::require_source(
            source.as_ref(),
            root,
            transfer,
            &leaf.object,
            read_use,
            limits,
            PathReadLimits {
                max_page_reads: DEPTH + 1,
                max_total_bytes: (DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
            },
        )?;
        let receipt = reader.read_exact(&leaf.object, read_use, source.as_ref())?;
        let receipt_retention =
            reader.fixed_retention_witnessed(&leaf.object, observed_required, source.as_ref())?;
        usage.retention_calls += 1;
        let now = sample()?;
        if now < first || now >= self.identity.required {
            return Err(CodecError::Inconsistent);
        }
        if qualify_full {
            cursor.advance_committed_page(
                root,
                transfer,
                &page_bytes,
                &receipt,
                &page_retention,
                &receipt_retention,
                self.identity.started,
                now,
                limits,
            )?;
        } else {
            if leaf.offset != 0
                || leaf.length != leaf.object.size_bytes as u64
                || sha(&receipt) != leaf.object.content_sha256
            {
                return Err(CodecError::Inconsistent);
            }
            leaf.verify_receipt_bytes(&receipt, limits)?;
            for (o, e) in [
                (&pending.node.object, &page_retention),
                (&leaf.object, &receipt_retention),
            ] {
                e.require(o, observed_required, now, limits.max_object_bytes)?;
                if e.observed_at < self.identity.started || e.retained_through <= now {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        let evidence = CoveragePageEvidence {
            page: page_bytes,
            receipt,
            page_retention,
            receipt_retention,
        };
        evidence.append(&mut Vec::new(), limits)?;
        Ok((evidence, usage, now))
    }
    pub fn advance(
        &self,
        expected: Hash,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        actor: &ArchiveAuthority,
        provider: &ProviderIdentity,
        previous: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        evidence: &CoveragePageEvidence,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        self.identity.require_cut(
            route, root, transfer, policy, actor, provider, previous, now, limits,
        )?;
        if expected != self.commitment()?
            || previous.index >= applied.index
            || !previous.at_or_before(applied)
        {
            return Err(CodecError::Inconsistent);
        }
        let cursor = self.require_selected(root, transfer, previous, limits)?;
        if let Some(extension) = &self.extension {
            extension.require_evidence(evidence, self.identity.required, now, limits)?;
        }
        let next = cursor.advance_committed_page(
            root,
            transfer,
            &evidence.page,
            &evidence.receipt,
            &evidence.page_retention,
            &evidence.receipt_retention,
            self.identity.started,
            now,
            limits,
        )?;
        let checkpoint = next.checkpoint_bytes(transfer, limits)?;
        let mut p = b"PANGROVA-DURABLE-COVERAGE-STEP-V1\0".to_vec();
        p.extend(expected);
        applied.append_payload(&mut p);
        now.append(&mut p);
        evidence.append(&mut p, limits)?;
        p.extend(sha(&checkpoint));
        Ok(Self {
            identity: self.identity.clone(),
            advanced_at: applied,
            steps: next.seen(),
            transcript: sha(&p),
            checkpoint,
            extension: None,
        })
    }
    pub fn complete(
        &self,
        expected: Hash,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        actor: &ArchiveAuthority,
        provider: &ProviderIdentity,
        previous: PersistedLogId,
        applied: PersistedLogId,
        now: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<CompletedCoverage, CodecError> {
        self.identity.require_cut(
            route, root, transfer, policy, actor, provider, previous, now, limits,
        )?;
        if expected != self.commitment()?
            || previous.index >= applied.index
            || !previous.at_or_before(applied)
        {
            return Err(CodecError::Inconsistent);
        }
        let cursor = self.require_selected(root, transfer, previous, limits)?;
        if self.extension.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let v = CompletedCoverage {
            identity: self.identity.clone(),
            covered_root: self.identity.root,
            covered_transfer: self.identity.transfer,
            covered_policy: self.identity.policy,
            completed_at: applied,
            count: cursor.exact_count(),
            minimum: cursor.complete_minimum()?,
            transcript: self.transcript,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
impl CompletedCoverage {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.append(p)?;
        self.minimum.validate()?;
        if self.completed_at.index <= self.identity.created.index
            || !self.identity.created.at_or_before(self.completed_at)
            || self.count == 0
            || self.count >= self.completed_at.index - self.identity.created.index
            || self.minimum < self.identity.required
            || [
                self.transcript,
                self.covered_root,
                self.covered_transfer,
                self.covered_policy,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.covered_root);
        p.extend(self.covered_transfer);
        p.extend(self.covered_policy);
        self.completed_at.append_payload(p);
        p.extend(self.count.to_be_bytes());
        self.minimum.append(p);
        p.extend(self.transcript);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            identity: CoverageIdentity::read(r)?,
            covered_root: hash(r)?,
            covered_transfer: hash(r)?,
            covered_policy: hash(r)?,
            completed_at: PersistedLogId::read_payload(r)?,
            count: r.u64()?,
            minimum: InstantValue::read(r)?,
            transcript: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Physical proof only; never a current role or new permission.
    /// Physical inductive binding to a still-identical namespace and
    /// exact old immutable root. A selected known active receipt is separate
    /// custody and must itself be verified; unknown START never qualifies.
    fn matches_transfer(
        &self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<bool, CodecError> {
        let exact = coverage_transfer(root, transfer, limits, transfer.active.receipt().is_some())?;
        if self.covered_transfer == exact {
            return Ok(true);
        }
        let Some(active) = transfer.active.receipt() else {
            return Ok(false);
        };
        let mut prior = transfer.clone();
        prior.highwater = active
            .sequence
            .checked_sub(1)
            .ok_or(CodecError::Inconsistent)?;
        prior.active = super::super::transfer::ArchiveActiveTransfer::Idle;
        Ok(self.covered_transfer == coverage_transfer(root, &prior, limits, false)?)
    }
    /// Actual same atomic verified insertion only. New root's original
    /// candidate already verifies nonmembership, exact original receipt bytes,
    /// the one new immutable physical page and both fixed retention observations.
    /// All previously reachable physical objects are either unchanged or removed
    /// from the reachable set; no newly referenced arbitrary subtree.
    pub fn carry_verified_insert(
        &self,
        old: &ArchiveRoot,
        active: &ArchiveTransferState,
        cleared: &ArchiveTransferState,
        candidate: &ArchiveRootCandidate,
        policy: Hash,
        applied: PersistedLogId,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        self.append(&mut Vec::new())?;
        let next = &candidate.next;
        let Some(attempt) = active.active.receipt() else {
            return Err(CodecError::Inconsistent);
        };
        if self.covered_root != old.commitment(limits)?
            || self.covered_policy != policy
            || !self.matches_transfer(old, active, limits)?
            || self.count != old.count
            || candidate.expected_old_root != self.covered_root
            || old.count.checked_add(1) != Some(next.count)
            || old.version.checked_add(1) != Some(next.version)
            || next.scope_id != old.scope_id
            || candidate.exact_hot_receipt_sha256 != attempt.receipt_sha256
            || cleared.highwater != active.highwater
            || !cleared.active.is_idle()
            || cleared.namespace != active.namespace
            || cleared.scope_id != active.scope_id
            || cleared.cluster_incarnation != active.cluster_incarnation
            || !self.completed_at.at_or_before(applied)
            || self.completed_at.index >= applied.index
        {
            return Err(CodecError::Inconsistent);
        }
        let minimum = next
            .min_retained_through
            .ok_or(CodecError::Inconsistent)?
            .min(self.minimum);
        if minimum < self.identity.required {
            return Err(CodecError::Inconsistent);
        }
        let mut out = self.clone();
        out.covered_root = next.commitment(limits)?;
        out.covered_transfer = coverage_transfer(next, cleared, limits, false)?;
        out.completed_at = applied;
        out.count = next.count;
        out.minimum = minimum;
        let mut transcript = b"PANGROVA-DURABLE-COVERAGE-INSERT-V1\0".to_vec();
        self.append(&mut transcript)?;
        transcript.extend(out.covered_root);
        transcript.extend(out.covered_transfer);
        transcript.extend(candidate.exact_hot_receipt_sha256);
        applied.append_payload(&mut transcript);
        out.transcript = sha(&transcript);
        out.append(&mut Vec::new())?;
        Ok(out)
    }
    /// Ordinary watermark may advance safe replay frontier, not alter the
    /// fixed-retention contract. Actual original state stage proves this.
    pub fn carry_watermark(&self, old_policy: Hash, new_policy: Hash) -> Result<Self, CodecError> {
        if self.covered_policy != old_policy || new_policy == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        let mut out = self.clone();
        let mut p = b"PANGROVA-DURABLE-COVERAGE-WATERMARK-V1\0".to_vec();
        self.append(&mut p)?;
        p.extend(new_policy);
        out.covered_policy = new_policy;
        out.transcript = sha(&p);
        out.append(&mut Vec::new())?;
        Ok(out)
    }
    pub fn renew_idle_root(
        &mut self,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        limits: ArchiveLimits,
    ) -> Result<ArchiveRoot, CodecError> {
        if !transfer.active.is_idle()
            || self.covered_root != self.identity.root
            || root.commitment(limits)? != self.identity.root
            || root.count != self.count
            || coverage_transfer(root, transfer, limits, false)? != self.identity.transfer
            || root.min_retained_through.is_none_or(|v| self.minimum < v)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = root.clone();
        next.min_retained_through = Some(self.minimum);
        self.covered_root = next.commitment(limits)?;
        self.append(&mut Vec::new())?;
        Ok(next)
    }
    pub fn require_selected(
        &self,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        transfer: &ArchiveTransferState,
        policy: Hash,
        applied: PersistedLogId,
        required: InstantValue,
        now: InstantValue,
        limits: ArchiveLimits,
    ) -> Result<InstantValue, CodecError> {
        self.append(&mut Vec::new())?;
        if &self.identity.route != route
            || self.covered_root != root.commitment(limits)?
            || !self.matches_transfer(root, transfer, limits)?
            || self.covered_policy != policy
            || self.count != root.count
            || !self.completed_at.at_or_before(applied)
            || now < self.identity.started
            || required <= now
            || self.minimum < required
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(self.minimum)
    }
}
impl DurableCoverage {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if let (Some(a), Some(b)) = (&self.progress, &self.completed) {
            if a.identity.route.scope_id != b.identity.route.scope_id
                || !b.completed_at.at_or_before(a.identity.created)
                || b.completed_at.index >= a.identity.created.index
            {
                return Err(CodecError::Inconsistent);
            }
        }
        match &self.completed {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                v.append(p)?
            }
        }
        match &self.progress {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                v.append(p)?
            }
        }
        match &self.last_cancelled {
            None => p.push(0),
            Some(v) => {
                if self.progress.as_ref().is_some_and(|p| {
                    !v.cancelled_at.at_or_before(p.identity.created)
                        || v.cancelled_at.index >= p.identity.created.index
                }) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                v.append(p)?
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            completed: match r.u8()? {
                0 => None,
                1 => Some(CompletedCoverage::read(r)?),
                _ => return Err(CodecError::Kind),
            },
            progress: match r.u8()? {
                0 => None,
                1 => Some(CoverageProgress::read(r)?),
                _ => return Err(CodecError::Kind),
            },
            last_cancelled: match r.u8()? {
                0 => None,
                1 => Some(CancelledCoverage::read(r)?),
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn cancel_progress(
        &mut self,
        expected: Hash,
        applied: PersistedLogId,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        let progress = self.progress.as_ref().ok_or(CodecError::Inconsistent)?;
        if expected != progress.commitment()?
            || !progress.can_cancel_at(now)
            || !progress.advanced_at.at_or_before(applied)
            || progress.advanced_at.index >= applied.index
            || now.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-DURABLE-COVERAGE-KNOWN-CANCEL-V1\0".to_vec();
        p.extend(expected);
        progress.identity.created.append_payload(&mut p);
        match &progress.extension {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                v.append(&mut p, progress.identity.required)?;
            }
        }
        self.last_cancelled = Some(CancelledCoverage {
            cancelled_at: applied,
            prior_progress_sha256: expected,
            prepared_start_sha256: sha(&p),
        });
        self.progress = None;
        self.append(&mut Vec::new())
    }
    pub fn require_scope(&self, scope: &[u8]) -> Result<(), CodecError> {
        if self
            .completed
            .as_ref()
            .is_some_and(|v| v.identity.route.scope_id != scope)
            || self
                .progress
                .as_ref()
                .is_some_and(|v| v.identity.route.scope_id != scope)
        {
            return Err(CodecError::Inconsistent);
        }
        self.append(&mut Vec::new())
    }
    pub fn require_applied(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        if self
            .completed
            .as_ref()
            .is_some_and(|v| !v.completed_at.at_or_before(applied))
            || self
                .progress
                .as_ref()
                .is_some_and(|v| !v.advanced_at.at_or_before(applied))
            || self
                .last_cancelled
                .as_ref()
                .is_some_and(|v| !v.cancelled_at.at_or_before(applied))
        {
            return Err(CodecError::Inconsistent);
        }
        self.append(&mut Vec::new())
    }
}

pub mod extension;
