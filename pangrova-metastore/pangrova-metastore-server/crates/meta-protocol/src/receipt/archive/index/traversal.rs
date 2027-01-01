//! Traverse the selected immutable index through an authorized reader.
//! Keep the predecessor witness local to one traversal and its read budget.
use super::*;

struct WitnessTraversal<'a, R> {
    root: &'a ArchiveRoot,
    transfer: &'a ArchiveTransferState,
    limits: ArchiveLimits,
    budget: PathReadLimits,
    provider: &'a mut R,
    witness: Box<dyn WitnessProofBuilder>,
    last: Option<(NodeRef, Hash, Vec<u8>)>,
    pages: usize,
    charged: u64,
}
impl<'a, R: WitnessedArchiveReader> WitnessTraversal<'a, R> {
    fn new(
        root: &'a ArchiveRoot,
        transfer: &'a ArchiveTransferState,
        limits: ArchiveLimits,
        budget: PathReadLimits,
        provider: &'a mut R,
    ) -> Result<Self, CodecError> {
        OriginalReadWitness::check_bounds(budget)?;
        let witness = provider.new_witness(root.commitment(limits)?, budget)?;
        Ok(Self {
            root,
            transfer,
            limits,
            budget,
            provider,
            witness,
            last: None,
            pages: 0,
            charged: 0,
        })
    }
    fn append_last(&mut self, next: ReadNext) -> Result<ResolvedArchiveRead, CodecError> {
        let (node, prefix, bytes) = self.last.take().ok_or(CodecError::Inconsistent)?;
        let domain = ArchiveDomain {
            scope: &self.root.scope_id,
            limits: self.limits,
            transfer: Some(self.transfer),
        };
        let resolved = OriginalReadWitness::follow(
            &domain,
            &node,
            prefix,
            &bytes,
            next.clone(),
            self.budget.max_total_bytes,
        )?;
        self.witness.append(&bytes, next)?;
        Ok(resolved)
    }
    fn read_leaf(&mut self, leaf: &ArchiveLeaf) -> Result<Vec<u8>, CodecError> {
        let resolved = self.append_last(ReadNext::Receipt)?;
        let usage = OriginalReadUse::Range {
            offset: leaf.offset,
            length: leaf.length,
        };
        OriginalReadWitness::require_resolved_target(resolved, &leaf.object, usage, self.limits)?;
        leaf.encode(self.limits)?;
        let source = self.witness.source()?;
        OriginalReadWitness::require_source(
            source.as_ref(),
            self.root,
            self.transfer,
            &leaf.object,
            usage,
            self.limits,
            self.budget,
        )?;
        let bytes = self
            .provider
            .read_exact(&leaf.object, usage, source.as_ref())?;
        leaf.verify_receipt_bytes(&bytes, self.limits)?;
        Ok(bytes)
    }
}
impl<R: WitnessedArchiveReader> OriginalIndexReader for WitnessTraversal<'_, R> {
    fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        Err(CodecError::Inconsistent)
    }
    fn read_subtree(
        &mut self,
        n: &NodeRef,
        expected_prefix: Option<Hash>,
    ) -> Result<Vec<u8>, CodecError> {
        let length = u64::try_from(n.object.size_bytes).map_err(|_| CodecError::Bounds)?;
        let pages = self.pages.checked_add(1).ok_or(CodecError::Bounds)?;
        let charged = self.charged.checked_add(length).ok_or(CodecError::Bounds)?;
        if pages > self.budget.max_page_reads || charged > self.budget.max_total_bytes {
            return Err(CodecError::Bounds);
        }
        let resolved = if pages == 1 {
            if self.last.is_some() {
                return Err(CodecError::Inconsistent);
            }
            ResolvedArchiveRead::Page(node(self.root).ok_or(CodecError::Inconsistent)?, [0; 32])
        } else {
            self.append_last(ReadNext::Sibling(n.height))?
        };
        let ResolvedArchiveRead::Page(selected, prefix) = resolved else {
            return Err(CodecError::Inconsistent);
        };
        if selected != *n || expected_prefix.is_some_and(|p| p != prefix) {
            return Err(CodecError::Inconsistent);
        }
        let usage = OriginalReadUse::Range { offset: 0, length };
        let source = self.witness.source()?;
        OriginalReadWitness::require_source(
            source.as_ref(),
            self.root,
            self.transfer,
            &n.object,
            usage,
            self.limits,
            self.budget,
        )?;
        let bytes = self
            .provider
            .read_exact(&n.object, usage, source.as_ref())?;
        physical::verify_subtree_bytes(
            &ArchiveDomain {
                scope: &self.root.scope_id,
                limits: self.limits,
                transfer: Some(self.transfer),
            },
            n,
            Some(prefix),
            &bytes,
            length,
        )?;
        self.pages = pages;
        self.charged = charged;
        self.last = Some((n.clone(), prefix, bytes.clone()));
        Ok(bytes)
    }
}

/// Same original immutable path parser for terminal receipt retirement or
/// replay. Caller must have selected the actual current scope with ReadIndex
/// and current original authority and recheck the same root before mutation.
pub fn read_original_path<R: WitnessedArchiveReader>(
    root: &ArchiveRoot,
    transfer: &ArchiveTransferState,
    scope: &[u8],
    operation: &[u8],
    reader: &mut R,
    limits: ArchiveLimits,
    budget: PathReadLimits,
) -> Result<OriginalPath, CodecError> {
    let mut traversal = WitnessTraversal::new(root, transfer, limits, budget, reader)?;
    read_path(
        root,
        transfer,
        scope,
        operation,
        &mut traversal,
        limits,
        budget,
    )
}
/// Exact hot-miss proof construction: no provider I/O on a proven empty root,
/// authenticated path absence only, conflicting old digest without unrelated
/// receipt read, and actual original immutable exact-range bytes on replay.
/// Any missing/stale/short/corrupt external page or receipt remains error.
pub fn read_admission_evidence<R: WitnessedArchiveReader>(
    root: &ArchiveRoot,
    transfer: &ArchiveTransferState,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    intent_sha256: Hash,
    reader: &mut R,
    limits: ArchiveLimits,
    budget: PathReadLimits,
) -> Result<retention::ArchiveAdmissionEvidence, CodecError> {
    kind.require_scope(scope)?;
    let mut traversal = WitnessTraversal::new(root, transfer, limits, budget, reader)?;
    let proof = read_path(
        root,
        transfer,
        scope,
        operation,
        &mut traversal,
        limits,
        budget,
    )?
    .into_proof();
    let archived_receipt_bytes = match lookup(
        root,
        scope,
        operation,
        kind,
        intent_sha256,
        Some(&proof),
        limits,
    )? {
        LookupDecision::Unavailable => return Err(CodecError::Inconsistent),
        LookupDecision::ProvenNonmembership | LookupDecision::Conflict => None,
        LookupDecision::Historical(leaf) => Some(traversal.read_leaf(&leaf)?),
    };
    retention::ArchiveAdmissionEvidence::from_proof(
        &retention::ArchiveAdmissionProof {
            membership: proof,
            archived_receipt_bytes,
        },
        limits,
    )
}
/// Exact historical receipt proof construction for one exact selected
/// operation. The path must resolve to that operation; a historical leaf read
/// verifies and returns its complete original canonical receipt bytes. Any
/// missing/stale/short/corrupt external page or receipt remains error.
pub fn read_historical_admission_evidence<R: WitnessedArchiveReader>(
    root: &ArchiveRoot,
    transfer: &ArchiveTransferState,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    reader: &mut R,
    limits: ArchiveLimits,
    budget: PathReadLimits,
) -> Result<retention::ArchiveAdmissionEvidence, CodecError> {
    kind.require_scope(scope)?;
    let mut traversal = WitnessTraversal::new(root, transfer, limits, budget, reader)?;
    let proof = read_path(
        root,
        transfer,
        scope,
        operation,
        &mut traversal,
        limits,
        budget,
    )?
    .into_proof();
    let archived_receipt_bytes = match &proof.leaf {
        None => None,
        Some(leaf) => {
            if leaf.scope_id != root.scope_id || leaf.operation_id != operation || leaf.kind != kind
            {
                return Err(CodecError::Inconsistent);
            }
            Some(traversal.read_leaf(leaf)?)
        }
    };
    retention::ArchiveAdmissionEvidence::from_proof(
        &retention::ArchiveAdmissionProof {
            membership: proof,
            archived_receipt_bytes,
        },
        limits,
    )
}
