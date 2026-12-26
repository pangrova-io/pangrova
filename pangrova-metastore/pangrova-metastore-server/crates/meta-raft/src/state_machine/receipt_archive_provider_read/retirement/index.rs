//! Read the immutable predecessor path outside the selected storage view.
//! Verify each witnessed page before deriving reserve, START or Retire.
use super::*;
use meta_protocol::{
    immutable_index_pages::OriginalIndexReader,
    receipt::archive::index::{
        prepare_page, read_path, traversal::read_original_path, OriginalPath, WitnessedArchiveReader,
    },
    storage_model::CodecError,
};

impl ReceiptRetirementWork {
    pub fn needs_index_path(&self) -> bool {
        matches!(self.next, Transition::Path(_))
    }
    /// Bind a path read to the current operation. Only a whole immutable
    /// index page selected by the sealed witness may leave this owner.
    pub fn index_claim(
        &self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<ReceiptIndexPathClaim, CodecError> {
        let Transition::Path(step) = &self.next else {
            return Err(CodecError::Inconsistent);
        };
        let OriginalReadUse::Range { offset: 0, length } = usage else {
            return Err(CodecError::Inconsistent);
        };
        let active = step
            .cut
            .transfer
            .active
            .receipt()
            .ok_or(CodecError::Inconsistent)?;
        let budget = index_budget(self.limits).map_err(|_| CodecError::Bounds)?;
        OriginalReadWitness::require_index_operation_source(
            witness,
            &step.cut.root,
            &step.cut.transfer,
            &active.operation_id,
            object,
            usage,
            self.limits,
            budget,
        )?;
        Ok(ReceiptIndexPathClaim {
            root_route: step.cut.root_route.clone(),
            scope_route: self.route.clone(),
            sequence: active.sequence,
            operation: active.operation_id.clone(),
            owner: self.owner.clone(),
            root_commitment: self.root,
            expected_applied: self.applied,
            original: object.clone(),
            absolute_deadline: self.deadline.absolute_deadline(),
            required_through: step.required,
            offset: 0,
            length,
            witness_length: witness.len(),
            witness_sha256: witness.sha256(),
        })
    }
    /// Only a verified immutable non-membership path can produce an index
    /// action. The host cannot inject an arbitrary path, page or leaf.
    pub fn resolve_index(&self, reader: &mut impl WitnessedArchiveReader) -> io::Result<Self> {
        let Transition::Path(step) = &self.next else {
            return Err(err("receipt index path was not selected"));
        };
        let path = read_original_path(
            &step.cut.root,
            &step.cut.transfer,
            &self.route.scope_id,
            &step.leaf.operation_id,
            reader,
            self.limits,
            index_budget(self.limits)?,
        )
        .map_err(err)?;
        let next = finish_index(
            &step.cut,
            step.leaf.clone(),
            path,
            self.deadline.absolute_deadline(),
            step.required,
        )?;
        Ok(Self {
            route: self.route.clone(),
            activation: self.activation,
            root: self.root,
            policy: self.policy,
            owner: self.owner.clone(),
            limits: self.limits,
            observed: self.observed,
            applied: self.applied,
            deadline: self.deadline,
            next,
        })
    }
}

// A proven empty root has no path pages. Refuse an unexpected physical
// lookup rather than supplying absence for a non-empty root.
struct EmptyRoot;
impl OriginalIndexReader for EmptyRoot {
    fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        Err(CodecError::Inconsistent)
    }
}

pub(super) fn prepare(
    cut: &ReceiptScopeCut,
    leaf: ArchiveLeaf,
    absolute: InstantValue,
    required: InstantValue,
) -> io::Result<Transition> {
    if cut.root.count != 0 {
        return Ok(Transition::Path(Box::new(PathStep {
            cut: cut.clone(),
            leaf,
            required,
        })));
    }
    let path = read_path(
        &cut.root,
        &cut.transfer,
        &leaf.scope_id,
        &leaf.operation_id,
        &mut EmptyRoot,
        cut.limits,
        PathReadLimits {
            max_page_reads: 1,
            max_total_bytes: MAX_PAGE_BYTES as u64,
        },
    )
    .map_err(err)?;
    finish_index(cut, leaf, path, absolute, required)
}

fn finish_index(
    cut: &ReceiptScopeCut,
    leaf: ArchiveLeaf,
    path: OriginalPath,
    absolute: InstantValue,
    required: InstantValue,
) -> io::Result<Transition> {
    let active = cut
        .transfer
        .active
        .receipt()
        .ok_or_else(|| err("current receipt transfer missing"))?;
    let sequence = active.sequence;
    let page = prepare_page(&cut.root, &path, &leaf, cut.limits).map_err(err)?;
    let Some(index) = &active.index else {
        return Ok(Transition::Local(ArchiveAction::ReserveIndex {
            sequence,
            leaf,
            path,
            target: target(cut, SlotKind::Index, &page)?,
        }));
    };
    if let SlotPhase::Verified(_, original, _) = &index.phase {
        return Ok(Transition::Local(ArchiveAction::Retire {
            sequence,
            leaf,
            path,
            index: original.clone(),
        }));
    }
    slot_transition(
        index,
        BackupSlotClaim {
            route: active.route.clone(),
            sequence,
            kind: OriginalProviderSlotKind::Index,
            archive_operation_id: Some(active.operation_id.clone()),
            target: index.target.clone(),
            owner: active.actor.clone(),
            absolute_deadline: absolute,
            required_through: required,
        },
        Some(page),
    )
}
