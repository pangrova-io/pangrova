//! One terminal receipt retirement from selected Raft state. The pinned view
//! never performs network I/O. Non-empty roots require exact original pages
//! read with the committed transfer's current, witnessed provider authority.
use super::*;
use crate::state_machine::root_backup_read::BackupVerifyClaim;
use meta_protocol::{
    receipt_archive_model::{
        safety::FixedRetentionEvidence,
        transfer::{OriginalProviderSlotKind, ProviderAdmission},
        ArchiveLeaf,
    },
    state_model::OperationReceipt,
};
mod index;
mod selection;
pub(crate) use selection::select;

enum Transition {
    Path(Box<PathStep>),
    Local(ArchiveAction),
    Begin(BackupSlotClaim),
    Start(BackupSlotClaim, Vec<u8>),
    Confirm(BackupVerifyClaim),
}

struct PathStep {
    cut: ReceiptScopeCut,
    leaf: ArchiveLeaf,
    required: InstantValue,
}

/// Constructed only from the current Raft selection. The host cannot change
/// the actor, operation, target, or the transition it submits.
pub struct ReceiptRetirementWork {
    route: MetaScopeRoute,
    activation: u64,
    root: [u8; 32],
    policy: [u8; 32],
    owner: ArchiveAuthority,
    limits: ArchiveLimits,
    observed: InstantValue,
    applied: PersistedLogId,
    deadline: ReadDeadline,
    next: Transition,
}

impl ReceiptRetirementWork {
    pub fn route(&self) -> &MetaScopeRoute {
        &self.route
    }
    pub fn deadline(&self) -> ReadDeadline {
        self.deadline
    }
    pub fn preflight(&self) -> Option<(&BackupSlotClaim, PersistedLogId)> {
        match &self.next {
            Transition::Begin(slot) | Transition::Start(slot, _) => Some((slot, self.applied)),
            _ => None,
        }
    }
    pub fn verification(&self) -> Option<&BackupVerifyClaim> {
        if let Transition::Confirm(claim) = &self.next {
            Some(claim)
        } else {
            None
        }
    }
    pub fn retires(&self) -> bool {
        matches!(self.next, Transition::Local(ArchiveAction::Retire { .. }))
    }
    pub fn starts_upload(&self) -> bool {
        matches!(self.next, Transition::Start(_, _))
    }
    fn encode(
        &self,
        now: InstantValue,
        action: &ArchiveAction,
    ) -> Result<ArchiveControlCommand, ReadFailure> {
        ArchiveControlCommand::new(
            self.route.clone(),
            self.activation,
            now,
            self.root,
            self.policy,
            &self.owner,
            action,
            self.limits,
        )
        .map_err(|_| ReadFailure::Unavailable)
    }
    pub(crate) fn command(
        &self,
        now: InstantValue,
        observed: Option<FixedRetentionEvidence>,
    ) -> Result<ArchiveControlCommand, ReadFailure> {
        self.deadline
            .check(now, Some(self.observed))
            .map_err(|_| ReadFailure::Unavailable)?;
        let action = match (&self.next, observed) {
            (Transition::Local(action), None) => return self.encode(now, action),
            (Transition::Begin(slot), None) => ArchiveAction::Begin {
                operation_id: slot
                    .archive_operation_id
                    .clone()
                    .ok_or(ReadFailure::Unavailable)?,
                target: slot.target.clone(),
            },
            (Transition::Start(slot, _), None) => ArchiveAction::Start {
                sequence: slot.sequence,
                kind: slot.kind.archive_kind().ok_or(ReadFailure::Unavailable)?,
                absolute_deadline: slot.absolute_deadline,
            },
            (Transition::Confirm(claim), Some(retention)) => ArchiveAction::Confirm {
                sequence: claim.started.slot.sequence,
                kind: claim
                    .started
                    .slot
                    .kind
                    .archive_kind()
                    .ok_or(ReadFailure::Unavailable)?,
                original: claim.original.clone(),
                observed_sha256: claim.original.content_sha256,
                retention,
            },
            _ => return Err(ReadFailure::PermissionDenied),
        };
        self.encode(now, &action)
    }
    pub(crate) fn started(&mut self, id: PersistedLogId) -> Option<(BackupStartedClaim, Vec<u8>)> {
        if let Transition::Start(slot, body) = &mut self.next {
            Some((
                BackupStartedClaim {
                    slot: slot.clone(),
                    started_at: id,
                },
                std::mem::take(body),
            ))
        } else {
            None
        }
    }
    pub(crate) fn acknowledge(
        &self,
        now: InstantValue,
        claim: ProviderAdmission,
        original: ImmutableObjectRef,
    ) -> Result<ArchiveControlCommand, ReadFailure> {
        let Transition::Start(slot, _) = &self.next else {
            return Err(ReadFailure::PermissionDenied);
        };
        self.encode(
            now,
            &ArchiveAction::Acknowledge {
                sequence: slot.sequence,
                kind: slot.kind.archive_kind().ok_or(ReadFailure::Unavailable)?,
                claim,
                original,
            },
        )
    }
}

struct Hot {
    operation: Vec<u8>,
    receipt: OperationReceipt,
    bytes: Vec<u8>,
}

fn target(
    cut: &ReceiptScopeCut,
    kind: SlotKind,
    bytes: &[u8],
) -> io::Result<ImmutableObjectTarget> {
    let target = next_target(&cut.transfer, kind, bytes)?;
    target.validate(cut.limits.max_object_bytes).map_err(err)?;
    Ok(target)
}

fn advance(
    cut: &ReceiptScopeCut,
    route: &MetaScopeRoute,
    owner: &ArchiveAuthority,
    hot: Hot,
    absolute: InstantValue,
    required: InstantValue,
) -> io::Result<Transition> {
    let slot = |sequence, kind, target| BackupSlotClaim {
        route: route.clone(),
        sequence,
        kind,
        archive_operation_id: Some(hot.operation.clone()),
        target,
        owner: owner.clone(),
        absolute_deadline: absolute,
        required_through: required,
    };
    let Some(active) = cut.transfer.active.receipt() else {
        let sequence = cut
            .transfer
            .highwater
            .checked_add(1)
            .ok_or_else(|| err("archive sequence overflow"))?;
        return Ok(Transition::Begin(slot(
            sequence,
            OriginalProviderSlotKind::Receipt,
            target(cut, SlotKind::Receipt, &hot.bytes)?,
        )));
    };
    if active.actor != *owner || active.root_commitment != cut.root_commitment {
        return Err(err(
            "unresolved receipt transfer requires its selected owner and root",
        ));
    }
    let sequence = active.sequence;
    let SlotPhase::Verified(_, original, _) = &active.receipt.phase else {
        return slot_transition(
            &active.receipt,
            slot(
                sequence,
                OriginalProviderSlotKind::Receipt,
                active.receipt.target.clone(),
            ),
            Some(hot.bytes),
        );
    };
    let leaf = ArchiveLeaf::from_terminal_object(
        &route.scope_id,
        &hot.receipt,
        &hot.bytes,
        original,
        cut.limits,
    )
    .map_err(err)?;
    if let Some(index) = &active.index {
        if !matches!(index.phase, SlotPhase::Reserved | SlotPhase::Verified(..)) {
            // Confirm uses the preserved ACK. A lost START must remain held
            // without a speculative read or second physical upload.
            return slot_transition(
                index,
                slot(
                    sequence,
                    OriginalProviderSlotKind::Index,
                    index.target.clone(),
                ),
                None,
            );
        }
    }
    index::prepare(cut, leaf, absolute, required)
}

fn slot_transition(
    v: &TransferSlot,
    mut selected: BackupSlotClaim,
    body: Option<Vec<u8>>,
) -> io::Result<Transition> {
    if let Some(bytes) = &body {
        if v.target.size_bytes != i64::try_from(bytes.len()).map_err(err)?
            || v.target.content_sha256 != sha(bytes)
        {
            return Err(err("reserved receipt target differs from original bytes"));
        }
    }
    let required = selected.required_through;
    let absolute = selected.absolute_deadline;
    let owner = selected.owner.clone();
    match (&v.phase, &v.dispatch) {
        (SlotPhase::Reserved, ProviderDispatch::Unstarted) => Ok(Transition::Start(
            selected,
            body.ok_or_else(|| err("reserved slot has no original bytes"))?,
        )),
        (
            SlotPhase::Acknowledged(starter, original),
            ProviderDispatch::ProviderAdmitted(admission),
        ) => {
            selected.owner = starter.clone();
            selected.absolute_deadline = v
                .started_deadline
                .ok_or_else(|| err("missing START deadline"))?;
            selected.required_through = v
                .started_required_through
                .ok_or_else(|| err("missing START retention"))?;
            Ok(Transition::Confirm(BackupVerifyClaim {
                required_through: required.max(selected.required_through),
                started: BackupStartedClaim {
                    slot: selected,
                    started_at: admission.start_log,
                },
                acknowledged_at: v
                    .acknowledged_at
                    .ok_or_else(|| err("missing original receipt ACK"))?,
                original: original.clone(),
                admission: admission.clone(),
                current_owner: owner,
                absolute_deadline: absolute,
            }))
        }
        _ => Err(err("receipt START held pending original acknowledgement")),
    }
}
