//! Deterministic V17 S28 TaskWindow state transition. Only bounded roots,
//! slot outcomes, coverage bitmap and immutable manifest references are kept
//! in Meta. Quota is charged to the existing execution budget; resource
//! release requires proven drain or terminal custody, never TTL/expiry/restart.
use crate::preimage::{err, need, prior};
use crate::CommittedCapacity;
use meta_protocol::{
    command::TypedResponse,
    execution::owner::{self as owner_model, ExecutionOwnerBudget, ExecutionOwnerRejection},
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::directory::EXECUTION_OWNER_SCOPE,
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
    task::window::{TaskWindowCommand, TaskWindowReceipt, TaskWindowRejection},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

use super::{selection, transition};

fn byte_count(key: &[u8], value: &[u8]) -> io::Result<u64> {
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .ok_or_else(|| err("task window byte overflow"))?,
    )
    .map_err(err)
}
fn sum(a: u64, b: u64) -> io::Result<u64> {
    a.checked_add(b)
        .ok_or_else(|| err("task window byte sum overflow"))
}

/// Window mutations and an unissued read withdrawal have identical occupancy
/// and CAS rules. Only the enclosing authority publishes its own receipt.
pub(crate) struct WindowWrite {
    prepared: transition::Prepared,
    root_value: Vec<u8>,
    slot_value: Option<Vec<u8>>,
    pub(crate) budget: ExecutionOwnerBudget,
}

impl WindowWrite {
    pub(super) fn encode(
        prepared: transition::Prepared,
        revision: u64,
        budget: ExecutionOwnerBudget,
    ) -> io::Result<Option<Self>> {
        let root_value = prepared.root_new.encode(revision).map_err(err)?;

        let mut old_bytes = prepared
            .root_old
            .as_ref()
            .map_or(Ok(0), |raw| byte_count(&prepared.root_key, raw))?;
        let mut new_bytes = byte_count(&prepared.root_key, &root_value)?;
        let slot_write = if let Some(transition::SlotWrite {
            key,
            old,
            new: Some(new),
        }) = &prepared.slot
        {
            let value = new.encode(revision).map_err(err)?;
            if let Some(old) = old {
                old_bytes = sum(old_bytes, byte_count(key, old)?)?;
            }
            new_bytes = sum(new_bytes, byte_count(key, &value)?)?;
            Some(value)
        } else {
            None
        };
        let Some(next_budget) = budget
            .apply_task_window_change(
                old_bytes,
                new_bytes,
                prepared.windows_delta,
                prepared.slots_delta,
                prepared.credits_delta,
                prepared.root_new.slots_reserved,
            )
            .map_err(err)?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            prepared,
            root_value,
            slot_value: slot_write,
            budget: next_budget,
        }))
    }

    pub(crate) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        let prepared = self.prepared;
        batch
            .compare(
                Family::State,
                &prepared.root_key,
                prepared.root_old.as_deref(),
            )
            .map_err(err)?;
        if let Some(slot) = &prepared.slot {
            batch
                .compare(Family::State, &slot.key, slot.old.as_deref())
                .map_err(err)?;
            if let Some(value) = self.slot_value {
                batch.put(Family::State, &slot.key, &value).map_err(err)?;
            }
        }
        batch
            .put(Family::State, &prepared.root_key, &self.root_value)
            .map_err(err)
    }
}

pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &TaskWindowCommand,
    batch: &mut AtomicBatch,
    capacity: CommittedCapacity,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let reject = |reason| TypedResponse::TaskWindowRejected {
        operation_id: Vec::new(),
        intent_sha256: command.intent_sha256,
        applied_revision: revision,
        reason,
    };
    let intent = match command.intent() {
        Ok(v) => v,
        Err(_) => return Ok(reject(TaskWindowRejection::Conflict)),
    };
    let op = &intent.operation_id;
    let digest = command.intent_sha256;
    let reject = |reason| TypedResponse::TaskWindowRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let snapshot = capacity;
    let Some(before) = previous else {
        return Ok(reject(TaskWindowRejection::StaleRoute));
    };
    let prev = before.index;
    let authority = match crate::execution::authorize(
        view,
        g,
        before,
        &command.route,
        command.activation_version,
        &intent.owner,
        command.certificate_sha256,
        meta_protocol::root::directory::RootActorRole::TaskWindow,
        command.enrollment_revision,
        command.observed_at,
        false,
        batch,
        snapshot.membership,
        TaskWindowCommand::REQUIRED_FEATURES,
    )
    .map_err(err)?
    {
        Ok(value) => value,
        Err(reason) => {
            return Ok(reject(match reason {
                ExecutionOwnerRejection::PermissionDenied => TaskWindowRejection::PermissionDenied,
                ExecutionOwnerRejection::StaleRoute => TaskWindowRejection::StaleRoute,
                ExecutionOwnerRejection::ClockRegression => TaskWindowRejection::ClockRegression,
                ExecutionOwnerRejection::Conflict => TaskWindowRejection::Conflict,
                ExecutionOwnerRejection::Protected => TaskWindowRejection::DrainUnproven,
                ExecutionOwnerRejection::Capacity | ExecutionOwnerRejection::TenantCapacity => {
                    TaskWindowRejection::Capacity
                }
            }))
        }
    };
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: EXECUTION_OWNER_SCOPE,
            operation: op,
            kind: ReceiptKind::TaskWindow,
            intent_sha256: digest,
        },
        command.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::TaskWindow(receipt)) => {
            receipt.require_replay(&intent).map_err(err)?;
            return Ok(TypedResponse::TaskWindow(receipt));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("exact task window receipt kind changed"))
        }
        AdmissionDecision::Conflict => return Ok(reject(TaskWindowRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(reject(TaskWindowRejection::ArchiveUnavailable))
        }
        AdmissionDecision::ProvenNewOperation => {}
    }
    if !crate::recovery::horizon::require_current(
        view,
        g,
        before,
        &command.route,
        command.observed_at,
        snapshot.membership,
        batch,
    )? {
        return Ok(reject(TaskWindowRejection::ArchiveUnavailable));
    }
    batch
        .compare(
            Family::State,
            &authority.clock_key,
            Some(&authority.clock_raw),
        )
        .map_err(err)?;

    let Some(anchor) = selection::select_anchor(
        view,
        g,
        prev,
        &intent.identity,
        intent.action.owner_fence(),
        batch,
    )?
    else {
        return Ok(reject(TaskWindowRejection::StaleOwnerFence));
    };
    let budget_key = owner_model::budget_key(g).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (budget_revision, budget) = ExecutionOwnerBudget::decode(&budget_raw).map_err(err)?;
    prior(budget_revision, prev)?;
    if crate::execution::require_execution_policy(budget, snapshot).is_err() {
        return Ok(reject(TaskWindowRejection::Capacity));
    }
    if anchor.quality_parent.is_some()
        && !super::quality::settling(&intent.action)
        && !crate::execution::quality_task_allowed(
            view,
            g,
            before,
            (snapshot, budget),
            &anchor,
            command.observed_at,
            batch,
        )?
    {
        return Ok(reject(TaskWindowRejection::PermissionDenied));
    }
    let prepared = match transition::plan_action(
        view, g, before, revision, command, &intent, &anchor, snapshot, batch,
    )? {
        Ok(value) => value,
        Err(reason) => return Ok(reject(reason)),
    };
    // The original table term and exact Worker registration share the slot's commit.
    // Resolve a previously committed operation above even after drain or replacement.
    if let Err(reason) = crate::source::worker::require_window_authority(
        view, g, before, snapshot, command, &intent, batch,
    )? {
        return Ok(reject(reason));
    }
    let Some(write) = WindowWrite::encode(prepared, revision, budget)? else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
    let next_budget = write.budget;
    let prepared = &write.prepared;
    let receipt = TaskWindowReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        owner: intent.owner,
        identity: intent.identity,
        state: prepared.root_new.state,
        coverage: prepared.root_new.coverage,
        confirmed_frontier: prepared.root_new.confirmed_frontier,
        released: prepared.root_new.released,
        credits_used: prepared.root_new.credits_used,
        slots_reserved: prepared.root_new.slots_reserved,
        outcome: prepared.outcome.clone(),
    };
    let receipt_value = OperationReceipt::TaskWindow(receipt.clone());
    let rb_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rb_revision, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rb_revision, prev)?;
    if !snapshot.admit_receipt_budget(&rb) {
        return Ok(reject(TaskWindowRejection::Capacity));
    }
    let Some((amount, receipt_bytes)) = rb
        .prepare_receipt(EXECUTION_OWNER_SCOPE, &receipt_value)
        .map_err(err)?
    else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
    let Some(next_rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
    let receipt_key = state::receipt_key(g, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
    batch
        .compare(Family::State, &budget_key, Some(&budget_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    write.stage(batch)?;
    batch
        .put(
            Family::State,
            &budget_key,
            &next_budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &rb_key,
            &next_rb.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &receipt_bytes)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &authority.clock_key,
            &state::encode_clock(command.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::TaskWindow(receipt))
}
