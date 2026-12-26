//! Deterministic V17 S28 TaskWindow state transition. Only bounded roots,
//! slot outcomes, coverage bitmap and immutable manifest references are kept
//! in Meta. Quota is charged to the existing execution budget; resource
//! release requires proven drain or terminal custody, never TTL/expiry/restart.
use super::root_admin_apply::{err, need, prior};
use meta_protocol::{
    command_model::TypedResponse,
    execution_owner_model::{self as owner_model, ExecutionOwnerBudget, ExecutionOwnerRejection},
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root_directory_model::EXECUTION_OWNER_SCOPE,
    snapshot_model::SnapshotLimits,
    state_model::{self, OperationReceipt, ReceiptBudget},
    storage_model::{CodecError, PersistedLogId},
    task_window_model::{TaskWindowCommand, TaskWindowReceipt, TaskWindowRejection},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

mod attempt;
mod custody;
mod selection;
mod transition;

pub use selection::read_window;

// Invalid selected state aborts apply. A rejected operation returns a typed result.
type Plan<T> = io::Result<Result<T, TaskWindowRejection>>;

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

pub fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &TaskWindowCommand,
    batch: &mut AtomicBatch,
    limits: super::ApplyLimits,
    snapshot: SnapshotLimits,
) -> io::Result<TypedResponse> {
    let intent = command.intent().map_err(err)?;
    let revision = applied.index;
    let op = &intent.operation_id;
    let digest = command.intent_sha256;
    let reject = |reason| TypedResponse::TaskWindowRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let Some(before) = previous else {
        return Ok(reject(TaskWindowRejection::StaleRoute));
    };
    let prev = before.index;
    let authority = match super::execution_owner_apply::authorize(
        view,
        g,
        before,
        &command.route,
        command.activation_version,
        &intent.owner,
        command.certificate_sha256,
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
                ExecutionOwnerRejection::Capacity => TaskWindowRejection::Capacity,
            }))
        }
    };
    let decision = super::archive_admission_apply::decide_selected(
        view,
        g,
        prev,
        super::archive_admission_apply::OperationIdentity {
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
    if !super::recovery_horizon::require_current(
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
    super::execution_owner_apply::require_execution_policy(
        budget,
        limits,
        snapshot,
        batch.limits(),
    )?;
    let prepared = match transition::plan_action(
        view, g, prev, revision, command, &intent, &anchor, limits,
    )? {
        Ok(value) => value,
        Err(reason) => return Ok(reject(reason)),
    };
    let root_value = prepared.root_new.encode(revision).map_err(err)?;

    let mut old_bytes = prepared
        .root_old
        .as_ref()
        .map_or(Ok(0), |raw| byte_count(&prepared.root_key, raw))?;
    let mut new_bytes = byte_count(&prepared.root_key, &root_value)?;
    let slot_write = if let Some(slot) = prepared.slot {
        let value = slot.new.encode(revision).map_err(err)?;
        if let Some(old) = &slot.old {
            old_bytes = sum(old_bytes, byte_count(&slot.key, old)?)?;
        }
        new_bytes = sum(new_bytes, byte_count(&slot.key, &value)?)?;
        Some((slot.key, slot.old, value))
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
        )
        .map_err(err)?
    else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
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
        outcome: prepared.outcome,
    };
    let receipt_value = OperationReceipt::TaskWindow(receipt.clone());
    let rb_key = state_model::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rb_revision, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rb_revision, prev)?;
    limits.require_committed_budget(&rb)?;
    let amount = match state_model::operation_receipt_storage_bytes(
        EXECUTION_OWNER_SCOPE,
        &receipt_value,
        rb.max_receipt_payload as usize,
    ) {
        Ok(value) => value,
        Err(CodecError::Bounds) => return Ok(reject(TaskWindowRejection::Capacity)),
        Err(error) => return Err(err(error)),
    };
    let Some(next_rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
    let receipt_key = state_model::receipt_key(g, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
    batch
        .compare(Family::State, &budget_key, Some(&budget_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(
            Family::State,
            &prepared.root_key,
            prepared.root_old.as_deref(),
        )
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;

    if let Some((key, old, _)) = &slot_write {
        batch
            .compare(Family::State, key, old.as_deref())
            .map_err(err)?;
    }
    batch
        .put(Family::State, &prepared.root_key, &root_value)
        .map_err(err)?;
    if let Some((key, _, value)) = &slot_write {
        batch.put(Family::State, key, value).map_err(err)?;
    }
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
        .put(
            Family::Auxiliary,
            &receipt_key,
            &receipt_value
                .encode(next_rb.max_receipt_payload as usize)
                .map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &authority.clock_key,
            &state_model::encode_clock(command.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::TaskWindow(receipt))
}

#[cfg(test)]
mod tests;
