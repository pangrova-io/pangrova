//! Deterministic rejections and shared receipt admission for an atomic transition.
use super::super::command::WorkerCommand;
use super::super::receipt::{WorkerOutcome, WorkerReceipt, WorkerRejection};
use super::super::registry::actual_record_bytes;
use super::{WorkerInput, WorkerPlan};
use crate::codec::CodecError;
use crate::state_model;

impl WorkerPlan {
    pub(super) fn rejection(
        cmd: &WorkerCommand,
        revision: u64,
        reason: WorkerRejection,
        persist: bool,
    ) -> Self {
        Self {
            changed: None,
            retired: None,
            registration_changed: false,
            persist_receipt: persist,
            new_clock_floor: persist.then_some(cmd.observed_at),
            new_receipt_budget: None,
            new_worker_budget: None,
            receipt: WorkerReceipt {
                identity: cmd.intent.identity.clone(),
                operation_id: cmd.intent.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.intent.absolute_deadline,
                outcome: WorkerOutcome::Rejected(reason),
            },
        }
    }
}
pub(super) fn admit_plan(
    input: WorkerInput<'_>,
    cmd: &WorkerCommand,
    plan: WorkerPlan,
) -> Result<WorkerPlan, CodecError> {
    let raw = plan
        .receipt
        .encode(input.receipt_budget.max_receipt_payload as usize)?;

    admit_encoded(input, cmd, plan, &raw)
}

pub(super) fn admit_encoded(
    input: WorkerInput<'_>,
    cmd: &WorkerCommand,
    mut plan: WorkerPlan,
    raw: &[u8],
) -> Result<WorkerPlan, CodecError> {
    let bytes = actual_record_bytes(
        &state_model::receipt_key(1, &cmd.intent.scope_id, &plan.receipt.operation_id)?,
        raw,
    )?;
    match input.receipt_budget.admit_encoded_bytes(bytes)? {
        Some(budget) => {
            plan.new_receipt_budget = Some(budget);
            Ok(plan)
        }
        None => Ok(WorkerPlan {
            changed: None,
            retired: None,
            registration_changed: false,
            persist_receipt: false,
            new_clock_floor: Some(cmd.observed_at),
            new_receipt_budget: None,
            new_worker_budget: None,
            receipt: WorkerReceipt {
                outcome: WorkerOutcome::NotAdmitted,
                ..plan.receipt
            },
        }),
    }
}
