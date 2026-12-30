//! Exact replay binds the original intent to each committed outcome.
use super::super::action::TaskWindowAction;
use super::super::codec::manifest_ref_canonical_bytes;
use super::super::command::TaskWindowIntent;
use super::super::coverage::TaskWindowCoverage;
use super::{TaskWindowReceipt, TaskWindowReceiptOutcome};
use crate::codec::CodecError;

impl TaskWindowReceipt {
    pub fn require_replay(&self, intent: &TaskWindowIntent) -> Result<(), CodecError> {
        self.validate()?;
        if self.operation_id != intent.operation_id
            || self.intent_sha256 != intent.digest()?
            || self.absolute_deadline != intent.absolute_deadline
            || self.owner != intent.owner
            || self.identity != intent.identity
        {
            return Err(CodecError::Inconsistent);
        }
        match (&self.outcome, &intent.action) {
            (
                TaskWindowReceiptOutcome::Opened {
                    owner_fence,
                    scope_fence,
                    reserved_credits,
                    slot_count,
                    plan_roster_sha256,
                    participant_set_sha256,
                    roster_manifest,
                    expected_slots,
                    expires_at,
                },
                TaskWindowAction::Open {
                    owner_fence: action_owner,
                    scope_fence: action_scope,
                    reserved_credits: action_credits,
                    slot_count: action_slots,
                    plan_roster_sha256: action_plan,
                    participant_set_sha256: action_participants,
                    roster_manifest: action_manifest,
                    expected_slots: action_expected,
                    expires_at: action_expiry,
                },
            ) if owner_fence == action_owner
                && scope_fence == action_scope
                && reserved_credits == action_credits
                && slot_count == action_slots
                && plan_roster_sha256 == action_plan
                && participant_set_sha256 == action_participants
                && roster_manifest == &manifest_ref_canonical_bytes(action_manifest)?
                && expected_slots == action_expected
                && expires_at == action_expiry =>
            {
                Ok(())
            }
            (
                TaskWindowReceiptOutcome::Reserved {
                    owner_fence,
                    slot_index,
                    task_id,
                    sink,
                    attempt_number,
                    attempt_id,
                    roster_entry_sha256,
                    credit_cost,
                },
                TaskWindowAction::Reserve {
                    owner_fence: action_owner,
                    slot_index: action_slot,
                    task_id: action_task,
                    sink: action_sink,
                    roster_entry_sha256: action_entry,
                    credit_cost: action_credit,
                    attempt_id: action_id,
                },
            ) if owner_fence == action_owner
                && slot_index == action_slot
                && task_id == action_task
                && sink == action_sink
                && attempt_number == &1
                && attempt_id == action_id
                && roster_entry_sha256 == action_entry
                && credit_cost == action_credit =>
            {
                Ok(())
            }
            (
                TaskWindowReceiptOutcome::Dispatched {
                    owner_fence,
                    slot_index,
                    attempt_number,
                    attempt_id,
                    worker_incarnation_sha256,
                    task_id,
                    plan_roster_sha256,
                    request_checksum,
                },
                TaskWindowAction::Dispatch {
                    owner_fence: action_owner,
                    slot_index: action_slot,
                    attempt_number: action_number,
                    attempt_id: action_id,
                    worker: _,
                    worker_incarnation_sha256: action_worker,
                    task_id: action_task,
                    plan_roster_sha256: action_plan,
                    request_checksum: action_request,
                },
            ) if owner_fence == action_owner
                && slot_index == action_slot
                && attempt_number == action_number
                && attempt_id == action_id
                && worker_incarnation_sha256 == action_worker
                && task_id == action_task
                && plan_roster_sha256 == action_plan
                && request_checksum == action_request =>
            {
                Ok(())
            }
            (
                TaskWindowReceiptOutcome::Completed {
                    owner_fence,
                    slot_index,
                    attempt_number,
                    attempt_id,
                    request_checksum,
                    outcome,
                    drain_state,
                    winning_attempt_number,
                    coverage,
                    output_manifest,
                    report_sha256,
                },
                TaskWindowAction::Complete {
                    owner_fence: action_owner,
                    slot_index: action_slot,
                    attempt_number: action_number,
                    attempt_id: action_id,
                    request_checksum: action_request,
                    outcome: action_outcome,
                    coverage: action_coverage,
                    drain_state: action_drain,
                    winning_attempt_number: action_winning,
                    output_manifest: action_output,
                    report_sha256: action_report,
                    ..
                },
            ) if owner_fence == action_owner
                && slot_index == action_slot
                && attempt_number == action_number
                && attempt_id == action_id
                && request_checksum == action_request
                && outcome == action_outcome
                && drain_state == action_drain
                && winning_attempt_number == action_winning
                && coverage == &TaskWindowCoverage::from_intervals(action_coverage)?
                && output_manifest
                    == &action_output
                        .as_ref()
                        .map(manifest_ref_canonical_bytes)
                        .transpose()?
                        .unwrap_or_default()
                && report_sha256 == action_report =>
            {
                Ok(())
            }
            (
                TaskWindowReceiptOutcome::Cancelled {
                    owner_fence,
                    slot_index,
                    attempt_number,
                    attempt_id,
                    request_checksum,
                    cancel_window,
                    proven_drain,
                },
                TaskWindowAction::Cancel {
                    owner_fence: action_owner,
                    slot_index: action_slot,
                    attempt_number: action_number,
                    attempt_id: action_id,
                    request_checksum: action_request,
                    cancel_window: action_window,
                    proven_drain: action_drain,
                    ..
                },
            ) if owner_fence == action_owner
                && slot_index == action_slot
                && attempt_number == action_number
                && attempt_id == action_id
                && request_checksum == action_request
                && cancel_window == action_window
                && proven_drain == action_drain =>
            {
                Ok(())
            }
            (
                TaskWindowReceiptOutcome::Replaced {
                    owner_fence,
                    slot_index,
                    superseded_attempt_number,
                    superseded_attempt_id,
                    new_attempt_number,
                    new_attempt_id,
                    credit_cost,
                },
                TaskWindowAction::Replace {
                    owner_fence: action_owner,
                    slot_index: action_slot,
                    superseded_attempt_number: action_old_number,
                    superseded_attempt_id: action_old_id,
                    new_attempt_number: action_new_number,
                    new_attempt_id: action_new_id,
                    credit_cost: action_credit,
                },
            ) if owner_fence == action_owner
                && slot_index == action_slot
                && superseded_attempt_number == action_old_number
                && superseded_attempt_id == action_old_id
                && new_attempt_number == action_new_number
                && new_attempt_id == action_new_id
                && credit_cost == action_credit =>
            {
                Ok(())
            }
            (
                TaskWindowReceiptOutcome::ClosedEmpty {
                    owner_fence,
                    opened_revision,
                },
                TaskWindowAction::CloseEmpty {
                    owner_fence: action_owner,
                    opened_revision: action_revision,
                },
            ) if owner_fence == action_owner && opened_revision == action_revision => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
}
