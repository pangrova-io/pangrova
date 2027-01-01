//! Committed outcomes and their structural validation.
use super::attempt::TaskWindowSinkContract;
use super::codec::{bound_text, read_manifest_ref_bytes, require_attempt_id, require_digest};
use super::coverage::TaskWindowCoverage;
use super::identity::{TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowScopeFence};
use super::report::{TaskWindowDrainState, TaskWindowOutcome};
use super::roster::TaskWindowState;
use super::{MAX_TASK_WINDOW_SLOTS, MAX_TASK_WINDOW_TASK_ID_CHARS};
use crate::codec::{CodecError, InstantValue};
use crate::command::opaque;
use crate::coordinator::{append_fence, CoordinatorFence};
use serde::{Deserialize, Serialize};

mod codec;
mod replay;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowRejection {
    PermissionDenied = 1,
    StaleRoute = 2,
    StaleOwnerFence = 3,
    StaleScopeFence = 4,
    ClockRegression = 5,
    Conflict = 6,
    Capacity = 7,
    DrainUnproven = 8,
    UnknownOutcome = 9,
    WindowClosed = 10,
    Expired = 11,
    ArchiveUnavailable = 12,
    StaleAttempt = 13,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowReceiptOutcome {
    Opened {
        owner_fence: TaskWindowOwnerFence,
        scope_fence: TaskWindowScopeFence,
        reserved_credits: u64,
        slot_count: u32,
        plan_roster_sha256: [u8; 32],
        participant_set_sha256: [u8; 32],
        roster_manifest: Vec<u8>,
        expected_slots: u32,
        expires_at: InstantValue,
    },
    Reserved {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        task_id: String,
        sink: TaskWindowSinkContract,
        attempt_number: u32,
        attempt_id: [u8; 16],
        roster_entry_sha256: [u8; 32],
        credit_cost: u64,
    },
    Dispatched {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        worker_incarnation_sha256: [u8; 32],
        task_id: String,
        plan_roster_sha256: [u8; 32],
        request_checksum: [u8; 32],
    },
    Completed {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        outcome: TaskWindowOutcome,
        drain_state: TaskWindowDrainState,
        winning_attempt_number: Option<u32>,
        coverage: TaskWindowCoverage,
        output_manifest: Vec<u8>,
        report_sha256: [u8; 32],
    },
    Cancelled {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        cancel_window: bool,
        proven_drain: bool,
    },
    Replaced {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        superseded_attempt_number: u32,
        superseded_attempt_id: [u8; 16],
        new_attempt_number: u32,
        new_attempt_id: [u8; 16],
        credit_cost: u64,
    },
    ClosedEmpty {
        owner_fence: TaskWindowOwnerFence,
        opened_revision: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub owner: CoordinatorFence,
    pub identity: TaskWindowIdentity,
    pub state: TaskWindowState,
    pub coverage: TaskWindowCoverage,
    pub confirmed_frontier: u32,
    pub released: bool,
    pub credits_used: u64,
    pub slots_reserved: u32,
    pub outcome: TaskWindowReceiptOutcome,
}
impl TaskWindowReceipt {
    fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        require_digest(&self.intent_sha256)?;
        self.absolute_deadline.validate_micros()?;
        append_fence(&self.owner, &mut Vec::new())?;
        self.identity.validate()?;
        if self.applied_revision == 0
            || self.confirmed_frontier > MAX_TASK_WINDOW_SLOTS
            || self.slots_reserved > MAX_TASK_WINDOW_SLOTS
        {
            return Err(CodecError::Bounds);
        }
        self.coverage.validate(MAX_TASK_WINDOW_SLOTS)?;
        match &self.outcome {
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
            } => {
                if owner_fence.execution_id != self.identity.execution_id {
                    return Err(CodecError::Inconsistent);
                }
                owner_fence.validate()?;
                scope_fence.validate()?;
                if *reserved_credits == 0
                    || *slot_count == 0
                    || *slot_count > MAX_TASK_WINDOW_SLOTS
                    || *expected_slots == 0
                    || *expected_slots > *slot_count
                {
                    return Err(CodecError::Bounds);
                }
                require_digest(plan_roster_sha256)?;
                require_digest(participant_set_sha256)?;
                read_manifest_ref_bytes(roster_manifest)?;
                expires_at.validate_micros()?;
            }
            TaskWindowReceiptOutcome::Reserved {
                owner_fence,
                slot_index,
                task_id,
                attempt_number,
                attempt_id,
                roster_entry_sha256,
                credit_cost,
                ..
            } => {
                if owner_fence.execution_id != self.identity.execution_id
                    || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                    || *credit_cost == 0
                {
                    return Err(CodecError::Bounds);
                }
                owner_fence.validate()?;
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                require_attempt_id(*attempt_id)?;
                require_digest(roster_entry_sha256)?;
            }
            TaskWindowReceiptOutcome::Dispatched {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                worker_incarnation_sha256,
                task_id,
                plan_roster_sha256,
                request_checksum,
            } => {
                if owner_fence.execution_id != self.identity.execution_id
                    || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                {
                    return Err(CodecError::Bounds);
                }
                owner_fence.validate()?;
                require_attempt_id(*attempt_id)?;
                require_digest(worker_incarnation_sha256)?;
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                require_digest(plan_roster_sha256)?;
                require_digest(request_checksum)?;
            }
            TaskWindowReceiptOutcome::Completed {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                request_checksum,
                outcome,
                winning_attempt_number,
                coverage,
                output_manifest,
                report_sha256,
                ..
            } => {
                if owner_fence.execution_id != self.identity.execution_id
                    || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                {
                    return Err(CodecError::Bounds);
                }
                owner_fence.validate()?;
                require_attempt_id(*attempt_id)?;
                require_digest(request_checksum)?;
                require_digest(report_sha256)?;
                if !coverage.contains(*slot_index) && *outcome == TaskWindowOutcome::Finished {
                    return Err(CodecError::Inconsistent);
                }
                if !output_manifest.is_empty() {
                    read_manifest_ref_bytes(output_manifest)?;
                }
                if *outcome == TaskWindowOutcome::Finished
                    && (winning_attempt_number.is_none()
                        || output_manifest.is_empty()
                        || coverage.bits == 0)
                {
                    return Err(CodecError::Inconsistent);
                }
                if *outcome != TaskWindowOutcome::Finished
                    && (winning_attempt_number.is_some() || coverage.bits != 0)
                {
                    return Err(CodecError::Inconsistent);
                }
                if *outcome == TaskWindowOutcome::Cancelled
                    || *outcome == TaskWindowOutcome::Unknown
                {
                    if !output_manifest.is_empty() {
                        return Err(CodecError::Inconsistent);
                    }
                }
            }
            TaskWindowReceiptOutcome::Cancelled {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                ..
            } => {
                if owner_fence.execution_id != self.identity.execution_id
                    || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                {
                    return Err(CodecError::Bounds);
                }
                owner_fence.validate()?;
                require_attempt_id(*attempt_id)?;
            }
            TaskWindowReceiptOutcome::ClosedEmpty {
                owner_fence,
                opened_revision,
            } => {
                owner_fence.validate()?;
                if owner_fence.execution_id != self.identity.execution_id
                    || owner_fence.owner_id != self.owner.identity.coordinator_id
                    || owner_fence.owner_incarnation != self.owner.identity.incarnation
                    || *opened_revision == 0
                    || *opened_revision >= self.applied_revision
                    || self.state != TaskWindowState::Cancelled
                    || !self.released
                    || self.coverage != TaskWindowCoverage::EMPTY
                    || self.confirmed_frontier != 0
                    || self.credits_used != 0
                    || self.slots_reserved != 0
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowReceiptOutcome::Replaced {
                owner_fence,
                slot_index,
                superseded_attempt_number,
                superseded_attempt_id,
                new_attempt_number,
                new_attempt_id,
                credit_cost,
            } => {
                if owner_fence.execution_id != self.identity.execution_id
                    || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *superseded_attempt_number == 0
                    || *new_attempt_number
                        != superseded_attempt_number
                            .checked_add(1)
                            .ok_or(CodecError::Bounds)?
                    || *credit_cost == 0
                {
                    return Err(CodecError::Bounds);
                }
                owner_fence.validate()?;
                require_attempt_id(*superseded_attempt_id)?;
                require_attempt_id(*new_attempt_id)?;
            }
        }
        Ok(())
    }
}
