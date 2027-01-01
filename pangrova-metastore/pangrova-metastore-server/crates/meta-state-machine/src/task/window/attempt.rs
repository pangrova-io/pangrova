//! Bind a reserved attempt to a dispatch or supersede the latest attempt.
use super::Plan;
use crate::preimage::err;
use meta_protocol::task::window::{
    TaskWindowAction, TaskWindowAttempt, TaskWindowAttemptState as State, TaskWindowDispatch,
    TaskWindowReceiptOutcome as Outcome, TaskWindowRejection as Reject, TaskWindowRoot,
    TaskWindowSinkContract, TaskWindowSlot, MAX_TASK_WINDOW_ATTEMPTS,
};

/// Slot decoding checks contiguous attempt numbers starting at one. Select
/// exactly the requested generation, including earlier attempts pending drain.
pub(super) fn select(
    attempts: &mut [TaskWindowAttempt],
    number: u32,
    id: [u8; 16],
) -> Option<&mut TaskWindowAttempt> {
    let position = usize::try_from(number.checked_sub(1)?).ok()?;
    attempts
        .get_mut(position)
        .filter(|a| a.attempt_number == number && a.attempt_id == id)
}

pub(super) fn assign(
    root: &mut TaskWindowRoot,
    slot: &mut TaskWindowSlot,
    action: &TaskWindowAction,
) -> Plan<Outcome> {
    match action {
        TaskWindowAction::Dispatch {
            owner_fence,
            slot_index,
            attempt_number,
            attempt_id,
            worker,
            worker_incarnation_sha256,
            task_id,
            plan_roster_sha256,
            request_checksum,
        } => {
            if slot.task_id != *task_id || *plan_roster_sha256 != root.roster.plan_roster_sha256 {
                return Ok(Err(Reject::Conflict));
            }
            let Some(attempt) = select(&mut slot.attempts, *attempt_number, *attempt_id) else {
                return Ok(Err(Reject::StaleAttempt));
            };
            if attempt.state != State::Reserved {
                return Ok(Err(Reject::Conflict));
            }
            attempt.state = State::Dispatched;
            attempt.dispatch = Some(TaskWindowDispatch {
                worker: worker.clone(),
                worker_incarnation_sha256: *worker_incarnation_sha256,
                task_id: task_id.clone(),
                plan_roster_sha256: *plan_roster_sha256,
                request_checksum: *request_checksum,
            });
            Ok(Ok(Outcome::Dispatched {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                attempt_number: *attempt_number,
                attempt_id: *attempt_id,
                worker_incarnation_sha256: *worker_incarnation_sha256,
                task_id: task_id.clone(),
                plan_roster_sha256: *plan_roster_sha256,
                request_checksum: *request_checksum,
            }))
        }
        TaskWindowAction::Replace {
            owner_fence,
            slot_index,
            superseded_attempt_number,
            superseded_attempt_id,
            new_attempt_number,
            new_attempt_id,
            credit_cost,
        } => {
            let Some((last, earlier)) = slot.attempts.split_last_mut() else {
                return Ok(Err(Reject::StaleAttempt));
            };
            if last.attempt_number != *superseded_attempt_number
                || last.attempt_id != *superseded_attempt_id
            {
                return Ok(Err(Reject::StaleAttempt));
            }
            if earlier.len() + 1 >= MAX_TASK_WINDOW_ATTEMPTS {
                return Ok(Err(Reject::Capacity));
            }
            // Only a never-dispatched reservation can return its credit here.
            let held = match last.state {
                State::Reserved => root
                    .credits_used
                    .checked_sub(last.credit_cost)
                    .ok_or_else(|| err("task window credit underflow"))?,
                State::Dispatched | State::Unknown
                    if slot.sink == TaskWindowSinkContract::PureIdempotent =>
                {
                    root.credits_used
                }
                State::Unknown => return Ok(Err(Reject::UnknownOutcome)),
                _ => return Ok(Err(Reject::Conflict)),
            };
            let credits = held
                .checked_add(*credit_cost)
                .ok_or_else(|| err("task window credit overflow"))?;
            if credits > root.quota.reserved_credits {
                return Ok(Err(Reject::Capacity));
            }
            if last.attempt_id == *new_attempt_id
                || earlier.iter().any(|a| a.attempt_id == *new_attempt_id)
            {
                return Ok(Err(Reject::Conflict));
            }
            last.state = State::Superseded;
            last.credit_released = last.dispatch.is_none();
            last.terminal = None;
            slot.attempts.push(TaskWindowAttempt {
                attempt_number: *new_attempt_number,
                attempt_id: *new_attempt_id,
                credit_cost: *credit_cost,
                state: State::Reserved,
                credit_released: false,
                supersedes: Some((*superseded_attempt_number, *superseded_attempt_id)),
                dispatch: None,
                terminal: None,
            });
            root.credits_used = credits;
            Ok(Ok(Outcome::Replaced {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                superseded_attempt_number: *superseded_attempt_number,
                superseded_attempt_id: *superseded_attempt_id,
                new_attempt_number: *new_attempt_number,
                new_attempt_id: *new_attempt_id,
                credit_cost: *credit_cost,
            }))
        }
        _ => Err(err("unexpected task window assignment action")),
    }
}
