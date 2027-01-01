//! Encode the exact original receipt, observed state and typed failure.
use super::transport::TASK_WINDOW_REPLY_BYTES;
use crate::{
    codec::{wire_log, wire_route, wire_time},
    registry::wire_coordinator_fence,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    rpc as wire,
    storage::PersistedLogId,
    task::window::{
        manifest_ref_canonical_bytes, TaskWindowCoverage, TaskWindowOwnerFence, TaskWindowReceipt,
        TaskWindowReceiptOutcome, TaskWindowRejection, TaskWindowScopeFence, TaskWindowSnapshot,
        MAX_TASK_WINDOW_SLOTS,
    },
};
use meta_raft::replica::ReadFailure;
use prost::Message;

fn wire_owner_fence(value: TaskWindowOwnerFence) -> wire::TaskWindowOwnerFence {
    wire::TaskWindowOwnerFence {
        execution_id: value.execution_id,
        owner_id: value.owner_id,
        owner_incarnation: value.owner_incarnation,
        fencing_token: Some(value.fencing_token),
    }
}
fn wire_scope_fence(value: TaskWindowScopeFence) -> wire::TaskWindowScopeFence {
    wire::TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation,
        group_id: value.group_id,
        scope_id: value.scope_id,
        owner_epoch: Some(value.owner_epoch),
        authority_epoch: Some(value.authority_epoch),
    }
}
fn wire_intervals(
    coverage: TaskWindowCoverage,
) -> Result<Vec<wire::TaskWindowInterval>, ReadFailure> {
    Ok(coverage
        .intervals(MAX_TASK_WINDOW_SLOTS)
        .map_err(|_| ReadFailure::Unavailable)?
        .into_iter()
        .map(|interval| wire::TaskWindowInterval {
            start: Some(interval.start),
            end: Some(interval.end),
        })
        .collect())
}
fn wire_bitmap(coverage: TaskWindowCoverage) -> Vec<u8> {
    coverage.bits.to_be_bytes().to_vec()
}
pub(super) fn receipt(
    value: TaskWindowReceipt,
    check_publication: impl FnOnce() -> Result<(), ReadFailure>,
) -> Result<wire::TaskWindowMutationReceipt, ReadFailure> {
    let outcome = match value.outcome {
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
        } => wire::task_window_mutation_receipt::Outcome::Opened(wire::TaskWindowOpenedOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            scope_fence: Some(wire_scope_fence(scope_fence)),
            reserved_credits: Some(reserved_credits),
            slot_count: Some(slot_count),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            participant_set_sha256: participant_set_sha256.to_vec(),
            canonical_roster_manifest_ref: roster_manifest,
            expected_slots: Some(expected_slots),
            expires_at: Some(wire_time(expires_at)),
        }),
        TaskWindowReceiptOutcome::Reserved {
            owner_fence,
            slot_index,
            task_id,
            sink,
            attempt_number,
            attempt_id,
            roster_entry_sha256,
            credit_cost,
        } => {
            wire::task_window_mutation_receipt::Outcome::Reserved(wire::TaskWindowReservedOutcome {
                owner_fence: Some(wire_owner_fence(owner_fence)),
                slot_index: Some(slot_index),
                task_id,
                sink: sink as i32,
                attempt_number: Some(attempt_number),
                attempt_id: attempt_id.to_vec(),
                roster_entry_sha256: roster_entry_sha256.to_vec(),
                credit_cost: Some(credit_cost),
            })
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
        } => wire::task_window_mutation_receipt::Outcome::Dispatched(
            wire::TaskWindowDispatchedOutcome {
                owner_fence: Some(wire_owner_fence(owner_fence)),
                slot_index: Some(slot_index),
                attempt_number: Some(attempt_number),
                attempt_id: attempt_id.to_vec(),
                worker_incarnation_sha256: worker_incarnation_sha256.to_vec(),
                task_id,
                plan_roster_sha256: plan_roster_sha256.to_vec(),
                request_checksum: request_checksum.to_vec(),
            },
        ),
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
        } => wire::task_window_mutation_receipt::Outcome::Completed(
            wire::TaskWindowCompletedOutcome {
                owner_fence: Some(wire_owner_fence(owner_fence)),
                slot_index: Some(slot_index),
                attempt_number: Some(attempt_number),
                attempt_id: attempt_id.to_vec(),
                request_checksum: request_checksum.to_vec(),
                outcome: outcome as i32,
                coverage: wire_intervals(coverage)?,
                drain_state: drain_state as i32,
                winning_attempt_number,
                canonical_output_manifest_ref: output_manifest,
                report_sha256: report_sha256.to_vec(),
            },
        ),
        TaskWindowReceiptOutcome::Cancelled {
            owner_fence,
            slot_index,
            attempt_number,
            attempt_id,
            request_checksum,
            cancel_window,
            proven_drain,
        } => wire::task_window_mutation_receipt::Outcome::Cancelled(
            wire::TaskWindowCancelledOutcome {
                owner_fence: Some(wire_owner_fence(owner_fence)),
                slot_index: Some(slot_index),
                attempt_number: Some(attempt_number),
                attempt_id: attempt_id.to_vec(),
                request_checksum: request_checksum.to_vec(),
                cancel_window: Some(cancel_window),
                proven_drain: Some(proven_drain),
            },
        ),
        TaskWindowReceiptOutcome::ClosedEmpty {
            owner_fence,
            opened_revision,
        } => wire::task_window_mutation_receipt::Outcome::ClosedEmpty(
            wire::TaskWindowClosedEmptyOutcome {
                owner_fence: Some(wire_owner_fence(owner_fence)),
                opened_revision: Some(opened_revision),
            },
        ),
        TaskWindowReceiptOutcome::Replaced {
            owner_fence,
            slot_index,
            superseded_attempt_number,
            superseded_attempt_id,
            new_attempt_number,
            new_attempt_id,
            credit_cost,
        } => {
            wire::task_window_mutation_receipt::Outcome::Replaced(wire::TaskWindowReplacedOutcome {
                owner_fence: Some(wire_owner_fence(owner_fence)),
                slot_index: Some(slot_index),
                superseded_attempt_number: Some(superseded_attempt_number),
                superseded_attempt_id: superseded_attempt_id.to_vec(),
                new_attempt_number: Some(new_attempt_number),
                new_attempt_id: new_attempt_id.to_vec(),
                credit_cost: Some(credit_cost),
            })
        }
    };
    let wire = wire::TaskWindowMutationReceipt {
        operation_id: value.operation_id,
        intent_sha256: value.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(value.absolute_deadline)),
        applied_revision: Some(value.applied_revision),
        owner: Some(wire_coordinator_fence(value.owner)),
        execution_id: value.identity.execution_id,
        window_id: value.identity.window_id,
        window_attempt_number: Some(value.identity.attempt_number),
        state: value.state as i32,
        coverage_bitmap: wire_bitmap(value.coverage),
        confirmed_frontier: Some(value.confirmed_frontier),
        released: Some(value.released),
        credits_used: Some(value.credits_used),
        slots_reserved: Some(value.slots_reserved),
        outcome: Some(outcome),
    };
    if wire.encoded_len() + 8 > TASK_WINDOW_REPLY_BYTES {
        return Err(ReadFailure::Unavailable);
    }
    check_publication()?;
    Ok(wire)
}
pub(super) fn observation(
    route: MetaScopeRoute,
    applied: PersistedLogId,
    observed: InstantValue,
    snapshot: TaskWindowSnapshot,
) -> Result<wire::TaskWindowObservation, ReadFailure> {
    let root = snapshot.root;
    let compaction = root
        .identity
        .compaction_term()
        .map_err(|_| ReadFailure::Unavailable)?
        .is_some();
    let mut slots = Vec::with_capacity(snapshot.slots.len());
    for slot in snapshot.slots {
        let attempt = slot.attempts.last().ok_or(ReadFailure::Unavailable)?;
        let terminal = attempt.terminal.as_ref();
        let dispatch = attempt.dispatch.as_ref();
        let output_manifest = terminal
            .and_then(|terminal| terminal.output_manifest.as_ref())
            .map(manifest_ref_canonical_bytes)
            .transpose()
            .map_err(|_| ReadFailure::Unavailable)?
            .unwrap_or_default();
        slots.push(wire::TaskWindowSlotObservation {
            slot_index: Some(slot.slot_index),
            task_id: slot.task_id,
            sink: slot.sink as i32,
            attempt_number: Some(attempt.attempt_number),
            attempt_id: attempt.attempt_id.to_vec(),
            state: attempt.state as i32,
            outcome: terminal.map_or(0, |terminal| terminal.outcome as i32),
            drain_state: terminal.map_or(0, |terminal| terminal.drain_state as i32),
            winning_attempt_number: terminal.and_then(|terminal| terminal.winning_attempt_number),
            coverage_bitmap: terminal
                .map_or_else(Vec::new, |terminal| wire_bitmap(terminal.coverage)),
            worker_incarnation_sha256: dispatch.map_or_else(Vec::new, |dispatch| {
                dispatch.worker_incarnation_sha256.to_vec()
            }),
            plan_roster_sha256: dispatch
                .map_or_else(Vec::new, |dispatch| dispatch.plan_roster_sha256.to_vec()),
            request_checksum: dispatch
                .map_or_else(Vec::new, |dispatch| dispatch.request_checksum.to_vec()),
            canonical_output_manifest_ref: output_manifest,
            credit_released: Some(attempt.credit_released),
            worker: dispatch
                .filter(|_| compaction)
                .and_then(|d| d.worker.as_ref())
                .map(|endpoint| wire::TaskWindowWorker {
                    worker_id: endpoint.worker_id.clone(),
                    host: endpoint.host.clone(),
                    http_port: u32::from(endpoint.http_port),
                }),
        });
    }
    let wire = wire::TaskWindowObservation {
        route: Some(wire_route(route)),
        applied: Some(wire_log(applied)),
        observed_at: Some(wire_time(observed)),
        execution_id: root.identity.execution_id,
        window_id: root.identity.window_id,
        window_attempt_number: Some(root.identity.attempt_number),
        owner_fence: Some(wire_owner_fence(root.owner_fence)),
        state: root.state as i32,
        coverage_bitmap: wire_bitmap(root.coverage),
        confirmed_frontier: Some(root.confirmed_frontier),
        released: Some(root.released),
        credits_used: Some(root.credits_used),
        slots_reserved: Some(root.slots_reserved),
        scope_fence: Some(wire_scope_fence(root.quota.scope_fence)),
        reserved_credits: Some(root.quota.reserved_credits),
        slot_count: Some(root.quota.slot_count),
        plan_roster_sha256: root.roster.plan_roster_sha256.to_vec(),
        participant_set_sha256: root.roster.participant_set_sha256.to_vec(),
        canonical_roster_manifest_ref: manifest_ref_canonical_bytes(&root.roster.manifest)
            .map_err(|_| ReadFailure::Unavailable)?,
        expected_slots: Some(root.roster.expected_slots),
        expires_at: Some(wire_time(root.expiry)),
        slots,
        opened_revision: compaction.then_some(root.opened_revision),
    };
    if wire.encoded_len() + 8 > TASK_WINDOW_REPLY_BYTES {
        return Err(ReadFailure::Unavailable);
    }
    Ok(wire)
}
pub(super) fn unavailable(
    reason: wire::task_window_unavailable::Reason,
) -> wire::TaskWindowUnavailable {
    crate::error::task_window_reason(reason)
}
pub(super) fn rejection(value: TaskWindowRejection) -> wire::TaskWindowUnavailable {
    crate::error::task_window_rejection(value)
}
pub(super) fn failure(value: ReadFailure) -> wire::TaskWindowUnavailable {
    crate::error::task_window_unavailable(value)
}
