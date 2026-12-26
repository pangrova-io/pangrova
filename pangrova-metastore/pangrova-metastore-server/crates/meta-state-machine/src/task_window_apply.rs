//! Deterministic V17 S28 TaskWindow state transition. Only bounded roots,
//! slot outcomes, coverage bitmap and immutable manifest references are kept
//! in Meta. Quota is charged to the existing execution budget; resource
//! release requires proven drain or terminal custody, never TTL/expiry/restart.
use std::io;
use meta_protocol::{
    command_model::TypedResponse,
    execution_owner_model::{self as owner_model, ExecutionOwnerBudget, ExecutionOwnerRejection},
    receipt_archive_model::{retention::AdmissionDecision, ReceiptKind},
    root_directory_model::EXECUTION_OWNER_SCOPE,
    snapshot_model::SnapshotLimits,
    state_model::{self, AnchorState, OperationReceipt, ReceiptBudget},
    storage_model::{CodecError, PersistedLogId},
    task_window_model::{
        self, completion_report_digest, manifest_ref_canonical_bytes, task_window_root_key,
        task_window_slot_key, task_window_slots_range, TaskWindowAction,
        TaskWindowAttempt, TaskWindowAttemptState, TaskWindowAttemptTerminal, TaskWindowCommand,
        TaskWindowCoverage, TaskWindowDispatch, TaskWindowDrainState, TaskWindowIdentity,
        TaskWindowIntent, TaskWindowOutcome, TaskWindowOwnerFence, TaskWindowQuotaEnvelope,
        TaskWindowReceipt, TaskWindowReceiptOutcome, TaskWindowRejection, TaskWindowRoot,
        TaskWindowRosterRoot, TaskWindowScopeFence, TaskWindowSinkContract, TaskWindowSlot,
        TaskWindowSnapshot, TaskWindowState,
    },
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use super::root_admin_apply::{err, need, prior};

struct LoadedWindow {
    root_key: Vec<u8>,
    root_raw: Vec<u8>,
    snapshot: TaskWindowSnapshot,
    // Only the slot being overwritten needs an exact compare-and-set preimage.
    slot_preimage: Option<(Vec<u8>, Vec<u8>)>,
}

struct Prepared {
    root_key: Vec<u8>,
    root_old: Option<Vec<u8>>,
    root_new: TaskWindowRoot,
    slot_key: Option<Vec<u8>>,
    slot_old: Option<Vec<u8>>,
    slot_new: Option<TaskWindowSlot>,
    outcome: TaskWindowReceiptOutcome,
    windows_delta: i64,
    slots_delta: i64,
    credits_delta: i64,
}

fn byte_count(key: &[u8], value: &[u8]) -> io::Result<u64> {
    u64::try_from(key.len().checked_add(value.len()).ok_or_else(|| err("task window byte overflow"))?).map_err(err)
}
fn sum(a: u64, b: u64) -> io::Result<u64> {
    a.checked_add(b).ok_or_else(|| err("task window byte sum overflow"))
}
fn delta(value: u64) -> io::Result<i64> {
    i64::try_from(value).map_err(|_| err("task window quota delta overflow"))
}

fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Read the canonical root and its entire bounded slot range on one pinned
/// generation. Authorization, the applied cut and view lifetime belong to Raft.
pub fn read_window(
    view: &ReadView<'_>,
    generation: u64,
    identity: &TaskWindowIdentity,
    applied: u64,
    scan_records: usize,
    scan_bytes: usize,
) -> io::Result<Option<TaskWindowSnapshot>> {
    Ok(load_window(view, generation, identity, applied, scan_records, scan_bytes, None)?
        .map(|window| window.snapshot))
}

fn load_window(
    view: &ReadView<'_>,
    generation: u64,
    identity: &TaskWindowIdentity,
    applied: u64,
    scan_records: usize,
    scan_bytes: usize,
    update_slot: Option<u32>,
) -> io::Result<Option<LoadedWindow>> {
    let root_key = task_window_root_key(generation, identity).map_err(err)?;
    let (lo, hi) = task_window_slots_range(generation, identity).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let Some(root_raw) = view.read(Family::State, &root_key).map_err(err)? else {
        // A missing root is not an empty window if an orphan slot remains.
        let page = cursor.next_page(scan_records.min(1), scan_bytes).map_err(err)?;
        if !page.records.is_empty() {
            return Err(corrupt("task window slot without a root"));
        }
        if page.has_more {
            return Err(err("task window slot range made no progress"));
        }
        return Ok(None);
    };
    let (root_revision, root) = TaskWindowRoot::decode(&root_raw)
        .map_err(|_| corrupt("invalid task window root"))?;
    if root_revision > applied || root.identity != *identity {
        return Err(corrupt("task window root identity/revision mismatch"));
    }

    // Root decoding bounds slots_reserved by the committed roster and the
    // protocol maximum. Read at most one excess row to prove exact closure.
    let count = root.slots_reserved as usize;
    let mut slots = Vec::with_capacity(count);
    let mut slot_preimage = None;
    loop {
        let page = cursor
            .next_page(scan_records.min(count - slots.len() + 1), scan_bytes)
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("task window slot range made no progress"));
        }
        for row in page.records {
            if slots.len() == count {
                return Err(corrupt("task window contains more slots than reserved"));
            }
            let (revision, slot) = TaskWindowSlot::decode(&row.value)
                .map_err(|_| corrupt("invalid task window slot"))?;
            // Every slot transition writes the root in the same atomic batch.
            if revision < root.opened_revision || revision > root_revision
                || slot.identity != *identity
                || task_window_slot_key(generation, identity, slot.slot_index).map_err(err)? != row.key
            {
                return Err(corrupt("task window slot key/identity/revision mismatch"));
            }
            if update_slot == Some(slot.slot_index) {
                slot_preimage = Some((row.key, row.value));
            }
            slots.push(slot);
        }
        if !page.has_more {
            break;
        }
    }
    slots.sort_by_key(|slot| slot.slot_index);
    let snapshot = TaskWindowSnapshot { root, slots, root_revision };
    snapshot.validate().map_err(|_| corrupt("task window root/slot closure mismatch"))?;
    Ok(Some(LoadedWindow { root_key, root_raw, snapshot, slot_preimage }))
}

#[allow(clippy::too_many_arguments)]
fn plan_action(
    view: &ReadView<'_>,
    g: u64,
    previous: u64,
    revision: u64,
    command: &TaskWindowCommand,
    intent: &TaskWindowIntent,
    anchor: &AnchorState,
    limits: super::ApplyLimits,
) -> io::Result<Result<Prepared, TaskWindowRejection>> {
    let identity = &intent.identity;
    let owner_fence = intent.action.owner_fence();
    let anchor_fence = TaskWindowOwnerFence::from_anchor(anchor).map_err(err)?;
    // The enrolled Coordinator proves who is calling. A copy of another
    // process's exact anchor fence does not convey its execution ownership.
    if owner_fence != &anchor_fence
        || anchor_fence.owner_id != intent.owner.identity.coordinator_id
        || anchor_fence.owner_incarnation != intent.owner.identity.incarnation
    {
        return Ok(Err(TaskWindowRejection::StaleOwnerFence));
    }
    let anchor_live = command.observed_at < anchor.anchor.expires_at;
    let current_scope = TaskWindowScopeFence::from_route(&command.route).map_err(err)?;
    let update_slot = match &intent.action {
        TaskWindowAction::Dispatch { slot_index, .. }
        | TaskWindowAction::Complete { slot_index, .. }
        | TaskWindowAction::Cancel { slot_index, .. }
        | TaskWindowAction::Replace { slot_index, .. } => Some(*slot_index),
        TaskWindowAction::Open { .. } | TaskWindowAction::Reserve { .. } => None,
    };
    let loaded = load_window(view, g, identity, previous, limits.scan_records, limits.scan_bytes, update_slot)?;
    match &intent.action {
        TaskWindowAction::Open {
            scope_fence, reserved_credits, slot_count, plan_roster_sha256, participant_set_sha256,
            roster_manifest, expected_slots, expires_at, ..
        } => {
            if !anchor_live { return Ok(Err(TaskWindowRejection::Expired)); }
            if scope_fence != &current_scope { return Ok(Err(TaskWindowRejection::StaleScopeFence)); }
            if *expires_at <= command.observed_at { return Ok(Err(TaskWindowRejection::Expired)); }
            if loaded.is_some() { return Ok(Err(TaskWindowRejection::Conflict)); }
            let quota = TaskWindowQuotaEnvelope {
                reserved_credits: *reserved_credits,
                slot_count: *slot_count,
                scope_fence: scope_fence.clone(),
            };
            let roster = TaskWindowRosterRoot {
                plan_roster_sha256: *plan_roster_sha256,
                participant_set_sha256: *participant_set_sha256,
                manifest: roster_manifest.clone(),
                expected_slots: *expected_slots,
            };
            let root = TaskWindowRoot {
                identity: identity.clone(),
                owner_fence: owner_fence.clone(),
                quota: quota.clone(),
                roster: roster.clone(),
                expiry: *expires_at,
                state: TaskWindowState::Open,
                coverage: TaskWindowCoverage::EMPTY,
                confirmed_frontier: 0,
                slots_reserved: 0,
                credits_used: 0,
                released: false,
                opened_revision: revision,
            };
            root.validate_with_slots(&[]).map_err(err)?;
            let outcome = TaskWindowReceiptOutcome::Opened {
                owner_fence: owner_fence.clone(),
                scope_fence: scope_fence.clone(),
                reserved_credits: *reserved_credits,
                slot_count: *slot_count,
                plan_roster_sha256: *plan_roster_sha256,
                participant_set_sha256: *participant_set_sha256,
                roster_manifest: manifest_ref_canonical_bytes(roster_manifest).map_err(err)?,
                expected_slots: *expected_slots,
                expires_at: *expires_at,
            };
            Ok(Ok(Prepared {
                root_key: task_window_root_key(g, identity).map_err(err)?,
                root_old: None,
                root_new: root,
                slot_key: None,
                slot_old: None,
                slot_new: None,
                outcome,
                windows_delta: 1,
                slots_delta: delta(u64::from(*slot_count))?,
                credits_delta: delta(*reserved_credits)?,
            }))
        }
        action => {
            let Some(window) = loaded else { return Ok(Err(TaskWindowRejection::StaleRoute)); };
            let loaded = &window.snapshot;
            if loaded.root.owner_fence != *owner_fence { return Ok(Err(TaskWindowRejection::StaleOwnerFence)); }
            if loaded.root.quota.scope_fence != current_scope { return Ok(Err(TaskWindowRejection::StaleScopeFence)); }
            if !matches!(action, TaskWindowAction::Complete { .. } | TaskWindowAction::Cancel { .. }) {
                if !anchor_live { return Ok(Err(TaskWindowRejection::Expired)); }
                if command.observed_at >= loaded.root.expiry { return Ok(Err(TaskWindowRejection::Expired)); }
            }
            plan_existing(g, intent, window, action)
        }
    }
}

fn plan_existing(
    g: u64,
    intent: &TaskWindowIntent,
    window: LoadedWindow,
    action: &TaskWindowAction,
) -> io::Result<Result<Prepared, TaskWindowRejection>> {
    let identity = &intent.identity;
    let owner_fence = action.owner_fence();
    let LoadedWindow { root_key, root_raw, snapshot: mut loaded, slot_preimage } = window;
    match action {
        TaskWindowAction::Reserve { slot_index, task_id, sink, roster_entry_sha256, credit_cost, attempt_id, .. } => {
            if loaded.root.state != TaskWindowState::Open { return Ok(Err(TaskWindowRejection::WindowClosed)); }
            if *slot_index >= loaded.root.roster.expected_slots { return Ok(Err(TaskWindowRejection::Conflict)); }
            let slot_key = task_window_slot_key(g, identity, *slot_index).map_err(err)?;
            if loaded.slots.iter().any(|slot| slot.slot_index == *slot_index) {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            if loaded.root.slots_reserved >= loaded.root.roster.expected_slots { return Ok(Err(TaskWindowRejection::Capacity)); }
            let next_credits = loaded.root.credits_used.checked_add(*credit_cost).ok_or_else(|| err("task window credit overflow"))?;
            if next_credits > loaded.root.quota.reserved_credits { return Ok(Err(TaskWindowRejection::Capacity)); }
            let slot = TaskWindowSlot {
                identity: identity.clone(),
                slot_index: *slot_index,
                task_id: task_id.clone(),
                sink: *sink,
                roster_entry_sha256: *roster_entry_sha256,
                attempts: vec![TaskWindowAttempt {
                    attempt_number: 1,
                    attempt_id: *attempt_id,
                    credit_cost: *credit_cost,
                    state: TaskWindowAttemptState::Reserved,
                    credit_released: false,
                    supersedes: None,
                    dispatch: None,
                    terminal: None,
                }],
            };
            slot.validate().map_err(err)?;
            let mut slots = loaded.slots;
            slots.push(slot.clone());
            let mut root_new = loaded.root.clone();
            root_new.slots_reserved = root_new.slots_reserved.checked_add(1).ok_or_else(|| err("task window slot count overflow"))?;
            root_new.credits_used = next_credits;
            root_new.validate_with_slots(&slots).map_err(err)?;
            let outcome = TaskWindowReceiptOutcome::Reserved {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                task_id: task_id.clone(),
                sink: *sink,
                attempt_number: 1,
                attempt_id: *attempt_id,
                roster_entry_sha256: *roster_entry_sha256,
                credit_cost: *credit_cost,
            };
            Ok(Ok(Prepared {
                root_key,
                root_old: Some(root_raw),
                root_new,
                slot_key: Some(slot_key),
                slot_old: None,
                slot_new: Some(slot),
                outcome,
                windows_delta: 0,
                slots_delta: 0,
                credits_delta: 0,
            }))
        }
        TaskWindowAction::Dispatch {
            slot_index, attempt_number, attempt_id, worker_incarnation_sha256, task_id,
            plan_roster_sha256, request_checksum, ..
        } => {
            if loaded.root.state != TaskWindowState::Open { return Ok(Err(TaskWindowRejection::WindowClosed)); }
            let Some(current) = loaded.slots.iter_mut().find(|slot| slot.slot_index == *slot_index) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            if current.task_id != *task_id || *plan_roster_sha256 != loaded.root.roster.plan_roster_sha256 {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            let Some(attempt) = current.attempts.iter().find(|a| a.attempt_number == *attempt_number) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            if attempt.attempt_id != *attempt_id { return Ok(Err(TaskWindowRejection::StaleAttempt)); }
            if attempt.state != TaskWindowAttemptState::Reserved { return Ok(Err(TaskWindowRejection::Conflict)); }
            let mut slot = current.clone();
            let target = slot.attempts.iter_mut().find(|a| a.attempt_number == *attempt_number).ok_or_else(|| err("task window attempt disappeared"))?;
            target.state = TaskWindowAttemptState::Dispatched;
            target.dispatch = Some(TaskWindowDispatch {
                worker_incarnation_sha256: *worker_incarnation_sha256,
                task_id: task_id.clone(),
                plan_roster_sha256: *plan_roster_sha256,
                request_checksum: *request_checksum,
            });
            slot.validate().map_err(err)?;
            *current = slot.clone();
            let (slot_key, slot_old) = slot_preimage.ok_or_else(|| err("task window selected slot disappeared"))?;
            let root_new = loaded.root.clone();
            root_new.validate_with_slots(&loaded.slots).map_err(err)?;
            let outcome = TaskWindowReceiptOutcome::Dispatched {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                attempt_number: *attempt_number,
                attempt_id: *attempt_id,
                worker_incarnation_sha256: *worker_incarnation_sha256,
                task_id: task_id.clone(),
                plan_roster_sha256: *plan_roster_sha256,
                request_checksum: *request_checksum,
            };
            Ok(Ok(Prepared {
                root_key,
                root_old: Some(root_raw),
                root_new,
                slot_key: Some(slot_key),
                slot_old: Some(slot_old),
                slot_new: Some(slot),
                outcome,
                windows_delta: 0,
                slots_delta: 0,
                credits_delta: 0,
            }))
        }
        TaskWindowAction::Complete {
            slot_index, attempt_number, attempt_id, request_checksum, outcome, coverage,
            drain_state, winning_attempt_number, output_manifest, report_sha256, ..
        } => {
            if loaded.root.state != TaskWindowState::Open { return Ok(Err(TaskWindowRejection::WindowClosed)); }
            let expected_slots = loaded.root.roster.expected_slots;
            let Some(current) = loaded.slots.iter_mut().find(|slot| slot.slot_index == *slot_index) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            let Some(attempt) = current.attempts.iter().find(|a| a.attempt_number == *attempt_number) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            if attempt.attempt_id != *attempt_id { return Ok(Err(TaskWindowRejection::StaleAttempt)); }
            match attempt.state {
                TaskWindowAttemptState::Dispatched => {}
                TaskWindowAttemptState::Unknown => return Ok(Err(TaskWindowRejection::UnknownOutcome)),
                _ => return Ok(Err(TaskWindowRejection::Conflict)),
            }
            let dispatch = attempt.dispatch.as_ref().ok_or_else(|| err("dispatched attempt lacks dispatch binding"))?;
            if dispatch.request_checksum != *request_checksum { return Ok(Err(TaskWindowRejection::Conflict)); }
            let claim = TaskWindowCoverage::from_intervals(coverage).map_err(err)?;
            if claim.validate(expected_slots).is_err() { return Ok(Err(TaskWindowRejection::Conflict)); }
            if *outcome == TaskWindowOutcome::Finished
                && !claim.contains(*slot_index)
            { return Ok(Err(TaskWindowRejection::Conflict)); }
            if *outcome == TaskWindowOutcome::Finished && *winning_attempt_number != Some(*attempt_number) {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            if *outcome != TaskWindowOutcome::Finished && claim.bits != 0 {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            let terminal = TaskWindowAttemptTerminal {
                outcome: *outcome,
                drain_state: *drain_state,
                winning_attempt_number: *winning_attempt_number,
                coverage: claim,
                output_manifest: output_manifest.clone(),
                report_sha256: *report_sha256,
            };
            let expected_report = completion_report_digest(
                identity, *slot_index, *attempt_number, *attempt_id, *request_checksum,
                &current.task_id, &terminal,
            ).map_err(err)?;
            if expected_report != *report_sha256 { return Ok(Err(TaskWindowRejection::Conflict)); }
            terminal.validate().map_err(err)?;
            let new_coverage = if *outcome == TaskWindowOutcome::Finished {
                match loaded.root.coverage.union_checked(claim) {
                    Ok(value) => value,
                    Err(_) => return Ok(Err(TaskWindowRejection::Conflict)),
                }
            } else {
                loaded.root.coverage
            };
            let mut root_new = loaded.root.clone();
            root_new.coverage = new_coverage;
            root_new.confirmed_frontier = new_coverage.frontier(expected_slots);
            if root_new.confirmed_frontier == expected_slots { root_new.state = TaskWindowState::Complete; }
            let mut slot = current.clone();
            let target = slot.attempts.iter_mut().find(|a| a.attempt_number == *attempt_number).ok_or_else(|| err("task window attempt disappeared"))?;
            target.terminal = Some(terminal);
            if *outcome == TaskWindowOutcome::Unknown {
                target.state = TaskWindowAttemptState::Unknown;
                target.credit_released = false;
            } else {
                target.state = TaskWindowAttemptState::Completed;
                target.credit_released = *drain_state == TaskWindowDrainState::Drained;
                if target.credit_released {
                    root_new.credits_used = root_new.credits_used.checked_sub(target.credit_cost).ok_or_else(|| err("task window credit underflow"))?;
                }
            }
            slot.validate().map_err(err)?;
            *current = slot.clone();
            let (slot_key, slot_old) = slot_preimage.ok_or_else(|| err("task window selected slot disappeared"))?;
            let all_custody = loaded.slots.iter().all(|s| s.attempts.iter().all(|a| a.is_custody()));
            if root_new.state == TaskWindowState::Complete {
                root_new.released = all_custody;
            }
            root_new.validate_with_slots(&loaded.slots).map_err(err)?;
            let released_now = root_new.released && !loaded.root.released;
            let outcome_receipt = TaskWindowReceiptOutcome::Completed {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                attempt_number: *attempt_number,
                attempt_id: *attempt_id,
                request_checksum: *request_checksum,
                outcome: *outcome,
                drain_state: *drain_state,
                winning_attempt_number: *winning_attempt_number,
                coverage: claim,
                output_manifest: output_manifest.as_ref().map(manifest_ref_canonical_bytes).transpose().map_err(err)?.unwrap_or_default(),
                report_sha256: *report_sha256,
            };
            Ok(Ok(Prepared {
                root_key,
                root_old: Some(root_raw),
                root_new: root_new.clone(),
                slot_key: Some(slot_key),
                slot_old: Some(slot_old),
                slot_new: Some(slot),
                outcome: outcome_receipt,
                windows_delta: if released_now { -1 } else { 0 },
                slots_delta: if released_now { -delta(u64::from(root_new.quota.slot_count))? } else { 0 },
                credits_delta: if released_now { -delta(root_new.quota.reserved_credits)? } else { 0 },
            }))
        }
        TaskWindowAction::Cancel {
            slot_index, attempt_number, attempt_id, request_checksum, cancel_window,
            proven_drain, drain_proof_sha256, ..
        } => {
            if loaded.root.state == TaskWindowState::Cancelled { return Ok(Err(TaskWindowRejection::WindowClosed)); }
            if *cancel_window && loaded.root.state == TaskWindowState::Complete {
                return Ok(Err(TaskWindowRejection::WindowClosed));
            }
            let Some(current) = loaded.slots.iter_mut().find(|slot| slot.slot_index == *slot_index) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            let Some(attempt) = current.attempts.iter().find(|a| a.attempt_number == *attempt_number) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            if attempt.attempt_id != *attempt_id { return Ok(Err(TaskWindowRejection::StaleAttempt)); }
            let mut slot = current.clone();
            let target = slot.attempts.iter_mut().find(|a| a.attempt_number == *attempt_number).ok_or_else(|| err("task window attempt disappeared"))?;
            let mut root_new = loaded.root.clone();
            match attempt.state {
                TaskWindowAttemptState::Reserved => {
                    if *request_checksum != [0; 32] { return Ok(Err(TaskWindowRejection::Conflict)); }
                    target.state = TaskWindowAttemptState::Cancelled;
                    target.terminal = Some(TaskWindowAttemptTerminal {
                        outcome: TaskWindowOutcome::Cancelled,
                        drain_state: TaskWindowDrainState::Drained,
                        winning_attempt_number: None,
                        coverage: TaskWindowCoverage::EMPTY,
                        output_manifest: None,
                        report_sha256: [0; 32],
                    });
                    target.credit_released = true;
                    root_new.credits_used = root_new.credits_used.checked_sub(target.credit_cost).ok_or_else(|| err("task window credit underflow"))?;
                }
                TaskWindowAttemptState::Dispatched | TaskWindowAttemptState::Superseded => {
                    if attempt.state == TaskWindowAttemptState::Superseded && attempt.credit_released {
                        return Ok(Err(TaskWindowRejection::Conflict));
                    }
                    let Some(dispatch) = attempt.dispatch.as_ref() else {
                        return Ok(Err(TaskWindowRejection::Conflict));
                    };
                    if dispatch.request_checksum != *request_checksum { return Ok(Err(TaskWindowRejection::Conflict)); }
                    if !*proven_drain || drain_proof_sha256.is_none() { return Ok(Err(TaskWindowRejection::DrainUnproven)); }
                    if attempt.state == TaskWindowAttemptState::Dispatched {
                        target.state = TaskWindowAttemptState::Cancelled;
                    }
                    target.terminal = Some(TaskWindowAttemptTerminal {
                        outcome: TaskWindowOutcome::Cancelled,
                        drain_state: TaskWindowDrainState::Drained,
                        winning_attempt_number: None,
                        coverage: TaskWindowCoverage::EMPTY,
                        output_manifest: None,
                        report_sha256: [0; 32],
                    });
                    target.credit_released = true;
                    root_new.credits_used = root_new.credits_used.checked_sub(target.credit_cost).ok_or_else(|| err("task window credit underflow"))?;
                }
                TaskWindowAttemptState::Completed => {
                    if attempt.credit_released { return Ok(Err(TaskWindowRejection::Conflict)); }
                    let dispatch = attempt.dispatch.as_ref().ok_or_else(|| err("completed attempt lacks dispatch binding"))?;
                    if dispatch.request_checksum != *request_checksum { return Ok(Err(TaskWindowRejection::Conflict)); }
                    if !*proven_drain || drain_proof_sha256.is_none() { return Ok(Err(TaskWindowRejection::DrainUnproven)); }
                    if let Some(terminal) = target.terminal.as_mut() { terminal.drain_state = TaskWindowDrainState::Drained; }
                    target.credit_released = true;
                    root_new.credits_used = root_new.credits_used.checked_sub(target.credit_cost).ok_or_else(|| err("task window credit underflow"))?;
                }
                TaskWindowAttemptState::Unknown => return Ok(Err(TaskWindowRejection::UnknownOutcome)),
                TaskWindowAttemptState::Cancelled => return Ok(Err(TaskWindowRejection::Conflict)),
            }
            slot.validate().map_err(err)?;
            *current = slot.clone();
            let (slot_key, slot_old) = slot_preimage.ok_or_else(|| err("task window selected slot disappeared"))?;
            let all_custody = loaded.slots.iter().all(|s| s.attempts.iter().all(|a| a.is_custody()));
            if *cancel_window {
                if !all_custody { return Ok(Err(TaskWindowRejection::DrainUnproven)); }
                root_new.state = TaskWindowState::Cancelled;
                root_new.released = true;
            } else if root_new.state == TaskWindowState::Complete {
                root_new.released = all_custody;
            }
            root_new.validate_with_slots(&loaded.slots).map_err(err)?;
            let released_now = root_new.released && !loaded.root.released;
            let outcome_receipt = TaskWindowReceiptOutcome::Cancelled {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                attempt_number: *attempt_number,
                attempt_id: *attempt_id,
                request_checksum: *request_checksum,
                cancel_window: *cancel_window,
                proven_drain: *proven_drain,
            };
            Ok(Ok(Prepared {
                root_key,
                root_old: Some(root_raw),
                root_new: root_new.clone(),
                slot_key: Some(slot_key),
                slot_old: Some(slot_old),
                slot_new: Some(slot),
                outcome: outcome_receipt,
                windows_delta: if released_now { -1 } else { 0 },
                slots_delta: if released_now { -delta(u64::from(root_new.quota.slot_count))? } else { 0 },
                credits_delta: if released_now { -delta(root_new.quota.reserved_credits)? } else { 0 },
            }))
        }
        TaskWindowAction::Replace {
            slot_index, superseded_attempt_number, superseded_attempt_id, new_attempt_number,
            new_attempt_id, credit_cost, ..
        } => {
            if loaded.root.state != TaskWindowState::Open { return Ok(Err(TaskWindowRejection::WindowClosed)); }
            let Some(current) = loaded.slots.iter_mut().find(|slot| slot.slot_index == *slot_index) else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            let Some(last) = current.attempts.last() else { return Ok(Err(TaskWindowRejection::StaleAttempt)); };
            if last.attempt_number != *superseded_attempt_number || last.attempt_id != *superseded_attempt_id {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            }
            if current.attempts.len() >= task_window_model::MAX_TASK_WINDOW_ATTEMPTS {
                return Ok(Err(TaskWindowRejection::Capacity));
            }
            let replace_allowed = match last.state {
                TaskWindowAttemptState::Reserved => true,
                TaskWindowAttemptState::Dispatched => current.sink == TaskWindowSinkContract::PureIdempotent,
                TaskWindowAttemptState::Unknown if current.sink == TaskWindowSinkContract::PureIdempotent => true,
                TaskWindowAttemptState::Unknown => return Ok(Err(TaskWindowRejection::UnknownOutcome)),
                _ => false,
            };
            if !replace_allowed { return Ok(Err(TaskWindowRejection::Conflict)); }
            let mut root_new = loaded.root.clone();
            let mut new_credits = root_new.credits_used;
            if last.state == TaskWindowAttemptState::Reserved {
                new_credits = new_credits.checked_sub(last.credit_cost).ok_or_else(|| err("task window credit underflow"))?;
            }
            new_credits = new_credits.checked_add(*credit_cost).ok_or_else(|| err("task window credit overflow"))?;
            if new_credits > root_new.quota.reserved_credits { return Ok(Err(TaskWindowRejection::Capacity)); }
            if current.attempts.iter().any(|a| a.attempt_id == *new_attempt_id) { return Ok(Err(TaskWindowRejection::Conflict)); }
            let mut slot = current.clone();
            let previous = slot.attempts.last_mut().ok_or_else(|| err("task window attempt disappeared"))?;
            previous.state = TaskWindowAttemptState::Superseded;
            if previous.dispatch.is_none() {
                previous.state = TaskWindowAttemptState::Superseded;
                previous.credit_released = true;
                previous.terminal = None;
            } else {
                previous.credit_released = false;
                previous.terminal = None;
            }
            slot.attempts.push(TaskWindowAttempt {
                attempt_number: *new_attempt_number,
                attempt_id: *new_attempt_id,
                credit_cost: *credit_cost,
                state: TaskWindowAttemptState::Reserved,
                credit_released: false,
                supersedes: Some((*superseded_attempt_number, *superseded_attempt_id)),
                dispatch: None,
                terminal: None,
            });
            root_new.credits_used = new_credits;
            slot.validate().map_err(err)?;
            *current = slot.clone();
            let (slot_key, slot_old) = slot_preimage.ok_or_else(|| err("task window selected slot disappeared"))?;
            root_new.validate_with_slots(&loaded.slots).map_err(err)?;
            let outcome = TaskWindowReceiptOutcome::Replaced {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                superseded_attempt_number: *superseded_attempt_number,
                superseded_attempt_id: *superseded_attempt_id,
                new_attempt_number: *new_attempt_number,
                new_attempt_id: *new_attempt_id,
                credit_cost: *credit_cost,
            };
            Ok(Ok(Prepared {
                root_key,
                root_old: Some(root_raw),
                root_new,
                slot_key: Some(slot_key),
                slot_old: Some(slot_old),
                slot_new: Some(slot),
                outcome,
                windows_delta: 0,
                slots_delta: 0,
                credits_delta: 0,
            }))
        }
        TaskWindowAction::Open { .. } => Err(err("open action reached existing window planner")),
    }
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
        operation_id: op.clone(), intent_sha256: digest, applied_revision: revision, reason,
    };
    let Some(before) = previous else { return Ok(reject(TaskWindowRejection::StaleRoute)); };
    let prev = before.index;
    let authority = match super::execution_owner_apply::authorize(
        view, g, before, &command.route, command.activation_version, &intent.owner,
        command.certificate_sha256, command.enrollment_revision, command.observed_at, false,
        batch, snapshot.membership, TaskWindowCommand::REQUIRED_FEATURES,
    ).map_err(err)? {
        Ok(value) => value,
        Err(reason) => return Ok(reject(match reason {
            ExecutionOwnerRejection::PermissionDenied => TaskWindowRejection::PermissionDenied,
            ExecutionOwnerRejection::StaleRoute => TaskWindowRejection::StaleRoute,
            ExecutionOwnerRejection::ClockRegression => TaskWindowRejection::ClockRegression,
            ExecutionOwnerRejection::Conflict => TaskWindowRejection::Conflict,
            ExecutionOwnerRejection::Protected => TaskWindowRejection::DrainUnproven,
            ExecutionOwnerRejection::Capacity => TaskWindowRejection::Capacity,
        })),
    };
    let decision = super::archive_admission_apply::decide_selected(
        view, g, prev,
        super::archive_admission_apply::OperationIdentity {
            scope: EXECUTION_OWNER_SCOPE, operation: op, kind: ReceiptKind::TaskWindow, intent_sha256: digest,
        },
        command.archive_evidence.as_ref(), Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::TaskWindow(receipt)) => {
            receipt.require_replay(&intent).map_err(err)?;
            return Ok(TypedResponse::TaskWindow(receipt));
        }
        AdmissionDecision::ExactReplay(_) => return Err(err("exact task window receipt kind changed")),
        AdmissionDecision::Conflict => return Ok(reject(TaskWindowRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => return Ok(reject(TaskWindowRejection::ArchiveUnavailable)),
        AdmissionDecision::ProvenNewOperation => {}
    }
    if !super::recovery_horizon::require_current(view, g, before, &command.route, command.observed_at, snapshot.membership, batch)? {
        return Ok(reject(TaskWindowRejection::ArchiveUnavailable));
    }
    batch.compare(Family::State, &authority.clock_key, Some(&authority.clock_raw)).map_err(err)?;
    let anchor_key = state_model::authoritative_anchor_key(g, &intent.identity.execution_id).map_err(err)?;
    let Some(anchor_raw) = view.read(Family::State, &anchor_key).map_err(err)? else {
        // An execution may never have been acquired. A persisted owner index
        // or window for that execution still requires its primary anchor.
        let fence = intent.action.owner_fence();
        let index_key = state_model::authoritative_owner_index_key(
            g, &fence.owner_id, &fence.owner_incarnation, &fence.execution_id,
        ).map_err(err)?;
        let window_key = task_window_root_key(g, &intent.identity).map_err(err)?;
        if view.read(Family::Auxiliary, &index_key).map_err(err)?.is_some()
            || view.read(Family::State, &window_key).map_err(err)?.is_some()
        {
            return Err(err("task window execution anchor missing for persisted ownership"));
        }
        return Ok(reject(TaskWindowRejection::StaleOwnerFence));
    };
    let (anchor_revision, anchor) = AnchorState::decode(&anchor_raw).map_err(err)?;
    prior(anchor_revision, prev)?;
    if anchor.anchor.execution_id != intent.identity.execution_id {
        return Err(err("task window execution anchor identity mismatch"));
    }
    let budget_key = owner_model::budget_key(g).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (budget_revision, budget) = ExecutionOwnerBudget::decode(&budget_raw).map_err(err)?;
    prior(budget_revision, prev)?;
    super::execution_owner_apply::require_execution_policy(budget, limits, snapshot, batch.limits())?;
    let prepared = match plan_action(view, g, prev, revision, command, &intent, &anchor, limits)? {
        Ok(value) => value,
        Err(reason) => return Ok(reject(reason)),
    };
    let root_value = prepared.root_new.encode(revision).map_err(err)?;
    let slot_value = prepared.slot_new.as_ref().map(|slot| slot.encode(revision)).transpose().map_err(err)?;
    let mut old_bytes = prepared.root_old.as_ref().map_or(Ok(0), |raw| byte_count(&prepared.root_key, raw))?;
    let mut new_bytes = byte_count(&prepared.root_key, &root_value)?;
    if let Some(slot_old) = &prepared.slot_old {
        let key = prepared.slot_key.as_ref().ok_or_else(|| err("task window slot key missing"))?;
        old_bytes = sum(old_bytes, byte_count(key, slot_old)?)?;
    }
    if let Some(slot_value) = &slot_value {
        let key = prepared.slot_key.as_ref().ok_or_else(|| err("task window slot key missing"))?;
        new_bytes = sum(new_bytes, byte_count(key, slot_value)?)?;
    }
    let Some(next_budget) = budget.apply_task_window_change(
        old_bytes, new_bytes, prepared.windows_delta, prepared.slots_delta, prepared.credits_delta,
    ).map_err(err)? else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
    let receipt_outcome = prepared.outcome;
    let receipt = TaskWindowReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        owner: intent.owner.clone(),
        identity: intent.identity.clone(),
        state: prepared.root_new.state,
        coverage: prepared.root_new.coverage,
        confirmed_frontier: prepared.root_new.confirmed_frontier,
        released: prepared.root_new.released,
        credits_used: prepared.root_new.credits_used,
        slots_reserved: prepared.root_new.slots_reserved,
        outcome: receipt_outcome,
    };
    let receipt_value = OperationReceipt::TaskWindow(receipt.clone());
    let rb_key = state_model::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rb_revision, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rb_revision, prev)?;
    limits.require_committed_budget(&rb)?;
    let amount = match state_model::operation_receipt_storage_bytes(EXECUTION_OWNER_SCOPE, &receipt_value, rb.max_receipt_payload as usize) {
        Ok(value) => value,
        Err(CodecError::Bounds) => return Ok(reject(TaskWindowRejection::Capacity)),
        Err(error) => return Err(err(error)),
    };
    let Some(next_rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(reject(TaskWindowRejection::Capacity));
    };
    let receipt_key = state_model::receipt_key(g, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
    batch.compare(Family::State, &budget_key, Some(&budget_raw)).map_err(err)?;
    batch.compare(Family::State, &rb_key, Some(&rb_raw)).map_err(err)?;
    batch.compare(Family::State, &prepared.root_key, prepared.root_old.as_deref()).map_err(err)?;
    batch.compare(Family::Auxiliary, &receipt_key, None).map_err(err)?;
    if let Some(slot_key) = &prepared.slot_key {
        batch.compare(Family::State, slot_key, prepared.slot_old.as_deref()).map_err(err)?;
    }
    batch.put(Family::State, &prepared.root_key, &root_value).map_err(err)?;
    if let (Some(slot_key), Some(slot_value)) = (&prepared.slot_key, &slot_value) {
        batch.put(Family::State, slot_key, slot_value).map_err(err)?;
    }
    batch.put(Family::State, &budget_key, &next_budget.encode(revision).map_err(err)?).map_err(err)?;
    batch.put(Family::State, &rb_key, &next_rb.encode(revision).map_err(err)?).map_err(err)?;
    batch.put(Family::Auxiliary, &receipt_key, &receipt_value.encode(next_rb.max_receipt_payload as usize).map_err(err)?).map_err(err)?;
    batch.put(Family::State, &authority.clock_key, &state_model::encode_clock(command.observed_at, revision).map_err(err)?).map_err(err)?;
    Ok(TypedResponse::TaskWindow(receipt))
}
