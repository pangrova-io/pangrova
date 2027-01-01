//! Plan one explicit operation against the selected window. A change is only
//! published after the complete root/slot invariant and both budgets pass.
use super::{
    attempt, custody,
    selection::{load_window, LoadedWindow},
    Plan,
};
use crate::preimage::err;
use meta_protocol::{
    state::AnchorState,
    task::window::{
        manifest_ref_canonical_bytes, task_window_root_key, task_window_slot_key, TaskWindowAction,
        TaskWindowAttempt, TaskWindowAttemptState, TaskWindowCommand, TaskWindowCoverage,
        TaskWindowIntent, TaskWindowOwnerFence, TaskWindowQuotaEnvelope, TaskWindowReceiptOutcome,
        TaskWindowRejection, TaskWindowRoot, TaskWindowRosterRoot, TaskWindowScopeFence,
        TaskWindowSlot, TaskWindowState,
    },
};
use meta_storage::ReadView;
use std::io;

pub(super) struct Prepared {
    pub(super) root_key: Vec<u8>,
    pub(super) root_old: Option<Vec<u8>>,
    pub(super) root_new: TaskWindowRoot,
    pub(super) slot: Option<SlotWrite>,
    pub(super) outcome: TaskWindowReceiptOutcome,
    pub(super) windows_delta: i64,
    pub(super) slots_delta: i64,
    pub(super) credits_delta: i64,
}

pub(super) struct SlotWrite {
    pub(super) key: Vec<u8>,
    pub(super) old: Option<Vec<u8>>,
    pub(super) new: Option<TaskWindowSlot>,
}

fn delta(value: u64) -> io::Result<i64> {
    i64::try_from(value).map_err(|_| err("task window quota delta overflow"))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_action(
    view: &ReadView<'_>,
    g: u64,
    before: meta_protocol::storage::PersistedLogId,
    revision: u64,
    command: &TaskWindowCommand,
    intent: &TaskWindowIntent,
    anchor: &AnchorState,
    capacity: crate::CommittedCapacity,
    batch: &mut meta_storage::AtomicBatch,
) -> Plan<Prepared> {
    let previous = before.index;
    let identity = &intent.identity;
    let owner_fence = intent.action.owner_fence();
    let anchor_fence = TaskWindowOwnerFence::from_anchor(anchor).map_err(err)?;
    // The enrolled Coordinator proves who is calling. A copy of another
    // process's exact anchor fence does not convey its execution ownership.
    if owner_fence != &anchor_fence
        || owner_fence.owner_id != intent.owner.identity.coordinator_id
        || owner_fence.owner_incarnation != intent.owner.identity.incarnation
    {
        return Ok(Err(TaskWindowRejection::StaleOwnerFence));
    }
    // Settlement can follow expiry, but no operation under this fence can
    // precede its acquisition, even after recovering a clock.
    if command.observed_at < anchor.anchor.acquired_at {
        return Ok(Err(TaskWindowRejection::ClockRegression));
    }
    // Settlement stays available to a recovery fence. New work requires
    // either the original anchor or the exact adopted Shuffle checkpoint.
    if !super::quality::settling(&intent.action) {
        if anchor.retired || anchor.shuffle_sealed
            || !super::quality::permitted(view, g, anchor, intent, capacity)?
        {
            return Ok(Err(TaskWindowRejection::PermissionDenied));
        }
        if anchor.recovery_drain_state != 0 {
            let mut selection = crate::shuffle::Selection {
                view, g, before, at: command.observed_at, batch,
            };
            if !selection.permits_continuation_window(anchor, intent)? {
                return Ok(Err(TaskWindowRejection::PermissionDenied));
            }
        }
    }
    let anchor_live = command.observed_at < anchor.anchor.expires_at;
    let current_scope = TaskWindowScopeFence::from_route(&command.route).map_err(err)?;
    let update_slot = match &intent.action {
        TaskWindowAction::Dispatch { slot_index, .. }
        | TaskWindowAction::Complete { slot_index, .. }
        | TaskWindowAction::Cancel { slot_index, .. }
        | TaskWindowAction::Replace { slot_index, .. } => Some(*slot_index),
        TaskWindowAction::Open { .. }
        | TaskWindowAction::Reserve { .. }
        | TaskWindowAction::CloseEmpty { .. } => None,
    };
    let loaded = load_window(
        view,
        g,
        identity,
        previous,
        capacity.page_records(),
        capacity.page_bytes(),
        update_slot,
    )?;
    match &intent.action {
        TaskWindowAction::Open {
            scope_fence,
            reserved_credits,
            slot_count,
            plan_roster_sha256,
            participant_set_sha256,
            roster_manifest,
            expected_slots,
            expires_at,
            ..
        } => {
            if !anchor_live {
                return Ok(Err(TaskWindowRejection::Expired));
            }
            if scope_fence != &current_scope {
                return Ok(Err(TaskWindowRejection::StaleScopeFence));
            }
            if *expires_at <= command.observed_at {
                return Ok(Err(TaskWindowRejection::Expired));
            }
            if loaded.is_some() {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            // MDW's one original source writer must never acquire another
            // window under a fresh signature, even after the first is closed.
            // Use the actual execution prefix on this same committed view; the
            // Raft apply point serializes competing Opens. Other purposes retain
            // their existing independent/multi-window contracts.
            if identity.window_id.starts_with(meta_protocol::source::materialization::DEPENDENCY_WINDOW_PREFIX)
                ||identity.window_id.starts_with(meta_protocol::source::materialization::EMPTY_DEPENDENCY_WINDOW_PREFIX)
                ||identity.window_id.starts_with(meta_protocol::source::materialization::INTERVAL_WINDOW_PREFIX)
                ||identity.window_id.starts_with(meta_protocol::source::materialization::NATIVE_FULL_WINDOW_PREFIX)
                ||identity.window_id.starts_with(meta_protocol::source::materialization::EMPTY_FULL_WINDOW_PREFIX) {
                if !matches!(meta_protocol::source::materialization::original_materialization_window(&identity.window_id),Ok(Some(_)))
                    || identity.attempt_number != 1 || *slot_count != 1 || *expected_slots != 1
                    || *reserved_credits != 1 || roster_manifest.content_sha256 != *plan_roster_sha256
                    || roster_manifest.size_bytes > 3110 || roster_manifest.size_bytes <= 42 {
                    return Ok(Err(TaskWindowRejection::PermissionDenied));
                }
                let (lo,hi)=meta_protocol::task::window::execution_roots_range(g,&identity.execution_id).map_err(err)?;
                let page=view.state_cursor(meta_storage::StateFamily::State,meta_storage::ScanStart::Inclusive(&lo),Some(&hi))
                    .map_err(err)?.next_page(1,capacity.page_bytes()).map_err(err)?;
                if page.has_more || !page.records.is_empty() {
                    return Ok(Err(TaskWindowRejection::Conflict));
                }
            }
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
                quota,
                roster,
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
                slot: None,
                outcome,
                windows_delta: 1,
                slots_delta: delta(u64::from(*slot_count))?,
                credits_delta: delta(*reserved_credits)?,
            }))
        }
        action => {
            let Some(window) = loaded else {
                return Ok(Err(TaskWindowRejection::StaleRoute));
            };
            let loaded = &window.snapshot;
            if loaded.root.owner_fence != *owner_fence
                && !(anchor_live
                    && super::selection::compaction_successor(loaded, anchor)
                    && matches!(
                        action,
                        TaskWindowAction::Complete {
                            drain_state: meta_protocol::task::window::TaskWindowDrainState::Drained,
                            outcome: meta_protocol::task::window::TaskWindowOutcome::Finished,
                            ..
                        } | TaskWindowAction::Cancel {
                            proven_drain: true,
                            cancel_window: true,
                            ..
                        }
                    ))
            {
                return Ok(Err(TaskWindowRejection::StaleOwnerFence));
            }
            if loaded.root.quota.scope_fence != current_scope {
                return Ok(Err(TaskWindowRejection::StaleScopeFence));
            }
            if !matches!(
                action,
                TaskWindowAction::Complete { .. }
                    | TaskWindowAction::Cancel { .. }
                    | TaskWindowAction::CloseEmpty { .. }
            ) {
                if !anchor_live {
                    return Ok(Err(TaskWindowRejection::Expired));
                }
                if command.observed_at >= loaded.root.expiry {
                    return Ok(Err(TaskWindowRejection::Expired));
                }
            }
            plan_existing(g, window, action)
        }
    }
}

pub(super) fn plan_existing(g: u64, window: LoadedWindow, action: &TaskWindowAction) -> Plan<Prepared> {
    let LoadedWindow {
        root_key,
        root_raw,
        mut snapshot,
        slot_preimage,
    } = window;
    let root = &mut snapshot.root;
    let slots = &mut snapshot.slots;
    // A completed window may still be waiting for drain of an earlier attempt.
    if root.state != TaskWindowState::Open
        && !(root.state == TaskWindowState::Complete
            && matches!(
                action,
                TaskWindowAction::Cancel {
                    cancel_window: false,
                    ..
                }
            ))
    {
        return Ok(Err(TaskWindowRejection::WindowClosed));
    }
    let was_released = root.released;
    let cancelling = matches!(
        action,
        TaskWindowAction::Cancel {
            cancel_window: true,
            ..
        }
    );
    // With no outstanding credit a successful Cancel can only close the
    // root. It must still prove custody and compare the original report.
    let close_only = cancelling && root.credits_used == 0;
    let (selected_slot, outcome) = match action {
        TaskWindowAction::CloseEmpty {
            owner_fence,
            opened_revision,
        } => {
            // The selected view validated the complete slot range. Only the
            // original, unchanged Open can be withdrawn without an attempt.
            if *opened_revision != root.opened_revision
                || *opened_revision != snapshot.root_revision
                || root.slots_reserved != 0
                || !slots.is_empty()
                || root.credits_used != 0
                || root.coverage != TaskWindowCoverage::EMPTY
                || root.confirmed_frontier != 0
            {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            root.state = TaskWindowState::Cancelled;
            root.released = true;
            (
                None,
                TaskWindowReceiptOutcome::ClosedEmpty {
                    owner_fence: owner_fence.clone(),
                    opened_revision: *opened_revision,
                },
            )
        }
        TaskWindowAction::Reserve {
            owner_fence,
            slot_index,
            task_id,
            sink,
            roster_entry_sha256,
            credit_cost,
            attempt_id,
        } => {
            if *slot_index >= root.roster.expected_slots {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            let slot_key = task_window_slot_key(g, &root.identity, *slot_index).map_err(err)?;
            if slots.iter().any(|slot| slot.slot_index == *slot_index) {
                return Ok(Err(TaskWindowRejection::Conflict));
            }
            if root.slots_reserved >= root.roster.expected_slots {
                return Ok(Err(TaskWindowRejection::Capacity));
            }
            let next_credits = root
                .credits_used
                .checked_add(*credit_cost)
                .ok_or_else(|| err("task window credit overflow"))?;
            if next_credits > root.quota.reserved_credits {
                return Ok(Err(TaskWindowRejection::Capacity));
            }
            let slot = TaskWindowSlot {
                identity: root.identity.clone(),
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
            let position = slots.len();
            slots.push(slot);
            root.slots_reserved = root
                .slots_reserved
                .checked_add(1)
                .ok_or_else(|| err("task window slot count overflow"))?;
            root.credits_used = next_credits;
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

            (Some((position, slot_key, None)), outcome)
        }
        TaskWindowAction::Open { .. } => {
            return Err(err("open action reached existing window planner"))
        }
        _ => {
            let Some(selected) = slot_preimage else {
                return Ok(Err(TaskWindowRejection::StaleAttempt));
            };
            let slot = slots
                .get_mut(selected.position)
                .ok_or_else(|| err("task window selected slot disappeared"))?;
            let change = match action {
                TaskWindowAction::Complete { .. } | TaskWindowAction::Cancel { .. } => {
                    custody::finish(root, slot, action)?
                }
                _ => attempt::assign(root, slot, action)?,
            };
            let outcome = match change {
                Ok(outcome) => outcome,
                Err(reason) => return Ok(Err(reason)),
            };
            if cancelling || root.state == TaskWindowState::Complete {
                let all_custody = slots
                    .iter()
                    .all(|s| s.attempts.iter().all(TaskWindowAttempt::is_custody));
                if cancelling {
                    if !all_custody {
                        return Ok(Err(TaskWindowRejection::DrainUnproven));
                    }
                    root.state = TaskWindowState::Cancelled;
                }
                root.released = all_custody;
            }
            (
                Some((selected.position, selected.key, Some(selected.raw))),
                outcome,
            )
        }
    };
    // Validate once while every slot is present. Move just the changed slot
    // into its CAS write, without cloning attempts or manifest references.
    root.validate_with_slots(slots).map_err(err)?;
    let released = root.released && !was_released;
    Ok(Ok(Prepared {
        root_key,
        root_old: Some(root_raw),
        slot: selected_slot.map(|(position, key, old)| SlotWrite {
            key,
            old,
            new: (!close_only).then(|| slots.swap_remove(position)),
        }),
        outcome,
        windows_delta: if released { -1 } else { 0 },
        slots_delta: if released {
            -i64::from(root.quota.slot_count)
        } else {
            0
        },
        credits_delta: if released {
            -delta(root.quota.reserved_credits)?
        } else {
            0
        },
        root_new: snapshot.root,
    }))
}
