//! One selected generation supplies the owner fence and bounded window preimages.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    execution::owner::{self, ExecutionTokenHighwater},
    state::{self, AnchorState, OwnerIndex},
    task::window::{
        task_window_root_key, task_window_slot_key, task_window_slots_range,
        TaskWindowAttemptState, TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowRoot,
        TaskWindowSinkContract, TaskWindowSlot, TaskWindowSnapshot,
    },
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::io;

/// A new effect relies on the same execution primary/reverse pair and root token
/// sequence as an owner mutation. A renewed lease keeps its fencing token but
/// changes both revisions, so compare the selected bytes, not just the token.
pub(super) fn select_anchor(
    view: &ReadView<'_>,
    g: u64,
    previous: u64,
    identity: &TaskWindowIdentity,
    fence: &TaskWindowOwnerFence,
    batch: &mut AtomicBatch,
) -> io::Result<Option<AnchorState>> {
    let anchor_key = state::authoritative_anchor_key(g, &identity.execution_id).map_err(err)?;
    let Some(anchor_raw) = view.read(Family::State, &anchor_key).map_err(err)? else {
        // An execution may never have been acquired. A persisted owner index
        // or window for that execution still requires its primary anchor.
        let index_key = state::authoritative_owner_index_key(
            g,
            &fence.owner_id,
            &fence.owner_incarnation,
            &fence.execution_id,
        )
        .map_err(err)?;
        let window_key = task_window_root_key(g, identity).map_err(err)?;
        if view
            .read(Family::Auxiliary, &index_key)
            .map_err(err)?
            .is_some()
            || view
                .read(Family::State, &window_key)
                .map_err(err)?
                .is_some()
        {
            return Err(err(
                "task window execution anchor missing for persisted ownership",
            ));
        }
        return Ok(None);
    };
    let (anchor_revision, anchor) = AnchorState::decode(&anchor_raw).map_err(err)?;
    prior(anchor_revision, previous)?;
    if anchor.anchor.execution_id != identity.execution_id {
        return Err(err("task window execution anchor identity mismatch"));
    }

    let index_key = state::authoritative_owner_index_key(
        g,
        &anchor.anchor.owner_id,
        &anchor.anchor.owner_incarnation,
        &identity.execution_id,
    )
    .map_err(err)?;
    let index_raw = need(view, Family::Auxiliary, &index_key)?;
    let (revision, index) = OwnerIndex::decode(&index_raw).map_err(err)?;
    if revision != anchor_revision
        || index.token != anchor.anchor.fencing_token
        || index.version != anchor.version
    {
        return Err(corrupt("task window execution anchor/owner index mismatch"));
    }
    let token_key = owner::token_key(g).map_err(err)?;
    let token_raw = need(view, Family::State, &token_key)?;
    let (revision, highwater) = ExecutionTokenHighwater::decode(&token_raw).map_err(err)?;
    prior(revision, previous)?;
    highwater.require_issued(index.token).map_err(err)?;
    batch
        .compare(Family::State, &anchor_key, Some(&anchor_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &index_key, Some(&index_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &token_key, Some(&token_raw))
        .map_err(err)?;
    Ok(Some(anchor))
}

pub(super) struct LoadedWindow {
    pub(super) root_key: Vec<u8>,
    pub(super) root_raw: Vec<u8>,
    pub(super) snapshot: TaskWindowSnapshot,
    pub(super) slot_preimage: Option<SlotPreimage>,
}

/// Position in this snapshot's slot vector, not the logical slot number.
/// Sparse reservations can arrive in any order.
pub(super) struct SlotPreimage {
    pub(super) position: usize,
    pub(super) key: Vec<u8>,
    pub(super) raw: Vec<u8>,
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
    Ok(load_window(
        view,
        generation,
        identity,
        applied,
        scan_records,
        scan_bytes,
        None,
    )?
    .map(|window| window.snapshot))
}

pub(super) fn load_window(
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
        let page = cursor
            .next_page(scan_records.min(1), scan_bytes)
            .map_err(err)?;
        if !page.records.is_empty() {
            return Err(corrupt("task window slot without a root"));
        }
        if page.has_more {
            return Err(err("task window slot range made no progress"));
        }
        return Ok(None);
    };
    let (root_revision, root) =
        TaskWindowRoot::decode(&root_raw).map_err(|_| corrupt("invalid task window root"))?;
    if root_revision > applied || root.identity != *identity {
        return Err(corrupt("task window root identity/revision mismatch"));
    }

    // Root decoding bounds slots_reserved by the committed roster and the
    // protocol maximum. Read at most one excess row to prove exact closure.
    let count = root.slots_reserved as usize;
    let mut slots = Vec::<TaskWindowSlot>::with_capacity(count);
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
            if revision < root.opened_revision
                || revision > root_revision
                || slot.identity != *identity
                || task_window_slot_key(generation, identity, slot.slot_index).map_err(err)?
                    != row.key
            {
                return Err(corrupt("task window slot key/identity/revision mismatch"));
            }
            // The exact keys above end with a big-endian u32. Cursor order is
            // already logical slot order, including holes and page boundaries.
            if slots
                .last()
                .is_some_and(|prior| prior.slot_index >= slot.slot_index)
            {
                return Err(corrupt("task window slots out of key order"));
            }
            if update_slot == Some(slot.slot_index) {
                slot_preimage = Some(SlotPreimage {
                    position: slots.len(),
                    key: row.key,
                    raw: row.value,
                });
            }
            slots.push(slot);
        }
        if !page.has_more {
            break;
        }
    }
    let snapshot = TaskWindowSnapshot {
        root,
        slots,
        root_revision,
    };
    snapshot
        .validate()
        .map_err(|_| corrupt("task window root/slot closure mismatch"))?;
    Ok(Some(LoadedWindow {
        root_key,
        root_raw,
        snapshot,
        slot_preimage,
    }))
}

/// A released task still has an immutable root. Even that evidence disqualifies
/// an execution from the pre-dispatch rejection path.
pub(crate) fn execution_unissued(
    view: &ReadView<'_>,
    generation: u64,
    execution: &str,
    capacity: crate::CommittedCapacity,
) -> io::Result<bool> {
    let (lo, hi) =
        meta_protocol::task::window::execution_roots_range(generation, execution).map_err(err)?;
    let mut roots = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let first = roots.next_page(1, capacity.page_bytes()).map_err(err)?;
    Ok(first.records.is_empty() && !first.has_more)
}

/// A released root is positive evidence only together with its complete slot set.
pub(crate) fn execution_drained(
    view: &ReadView<'_>,
    generation: u64,
    execution: &str,
    applied: u64,
    capacity: crate::CommittedCapacity,
    retained_bytes: u64,
) -> io::Result<bool> {
    execution_windows(
        view,
        generation,
        execution,
        applied,
        capacity,
        retained_bytes,
        None,
    )
}

/// A compaction recovery owner may inspect and settle the original slot. It may
/// never open, reserve, dispatch or release a second attempt on that authority.
pub fn compaction_successor(window: &TaskWindowSnapshot, anchor: &AnchorState) -> bool {
    anchor.recovery_drain_state == 1
        && window.root.owner_fence.fencing_token < anchor.anchor.fencing_token
        && compaction_original(window, anchor)
}

fn compaction_original(window: &TaskWindowSnapshot, anchor: &AnchorState) -> bool {
    let root = &window.root;
    if root.released
        || anchor.retired
        || anchor.quality_parent.is_some()
        || anchor.coordinator_work.is_some()
        || root.identity.execution_id != anchor.anchor.execution_id
        || !matches!(root.identity.compaction_term(), Ok(Some(_)))
        || root.roster.manifest.content_sha256 != root.roster.plan_roster_sha256
        || root.roster.expected_slots != 1
        || root.quota.slot_count != 1
    {
        return false;
    }
    let [slot] = window.slots.as_slice() else {
        return false;
    };
    let [attempt] = slot.attempts.as_slice() else {
        return false;
    };
    slot.sink == TaskWindowSinkContract::ExternalWrites
        && slot.slot_index == 0
        && attempt.state == TaskWindowAttemptState::Dispatched
        && attempt.attempt_number == 1
        && !attempt.credit_released
        && attempt.dispatch.as_ref().is_some_and(|dispatch| {
            dispatch.worker.is_some()
                && dispatch.worker_incarnation_sha256 == root.roster.participant_set_sha256
        })
}

pub(crate) fn execution_windows(
    view: &ReadView<'_>,
    generation: u64,
    execution: &str,
    applied: u64,
    capacity: crate::CommittedCapacity,
    retained_bytes: u64,
    original: Option<&AnchorState>,
) -> io::Result<bool> {
    let (lo, hi) =
        meta_protocol::task::window::execution_roots_range(generation, execution).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    // Released roots remain persisted after their active window credits are returned.
    let mut root_bytes = 0u64;
    let mut pending_term = None;
    loop {
        let page = cursor
            .next_page(capacity.page_records(), capacity.page_bytes())
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("execution task range did not advance"));
        }
        for row in page.records {
            root_bytes = root_bytes
                .checked_add(row.key.len() as u64)
                .and_then(|n| n.checked_add(row.value.len() as u64))
                .ok_or_else(|| err("task window root bytes overflow"))?;
            let (revision, root) = TaskWindowRoot::decode(&row.value).map_err(err)?;
            prior(revision, applied)?;
            if root_bytes > retained_bytes
                || root.identity.execution_id != execution
                || task_window_root_key(generation, &root.identity).map_err(err)? != row.key
            {
                return Err(err("execution task window selection mismatch"));
            }
            if !root.released && original.is_none() {
                return Ok(false);
            }
            let selected = read_window(
                view,
                generation,
                &root.identity,
                applied,
                capacity.page_records(),
                capacity.page_bytes(),
            )?
            .ok_or_else(|| err("execution task root disappeared"))?;
            if selected.root != root || selected.root_revision != revision {
                return Err(err("execution task window proof mismatch"));
            }
            if !root.released {
                let Some(anchor) = original else {
                    return Ok(false);
                };
                let term = root.identity.compaction_term().map_err(err)?;
                if !compaction_original(&selected, anchor)
                    || (root.owner_fence.require_anchor(anchor).is_err()
                        && !compaction_successor(&selected, anchor))
                    || pending_term.is_some() && pending_term != term
                {
                    return Ok(false);
                }
                pending_term = term;
            }
        }
        if !page.has_more {
            return Ok(true);
        }
    }
}
