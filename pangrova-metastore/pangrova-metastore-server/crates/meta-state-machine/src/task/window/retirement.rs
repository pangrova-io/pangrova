//! A retired Coordinator can leave a foreground read between Open and Dispatch.
//! Only a positive, single-root inventory permits withdrawing its unused credit.
//! The execution command still owns the terminal journal and process proofs.
use super::{selection, transition, WindowWrite};
use crate::preimage::err;
use meta_protocol::{
    command::MetaScopeRoute,
    execution::owner::ExecutionOwnerBudget,
    state::AnchorState,
    task::window::{
        execution_roots_range, TaskWindowAction, TaskWindowAttemptState, TaskWindowRoot,
        TaskWindowScopeFence, TaskWindowSinkContract, TaskWindowSnapshot, TaskWindowState,
    },
};
use meta_storage::{ReadView, ScanStart, StateFamily};
use std::io;

fn withdrawal(
    window: &TaskWindowSnapshot,
    original: &AnchorState,
    scope: &TaskWindowScopeFence,
) -> Option<TaskWindowAction> {
    let root = &window.root;
    if original.retired
        || original.shuffle_sealed
        || original.recovery_drain_state != 0
        || original.query_tenant.is_none()
        || original.quality_parent.is_some()
        || root.state != TaskWindowState::Open
        || root.released
        || root.owner_fence.require_anchor(original).is_err()
        || &root.quota.scope_fence != scope
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.expected_slots != 1
        || root.roster.plan_roster_sha256 != root.roster.manifest.content_sha256
        || root.identity.attempt_number != 1
        || !matches!(
            root.identity.window_id.as_slice(),
            b"table-free-output/v1"
                | b"iceberg-read-output/v1"
                | b"iceberg-projected-roster/v1"
                | b"native-text-read-output/v1"
                | b"native-ann-read-output/v1"
                | b"paimon-read-output/v1"
                | b"paimon-read-roster/v2"
                | b"paimon-logical-read/v1"
                | b"ordinary-lance-scalar-output/v1"
                | b"protected-lance-read-output/v1"
                | b"external-lance-read-output/v1"
        )
    {
        return None;
    }
    let owner_fence = root.owner_fence.clone();
    if window.slots.is_empty() {
        return Some(TaskWindowAction::CloseEmpty {
            owner_fence,
            opened_revision: root.opened_revision,
        });
    }
    let [slot] = window.slots.as_slice() else {
        return None;
    };
    let [attempt] = slot.attempts.as_slice() else {
        return None;
    };
    if slot.slot_index != 0
        || slot.sink != TaskWindowSinkContract::PureIdempotent
        || attempt.attempt_number != 1
        || attempt.credit_cost != 1
        || attempt.credit_released
        || attempt.state != TaskWindowAttemptState::Reserved
        || attempt.attempt_id != slot.roster_entry_sha256[..16]
        || attempt.supersedes.is_some()
        || attempt.dispatch.is_some()
        || attempt.terminal.is_some()
    {
        return None;
    }
    Some(TaskWindowAction::Cancel {
        owner_fence,
        slot_index: slot.slot_index,
        attempt_number: attempt.attempt_number,
        attempt_id: attempt.attempt_id,
        request_checksum: [0; 32],
        cancel_window: true,
        proven_drain: false,
        drain_proof_sha256: None,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn withdraw_unissued_read(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    capacity: crate::CommittedCapacity,
    budget: ExecutionOwnerBudget,
    original: &AnchorState,
    route: &MetaScopeRoute,
    revision: u64,
) -> io::Result<Option<WindowWrite>> {
    let execution = &original.anchor.execution_id;
    let (lo, hi) = execution_roots_range(generation, execution).map_err(err)?;
    let page = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?
        .next_page(1, capacity.page_bytes())
        .map_err(err)?;
    let [row] = page.records.as_slice() else {
        return Ok(None);
    };
    if page.has_more {
        return Ok(None);
    }
    let (_, root) = TaskWindowRoot::decode(&row.value).map_err(err)?;
    let Some(loaded) = selection::load_window(
        view,
        generation,
        &root.identity,
        applied,
        capacity.page_records(),
        capacity.page_bytes(),
        Some(0),
    )?
    else {
        return Err(err("retiring read window disappeared"));
    };
    if root.identity.execution_id != *execution
        || loaded.root_key != row.key
        || loaded.root_raw != row.value
        || (row.key.len() + row.value.len()) as u64 > budget.bytes
    {
        return Err(err("retiring read window differs from selected key"));
    }
    let scope = TaskWindowScopeFence::from_route(route).map_err(err)?;
    let Some(action) = withdrawal(&loaded.snapshot, original, &scope) else {
        return Ok(None);
    };
    let Ok(change) = transition::plan_existing(generation, loaded, &action)? else {
        return Ok(None);
    };
    if !change.root_new.released || change.root_new.credits_used != 0 {
        return Err(err("unissued read retained custody after withdrawal"));
    }
    WindowWrite::encode(change, revision, budget)
}
