//! Admit only a single, still outstanding dispatch for this ordinary output.
//! The signed approval and the stored roster must name the same original seal.
use super::*;
use meta_protocol::task::window::{
    execution_roots_range, task_window_root_key, task_window_slot_key, task_window_slots_range,
    TaskWindowAttemptState, TaskWindowIdentity, TaskWindowRoot, TaskWindowSinkContract,
    TaskWindowSlot, TaskWindowState,
};

pub(super) enum Issued {
    TableFree(u64),
    Embedding(u64),
    Iceberg(u64),
    ExternalLance(u64),
    Materialization(u64),
    Insert(u64),
    Paimon(u64),
    Quality(u64, meta_protocol::task::window::QualityReadStage),
}
impl Issued {
    pub(super) fn new(revision: u64, approval: &ReadTaskApproval) -> Self {
        if approval.embedding.is_some() {
            return Self::Embedding(revision);
        }
        if approval.paimon.is_some() {
            return Self::Paimon(revision);
        }
        if approval.materialization.is_some() {
            return Self::Materialization(revision);
        }
        if approval.insert.is_some() {
            return Self::Insert(revision);
        }
        if let Some(q) = &approval.quality {
            return Self::Quality(revision, q.stage);
        }
        if approval.external_lance.is_some() {
            return Self::ExternalLance(revision);
        }
        match &approval.iceberg {
            Some(_) => Self::Iceberg(revision),
            None => Self::TableFree(revision),
        }
    }
    fn binding(self) -> (u64, &'static [u8]) {
        match self {
            Self::Embedding(r) => (r, b"embedding-output/v1"),
            Self::TableFree(r) => (r, b"table-free-output/v1"),
            Self::Paimon(r) => (r, b"paimon-insert-output/v1"),
            Self::Materialization(r) => (r, b"materialization-output/v1"),
            Self::Insert(r) => (r, b"iceberg-insert-output/v1"),
            Self::ExternalLance(r) => (r, b"external-lance-read-output/v1"),
            Self::Iceberg(r) => (r, b"iceberg-read-output/v1"),
            Self::Quality(r, stage) => (r, stage.window()),
        }
    }
}

/// A point lookup would miss a competing window or a second slot. Look ahead
/// once and charge each selected physical record to the same read budget.
fn unique<'a>(
    selected: &'a mut Selected<'_, '_>,
    (lo, hi): (Vec<u8>, Vec<u8>),
    key: Vec<u8>,
) -> io::Result<Option<&'a Vec<u8>>> {
    if !selected.has_record_capacity() || selected.bytes >= selected.max_bytes {
        return Ok(None);
    }
    let page = selected
        .view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?
        .next_page(1, selected.max_bytes - selected.bytes)
        .map_err(err)?;
    let Some(row) = page.records.into_iter().next() else {
        return Ok(None);
    };
    if page.has_more || row.key != key {
        return Ok(None);
    }
    selected.cache_preimage((Family::State, row.key), Some(row.value))
}

pub(super) struct Dispatch {
    pub(super) revision: u64,
    pub(super) roster: meta_protocol::object::ImmutableObjectRef,
    pub(super) expiry: InstantValue,
}

pub(super) fn select(
    selected: &mut Selected<'_, '_>,
    anchor: &AnchorState,
    route: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    participant: ([u8; 32], &meta_protocol::worker::WorkerEndpoint),
    issued: Issued,
    now: InstantValue,
) -> io::Result<Option<Dispatch>> {
    let (worker_sha256, endpoint) = participant;
    let sink = if matches!(
        issued,
        Issued::Insert(_) | Issued::Paimon(_) | Issued::Materialization(_)
    ) {
        TaskWindowSinkContract::ExternalWrites
    } else {
        TaskWindowSinkContract::PureIdempotent
    };
    let (accepted_revision, window_id) = issued.binding();
    let identity = TaskWindowIdentity {
        execution_id: intent.execution.clone(),
        window_id: window_id.to_vec(),
        attempt_number: 1,
    };
    let g = selected.generation;
    let Some(raw) = unique(
        selected,
        execution_roots_range(g, &identity.execution_id).map_err(err)?,
        task_window_root_key(g, &identity).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(raw).map_err(err)?;
    prior(revision, selected.previous)?;
    if root.identity != identity
        || root.owner_fence.require_anchor(anchor).is_err()
        || root.quota.scope_fence.require_route(route).is_err()
        || root.opened_revision <= accepted_revision
        || root.opened_revision >= revision
        || root.expiry <= now
        || root.state != TaskWindowState::Open
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.expected_slots != 1
        || root.slots_reserved != 1
        || root.credits_used != 1
        || root.roster.plan_roster_sha256 != intent.seal_sha256
        || root.roster.manifest.content_sha256 != intent.seal_sha256
        || root.roster.manifest.size_bytes > 64 * 1024
        || root.roster.participant_set_sha256 != worker_sha256
    {
        return Ok(None);
    }
    let Some(raw) = unique(
        selected,
        task_window_slots_range(g, &identity).map_err(err)?,
        task_window_slot_key(g, &identity, 0).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (slot_revision, slot) = TaskWindowSlot::decode(raw).map_err(err)?;
    // Every slot transition writes the root. With one slot the two cuts are identical.
    if slot_revision != revision || slot.identity != identity || slot.slot_index != 0 {
        return Err(err("read task window slot key or revision mismatch"));
    }
    root.validate_with_slots(std::slice::from_ref(&slot))
        .map_err(err)?;
    let [attempt] = slot.attempts.as_slice() else {
        return Ok(None);
    };
    let Some(dispatch) = &attempt.dispatch else {
        return Ok(None);
    };
    // The typed slot and root validators enforce attempt #1 with no terminal,
    // no released credit and matching dispatch task and plan-roster digests.
    if slot.sink != sink
        || slot.task_id != intent.task_id
        || slot.roster_entry_sha256 != intent.attempt_sha256
        || attempt.state != TaskWindowAttemptState::Dispatched
        || attempt.attempt_id != intent.attempt_sha256[..16]
        || dispatch.worker.as_ref() != Some(endpoint)
        || dispatch.worker_incarnation_sha256 != worker_sha256
        || dispatch.request_checksum != intent.request_sha256
    {
        return Ok(None);
    }
    Ok(Some(Dispatch {
        revision,
        expiry: root.expiry,
        roster: root.roster.manifest,
    }))
}
