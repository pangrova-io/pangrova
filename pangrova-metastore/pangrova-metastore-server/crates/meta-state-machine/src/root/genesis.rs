//! Only deterministic initial root authority. Trusted physical creation must
//! already have persisted same signed commitment; no ordinary write can
//! create root state without it.
use crate::CommittedCapacity;
use meta_protocol::{
    command::TypedResponse,
    root::directory::{self, RootActorProcess, ROOT_DIRECTORY_SCOPE},
    root::genesis::{RootGenesisCommand, RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{self},
    storage::{PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub fn stage(
    view: &ReadView<'_>,
    generation: u64,
    command: &RootGenesisCommand,
    applied: PersistedLogId,
    membership: &PersistedStoredMembership,
    batch: &mut AtomicBatch,
) -> io::Result<TypedResponse> {
    let Some(marker_raw) = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(err)?
    else {
        return Err(err(
            "root genesis absent trusted physical signed commitment",
        ));
    };
    let mut marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    let command_digest = match command.digest() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::NotAdmitted {
                operation_id: Vec::new(),
                intent_sha256: [0; 32],
                applied_revision: applied.index,
            })
        }
    };
    if marker.root_genesis_sha256 != command_digest {
        return Err(err(
            "root genesis command differs from trusted signed commitment",
        ));
    }
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&marker_raw))
        .map_err(err)?;
    if let Some(id) = marker.committed_at {
        if !id.at_or_before(applied) || id.index >= applied.index {
            return Err(err("root genesis committed marker beyond current apply"));
        }
        return Ok(TypedResponse::ControlApplied {
            applied_revision: id.index,
        });
    }
    let body = command.body().map_err(err)?;
    let capacity = CommittedCapacity::from_root_genesis_body(&body);
    marker
        .require_initial_membership(membership, capacity.membership)
        .map_err(err)?;
    if marker.operator_signer_sha256 != body.operator_signer_sha256
        || marker.unreleased_max_log_entries != body.unreleased_max_log_entries
        || marker.unreleased_max_log_bytes != body.unreleased_max_log_bytes
    {
        return Err(err(
            "signed root unreleased log cap differs from immutable marker",
        ));
    }
    let nodes: Vec<_> = body
        .group
        .replica_nodes
        .iter()
        .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
        .collect();
    if applied.index == 0
        || membership.log_id != Some(body.group.membership_log_id)
        || membership.membership.configs != body.group.voter_configs
        || membership.membership.nodes != nodes
    {
        return Err(err(
            "root genesis differs from exact committed initial membership",
        ));
    }
    let (lo, hi) = state::generation_range(generation).map_err(err)?;
    for family in [StateFamily::State, StateFamily::Auxiliary] {
        let mut cursor = view
            .state_cursor(family, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let page = cursor.next_page(1, capacity.page_bytes()).map_err(err)?;
        if !page.records.is_empty() || page.has_more {
            return Err(err("root genesis requires truly empty selected generation"));
        }
    }
    let rows = planned_rows(&body, generation, applied.index)?;
    for (key, value) in rows {
        batch.compare(Family::State, &key, None).map_err(err)?;
        batch.put(Family::State, &key, &value).map_err(err)?;
    }
    marker.committed_at = Some(applied);
    let history = meta_protocol::root::genesis::RootGenesisHistory {
        marker: marker.clone(),
        canonical_genesis: command.canonical_body.clone(),
        canonical_ready: None,
        canonical_release: None,
    };
    let key = meta_protocol::root::genesis::root_genesis_history_key(generation).map_err(err)?;
    batch.compare(Family::State, &key, None).map_err(err)?;
    batch
        .put(Family::State, &key, &history.encode().map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::HardState,
            ROOT_GENESIS_KEY,
            &marker.encode().map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::ControlApplied {
        applied_revision: applied.index,
    })
}

/// Actual trusted startup and deterministic apply both use this same
/// canonical plan and physical preflight. No independent local user policy.
pub fn preflight(
    command: &RootGenesisCommand,
    apply: crate::ApplyLimits,
    snapshot: meta_protocol::snapshot::SnapshotLimits,
    batch: meta_storage::BatchLimits,
) -> io::Result<()> {
    let body = command.body().map_err(err)?;
    apply.require_committed_budget(&body.receipt_budget)?;
    if snapshot.max_records < body.max_group_records
        || snapshot.max_stream_bytes < body.max_group_bytes
    {
        return Err(err(
            "local snapshot capacity cannot cover committed root group capacity",
        ));
    }
    if body.group.capability_set & !snapshot.supported_features != 0 {
        return Err(err(
            "local supported feature set cannot cover committed root capabilities",
        ));
    }
    let mut rows = planned_rows(&body, 1, 1)?;
    let placeholder = RootGenesisCommitment {
        operator_signer_sha256: body.operator_signer_sha256,
        signed_manifest_sha256: [1; 32],
        root_genesis_sha256: command.digest().map_err(err)?,
        initial_membership_sha256: [2; 32],
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        committed_at: Some(PersistedLogId {
            term: 1,
            node_id: body.group.membership_log_id.node_id,
            index: 1,
        }),
        ready: None,
        retention_released: None,
    };
    let history = meta_protocol::root::genesis::RootGenesisHistory {
        marker: placeholder,
        canonical_genesis: command.canonical_body.clone(),
        canonical_ready: None,
        canonical_release: None,
    };
    let size = history.max_encoded_bytes().map_err(err)?;
    if size > snapshot.max_value_bytes
        || meta_protocol::root::genesis::root_genesis_history_key(1)
            .map_err(err)?
            .len()
            .saturating_sub(9)
            > snapshot.max_key_bytes
    {
        return Err(err(
            "root signed history future proof exceeds local snapshot capacity",
        ));
    }
    rows.push((
        meta_protocol::root::genesis::root_genesis_history_key(1).map_err(err)?,
        history.encode().map_err(err)?,
    ));
    for (key, value) in &rows {
        if key.len().saturating_sub(9) > snapshot.max_key_bytes
            || value.len() > snapshot.max_value_bytes
        {
            return Err(err(
                "signed root genesis row exceeds local snapshot capability",
            ));
        }
    }
    let max_key = rows.iter().map(|(k, _)| k.len()).max().unwrap_or(0).max(64);
    let max_value = rows.iter().map(|(_, v)| v.len()).max().unwrap_or(0).max(
        meta_protocol::storage::max_encoded_envelope_bytes(snapshot.membership.max_payload_bytes)
            .map_err(err)?,
    );
    // Exact initial row compares and puts plus selector, membership, progress
    // and signed physical marker; conservative admitted physical requirement.
    let n = rows
        .len()
        .checked_mul(2)
        .and_then(|v| v.checked_add(8))
        .ok_or_else(|| err("root genesis operation count overflow"))?;
    let bytes = n
        .checked_mul(
            max_key
                .checked_add(max_value)
                .ok_or_else(|| err("root genesis record bound overflow"))?,
        )
        .ok_or_else(|| err("root genesis batch bound overflow"))?;
    if !batch.covers(n, max_key, max_value, bytes) {
        return Err(err(
            "signed root genesis exceeds actual physical batch capability",
        ));
    }
    Ok(())
}
/// Exact signed future-capacity row derived by the same actual root genesis
/// planner. Read-only; never installs state or grants authority. Native
/// controlled qualification may compare its initial physical policy to this.
pub fn initial_capacity(
    body: &meta_protocol::root::genesis::RootGenesisBody,
    generation: u64,
    revision: u64,
    limits: crate::ApplyLimits,
    snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<meta_protocol::root::scope::GroupScopeCapacity> {
    let key = meta_protocol::root::scope::group_capacity_key(generation).map_err(err)?;
    let _ = (limits, snapshot_limits);
    let rows = planned_rows(body, generation, revision)?;
    let value = rows
        .into_iter()
        .find(|(k, _)| k == &key)
        .ok_or_else(|| err("canonical root planner missing capacity"))?
        .1;
    let (rev, capacity) =
        meta_protocol::root::scope::GroupScopeCapacity::decode(&value).map_err(err)?;
    if rev != revision {
        return Err(err("canonical root capacity revision mismatch"));
    }
    Ok(capacity)
}
fn planned_rows(
    body: &meta_protocol::root::genesis::RootGenesisBody,
    generation: u64,
    revision: u64,
) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let snapshot_limits = CommittedCapacity::from_root_genesis_body(body);
    let route = body.route(revision).map_err(err)?;
    let scope = ROOT_DIRECTORY_SCOPE;
    let process = RootActorProcess::for_actor(&body.admin).map_err(err)?;
    let authority_rows = [
        (
            directory::group_key(generation, &body.group.group_id).map_err(err)?,
            body.group.encode(revision).map_err(err)?,
        ),
        (
            directory::scope_key(generation, scope).map_err(err)?,
            route.encode().map_err(err)?,
        ),
        (
            directory::actor_enrollment_key(generation, body.admin.certificate_sha256)
                .map_err(err)?,
            body.admin.encode(revision).map_err(err)?,
        ),
        (
            process.key(generation).map_err(err)?,
            process.encode(revision).map_err(err)?,
        ),
    ];
    let mut budget = body.directory_budget.clone();
    budget.groups = 1;
    budget.scopes = 1;
    budget.actors = 1;
    budget.bytes = authority_rows.iter().try_fold(0u64, |sum, (k, v)| {
        sum.checked_add(
            u64::try_from(
                k.len()
                    .checked_add(v.len())
                    .ok_or_else(|| err("root genesis byte overflow"))?,
            )
            .map_err(err)?,
        )
        .ok_or_else(|| err("root genesis byte overflow"))
    })?;
    budget.validate().map_err(err)?;
    snapshot_limits.require_committed_budget(&body.receipt_budget)?;
    if !meta_protocol::root::emergency::preserves_emergency_directory(
        &budget,
        &body.group.cluster_incarnation,
    )
    .map_err(err)?
        || !meta_protocol::root::emergency::preserves_emergency_receipt(&body.receipt_budget)
            .map_err(err)?
    {
        return Err(err(
            "signed root genesis lacks explicit bounded emergency reserve",
        ));
    }
    let a = body.archive().map_err(err)?;
    let archive_limits = a.retention.limits(&body.receipt_budget).map_err(err)?;
    let scope_rows = [
        (
            state::route_key(generation, scope).map_err(err)?,
            state::encode_route(
                &route.binding().map_err(err)?,
                RootGenesisCommand::ACTIVATION_VERSION,
                revision,
            )
            .map_err(err)?,
        ),
        (
            state::clock_key(generation, scope).map_err(err)?,
            state::encode_clock(body.clock, revision).map_err(err)?,
        ),
        (
            state::receipt_budget_key(generation, scope).map_err(err)?,
            body.receipt_budget.encode(revision).map_err(err)?,
        ),
        (
            state::archive_root_key(generation, scope).map_err(err)?,
            a.root.encode(revision, archive_limits).map_err(err)?,
        ),
        (
            state::archive_retention_key(generation, scope).map_err(err)?,
            a.retention.encode(revision).map_err(err)?,
        ),
        (
            state::archive_transfer_key(generation, scope).map_err(err)?,
            a.transfer
                .encode(revision, archive_limits.max_object_bytes)
                .map_err(err)?,
        ),
        (
            state::archive_safety_key(generation, scope).map_err(err)?,
            a.barrier
                .encode(revision, archive_limits.max_object_bytes)
                .map_err(err)?,
        ),
        (
            directory::directory_budget_key(generation).map_err(err)?,
            budget.encode(revision).map_err(err)?,
        ),
        (
            meta_protocol::receipt::archive::backup::root_backup_key(generation).map_err(err)?,
            meta_protocol::receipt::archive::backup::RootBackupTransfer::empty()
                .encode(revision)
                .map_err(err)?,
        ),
        (
            meta_protocol::execution::owner::token_key(generation).map_err(err)?,
            meta_protocol::execution::owner::ExecutionTokenHighwater::initial()
                .encode(revision)
                .map_err(err)?,
        ),
    ];
    // Actual committed maxima must fit local complete retained snapshot before
    // a group can adopt the signed policy. No local policy substituted for it.
    let (recovery_records, recovery_bytes) =
        meta_protocol::snapshot::grant::scope_recovery_capacity(ROOT_DIRECTORY_SCOPE)
            .map_err(err)?;
    let cap_key = meta_protocol::root::scope::group_capacity_key(generation).map_err(err)?;
    let cap_empty = meta_protocol::root::scope::GroupScopeCapacity {
        max_records: body.max_group_records,
        max_bytes: body.max_group_bytes,
        reserved_records: 0,
        reserved_bytes: 0,
        reserved_hot_receipts: 0,
    };
    let cap_len = u64::try_from(
        cap_key
            .len()
            .checked_add(cap_empty.encode(revision).map_err(err)?.len())
            .ok_or_else(|| err("root group capacity row bytes overflow"))?,
    )
    .map_err(err)?;
    let pending_key =
        meta_protocol::root::scope::scope_recovery_pending_key(generation).map_err(err)?;
    let pending_value_max =
        meta_protocol::group::floor::advance::GroupRecoveryPending::max_encoded_bytes()
            .map_err(err)?;
    if pending_value_max > snapshot_limits.max_value_bytes
        || pending_key.len().saturating_sub(9) > snapshot_limits.max_key_bytes
    {
        return Err(err(
            "local physical snapshot cannot cover bounded scope recovery marker",
        ));
    }
    let pending_bytes = u64::try_from(
        pending_key
            .len()
            .checked_add(pending_value_max)
            .ok_or_else(|| err("scope recovery marker bound overflow"))?,
    )
    .map_err(err)?;
    let (anchor_records, anchor_bytes) =
        meta_protocol::root::anchor::root_anchor_capacity(generation).map_err(err)?;
    if snapshot_limits.max_key_bytes < 1024 || snapshot_limits.max_value_bytes < 1024 {
        return Err(err(
            "local snapshot cannot cover the single original root recovery anchor",
        ));
    }
    let floor_key =
        meta_protocol::group::floor::group_recovery_floor_key(generation).map_err(err)?;
    let floor_bound =
        meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().map_err(err)?;
    if floor_key.len().saturating_sub(9) > snapshot_limits.max_key_bytes
        || floor_bound > snapshot_limits.max_value_bytes
        || meta_protocol::receipt::archive::backup::max_encoded_bytes().map_err(err)?
            > snapshot_limits.max_value_bytes
    {
        return Err(err(
            "local physical snapshot cannot cover original backup/floor authority",
        ));
    }
    let floor_bytes = u64::try_from(
        floor_key
            .len()
            .checked_add(floor_bound)
            .ok_or_else(|| err("root recovery floor bound overflow"))?,
    )
    .map_err(err)?;
    let directory_records = budget
        .max_directory_records()
        .ok_or_else(|| err("root directory record count overflow"))?;
    if budget.max_groups > 1
        && meta_protocol::group::provision::GroupProvisionWitness::max_encoded_bytes()
            .map_err(err)?
            > snapshot_limits.max_value_bytes
    {
        return Err(err(
            "local snapshot cannot cover bounded group provisioning witness",
        ));
    }
    let records = directory_records
        .checked_add(body.receipt_budget.max_count)
        .and_then(|v| v.checked_add(u64::try_from(scope_rows.len()).ok()?))
        .and_then(|v| v.checked_add(4))
        .and_then(|v| v.checked_add(recovery_records))
        .and_then(|v| v.checked_add(anchor_records))
        .ok_or_else(|| err("root genesis snapshot quota overflow"))?;
    let scope_bytes = scope_rows
        .iter()
        .enumerate()
        .try_fold(0u64, |sum, (i, (k, v))| {
            let bound = match i {
                3 => meta_protocol::storage::max_encoded_envelope_bytes(
                    meta_protocol::object::MAX_ROOT_REF_BYTES + 256,
                )
                .map_err(err)?,
                4 => meta_protocol::storage::max_encoded_envelope_bytes(512).map_err(err)?,
                5 => meta_protocol::storage::max_encoded_envelope_bytes(64 * 1024).map_err(err)?,
                6 => meta_protocol::storage::max_encoded_envelope_bytes(
                    meta_protocol::receipt::archive::safety::MAX_BARRIER_BYTES,
                )
                .map_err(err)?,
                8 => meta_protocol::receipt::archive::backup::max_encoded_bytes().map_err(err)?,
                _ => v.len(),
            };
            sum.checked_add(
                u64::try_from(
                    k.len()
                        .checked_add(bound.max(v.len()))
                        .ok_or_else(|| err("root genesis scope bytes overflow"))?,
                )
                .map_err(err)?,
            )
            .ok_or_else(|| err("root genesis scope bytes overflow"))
        })?;
    let placeholder = RootGenesisCommitment {
        operator_signer_sha256: body.operator_signer_sha256,
        signed_manifest_sha256: [1; 32],
        root_genesis_sha256: body.digest().map_err(err)?,
        initial_membership_sha256: [2; 32],
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        committed_at: Some(PersistedLogId {
            term: 1,
            node_id: body.group.membership_log_id.node_id,
            index: 1,
        }),
        ready: None,
        retention_released: None,
    };
    let history = meta_protocol::root::genesis::RootGenesisHistory {
        marker: placeholder,
        canonical_genesis: body.canonical_bytes().map_err(err)?,
        canonical_ready: None,
        canonical_release: None,
    };
    let history_size = history.max_encoded_bytes().map_err(err)?;
    if history_size > snapshot_limits.max_value_bytes {
        return Err(err(
            "root genesis history future value exceeds local capability",
        ));
    }
    let history_bytes = u64::try_from(
        meta_protocol::root::genesis::root_genesis_history_key(generation)
            .map_err(err)?
            .len()
            .checked_add(history_size)
            .ok_or_else(|| err("root genesis history bound overflow"))?,
    )
    .map_err(err)?;
    let bytes = budget
        .max_bytes
        .checked_add(body.receipt_budget.max_bytes)
        .and_then(|v| v.checked_add(scope_bytes))
        .and_then(|v| v.checked_add(history_bytes))
        .and_then(|v| v.checked_add(recovery_bytes))
        .and_then(|v| v.checked_add(cap_len))
        .and_then(|v| v.checked_add(pending_bytes))
        .and_then(|v| v.checked_add(anchor_bytes))
        .and_then(|v| v.checked_add(floor_bytes))
        .ok_or_else(|| err("root genesis snapshot quota overflow"))?;
    if records > body.max_group_records
        || bytes > body.max_group_bytes
        || body.max_group_records > snapshot_limits.max_records
        || body.max_group_bytes > snapshot_limits.max_stream_bytes
    {
        return Err(err(
            "signed root policy exceeds complete local snapshot capability",
        ));
    }
    let mut rows: Vec<_> = authority_rows.into_iter().chain(scope_rows).collect();
    let cap = cap_empty
        .admit(records, bytes, body.receipt_budget.max_count)
        .map_err(err)?
        .ok_or_else(|| err("signed root group capacity cannot cover initial canonical roster"))?;
    rows.push((cap_key, cap.encode(revision).map_err(err)?));
    for (key, value) in &rows {
        if key.len().saturating_sub(9) > snapshot_limits.max_key_bytes
            || value.len() > snapshot_limits.max_value_bytes
        {
            return Err(err(
                "signed root genesis row exceeds local snapshot capability",
            ));
        }
    }
    Ok(rows)
}

/// One-time exact full initial roster acknowledgement. The actual peer
/// supervisor supplies only authenticated current-voter evidence. Deterministic
/// apply rechecks the original signed marker, exact current committed initial
/// membership and every canonical voter before releasing genesis log retention.
pub fn stage_ready(
    view: &ReadView<'_>,
    generation: u64,
    command: &meta_protocol::root::genesis::RootGenesisReadyCommand,
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    membership: &PersistedStoredMembership,
    batch: &mut AtomicBatch,
) -> io::Result<TypedResponse> {
    let limits = CommittedCapacity::from_view(view, generation)?;
    let previous = previous.ok_or_else(|| err("root genesis ready before applied membership"))?;
    let raw = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(err)?
        .ok_or_else(|| err("root genesis ready lacks original marker"))?;
    let mut marker = RootGenesisCommitment::decode(&raw).map_err(err)?;
    let proof = match command.proof() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::NotAdmitted {
                operation_id: Vec::new(),
                intent_sha256: [0; 32],
                applied_revision: applied.index,
            })
        }
    };
    let digest = match proof.digest() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::NotAdmitted {
                operation_id: Vec::new(),
                intent_sha256: [0; 32],
                applied_revision: applied.index,
            })
        }
    };
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&raw))
        .map_err(err)?;
    if let Some(ready) = marker.ready {
        if ready.proof_sha256 != digest || !ready.ready_at.at_or_before(previous) {
            return Err(err("root genesis release cannot be replaced"));
        }
        return Ok(TypedResponse::ControlApplied {
            applied_revision: ready.ready_at.index,
        });
    }
    if marker
        .committed_at
        .is_none_or(|v| !v.at_or_before(previous))
    {
        return Err(err("root genesis ready before exact committed genesis"));
    }
    marker
        .require_initial_membership(membership, limits.membership)
        .map_err(err)?;
    let root_key = directory::scope_key(generation, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = view
        .read(Family::State, &root_key)
        .map_err(err)?
        .ok_or_else(|| err("root genesis ready missing current root scope"))?;
    let root = directory::ScopeRoute::decode(&root_raw).map_err(err)?;
    if root.stable_scope_id != ROOT_DIRECTORY_SCOPE
        || root.directory_revision > previous.index
        || root.state != directory::RouteState::Active
        || root.transfer_id.is_some()
    {
        return Err(err("root genesis ready root scope mismatch"));
    }
    batch
        .compare(Family::State, &root_key, Some(&root_raw))
        .map_err(err)?;
    let group_key = directory::group_key(generation, &root.home_group_id).map_err(err)?;
    let group_raw = view
        .read(Family::State, &group_key)
        .map_err(err)?
        .ok_or_else(|| err("root genesis ready missing exact initial group"))?;
    let (rev, group) = directory::GroupDescriptor::decode(&group_raw).map_err(err)?;
    let nodes: Vec<_> = group
        .replica_nodes
        .iter()
        .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
        .collect();
    if rev > previous.index
        || group.cluster_incarnation != root.cluster_incarnation
        || group.group_id != root.home_group_id
        || membership.log_id != Some(group.membership_log_id)
        || membership.membership.configs != group.voter_configs
        || membership.membership.nodes != nodes
    {
        return Err(err(
            "root genesis ready exact initial group membership mismatch",
        ));
    }
    proof.require(&marker, &group, previous).map_err(err)?;
    batch
        .compare(Family::State, &group_key, Some(&group_raw))
        .map_err(err)?;
    let history_key =
        meta_protocol::root::genesis::root_genesis_history_key(generation).map_err(err)?;
    let history_raw = view
        .read(Family::State, &history_key)
        .map_err(err)?
        .ok_or_else(|| err("root genesis ready missing exact immutable history"))?;
    let mut history =
        meta_protocol::root::genesis::RootGenesisHistory::decode(&history_raw).map_err(err)?;
    if history.marker != marker {
        return Err(err("root genesis history and same physical marker differ"));
    }
    batch
        .compare(Family::State, &history_key, Some(&history_raw))
        .map_err(err)?;
    marker.ready = Some(meta_protocol::root::genesis::RootGenesisReadyMark {
        proof_sha256: digest,
        ready_at: applied,
    });
    history.marker = marker.clone();
    history.canonical_ready = Some(command.canonical_proof.clone());
    batch
        .put(Family::State, &history_key, &history.encode().map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::HardState,
            ROOT_GENESIS_KEY,
            &marker.encode().map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::ControlApplied {
        applied_revision: applied.index,
    })
}

/// Actual Stage14: the sole trusted supervisor verified every original voter
/// over authenticated peer transport. Deterministic Apply independently
/// compares all selected grant/role/anchor/backup/membership preimages, then
/// commits both the portable release history and the physical purge floor.
/// The floor is only the captured recoverable backup applied, not this new
/// release log, and future compaction cannot infer greater coverage.
pub fn stage_retention(
    view: &ReadView<'_>,
    generation: u64,
    command: &meta_protocol::root::genesis::RootGenesisRetentionCommand,
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    membership: &PersistedStoredMembership,
    batch: &mut AtomicBatch,
) -> io::Result<TypedResponse> {
    let limits = CommittedCapacity::from_view(view, generation)?;
    use meta_protocol::{
        group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
        receipt::archive::{
            backup::{root_backup_key, RootBackupTransfer},
            retention::ArchiveRetentionPolicy,
            transfer::{ArchiveAuthority, ArchiveTransferState},
        },
        root::genesis::{
            RootGenesisBody, RootGenesisHistory, RootGenesisRetentionRelease,
            RootRetentionRejection as Reject,
        },
        snapshot::role::{self, INSTALL, RETENTION},
        state::{AnchorState, OwnerIndex},
    };
    let reject = |reason| TypedResponse::RootRetentionRejected {
        applied_revision: applied.index,
        reason,
    };
    let Some(previous) = previous else {
        return Ok(reject(Reject::NotReady));
    };
    let need = |family, key: &[u8]| {
        view.read(family, key)
            .map_err(err)?
            .ok_or_else(|| err("root retention release selected mandatory row absent"))
    };
    let raw = need(Family::HardState, ROOT_GENESIS_KEY)?;
    let mut marker = RootGenesisCommitment::decode(&raw).map_err(err)?;
    let proof = match command.proof() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::NotAdmitted {
                operation_id: Vec::new(),
                intent_sha256: [0; 32],
                applied_revision: applied.index,
            })
        }
    };
    let digest = match proof.digest() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::NotAdmitted {
                operation_id: Vec::new(),
                intent_sha256: [0; 32],
                applied_revision: applied.index,
            })
        }
    };
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&raw))
        .map_err(err)?;
    let history_key =
        meta_protocol::root::genesis::root_genesis_history_key(generation).map_err(err)?;
    let history_raw = need(Family::State, &history_key)?;
    let mut history = RootGenesisHistory::decode(&history_raw).map_err(err)?;
    history.require_applied(previous).map_err(err)?;
    if history.marker != marker {
        return Err(err("root retention history/marker mismatch"));
    }
    batch
        .compare(Family::State, &history_key, Some(&history_raw))
        .map_err(err)?;
    if let Some(released) = &marker.retention_released {
        if released.proof_sha256 != digest || !released.released_at.at_or_before(previous) {
            return Ok(reject(Reject::StaleProof));
        }
        return Ok(TypedResponse::ControlApplied {
            applied_revision: released.released_at.index,
        });
    }
    let Some(ready) = marker.ready.as_ref() else {
        return Ok(reject(Reject::NotReady));
    };
    if !ready.ready_at.at_or_before(previous) {
        return Err(err("root ready boundary beyond selected previous"));
    }
    let ready_at = ready.ready_at;
    marker
        .require_initial_membership(membership, limits.membership)
        .map_err(err)?;
    let body = RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
    let scope = ROOT_DIRECTORY_SCOPE;
    let root_key = directory::scope_key(generation, scope).map_err(err)?;
    let root_raw = need(Family::State, &root_key)?;
    let root = directory::ScopeRoute::decode(&root_raw).map_err(err)?;
    let route = root.binding().map_err(err)?;
    if root.state != directory::RouteState::Active
        || root.transfer_id.is_some()
        || root.directory_revision > previous.index
    {
        return Ok(reject(Reject::StaleProof));
    }
    let directory_key = directory::directory_budget_key(generation).map_err(err)?;
    let directory_raw = need(Family::State, &directory_key)?;
    let (dr, directory) = directory::DirectoryBudget::decode(&directory_raw).map_err(err)?;
    if dr > previous.index {
        return Err(err("root directory budget beyond previous applied"));
    }
    if directory.groups != 1 || directory.scopes != 1 || directory.transfers != 0 {
        return Ok(reject(Reject::StaleProof));
    }
    batch
        .compare(Family::State, &directory_key, Some(&directory_raw))
        .map_err(err)?;
    let physical_key = state::route_key(generation, scope).map_err(err)?;
    let physical_raw = need(Family::State, &physical_key)?;
    let (pr, physical, activation) = state::decode_route(&physical_raw).map_err(err)?;
    if pr > previous.index {
        return Err(err("root physical route beyond applied"));
    }
    if physical != route || activation != RootGenesisCommand::ACTIVATION_VERSION {
        return Ok(reject(Reject::StaleProof));
    }
    batch
        .compare(Family::State, &physical_key, Some(&physical_raw))
        .map_err(err)?;
    let clock_key = state::clock_key(generation, scope).map_err(err)?;
    let clock_raw = need(Family::State, &clock_key)?;
    let (cr, clock_floor) = state::decode_clock(&clock_raw).map_err(err)?;
    if cr > previous.index {
        return Err(err("root clock beyond applied"));
    }
    let now = command.observed_at;
    if now < clock_floor {
        return Ok(reject(Reject::ClockRegression));
    }
    batch
        .compare(Family::State, &clock_key, Some(&clock_raw))
        .map_err(err)?;
    let policy_key = state::archive_retention_key(generation, scope).map_err(err)?;
    let policy_raw = need(Family::State, &policy_key)?;
    let (pr, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    if pr > previous.index || policy.scope_id != scope {
        return Err(err("root retention policy selected mismatch"));
    }
    let required = policy.required_archive_horizon(now).map_err(err)?;
    batch
        .compare(Family::State, &policy_key, Some(&policy_raw))
        .map_err(err)?;
    let backup_key = root_backup_key(generation).map_err(err)?;
    let backup_raw = need(Family::State, &backup_key)?;
    let (br, backup) = RootBackupTransfer::decode(&backup_raw).map_err(err)?;
    backup.require_applied(br, previous).map_err(err)?;
    let transfer_key = state::archive_transfer_key(generation, scope).map_err(err)?;
    let transfer_raw = need(Family::State, &transfer_key)?;
    let (tr, transfer) =
        ArchiveTransferState::decode(&transfer_raw, policy.max_object_bytes).map_err(err)?;
    if tr > previous.index {
        return Err(err("root archive transfer beyond applied"));
    }
    backup.require_owner(&transfer).map_err(err)?;
    let Some(completed) = backup.completed.as_ref() else {
        return Ok(reject(Reject::StaleProof));
    };
    if completed.purpose != meta_protocol::receipt::archive::backup::BackupPurpose::InitialRoot
        || backup.attempt.is_some()
        || !transfer.active.is_idle()
        || completed.completed_at != proof.completed_at
        || completed.proof != proof.backup
        || !completed.completed_at.at_or_before(previous)
        || proof
            .backup
            .require(
                &route.cluster_incarnation,
                &route.group_id,
                ready_at.index,
                required,
                now,
            )
            .is_err()
        || proof.acks.iter().any(|a| a.retained_through < required)
    {
        return Ok(reject(Reject::StaleProof));
    }
    batch
        .compare(Family::State, &backup_key, Some(&backup_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &transfer_key, Some(&transfer_raw))
        .map_err(err)?;
    let role_key = role::role_key(generation, scope).map_err(err)?;
    let role_raw = need(Family::State, &role_key)?;
    let slots =
        meta_protocol::scope::recovery::slots::RecoveryRoleSlots::decode(&role_raw).map_err(err)?;
    let Some(v) = slots.current.as_ref() else {
        return Ok(reject(Reject::PermissionDenied));
    };
    let role = v.record.clone();
    let credential = role.credential_sha256;
    let role_sha = v.record_sha256().map_err(err)?;
    let actor = role.actor.clone();
    if actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
        return Ok(reject(Reject::PermissionDenied));
    }
    let anchor_key = state::anchor_key(generation, scope, &actor.execution_id).map_err(err)?;
    let anchor_raw = need(Family::State, &anchor_key)?;
    let (ar, anchor) = AnchorState::decode(&anchor_raw).map_err(err)?;
    if ar > previous.index {
        return Err(err("root recovery anchor beyond applied"));
    }
    let owner_key = state::owner_index_key(
        generation,
        scope,
        &actor.owner_id,
        &actor.owner_incarnation,
        &actor.execution_id,
    )
    .map_err(err)?;
    let owner_raw = need(Family::Auxiliary, &owner_key)?;
    let (oir, owner) = OwnerIndex::decode(&owner_raw).map_err(err)?;
    if oir > previous.index
        || owner.token != anchor.anchor.fencing_token
        || owner.version != anchor.version
    {
        return Err(err("root recovery original anchor/owner index mismatch"));
    }
    batch
        .compare(Family::State, &anchor_key, Some(&anchor_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &owner_key, Some(&owner_raw))
        .map_err(err)?;
    let mut pre = crate::snapshot::admin::AdminPreimages::default();
    let Some((current_role, current_role_sha, facts)) =
        crate::snapshot::admin::require_current_admin(
            view,
            generation,
            &route,
            &actor,
            &anchor,
            credential,
            INSTALL | RETENTION,
            previous,
            limits.membership,
            clock_floor,
            now,
            &mut pre,
        )?
    else {
        return Ok(reject(Reject::PermissionDenied));
    };
    if current_role != role
        || current_role_sha != role_sha
        || facts.group != body.group
        || facts
            .group
            .require_current_membership(membership, previous)
            .is_err()
        || proof.require(&marker, &facts.group, previous).is_err()
    {
        return Ok(reject(Reject::StaleProof));
    }
    let authority = ArchiveAuthority {
        actor,
        credential_sha256: credential,
        scoped_role_sha256: role_sha,
    };
    let mut selected = Vec::new();
    if !crate::root::backup::require_capture_grants(
        view,
        generation,
        previous,
        &route,
        now,
        clock_floor,
        &authority,
        &anchor,
        &role,
        &facts,
        ready_at,
        proof.backup.applied(),
        &mut selected,
    )? || selected.len() != proof.acks.len()
    {
        return Ok(reject(Reject::StaleProof));
    }
    let mut authorization_valid_through = role.expires_at.min(anchor.anchor.expires_at);
    for ((key, value), ack) in selected.iter().zip(&proof.acks) {
        let slots = meta_protocol::scope::recovery::slots::RecoveryGrantSlots::decode(value)
            .map_err(err)?;
        let Some(v) = slots.current.as_ref() else {
            return Ok(reject(Reject::PermissionDenied));
        };
        let grant = &v.record;
        authorization_valid_through = authorization_valid_through.min(grant.expires_at);
        let grant_sha = v.record_sha256().map_err(err)?;
        if grant.target.node_id != ack.node_id
            || grant.issued_log != ack.grant_issued_at
            || grant_sha != ack.grant_sha256
            || role_sha != ack.role_sha256
            || !completed.completed_at.at_or_before(ack.local_applied)
        {
            return Ok(reject(Reject::StaleProof));
        }
        batch
            .compare(Family::State, key, Some(value))
            .map_err(err)?;
    }
    if authorization_valid_through <= now {
        return Ok(reject(Reject::PermissionDenied));
    }
    pre.stage(batch)?;
    let floor_key = group_recovery_floor_key(generation).map_err(err)?;
    if view.read(Family::State, &floor_key).map_err(err)?.is_some() {
        return Err(err("root initial recovery floor exists before release"));
    }
    batch
        .compare(Family::State, &floor_key, None)
        .map_err(err)?;
    let floor = GroupRecoveryFloor {
        cluster_incarnation: route.cluster_incarnation.clone(),
        group_id: route.group_id.clone(),
        membership: facts.group.membership_log_id,
        recorded_at: applied,
        qualification_scope: None,
        advanced_from: None,
        retained_through: proof.backup.minimum_retained_through().min(
            proof
                .acks
                .iter()
                .map(|a| a.retained_through)
                .min()
                .ok_or_else(|| err("empty initial recovery voter proof"))?,
        ),
        max_archive_protection_millis: policy.min_archive_protection_millis,
        authorization_valid_through,
        invalidated_at: None,
        proof_sha256: digest,
        captured_archive: completed.captured_archive.clone(),
        backup: proof.backup.clone(),
    };
    marker.retention_released = Some(RootGenesisRetentionRelease {
        proof_sha256: digest,
        released_at: applied,
    });
    history.marker = marker.clone();
    history.canonical_release = Some(command.canonical_proof.clone());
    let floor_value = floor.encode().map_err(err)?;
    let history_value = history.encode().map_err(err)?;
    if floor_value.len() > limits.max_value_bytes || history_value.len() > limits.max_value_bytes {
        return Ok(reject(Reject::Capacity));
    }
    batch
        .put(Family::State, &floor_key, &floor_value)
        .map_err(err)?;
    batch
        .put(Family::State, &history_key, &history_value)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, applied.index).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::HardState,
            ROOT_GENESIS_KEY,
            &marker.encode().map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::ControlApplied {
        applied_revision: applied.index,
    })
}
