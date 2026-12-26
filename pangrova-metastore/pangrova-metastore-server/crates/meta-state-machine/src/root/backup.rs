//! Original root-only backup attempt, staged by the one existing ArchiveControl
//! and selected ApplyCore. No provider I/O, alternate commit or raw setter.
use crate::CommittedCapacity;
use meta_common::digest::sha256 as sha;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedResponse},
    receipt::archive::{
        backup::{
            root_backup_key, BackupCapture, BackupPurpose, RootBackupAction, RootBackupTransfer,
        },
        control::{ArchiveControlOutcome, ArchiveControlRejection},
        retention::ArchiveRetentionPolicy,
        transfer::{ArchiveAuthority, ArchiveTransferState},
    },
    root::directory::{self, DirectoryBudget, ROOT_DIRECTORY_SCOPE},
    root::genesis::{self, RootGenesisBody, RootGenesisCommitment, RootGenesisHistory},
    snapshot::grant,
    snapshot::role::{RootAdminFacts, SnapshotArchiveAdminRole},
    state::{self, AnchorState},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("original root backup control state absent"))
}
fn prior(rev: u64, applied: PersistedLogId) -> io::Result<()> {
    if rev > applied.index {
        return Err(err("root backup original control revision exceeds applied"));
    }
    Ok(())
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
    clock: InstantValue,
    floor: InstantValue,
    policy: &ArchiveRetentionPolicy,
    transfer: &ArchiveTransferState,
    actor: &ArchiveAuthority,
    anchor: Option<&AnchorState>,
    admin: Option<&(SnapshotArchiveAdminRole, RootAdminFacts)>,
    admin_preimages: &mut crate::snapshot::AdminPreimages,
    action: &RootBackupAction,
    original: &[(&Vec<u8>, &Vec<u8>)],
    transfer_key: &[u8],
    clock_key: &[u8],
    anchor_raw: Option<(&Vec<u8>, &Vec<u8>)>,
    batch: &mut AtomicBatch,
    snapshot: CommittedCapacity,
    max_archive_object: u64,
) -> io::Result<TypedResponse> {
    use ArchiveControlRejection::*;
    let revision = applied.index;
    let sequence = transfer.highwater;
    let denied = |reason| {
        Ok(TypedResponse::ArchiveControl {
            applied_revision: revision,
            sequence,
            outcome: ArchiveControlOutcome::NotAdmitted(reason),
        })
    };
    if route.scope_id != ROOT_DIRECTORY_SCOPE || transfer.scope_id != ROOT_DIRECTORY_SCOPE {
        return denied(StaleRoute);
    }
    let marker_raw = need(view, Family::HardState, genesis::ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    let Some(ready) = marker.ready.as_ref() else {
        return denied(ActorOrTransferUnavailable);
    };
    if !ready.ready_at.at_or_before(previous) {
        return denied(ActorOrTransferUnavailable);
    }
    let history_key = genesis::root_genesis_history_key(generation).map_err(err)?;
    let history_raw = need(view, Family::State, &history_key)?;
    let history = RootGenesisHistory::decode(&history_raw).map_err(err)?;
    history.require_applied(previous).map_err(err)?;
    if history.marker != marker {
        return Err(err("root backup exact local marker/history mismatch"));
    }
    let body = RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
    let directory_key = directory::directory_budget_key(generation).map_err(err)?;
    let directory_raw = need(view, Family::State, &directory_key)?;
    let (rev, directory) = DirectoryBudget::decode(&directory_raw).map_err(err)?;
    prior(rev, previous)?;
    if directory.transfers != 0
        || if marker.retention_released.is_none() {
            directory.groups != 1 || directory.scopes != 1
        } else {
            directory.groups == 0 || directory.scopes == 0
        }
    {
        return denied(RetentionNotSafe);
    }
    let key = root_backup_key(generation).map_err(err)?;
    let raw = need(view, Family::State, &key)?;
    let (rev, current) = RootBackupTransfer::decode(&raw).map_err(err)?;
    prior(rev, previous)?;
    current.require_owner(transfer).map_err(err)?;
    current.require_applied(rev, previous).map_err(err)?;
    if !action.is_ack() {
        let Some((_, facts)) = admin else {
            return denied(ActorOrTransferUnavailable);
        };
        if marker.retention_released.is_none() && facts.group != body.group
            || facts.root.stable_scope_id != ROOT_DIRECTORY_SCOPE
            || facts.target.binding().map_err(err)? != *route
        {
            return denied(ActorOrTransferUnavailable);
        }
    }
    let mut transfer_write = None;
    let mut selected_grants = Vec::new();
    let mut scope_plan = None;
    // An existing exact late original ACK is custody only. Every fresh root
    // backup effect after initial release binds one actual pending attempt and
    // rechecks the same complete selected voter roster as eventual Stage16.
    let requested = match action {
        RootBackupAction::Begin {
            purpose,
            manifest,
            content_sha256,
            required_through,
        } => Some((
            purpose.clone(),
            BackupCapture::from_manifest(
                purpose.clone(),
                manifest,
                *content_sha256,
                *required_through,
                snapshot.protocol_snapshot_limits(),
                &route.cluster_incarnation,
                &route.group_id,
            )
            .ok(),
        )),
        _ => current
            .attempt
            .as_ref()
            .map(|a| (a.capture.purpose.clone(), Some(a.capture.clone()))),
    };
    if !action.is_ack()
        && !matches!(
            action,
            RootBackupAction::Claim { .. }
                | RootBackupAction::Confirm { .. }
                | RootBackupAction::Abandon { .. }
        )
    {
        match requested {
            Some((BackupPurpose::InitialRoot, Some(_))) if marker.retention_released.is_none() => {}
            Some((BackupPurpose::ScopeRecovery(p), Some(capture)))
                if marker.retention_released.is_some() =>
            {
                let Some((_, facts)) = admin else {
                    return denied(ActorOrTransferUnavailable);
                };
                let pending_key =
                    meta_protocol::root::scope::scope_recovery_pending_key(generation)
                        .map_err(err)?;
                let pending_raw = need(view, Family::State, &pending_key)?;
                let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(
                    pending,
                ) = meta_protocol::group::floor::advance::GroupRecoveryPending::decode(
                    &pending_raw,
                )
                .map_err(err)?
                else {
                    return denied(RetentionNotSafe);
                };
                let floor_key = meta_protocol::group::floor::group_recovery_floor_key(generation)
                    .map_err(err)?;
                let floor_raw = need(view, Family::State, &floor_key)?;
                let old_floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&floor_raw)
                    .map_err(err)?;
                old_floor.require_applied(previous).map_err(err)?;
                let dir_key =
                    directory::scope_key(generation, &pending.route.scope_id).map_err(err)?;
                let dir_raw = need(view, Family::State, &dir_key)?;
                let route_key =
                    state::route_key(generation, &pending.route.scope_id).map_err(err)?;
                let route_raw = need(view, Family::State, &route_key)?;
                let Some(plan) = crate::scope::recovery::roster::prepare_capture_roster(
                    view,
                    generation,
                    previous,
                    applied,
                    &pending,
                    &facts.group,
                    route,
                    &old_floor,
                    capture.applied,
                    clock,
                    floor,
                    snapshot.membership,
                )?
                else {
                    return denied(RetentionNotSafe);
                };
                if plan.roster.purpose != p || capture.required_through < plan.required_horizon() {
                    return denied(RetentionNotSafe);
                }
                admin_preimages.add(pending_key, Some(pending_raw))?;
                admin_preimages.add(floor_key, Some(floor_raw))?;
                admin_preimages.add(dir_key, Some(dir_raw))?;
                admin_preimages.add(route_key, Some(route_raw))?;
                scope_plan = Some(plan);
            }
            Some((BackupPurpose::FloorAdvance(purpose), Some(capture)))
                if marker.retention_released.is_some() =>
            {
                let Some((_, facts)) = admin else {
                    return denied(ActorOrTransferUnavailable);
                };
                let pk = meta_protocol::root::scope::scope_recovery_pending_key(generation)
                    .map_err(err)?;
                let pr = need(view, Family::State, &pk)?;
                let meta_protocol::group::floor::advance::GroupRecoveryPending::FloorAdvance(
                    pending,
                ) = meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&pr)
                    .map_err(err)?
                else {
                    return denied(RetentionNotSafe);
                };
                if pending.issuer != *actor {
                    return denied(ActorOrTransferUnavailable);
                }
                let fk = meta_protocol::group::floor::group_recovery_floor_key(generation)
                    .map_err(err)?;
                let fr = need(view, Family::State, &fk)?;
                let old =
                    meta_protocol::group::floor::GroupRecoveryFloor::decode(&fr).map_err(err)?;
                old.require_applied(previous).map_err(err)?;
                let group_raw = need(
                    view,
                    Family::State,
                    &directory::group_key(generation, &route.group_id).map_err(err)?,
                )?;
                let mut selected = crate::snapshot::AdminPreimages::default();
                let Some(plan) = crate::recovery::floor::prepare_floor_roster(
                    view,
                    generation,
                    previous,
                    &pending,
                    &pr,
                    &facts.group,
                    &group_raw,
                    route,
                    &old,
                    &fr,
                    capture.applied,
                    clock,
                    &mut selected,
                )?
                else {
                    return denied(RetentionNotSafe);
                };
                if plan.roster.roster.purpose != purpose
                    || capture.required_through < plan.roster.required_horizon
                {
                    return denied(RetentionNotSafe);
                }
                selected.add(pk, Some(pr))?;
                selected.add(fk, Some(fr))?;
                let mut outer: Vec<(&[u8], &[u8])> = original
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect();
                outer.push((history_key.as_slice(), history_raw.as_slice()));
                outer.push((directory_key.as_slice(), directory_raw.as_slice()));
                outer.push((key.as_slice(), raw.as_slice()));
                if let Some((k, v)) = anchor_raw {
                    outer.push((k.as_slice(), v.as_slice()));
                }
                admin_preimages.merge_excluding(
                    selected,
                    &outer,
                    &[(genesis::ROOT_GENESIS_KEY, &marker_raw)],
                )?;
            }
            _ => return denied(RetentionNotSafe),
        }
    }

    let next = match action {
        RootBackupAction::Begin {
            purpose,
            manifest,
            content_sha256,
            required_through,
        } => {
            let Some(anchor) = anchor else {
                return denied(ActorOrTransferUnavailable);
            };
            let Some((role, facts)) = admin else {
                return denied(ActorOrTransferUnavailable);
            };
            let capture = match BackupCapture::from_manifest(
                purpose.clone(),
                manifest,
                *content_sha256,
                *required_through,
                snapshot.protocol_snapshot_limits(),
                &route.cluster_incarnation,
                &route.group_id,
            ) {
                Ok(v) => v,
                Err(_) => return denied(InvalidProof),
            };
            if capture.applied != previous
                || !ready.ready_at.at_or_before(capture.applied)
                || capture.applied.index <= ready.ready_at.index
                || *required_through < policy.required_archive_horizon(clock).map_err(err)?
            {
                return denied(RetentionNotSafe);
            }
            // Every actual original voter already has a current committed local root
            // grant valid for the captured full LogId. Later peer evidence independently
            // verifies the exact immutable provider stream and local apply.
            if *purpose == BackupPurpose::InitialRoot
                && !require_capture_grants(
                    view,
                    generation,
                    previous,
                    route,
                    clock,
                    floor,
                    actor,
                    anchor,
                    role,
                    facts,
                    ready.ready_at,
                    capture.applied,
                    &mut selected_grants,
                )?
            {
                return denied(ActorOrTransferUnavailable);
            }
            let Some(captured_archive) = selected_archive_roster(
                view,
                generation,
                previous,
                route,
                &facts.group,
                directory.scopes,
                purpose,
                admin_preimages,
            )?
            else {
                return denied(RetentionNotSafe);
            };
            match current.begin(
                transfer,
                actor.clone(),
                anchor,
                clock,
                capture,
                manifest.clone(),
                captured_archive,
                applied,
                max_archive_object,
            ) {
                Ok((n, t)) => {
                    transfer_write = Some(t);
                    Ok(n)
                }
                Err(e) => Err(e),
            }
        }
        RootBackupAction::Claim { sequence } => match anchor {
            Some(a) => current.claim(transfer, actor.clone(), a, clock, *sequence),
            None => return denied(ActorOrTransferUnavailable),
        },
        RootBackupAction::Start {
            sequence,
            kind,
            absolute_deadline,
        } => {
            let (Some(a), Some((role, facts))) = (anchor, admin) else {
                return denied(ActorOrTransferUnavailable);
            };
            if *absolute_deadline > role.expires_at {
                return denied(ActorOrTransferUnavailable);
            }
            let Some(attempt) = current.attempt.as_ref() else {
                return denied(ActorOrTransferUnavailable);
            };
            if attempt.capture.purpose == BackupPurpose::InitialRoot
                && !require_capture_grants(
                    view,
                    generation,
                    previous,
                    route,
                    clock,
                    floor,
                    actor,
                    a,
                    role,
                    facts,
                    ready.ready_at,
                    attempt.capture.applied,
                    &mut selected_grants,
                )?
            {
                return denied(ActorOrTransferUnavailable);
            }
            current.start(
                transfer,
                actor,
                a,
                clock,
                *sequence,
                *kind,
                *absolute_deadline,
                applied,
            )
        }
        RootBackupAction::ProviderAdmit {
            sequence,
            kind,
            start_log,
            provider_certificate_sha256,
            provider_enrollment_revision,
            claim_id,
        } => {
            let Some(a) = anchor else {
                return denied(ActorOrTransferUnavailable);
            };
            let Some((role, facts)) = admin else {
                return denied(ActorOrTransferUnavailable);
            };
            let Some(attempt) = current.attempt.as_ref() else {
                return denied(ActorOrTransferUnavailable);
            };
            let slot = match kind {
                meta_protocol::receipt::archive::backup::BackupSlotKind::Manifest => {
                    &attempt.manifest
                }
                meta_protocol::receipt::archive::backup::BackupSlotKind::Content => {
                    &attempt.content
                }
            };
            if slot.started_deadline.is_none_or(|d| d > role.expires_at)
                || slot.started_required_through != Some(attempt.capture.required_through)
            {
                return denied(ActorOrTransferUnavailable);
            }
            if attempt.capture.purpose == BackupPurpose::InitialRoot
                && !require_capture_grants(
                    view,
                    generation,
                    previous,
                    route,
                    clock,
                    floor,
                    actor,
                    a,
                    role,
                    facts,
                    ready.ready_at,
                    attempt.capture.applied,
                    &mut selected_grants,
                )?
            {
                return denied(ActorOrTransferUnavailable);
            }
            let Some(provider) = crate::archive::control::read_current_archive_provider(
                view,
                generation,
                previous,
                route,
                *provider_certificate_sha256,
                *provider_enrollment_revision,
                admin_preimages,
            )?
            else {
                return denied(ActorOrTransferUnavailable);
            };
            // Actual mTLS provider receives permission only from the first known
            // durable admission response. Shared slot checks the exact original
            // START owner, never a later higher fence.
            current.admit_provider(
                transfer, actor, a, clock, *sequence, *kind, *start_log, provider, *claim_id,
                applied,
            )
        }
        RootBackupAction::Acknowledge {
            sequence,
            kind,
            claim,
            original,
        } => {
            let Some(a) = current.attempt.as_ref() else {
                return denied(ActorOrTransferUnavailable);
            };
            let slot = match kind {
                meta_protocol::receipt::archive::backup::BackupSlotKind::Manifest => &a.manifest,
                meta_protocol::receipt::archive::backup::BackupSlotKind::Content => &a.content,
            };
            crate::archive::control::require_original_provider_slot_custody(
                view,
                generation,
                previous,
                route,
                slot,
                admin_preimages,
            )?;
            current.acknowledge(
                transfer,
                actor,
                *sequence,
                *kind,
                claim,
                original.clone(),
                applied,
            )
        }
        RootBackupAction::Confirm {
            sequence,
            kind,
            original,
            observed_sha256,
            retention,
        } => match anchor {
            Some(a) => current.confirm(
                transfer,
                actor,
                a,
                clock,
                *sequence,
                *kind,
                original,
                *observed_sha256,
                retention.clone(),
                applied,
            ),
            None => return denied(ActorOrTransferUnavailable),
        },
        RootBackupAction::Abandon {
            sequence,
            reserved_at,
            manifest_sha256,
            content_sha256,
        } => {
            let Some(a) = anchor else {
                return denied(ActorOrTransferUnavailable);
            };
            let Some(_) = admin else {
                return denied(ActorOrTransferUnavailable);
            };
            let Some(attempt) = current.attempt.as_ref() else {
                return denied(ActorOrTransferUnavailable);
            };
            if !abandon_purpose_selected(view, generation, &marker, &attempt.capture.purpose)? {
                return denied(RetentionNotSafe);
            }
            match current.abandon(
                transfer,
                actor,
                a,
                clock,
                *sequence,
                *reserved_at,
                *manifest_sha256,
                *content_sha256,
                applied,
                max_archive_object,
            ) {
                Ok((n, t)) => {
                    transfer_write = Some(t);
                    Ok(n)
                }
                Err(e) => Err(e),
            }
        }
        RootBackupAction::Finish {
            sequence,
            manifest,
            proof,
        } => {
            let (Some(a), Some((role, facts))) = (anchor, admin) else {
                return denied(ActorOrTransferUnavailable);
            };
            let Some(attempt) = current.attempt.as_ref() else {
                return denied(ActorOrTransferUnavailable);
            };
            if attempt.capture.purpose == BackupPurpose::InitialRoot
                && !require_capture_grants(
                    view,
                    generation,
                    previous,
                    route,
                    clock,
                    floor,
                    actor,
                    a,
                    role,
                    facts,
                    ready.ready_at,
                    attempt.capture.applied,
                    &mut selected_grants,
                )?
            {
                return denied(ActorOrTransferUnavailable);
            }
            match current.finish(
                transfer,
                actor,
                a,
                clock,
                *sequence,
                manifest,
                proof.clone(),
                applied,
                snapshot.protocol_snapshot_limits(),
                &route.group_id,
                max_archive_object,
            ) {
                Ok((n, t)) => {
                    transfer_write = Some(t);
                    Ok(n)
                }
                Err(e) => Err(e),
            }
        }
    };
    let next = match next {
        Ok(v) => v,
        Err(_) => return denied(UnknownHeld),
    };
    let next_bytes = next.encode(revision).map_err(err)?;
    let next_sequence = transfer_write.as_ref().map_or(sequence, |v| v.highwater);
    for (k, v) in original {
        batch.compare(Family::State, k, Some(v)).map_err(err)?
    }
    batch
        .compare(
            Family::HardState,
            genesis::ROOT_GENESIS_KEY,
            Some(&marker_raw),
        )
        .map_err(err)?;
    for (k, v) in [
        (&history_key, &history_raw),
        (&directory_key, &directory_raw),
        (&key, &raw),
    ] {
        batch.compare(Family::State, k, Some(v)).map_err(err)?;
    }
    if let Some(plan) = scope_plan {
        plan.stage_capture(
            admin_preimages,
            anchor_raw.map(|(k, _)| k.as_slice()),
            batch,
        )?;
    }
    if let Some((k, v)) = anchor_raw {
        batch.compare(Family::State, k, Some(v)).map_err(err)?
    }
    for (k, v) in selected_grants {
        batch.compare(Family::State, &k, Some(&v)).map_err(err)?;
    }
    // No independent commit: original state/role/grant/transfer/progress and
    // original one-shot START/ACK proof are all one sync ApplyCore transaction.
    std::mem::take(admin_preimages).stage(batch)?;
    if let Some(t) = transfer_write {
        batch
            .put(
                Family::State,
                transfer_key,
                &t.encode(revision, max_archive_object).map_err(err)?,
            )
            .map_err(err)?;
    }
    batch.put(Family::State, &key, &next_bytes).map_err(err)?;
    batch
        .put(
            Family::State,
            clock_key,
            &state::encode_clock(clock, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::ArchiveControl {
        applied_revision: revision,
        sequence: next_sequence,
        outcome: ArchiveControlOutcome::Updated {
            state_sha256: sha(&next_bytes),
        },
    })
}

/// An active attempt may be abandoned only while its exact captured purpose is
/// still the selected pending recovery (or the initial unreleased root). This
/// binds abandon to the attempt's own purpose and revision without granting
/// any new capture authority or touching the proven floor.
fn abandon_purpose_selected(
    view: &ReadView<'_>,
    generation: u64,
    marker: &RootGenesisCommitment,
    purpose: &BackupPurpose,
) -> io::Result<bool> {
    let pending_key =
        meta_protocol::root::scope::scope_recovery_pending_key(generation).map_err(err)?;
    if marker.retention_released.is_none() {
        return Ok(view
            .read(Family::State, &pending_key)
            .map_err(err)?
            .is_none()
            && matches!(purpose, BackupPurpose::InitialRoot));
    }
    let Some(raw) = view.read(Family::State, &pending_key).map_err(err)? else {
        return Ok(false);
    };
    let digest = sha(&raw);
    Ok(
        match (
            meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw)
                .map_err(err)?,
            purpose,
        ) {
            (
                meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending),
                BackupPurpose::ScopeRecovery(p),
            ) => {
                p.pending_scope_id == pending.route.scope_id
                    && p.pending_created == pending.created
                    && p.pending_sha256 == digest
            }
            (
                meta_protocol::group::floor::advance::GroupRecoveryPending::FloorAdvance(pending),
                BackupPurpose::FloorAdvance(p),
            ) => {
                p.created == pending.created
                    && p.prior == pending.prior
                    && p.pending_sha256 == digest
            }
            _ => false,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn require_capture_grants(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    route: &MetaScopeRoute,
    clock: InstantValue,
    floor: InstantValue,
    actor: &ArchiveAuthority,
    anchor: &AnchorState,
    role: &SnapshotArchiveAdminRole,
    facts: &RootAdminFacts,
    ready_at: PersistedLogId,
    captured: PersistedLogId,
    selected: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> io::Result<bool> {
    require_grants(
        view, generation, previous, route, clock, floor, actor, anchor, role, facts, ready_at,
        captured, true, selected,
    )
}
#[allow(clippy::too_many_arguments)]
pub fn require_floor_read_grants(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    route: &MetaScopeRoute,
    clock: InstantValue,
    floor: InstantValue,
    actor: &ArchiveAuthority,
    anchor: &AnchorState,
    role: &SnapshotArchiveAdminRole,
    facts: &RootAdminFacts,
    ready_at: PersistedLogId,
    incoming: PersistedLogId,
    selected: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> io::Result<bool> {
    require_grants(
        view, generation, previous, route, clock, floor, actor, anchor, role, facts, ready_at,
        incoming, false, selected,
    )
}
#[allow(clippy::too_many_arguments)]
fn require_grants(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    route: &MetaScopeRoute,
    clock: InstantValue,
    floor: InstantValue,
    actor: &ArchiveAuthority,
    anchor: &AnchorState,
    role: &SnapshotArchiveAdminRole,
    facts: &RootAdminFacts,
    ready_at: PersistedLogId,
    captured: PersistedLogId,
    initial: bool,
    selected: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> io::Result<bool> {
    for node in &facts.group.replica_nodes {
        if !node.voter {
            if initial {
                return Ok(false);
            }
            continue;
        }
        let k = grant::grant_key(generation, ROOT_DIRECTORY_SCOPE, node.placement.node_id)
            .map_err(err)?;
        let Some(v) = view.read(Family::State, &k).map_err(err)? else {
            return Ok(false);
        };
        let slots =
            meta_protocol::scope::recovery::slots::RecoveryGrantSlots::decode(&v).map_err(err)?;
        let Some(version) = slots.current.as_ref() else {
            return Ok(false);
        };
        let grant = &version.record;
        if grant.issued_log.index <= ready_at.index
            || !ready_at.at_or_before(grant.issued_log)
            || !role.issued_at.at_or_before(grant.issued_log)
            || (initial && !grant.last_change_log.at_or_before(captured))
            || grant.original_authority_sha256 != actor.scoped_role_sha256
            || role.actor != actor.actor
            || grant
                .require_current(
                    route,
                    &node.placement,
                    &actor.actor,
                    actor.credential_sha256,
                    anchor,
                    previous,
                    captured,
                    floor,
                    clock,
                )
                .is_err()
        {
            return Ok(false);
        }
        selected.push((k, v));
    }
    Ok(true)
}
/// Immutable backup provenance only. Reads the exact entire current scope
/// roster in the same selected cut as Begin; no caller root/namespace can be
/// supplied and no later mutable root is silently used for archived reads.
#[allow(clippy::too_many_arguments)]
fn selected_archive_roster(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    root_route: &MetaScopeRoute,
    group: &directory::GroupDescriptor,
    count: u64,
    purpose: &BackupPurpose,
    pre: &mut crate::snapshot::AdminPreimages,
) -> io::Result<Option<meta_protocol::receipt::archive::roster::CapturedArchiveRoster>> {
    use meta_protocol::{
        receipt::archive::{
            roster::{CapturedArchiveRoster, CapturedArchiveScope},
            ArchiveRoot,
        },
        root::directory::{RouteState, ScopeRoute},
        scope::recovery::roster::MAX_RECOVERY_SCOPES,
    };
    use meta_storage::{ScanStart, StateFamily};
    if count == 0 || count > MAX_RECOVERY_SCOPES as u64 {
        return Ok(None);
    }
    let (lo, hi) = directory::scope_range(g).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut scopes = Vec::new();
    loop {
        let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("captured archive exact scope cursor made no progress"));
        }
        for row in page.records {
            if scopes.len() >= MAX_RECOVERY_SCOPES {
                return Ok(None);
            }
            let directory = ScopeRoute::decode(&row.value).map_err(err)?;
            let route = directory.binding().map_err(err)?;
            let is_root = route.scope_id == ROOT_DIRECTORY_SCOPE;
            if directory.directory_revision > applied.index
                || directory.transfer_id.is_some()
                || !matches!(
                    directory.state,
                    RouteState::Active | RouteState::Provisioning
                )
                || route.cluster_incarnation != root_route.cluster_incarnation
                || route.group_id != root_route.group_id
                || route.group_id != group.group_id
                || directory::scope_key(g, &route.scope_id).map_err(err)? != row.key
            {
                return Ok(None);
            }
            let rk = state::route_key(g, &route.scope_id).map_err(err)?;
            let rr = need(view, Family::State, &rk)?;
            let (r, actual, a) = state::decode_route(&rr).map_err(err)?;
            if r > applied.index || actual != route || a != 1 {
                return Ok(None);
            }
            let bk = state::receipt_budget_key(g, &route.scope_id).map_err(err)?;
            let br = need(view, Family::State, &bk)?;
            let (r, budget) = state::ReceiptBudget::decode(&br).map_err(err)?;
            if r > applied.index {
                return Ok(None);
            }
            let pk = state::archive_retention_key(g, &route.scope_id).map_err(err)?;
            let pr = need(view, Family::State, &pk)?;
            let (r, policy) = ArchiveRetentionPolicy::decode(&pr).map_err(err)?;
            if r > applied.index || policy.scope_id != route.scope_id {
                return Ok(None);
            }
            let limits = policy.limits(&budget).map_err(err)?;
            let root_key = state::archive_root_key(g, &route.scope_id).map_err(err)?;
            let root_raw = need(view, Family::State, &root_key)?;
            let (r, root) = ArchiveRoot::decode(&root_raw, limits).map_err(err)?;
            if r > applied.index || root.scope_id != route.scope_id {
                return Ok(None);
            }
            let tk = state::archive_transfer_key(g, &route.scope_id).map_err(err)?;
            let tr = need(view, Family::State, &tk)?;
            let (r, transfer) =
                ArchiveTransferState::decode(&tr, limits.max_object_bytes).map_err(err)?;
            if transfer.require_applied(r, applied).is_err()
                || transfer.require_current_route(&route).is_err()
            {
                return Ok(None);
            }
            let mode = if transfer.active.is_idle() {
                meta_protocol::receipt::archive::roster::CapturedArchiveMode::Idle
            } else if matches!(purpose, BackupPurpose::FloorAdvance(_)) && !is_root {
                meta_protocol::receipt::archive::roster::CapturedArchiveMode::KnownReceiptCustody
            } else {
                return Ok(None);
            };
            let sk = state::archive_safety_key(g, &route.scope_id).map_err(err)?;
            let sr = need(view, Family::State, &sk)?;
            let (rv, safety) =
                meta_protocol::receipt::archive::safety::ArchiveSafetyBarrier::decode(
                    &sr,
                    limits.max_object_bytes,
                )
                .map_err(err)?;
            if rv > applied.index || safety.scope_id != route.scope_id {
                return Ok(None);
            }
            safety.coverage.require_applied(applied).map_err(err)?;
            let coverage = safety.coverage.completed;
            let selected = CapturedArchiveScope {
                route,
                root,
                transfer,
                limits,
                mode,
                coverage,
                route_raw_sha256: sha(&rr),
                root_raw_sha256: sha(&root_raw),
                transfer_raw_sha256: sha(&tr),
                budget_raw_sha256: sha(&br),
                policy_raw_sha256: sha(&pr),
            };
            if mode
                == meta_protocol::receipt::archive::roster::CapturedArchiveMode::KnownReceiptCustody
            {
                if selected.known_custody_objects().is_err() {
                    return Ok(None);
                }
                let a = selected
                    .transfer
                    .active
                    .receipt()
                    .ok_or_else(|| err("known custody transfer missing"))?;
                let key = state::receipt_key(g, &selected.route.scope_id, &a.operation_id)
                    .map_err(err)?;
                let raw = need(view, Family::Auxiliary, &key)?;
                let r = state::decode_operation_receipt(
                    &raw,
                    limits.max_receipt_payload,
                    limits.max_roster_anchors,
                )
                .map_err(err)?;
                if sha(&raw)!=a.receipt_sha256||r.operation_id().map_err(err)?!=a.operation_id||r.applied_revision().map_err(err)?>applied.index||meta_protocol::receipt::archive::safety::classify_terminal_receipt(&selected.route.scope_id,&r).map_err(err)?!=meta_protocol::receipt::archive::safety::TerminalReceiptClass::EligibleTerminal{return Ok(None)}
                pre.add_aux(key, raw)?;
            }
            scopes.push(selected);
            // Original outer root stage already compares these exact root rows. All
            // other scope rows merge into the same deduplicated owner preimage map.
            if !is_root {
                for (k, v) in [
                    (row.key, row.value),
                    (rk, rr),
                    (bk, br),
                    (pk, pr),
                    (root_key, root_raw),
                    (tk, tr),
                    (sk, sr),
                ] {
                    pre.add(k, Some(v))?;
                }
            }
        }
        if !page.has_more {
            break;
        }
    }
    if scopes.len() as u64 != count {
        return Ok(None);
    }
    scopes.sort_by(|a, b| a.route.scope_id.cmp(&b.route.scope_id));
    let roster = CapturedArchiveRoster {
        captured: applied,
        scopes,
    };
    roster
        .require_capture(
            applied,
            &root_route.cluster_incarnation,
            &root_route.group_id,
        )
        .map_err(err)?;
    roster.require_backup_purpose(purpose).map_err(err)?;
    Ok(Some(roster))
}
