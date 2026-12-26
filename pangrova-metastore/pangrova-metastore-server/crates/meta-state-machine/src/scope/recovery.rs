//! Sole deterministic pending-scope activation. No ordinary route changes
//! or physical retention movement before exact all-voter recoverable proof.
use crate::CommittedCapacity;
pub(crate) mod roster;
pub use roster::{
    read_current_floor_roster, read_group_recovery_roster, SelectedFloorRoster,
    SelectedRecoveryGrant, SelectedRecoveryRoster,
};

use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::TypedResponse,
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    receipt::archive::{
        backup::{root_backup_key, RootBackupTransfer},
        retention::ArchiveRetentionPolicy,
        transfer::ArchiveTransferState,
    },
    root::directory::{
        self, DirectoryBudget, GroupDescriptor, RouteState, ScopeRoute, ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisCommitment, RootRetentionRejection as Reject, ROOT_GENESIS_KEY},
    root::scope::scope_recovery_pending_key,
    scope::recovery::release::{
        scope_recovery_qualified_key, ScopeRecoveryQualified, ScopeRecoveryReleaseCommand,
    },
    state,
    storage::{PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    command: &ScopeRecoveryReleaseCommand,
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    membership: &PersistedStoredMembership,
    batch: &mut AtomicBatch,
    limits: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let rejected = |reason| TypedResponse::RootRetentionRejected {
        applied_revision: applied.index,
        reason,
    };
    let Some(previous) = previous else {
        return Ok(rejected(Reject::NotReady));
    };
    let proof = match command.proof() {
        Ok(v) => v,
        Err(_) => return Ok(rejected(Reject::StaleProof)),
    };
    let digest = match proof.digest() {
        Ok(v) => v,
        Err(_) => return Ok(rejected(Reject::StaleProof)),
    };
    let now = command.observed_at;
    let marker_raw = need(view, Family::HardState, ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(previous))
    {
        return Ok(rejected(Reject::NotReady));
    }
    let qualified_key =
        scope_recovery_qualified_key(g, &proof.pending.route.scope_id).map_err(err)?;
    let qualified_raw = view.read(Family::State, &qualified_key).map_err(err)?;
    let directory_scope_key =
        directory::scope_key(g, &proof.pending.route.scope_id).map_err(err)?;
    let Some(directory_scope_raw) = view
        .read(Family::State, &directory_scope_key)
        .map_err(err)?
    else {
        return Ok(rejected(Reject::StaleProof));
    };
    let mut scope = ScopeRoute::decode(&directory_scope_raw).map_err(err)?;
    if let Some(bytes) = qualified_raw.as_ref() {
        let v = ScopeRecoveryQualified::decode(bytes).map_err(err)?;
        if v.require_route(&scope, previous).is_err()
            || v.created != proof.pending.created
            || v.proof_sha256 != digest
            || v.floor_applied != proof.backup.applied()
        {
            return Ok(rejected(Reject::StaleProof));
        }
        batch
            .compare(Family::State, &qualified_key, Some(bytes))
            .map_err(err)?;
        batch
            .compare(
                Family::State,
                &directory_scope_key,
                Some(&directory_scope_raw),
            )
            .map_err(err)?;
        return Ok(TypedResponse::ControlApplied {
            applied_revision: v.activated.index,
        });
    }
    let pending_key = scope_recovery_pending_key(g).map_err(err)?;
    let Some(pending_raw) = view.read(Family::State, &pending_key).map_err(err)? else {
        return Ok(rejected(Reject::StaleProof));
    };
    let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending) =
        meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&pending_raw)
            .map_err(err)?
    else {
        return Ok(rejected(Reject::StaleProof));
    };
    if pending != proof.pending {
        return Ok(rejected(Reject::StaleProof));
    }
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(err)?;
    let root_route = root.binding().map_err(err)?;
    if root.state != RouteState::Active
        || root.transfer_id.is_some()
        || root_route.group_id != pending.route.group_id
        || root_route.cluster_incarnation != pending.route.cluster_incarnation
    {
        return Ok(rejected(Reject::StaleProof));
    }
    let group_key = directory::group_key(g, &root_route.group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, group) = GroupDescriptor::decode(&group_raw).map_err(err)?;
    prior(gr, previous.index)?;
    if pending
        .require_route(&scope, &group, &group_raw, previous)
        .is_err()
        || group
            .require_current_membership(membership, previous)
            .is_err()
    {
        return Ok(rejected(Reject::StaleProof));
    }
    let rb_key = state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb, activation) = state::decode_route(&rb_raw).map_err(err)?;
    prior(rr, previous.index)?;
    if rb != root_route || activation != 1 {
        return Ok(rejected(Reject::StaleProof));
    }
    let sb_key = state::route_key(g, &pending.route.scope_id).map_err(err)?;
    let sb_raw = need(view, Family::State, &sb_key)?;
    let (sr, sb, activation) = state::decode_route(&sb_raw).map_err(err)?;
    prior(sr, previous.index)?;
    if sb != pending.route || activation != 1 {
        return Ok(rejected(Reject::StaleProof));
    }
    let clock_key = state::clock_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (cr, clock_floor) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(cr, previous.index)?;
    if now < clock_floor {
        return Ok(rejected(Reject::ClockRegression));
    }
    let directory_key = directory::directory_budget_key(g).map_err(err)?;
    let directory_raw = need(view, Family::State, &directory_key)?;
    let (dr, directory) = DirectoryBudget::decode(&directory_raw).map_err(err)?;
    prior(dr, previous.index)?;
    if directory.groups == 0 || directory.scopes < 2 || directory.transfers != 0 {
        return Ok(rejected(Reject::StaleProof));
    }
    let policy_key = state::archive_retention_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let policy_raw = need(view, Family::State, &policy_key)?;
    let (pr, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    prior(pr, previous.index)?;
    if policy.scope_id != ROOT_DIRECTORY_SCOPE {
        return Err(err("root backup policy wrong scope"));
    }
    let required = policy.required_archive_horizon(now).map_err(err)?;
    let backup_key = root_backup_key(g).map_err(err)?;
    let backup_raw = need(view, Family::State, &backup_key)?;
    let (br, backup) = RootBackupTransfer::decode(&backup_raw).map_err(err)?;
    backup.require_applied(br, previous).map_err(err)?;
    let transfer_key = state::archive_transfer_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let transfer_raw = need(view, Family::State, &transfer_key)?;
    let (tr, transfer) =
        ArchiveTransferState::decode(&transfer_raw, policy.max_object_bytes).map_err(err)?;
    prior(tr, previous.index)?;
    backup.require_owner(&transfer).map_err(err)?;
    let Some(completed) = backup.completed.as_ref() else {
        return Ok(rejected(Reject::StaleProof));
    };
    if backup.attempt.is_some()
        || !transfer.active.is_idle()
        || completed.completed_at != proof.completed_at
        || completed.proof != proof.backup
        || !proof.completed_at.at_or_before(previous)
    {
        return Ok(rejected(Reject::StaleProof));
    }
    let floor_key = group_recovery_floor_key(g).map_err(err)?;
    let floor_raw = need(view, Family::State, &floor_key)?;
    let old_floor = GroupRecoveryFloor::decode(&floor_raw).map_err(err)?;
    old_floor.require_applied(previous).map_err(err)?;
    if old_floor.cluster_incarnation != root_route.cluster_incarnation
        || old_floor.group_id != root_route.group_id
        || !old_floor.floor().at_or_before(proof.backup.applied())
        || old_floor.floor().index >= proof.backup.applied().index
    {
        return Ok(rejected(Reject::StaleProof));
    }
    // Actual current bounded complete grant roster, both prior protected
    // versions and exact pending candidate, and all root/admin anchor facts.
    // This typed internal plan may stage promotion only after every selected
    // proof and physical budget check below succeeds.
    let Some(roster) = crate::scope::recovery::roster::prepare_group_recovery_roster(
        view,
        g,
        previous,
        applied,
        &pending,
        &group,
        &root_route,
        &old_floor,
        &proof.backup,
        now,
        clock_floor,
        limits.membership,
    )?
    else {
        return Ok(rejected(Reject::PermissionDenied));
    };
    if completed.purpose
        != meta_protocol::receipt::archive::backup::BackupPurpose::ScopeRecovery(
            roster.roster.purpose.clone(),
        )
        || proof
            .require(
                &group,
                previous,
                required.max(roster.required_horizon()),
                now,
                roster.voter_commitments(),
            )
            .is_err()
    {
        return Ok(rejected(Reject::StaleProof));
    }
    let source_activation = if pending.route.scope_id
        == directory::SECURITY_SOURCE_PUBLICATION_SCOPE
    {
        use meta_protocol::{
            source::bootstrap::receipt::{self, SourceBootstrapReceipt, VerifiedSourceBootstrap},
            source::policy::{self, SourceScopePolicy},
        };
        let policy_key = policy::source_scope_policy_key(g).map_err(err)?;
        let Some(policy_raw) = view.read(Family::State, &policy_key).map_err(err)? else {
            return Ok(rejected(Reject::NotReady));
        };
        let (pr, policy) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
        prior(pr, previous.index)?;
        let proof_key = receipt::source_bootstrap_receipt_key(g).map_err(err)?;
        let Some(raw) = view.read(Family::State, &proof_key).map_err(err)? else {
            return Ok(rejected(Reject::NotReady));
        };
        let receipt = SourceBootstrapReceipt::decode(&raw).map_err(err)?;
        let verified = match VerifiedSourceBootstrap::qualify(
            receipt, &pending, &policy, previous, provider,
        ) {
            Ok(v) => v,
            Err(_) => return Ok(rejected(Reject::StaleProof)),
        };
        Some(crate::source::activation::prepare_source_scope_activation(
            view, g, previous, now, &policy, &pending, &verified, provider,
        )?)
    } else {
        None
    };
    // The original dedicated journal provider qualification must have
    // existed in the exact recovered all-voter cut before execution admission.
    let journal_qualification = if pending.route.scope_id == directory::EXECUTION_OWNER_SCOPE {
        let key = meta_protocol::journal::provider::query_journal_provider_key(g).map_err(err)?;
        let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
            return Ok(rejected(Reject::NotReady));
        };
        let (revision, authority) =
            meta_protocol::journal::provider::QueryJournalProviderAuthority::decode(&raw)
                .map_err(err)?;
        prior(revision, previous.index)?;
        if revision > proof.backup.applied().index || authority.verify_selected(provider).is_err() {
            return Ok(rejected(Reject::StaleProof));
        }
        Some((key, raw))
    } else {
        None
    };
    let retained_through = proof.backup.minimum_retained_through().min(
        proof
            .acks
            .iter()
            .map(|a| a.retained_through)
            .min()
            .ok_or_else(|| err("empty voter recovery proof"))?,
    );
    let authorization_valid_through = roster.roster.minimum_expiry;
    if authorization_valid_through <= now {
        return Ok(rejected(Reject::PermissionDenied));
    }
    let qualification = ScopeRecoveryQualified {
        route: pending.route.clone(),
        created: pending.created,
        activated: applied,
        floor_applied: proof.backup.applied(),
        membership: group.membership_log_id,
        stable_route_sha256: ScopeRecoveryQualified::stable_route_sha256(&scope).map_err(err)?,
        retained_through,
        authorization_valid_through,
        proof_sha256: digest,
    };
    let qualification_value = qualification.encode().map_err(err)?;
    scope.state = RouteState::Active;
    qualification.require_route(&scope, applied).map_err(err)?;
    let scope_value = scope.encode().map_err(err)?;
    // State transition only; exact route/epochs/revision/encoded row length
    // remain unchanged so original directory occupancy and grants stay valid.
    if scope_value.len() != directory_scope_raw.len() {
        return Err(err("scope activation changed signed directory occupancy"));
    }
    let floor = GroupRecoveryFloor {
        cluster_incarnation: root_route.cluster_incarnation,
        group_id: root_route.group_id,
        membership: group.membership_log_id,
        recorded_at: applied,
        qualification_scope: Some(pending.route.scope_id.clone()),
        advanced_from: None,
        retained_through,
        max_archive_protection_millis: roster.max_archive_protection_millis(),
        authorization_valid_through,
        invalidated_at: None,
        proof_sha256: digest,
        captured_archive: completed.captured_archive.clone(),
        backup: proof.backup.clone(),
    };
    let floor_value = floor.encode().map_err(err)?;
    if qualification_value.len() > limits.max_value_bytes
        || floor_value.len() > limits.max_value_bytes
        || qualified_key.len().saturating_sub(9) > limits.max_key_bytes
    {
        return Ok(rejected(Reject::Capacity));
    }
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&marker_raw))
        .map_err(err)?;
    for (k, v) in [
        (pending_key.as_slice(), pending_raw.as_slice()),
        (
            directory_scope_key.as_slice(),
            directory_scope_raw.as_slice(),
        ),
        (root_key.as_slice(), root_raw.as_slice()),
        (group_key.as_slice(), group_raw.as_slice()),
        (rb_key.as_slice(), rb_raw.as_slice()),
        (sb_key.as_slice(), sb_raw.as_slice()),
        (clock_key.as_slice(), clock_raw.as_slice()),
        (directory_key.as_slice(), directory_raw.as_slice()),
        (policy_key.as_slice(), policy_raw.as_slice()),
        (backup_key.as_slice(), backup_raw.as_slice()),
        (transfer_key.as_slice(), transfer_raw.as_slice()),
        (floor_key.as_slice(), floor_raw.as_slice()),
    ] {
        batch.compare(Family::State, k, Some(v)).map_err(err)?;
    }
    batch
        .compare(Family::State, &qualified_key, None)
        .map_err(err)?;
    if let Some(source) = source_activation {
        source.compare_selected(batch)?;
    }
    if let Some((key, raw)) = journal_qualification {
        batch
            .compare(Family::State, &key, Some(&raw))
            .map_err(err)?;
    }
    roster.stage(batch, &qualification)?;
    batch
        .put(Family::State, &directory_scope_key, &scope_value)
        .map_err(err)?;
    batch
        .put(Family::State, &qualified_key, &qualification_value)
        .map_err(err)?;
    batch
        .put(Family::State, &floor_key, &floor_value)
        .map_err(err)?;
    batch.delete(Family::State, &pending_key).map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, applied.index).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::ControlApplied {
        applied_revision: applied.index,
    })
}
