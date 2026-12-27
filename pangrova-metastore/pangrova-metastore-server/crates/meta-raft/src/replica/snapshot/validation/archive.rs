//! Archive/root/retention/transfer/safety cross-checks for a route record.
use super::super::{err, ioerr, SnapshotOwner};
use meta_common::digest::sha256;
use meta_protocol::{
    receipt::archive::{
        retention::{advance_terminal_watermark, ArchiveRetentionPolicy},
        safety::ArchiveSafetyBarrier,
        transfer::ArchiveTransferState,
        ArchiveRoot,
    },
    snapshot::SnapshotManifest,
    state::{self, ReceiptBudget, ValidatedRelativeRecord},
};
use meta_storage::{Family, ReadView};
use std::io;

impl SnapshotOwner {
    pub(super) fn cross_check_route_archive(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        manifest: &SnapshotManifest,
        rec: &ValidatedRelativeRecord,
    ) -> io::Result<()> {
        let scope = &rec.scope_id;
        // Every provisioned logical scope has one explicit current archive
        // root, retention policy and bounded pending transfer (no fallback).
        // Decode each against the exact durable original receipt limits.
        let key = state::receipt_budget_key(generation, scope).map_err(ioerr)?;
        let (_, budget) =
            ReceiptBudget::decode(&Self::get(view, Family::State, &key)?).map_err(ioerr)?;
        let key = state::archive_retention_key(generation, scope).map_err(ioerr)?;
        let policy_raw = Self::get(view, Family::State, &key)?;
        let (_, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;
        let limits = policy.limits(&budget).map_err(ioerr)?;
        let key = state::archive_root_key(generation, scope).map_err(ioerr)?;
        let (_, root) =
            ArchiveRoot::decode(&Self::get(view, Family::State, &key)?, limits).map_err(ioerr)?;
        let key = state::archive_transfer_key(generation, scope).map_err(ioerr)?;
        let (transfer_revision, transfer) = ArchiveTransferState::decode(
            &Self::get(view, Family::State, &key)?,
            limits.max_object_bytes,
        )
        .map_err(ioerr)?;
        let key = state::archive_safety_key(generation, scope).map_err(ioerr)?;
        let (_, barrier) = ArchiveSafetyBarrier::decode(
            &Self::get(view, Family::State, &key)?,
            limits.max_object_bytes,
        )
        .map_err(ioerr)?;
        if barrier.scope_id != *scope {
            return Err(err("archive safety barrier scope mismatch"));
        }

        let key = state::clock_key(generation, scope).map_err(ioerr)?;
        let (_, clock) =
            state::decode_clock(&Self::get(view, Family::State, &key)?).map_err(ioerr)?;
        let applied = manifest
            .last_applied
            .ok_or_else(|| err("archive scope without explicit applied boundary"))?;
        barrier.coverage.require_applied(applied).map_err(ioerr)?;
        transfer
            .require_applied(transfer_revision, applied)
            .map_err(ioerr)?;
        let (_, archive_route, _) = state::decode_route(&Self::get(
            view,
            Family::State,
            &state::route_key(generation, scope).map_err(ioerr)?,
        )?)
        .map_err(ioerr)?;
        transfer
            .require_current_route(&archive_route)
            .map_err(ioerr)?;
        if let Some(active) = transfer.active.receipt() {
            let mut evidence = meta_state_machine::snapshot::AdminPreimages::default();
            meta_state_machine::archive::require_original_provider_slot_custody(
                view,
                generation,
                applied,
                &archive_route,
                &active.receipt,
                &mut evidence,
            )?;
            if let Some(index) = &active.index {
                meta_state_machine::archive::require_original_provider_slot_custody(
                    view,
                    generation,
                    applied,
                    &archive_route,
                    index,
                    &mut evidence,
                )?;
            }
        }
        if (!meta_protocol::receipt::archive::safety::terminal_archive_scope(scope)
            || self.limits.supported_features
                & meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                == 0)
            && (barrier.coverage.progress.is_some()
                || barrier.coverage.completed.is_some()
                || barrier.coverage.last_cancelled.is_some())
        {
            return Err(err(
                "snapshot coverage unsupported for original scope capability",
            ));
        }

        if let Some(progress) = &barrier.coverage.progress {
            let (_, route, _) = state::decode_route(&Self::get(
                view,
                Family::State,
                &state::route_key(generation, scope).map_err(ioerr)?,
            )?)
            .map_err(ioerr)?;
            if progress.identity.route != route || progress.identity.policy != sha256(&policy_raw) {
                return Err(err("snapshot current coverage cursor route/policy differs"));
            }
            progress
                .require_selected(&root, &transfer, applied, limits)
                .map_err(ioerr)?;
        }
        if scope.as_slice() == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE {
            use meta_protocol::receipt::archive::backup::{root_backup_key, RootBackupTransfer};
            let (r, backup) = RootBackupTransfer::decode(&Self::get(
                view,
                Family::State,
                &root_backup_key(generation).map_err(ioerr)?,
            )?)
            .map_err(ioerr)?;
            if r > applied.index {
                return Err(err("root backup revision beyond exact applied boundary"));
            }
            backup.require_owner(&transfer).map_err(ioerr)?;
            backup.require_applied(r, applied).map_err(ioerr)?;
            let history = meta_protocol::root::genesis::RootGenesisHistory::decode(&Self::get(
                view,
                Family::State,
                &meta_protocol::root::genesis::root_genesis_history_key(generation)
                    .map_err(ioerr)?,
            )?)
            .map_err(ioerr)?;
            if let Some(a) = &backup.attempt {
                let mut evidence = meta_state_machine::snapshot::AdminPreimages::default();
                for slot in [&a.manifest, &a.content] {
                    meta_state_machine::archive::require_original_provider_slot_custody(
                        view,
                        generation,
                        applied,
                        &archive_route,
                        slot,
                        &mut evidence,
                    )?;
                }
                use meta_protocol::{
                    group::floor::advance::{FloorAdvanceAttempt, GroupRecoveryPending},
                    receipt::archive::backup::BackupPurpose,
                };
                match &a.capture.purpose {
                    BackupPurpose::InitialRoot => {
                        if history.marker.retention_released.is_some() {
                            return Err(err(
                                "initial root backup remains unresolved after root release",
                            ));
                        }
                    }
                    BackupPurpose::ScopeRecovery(p) => {
                        if history.marker.retention_released.is_none() {
                            return Err(err("scoped recovery predates original root release"));
                        }
                        let raw = Self::get(
                            view,
                            Family::State,
                            &meta_protocol::root::scope::scope_recovery_pending_key(generation)
                                .map_err(ioerr)?,
                        )?;
                        let GroupRecoveryPending::ScopeProvision(pending) =
                            GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                        else {
                            return Err(err("root backup wrong scope-pending kind"));
                        };
                        if pending.route.scope_id != p.pending_scope_id
                            || pending.created != p.pending_created
                            || sha256(&raw) != p.pending_sha256
                        {
                            return Err(err(
                                "root backup exact original scope-pending identity differs",
                            ));
                        }
                    }
                    BackupPurpose::FloorAdvance(p) => {
                        if history.marker.retention_released.is_none() {
                            return Err(err("floor advancement predates original root release"));
                        }
                        let raw = Self::get(
                            view,
                            Family::State,
                            &meta_protocol::root::scope::scope_recovery_pending_key(generation)
                                .map_err(ioerr)?,
                        )?;
                        let GroupRecoveryPending::FloorAdvance(pending) =
                            GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                        else {
                            return Err(err("root backup wrong maintenance-pending kind"));
                        };
                        let attempt = FloorAdvanceAttempt::from_pending(&pending).map_err(ioerr)?;
                        if attempt.created != p.created
                            || attempt.pending_sha256 != p.pending_sha256
                            || pending.prior != p.prior
                        {
                            return Err(err(
                                "root backup exact maintenance-pending identity differs",
                            ));
                        }
                    }
                }
                a.capture
                    .require_manifest(
                        &a.canonical_manifest,
                        self.limits,
                        &self.cluster,
                        &self.group,
                    )
                    .map_err(ioerr)?;
                if !a.capture.applied.at_or_before(applied) || a.capture.applied.index >= r {
                    return Err(err("root backup capture must precede original reservation"));
                }
                let key = state::authoritative_anchor_key(generation, &a.holder.actor.execution_id)
                    .map_err(ioerr)?;
                let (_, original) = meta_protocol::state::AnchorState::decode(&Self::get(
                    view,
                    Family::State,
                    &key,
                )?)
                .map_err(ioerr)?;
                if original.anchor.fencing_token < a.holder.actor.fencing_token
                    || (original.anchor.fencing_token == a.holder.actor.fencing_token
                        && (original.anchor.owner_id != a.holder.actor.owner_id
                            || original.anchor.owner_incarnation
                                != a.holder.actor.owner_incarnation))
                {
                    return Err(err("root backup original holder highwater missing"));
                }
            }
            if let Some(c) = &backup.completed {
                if !c.completed_at.at_or_before(applied) {
                    return Err(err("root backup completion beyond exact applied boundary"));
                }
                c.proof
                    .require(
                        &self.cluster,
                        &self.group,
                        c.proof.applied().index,
                        c.proof.required_horizon(),
                        clock,
                    )
                    .map_err(ioerr)?;
            }
        } else if transfer.active.backup_sequence().is_some() {
            return Err(err("nonroot scope claims root backup reservation"));
        }

        if policy.scope_id != *scope
            || root.scope_id != *scope
            || transfer.scope_id != *scope
            || transfer.cluster_incarnation != self.cluster
            || policy.safe_through_revision > applied.index
            || policy.safe_before > clock
        {
            return Err(err("archive scope/root/retention identity mismatch"));
        }
        // Initial explicit zero watermark has no admitted receipt before it;
        // a positive watermark must obey durable minimum replay window.
        if policy.safe_through_revision > 0 {
            advance_terminal_watermark(&policy, applied.index, clock).map_err(ioerr)?;
        }
        if let Some(v) = &barrier.verified {
            let route_raw = Self::get(
                view,
                Family::State,
                &state::route_key(generation, scope).map_err(ioerr)?,
            )?;
            if v.route_sha256 != sha256(&route_raw)
                || !v.issued_at.at_or_before(applied)
                || v.current_covered_root != root.commitment(limits).map_err(ioerr)?
                || !v.backup.applied().at_or_before(applied)
                || v.safe_before > clock
            {
                return Err(err(
                    "archive safety barrier exact current root/backup boundary mismatch",
                ));
            }
            v.backup
                .require(
                    &self.cluster,
                    &self.group,
                    v.safe_through_revision,
                    v.required_archive_through,
                    clock,
                )
                .map_err(ioerr)?;
            if let Some(r) = &v.recovery {
                if r.sequence > transfer.highwater {
                    return Err(err(
                        "archive recovery barrier exceeds original transfer highwater",
                    ));
                }
                if let Some(active) = transfer.active.receipt() {
                    if active.sequence == r.sequence
                        && (active.actor.actor.execution_id != v.actor.actor.execution_id
                            || active.actor.actor.fencing_token < v.actor.actor.fencing_token
                            || (active.actor.actor.fencing_token == v.actor.actor.fencing_token
                                && active.actor != v.actor))
                    {
                        return Err(err(
                            "archive recovery barrier current held actor lineage mismatch",
                        ));
                    }
                }
                if transfer_revision == v.issued_at.index {
                    let raw = Self::get(
                        view,
                        Family::State,
                        &state::archive_transfer_key(generation, scope).map_err(ioerr)?,
                    )?;
                    if r.rebound_transfer_sha256 != sha256(&raw) {
                        return Err(err(
                            "archive recovery barrier exact staged transfer mismatch",
                        ));
                    }
                }
            }
            let key = state::authoritative_anchor_key(generation, &v.actor.actor.execution_id)
                .map_err(ioerr)?;
            let (_, actor) =
                meta_protocol::state::AnchorState::decode(&Self::get(view, Family::State, &key)?)
                    .map_err(ioerr)?;
            if actor.anchor.execution_id != v.actor.actor.execution_id
                || actor.anchor.fencing_token < v.actor.actor.fencing_token
                || (actor.anchor.fencing_token == v.actor.actor.fencing_token
                    && (actor.anchor.owner_id != v.actor.actor.owner_id
                        || actor.anchor.owner_incarnation != v.actor.actor.owner_incarnation))
            {
                return Err(err(
                    "archive safety barrier original actor highwater missing",
                ));
            }
        }
        if let Some(active) = transfer.active.receipt() {
            if active.root_commitment != root.commitment(limits).map_err(ioerr)? {
                return Err(err("pending archive transfer differs from selected root"));
            }
            let key = state::receipt_key(generation, scope, &active.operation_id).map_err(ioerr)?;
            let raw = Self::get(view, Family::Auxiliary, &key)?;
            if active.receipt.target.content_sha256 != active.receipt_sha256
                || active.receipt.target.size_bytes != i64::try_from(raw.len()).map_err(ioerr)?
                || sha256(&raw) != active.receipt_sha256
            {
                return Err(err(
                    "pending archive transfer lacks exact retained hot receipt",
                ));
            }
            let key = state::authoritative_anchor_key(generation, &active.actor.actor.execution_id)
                .map_err(ioerr)?;
            let (_, a) =
                meta_protocol::state::AnchorState::decode(&Self::get(view, Family::State, &key)?)
                    .map_err(ioerr)?;
            if a.anchor.execution_id != active.actor.actor.execution_id
                || a.anchor.fencing_token < active.actor.actor.fencing_token
                || (a.anchor.fencing_token == active.actor.actor.fencing_token
                    && (a.anchor.owner_id != active.actor.actor.owner_id
                        || a.anchor.owner_incarnation != active.actor.actor.owner_incarnation))
            {
                return Err(err(
                    "pending archive transfer lacks original execution actor highwater",
                ));
            }
        }
        Ok(())
    }
}
