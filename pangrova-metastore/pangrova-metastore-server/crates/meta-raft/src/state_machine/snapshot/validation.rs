//! Cross-record checks on the generation pinned by the snapshot scan.
use super::{err, ioerr, SnapshotOwner};
use meta_common::digest::sha256;
use meta_protocol::{
    receipt::archive::{
        retention::{advance_terminal_watermark, ArchiveRetentionPolicy},
        safety::ArchiveSafetyBarrier,
        transfer::ArchiveTransferState,
        ArchiveRoot,
    },
    scope::recovery::slots::RecoveryVersionUse,
    snapshot::{SnapshotFamily, SnapshotManifest},
    state::{self, ReceiptBudget, RelativeValue, ValidatedRelativeRecord},
    watch::{self, WatchWatermark},
    worker::{
        self, WorkerLeaseRecord, WorkerLifecycle, WorkerRegistrationRecord, WorkerRelativeValue,
        WorkerRetiredIdentity,
    },
};
use meta_state_machine::{worker::{require_member, require_retired_relationship}, ApplyLimits};
use meta_storage::{Family, ReadView};
use std::io;

impl SnapshotOwner {
    pub(super) fn worker_pool_actor(
        view: &ReadView<'_>,
        generation: u64,
        identity: &worker::WorkerIdentity,
    ) -> io::Result<meta_protocol::root::directory::RootActorEnrollment> {
        use meta_protocol::root::directory::{self, RootActorEnrollment, RootActorProcess};
        let process_key =
            RootActorProcess::worker_identity_key(generation, identity).map_err(ioerr)?;
        let (_, process) = RootActorProcess::decode(&Self::get(view, Family::State, &process_key)?)
            .map_err(ioerr)?;
        let actor_key =
            directory::actor_enrollment_key(generation, process.certificate_sha256)
                .map_err(ioerr)?;
        let (_, actor) = RootActorEnrollment::decode(&Self::get(view, Family::State, &actor_key)?)
            .map_err(ioerr)?;
        if process.key(generation).map_err(ioerr)? != process_key
            || RootActorProcess::for_actor(&actor).map_err(ioerr)? != process
        {
            return Err(err("snapshot worker permanent root process mismatch"));
        }
        Ok(actor)
    }

    fn recovery_version_closure(
        &self,
        view: &ReadView<'_>,
        g: u64,
        manifest: &SnapshotManifest,
        route: &meta_protocol::command::MetaScopeRoute,
        usage: &RecoveryVersionUse,
    ) -> io::Result<()> {
        use meta_protocol::{
            group::floor::advance::{FloorAdvanceAttempt, GroupRecoveryPending},
            group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
            root::directory::{self, RouteState, ScopeRoute},
            root::scope::scope_recovery_pending_key,
            scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
        };
        let prior = manifest
            .last_applied
            .ok_or_else(|| err("recovery version missing full applied boundary"))?;
        match usage {
            RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary => {
                if route.scope_id != directory::ROOT_DIRECTORY_SCOPE {
                    return Err(err(
                        "ordinary root role/grant cannot authorize a non-root scope",
                    ));
                }
                Ok(())
            }
            RecoveryVersionUse::ScopedOrdinary(witness) => {
                let q = ScopeRecoveryQualified::decode(&Self::get(
                    view,
                    Family::State,
                    &scope_recovery_qualified_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                let (_, policy) = ArchiveRetentionPolicy::decode(&Self::get(
                    view,
                    Family::State,
                    &state::archive_retention_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                let (_, budget) = ReceiptBudget::decode(&Self::get(
                    view,
                    Family::State,
                    &state::receipt_budget_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                witness
                    .require_current(&q, &r, &policy, &budget, prior)
                    .map_err(ioerr)
            }
            RecoveryVersionUse::Pending(attempt) => {
                let raw = Self::get(
                    view,
                    Family::State,
                    &scope_recovery_pending_key(g).map_err(ioerr)?,
                )?;
                let GroupRecoveryPending::ScopeProvision(p) =
                    GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                else {
                    return Err(err(
                        "snapshot scope pending role/grant has wrong pending kind",
                    ));
                };
                if p.route.scope_id != attempt.pending_scope_id
                    || p.created != attempt.created
                    || p.route.group_id != route.group_id
                    || p.route.cluster_incarnation != route.cluster_incarnation
                    || !p.created.at_or_before(prior)
                {
                    return Err(err(
                        "snapshot pending grant/role does not match original pending scope",
                    ));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &attempt.pending_scope_id)
                        .map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if r.state != RouteState::Provisioning || r.binding().map_err(ioerr)? != p.route {
                    return Err(err("snapshot pending recovery scope not provisioning"));
                }
                Ok(())
            }
            RecoveryVersionUse::PendingAdvance(attempt) => {
                let raw = Self::get(
                    view,
                    Family::State,
                    &scope_recovery_pending_key(g).map_err(ioerr)?,
                )?;
                let GroupRecoveryPending::FloorAdvance(p) =
                    GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                else {
                    return Err(err(
                        "snapshot pending maintenance role/grant wrong pending kind",
                    ));
                };
                if FloorAdvanceAttempt::from_pending(&p).map_err(ioerr)? != *attempt
                    || !p.created.at_or_before(prior)
                    || p.route.group_id != route.group_id
                    || p.route.cluster_incarnation != route.cluster_incarnation
                {
                    return Err(err(
                        "snapshot pending maintenance role/grant wrong exact attempt",
                    ));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if !r.permits_ordinary(route).map_err(ioerr)? {
                    return Err(err(
                        "snapshot pending maintenance role/grant wrong active target",
                    ));
                }
                Ok(())
            }
            RecoveryVersionUse::QualifiedAdvance {
                attempt,
                floor,
                activation,
                proof_sha256,
            } => {
                let f = GroupRecoveryFloor::decode(&Self::get(
                    view,
                    Family::State,
                    &group_recovery_floor_key(g).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                f.require_applied(prior).map_err(ioerr)?;
                if f.advanced_from
                    .as_ref()
                    .is_none_or(|v| v.attempt != *attempt)
                    || f.floor() != *floor
                    || f.recorded_at != *activation
                    || f.proof_sha256 != *proof_sha256
                    || f.group_id != route.group_id
                    || f.cluster_incarnation != route.cluster_incarnation
                {
                    return Err(err("snapshot qualified maintenance role/grant wrong floor"));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if !r.permits_ordinary(route).map_err(ioerr)? {
                    return Err(err(
                        "snapshot qualified maintenance role/grant wrong active target",
                    ));
                }
                Ok(())
            }
            RecoveryVersionUse::Qualified {
                attempt,
                floor,
                activation,
                proof_sha256,
            } => {
                let f = GroupRecoveryFloor::decode(&Self::get(
                    view,
                    Family::State,
                    &group_recovery_floor_key(g).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                f.require_applied(prior).map_err(ioerr)?;
                if f.floor() != *floor
                    || f.recorded_at != *activation
                    || f.proof_sha256 != *proof_sha256
                    || f.group_id != route.group_id
                    || f.cluster_incarnation != route.cluster_incarnation
                {
                    return Err(err(
                        "snapshot qualified role/grant not bound exact current recovery floor",
                    ));
                }
                let q = ScopeRecoveryQualified::decode(&Self::get(
                    view,
                    Family::State,
                    &scope_recovery_qualified_key(g, &attempt.pending_scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if q.created != attempt.created
                    || q.floor_applied != *floor
                    || q.activated != *activation
                    || q.proof_sha256 != *proof_sha256
                    || q.membership != f.membership
                {
                    return Err(err(
                        "snapshot qualified recovery version differs from exact activation witness",
                    ));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &attempt.pending_scope_id)
                        .map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                q.require_route(&r, prior).map_err(ioerr)
            }
        }
    }

    pub(super) fn cross_check(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        manifest: &SnapshotManifest,
        rec: &ValidatedRelativeRecord,
        apply: ApplyLimits,
    ) -> io::Result<()> {
        let scope = &rec.scope_id;
        crate::state_machine::authority::snapshot::closure(
            view,
            generation,
            manifest,
            rec,
            self.crypto.as_ref(),
        )?;
        for (key, kind) in [
            (
                state::route_key(generation, scope).map_err(ioerr)?,
                1u8,
            ),
            (
                state::clock_key(generation, scope).map_err(ioerr)?,
                5u8,
            ),
            (
                state::receipt_budget_key(generation, scope).map_err(ioerr)?,
                6u8,
            ),
        ] {
            let raw = Self::get(view, Family::State, &key)?;
            let relative = self.relative(generation, &key)?;
            let required = self
                .typed(manifest, SnapshotFamily::State, &relative, &raw, apply)
                .map_err(ioerr)?;
            if required.scope_id != *scope || relative.first() != Some(&kind) {
                return Err(err("snapshot original route/clock/budget scope mismatch"));
            }
            if let RelativeValue::ReceiptBudget(budget) = required.value {
                apply.require_committed_budget(&budget)?;
                if scope.as_slice() == worker::WORKER_REGISTRY_SCOPE {
                    worker::require_full_worker_receipt_policy(&budget).map_err(ioerr)?;
                }
            }
        }
        if scope.as_slice() == worker::WORKER_REGISTRY_SCOPE {
            let key = worker::worker_budget_key(generation, scope).map_err(ioerr)?;
            let raw = Self::get(view, Family::State, &key)?;
            let relative = self.relative(generation, &key)?;
            let v = self
                .typed(manifest, SnapshotFamily::State, &relative, &raw, apply)
                .map_err(ioerr)?;
            if !matches!(&v.value,RelativeValue::Worker(worker) if matches!(&worker.value,WorkerRelativeValue::Budget(_)))
            {
                return Err(err(
                    "canonical worker route lacks exact committed registry budget",
                ));
            }
            let watch_key = watch::watermark_key(generation, scope).map_err(ioerr)?;
            let watch_raw = Self::get(view, Family::State, &watch_key)?;
            let watch = WatchWatermark::decode(&watch_raw).map_err(ioerr)?;
            watch
                .require_applied(
                    manifest
                        .last_applied
                        .ok_or_else(|| err("worker journal missing applied boundary"))?,
                )
                .map_err(ioerr)?;
        }
        if let RelativeValue::SnapshotArchiveAdminRole(cell) = &rec.value {
            let route_key = state::route_key(generation, scope).map_err(ioerr)?;
            let (_, route, _) =
                state::decode_route(&Self::get(view, Family::State, &route_key)?)
                    .map_err(ioerr)?;
            for version in cell
                .current
                .iter()
                .chain(cell.pending.iter())
                .chain(cell.ordinary.iter())
            {
                let role = &version.record;
                if role.active && role.route != route {
                    return Err(err("snapshot active admin role must be invalidated on original scope route change"));
                }
                self.recovery_version_closure(view, generation, manifest, &route, &version.usage)?;
                if role.actor.execution_id
                    != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
                {
                    return Err(err(
                        "snapshot archive role lacks exact reserved root anchor",
                    ));
                }
                let owner_scope = meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE;
                let key =
                    state::anchor_key(generation, owner_scope, &role.actor.execution_id)
                        .map_err(ioerr)?;
                let (_, a) = meta_protocol::state::AnchorState::decode(&Self::get(
                    view,
                    Family::State,
                    &key,
                )?)
                .map_err(ioerr)?;
                if a.anchor.fencing_token < role.actor.fencing_token
                    || (a.anchor.fencing_token == role.actor.fencing_token
                        && (a.anchor.owner_id != role.actor.owner_id
                            || a.anchor.owner_incarnation != role.actor.owner_incarnation))
                {
                    return Err(err("snapshot admin role actor highwater missing"));
                }
            }
        }
        if let RelativeValue::SnapshotInstallGrant(cell) = &rec.value {
            let route_key = state::route_key(generation, scope).map_err(ioerr)?;
            let (_, route, _) =
                state::decode_route(&Self::get(view, Family::State, &route_key)?)
                    .map_err(ioerr)?;
            for version in cell
                .current
                .iter()
                .chain(cell.pending.iter())
                .chain(cell.ordinary.iter())
            {
                let grant = &version.record;
                if grant.active && route != grant.route {
                    return Err(err("snapshot active install grant must be invalidated on original scope route change"));
                }
                self.recovery_version_closure(view, generation, manifest, &route, &version.usage)?;
                if grant.actor.execution_id
                    != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
                {
                    return Err(err(
                        "snapshot install grant lacks exact reserved root anchor",
                    ));
                }
                let owner_scope = meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE;
                let anchor_key =
                    state::anchor_key(generation, owner_scope, &grant.actor.execution_id)
                        .map_err(ioerr)?;
                let (_, anchor) = meta_protocol::state::AnchorState::decode(&Self::get(
                    view,
                    Family::State,
                    &anchor_key,
                )?)
                .map_err(ioerr)?;
                if anchor.anchor.execution_id != grant.actor.execution_id
                    || anchor.anchor.fencing_token < grant.actor.fencing_token
                    || (anchor.anchor.fencing_token == grant.actor.fencing_token
                        && (anchor.anchor.owner_id != grant.actor.owner_id
                            || anchor.anchor.owner_incarnation != grant.actor.owner_incarnation))
                {
                    return Err(err("snapshot grant original actor highwater missing"));
                }
            }
        }
        if matches!(&rec.value, RelativeValue::Route { .. }) {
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
            let (_, root) = ArchiveRoot::decode(&Self::get(view, Family::State, &key)?, limits)
                .map_err(ioerr)?;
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
                if progress.identity.route != route
                    || progress.identity.policy != sha256(&policy_raw)
                {
                    return Err(err("snapshot current coverage cursor route/policy differs"));
                }
                progress
                    .require_selected(&root, &transfer, applied, limits)
                    .map_err(ioerr)?;
            }
            if scope.as_slice() == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE {
                use meta_protocol::receipt::archive::backup::{
                    root_backup_key, RootBackupTransfer,
                };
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
                                &meta_protocol::root::scope::scope_recovery_pending_key(
                                    generation,
                                )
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
                                return Err(err(
                                    "floor advancement predates original root release",
                                ));
                            }
                            let raw = Self::get(
                                view,
                                Family::State,
                                &meta_protocol::root::scope::scope_recovery_pending_key(
                                    generation,
                                )
                                .map_err(ioerr)?,
                            )?;
                            let GroupRecoveryPending::FloorAdvance(pending) =
                                GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                            else {
                                return Err(err("root backup wrong maintenance-pending kind"));
                            };
                            let attempt =
                                FloorAdvanceAttempt::from_pending(&pending).map_err(ioerr)?;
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
                    let key = state::authoritative_anchor_key(
                        generation,
                        &a.holder.actor.execution_id,
                    )
                    .map_err(ioerr)?;
                    let (_, original) = meta_protocol::state::AnchorState::decode(
                        &Self::get(view, Family::State, &key)?,
                    )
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
                                || (active.actor.actor.fencing_token
                                    == v.actor.actor.fencing_token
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
                let key =
                    state::authoritative_anchor_key(generation, &v.actor.actor.execution_id)
                        .map_err(ioerr)?;
                let (_, actor) = meta_protocol::state::AnchorState::decode(&Self::get(
                    view,
                    Family::State,
                    &key,
                )?)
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
                let key = state::receipt_key(generation, scope, &active.operation_id)
                    .map_err(ioerr)?;
                let raw = Self::get(view, Family::Auxiliary, &key)?;
                if active.receipt.target.content_sha256 != active.receipt_sha256
                    || active.receipt.target.size_bytes
                        != i64::try_from(raw.len()).map_err(ioerr)?
                    || sha256(&raw) != active.receipt_sha256
                {
                    return Err(err(
                        "pending archive transfer lacks exact retained hot receipt",
                    ));
                }
                let key = state::authoritative_anchor_key(
                    generation,
                    &active.actor.actor.execution_id,
                )
                .map_err(ioerr)?;
                let (_, a) = meta_protocol::state::AnchorState::decode(&Self::get(
                    view,
                    Family::State,
                    &key,
                )?)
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
        }
        match &rec.value {
            RelativeValue::Anchor(anchor) => {
                let a = &anchor.anchor;
                let key = state::authoritative_owner_index_key(
                    generation,
                    &a.owner_id,
                    &a.owner_incarnation,
                    &a.execution_id,
                )
                .map_err(ioerr)?;
                let raw = Self::get(view, Family::Auxiliary, &key)?;
                let relative = self.relative(generation, &key)?;
                let v = self
                    .typed(manifest, SnapshotFamily::Auxiliary, &relative, &raw, apply)
                    .map_err(ioerr)?;
                match v.value {
                    RelativeValue::OwnerIndex { index, .. }
                        if index.token == a.fencing_token
                            && index.version == anchor.version
                            && v.revision == rec.revision =>
                    {
                        ()
                    }
                    _ => return Err(err("snapshot anchor has no exact owner index")),
                }
                if let Some((parent, _historical_token)) = &anchor.quality_parent {
                    // Original FK requires parent existence. Historical token
                    // can differ after parent reclaim; never rewrite it.
                    let key =
                        state::authoritative_anchor_key(generation, parent).map_err(ioerr)?;
                    let raw = Self::get(view, Family::State, &key)?;
                    let relative = self.relative(generation, &key)?;
                    let v = self
                        .typed(manifest, SnapshotFamily::State, &relative, &raw, apply)
                        .map_err(ioerr)?;
                    if !matches!(v.value, RelativeValue::Anchor(_)) {
                        return Err(err("snapshot quality parent closure missing"));
                    }
                }
            }
            RelativeValue::OwnerIndex {
                owner_id,
                owner_incarnation,
                execution_id,
                index,
            } => {
                let key = state::authoritative_anchor_key(generation, execution_id)
                    .map_err(ioerr)?;
                let raw = Self::get(view, Family::State, &key)?;
                let relative = self.relative(generation, &key)?;
                let v = self
                    .typed(manifest, SnapshotFamily::State, &relative, &raw, apply)
                    .map_err(ioerr)?;
                match v.value {
                    RelativeValue::Anchor(a)
                        if &a.anchor.owner_id == owner_id
                            && &a.anchor.owner_incarnation == owner_incarnation
                            && index.token == a.anchor.fencing_token
                            && index.version == a.version
                            && v.revision == rec.revision =>
                    {
                        ()
                    }
                    _ => return Err(err("snapshot owner index has no exact primary anchor")),
                }
            }
            RelativeValue::Worker(worker) => {
                let scope = &worker.scope_id;
                let identity = match &worker.value {
                    WorkerRelativeValue::Registration(v) => Some(&v.fence.identity),
                    WorkerRelativeValue::Lease(v) => Some(&v.fence.identity),
                    WorkerRelativeValue::Retired(v) => Some(&v.fence.identity),
                    WorkerRelativeValue::Budget(_) => None,
                };
                if let Some(identity) = identity {
                    let key = worker::registration_key(generation, scope, identity)
                        .map_err(ioerr)?;
                    let registration =
                        WorkerRegistrationRecord::decode(&Self::get(view, Family::State, &key)?)
                            .map_err(ioerr)?;
                    let key =
                        worker::lease_key(generation, scope, identity).map_err(ioerr)?;
                    let lease = WorkerLeaseRecord::decode(&Self::get(view, Family::State, &key)?)
                        .map_err(ioerr)?;
                    let current = require_member(registration, lease)?;
                    let key = state::clock_key(generation, scope).map_err(ioerr)?;
                    let raw = Self::get(view, Family::State, &key)?;
                    let (_, floor) = state::decode_clock(&raw).map_err(ioerr)?;
                    if current.registered_at > floor {
                        return Err(err(
                            "worker registration time exceeds exact committed scope clock floor",
                        ));
                    }
                    if current.fence.identity.worker_id != identity.worker_id {
                        return Err(err("worker logical key differs from exact primary"));
                    }
                    let key = worker::retired_identity_key(
                        generation,
                        scope,
                        &current.fence.identity,
                    )
                    .map_err(ioerr)?;
                    let terminal = view.read(Family::Auxiliary, &key).map_err(ioerr)?;
                    match (&current.lifecycle, terminal) {
                        (WorkerLifecycle::Retired, Some(raw)) => {
                            let retired = WorkerRetiredIdentity::decode(&raw).map_err(ioerr)?;
                            if retired.fence != current.fence {
                                return Err(err("current retired worker tombstone differs from exact current fence"));
                            }
                            require_retired_relationship(&current, &retired)?;
                        }
                        (WorkerLifecycle::Retired, None) | (_, Some(_)) => {
                            return Err(err(
                                "worker terminal tombstone closure differs from current lifecycle",
                            ))
                        }
                        _ => (),
                    }
                    if let WorkerRelativeValue::Retired(retired) = &worker.value {
                        require_retired_relationship(&current, retired)?;
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }
}
