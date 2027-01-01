//! Cross-record checks on the generation pinned by the snapshot scan.
mod archive;
mod recovery;
use super::{err, ioerr, SnapshotOwner};
use meta_protocol::{
    snapshot::{SnapshotFamily, SnapshotManifest},
    state::{self, RelativeValue, SnapshotCrossCheck, ValidatedRelativeRecord},
    watch::{self, WatchWatermark},
    worker::{
        self, WorkerLeaseRecord, WorkerLifecycle, WorkerRegistrationRecord, WorkerRelativeValue,
        WorkerRetiredIdentity,
    },
};
use meta_state_machine::{
    worker::{require_member, require_retired_relationship},
    ApplyLimits,
};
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
        let actor_key = directory::actor_enrollment_key(generation, process.certificate_sha256)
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

    pub(super) fn cross_check(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        manifest: &SnapshotManifest,
        rec: &ValidatedRelativeRecord,
        apply: ApplyLimits,
    ) -> io::Result<()> {
        let scope = &rec.scope_id;
        let policy = rec.value.snapshot_policy();
        for (key, kind) in [
            (state::route_key(generation, scope).map_err(ioerr)?, 1u8),
            (state::clock_key(generation, scope).map_err(ioerr)?, 5u8),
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
            if v.value.snapshot_class() != state::SnapshotRecordClass::WorkerBudget {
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
        if policy.cross_check == SnapshotCrossCheck::SnapshotArchiveAdminRole {
            let RelativeValue::SnapshotArchiveAdminRole(cell) = &rec.value else {
                return Err(err("snapshot admin role policy/variant mismatch"));
            };
            let route_key = state::route_key(generation, scope).map_err(ioerr)?;
            let (_, route, _) =
                state::decode_route(&Self::get(view, Family::State, &route_key)?).map_err(ioerr)?;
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
                let key = state::anchor_key(generation, owner_scope, &role.actor.execution_id)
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
        if policy.cross_check == SnapshotCrossCheck::SnapshotInstallGrant {
            let RelativeValue::SnapshotInstallGrant(cell) = &rec.value else {
                return Err(err("snapshot install grant policy/variant mismatch"));
            };
            let route_key = state::route_key(generation, scope).map_err(ioerr)?;
            let (_, route, _) =
                state::decode_route(&Self::get(view, Family::State, &route_key)?).map_err(ioerr)?;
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
        if policy.cross_check == SnapshotCrossCheck::RouteArchive {
            self.cross_check_route_archive(view, generation, manifest, rec)?;
        }
        match policy.cross_check {
            SnapshotCrossCheck::Anchor => {
                let RelativeValue::Anchor(anchor) = &rec.value else {
                    return Err(err("snapshot anchor policy/variant mismatch"));
                };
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
                if let Some((parent, historical_token)) = &anchor.quality_parent {
                    // Original FK requires parent existence. Historical token
                    // can differ after parent reclaim; never rewrite it.
                    let key = state::authoritative_anchor_key(generation, parent).map_err(ioerr)?;
                    let raw = Self::get(view, Family::State, &key)?;
                    let relative = self.relative(generation, &key)?;
                    let v = self
                        .typed(manifest, SnapshotFamily::State, &relative, &raw, apply)
                        .map_err(ioerr)?;
                    let RelativeValue::Anchor(original) = v.value else {
                        return Err(err("snapshot quality parent closure missing"));
                    };
                    // Live pairs are checked from the unique reverse row. Retired
                    // children retain their original evidence after parent reclaim.
                    if anchor.retired
                        && (original.quality_parent.is_some()
                            || original.anchor.fencing_token < *historical_token
                            || original.query_tenant != anchor.query_tenant
                            || original
                                .coordinator_work
                                .as_ref()
                                .is_none_or(|work| work.token != *historical_token))
                    {
                        return Err(err("retired quality child lost its charged parent"));
                    }
                }
            }
            SnapshotCrossCheck::OwnerIndex => {
                let RelativeValue::OwnerIndex {
                    owner_id,
                    owner_incarnation,
                    execution_id,
                    index,
                } = &rec.value
                else {
                    return Err(err("snapshot owner index policy/variant mismatch"));
                };
                let key =
                    state::authoritative_anchor_key(generation, execution_id).map_err(ioerr)?;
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
            SnapshotCrossCheck::Worker => {
                let RelativeValue::Worker(worker) = &rec.value else {
                    return Err(err("snapshot worker policy/variant mismatch"));
                };
                let scope = &worker.scope_id;
                let identity = match &worker.value {
                    WorkerRelativeValue::Registration(v) => Some(&v.fence.identity),
                    WorkerRelativeValue::Lease(v) => Some(&v.fence.identity),
                    WorkerRelativeValue::Retired(v) => Some(&v.fence.identity),
                    WorkerRelativeValue::Budget(_) => None,
                };
                if let Some(identity) = identity {
                    let key =
                        worker::registration_key(generation, scope, identity).map_err(ioerr)?;
                    let registration =
                        WorkerRegistrationRecord::decode(&Self::get(view, Family::State, &key)?)
                            .map_err(ioerr)?;
                    let key = worker::lease_key(generation, scope, identity).map_err(ioerr)?;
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
                    let key =
                        worker::retired_identity_key(generation, scope, &current.fence.identity)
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
            SnapshotCrossCheck::None
            | SnapshotCrossCheck::RouteArchive
            | SnapshotCrossCheck::SnapshotArchiveAdminRole
            | SnapshotCrossCheck::SnapshotInstallGrant => {}
        }
        Ok(())
    }
}
