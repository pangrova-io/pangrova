//! Snapshot selection planning: exact original grants, root history, hard-state
//! selection CAS and local-capture publication decisions.
use super::super::{ApplyError, PlanContext, PlanOutput, Planned};
use super::{
    err, get, ioerr, selected_hard_state, SnapshotGrantInput, SnapshotPlanContext,
    SnapshotPlanOutcome, SnapshotSelectAuthorization,
};
use meta_protocol::{
    command::InstantValue,
    root::directory::ROOT_DIRECTORY_SCOPE,
    root::genesis::{
        root_genesis_history_key, RootGenesisCommitment, RootGenesisHistory, ROOT_GENESIS_KEY,
    },
    scope::recovery::slots::{RecoveryGrantSlots, RecoveryVersionUse},
    snapshot::{grant, SnapshotLimits, SnapshotManifest},
    state::{
        self, AnchorState, GroupPlacementIdentity, ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY,
        GENERATION_HIGH_WATER_KEY, LAST_APPLIED_KEY, SNAPSHOT_SELECTION_KEY,
    },
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

fn manifest_owner<'a>(
    manifest: &SnapshotManifest,
    ctx: &PlanContext<'a>,
) -> Result<&'a GroupPlacementIdentity, ApplyError> {
    let placement = ctx
        .placement
        .ok_or_else(|| ApplyError::internal("snapshot plan requires physical placement"))?;
    manifest
        .require_scope(&placement.cluster_incarnation, &placement.group_id)
        .map_err(|_| ApplyError::internal("snapshot manifest differs from physical placement"))?;
    if manifest.membership.log_id.is_some_and(|member| {
        manifest
            .last_applied
            .is_none_or(|applied| !member.at_or_before(applied))
    }) {
        return Err(ApplyError::internal(
            "snapshot membership exceeds applied boundary",
        ));
    }
    Ok(placement)
}

/// Bind both the selector bytes and the hard-state fields to the exact
/// canonical manifest validated for this physical owner.
fn require_manifest<'a>(
    manifest: &SnapshotManifest,
    raw: &[u8],
    ctx: &PlanContext<'a>,
    limits: SnapshotLimits,
) -> Result<&'a GroupPlacementIdentity, ApplyError> {
    let placement = manifest_owner(manifest, ctx)?;
    let canonical = manifest
        .encode(limits)
        .map_err(|_| ApplyError::internal("invalid snapshot plan manifest"))?;
    if canonical != raw {
        return Err(ApplyError::internal(
            "snapshot selector bytes differ from planned manifest",
        ));
    }
    Ok(placement)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_select(
    generation: u64,
    next_generation: u64,
    manifest: &SnapshotManifest,
    manifest_raw: &[u8],
    authorization: SnapshotSelectAuthorization<'_>,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
    snapshot: &SnapshotPlanContext,
) -> Result<Planned, ApplyError> {
    let placement = require_manifest(manifest, manifest_raw, ctx, snapshot.limits)?;
    let selected = selected_hard_state(view, generation)?;
    let previous_snapshot = view
        .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
        .map_err(ioerr)?;
    let next_raw = state::encode_active_generation(next_generation).map_err(ioerr)?;
    let mut batch = AtomicBatch::new(ctx.batch);
    let minimum = match authorization {
        SnapshotSelectAuthorization::Incoming {
            grants,
            observed_at,
        } => {
            let minimum = stage_install_grants(
                view,
                placement,
                snapshot,
                &selected,
                manifest,
                grants,
                observed_at,
                &mut batch,
            )?;
            stage_root_history(
                view,
                selected.generation,
                selected.applied,
                next_generation,
                manifest,
                &mut batch,
            )?;
            minimum
        }
        #[cfg(feature = "snapshot-test-fixtures")]
        SnapshotSelectAuthorization::Fixture => {
            require_empty_archive_fixture(view, next_generation, snapshot.scan_limits)?;
            stage_fixture_root_history(
                view,
                selected.generation,
                selected.applied,
                next_generation,
                manifest,
                snapshot.scan_limits,
                &mut batch,
            )?;
            None
        }
    };
    for (key, value) in [
        (
            ACTIVE_GENERATION_KEY,
            Some(selected.selector_raw.as_slice()),
        ),
        (GENERATION_HIGH_WATER_KEY, Some(next_raw.as_slice())),
        (LAST_APPLIED_KEY, selected.applied_raw.as_deref()),
        (
            APPLIED_MEMBERSHIP_KEY,
            Some(selected.membership_raw.as_slice()),
        ),
        (SNAPSHOT_SELECTION_KEY, previous_snapshot.as_deref()),
    ] {
        batch
            .compare(Family::HardState, key, value)
            .map_err(ioerr)?;
    }
    batch
        .put(Family::HardState, ACTIVE_GENERATION_KEY, &next_raw)
        .map_err(ioerr)?;
    if let Some(id) = manifest.last_applied {
        batch
            .put(
                Family::HardState,
                LAST_APPLIED_KEY,
                &id.encode().map_err(ioerr)?,
            )
            .map_err(ioerr)?;
    } else {
        batch
            .delete(Family::HardState, LAST_APPLIED_KEY)
            .map_err(ioerr)?;
    }
    batch
        .put(
            Family::HardState,
            APPLIED_MEMBERSHIP_KEY,
            &manifest
                .membership
                .encode(snapshot.limits.membership)
                .map_err(ioerr)?,
        )
        .map_err(ioerr)?;
    batch
        .put(Family::HardState, SNAPSHOT_SELECTION_KEY, manifest_raw)
        .map_err(ioerr)?;
    Ok(Planned {
        output: PlanOutput::Snapshot(SnapshotPlanOutcome {
            next_generation: Some(next_generation),
            minimum_grant_expiry: minimum,
            ..SnapshotPlanOutcome::default()
        }),
        batch: Some(batch),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_validate_grants(
    generation: u64,
    manifest: &SnapshotManifest,
    grants: &[SnapshotGrantInput],
    observed_at: InstantValue,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
    snapshot: &SnapshotPlanContext,
) -> Result<Planned, ApplyError> {
    let placement = manifest_owner(manifest, ctx)?;
    let selected = selected_hard_state(view, generation)?;
    let mut scratch = AtomicBatch::new(ctx.batch);
    let minimum = stage_install_grants(
        view,
        placement,
        snapshot,
        &selected,
        manifest,
        grants,
        observed_at,
        &mut scratch,
    )?;
    Ok(Planned {
        output: PlanOutput::Snapshot(SnapshotPlanOutcome {
            minimum_grant_expiry: minimum,
            ..SnapshotPlanOutcome::default()
        }),
        batch: None,
    })
}

pub(super) fn plan_publish_selection(
    manifest: &SnapshotManifest,
    manifest_raw: &[u8],
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
    snapshot: &SnapshotPlanContext,
) -> Result<Planned, ApplyError> {
    require_manifest(manifest, manifest_raw, ctx, snapshot.limits)?;
    let previous = view
        .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
        .map_err(ioerr)?;
    let mut publish = true;
    if let Some(old) = &previous {
        let old_manifest = SnapshotManifest::decode(old, snapshot.limits).map_err(ioerr)?;
        match (old_manifest.last_applied, manifest.last_applied) {
            (Some(a), Some(b)) if a.index > b.index => publish = false,
            (Some(_), None) => publish = false,
            (Some(a), Some(b)) if a.index == b.index => {
                if old != manifest_raw {
                    return Err(ApplyError::corrupt(
                        "same applied snapshot boundary has inconsistent manifest",
                    ));
                }
                publish = false;
            }
            (None, None) => {
                if old != manifest_raw {
                    return Err(ApplyError::corrupt(
                        "same empty snapshot boundary has inconsistent manifest",
                    ));
                }
                publish = false;
            }
            _ => (),
        }
    }
    if !publish {
        return Ok(Planned {
            output: PlanOutput::Snapshot(SnapshotPlanOutcome::default()),
            batch: None,
        });
    }
    let mut batch = AtomicBatch::new(ctx.batch);
    batch
        .compare(
            Family::HardState,
            SNAPSHOT_SELECTION_KEY,
            previous.as_deref(),
        )
        .map_err(ioerr)?;
    batch
        .put(Family::HardState, SNAPSHOT_SELECTION_KEY, manifest_raw)
        .map_err(ioerr)?;
    Ok(Planned {
        output: PlanOutput::Snapshot(SnapshotPlanOutcome {
            published_selection: true,
            ..SnapshotPlanOutcome::default()
        }),
        batch: Some(batch),
    })
}

#[allow(clippy::too_many_arguments)]
fn stage_install_grants(
    view: &ReadView<'_>,
    placement: &meta_protocol::state::GroupPlacementIdentity,
    snapshot: &SnapshotPlanContext,
    selected: &super::SelectedHardState,
    manifest: &SnapshotManifest,
    grants: &[SnapshotGrantInput],
    now: InstantValue,
    batch: &mut AtomicBatch,
) -> io::Result<Option<InstantValue>> {
    if grants.len() > snapshot.grant_scope_capacity {
        return Err(err(
            "snapshot install grant roster exceeds physical selector bound",
        ));
    }
    // A zero-scope manifest requires no original business role grant; peer
    // transport membership was still independently authenticated.
    if grants.is_empty() {
        return Ok(None);
    }
    let mut minimum: Option<InstantValue> = None;
    let mut admin_preimages = crate::snapshot::AdminPreimages::default();
    let prior = selected
        .applied
        .ok_or_else(|| err("snapshot install requires existing co-located grant authority"))?;
    let incoming = manifest
        .last_applied
        .ok_or_else(|| err("snapshot install grant requires exact incoming full LogId"))?;
    for identity in grants {
        let scope = &identity.route.scope_id;
        let route_key = state::route_key(selected.generation, scope).map_err(ioerr)?;
        let route_raw = get(view, Family::State, &route_key)?;
        let (route_rev, route, _) = state::decode_route(&route_raw).map_err(ioerr)?;
        let grant_key =
            grant::grant_key(selected.generation, scope, placement.node_id).map_err(ioerr)?;
        let grant_raw = get(view, Family::State, &grant_key)?;
        let cell = RecoveryGrantSlots::decode(&grant_raw).map_err(ioerr)?;
        let mut exact = None;
        for v in cell.current.iter().chain(cell.ordinary.iter()) {
            if v.record.last_change_log.index == identity.revision
                && v.record_sha256().map_err(ioerr)? == identity.sha256
            {
                if exact.replace(v).is_some() {
                    return Err(err("ambiguous exact snapshot grant identity"));
                }
            }
        }
        let version = exact.ok_or_else(|| err("snapshot exact selected grant absent"))?;
        match &version.usage {
            RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary
                if route.scope_id == ROOT_DIRECTORY_SCOPE => {}
            RecoveryVersionUse::ScopedOrdinary(_) if route.scope_id != ROOT_DIRECTORY_SCOPE => {}
            RecoveryVersionUse::Qualified { floor, .. }
            | RecoveryVersionUse::QualifiedAdvance { floor, .. }
                if *floor == incoming => {}
            _ => {
                return Err(err(
                    "snapshot grant use does not authorize exact ordinary or recovery target",
                ))
            }
        }
        let grant = &version.record;
        if identity.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
            return Err(err("snapshot exact grant actor not reserved root anchor"));
        }
        let owner_scope = ROOT_DIRECTORY_SCOPE;
        let anchor_key = state::anchor_key(
            selected.generation,
            owner_scope,
            &identity.actor.execution_id,
        )
        .map_err(ioerr)?;
        let anchor_raw = get(view, Family::State, &anchor_key)?;
        let (anchor_rev, anchor) = AnchorState::decode(&anchor_raw).map_err(ioerr)?;
        let clock_key = state::clock_key(selected.generation, scope).map_err(ioerr)?;
        let clock_raw = get(view, Family::State, &clock_key)?;
        let (clock_rev, clock_floor) = state::decode_clock(&clock_raw).map_err(ioerr)?;
        if route != identity.route
            || route_rev > prior.index
            || anchor_rev > prior.index
            || clock_rev > prior.index
            || grant.last_change_log.index != identity.revision
            || version.record_sha256().map_err(ioerr)? != identity.sha256
        {
            return Err(err(
                "snapshot exact co-located original grant preimage changed",
            ));
        }
        let selected_role = match &version.usage {
            RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary => {
                crate::snapshot::require_current_admin(
                    view,
                    selected.generation,
                    &route,
                    &identity.actor,
                    &anchor,
                    identity.credential_sha256,
                    meta_protocol::snapshot::role::INSTALL,
                    prior,
                    snapshot.limits.membership,
                    clock_floor,
                    now,
                    &mut admin_preimages,
                )?
                .map(|(r, h, _)| (r, h))
            }
            RecoveryVersionUse::ScopedOrdinary(_) => crate::snapshot::require_current_scoped_admin(
                view,
                selected.generation,
                &route,
                &identity.actor,
                &anchor,
                identity.credential_sha256,
                meta_protocol::snapshot::role::INSTALL,
                prior,
                snapshot.limits.membership,
                clock_floor,
                now,
                &mut admin_preimages,
                true,
            )?
            .map(|(r, h, _)| (r, h)),
            RecoveryVersionUse::Qualified { .. } | RecoveryVersionUse::QualifiedAdvance { .. } => {
                crate::snapshot::require_qualified_recovery_admin(
                    view,
                    selected.generation,
                    &route,
                    &identity.actor,
                    &anchor,
                    identity.credential_sha256,
                    prior,
                    incoming,
                    snapshot.limits.membership,
                    clock_floor,
                    now,
                    &mut admin_preimages,
                )?
            }
            _ => None,
        };
        let Some((role, role_sha)) = selected_role else {
            return Err(err(
                "snapshot current original co-located admin role unavailable",
            ));
        };
        if role_sha != grant.original_authority_sha256 {
            return Err(err(
                "snapshot grant original authority role was revoked or superseded",
            ));
        }
        grant
            .require_current(
                &route,
                placement,
                &identity.actor,
                identity.credential_sha256,
                &anchor,
                prior,
                incoming,
                clock_floor,
                now,
            )
            .map_err(ioerr)?;
        let expires = grant
            .expires_at
            .min(anchor.anchor.expires_at)
            .min(role.expires_at);
        minimum = Some(minimum.map_or(expires, |d| d.min(expires)));
        for (key, raw) in [
            (&route_key, &route_raw),
            (&grant_key, &grant_raw),
            (&anchor_key, &anchor_raw),
            (&clock_key, &clock_raw),
        ] {
            admin_preimages.add_selected_state(key.clone(), raw.clone())?;
        }
    }
    admin_preimages.stage(batch)?;
    Ok(minimum)
}

fn selected_root_history(
    view: &ReadView<'_>,
    generation: u64,
    applied: Option<PersistedLogId>,
) -> io::Result<Option<(Vec<u8>, RootGenesisHistory)>> {
    let key = root_genesis_history_key(generation).map_err(ioerr)?;
    let raw = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(ioerr)?;
    let history = view.read(Family::State, &key).map_err(ioerr)?;
    match (raw, history) {
        (None, None) => Ok(None),
        (Some(raw), Some(history)) => {
            let marker = RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
            let h = RootGenesisHistory::decode(&history).map_err(ioerr)?;
            let id = applied
                .ok_or_else(|| err("root snapshot missing actual selected applied identity"))?;
            h.require_applied(id).map_err(ioerr)?;
            if marker != h.marker {
                return Err(err(
                    "selected root snapshot history differs from exact local signed marker",
                ));
            }
            Ok(Some((raw, h)))
        }
        (Some(_), None) => Err(err(
            "pending or missing original root history cannot install a snapshot",
        )),
        (None, Some(_)) => Err(err("root history cannot select a non-root physical owner")),
    }
}

fn stage_root_history(
    view: &ReadView<'_>,
    old_generation: u64,
    old_applied: Option<PersistedLogId>,
    next: u64,
    manifest: &SnapshotManifest,
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    let old = selected_root_history(view, old_generation, old_applied)?;
    let key = root_genesis_history_key(next).map_err(ioerr)?;
    let incoming = view.read(Family::State, &key).map_err(ioerr)?;
    match (old, incoming) {
        (None, None) => Ok(()),
        (Some((raw, old)), Some(incoming)) => {
            let h = RootGenesisHistory::decode(&incoming).map_err(ioerr)?;
            if h.canonical_genesis != old.canonical_genesis {
                return Err(err("incoming root history changed original signed body"));
            }
            let id = manifest.last_applied.ok_or_else(|| {
                err("incoming root history requires complete full applied identity")
            })?;
            h.require_applied(id).map_err(ioerr)?;
            let marker = if h == old && old.marker.ready.is_some() {
                old.marker.clone()
            } else {
                h.recover_local_marker(&old.marker, id).map_err(ioerr)?
            };
            batch
                .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&raw))
                .map_err(ioerr)?;
            if marker != old.marker {
                batch
                    .put(
                        Family::HardState,
                        ROOT_GENESIS_KEY,
                        &marker.encode().map_err(ioerr)?,
                    )
                    .map_err(ioerr)?;
            }
            Ok(())
        }
        _ => Err(err(
            "incoming root history lacks exact original committed owner/current authorization",
        )),
    }
}

#[cfg(feature = "snapshot-test-fixtures")]
fn stage_fixture_root_history(
    view: &ReadView<'_>,
    old_generation: u64,
    old_applied: Option<PersistedLogId>,
    next: u64,
    manifest: &SnapshotManifest,
    apply: crate::ApplyLimits,
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    use meta_storage::{ScanStart, StateFamily};
    let old = selected_root_history(view, old_generation, old_applied)?;
    let incoming = view
        .read(
            Family::State,
            &root_genesis_history_key(next).map_err(ioerr)?,
        )
        .map_err(ioerr)?;
    match (old, incoming) {
        (None, None) => Ok(()),
        (Some((raw, old)), Some(wire)) => {
            let h = RootGenesisHistory::decode(&wire).map_err(ioerr)?;
            if h != old {
                return Err(err("controlled fixture cannot alter original root history"));
            }
            batch
                .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&raw))
                .map_err(ioerr)?;
            Ok(())
        }
        (None, Some(wire)) => {
            if old_applied.is_some() {
                return Err(err("controlled root fixture requires pristine local owner"));
            }
            let (lo, hi) = state::generation_range(old_generation).map_err(ioerr)?;
            for family in [StateFamily::State, StateFamily::Auxiliary] {
                let mut cursor = view
                    .state_cursor(family, ScanStart::Inclusive(&lo), Some(&hi))
                    .map_err(ioerr)?;
                let page = cursor.next_page(1, apply.scan_bytes).map_err(ioerr)?;
                if !page.records.is_empty() || page.has_more {
                    return Err(err("controlled root fixture requires empty selected state"));
                }
            }
            let h = RootGenesisHistory::decode(&wire).map_err(ioerr)?;
            h.require_applied(manifest.last_applied.ok_or_else(|| {
                err("controlled root fixture requires exact full applied identity")
            })?)
            .map_err(ioerr)?;
            if h.marker.ready.is_none() || h.marker.retention_released.is_some() {
                return Err(err(
                    "controlled root fixture may seed Ready only, not retention release",
                ));
            }
            batch
                .compare(Family::HardState, ROOT_GENESIS_KEY, None)
                .map_err(ioerr)?;
            batch
                .put(
                    Family::HardState,
                    ROOT_GENESIS_KEY,
                    &h.marker.encode().map_err(ioerr)?,
                )
                .map_err(ioerr)?;
            Ok(())
        }
        _ => Err(err(
            "controlled root fixture cannot remove original history",
        )),
    }
}

#[cfg(feature = "snapshot-test-fixtures")]
fn require_empty_archive_fixture(
    view: &ReadView<'_>,
    generation: u64,
    apply: crate::ApplyLimits,
) -> io::Result<()> {
    use meta_protocol::state::RelativeValue;
    use meta_storage::{ScanStart, StateFamily};
    let (lo, hi) = state::generation_range(generation).map_err(ioerr)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(ioerr)?;
    loop {
        let page = cursor
            .next_page(apply.scan_records, apply.scan_bytes)
            .map_err(ioerr)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("fixture scan did not advance"));
        }
        for row in page.records {
            let prefix = state::generation_prefix(generation).map_err(ioerr)?;
            let relative = row
                .key
                .strip_prefix(prefix.as_slice())
                .ok_or_else(|| err("state cursor outside selected generation"))?;
            let record = state::validate_relative_record(
                false,
                relative,
                &row.value,
                apply.max_receipt_bytes,
                apply.max_anchors,
            )
            .map_err(ioerr)?;
            if matches!(record.value, RelativeValue::ArchiveRoot(ref root) if root.count != 0) {
                return Err(err(
                    "controlled fixture cannot seed nonempty external archive",
                ));
            }
        }
        if !page.has_more {
            break;
        }
    }
    Ok(())
}
