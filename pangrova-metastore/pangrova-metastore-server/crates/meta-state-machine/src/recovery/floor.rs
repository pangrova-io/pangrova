//! Actual original current group floor maintenance. One pending owner, one
//! selected immutable prior floor, original root actor & all voter grants.
//! No object I/O, separate commit, or historical authority promotion before
//! exact all-voter current provider proof.
use crate::CommittedCapacity;
use crate::{
    preimage::{err, need, prior},
    snapshot::AdminPreimages,
};
use meta_common::digest::sha256 as sha;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedResponse},
    group::floor::advance::{
        FloorAdvanceAction, FloorAdvanceAttempt, FloorAdvanceCommand, FloorAdvancePending,
        GroupRecoveryPending,
    },
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    receipt::archive::{
        backup::{root_backup_key, BackupPurpose, RootBackupTransfer},
        retention::ArchiveRetentionPolicy,
        transfer::ArchiveTransferState,
    },
    root::directory::{self, DirectoryBudget, GroupDescriptor, ScopeRoute, ROOT_DIRECTORY_SCOPE},
    root::genesis::{RootGenesisCommitment, RootRetentionRejection as Reject, ROOT_GENESIS_KEY},
    root::scope::scope_recovery_pending_key,
    scope::local::LocalScopeRoster,
    scope::recovery::release::{self, ScopeRecoveryQualified},
    scope::recovery::roster::{self, FloorAdvanceRoster, RecoveryGrantFact, RecoveryScopeFact},
    scope::recovery::slots::{RecoveryGrantSlots, RecoveryRoleSlots, RecoveryVersionUse},
    snapshot::grant,
    snapshot::role::{self, RootAdminFacts, INSTALL, RETENTION},
    state::{self, AnchorState, OwnerIndex, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use sha2::{Digest, Sha256};
use std::io;

#[derive(Clone)]
pub(crate) struct CurrentScope {
    route: MetaScopeRoute,
    directory: ScopeRoute,
    raw: Vec<u8>,
    clock: InstantValue,
}
pub(crate) struct SelectedFloorScopes {
    pub digest: [u8; 32],
    scopes: Vec<CurrentScope>,
    pub required_horizon: InstantValue,
    pub max_archive_protection_millis: u64,
}
/// Exact current bounded co-located directory closure. A remote directory
/// group count is not an active local scope; the actual ordered scope records
/// are proved, and unsupported remote routed scopes fail closed.
pub(crate) fn selected_scope_config(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    root_route: &MetaScopeRoute,
    now: InstantValue,
    pre: &mut AdminPreimages,
) -> io::Result<Option<SelectedFloorScopes>> {
    let marker_raw = need(view, Family::HardState, ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|v| !v.released_at.at_or_before(previous))
    {
        return Ok(None);
    }
    pre.add_hard(ROOT_GENESIS_KEY.to_vec(), marker_raw)?;
    let dk = directory::directory_budget_key(g).map_err(err)?;
    let dr = need(view, Family::State, &dk)?;
    let (rev, directory) = DirectoryBudget::decode(&dr).map_err(err)?;
    prior(rev, previous.index)?;
    pre.add(dk, Some(dr))?;
    let mut local = match LocalScopeRoster::begin(&directory, &marker, root_route, previous, None) {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let (lo, hi) = directory::scope_range(g).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut hash = Sha256::new();
    hash.update(b"PANGROVA-META-FLOOR-ACTIVE-SCOPE-CONFIG-V1\0");
    hash.update(directory.scopes.to_be_bytes());
    let mut scopes = Vec::new();
    let mut required = now;
    let mut max_archive_protection_millis = 0u64;
    loop {
        let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("floor scope roster cursor made no progress"));
        }
        for row in page.records {
            let d = ScopeRoute::decode(&row.value).map_err(err)?;
            let route = d.binding().map_err(err)?;
            if directory::scope_key(g, &route.scope_id).map_err(err)? != row.key {
                return Err(err("floor scope directory key mismatch"));
            }
            let q = if route.scope_id == ROOT_DIRECTORY_SCOPE {
                None
            } else {
                let key = release::scope_recovery_qualified_key(g, &route.scope_id).map_err(err)?;
                let raw = need(view, Family::State, &key)?;
                let q = ScopeRecoveryQualified::decode(&raw).map_err(err)?;
                pre.add(key, Some(raw.clone()))?;
                Some((q, raw))
            };
            if local.observe(&d, q.as_ref().map(|v| &v.0)).is_err() {
                return Ok(None);
            }
            let rk = state::route_key(g, &route.scope_id).map_err(err)?;
            let rr = need(view, Family::State, &rk)?;
            let (rev, binding, activation) = state::decode_route(&rr).map_err(err)?;
            if rev > previous.index || binding != route || activation != 1 {
                return Ok(None);
            }
            let ck = state::clock_key(g, &route.scope_id).map_err(err)?;
            let cr = need(view, Family::State, &ck)?;
            let (rev, clock) = state::decode_clock(&cr).map_err(err)?;
            if rev > previous.index || now < clock {
                return Ok(None);
            }
            let pk = state::archive_retention_key(g, &route.scope_id).map_err(err)?;
            let pr = need(view, Family::State, &pk)?;
            let (rev, policy) = ArchiveRetentionPolicy::decode(&pr).map_err(err)?;
            if rev > previous.index || policy.scope_id != route.scope_id {
                return Ok(None);
            }
            let bk = state::receipt_budget_key(g, &route.scope_id).map_err(err)?;
            let br = need(view, Family::State, &bk)?;
            let (rev, budget) = ReceiptBudget::decode(&br).map_err(err)?;
            prior(rev, previous.index)?;
            required = required.max(policy.required_archive_horizon(now).map_err(err)?);
            max_archive_protection_millis =
                max_archive_protection_millis.max(policy.min_archive_protection_millis);
            hash.update(sha(&row.value));
            hash.update(q.as_ref().map_or([0; 32], |v| sha(&v.1)));
            hash.update(policy.authority_config_sha256(&budget).map_err(err)?);
            for (k, v) in [
                (row.key, row.value.clone()),
                (rk, rr),
                (ck, cr),
                (pk, pr),
                (bk, br),
            ] {
                pre.add(k, Some(v))?;
            }
            scopes.push(CurrentScope {
                route,
                directory: d,
                raw: row.value,
                clock,
            });
        }
        if !page.has_more {
            break;
        }
    }
    if local.finish().is_err() {
        return Ok(None);
    }
    Ok(Some(SelectedFloorScopes {
        digest: hash.finalize().into(),
        scopes,
        required_horizon: required,
        max_archive_protection_millis,
    }))
}
/// Read-only selected current active scope configuration for the exact
/// maintenance supervisor; authority is separately the actual selected root
/// role/anchor via require_current_admin and same pinned ReadView. No caller
/// may substitute arbitrary scope routes.
pub fn read_floor_scope_routes(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    root_route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<Vec<MetaScopeRoute>>> {
    let mut facts = AdminPreimages::default();
    Ok(
        selected_scope_config(view, g, previous, root_route, now, &mut facts)?
            .map(|c| c.scopes.into_iter().map(|v| v.route).collect()),
    )
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedFloorAdvanceRoster {
    pub roster: FloorAdvanceRoster,
    pub scopes: Vec<RecoveryScopeFact>,
    pub grants: Vec<crate::scope::recovery::roster::SelectedRecoveryGrant>,
    pub required_horizon: InstantValue,
    pub max_archive_protection_millis: u64,
}
enum Promotion {
    Role(Vec<u8>, RecoveryRoleSlots),
    Grant(Vec<u8>, RecoveryGrantSlots),
}
pub(crate) struct PreparedFloorAdvanceRoster {
    pub roster: SelectedFloorAdvanceRoster,
    promotions: Vec<Promotion>,
    attempt: FloorAdvanceAttempt,
}
impl PreparedFloorAdvanceRoster {
    fn writes(
        self,
        old: PersistedLogId,
        new: PersistedLogId,
        digest: [u8; 32],
        applied: PersistedLogId,
    ) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut writes = Vec::with_capacity(self.promotions.len());
        for p in self.promotions {
            let (k, v) = match p {
                Promotion::Role(k, c) => (
                    k,
                    c.promote_floor(&self.attempt, old, new, digest, applied)
                        .map_err(err)?
                        .encode()
                        .map_err(err)?,
                ),
                Promotion::Grant(k, c) => (
                    k,
                    c.promote_floor(&self.attempt, old, new, digest, applied)
                        .map_err(err)?
                        .encode()
                        .map_err(err)?,
                ),
            };
            writes.push((k, v));
        }
        Ok(writes)
    }
}
/// Exact same selected facts as Begin, every scope must now have one
/// maintenance-only pending role and every current voter its exact grant.
/// The old current qualifications are untouched until final promotion.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_floor_roster(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    pending: &FloorAdvancePending,
    pending_raw: &[u8],
    group: &GroupDescriptor,
    group_raw: &[u8],
    root_route: &MetaScopeRoute,
    old_floor: &GroupRecoveryFloor,
    floor_raw: &[u8],
    captured: PersistedLogId,
    now: InstantValue,
    pre: &mut AdminPreimages,
) -> io::Result<Option<PreparedFloorAdvanceRoster>> {
    let Some(config) = selected_scope_config(view, g, previous, root_route, now, pre)? else {
        return Ok(None);
    };
    if pending
        .require_selected(
            root_route,
            group,
            group_raw,
            old_floor,
            floor_raw,
            config.digest,
            previous,
        )
        .is_err()
        || !pending.created.at_or_before(captured)
        || pending.created.index >= captured.index
        || !captured.at_or_before(previous)
    {
        return Ok(None);
    }
    let attempt = FloorAdvanceAttempt::from_pending(pending).map_err(err)?;
    let root_raw = need(
        view,
        Family::State,
        &directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
    )?;
    let actor_key =
        directory::actor_enrollment_key(g, pending.issuer.credential_sha256).map_err(err)?;
    let actor_raw = need(view, Family::State, &actor_key)?;
    let anchor_key =
        state::authoritative_anchor_key(g, &pending.issuer.actor.execution_id).map_err(err)?;
    let anchor_raw = need(view, Family::State, &anchor_key)?;
    let (ar, anchor) = AnchorState::decode(&anchor_raw).map_err(err)?;
    prior(ar, previous.index)?;
    let owner_key = state::authoritative_owner_index_key(
        g,
        &anchor.anchor.owner_id,
        &anchor.anchor.owner_incarnation,
        &anchor.anchor.execution_id,
    )
    .map_err(err)?;
    let owner_raw = need(view, Family::Auxiliary, &owner_key)?;
    let (ir, index) = OwnerIndex::decode(&owner_raw).map_err(err)?;
    if ir != ar
        || index.token != anchor.anchor.fencing_token
        || index.version != anchor.version
        || pending.issuer.require_current(&anchor, now).is_err()
    {
        return Ok(None);
    }
    pre.add(anchor_key, Some(anchor_raw))?;
    pre.add_aux(owner_key, owner_raw)?;
    pre.add(actor_key, Some(actor_raw.clone()))?;
    let mut scopes = Vec::new();
    let mut selected = Vec::new();
    let mut promotions = Vec::new();
    for s in config.scopes {
        let route = s.route;
        let facts =
            RootAdminFacts::from_original(&root_raw, &s.raw, group_raw, &actor_raw, previous)
                .map_err(err)?;
        let process = directory::RootActorProcess::for_actor(&facts.actor).map_err(err)?;
        let key = process.key(g).map_err(err)?;
        let raw = need(view, Family::State, &key)?;
        let (rev, actual) = directory::RootActorProcess::decode(&raw).map_err(err)?;
        if rev > previous.index || actual != process {
            return Ok(None);
        }
        pre.add(key, Some(raw))?;
        let rk = role::role_key(g, &route.scope_id).map_err(err)?;
        let rr = need(view, Family::State, &rk)?;
        let cell = RecoveryRoleSlots::decode(&rr).map_err(err)?;
        let Some(old) = cell.current.as_ref() else {
            return Ok(None);
        };
        if !cell.revision.at_or_before(previous)
            || if route.scope_id == ROOT_DIRECTORY_SCOPE
                && old.usage == RecoveryVersionUse::Ordinary
            {
                false
            } else {
                old.usage.exact_recovery_floor() != Some(old_floor.floor())
            }
        {
            return Ok(None);
        }
        let Ok(v) = cell.pending_floor(&attempt) else {
            return Ok(None);
        };
        let role = &v.record;
        if role.actor != pending.issuer.actor
            || role.credential_sha256 != pending.issuer.credential_sha256
            || !role.last_change.at_or_before(captured)
            || role
                .require_floor_maintenance_role(&facts, &anchor, previous, s.clock, now)
                .is_err()
        {
            return Ok(None);
        }
        let rsha = v.record_sha256().map_err(err)?;
        let mut grants = Vec::new();
        for n in &group.replica_nodes {
            if !n.voter {
                return Ok(None);
            }
            let key = grant::grant_key(g, &route.scope_id, n.placement.node_id).map_err(err)?;
            let raw = need(view, Family::State, &key)?;
            let gc = RecoveryGrantSlots::decode(&raw).map_err(err)?;
            let Some(old) = gc.current.as_ref() else {
                return Ok(None);
            };
            if !gc.revision.at_or_before(previous)
                || if route.scope_id == ROOT_DIRECTORY_SCOPE
                    && old.usage == RecoveryVersionUse::Ordinary
                {
                    false
                } else {
                    old.usage.exact_recovery_floor() != Some(old_floor.floor())
                }
            {
                return Ok(None);
            }
            let Ok(v) = gc.pending_floor(&attempt) else {
                return Ok(None);
            };
            let grant = &v.record;
            if grant.original_authority_sha256 != rsha
                || !grant.last_change_log.at_or_before(captured)
                || grant
                    .require_current(
                        &route,
                        &n.placement,
                        &role.actor,
                        role.credential_sha256,
                        &anchor,
                        previous,
                        captured,
                        s.clock,
                        now,
                    )
                    .is_err()
                || grant.expires_at > role.expires_at
            {
                return Ok(None);
            }
            let digest = v.record_sha256().map_err(err)?;
            grants.push(RecoveryGrantFact {
                target: n.placement.clone(),
                issued: grant.issued_log,
                grant_sha256: digest,
                expires: grant.expires_at,
            });
            selected.push(crate::scope::recovery::roster::SelectedRecoveryGrant {
                route: route.clone(),
                actor: role.actor.clone(),
                credential: role.credential_sha256,
                target: n.placement.clone(),
                revision: grant.last_change_log.index,
                issued: grant.issued_log,
                sha256: digest,
            });
            pre.add(key.clone(), Some(raw))?;
            promotions.push(Promotion::Grant(key, gc));
        }
        scopes.push(RecoveryScopeFact {
            route,
            route_identity_sha256: if s.directory.stable_scope_id == ROOT_DIRECTORY_SCOPE {
                facts.target_sha
            } else {
                roster::recovery_route_identity(&s.directory).map_err(err)?
            },
            role_sha256: rsha,
            role_issued: role.issued_at,
            role_expires: role.expires_at,
            grants,
        });
        pre.add(rk.clone(), Some(rr))?;
        promotions.push(Promotion::Role(rk, cell));
    }
    scopes.sort_by(|a, b| a.route.scope_id.cmp(&b.route.scope_id));
    selected.sort_by(|a, b| {
        a.route
            .scope_id
            .cmp(&b.route.scope_id)
            .then(a.target.node_id.cmp(&b.target.node_id))
    });
    let roster = FloorAdvanceRoster::from_selected(
        pending,
        pending_raw,
        group,
        group_raw,
        captured,
        &scopes,
    )
    .map_err(err)?;
    if roster.minimum_expiry <= now {
        return Ok(None);
    }
    Ok(Some(PreparedFloorAdvanceRoster {
        roster: SelectedFloorAdvanceRoster {
            roster,
            scopes,
            grants: selected,
            required_horizon: config.required_horizon,
            max_archive_protection_millis: config.max_archive_protection_millis,
        },
        promotions,
        attempt,
    }))
}
#[allow(clippy::too_many_arguments)]
pub fn read_floor_advance_roster(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    pending: &FloorAdvancePending,
    pending_raw: &[u8],
    group: &GroupDescriptor,
    group_raw: &[u8],
    route: &MetaScopeRoute,
    old: &GroupRecoveryFloor,
    floor_raw: &[u8],
    captured: PersistedLogId,
    now: InstantValue,
) -> io::Result<Option<SelectedFloorAdvanceRoster>> {
    let mut pre = AdminPreimages::default();
    Ok(prepare_floor_roster(
        view,
        g,
        prior,
        pending,
        pending_raw,
        group,
        group_raw,
        route,
        old,
        floor_raw,
        captured,
        now,
        &mut pre,
    )?
    .map(|v| v.roster))
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &FloorAdvanceCommand,
    batch: &mut AtomicBatch,
    limits: CommittedCapacity,
) -> io::Result<TypedResponse> {
    let denied = |reason| TypedResponse::RootRetentionRejected {
        applied_revision: applied.index,
        reason,
    };
    let Some(prior_id) = previous else {
        return Ok(denied(Reject::NotReady));
    };
    let (authority, action) = match cmd.details() {
        Ok(v) => v,
        Err(_) => return Ok(denied(Reject::StaleProof)),
    };
    let now = cmd.observed_at;
    let mut pre = AdminPreimages::default();
    let rk = state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let rr = need(view, Family::State, &rk)?;
    let (rev, physical, activation) = state::decode_route(&rr).map_err(err)?;
    if rev > prior_id.index || physical != cmd.route || activation != cmd.activation_version {
        return Ok(denied(Reject::StaleProof));
    }
    pre.add(rk, Some(rr))?;
    let ck = state::clock_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let cr = need(view, Family::State, &ck)?;
    let (rev, clock) = state::decode_clock(&cr).map_err(err)?;
    prior(rev, prior_id.index)?;
    if now < clock {
        return Ok(denied(Reject::ClockRegression));
    }
    pre.add(ck.clone(), Some(cr))?;
    let ak = state::authoritative_anchor_key(g, &authority.actor.execution_id).map_err(err)?;
    let ar = need(view, Family::State, &ak)?;
    let (rev, anchor) = AnchorState::decode(&ar).map_err(err)?;
    prior(rev, prior_id.index)?;
    let ix = state::authoritative_owner_index_key(
        g,
        &anchor.anchor.owner_id,
        &anchor.anchor.owner_incarnation,
        &anchor.anchor.execution_id,
    )
    .map_err(err)?;
    let ir = need(view, Family::Auxiliary, &ix)?;
    let (iv, index) = OwnerIndex::decode(&ir).map_err(err)?;
    if iv != rev || index.token != anchor.anchor.fencing_token || index.version != anchor.version {
        return Err(err("floor maintenance original anchor/index mismatch"));
    }
    pre.add(ak, Some(ar))?;
    pre.add_aux(ix, ir)?;
    let Some((_, role_sha, facts)) = crate::snapshot::admin::require_current_admin(
        view,
        g,
        &cmd.route,
        &authority.actor,
        &anchor,
        authority.credential_sha256,
        RETENTION | INSTALL,
        prior_id,
        limits.membership,
        clock,
        now,
        &mut pre,
    )?
    else {
        return Ok(denied(Reject::PermissionDenied));
    };
    if role_sha != authority.scoped_role_sha256
        || facts.group.voter_configs.len() != 1
        || facts.group.replica_nodes.iter().any(|n| !n.voter)
    {
        return Ok(denied(Reject::PermissionDenied));
    }
    let group_key = directory::group_key(g, &cmd.route.group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let fk = group_recovery_floor_key(g).map_err(err)?;
    let Some(fr) = view.read(Family::State, &fk).map_err(err)? else {
        return Ok(denied(Reject::NotReady));
    };
    let old = GroupRecoveryFloor::decode(&fr).map_err(err)?;
    old.require_applied(prior_id).map_err(err)?;
    if old.group_id != cmd.route.group_id
        || old.cluster_incarnation != cmd.route.cluster_incarnation
    {
        return Ok(denied(Reject::StaleProof));
    }
    let pk = scope_recovery_pending_key(g).map_err(err)?;
    let pending_raw = view.read(Family::State, &pk).map_err(err)?;
    // Root backup owner is independent of nonroot known custody; only exact
    // absence of a current root backup attempt permits Begin/Release.
    let policy_key = state::archive_retention_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let policy_raw = need(view, Family::State, &policy_key)?;
    let (rev, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    prior(rev, prior_id.index)?;
    let tk = state::archive_transfer_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let tr = need(view, Family::State, &tk)?;
    let (rev, transfer) =
        ArchiveTransferState::decode(&tr, policy.max_object_bytes).map_err(err)?;
    prior(rev, prior_id.index)?;
    let bk = root_backup_key(g).map_err(err)?;
    let br = need(view, Family::State, &bk)?;
    let (rev, backup) = RootBackupTransfer::decode(&br).map_err(err)?;
    backup.require_applied(rev, prior_id).map_err(err)?;
    backup.require_owner(&transfer).map_err(err)?;
    if !matches!(&action, FloorAdvanceAction::Cancel { .. })
        && (!transfer.active.is_idle() || backup.attempt.is_some())
    {
        return Ok(denied(Reject::StaleProof));
    }
    pre.add(fk.clone(), Some(fr.clone()))?;
    pre.add(pk.clone(), pending_raw.clone())?;
    pre.add(tk.clone(), Some(tr))?;
    pre.add(bk.clone(), Some(br.clone()))?;
    pre.add(policy_key, Some(policy_raw))?;
    match action {
        FloorAdvanceAction::Begin { expected_prior } => {
            if expected_prior.require_selected(&old, &fr).is_err() {
                return Ok(denied(Reject::StaleProof));
            }
            let Some(config) = selected_scope_config(view, g, prior_id, &cmd.route, now, &mut pre)?
            else {
                return Ok(denied(Reject::StaleProof));
            };
            if let Some(raw) = pending_raw {
                let GroupRecoveryPending::FloorAdvance(p) =
                    GroupRecoveryPending::decode(&raw).map_err(err)?
                else {
                    return Ok(denied(Reject::StaleProof));
                };
                if p.prior != expected_prior
                    || p.issuer != authority
                    || p.scope_roster_sha256 != config.digest
                    || p.require_selected(
                        &cmd.route,
                        &facts.group,
                        &group_raw,
                        &old,
                        &fr,
                        config.digest,
                        prior_id,
                    )
                    .is_err()
                {
                    return Ok(denied(Reject::StaleProof));
                }
                pre.stage(batch)?;
                return Ok(TypedResponse::ControlApplied {
                    applied_revision: p.created.index,
                });
            }
            let pending = FloorAdvancePending {
                route: cmd.route.clone(),
                created: applied,
                membership: facts.group.membership_log_id,
                group_descriptor_sha256: sha(&group_raw),
                scope_roster_sha256: config.digest,
                prior: expected_prior,
                issuer: authority,
            };
            let value = GroupRecoveryPending::FloorAdvance(pending)
                .encode()
                .map_err(err)?;
            if value.len() > limits.max_value_bytes {
                return Ok(denied(Reject::Capacity));
            }
            pre.stage(batch)?;
            batch.put(Family::State, &pk, &value).map_err(err)?;
            batch
                .put(
                    Family::State,
                    &ck,
                    &state::encode_clock(now, applied.index).map_err(err)?,
                )
                .map_err(err)?;
            Ok(TypedResponse::ControlApplied {
                applied_revision: applied.index,
            })
        }
        FloorAdvanceAction::Cancel {
            attempt,
            expected_current,
            backup_state_sha256,
        } => {
            if expected_current.require_selected(&old, &fr).is_err()
                || sha(&br) != backup_state_sha256
            {
                return Ok(denied(Reject::StaleProof));
            }
            let Some(raw) = pending_raw else {
                return Ok(denied(Reject::StaleProof));
            };
            let GroupRecoveryPending::FloorAdvance(pending) =
                GroupRecoveryPending::decode(&raw).map_err(err)?
            else {
                return Ok(denied(Reject::StaleProof));
            };
            if FloorAdvanceAttempt::from_pending(&pending).map_err(err)? != attempt
                || !pending.created.at_or_before(prior_id)
                || pending
                    .prior
                    .require_held_lineage(&old, &fr, pending.created)
                    .is_err()
            {
                return Ok(denied(Reject::StaleProof));
            }
            // Current exact issuer may explicitly cancel, or the new selected original
            // root recovery actor must hold a strictly higher global fence.
            if pending.issuer != authority
                && authority.actor.fencing_token <= pending.issuer.actor.fencing_token
            {
                return Ok(denied(Reject::PermissionDenied));
            }
            let replacement = if backup.attempt.is_some() {
                match backup.cancel_unsubmitted(&transfer, &attempt, policy.max_object_bytes) {
                    Ok((b, t)) => Some((
                        b.encode(applied.index).map_err(err)?,
                        t.encode(applied.index, policy.max_object_bytes)
                            .map_err(err)?,
                    )),
                    Err(_) => return Ok(denied(Reject::StaleProof)),
                }
            } else {
                if !transfer.active.is_idle() {
                    return Ok(denied(Reject::StaleProof));
                }
                if backup.completed.as_ref().is_some_and(|c|matches!(&c.purpose,BackupPurpose::FloorAdvance(p) if p.created==attempt.created&&p.pending_sha256==attempt.pending_sha256)){
     let b=match backup.cancel_completed(&transfer,&attempt,applied){Ok(v)=>v,Err(_)=>return Ok(denied(Reject::StaleProof))};
     Some((b.encode(applied.index).map_err(err)?,transfer.encode(applied.index,policy.max_object_bytes).map_err(err)?))
    }else{None}
            };
            let Some(config) = selected_scope_config(view, g, prior_id, &cmd.route, now, &mut pre)?
            else {
                return Ok(denied(Reject::StaleProof));
            };
            let mut writes = Vec::new();
            for scope in config.scopes {
                let key = role::role_key(g, &scope.route.scope_id).map_err(err)?;
                let raw = need(view, Family::State, &key)?;
                let role = RecoveryRoleSlots::decode(&raw).map_err(err)?;
                if let Some(p) = &role.pending {
                    if p.usage != RecoveryVersionUse::PendingAdvance(attempt.clone()) {
                        return Ok(denied(Reject::StaleProof));
                    }
                    let next = role.cancel_floor_pending(&attempt, applied).map_err(err)?;
                    pre.add(key.clone(), Some(raw))?;
                    writes.push((key, next.encode().map_err(err)?));
                }
                let (lo, hi) = grant::grant_range(g, &scope.route.scope_id).map_err(err)?;
                let mut cursor = view
                    .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
                    .map_err(err)?;
                let mut count = 0usize;
                loop {
                    let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
                    if page.records.is_empty() && page.has_more {
                        return Err(err("floor cancel grant cursor no progress"));
                    }
                    for row in page.records {
                        count += 1;
                        if count > grant::MAX_SCOPE_GRANT_SLOTS {
                            return Err(err(
                                "floor cancel selected grant roster over committed cap",
                            ));
                        }
                        let cell = RecoveryGrantSlots::decode(&row.value).map_err(err)?;
                        let record = &cell
                            .current
                            .as_ref()
                            .or(cell.pending.as_ref())
                            .or(cell.ordinary.as_ref())
                            .ok_or_else(|| err("empty floor cancel grant"))?
                            .record;
                        if record.route != scope.route
                            || grant::grant_key(g, &scope.route.scope_id, record.target.node_id)
                                .map_err(err)?
                                != row.key
                        {
                            return Err(err("floor cancel exact grant identity mismatch"));
                        }
                        if let Some(p) = &cell.pending {
                            if p.usage != RecoveryVersionUse::PendingAdvance(attempt.clone()) {
                                return Ok(denied(Reject::StaleProof));
                            }
                            let next = cell.cancel_floor_pending(&attempt, applied).map_err(err)?;
                            pre.add(row.key.clone(), Some(row.value))?;
                            writes.push((row.key, next.encode().map_err(err)?));
                        }
                    }
                    if !page.has_more {
                        break;
                    }
                }
            }
            if writes.iter().any(|(k, v)| {
                k.len().saturating_sub(9) > limits.max_key_bytes || v.len() > limits.max_value_bytes
            }) {
                return Ok(denied(Reject::Capacity));
            }
            pre.stage(batch)?;
            for (k, v) in writes {
                batch.put(Family::State, &k, &v).map_err(err)?;
            }
            if let Some((b, t)) = replacement {
                batch.put(Family::State, &bk, &b).map_err(err)?;
                batch.put(Family::State, &tk, &t).map_err(err)?;
            }
            batch.delete(Family::State, &pk).map_err(err)?;
            batch
                .put(
                    Family::State,
                    &ck,
                    &state::encode_clock(now, applied.index).map_err(err)?,
                )
                .map_err(err)?;
            Ok(TypedResponse::ControlApplied {
                applied_revision: applied.index,
            })
        }
        FloorAdvanceAction::Release(proof) => {
            let digest = match proof.digest() {
                Ok(v) => v,
                Err(_) => return Ok(denied(Reject::StaleProof)),
            };
            if pending_raw.is_none()
                && old.advanced_from.as_ref().is_some_and(|v| {
                    v.prior == proof.pending.prior
                        && FloorAdvanceAttempt::from_pending(&proof.pending)
                            .ok()
                            .as_ref()
                            == Some(&v.attempt)
                })
                && old.proof_sha256 == digest
                && old.floor() == proof.backup.applied()
            {
                pre.stage(batch)?;
                return Ok(TypedResponse::ControlApplied {
                    applied_revision: old.recorded_at.index,
                });
            }
            let Some(raw) = pending_raw else {
                return Ok(denied(Reject::StaleProof));
            };
            let GroupRecoveryPending::FloorAdvance(pending) =
                GroupRecoveryPending::decode(&raw).map_err(err)?
            else {
                return Ok(denied(Reject::StaleProof));
            };
            if pending != proof.pending || pending.issuer != authority {
                return Ok(denied(Reject::StaleProof));
            }
            let Some(completed) = backup.completed.as_ref() else {
                return Ok(denied(Reject::StaleProof));
            };
            if completed.proof != proof.backup || completed.completed_at != proof.completed_at {
                return Ok(denied(Reject::StaleProof));
            }
            let Some(plan) = prepare_floor_roster(
                view,
                g,
                prior_id,
                &pending,
                &raw,
                &facts.group,
                &group_raw,
                &cmd.route,
                &old,
                &fr,
                proof.backup.applied(),
                now,
                &mut pre,
            )?
            else {
                return Ok(denied(Reject::PermissionDenied));
            };
            if completed.purpose != BackupPurpose::FloorAdvance(plan.roster.roster.purpose.clone())
            {
                return Ok(denied(Reject::StaleProof));
            }
            let count = u16::try_from(plan.roster.grants.len() / facts.group.replica_nodes.len())
                .map_err(err)?;
            let commits = plan
                .roster
                .roster
                .voters
                .iter()
                .map(|v| (v.target.node_id, count, v.grant_roster_sha256))
                .collect::<Vec<_>>();
            if proof
                .require(
                    &facts.group,
                    prior_id,
                    plan.roster.required_horizon,
                    now,
                    &commits,
                )
                .is_err()
            {
                return Ok(denied(Reject::StaleProof));
            }
            let retained_through = proof.retained_through().map_err(err)?;
            let authorization_valid_through = plan.roster.roster.minimum_expiry;
            if authorization_valid_through <= now || retained_through <= now {
                return Ok(denied(Reject::PermissionDenied));
            }
            let floor = GroupRecoveryFloor {
                cluster_incarnation: cmd.route.cluster_incarnation.clone(),
                group_id: cmd.route.group_id.clone(),
                membership: facts.group.membership_log_id,
                recorded_at: applied,
                qualification_scope: None,
                advanced_from: Some(meta_protocol::group::floor::advance::FloorAdvanceOrigin {
                    prior: pending.prior,
                    attempt: plan.attempt.clone(),
                }),
                retained_through,
                max_archive_protection_millis: plan.roster.max_archive_protection_millis,
                authorization_valid_through,
                invalidated_at: None,
                proof_sha256: digest,
                captured_archive: completed.captured_archive.clone(),
                backup: proof.backup.clone(),
            };
            let value = floor.encode().map_err(err)?;
            let writes = plan.writes(old.floor(), floor.floor(), digest, applied)?;
            if value.len() > limits.max_value_bytes
                || writes.iter().any(|(k, v)| {
                    k.len().saturating_sub(9) > limits.max_key_bytes
                        || v.len() > limits.max_value_bytes
                })
            {
                return Ok(denied(Reject::Capacity));
            }
            pre.stage(batch)?;
            for (k, v) in writes {
                batch.put(Family::State, &k, &v).map_err(err)?;
            }
            batch.put(Family::State, &fk, &value).map_err(err)?;
            batch.delete(Family::State, &pk).map_err(err)?;
            batch
                .put(
                    Family::State,
                    &ck,
                    &state::encode_clock(now, applied.index).map_err(err)?,
                )
                .map_err(err)?;
            Ok(TypedResponse::ControlApplied {
                applied_revision: applied.index,
            })
        }
    }
}
