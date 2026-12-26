//! Same selected group exact original role and snapshot-grant conditional
//! transitions. No provider/network, no caller-created privilege, no separate
//! commit or root mirror. A cross-group root lookup is deliberately rejected.
use meta_common::digest::sha256 as sha;
use meta_protocol::scope::recovery::slots::{
    RecoveryGrantSlots, RecoveryRoleSlots, RecoveryVersionUse, ScopedArchiveAuthority,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedResponse},
    receipt::archive::transfer::ArchiveActor,
    root::directory::{self, ROOT_DIRECTORY_SCOPE},
    snapshot::grant,
    snapshot::role::{
        self, AdminOutcome, Change, GrantSnapshotInstallCommand, RoleAction, RootAdminFacts,
        ScopedAdminRoleCommand, SnapshotArchiveAdminRole,
    },
    state::{self, AnchorState},
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::{collections::BTreeMap, io};
fn err(s: impl std::fmt::Display) -> io::Error {
    io::Error::other(s.to_string())
}

fn deny(revision: u64) -> TypedResponse {
    TypedResponse::SnapshotAdmin {
        applied_revision: revision,
        outcome: AdminOutcome::Denied,
    }
}
fn result(
    revision: u64,
    record_revision: u64,
    record_sha256: [u8; 32],
    replay: bool,
) -> TypedResponse {
    TypedResponse::SnapshotAdmin {
        applied_revision: revision,
        outcome: if replay {
            AdminOutcome::Replay {
                record_revision,
                record_sha256,
            }
        } else {
            AdminOutcome::Updated {
                record_revision,
                record_sha256,
            }
        },
    }
}
/// Exact original typed local authority comparisons only. Private map,
/// populated exclusively by canonical existing state keys in this module.
#[derive(Default)]
pub struct AdminPreimages(
    BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    BTreeMap<Vec<u8>, Option<Vec<u8>>>,
);
impl AdminPreimages {
    pub(crate) fn add(&mut self, k: Vec<u8>, v: Option<Vec<u8>>) -> io::Result<()> {
        if let Some(old) = self.0.get(&k) {
            if old != &v {
                return Err(err("same pinned admin authority key differs"));
            }
            return Ok(());
        }
        self.0.insert(k, v);
        Ok(())
    }
    pub(crate) fn add_hard(&mut self, k: Vec<u8>, v: Vec<u8>) -> io::Result<()> {
        if let Some(old) = self.1.get(&k) {
            if old.as_deref() != Some(v.as_slice()) {
                return Err(err("same pinned hard authority differs"));
            }
            return Ok(());
        }
        self.1.insert(k, Some(v));
        Ok(())
    }
    pub fn add_selected_state(&mut self, k: Vec<u8>, v: Vec<u8>) -> io::Result<()> {
        self.add(k, Some(v))
    }
    pub(crate) fn add_aux(&mut self, k: Vec<u8>, v: Vec<u8>) -> io::Result<()> {
        if let Some(old) = self.2.get(&k) {
            if old.as_deref() != Some(v.as_slice()) {
                return Err(err("same pinned aux authority differs"));
            }
            return Ok(());
        }
        self.2.insert(k, Some(v));
        Ok(())
    }
    /// Merge same selected facts for a caller which already owns specific
    /// exact raw compare keys. An excluded preimage must exactly match the
    /// actual outer raw value; it is never silently discarded if different.
    pub(crate) fn merge_excluding(
        &mut self,
        other: Self,
        outer_state: &[(&[u8], &[u8])],
        outer_hard: &[(&[u8], &[u8])],
    ) -> io::Result<()> {
        for (k, v) in other.0 {
            if let Some((_, raw)) = outer_state.iter().find(|(key, _)| *key == k.as_slice()) {
                if v.as_deref() != Some(*raw) {
                    return Err(err("outer floor selected state preimage mismatch"));
                }
            } else {
                self.add(k, v)?;
            }
        }
        for (k, v) in other.1 {
            if let Some((_, raw)) = outer_hard.iter().find(|(key, _)| *key == k.as_slice()) {
                if v.as_deref() != Some(*raw) {
                    return Err(err("outer floor selected hard preimage mismatch"));
                }
            } else {
                self.add_hard(k, v.ok_or_else(|| err("floor hard preimage missing"))?)?;
            }
        }
        for (k, v) in other.2 {
            self.add_aux(k, v.ok_or_else(|| err("floor owner aux preimage missing"))?)?;
        }
        Ok(())
    }
    pub fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (k, v) in self.2 {
            batch
                .compare(Family::Auxiliary, &k, v.as_deref())
                .map_err(err)?;
        }
        for (k, v) in self.0 {
            batch
                .compare(Family::State, &k, v.as_deref())
                .map_err(err)?;
        }
        for (k, v) in self.1 {
            batch
                .compare(Family::HardState, &k, v.as_deref())
                .map_err(err)?;
        }
        Ok(())
    }
}
fn observed(view: &ReadView<'_>, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
    view.read(Family::State, key).map_err(err)
}
fn required(view: &ReadView<'_>, key: &[u8]) -> io::Result<Vec<u8>> {
    observed(view, key)?.ok_or_else(|| err("missing original co-located scope record"))
}
fn root_facts(
    view: &ReadView<'_>,
    generation: u64,
    route: &MetaScopeRoute,
    credential: [u8; 32],
    prior: PersistedLogId,
    membership_limits: MembershipLimits,
    compares: &mut AdminPreimages,
) -> io::Result<Option<RootAdminFacts>> {
    let root_key = directory::scope_key(generation, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let target_key = directory::scope_key(generation, &route.scope_id).map_err(err)?;
    let group_key = directory::group_key(generation, &route.group_id).map_err(err)?;
    let actor_key = directory::actor_enrollment_key(generation, credential).map_err(err)?;
    // Missing co-located root records is a denied, unsupported delegation,
    // never a remote root ReadIndex fallback.
    let Some(root) = observed(view, &root_key)? else {
        return Ok(None);
    };
    let Some(target) = observed(view, &target_key)? else {
        return Ok(None);
    };
    let Some(group) = observed(view, &group_key)? else {
        return Ok(None);
    };
    let Some(actor) = observed(view, &actor_key)? else {
        return Ok(None);
    };
    let facts =
        RootAdminFacts::from_original(&root, &target, &group, &actor, prior).map_err(err)?;
    let process = directory::RootActorProcess::for_actor(&facts.actor).map_err(err)?;
    let process_key = process.key(generation).map_err(err)?;
    let Some(process_raw) = observed(view, &process_key)? else {
        return Err(err("missing current root admin process index"));
    };
    let (process_revision, actual_process) =
        directory::RootActorProcess::decode(&process_raw).map_err(err)?;
    if process_revision > prior.index || actual_process != process {
        return Err(err("current root admin process index mismatch"));
    }
    compares.add(process_key, Some(process_raw))?;

    // Actual same selected group full membership, not a directory copy guessed
    // from endpoints. The one outer Apply/selector already compares this exact
    // HardState membership raw value, so never register a duplicate CAS here.
    let Some(membership_raw) = view
        .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
        .map_err(err)?
    else {
        return Err(err("missing exact original applied membership"));
    };
    let membership =
        PersistedStoredMembership::decode(&membership_raw, membership_limits).map_err(err)?;
    let descriptor_nodes = facts
        .group
        .replica_nodes
        .iter()
        .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
        .collect::<Vec<_>>();
    if membership.log_id != Some(facts.group.membership_log_id)
        || membership.membership.configs != facts.group.voter_configs
        || membership.membership.nodes != descriptor_nodes
    {
        return Ok(None);
    }
    for (k, v) in [
        (root_key, root),
        (target_key, target),
        (group_key, group),
        (actor_key, actor),
    ] {
        compares.add(k, Some(v))?;
    }
    Ok(Some(facts))
}
/// Used by both install grant publication and eventual original archive
/// retention actor gate. The exact current root directory is consulted under
/// the same target snapshot view, and every role/root record is compared.
pub fn require_current_admin(
    view: &ReadView<'_>,
    generation: u64,
    route: &MetaScopeRoute,
    actor: &ArchiveActor,
    anchor: &AnchorState,
    credential: [u8; 32],
    cap: u8,
    prior: PersistedLogId,
    membership_limits: MembershipLimits,
    clock_floor: InstantValue,
    now: InstantValue,
    compares: &mut AdminPreimages,
) -> io::Result<Option<(SnapshotArchiveAdminRole, [u8; 32], RootAdminFacts)>> {
    if route.scope_id != ROOT_DIRECTORY_SCOPE {
        return Ok(None);
    }
    let Some(facts) = root_facts(
        view,
        generation,
        route,
        credential,
        prior,
        membership_limits,
        compares,
    )?
    else {
        return Ok(None);
    };
    let role_key = role::role_key(generation, &route.scope_id).map_err(err)?;
    let Some(raw) = observed(view, &role_key)? else {
        return Ok(None);
    };
    let roles = RecoveryRoleSlots::decode(&raw).map_err(err)?;
    let Some(current) = roles.current.as_ref() else {
        return Ok(None);
    };
    let v = if roles.ordinary.is_some() {
        let Ok(v) = roles.root_ordinary() else {
            return Ok(None);
        };
        v
    } else {
        if current.usage != RecoveryVersionUse::Ordinary {
            return Ok(None);
        }
        current
    };
    let role = v.record.clone();
    if role.route.scope_id != route.scope_id || role.last_change.index > prior.index {
        return Err(err("current scoped admin role key/revision mismatch"));
    }
    if role
        .require_current(
            &facts,
            route,
            actor,
            anchor,
            credential,
            cap,
            prior,
            clock_floor,
            now,
        )
        .is_err()
    {
        return Ok(None);
    }
    let digest = v.record_sha256().map_err(err)?;
    compares.add(role_key, Some(raw))?;
    Ok(Some((role, digest, facts)))
}
fn scope_clock(
    view: &ReadView<'_>,
    generation: u64,
    route: &MetaScopeRoute,
    activation: u64,
    prior: PersistedLogId,
    now: InstantValue,
    pre: &mut AdminPreimages,
) -> io::Result<Option<(Vec<u8>, InstantValue)>> {
    let route_key = state::route_key(generation, &route.scope_id).map_err(err)?;
    let Some(raw) = observed(view, &route_key)? else {
        return Ok(None);
    };
    let (rev, actual, a) = state::decode_route(&raw).map_err(err)?;
    if rev > prior.index || actual.scope_id != route.scope_id {
        return Err(err("current admin generic route key/revision mismatch"));
    }
    if &actual != route || a != activation {
        return Ok(None);
    }
    let key = state::clock_key(generation, &route.scope_id).map_err(err)?;
    let clock_raw = required(view, &key)?;
    let (rev, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    if rev > prior.index {
        return Err(err("current admin clock beyond prior applied"));
    }
    if now < floor || now.nano % 1000 != 0 {
        return Ok(None);
    }
    pre.add(route_key, Some(raw))?;
    pre.add(key.clone(), Some(clock_raw))?;
    Ok(Some((key, floor)))
}
fn anchor(
    view: &ReadView<'_>,
    generation: u64,
    route: &MetaScopeRoute,
    actor: &ArchiveActor,
    prior: PersistedLogId,
    pre: &mut AdminPreimages,
) -> io::Result<Option<AnchorState>> {
    let key = state::anchor_key(generation, &route.scope_id, &actor.execution_id).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(None);
    };
    let (rev, a) = AnchorState::decode(&raw).map_err(err)?;
    if rev > prior.index || a.anchor.execution_id != actor.execution_id {
        return Err(err("current admin actor key/revision mismatch"));
    }
    pre.add(key, Some(raw))?;
    Ok(Some(a))
}
fn root_backup_idle_for_rotation(
    view: &ReadView<'_>,
    g: u64,
    pre: &mut AdminPreimages,
) -> io::Result<bool> {
    let pk = state::archive_retention_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let pr = required(view, &pk)?;
    let (_, policy) =
        meta_protocol::receipt::archive::retention::ArchiveRetentionPolicy::decode(&pr)
            .map_err(err)?;
    let tk = state::archive_transfer_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let tr = required(view, &tk)?;
    let (_, transfer) = meta_protocol::receipt::archive::transfer::ArchiveTransferState::decode(
        &tr,
        policy.max_object_bytes,
    )
    .map_err(err)?;
    let pending_key = meta_protocol::root::scope::scope_recovery_pending_key(g).map_err(err)?;
    let pending = observed(view, &pending_key)?;
    let idle = transfer.active.is_idle() && pending.is_none();
    pre.add(pending_key, pending)?;
    pre.add(pk, Some(pr))?;
    pre.add(tk, Some(tr))?;
    Ok(idle)
}
pub(crate) fn stage_role(
    view: &ReadView<'_>,
    generation: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    c: &ScopedAdminRoleCommand,
    batch: &mut AtomicBatch,
    capacity: crate::CommittedCapacity,
) -> io::Result<TypedResponse> {
    let membership_limits = capacity.membership;
    let rev = applied.index;
    let (i, now) = match c.details() {
        Ok(v) => v,
        Err(_) => return Ok(deny(rev)),
    };
    let Some(prior) = previous else {
        return Ok(deny(rev));
    };
    if matches!(
        &i.action,
        RoleAction::IssueRecovery { .. } | RoleAction::IssueFloorAdvance { .. }
    ) {
        return stage_recovery_role(
            view,
            generation,
            prior,
            applied,
            &i,
            now,
            c.activation_version,
            batch,
            membership_limits,
        );
    }
    if matches!(
        &i.action,
        RoleAction::IssueScopedArchive { .. } | RoleAction::RevokeScopedArchive { .. }
    ) {
        return stage_scoped_role(
            view,
            generation,
            prior,
            applied,
            &i,
            now,
            c.activation_version,
            batch,
            membership_limits,
        );
    }
    if i.route.scope_id != ROOT_DIRECTORY_SCOPE {
        return Ok(deny(rev));
    }
    let mut pre = AdminPreimages::default();
    let Some((clock_key, floor)) = scope_clock(
        view,
        generation,
        &i.route,
        c.activation_version,
        prior,
        now,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    let Some(facts) = root_facts(
        view,
        generation,
        &i.route,
        i.issuer_credential,
        prior,
        membership_limits,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    let role_key = role::role_key(generation, &i.route.scope_id).map_err(err)?;
    let raw = observed(view, &role_key)?;
    let cell = raw
        .as_ref()
        .map(|v| RecoveryRoleSlots::decode(v))
        .transpose()
        .map_err(err)?;
    let separate = cell
        .as_ref()
        .and_then(|s| s.current.as_ref())
        .is_some_and(|r| {
            matches!(
                r.usage,
                RecoveryVersionUse::Qualified { .. } | RecoveryVersionUse::QualifiedAdvance { .. }
            )
        });
    if cell.as_ref().is_some_and(|s| {
        s.current.as_ref().is_none_or(|r| {
            if separate {
                !matches!(
                    r.usage,
                    RecoveryVersionUse::Qualified { .. }
                        | RecoveryVersionUse::QualifiedAdvance { .. }
                )
            } else {
                r.usage != RecoveryVersionUse::Ordinary
            }
        }) || !separate && s.pending.is_some()
    }) {
        return Ok(deny(rev));
    }
    let old = cell
        .as_ref()
        .and_then(|s| {
            if separate {
                s.ordinary.as_ref()
            } else {
                s.current.as_ref()
            }
        })
        .map(|v| v.record.clone());
    if old
        .as_ref()
        .is_some_and(|r| r.route.scope_id != i.route.scope_id || r.last_change.index > prior.index)
    {
        return Err(err("scoped admin role key/revision mismatch"));
    }
    pre.add(role_key.clone(), raw.clone())?;
    let a = match &i.action {
        RoleAction::Issue { actor, .. }
        | RoleAction::IssueFloorAdvance { actor, .. }
        | RoleAction::IssueRecovery { actor, .. }
        | RoleAction::IssueScopedArchive { actor, .. } => {
            anchor(view, generation, &i.route, actor, prior, &mut pre)?
        }
        RoleAction::Revoke | RoleAction::RevokeScopedArchive { .. } => None,
    };
    let plan = match role::plan_role(
        &facts,
        &i,
        old.as_ref(),
        old.as_ref()
            .map(|r| r.encode().map(|v| sha(&v)))
            .transpose()
            .map_err(err)?,
        a.as_ref(),
        prior,
        applied,
        floor,
        now,
    ) {
        Ok(v) => v,
        Err(_) => return Ok(deny(rev)),
    };
    match plan {
        Change::Denied => Ok(deny(rev)),
        Change::Replay(r) => {
            pre.stage(batch)?;
            Ok(result(
                rev,
                r.last_change.index,
                sha(&r.encode().map_err(err)?),
                true,
            ))
        }
        Change::Write(mut r) => {
            if matches!(&i.action, RoleAction::Issue { .. }) {
                if !root_backup_idle_for_rotation(view, generation, &mut pre)?
                    || !separate
                        && !crate::recovery::horizon::permits_root_current_rotation(
                            view, generation, prior, now,
                        )?
                {
                    return Ok(deny(rev));
                }
            }
            if separate {
                let greatest = cell
                    .as_ref()
                    .into_iter()
                    .flat_map(|s| {
                        s.current
                            .iter()
                            .chain(s.pending.iter())
                            .chain(s.ordinary.iter())
                    })
                    .map(|v| v.record.epoch)
                    .max()
                    .unwrap_or(0);
                r.epoch = greatest
                    .checked_add(1)
                    .ok_or_else(|| err("root ordinary role epoch exhausted"))?;
            }
            let digest = sha(&r.encode().map_err(err)?);
            let next = match cell {
                None => RecoveryRoleSlots::new_current(r, applied),
                Some(c) if separate => c.replace_root_ordinary(r, applied),
                Some(c) => c.replace_current(r, applied),
            }
            .map_err(err)?;
            let bytes = next.encode().map_err(err)?;
            pre.stage(batch)?;
            if !separate {
                crate::recovery::horizon::invalidate_selected(
                    view, generation, prior, applied, batch,
                )?;
            }
            batch.put(Family::State, &role_key, &bytes).map_err(err)?;
            batch
                .put(
                    Family::State,
                    &clock_key,
                    &state::encode_clock(now, rev).map_err(err)?,
                )
                .map_err(err)?;
            Ok(result(rev, rev, digest, false))
        }
    }
}
pub(crate) fn stage_grant(
    view: &ReadView<'_>,
    generation: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    c: &GrantSnapshotInstallCommand,
    batch: &mut AtomicBatch,
    capacity: crate::CommittedCapacity,
) -> io::Result<TypedResponse> {
    let membership_limits = capacity.membership;
    let rev = applied.index;
    let (i, now) = match c.details() {
        Ok(v) => v,
        Err(_) => return Ok(deny(rev)),
    };
    let Some(prior) = previous else {
        return Ok(deny(rev));
    };
    if matches!(
        &i.action,
        role::GrantAction::IssueRecovery { .. } | role::GrantAction::IssueFloorAdvance { .. }
    ) {
        return stage_recovery_grant(
            view,
            generation,
            prior,
            applied,
            &i,
            now,
            c.activation_version,
            batch,
            membership_limits,
        );
    }
    if matches!(
        &i.action,
        role::GrantAction::IssueScopedArchive { .. }
            | role::GrantAction::RevokeScopedArchive { .. }
    ) {
        return stage_scoped_grant(
            view,
            generation,
            prior,
            applied,
            &i,
            now,
            c.activation_version,
            batch,
            membership_limits,
        );
    }
    if i.route.scope_id != ROOT_DIRECTORY_SCOPE {
        return Ok(deny(rev));
    }
    let mut pre = AdminPreimages::default();
    let Some((clock_key, floor)) = scope_clock(
        view,
        generation,
        &i.route,
        c.activation_version,
        prior,
        now,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    let Some(a) = anchor(view, generation, &i.route, &i.actor, prior, &mut pre)? else {
        return Ok(deny(rev));
    };
    let Some((role, role_sha, facts)) = require_current_admin(
        view,
        generation,
        &i.route,
        &i.actor,
        &a,
        i.credential,
        role::INSTALL,
        prior,
        membership_limits,
        floor,
        now,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    let key = grant::grant_key(generation, &i.route.scope_id, i.target.node_id).map_err(err)?;
    let raw = observed(view, &key)?;
    let cell = raw
        .as_ref()
        .map(|v| RecoveryGrantSlots::decode(v))
        .transpose()
        .map_err(err)?;
    let separate = cell
        .as_ref()
        .and_then(|s| s.current.as_ref())
        .is_some_and(|r| {
            matches!(
                r.usage,
                RecoveryVersionUse::Qualified { .. } | RecoveryVersionUse::QualifiedAdvance { .. }
            )
        });
    if cell.as_ref().is_some_and(|s| {
        s.current.as_ref().is_none_or(|r| {
            if separate {
                !matches!(
                    r.usage,
                    RecoveryVersionUse::Qualified { .. }
                        | RecoveryVersionUse::QualifiedAdvance { .. }
                )
            } else {
                r.usage != RecoveryVersionUse::Ordinary
            }
        }) || !separate && s.pending.is_some()
    }) {
        return Ok(deny(rev));
    }
    let old = cell
        .as_ref()
        .and_then(|s| {
            if separate {
                s.ordinary.as_ref()
            } else {
                s.current.as_ref()
            }
        })
        .map(|v| v.record.clone());
    if old.as_ref().is_some_and(|g| {
        g.route.scope_id != i.route.scope_id
            || g.target.node_id != i.target.node_id
            || g.last_change_log.index > prior.index
    }) {
        return Err(err("snapshot install grant key/revision mismatch"));
    }
    pre.add(key.clone(), raw.clone())?;
    // Never accumulate unbounded historical node slots. Stable node/storage
    // generation replacement uses its one existing slot. New membership may
    // consume a bounded slot; no age-delete or unproved retired-slot reuse.
    if old.is_none() {
        let (lo, hi) = grant::grant_range(generation, &i.route.scope_id).map_err(err)?;
        let mut cursor = view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let mut count = 0usize;
        loop {
            let page = cursor.next_page(1, 64 * 1024).map_err(err)?;
            if page.records.is_empty() && page.has_more {
                return Err(err("grant slot cursor made no progress"));
            }
            for row in page.records {
                let slots = RecoveryGrantSlots::decode(&row.value).map_err(err)?;
                let g = &slots
                    .current
                    .as_ref()
                    .or(slots.pending.as_ref())
                    .or(slots.ordinary.as_ref())
                    .ok_or_else(|| err("empty grant slot"))?
                    .record;
                if g.route.scope_id != i.route.scope_id
                    || g.last_change_log.index > prior.index
                    || grant::grant_key(generation, &g.route.scope_id, g.target.node_id)
                        .map_err(err)?
                        != row.key
                {
                    return Err(err("grant slot canonical identity mismatch"));
                }
                count += 1;
                if count >= grant::MAX_SCOPE_GRANT_SLOTS {
                    return Ok(deny(rev));
                }
            }
            if !page.has_more {
                break;
            }
        }
    }
    let plan = match role::plan_grant(
        &facts,
        &role,
        role_sha,
        &i,
        &a,
        old.as_ref(),
        old.as_ref()
            .map(|r| r.encode().map(|v| sha(&v)))
            .transpose()
            .map_err(err)?,
        prior,
        applied,
        floor,
        now,
    ) {
        Ok(v) => v,
        Err(_) => return Ok(deny(rev)),
    };
    match plan {
        Change::Denied => Ok(deny(rev)),
        Change::Replay(g) => {
            pre.stage(batch)?;
            Ok(result(
                rev,
                g.last_change_log.index,
                sha(&g.encode().map_err(err)?),
                true,
            ))
        }
        Change::Write(g) => {
            if matches!(&i.action, role::GrantAction::Issue { .. }) {
                if let Some(raw) = observed(
                    view,
                    &meta_protocol::group::floor::group_recovery_floor_key(generation)
                        .map_err(err)?,
                )? {
                    let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&raw)
                        .map_err(err)?;
                    if floor.invalidated_at.is_some() {
                        return Ok(deny(rev));
                    }
                }
                if !root_backup_idle_for_rotation(view, generation, &mut pre)?
                    || !separate
                        && !crate::recovery::horizon::permits_root_current_rotation(
                            view, generation, prior, now,
                        )?
                {
                    return Ok(deny(rev));
                }
            }
            let digest = sha(&g.encode().map_err(err)?);
            let next = match cell {
                None => RecoveryGrantSlots::new_current(g, applied),
                Some(c) if separate => c.replace_root_ordinary(g, applied),
                Some(c) => c.replace_current(g, applied),
            }
            .map_err(err)?;
            let bytes = next.encode().map_err(err)?;
            pre.stage(batch)?;
            if !separate {
                crate::recovery::horizon::invalidate_selected(
                    view, generation, prior, applied, batch,
                )?;
            }
            batch.put(Family::State, &key, &bytes).map_err(err)?;
            batch
                .put(
                    Family::State,
                    &clock_key,
                    &state::encode_clock(now, rev).map_err(err)?,
                )
                .map_err(err)?;
            Ok(result(rev, rev, digest, false))
        }
    }
}
/// Exact pending-scope witness is read from the original root directory. A
/// root Administrator's ordinary root authorization never becomes a wildcard.
fn require_pending_attempt(
    view: &ReadView<'_>,
    g: u64,
    facts: &RootAdminFacts,
    attempt: &meta_protocol::scope::recovery::slots::RecoveryAttemptIdentity,
    prior: PersistedLogId,
    pre: &mut AdminPreimages,
) -> io::Result<bool> {
    use meta_protocol::{
        root::directory::RouteState,
        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
        root::scope::scope_recovery_pending_key,
        scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    };
    let Some(marker) = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(err)?
    else {
        return Ok(false);
    };
    let marker_value = RootGenesisCommitment::decode(&marker).map_err(err)?;
    if marker_value
        .retention_released
        .as_ref()
        .is_none_or(|v| !v.released_at.at_or_before(prior))
    {
        return Ok(false);
    }
    pre.add_hard(ROOT_GENESIS_KEY.to_vec(), marker)?;
    let key = scope_recovery_pending_key(g).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(false);
    };
    let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending) =
        meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw).map_err(err)?
    else {
        return Ok(false);
    };
    if pending.route.scope_id != attempt.pending_scope_id
        || pending.created != attempt.created
        || pending.group_descriptor_sha256 != facts.group_sha
        || pending.membership != facts.group.membership_log_id
        || !pending.created.at_or_before(prior)
        || pending.route.group_id != facts.group.group_id
        || pending.route.cluster_incarnation != facts.root.cluster_incarnation
    {
        return Ok(false);
    }
    let pending_route_key = directory::scope_key(g, &pending.route.scope_id).map_err(err)?;
    let route_raw = required(view, &pending_route_key)?;
    let route = directory::ScopeRoute::decode(&route_raw).map_err(err)?;
    if route.state != RouteState::Provisioning
        || route.binding().map_err(err)? != pending.route
        || route.transfer_id.is_some()
    {
        return Ok(false);
    }
    pre.add(key, Some(raw))?;
    pre.add(pending_route_key, Some(route_raw))?;
    if facts.target.stable_scope_id == ROOT_DIRECTORY_SCOPE {
        return Ok(facts.target.state == RouteState::Active);
    }
    if facts.target.stable_scope_id == pending.route.scope_id {
        return Ok(facts.target == route);
    }
    let qk = scope_recovery_qualified_key(g, &facts.target.stable_scope_id).map_err(err)?;
    let Some(qr) = observed(view, &qk)? else {
        return Ok(false);
    };
    let q = ScopeRecoveryQualified::decode(&qr).map_err(err)?;
    if q.require_route(&facts.target, prior).is_err() {
        return Ok(false);
    }
    pre.add(qk, Some(qr))?;
    Ok(true)
}
#[derive(Clone, Copy)]
enum PendingRecoveryAttempt<'a> {
    Scope(&'a meta_protocol::scope::recovery::slots::RecoveryAttemptIdentity),
    Floor(&'a meta_protocol::group::floor::advance::FloorAdvanceAttempt),
}
impl PendingRecoveryAttempt<'_> {
    fn usage(&self) -> RecoveryVersionUse {
        match self {
            Self::Scope(a) => RecoveryVersionUse::Pending((*a).clone()),
            Self::Floor(a) => RecoveryVersionUse::PendingAdvance((*a).clone()),
        }
    }
    fn require_selected(
        &self,
        view: &ReadView<'_>,
        g: u64,
        facts: &RootAdminFacts,
        actor: &ArchiveActor,
        prior: PersistedLogId,
        now: InstantValue,
        pre: &mut AdminPreimages,
    ) -> io::Result<bool> {
        match self {
            Self::Scope(a) => require_pending_attempt(view, g, facts, a, prior, pre),
            Self::Floor(a) => {
                require_pending_floor_attempt(view, g, facts, actor, a, prior, now, pre)
            }
        }
    }
    fn require_role(
        &self,
        role: &SnapshotArchiveAdminRole,
        facts: &RootAdminFacts,
        anchor: &AnchorState,
        prior: PersistedLogId,
        floor: InstantValue,
        now: InstantValue,
    ) -> Result<(), meta_protocol::storage::CodecError> {
        match self {
            Self::Scope(_) if facts.target.stable_scope_id != ROOT_DIRECTORY_SCOPE => {
                role.require_pending_recovery(facts, anchor, prior, floor, now)
            }
            Self::Scope(_) => role.require_floor_maintenance_role(facts, anchor, prior, floor, now),
            Self::Floor(_) => role.require_floor_maintenance_role(facts, anchor, prior, floor, now),
        }
    }
    fn pending_role<'a>(
        &self,
        slots: &'a RecoveryRoleSlots,
    ) -> Result<
        &'a meta_protocol::scope::recovery::slots::RecoveryVersion<SnapshotArchiveAdminRole>,
        meta_protocol::storage::CodecError,
    > {
        match self {
            Self::Scope(a) => slots.pending_for(a),
            Self::Floor(a) => slots.pending_floor(a),
        }
    }
    fn stage_role(
        &self,
        cell: Option<RecoveryRoleSlots>,
        role: SnapshotArchiveAdminRole,
        applied: PersistedLogId,
    ) -> Result<RecoveryRoleSlots, meta_protocol::storage::CodecError> {
        match (self, cell) {
            (Self::Scope(a), None) => RecoveryRoleSlots::new_pending((*a).clone(), role, applied),
            (Self::Scope(a), Some(c)) => c.stage_pending((*a).clone(), role, applied),
            (Self::Floor(a), Some(c)) => c.stage_floor_pending((*a).clone(), role, applied),
            (Self::Floor(_), None) => Err(meta_protocol::storage::CodecError::Inconsistent),
        }
    }
    fn stage_grant(
        &self,
        cell: Option<RecoveryGrantSlots>,
        grant: meta_protocol::snapshot::grant::SnapshotInstallGrant,
        applied: PersistedLogId,
    ) -> Result<RecoveryGrantSlots, meta_protocol::storage::CodecError> {
        match (self, cell) {
            (Self::Scope(a), None) => RecoveryGrantSlots::new_pending((*a).clone(), grant, applied),
            (Self::Scope(a), Some(c)) => c.stage_pending((*a).clone(), grant, applied),
            (Self::Floor(a), Some(c)) => c.stage_floor_pending((*a).clone(), grant, applied),
            (Self::Floor(_), None) => Err(meta_protocol::storage::CodecError::Inconsistent),
        }
    }
}
#[allow(clippy::too_many_arguments)]
fn require_pending_floor_attempt(
    view: &ReadView<'_>,
    g: u64,
    facts: &RootAdminFacts,
    actor: &ArchiveActor,
    attempt: &meta_protocol::group::floor::advance::FloorAdvanceAttempt,
    prior: PersistedLogId,
    now: InstantValue,
    pre: &mut AdminPreimages,
) -> io::Result<bool> {
    use meta_protocol::{
        group::floor::advance::{FloorAdvanceAttempt, GroupRecoveryPending},
        group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
        root::scope::scope_recovery_pending_key,
    };
    let key = scope_recovery_pending_key(g).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(false);
    };
    let GroupRecoveryPending::FloorAdvance(pending) =
        GroupRecoveryPending::decode(&raw).map_err(err)?
    else {
        return Ok(false);
    };
    if FloorAdvanceAttempt::from_pending(&pending).map_err(err)? != *attempt
        || pending.issuer.actor != *actor
        || pending.issuer.credential_sha256 != facts.actor.certificate_sha256
        || !pending.created.at_or_before(prior)
    {
        return Ok(false);
    }
    let root_route = facts.root.binding().map_err(err)?;
    let Some(config) =
        crate::recovery::floor::selected_scope_config(view, g, prior, &root_route, now, pre)?
    else {
        return Ok(false);
    };
    let fk = group_recovery_floor_key(g).map_err(err)?;
    let fr = required(view, &fk)?;
    let floor = GroupRecoveryFloor::decode(&fr).map_err(err)?;
    floor.require_applied(prior).map_err(err)?;
    let gr = required(
        view,
        &directory::group_key(g, &facts.group.group_id).map_err(err)?,
    )?;
    if pending
        .require_selected(
            &root_route,
            &facts.group,
            &gr,
            &floor,
            &fr,
            config.digest,
            prior,
        )
        .is_err()
        || !facts
            .target
            .permits_ordinary(&facts.target.binding().map_err(err)?)
            .map_err(err)?
    {
        return Ok(false);
    }
    pre.add(key, Some(raw))?;
    pre.add(fk, Some(fr))?;
    Ok(true)
}
#[allow(clippy::too_many_arguments)]
fn stage_recovery_role(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    i: &meta_protocol::snapshot::role::RoleIntent,
    now: InstantValue,
    activation: u64,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
) -> io::Result<TypedResponse> {
    let (attempt, actor, expires_at) = match &i.action {
        RoleAction::IssueRecovery {
            attempt,
            actor,
            expires_at,
        } => (PendingRecoveryAttempt::Scope(attempt), actor, expires_at),
        RoleAction::IssueFloorAdvance {
            attempt,
            actor,
            expires_at,
        } => (PendingRecoveryAttempt::Floor(attempt), actor, expires_at),
        _ => return Ok(deny(applied.index)),
    };
    let rev = applied.index;
    if actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
        || *expires_at <= now
    {
        return Ok(deny(rev));
    }
    let mut pre = AdminPreimages::default();
    let Some((clock_key, _)) = scope_clock(view, g, &i.route, activation, prior, now, &mut pre)?
    else {
        return Ok(deny(rev));
    };
    let Some(facts) = root_facts(
        view,
        g,
        &i.route,
        i.issuer_credential,
        prior,
        membership_limits,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    if !attempt.require_selected(view, g, &facts, actor, prior, now, &mut pre)? {
        return Ok(deny(rev));
    }
    let root_binding = facts.root.binding().map_err(err)?;
    if scope_clock(view, g, &root_binding, activation, prior, now, &mut pre)?.is_none() {
        return Ok(deny(rev));
    }
    let Some(anchor) = anchor(view, g, &root_binding, actor, prior, &mut pre)? else {
        return Ok(deny(rev));
    };
    let owner_key = state::owner_index_key(
        g,
        ROOT_DIRECTORY_SCOPE,
        &anchor.anchor.owner_id,
        &anchor.anchor.owner_incarnation,
        &anchor.anchor.execution_id,
    )
    .map_err(err)?;
    let Some(owner_raw) = view.read(Family::Auxiliary, &owner_key).map_err(err)? else {
        return Ok(deny(rev));
    };
    let (ir, index) = state::OwnerIndex::decode(&owner_raw).map_err(err)?;
    if ir > prior.index
        || index.token != anchor.anchor.fencing_token
        || index.version != anchor.version
    {
        return Ok(deny(rev));
    }
    let key = role::role_key(g, &i.route.scope_id).map_err(err)?;
    let raw = observed(view, &key)?;
    let cell = raw
        .as_ref()
        .map(|v| RecoveryRoleSlots::decode(v))
        .transpose()
        .map_err(err)?;
    if i.route.scope_id == ROOT_DIRECTORY_SCOPE
        && matches!(attempt, PendingRecoveryAttempt::Scope(_))
        && cell.as_ref().is_none_or(|c| {
            c.current
                .as_ref()
                .is_none_or(|v| v.usage == RecoveryVersionUse::Ordinary)
                || c.ordinary.is_none()
        })
    {
        return Ok(deny(rev));
    }
    let old = cell.as_ref().and_then(|c| c.pending.as_ref());
    let intent = i.digest().map_err(err)?;
    if old.is_some_and(|o| o.usage != attempt.usage()) {
        return Ok(deny(rev));
    }
    if let Some(old) = old {
        if old.record.last_intent_sha256 == intent {
            if attempt
                .require_role(&old.record, &facts, &anchor, prior, now, now)
                .is_err()
            {
                return Ok(deny(rev));
            }
            pre.add(key, raw)?;
            pre.stage(batch)?;
            batch
                .compare(Family::Auxiliary, &owner_key, Some(&owner_raw))
                .map_err(err)?;
            return Ok(result(
                rev,
                old.record.last_change.index,
                old.record_sha256().map_err(err)?,
                true,
            ));
        }
    }
    let expected = old.map(|o| o.record_sha256()).transpose().map_err(err)?;
    if expected != i.expected_role {
        return Ok(deny(rev));
    }
    let old_epoch = cell
        .as_ref()
        .into_iter()
        .flat_map(|c| {
            c.current
                .iter()
                .chain(c.pending.iter())
                .chain(c.ordinary.iter())
        })
        .map(|v| v.record.epoch)
        .max()
        .unwrap_or(0);
    let role = SnapshotArchiveAdminRole {
        route: i.route.clone(),
        credential_sha256: i.issuer_credential,
        actor: actor.clone(),
        root_route_sha256: facts.root_sha,
        target_route_sha256: if i.route.scope_id == ROOT_DIRECTORY_SCOPE {
            facts.target_sha
        } else {
            meta_protocol::scope::recovery::release::ScopeRecoveryQualified::stable_route_sha256(
                &facts.target,
            )
            .map_err(err)?
        },
        group_sha256: facts.group_sha,
        root_actor_sha256: facts.actor_sha,
        root_membership: facts.group.membership_log_id,
        issued_at: applied,
        last_change: applied,
        last_intent_sha256: intent,
        epoch: old_epoch
            .checked_add(1)
            .ok_or_else(|| err("role version overflow"))?,
        capabilities: role::INSTALL,
        issued_clock: now,
        expires_at: *expires_at,
        active: true,
    };
    if attempt
        .require_role(&role, &facts, &anchor, applied, now, now)
        .is_err()
    {
        return Ok(deny(rev));
    }
    let digest = sha(&role.encode().map_err(err)?);
    let next = attempt.stage_role(cell, role, applied).map_err(err)?;
    let bytes = next.encode().map_err(err)?;
    pre.add(key.clone(), raw)?;
    pre.stage(batch)?;
    batch
        .compare(Family::Auxiliary, &owner_key, Some(&owner_raw))
        .map_err(err)?;
    batch.put(Family::State, &key, &bytes).map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, rev).map_err(err)?,
        )
        .map_err(err)?;
    Ok(result(rev, rev, digest, false))
}
#[allow(clippy::too_many_arguments)]
fn stage_recovery_grant(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    i: &meta_protocol::snapshot::role::GrantIntent,
    now: InstantValue,
    activation: u64,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
) -> io::Result<TypedResponse> {
    use meta_protocol::{
        scope::recovery::slots::RecoveryVersionUse, snapshot::grant::SnapshotInstallGrant,
        snapshot::role::GrantAction,
    };
    let (attempt, maximum_target, expires_at) = match &i.action {
        GrantAction::IssueRecovery {
            attempt,
            maximum_target,
            expires_at,
        } => (
            PendingRecoveryAttempt::Scope(attempt),
            maximum_target,
            expires_at,
        ),
        GrantAction::IssueFloorAdvance {
            attempt,
            maximum_target,
            expires_at,
        } => (
            PendingRecoveryAttempt::Floor(attempt),
            maximum_target,
            expires_at,
        ),
        _ => return Ok(deny(applied.index)),
    };
    let rev = applied.index;
    if i.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
        || *expires_at <= now
        || !applied.at_or_before(*maximum_target)
    {
        return Ok(deny(rev));
    }
    let mut pre = AdminPreimages::default();
    let Some((clock_key, floor)) =
        scope_clock(view, g, &i.route, activation, prior, now, &mut pre)?
    else {
        return Ok(deny(rev));
    };
    let Some(facts) = root_facts(
        view,
        g,
        &i.route,
        i.credential,
        prior,
        membership_limits,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    if !attempt.require_selected(view, g, &facts, &i.actor, prior, now, &mut pre)?
        || !facts
            .group
            .replica_nodes
            .iter()
            .any(|n| n.voter && n.placement == i.target)
    {
        return Ok(deny(rev));
    }
    let root_binding = facts.root.binding().map_err(err)?;
    if scope_clock(view, g, &root_binding, activation, prior, now, &mut pre)?.is_none() {
        return Ok(deny(rev));
    }
    let Some(anchor) = anchor(view, g, &root_binding, &i.actor, prior, &mut pre)? else {
        return Ok(deny(rev));
    };
    let owner_key = state::owner_index_key(
        g,
        ROOT_DIRECTORY_SCOPE,
        &anchor.anchor.owner_id,
        &anchor.anchor.owner_incarnation,
        &anchor.anchor.execution_id,
    )
    .map_err(err)?;
    let Some(owner_raw) = view.read(Family::Auxiliary, &owner_key).map_err(err)? else {
        return Ok(deny(rev));
    };
    let (ir, index) = state::OwnerIndex::decode(&owner_raw).map_err(err)?;
    if ir > prior.index
        || index.token != anchor.anchor.fencing_token
        || index.version != anchor.version
    {
        return Ok(deny(rev));
    }
    let role_key = role::role_key(g, &i.route.scope_id).map_err(err)?;
    let role_raw = required(view, &role_key)?;
    let roles = RecoveryRoleSlots::decode(&role_raw).map_err(err)?;
    let is_root = i.route.scope_id == ROOT_DIRECTORY_SCOPE;
    let root_original = is_root
        && matches!(attempt, PendingRecoveryAttempt::Scope(_))
        && roles
            .current
            .as_ref()
            .is_some_and(|v| v.usage == RecoveryVersionUse::Ordinary);
    let role_version = if root_original {
        let Some(v) = roles.current.as_ref() else {
            return Ok(deny(rev));
        };
        if v.usage != RecoveryVersionUse::Ordinary {
            return Ok(deny(rev));
        }
        v
    } else {
        let Ok(v) = attempt.pending_role(&roles) else {
            return Ok(deny(rev));
        };
        v
    };
    let role = &role_version.record;
    let role_sha = role_version.record_sha256().map_err(err)?;
    if role_sha != i.expected_role
        || role.actor != i.actor
        || role.credential_sha256 != i.credential
        || *expires_at > role.expires_at
        || *expires_at > anchor.anchor.expires_at
        || if root_original {
            role.require_current(
                &facts,
                &i.route,
                &i.actor,
                &anchor,
                i.credential,
                role::INSTALL,
                prior,
                floor,
                now,
            )
            .is_err()
        } else {
            attempt
                .require_role(role, &facts, &anchor, prior, floor, now)
                .is_err()
        }
    {
        return Ok(deny(rev));
    }
    let key = grant::grant_key(g, &i.route.scope_id, i.target.node_id).map_err(err)?;
    let raw = observed(view, &key)?;
    let cell = raw
        .as_ref()
        .map(|v| RecoveryGrantSlots::decode(v))
        .transpose()
        .map_err(err)?;
    if cell.is_none() {
        let (lo, hi) = grant::grant_range(g, &i.route.scope_id).map_err(err)?;
        let mut cursor = view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let mut count = 0usize;
        loop {
            let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
            if page.records.is_empty() && page.has_more {
                return Err(err("recovery grant cursor no progress"));
            }
            for row in page.records {
                let slots = RecoveryGrantSlots::decode(&row.value).map_err(err)?;
                let v = &slots
                    .current
                    .as_ref()
                    .or(slots.pending.as_ref())
                    .or(slots.ordinary.as_ref())
                    .ok_or_else(|| err("empty recovery grant cell"))?
                    .record;
                if v.route.scope_id != i.route.scope_id
                    || grant::grant_key(g, &v.route.scope_id, v.target.node_id).map_err(err)?
                        != row.key
                {
                    return Err(err("recovery grant slot identity mismatch"));
                }
                count += 1;
                if count >= grant::MAX_SCOPE_GRANT_SLOTS {
                    return Ok(deny(rev));
                }
            }
            if !page.has_more {
                break;
            }
        }
    }
    let old = cell.as_ref().and_then(|c| c.pending.as_ref());
    if old.is_some_and(|o| o.usage != attempt.usage()) {
        return Ok(deny(rev));
    }
    let intent = i.digest().map_err(err)?;
    if let Some(old) = old {
        if old.record.last_intent_sha256 == intent {
            if old.record.original_authority_sha256 != role_sha
                || old
                    .record
                    .require_current(
                        &i.route,
                        &i.target,
                        &i.actor,
                        i.credential,
                        &anchor,
                        prior,
                        old.record.issued_log,
                        floor,
                        now,
                    )
                    .is_err()
            {
                return Ok(deny(rev));
            }
            pre.add(key, raw)?;
            pre.add(role_key, Some(role_raw))?;
            pre.stage(batch)?;
            batch
                .compare(Family::Auxiliary, &owner_key, Some(&owner_raw))
                .map_err(err)?;
            return Ok(result(
                rev,
                old.record.last_change_log.index,
                old.record_sha256().map_err(err)?,
                true,
            ));
        }
    }
    let expected = old.map(|o| o.record_sha256()).transpose().map_err(err)?;
    if expected != i.expected_grant {
        return Ok(deny(rev));
    }
    let grant = SnapshotInstallGrant {
        route: i.route.clone(),
        target: i.target.clone(),
        actor: i.actor.clone(),
        credential_sha256: i.credential,
        original_authority_sha256: role_sha,
        issued_log: applied,
        maximum_target_log: *maximum_target,
        last_change_log: applied,
        last_intent_sha256: intent,
        active: true,
        issued_clock: now,
        expires_at: *expires_at,
    };
    let digest = sha(&grant.encode().map_err(err)?);
    let next = attempt.stage_grant(cell, grant, applied).map_err(err)?;
    let bytes = next.encode().map_err(err)?;
    pre.add(key.clone(), raw)?;
    pre.add(role_key, Some(role_raw))?;
    pre.stage(batch)?;
    batch
        .compare(Family::Auxiliary, &owner_key, Some(&owner_raw))
        .map_err(err)?;
    batch.put(Family::State, &key, &bytes).map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, rev).map_err(err)?,
        )
        .map_err(err)?;
    Ok(result(rev, rev, digest, false))
}
/// The selected historical scope-recovery role is usable only for the exact
/// current proven group recovery floor and exact target route. Never an
/// ordinary role or retention authority; never the staged pending version.
#[allow(clippy::too_many_arguments)]
pub fn require_qualified_recovery_admin(
    view: &ReadView<'_>,
    g: u64,
    route: &MetaScopeRoute,
    actor: &ArchiveActor,
    anchor: &AnchorState,
    credential: [u8; 32],
    prior: PersistedLogId,
    incoming: PersistedLogId,
    membership_limits: MembershipLimits,
    clock_floor: InstantValue,
    now: InstantValue,
    compares: &mut AdminPreimages,
) -> io::Result<Option<(SnapshotArchiveAdminRole, [u8; 32])>> {
    use meta_protocol::{
        group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
        scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
        scope::recovery::slots::RecoveryVersionUse,
    };
    let Some(facts) = root_facts(
        view,
        g,
        route,
        credential,
        prior,
        membership_limits,
        compares,
    )?
    else {
        return Ok(None);
    };
    let key = role::role_key(g, &route.scope_id).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(None);
    };
    let cell = RecoveryRoleSlots::decode(&raw).map_err(err)?;
    let Ok(v) = cell.current_for_floor(incoming) else {
        return Ok(None);
    };
    if !cell.revision.at_or_before(prior)
        || v.record.actor != *actor
        || v.record.credential_sha256 != credential
        || v.record
            .require_floor_maintenance_role(&facts, anchor, prior, clock_floor, now)
            .is_err()
    {
        return Ok(None);
    }
    let floor_key = group_recovery_floor_key(g).map_err(err)?;
    let floor_raw = required(view, &floor_key)?;
    let current = GroupRecoveryFloor::decode(&floor_raw).map_err(err)?;
    if current.require_applied(prior).is_err()
        || current.floor() != incoming
        || current.membership != facts.group.membership_log_id
        || current.invalidated_at.is_some()
        || now >= current.effective_deadline()
    {
        return Ok(None);
    }
    match &v.usage {
        RecoveryVersionUse::Qualified {
            attempt,
            floor,
            activation,
            proof_sha256,
        } => {
            if current.floor() != *floor
                || current.recorded_at != *activation
                || current.proof_sha256 != *proof_sha256
            {
                return Ok(None);
            }
            let qk = scope_recovery_qualified_key(g, &attempt.pending_scope_id).map_err(err)?;
            let qr = required(view, &qk)?;
            let q = ScopeRecoveryQualified::decode(&qr).map_err(err)?;
            if current.require_qualification(&q).is_err() || q.created != attempt.created {
                return Ok(None);
            }
            let rk = directory::scope_key(g, &attempt.pending_scope_id).map_err(err)?;
            let rr = required(view, &rk)?;
            let actual = directory::ScopeRoute::decode(&rr).map_err(err)?;
            if q.require_route(&actual, prior).is_err() {
                return Ok(None);
            }
            compares.add(qk, Some(qr))?;
            compares.add(rk, Some(rr))?;
        }
        RecoveryVersionUse::QualifiedAdvance {
            attempt,
            floor,
            activation,
            proof_sha256,
        } => {
            if current.floor() != *floor
                || current.recorded_at != *activation
                || current.proof_sha256 != *proof_sha256
                || current
                    .advanced_from
                    .as_ref()
                    .is_none_or(|v| v.attempt != *attempt)
            {
                return Ok(None);
            }
        }
        _ => return Ok(None),
    }
    // Historical activation of each nonroot scope remains independently exact.
    if route.scope_id != ROOT_DIRECTORY_SCOPE {
        let qk = scope_recovery_qualified_key(g, &route.scope_id).map_err(err)?;
        let qr = required(view, &qk)?;
        let q = ScopeRecoveryQualified::decode(&qr).map_err(err)?;
        if q.require_route(&facts.target, prior).is_err() {
            return Ok(None);
        }
        compares.add(qk, Some(qr))?;
    }
    let digest = v.record_sha256().map_err(err)?;
    let role = v.record.clone();
    compares.add(key, Some(raw))?;
    compares.add(floor_key, Some(floor_raw))?;
    Ok(Some((role, digest)))
}

struct ScopedSelected {
    qualification: meta_protocol::scope::recovery::release::ScopeRecoveryQualified,
    policy: meta_protocol::receipt::archive::retention::ArchiveRetentionPolicy,
    budget: state::ReceiptBudget,
    policy_raw_sha256: [u8; 32],
}
#[allow(clippy::too_many_arguments)]
fn scoped_selected(
    view: &ReadView<'_>,
    g: u64,
    route: &MetaScopeRoute,
    facts: &RootAdminFacts,
    witness: &ScopedArchiveAuthority,
    credential: [u8; 32],
    prior: PersistedLogId,
    pre: &mut AdminPreimages,
    compare_policy: bool,
    compare_marker: bool,
) -> io::Result<Option<ScopedSelected>> {
    let Some(v) = read_scoped_records(view, g, route, prior, pre, compare_policy, compare_marker)?
    else {
        return Ok(None);
    };
    if facts
        .require_scoped(
            route,
            credential,
            prior,
            witness,
            &v.qualification,
            &v.policy,
            &v.budget,
        )
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some(v))
}

/// Immutable inputs to an explicit scoped role request. These digests
/// cannot authorize an action; Apply rechecks the exact records and holder.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopedArchiveSelection {
    pub witness: ScopedArchiveAuthority,
    pub policy_record_sha256: [u8; 32],
}

/// One selected ReadView, shared with the role/grant write owner. The
/// caller checks the active directory route, applicable pending attempt,
/// voter membership, current administrator and live recovery floor.
pub fn observe_scoped_archive_selection(
    view: &ReadView<'_>,
    g: u64,
    route: &MetaScopeRoute,
    credential: [u8; 32],
    prior: PersistedLogId,
    now: InstantValue,
    membership: MembershipLimits,
) -> io::Result<Option<ScopedArchiveSelection>> {
    if !meta_protocol::receipt::archive::safety::terminal_archive_scope(&route.scope_id) {
        return Ok(None);
    }
    let mut pre = AdminPreimages::default();
    let Some(facts) = root_facts(view, g, route, credential, prior, membership, &mut pre)? else {
        return Ok(None);
    };
    if !root_clock(view, g, &facts, prior, now, &mut pre)? {
        return Ok(None);
    }
    let Some(v) = read_scoped_records(view, g, route, prior, &mut pre, false, false)? else {
        return Ok(None);
    };
    let witness = ScopedArchiveAuthority::from_selected(
        &v.qualification,
        &facts.target,
        &v.policy,
        &v.budget,
        prior,
    )
    .map_err(err)?;
    if facts
        .require_scoped(
            route,
            credential,
            prior,
            &witness,
            &v.qualification,
            &v.policy,
            &v.budget,
        )
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some(ScopedArchiveSelection {
        witness,
        policy_record_sha256: v.policy_raw_sha256,
    }))
}

fn read_scoped_records(
    view: &ReadView<'_>,
    g: u64,
    route: &MetaScopeRoute,
    prior: PersistedLogId,
    pre: &mut AdminPreimages,
    compare_policy: bool,
    compare_marker: bool,
) -> io::Result<Option<ScopedSelected>> {
    use meta_protocol::{
        receipt::archive::retention::ArchiveRetentionPolicy,
        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
        scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    };
    if route.scope_id == ROOT_DIRECTORY_SCOPE {
        return Ok(None);
    }
    let Some(marker) = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(err)?
    else {
        return Ok(None);
    };
    let m = RootGenesisCommitment::decode(&marker).map_err(err)?;
    if m.retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(prior))
    {
        return Ok(None);
    }
    if compare_marker {
        pre.add_hard(ROOT_GENESIS_KEY.to_vec(), marker)?;
    }
    let qk = scope_recovery_qualified_key(g, &route.scope_id).map_err(err)?;
    let Some(qr) = observed(view, &qk)? else {
        return Ok(None);
    };
    let qualification = ScopeRecoveryQualified::decode(&qr).map_err(err)?;
    let pk = state::archive_retention_key(g, &route.scope_id).map_err(err)?;
    let pv = required(view, &pk)?;
    let (pr, policy) = ArchiveRetentionPolicy::decode(&pv).map_err(err)?;
    if pr > prior.index {
        return Err(err("scoped archive policy outside applied"));
    }
    let bk = state::receipt_budget_key(g, &route.scope_id).map_err(err)?;
    let bv = required(view, &bk)?;
    let (br, budget) = state::ReceiptBudget::decode(&bv).map_err(err)?;
    if br > prior.index {
        return Err(err("scoped archive budget outside applied"));
    }
    pre.add(qk, Some(qr))?;
    let policy_raw_sha256 = sha(&pv);
    if compare_policy {
        pre.add(pk, Some(pv))?;
        pre.add(bk, Some(bv))?;
    }
    Ok(Some(ScopedSelected {
        qualification,
        policy,
        budget,
        policy_raw_sha256,
    }))
}
fn scoped_anchor(
    view: &ReadView<'_>,
    g: u64,
    actor: &ArchiveActor,
    prior: PersistedLogId,
    pre: &mut AdminPreimages,
    compare_anchor: bool,
) -> io::Result<Option<AnchorState>> {
    if actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
        return Ok(None);
    }
    let key = state::anchor_key(g, ROOT_DIRECTORY_SCOPE, &actor.execution_id).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(None);
    };
    let (ar, a) = AnchorState::decode(&raw).map_err(err)?;
    if ar > prior.index || a.anchor.execution_id != actor.execution_id {
        return Err(err("root scoped archive anchor identity/revision mismatch"));
    }
    let ik = state::owner_index_key(
        g,
        ROOT_DIRECTORY_SCOPE,
        &a.anchor.owner_id,
        &a.anchor.owner_incarnation,
        &a.anchor.execution_id,
    )
    .map_err(err)?;
    let Some(iv) = view.read(Family::Auxiliary, &ik).map_err(err)? else {
        return Err(err("root scoped archive anchor missing owner index"));
    };
    let (ir, i) = state::OwnerIndex::decode(&iv).map_err(err)?;
    if ir != ar || i.token != a.anchor.fencing_token || i.version != a.version {
        return Err(err("root scoped archive anchor owner index mismatch"));
    }
    if compare_anchor {
        pre.add(key, Some(raw))?;
    }
    pre.add_aux(ik, iv)?;
    Ok(Some(a))
}
fn root_clock(
    view: &ReadView<'_>,
    g: u64,
    facts: &RootAdminFacts,
    prior: PersistedLogId,
    now: InstantValue,
    pre: &mut AdminPreimages,
) -> io::Result<bool> {
    let route = facts.root.binding().map_err(err)?;
    let key = state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let raw = required(view, &key)?;
    let (_, _, activation) = state::decode_route(&raw).map_err(err)?;
    Ok(scope_clock(view, g, &route, activation, prior, now, pre)?.is_some())
}
/// Exact separate ordinary scoped permit. Caller archive mutation already
/// owns the same selected target policy/budget and anchor exact compares;
/// selector and standalone grant stages explicitly include them.
#[allow(clippy::too_many_arguments)]
pub fn require_current_scoped_admin(
    view: &ReadView<'_>,
    g: u64,
    route: &MetaScopeRoute,
    actor: &ArchiveActor,
    anchor: &AnchorState,
    credential: [u8; 32],
    cap: u8,
    prior: PersistedLogId,
    membership_limits: MembershipLimits,
    clock_floor: InstantValue,
    now: InstantValue,
    pre: &mut AdminPreimages,
    include_policy_and_anchor: bool,
) -> io::Result<Option<(SnapshotArchiveAdminRole, [u8; 32], RootAdminFacts)>> {
    let Some(facts) = root_facts(view, g, route, credential, prior, membership_limits, pre)? else {
        return Ok(None);
    };
    if !root_clock(view, g, &facts, prior, now, pre)? {
        return Ok(None);
    }
    let key = role::role_key(g, &route.scope_id).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(None);
    };
    let slots = RecoveryRoleSlots::decode(&raw).map_err(err)?;
    let Ok(v) = slots.scoped_ordinary() else {
        return Ok(None);
    };
    let RecoveryVersionUse::ScopedOrdinary(witness) = &v.usage else {
        return Ok(None);
    };
    let Some(selected) = scoped_selected(
        view,
        g,
        route,
        &facts,
        witness,
        credential,
        prior,
        pre,
        include_policy_and_anchor,
        !include_policy_and_anchor,
    )?
    else {
        return Ok(None);
    };
    let Some(a) = scoped_anchor(view, g, actor, prior, pre, include_policy_and_anchor)? else {
        return Ok(None);
    };
    if &a != anchor {
        return Err(err("scope archive selected root anchor differs"));
    }
    if v.record
        .require_scoped_current(
            &facts,
            route,
            actor,
            anchor,
            credential,
            cap,
            prior,
            clock_floor,
            now,
            witness,
            &selected.qualification,
            &selected.policy,
            &selected.budget,
        )
        .is_err()
    {
        return Ok(None);
    }
    let digest = v.record_sha256().map_err(err)?;
    let role = v.record.clone();
    pre.add(key, Some(raw))?;
    Ok(Some((role, digest, facts)))
}
#[allow(clippy::too_many_arguments)]
fn stage_scoped_role(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    i: &meta_protocol::snapshot::role::RoleIntent,
    now: InstantValue,
    activation: u64,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
) -> io::Result<TypedResponse> {
    let rev = applied.index;
    let (witness, issue) = match &i.action {
        RoleAction::IssueScopedArchive {
            witness,
            actor,
            capabilities,
            expires_at,
            expected_policy_sha256,
        } => (
            witness,
            Some((actor, *capabilities, *expires_at, *expected_policy_sha256)),
        ),
        RoleAction::RevokeScopedArchive { witness } => (witness, None),
        _ => return Ok(deny(rev)),
    };
    let mut pre = AdminPreimages::default();
    let Some((clock_key, _)) = scope_clock(view, g, &i.route, activation, prior, now, &mut pre)?
    else {
        return Ok(deny(rev));
    };
    let Some(facts) = root_facts(
        view,
        g,
        &i.route,
        i.issuer_credential,
        prior,
        membership_limits,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    if !root_clock(view, g, &facts, prior, now, &mut pre)? {
        return Ok(deny(rev));
    }
    let Some(selected) = scoped_selected(
        view,
        g,
        &i.route,
        &facts,
        witness,
        i.issuer_credential,
        prior,
        &mut pre,
        true,
        true,
    )?
    else {
        return Ok(deny(rev));
    };
    let key = role::role_key(g, &i.route.scope_id).map_err(err)?;
    let Some(raw) = observed(view, &key)? else {
        return Ok(deny(rev));
    };
    let cell = RecoveryRoleSlots::decode(&raw).map_err(err)?;
    let old = cell.ordinary.as_ref();
    let current_sha = old.map(|v| v.record_sha256()).transpose().map_err(err)?;
    let digest = i.digest().map_err(err)?;
    // Revoke may be made by the current original root actor after takeover,
    // never by the old expired actor named in the previous role.
    let current_key = state::anchor_key(
        g,
        ROOT_DIRECTORY_SCOPE,
        meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID,
    )
    .map_err(err)?;
    let Some(current_raw) = observed(view, &current_key)? else {
        return Ok(deny(rev));
    };
    let (_, a) = AnchorState::decode(&current_raw).map_err(err)?;
    let current = ArchiveActor {
        execution_id: a.anchor.execution_id.clone(),
        owner_id: a.anchor.owner_id.clone(),
        owner_incarnation: a.anchor.owner_incarnation.clone(),
        fencing_token: a.anchor.fencing_token,
    };
    let Some(anchor) = scoped_anchor(view, g, &current, prior, &mut pre, true)? else {
        return Ok(deny(rev));
    };
    if current.require_current(&anchor, now).is_err()
        || current.owner_id != facts.actor.logical_id
        || current.owner_incarnation != facts.actor.process_incarnation
    {
        return Ok(deny(rev));
    }
    if let Some(old) = old {
        if old.record.last_intent_sha256 == digest {
            if let Some((actor, cap, _, _)) = issue {
                if old
                    .record
                    .require_scoped_current(
                        &facts,
                        &i.route,
                        actor,
                        &anchor,
                        i.issuer_credential,
                        cap,
                        prior,
                        now,
                        now,
                        witness,
                        &selected.qualification,
                        &selected.policy,
                        &selected.budget,
                    )
                    .is_err()
                {
                    return Ok(deny(rev));
                }
            }
            pre.add(key, Some(raw))?;
            pre.stage(batch)?;
            return Ok(result(
                rev,
                old.record.last_change.index,
                old.record_sha256().map_err(err)?,
                true,
            ));
        }
    }
    if current_sha != i.expected_role {
        return Ok(deny(rev));
    }
    if issue.is_some()
        && !crate::recovery::horizon::require_current(
            view,
            g,
            prior,
            &i.route,
            now,
            membership_limits,
            batch,
        )?
    {
        return Ok(deny(rev));
    }
    let epoch = cell
        .current
        .iter()
        .chain(cell.pending.iter())
        .chain(cell.ordinary.iter())
        .map(|v| v.record.epoch)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| err("scoped archive role epoch exhausted"))?;
    let role = if let Some((actor, cap, expires, expected_policy)) = issue {
        if actor != &current
            || expires <= now
            || expires > anchor.anchor.expires_at
            || expected_policy != selected.policy_raw_sha256
        {
            return Ok(deny(rev));
        }
        SnapshotArchiveAdminRole {
            route: i.route.clone(),
            credential_sha256: i.issuer_credential,
            actor: actor.clone(),
            root_route_sha256: facts.root_sha,
            target_route_sha256: facts.target_sha,
            group_sha256: facts.group_sha,
            root_actor_sha256: facts.actor_sha,
            root_membership: facts.group.membership_log_id,
            issued_at: applied,
            last_change: applied,
            last_intent_sha256: digest,
            epoch,
            capabilities: cap,
            issued_clock: now,
            expires_at: expires,
            active: true,
        }
    } else {
        let Some(v) = old else { return Ok(deny(rev)) };
        if !v.record.active {
            return Ok(deny(rev));
        }
        let mut role = v.record.clone();
        role.active = false;
        role.last_change = applied;
        role.last_intent_sha256 = digest;
        role.epoch = epoch;
        role
    };
    let hash = sha(&role.encode().map_err(err)?);
    let next = cell
        .replace_scoped_ordinary(witness.clone(), role, applied)
        .map_err(err)?
        .encode()
        .map_err(err)?;
    pre.add(key.clone(), Some(raw))?;
    pre.stage(batch)?;
    batch.put(Family::State, &key, &next).map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, rev).map_err(err)?,
        )
        .map_err(err)?;
    Ok(result(rev, rev, hash, false))
}
#[allow(clippy::too_many_arguments)]
fn stage_scoped_grant(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    applied: PersistedLogId,
    i: &meta_protocol::snapshot::role::GrantIntent,
    now: InstantValue,
    activation: u64,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
) -> io::Result<TypedResponse> {
    use meta_protocol::snapshot::grant::SnapshotInstallGrant;
    use meta_protocol::snapshot::role::GrantAction;
    let rev = applied.index;
    let (witness, issue) = match &i.action {
        GrantAction::IssueScopedArchive {
            witness,
            maximum_target,
            expires_at,
        } => (witness, Some((*maximum_target, *expires_at))),
        GrantAction::RevokeScopedArchive { witness } => (witness, None),
        _ => return Ok(deny(rev)),
    };
    let mut pre = AdminPreimages::default();
    let Some((clock_key, floor)) =
        scope_clock(view, g, &i.route, activation, prior, now, &mut pre)?
    else {
        return Ok(deny(rev));
    };
    let Some(facts) = root_facts(
        view,
        g,
        &i.route,
        i.credential,
        prior,
        membership_limits,
        &mut pre,
    )?
    else {
        return Ok(deny(rev));
    };
    if !root_clock(view, g, &facts, prior, now, &mut pre)? {
        return Ok(deny(rev));
    }
    let Some(selected) = scoped_selected(
        view,
        g,
        &i.route,
        &facts,
        witness,
        i.credential,
        prior,
        &mut pre,
        true,
        true,
    )?
    else {
        return Ok(deny(rev));
    };
    let Some(anchor) = scoped_anchor(view, g, &i.actor, prior, &mut pre, true)? else {
        return Ok(deny(rev));
    };
    if i.actor.require_current(&anchor, now).is_err()
        || facts.actor.logical_id != i.actor.owner_id
        || facts.actor.process_incarnation != i.actor.owner_incarnation
        || !facts
            .group
            .replica_nodes
            .iter()
            .any(|n| n.placement == i.target)
    {
        return Ok(deny(rev));
    }
    let role_key = role::role_key(g, &i.route.scope_id).map_err(err)?;
    let role_raw = required(view, &role_key)?;
    let roles = RecoveryRoleSlots::decode(&role_raw).map_err(err)?;
    let Some(v) = roles.ordinary.as_ref() else {
        return Ok(deny(rev));
    };
    if v.usage != RecoveryVersionUse::ScopedOrdinary(witness.clone())
        || v.record_sha256().map_err(err)? != i.expected_role
    {
        return Ok(deny(rev));
    }
    if issue.is_some()
        && v.record
            .require_scoped_current(
                &facts,
                &i.route,
                &i.actor,
                &anchor,
                i.credential,
                role::INSTALL,
                prior,
                floor,
                now,
                witness,
                &selected.qualification,
                &selected.policy,
                &selected.budget,
            )
            .is_err()
    {
        return Ok(deny(rev));
    }
    let key = grant::grant_key(g, &i.route.scope_id, i.target.node_id).map_err(err)?;
    let raw = observed(view, &key)?;
    let slots = raw
        .as_ref()
        .map(|b| RecoveryGrantSlots::decode(b))
        .transpose()
        .map_err(err)?;
    let old = slots.as_ref().and_then(|s| s.ordinary.as_ref());
    let expected = old.map(|v| v.record_sha256()).transpose().map_err(err)?;
    let digest = i.digest().map_err(err)?;
    if let Some(old) = old {
        if old.record.last_intent_sha256 == digest {
            if issue.is_some()
                && old
                    .record
                    .require_current(
                        &i.route,
                        &i.target,
                        &i.actor,
                        i.credential,
                        &anchor,
                        prior,
                        old.record.issued_log,
                        floor,
                        now,
                    )
                    .is_err()
            {
                return Ok(deny(rev));
            }
            pre.add(key, raw)?;
            pre.add(role_key, Some(role_raw))?;
            pre.stage(batch)?;
            return Ok(result(
                rev,
                old.record.last_change_log.index,
                old.record_sha256().map_err(err)?,
                true,
            ));
        }
    }
    if expected != i.expected_grant {
        return Ok(deny(rev));
    }
    if issue.is_some()
        && !crate::recovery::horizon::require_current(
            view,
            g,
            prior,
            &i.route,
            now,
            membership_limits,
            batch,
        )?
    {
        return Ok(deny(rev));
    }
    if slots.is_none() {
        let (lo, hi) = grant::grant_range(g, &i.route.scope_id).map_err(err)?;
        let mut cursor = view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let mut count = 0usize;
        loop {
            let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
            if page.records.is_empty() && page.has_more {
                return Err(err("scoped grant range no progress"));
            }
            for row in page.records {
                let cell = RecoveryGrantSlots::decode(&row.value).map_err(err)?;
                let record = &cell
                    .current
                    .as_ref()
                    .or(cell.pending.as_ref())
                    .or(cell.ordinary.as_ref())
                    .ok_or_else(|| err("empty grant cell"))?
                    .record;
                if grant::grant_key(g, &record.route.scope_id, record.target.node_id)
                    .map_err(err)?
                    != row.key
                    || record.route.scope_id != i.route.scope_id
                {
                    return Err(err("grant roster key mismatch"));
                }
                count += 1;
                if count >= grant::MAX_SCOPE_GRANT_SLOTS {
                    return Ok(deny(rev));
                }
            }
            if !page.has_more {
                break;
            }
        }
    }
    let grant = if let Some((maximum, expires)) = issue {
        if !applied.at_or_before(maximum)
            || expires <= now
            || expires > v.record.expires_at
            || expires > anchor.anchor.expires_at
        {
            return Ok(deny(rev));
        }
        SnapshotInstallGrant {
            route: i.route.clone(),
            target: i.target.clone(),
            actor: i.actor.clone(),
            credential_sha256: i.credential,
            original_authority_sha256: i.expected_role,
            issued_log: applied,
            maximum_target_log: maximum,
            last_change_log: applied,
            last_intent_sha256: digest,
            active: true,
            issued_clock: now,
            expires_at: expires,
        }
    } else {
        let Some(old) = old else { return Ok(deny(rev)) };
        if !old.record.active {
            return Ok(deny(rev));
        }
        let mut g = old.record.clone();
        g.active = false;
        g.last_change_log = applied;
        g.last_intent_sha256 = digest;
        g
    };
    let hash = sha(&grant.encode().map_err(err)?);
    let next = match slots {
        Some(c) => c.replace_scoped_ordinary(witness.clone(), grant, applied),
        None => RecoveryGrantSlots::new_scoped_grant(witness.clone(), grant, applied),
    }
    .map_err(err)?
    .encode()
    .map_err(err)?;
    pre.add(key.clone(), raw)?;
    pre.add(role_key, Some(role_raw))?;
    pre.stage(batch)?;
    batch.put(Family::State, &key, &next).map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, rev).map_err(err)?,
        )
        .map_err(err)?;
    Ok(result(rev, rev, hash, false))
}
