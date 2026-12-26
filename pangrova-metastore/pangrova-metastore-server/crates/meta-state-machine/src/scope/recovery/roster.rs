//! Exact selected same-group scope/grant roster. Returns a private promotion
//! plan, never commits or calls a provider. Stage16 supplies the exact final
//! qualified witness only after the all-voter provider proof has passed.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    group::floor::GroupRecoveryFloor,
    receipt::archive::{backup::proof::VerifiedBackupCoverage, retention::ArchiveRetentionPolicy},
    root::directory::{
        self, DirectoryBudget, GroupDescriptor, RootActorProcess, RouteState, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    root::scope::{self, ScopeRecoveryPending},
    scope::recovery::release::{self, ScopeRecoveryQualified},
    scope::recovery::roster::{
        self, RecoveryGrantFact, RecoveryRoster, RecoveryScopeFact, MAX_RECOVERY_SCOPES,
    },
    scope::recovery::slots::{
        RecoveryAttemptIdentity, RecoveryGrantSlots, RecoveryRoleSlots, RecoveryVersionUse,
    },
    snapshot::grant,
    snapshot::role::{self, RootAdminFacts, INSTALL},
    state::{self, AnchorState, OwnerIndex},
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::{collections::BTreeMap, io};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn need(view: &ReadView<'_>, f: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(f, key)
        .map_err(err)?
        .ok_or_else(|| err("scope recovery selected record missing"))
}
#[derive(Default)]
struct Preimages {
    state: BTreeMap<Vec<u8>, Vec<u8>>,
    aux: BTreeMap<Vec<u8>, Vec<u8>>,
}
impl Preimages {
    fn add(&mut self, f: Family, k: Vec<u8>, v: Vec<u8>) -> io::Result<()> {
        let m = match f {
            Family::State => &mut self.state,
            Family::Auxiliary => &mut self.aux,
            _ => return Err(err("unexpected recovery family")),
        };
        if let Some(old) = m.get(&k) {
            if old != &v {
                return Err(err("same pinned recovery record changed"));
            }
            return Ok(());
        }
        m.insert(k, v);
        Ok(())
    }
}
enum Promotion {
    Role(Vec<u8>, RecoveryRoleSlots),
    Grant(Vec<u8>, RecoveryGrantSlots),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedRecoveryGrant {
    pub route: MetaScopeRoute,
    pub actor: meta_protocol::receipt::archive::transfer::ArchiveActor,
    pub credential: [u8; 32],
    pub target: meta_protocol::state::GroupPlacementIdentity,
    pub revision: u64,
    pub issued: PersistedLogId,
    pub sha256: [u8; 32],
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedRecoveryRoster {
    pub roster: RecoveryRoster,
    pub scopes: Vec<RecoveryScopeFact>,
    pub grants: Vec<SelectedRecoveryGrant>,
    pub required_horizon: InstantValue,
    pub max_archive_protection_millis: u64,
}
pub struct PreparedGroupRecoveryRoster {
    pub roster: RecoveryRoster,
    selected: SelectedRecoveryRoster,
    required: InstantValue,
    commitments: Vec<(u64, u16, [u8; 32])>,
    preimages: Preimages,
    promotions: Vec<Promotion>,
    applied: Option<PersistedLogId>,
}
impl PreparedGroupRecoveryRoster {
    pub fn required_horizon(&self) -> InstantValue {
        self.required
    }
    pub fn max_archive_protection_millis(&self) -> u64 {
        self.selected.max_archive_protection_millis
    }
    pub fn voter_commitments(&self) -> &[(u64, u16, [u8; 32])] {
        &self.commitments
    }
    pub(crate) fn stage_capture(
        self,
        admin: &mut crate::snapshot::admin::AdminPreimages,
        anchor_key: Option<&[u8]>,
        batch: &mut AtomicBatch,
    ) -> io::Result<()> {
        if self.applied.is_none() {
            return Err(err("read-only recovery roster cannot stage"));
        }
        for (k, v) in self.preimages.state {
            if anchor_key != Some(k.as_slice()) {
                admin.add(k, Some(v))?;
            }
        }
        for (k, v) in self.preimages.aux {
            batch
                .compare(Family::Auxiliary, &k, Some(&v))
                .map_err(err)?;
        }
        Ok(())
    }
    pub fn stage(
        self,
        batch: &mut AtomicBatch,
        qualified: &ScopeRecoveryQualified,
    ) -> io::Result<()> {
        if self.applied != Some(qualified.activated)
            || self.roster.purpose.pending_scope_id != qualified.route.scope_id
            || self.roster.purpose.pending_created != qualified.created
            || self.roster.captured != qualified.floor_applied
        {
            return Err(err(
                "scope recovery promotion does not match exact selected proof",
            ));
        }
        // Complete all fallible canonical promotion planning before mutating batch.
        let mut writes = Vec::with_capacity(self.promotions.len());
        for p in self.promotions {
            let (k, v) = match p {
                Promotion::Role(k, r) => (
                    k,
                    r.promote(qualified, qualified.activated)
                        .map_err(err)?
                        .encode()
                        .map_err(err)?,
                ),
                Promotion::Grant(k, r) => (
                    k,
                    r.promote(qualified, qualified.activated)
                        .map_err(err)?
                        .encode()
                        .map_err(err)?,
                ),
            };
            writes.push((k, v));
        }
        for (k, v) in self.preimages.state {
            batch.compare(Family::State, &k, Some(&v)).map_err(err)?
        }
        for (k, v) in self.preimages.aux {
            batch
                .compare(Family::Auxiliary, &k, Some(&v))
                .map_err(err)?
        }
        for (k, v) in writes {
            batch.put(Family::State, &k, &v).map_err(err)?
        }
        Ok(())
    }
}
#[allow(clippy::too_many_arguments)]
pub fn prepare_group_recovery_roster(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    pending: &ScopeRecoveryPending,
    group: &GroupDescriptor,
    root_route: &MetaScopeRoute,
    old_floor: &GroupRecoveryFloor,
    backup: &VerifiedBackupCoverage,
    now: InstantValue,
    root_floor: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<Option<PreparedGroupRecoveryRoster>> {
    let plan = prepare_capture_roster(
        view,
        g,
        previous,
        applied,
        pending,
        group,
        root_route,
        old_floor,
        backup.applied(),
        now,
        root_floor,
        membership_limits,
    )?;
    if plan
        .as_ref()
        .is_some_and(|v| backup.minimum_retained_through() < v.required_horizon())
    {
        return Ok(None);
    }
    Ok(plan)
}
#[allow(clippy::too_many_arguments)]
pub fn prepare_capture_roster(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    pending: &ScopeRecoveryPending,
    group: &GroupDescriptor,
    root_route: &MetaScopeRoute,
    old_floor: &GroupRecoveryFloor,
    captured: PersistedLogId,
    now: InstantValue,
    root_floor: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<Option<PreparedGroupRecoveryRoster>> {
    scan_recovery_roster(
        view,
        g,
        previous,
        Some(applied),
        pending,
        group,
        root_route,
        old_floor,
        captured,
        now,
        root_floor,
        membership_limits,
    )
}
#[allow(clippy::too_many_arguments)]
pub fn read_group_recovery_roster(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    pending: &ScopeRecoveryPending,
    group: &GroupDescriptor,
    root_route: &MetaScopeRoute,
    old_floor: &GroupRecoveryFloor,
    captured: PersistedLogId,
    now: InstantValue,
    root_floor: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<Option<SelectedRecoveryRoster>> {
    Ok(scan_recovery_roster(
        view,
        g,
        previous,
        None,
        pending,
        group,
        root_route,
        old_floor,
        captured,
        now,
        root_floor,
        membership_limits,
    )?
    .map(|p| p.selected))
}
#[allow(clippy::too_many_arguments)]
fn scan_recovery_roster(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    applied: Option<PersistedLogId>,
    pending: &ScopeRecoveryPending,
    group: &GroupDescriptor,
    root_route: &MetaScopeRoute,
    old_floor: &GroupRecoveryFloor,
    captured: PersistedLogId,
    now: InstantValue,
    root_floor: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<Option<PreparedGroupRecoveryRoster>> {
    if !old_floor.floor().at_or_before(captured)
        || old_floor.floor().index >= captured.index
        || !pending.created.at_or_before(captured)
        || pending.created.index >= captured.index
        || !captured.at_or_before(previous)
        || applied.is_some_and(|a| previous.index.checked_add(1) != Some(a.index))
        || now < root_floor
    {
        return Ok(None);
    }
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(err)?;
    if root.binding().map_err(err)? != *root_route
        || !root.permits_ordinary(root_route).map_err(err)?
    {
        return Ok(None);
    }
    let group_key = directory::group_key(g, &group.group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, actual) = GroupDescriptor::decode(&group_raw).map_err(err)?;
    if gr > previous.index || actual != *group {
        return Ok(None);
    }
    let membership_raw = need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?;
    let membership =
        PersistedStoredMembership::decode(&membership_raw, membership_limits).map_err(err)?;
    if group
        .require_current_membership(&membership, previous)
        .is_err()
    {
        return Ok(None);
    }
    let pending_key = scope::scope_recovery_pending_key(g).map_err(err)?;
    let pending_raw = need(view, Family::State, &pending_key)?;
    if meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&pending_raw)
        .map_err(err)?
        != meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(
            pending.clone(),
        )
    {
        return Ok(None);
    }
    let db_raw = need(
        view,
        Family::State,
        &directory::directory_budget_key(g).map_err(err)?,
    )?;
    let (dr, directory) = DirectoryBudget::decode(&db_raw).map_err(err)?;
    if dr > previous.index
        || directory.transfers != 0
        || directory.scopes < 2
        || directory.scopes > MAX_RECOVERY_SCOPES as u64
    {
        return Ok(None);
    }
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&need(
        view,
        Family::HardState,
        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
    )?)
    .map_err(err)?;
    let mut local = match meta_protocol::scope::local::LocalScopeRoster::begin(
        &directory,
        &marker,
        root_route,
        previous,
        Some(pending),
    ) {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let attempt = RecoveryAttemptIdentity {
        pending_scope_id: pending.route.scope_id.clone(),
        created: pending.created,
    };
    let mut preimages = Preimages::default();
    let mut promotions = Vec::new();
    let mut scopes = Vec::new();
    let mut selected_grants = Vec::new();
    let mut required = now;
    let mut max_archive_protection_millis = 0u64;
    let mut found_pending = false;
    let (lo, hi) = directory::scope_range(g).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    loop {
        let page = cursor.next_page(1, 64 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("scope roster scan no progress"));
        }
        for row in page.records {
            if scopes.len() >= MAX_RECOVERY_SCOPES {
                return Ok(None);
            }
            let target = ScopeRoute::decode(&row.value).map_err(err)?;
            let route = target.binding().map_err(err)?;
            let is_root = route.scope_id == ROOT_DIRECTORY_SCOPE;
            let is_pending = route == pending.route;
            if directory::scope_key(g, &route.scope_id).map_err(err)? != row.key
                || target.directory_revision > previous.index
                || route.group_id != root_route.group_id
                || route.cluster_incarnation != root_route.cluster_incarnation
            {
                return Ok(None);
            }
            if is_pending {
                if pending
                    .require_route(&target, group, &group_raw, previous)
                    .is_err()
                {
                    return Ok(None);
                }
                found_pending = true;
            } else if target.state != RouteState::Active || target.transfer_id.is_some() {
                return Ok(None);
            }
            let q = if !is_root && !is_pending {
                let qk = release::scope_recovery_qualified_key(g, &route.scope_id).map_err(err)?;
                let qr = need(view, Family::State, &qk)?;
                let q = ScopeRecoveryQualified::decode(&qr).map_err(err)?;
                if q.require_route(&target, previous).is_err() {
                    return Ok(None);
                }
                preimages.add(Family::State, qk, qr)?;
                preimages.add(Family::State, row.key, row.value.clone())?;
                Some(q)
            } else {
                None
            };
            if local.observe(&target, q.as_ref()).is_err() {
                return Ok(None);
            }
            let rk = state::route_key(g, &route.scope_id).map_err(err)?;
            let rr = need(view, Family::State, &rk)?;
            let (rev, actual, activation) = state::decode_route(&rr).map_err(err)?;
            if rev > previous.index || actual != route || activation != 1 {
                return Ok(None);
            }
            if !is_root && !is_pending {
                preimages.add(Family::State, rk, rr)?;
            }
            let ck = state::clock_key(g, &route.scope_id).map_err(err)?;
            let cr = need(view, Family::State, &ck)?;
            let (rev, floor) = state::decode_clock(&cr).map_err(err)?;
            if rev > previous.index || now < floor {
                return Ok(None);
            }
            if !is_root {
                preimages.add(Family::State, ck, cr)?;
            }
            let pk = state::archive_retention_key(g, &route.scope_id).map_err(err)?;
            let pr = need(view, Family::State, &pk)?;
            let (rev, policy) = ArchiveRetentionPolicy::decode(&pr).map_err(err)?;
            if rev > previous.index || policy.scope_id != route.scope_id {
                return Ok(None);
            }
            required = required.max(policy.required_archive_horizon(now).map_err(err)?);
            max_archive_protection_millis =
                max_archive_protection_millis.max(policy.min_archive_protection_millis);
            if !is_root {
                preimages.add(Family::State, pk, pr)?;
            }
            let role_key = role::role_key(g, &route.scope_id).map_err(err)?;
            let role_raw = need(view, Family::State, &role_key)?;
            let roles = RecoveryRoleSlots::decode(&role_raw).map_err(err)?;
            if !roles.revision.at_or_before(previous) {
                return Ok(None);
            }
            let root_original = is_root
                && roles
                    .current
                    .as_ref()
                    .is_some_and(|v| v.usage == RecoveryVersionUse::Ordinary);
            let role_version = if root_original {
                let Some(v) = roles.current.as_ref() else {
                    return Ok(None);
                };
                if roles.pending.is_some() {
                    return Ok(None);
                }
                v
            } else {
                if is_pending {
                    if roles.current.is_some() {
                        return Ok(None);
                    }
                } else if roles.current_for_floor(old_floor.floor()).is_err() {
                    return Ok(None);
                }
                let Ok(v) = roles.pending_for(&attempt) else {
                    return Ok(None);
                };
                v
            };
            let role = &role_version.record;
            let ak = directory::actor_enrollment_key(g, role.credential_sha256).map_err(err)?;
            let ar = need(view, Family::State, &ak)?;
            let facts =
                RootAdminFacts::from_original(&root_raw, &row.value, &group_raw, &ar, previous)
                    .map_err(err)?;
            let process = RootActorProcess::for_actor(&facts.actor).map_err(err)?;
            let process_key = process.key(g).map_err(err)?;
            let process_raw = need(view, Family::State, &process_key)?;
            let (rev, actual) = RootActorProcess::decode(&process_raw).map_err(err)?;
            if rev > previous.index || actual != process {
                return Ok(None);
            }
            preimages.add(Family::State, ak, ar)?;
            preimages.add(Family::State, process_key, process_raw)?;
            if role.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
                return Ok(None);
            }
            let anchor_key = state::anchor_key(g, ROOT_DIRECTORY_SCOPE, &role.actor.execution_id)
                .map_err(err)?;
            let raw = need(view, Family::State, &anchor_key)?;
            let (rev, anchor) = AnchorState::decode(&raw).map_err(err)?;
            if rev > previous.index {
                return Ok(None);
            }
            let ix = state::owner_index_key(
                g,
                ROOT_DIRECTORY_SCOPE,
                &anchor.anchor.owner_id,
                &anchor.anchor.owner_incarnation,
                &anchor.anchor.execution_id,
            )
            .map_err(err)?;
            let raw_ix = need(view, Family::Auxiliary, &ix)?;
            let (ir, index) = OwnerIndex::decode(&raw_ix).map_err(err)?;
            if ir > previous.index
                || index.token != anchor.anchor.fencing_token
                || index.version != anchor.version
            {
                return Ok(None);
            }
            preimages.add(Family::State, anchor_key, raw)?;
            preimages.add(Family::Auxiliary, ix, raw_ix)?;
            if if root_original {
                role.require_current(
                    &facts,
                    &route,
                    &role.actor,
                    &anchor,
                    role.credential_sha256,
                    INSTALL,
                    previous,
                    floor,
                    now,
                )
                .is_err()
            } else if is_root {
                role.require_floor_maintenance_role(&facts, &anchor, previous, floor, now)
                    .is_err()
            } else {
                role.require_pending_recovery(&facts, &anchor, previous, floor, now)
                    .is_err()
            } {
                return Ok(None);
            }
            let role_sha = role_version.record_sha256().map_err(err)?;
            let mut grants = Vec::new();
            for n in &group.replica_nodes {
                if !n.voter {
                    return Ok(None);
                }
                let key = grant::grant_key(g, &route.scope_id, n.placement.node_id).map_err(err)?;
                let raw = need(view, Family::State, &key)?;
                let cell = RecoveryGrantSlots::decode(&raw).map_err(err)?;
                if !cell.revision.at_or_before(previous) {
                    return Ok(None);
                }
                if is_root {
                    let Some(old) = cell.current.as_ref() else {
                        return Ok(None);
                    };
                    if !old.record.active
                        || match old.usage {
                            RecoveryVersionUse::Ordinary => false,
                            _ => old.usage.exact_recovery_floor() != Some(old_floor.floor()),
                        }
                    {
                        return Ok(None);
                    }
                } else if is_pending {
                    if cell.current.is_some() {
                        return Ok(None);
                    }
                } else if cell.current_for_floor(old_floor.floor()).is_err() {
                    return Ok(None);
                }
                let (grant, promote) = if let Ok(v) = cell.pending_for(&attempt) {
                    (v, true)
                } else if root_original {
                    let Some(v) = cell.current.as_ref() else {
                        return Ok(None);
                    };
                    if v.usage != RecoveryVersionUse::Ordinary {
                        return Ok(None);
                    }
                    (v, false)
                } else {
                    return Ok(None);
                };
                let value = &grant.record;
                if value.original_authority_sha256 != role_sha
                    || value
                        .require_current(
                            &route,
                            &n.placement,
                            &role.actor,
                            role.credential_sha256,
                            &anchor,
                            previous,
                            captured,
                            floor,
                            now,
                        )
                        .is_err()
                {
                    return Ok(None);
                }
                let digest = grant.record_sha256().map_err(err)?;
                grants.push(RecoveryGrantFact {
                    target: n.placement.clone(),
                    issued: value.issued_log,
                    grant_sha256: digest,
                    expires: value.expires_at,
                });
                selected_grants.push(SelectedRecoveryGrant {
                    route: route.clone(),
                    actor: role.actor.clone(),
                    credential: role.credential_sha256,
                    target: n.placement.clone(),
                    revision: value.last_change_log.index,
                    issued: value.issued_log,
                    sha256: digest,
                });
                preimages.add(Family::State, key.clone(), raw)?;
                if promote {
                    promotions.push(Promotion::Grant(key, cell));
                }
            }
            scopes.push(RecoveryScopeFact {
                route,
                route_identity_sha256: if is_root {
                    facts.target_sha
                } else {
                    roster::recovery_route_identity(&target).map_err(err)?
                },
                role_sha256: role_sha,
                role_issued: role.issued_at,
                role_expires: role.expires_at,
                grants,
            });
            preimages.add(Family::State, role_key.clone(), role_raw)?;
            if !root_original {
                promotions.push(Promotion::Role(role_key, roles));
            }
        }
        if !page.has_more {
            break;
        }
    }
    if local.finish().is_err() || !found_pending || scopes.len() as u64 != directory.scopes {
        return Ok(None);
    }
    scopes.sort_by(|a, b| a.route.scope_id.cmp(&b.route.scope_id));
    let roster =
        RecoveryRoster::from_selected(pending, &pending_raw, group, &group_raw, captured, &scopes)
            .map_err(err)?;
    if roster.minimum_expiry <= now {
        return Ok(None);
    }
    let count = u16::try_from(scopes.len()).map_err(err)?;
    let commitments = roster
        .voters
        .iter()
        .map(|v| (v.target.node_id, count, v.grant_roster_sha256))
        .collect();
    selected_grants.sort_by(|a, b| {
        a.route
            .scope_id
            .cmp(&b.route.scope_id)
            .then(a.target.node_id.cmp(&b.target.node_id))
    });
    let selected = SelectedRecoveryRoster {
        roster: roster.clone(),
        scopes,
        grants: selected_grants,
        required_horizon: required,
        max_archive_protection_millis,
    };
    Ok(Some(PreparedGroupRecoveryRoster {
        roster,
        selected,
        required,
        commitments,
        preimages,
        promotions,
        applied,
    }))
}
/// Exact read-only current proven floor roster, including prior active scopes
/// while a newer scope is Provisioning. A staged pending grant never grants
/// hydration access to an unqualified new floor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedFloorRoster {
    pub routes: Vec<MetaScopeRoute>,
    pub grants: Vec<SelectedRecoveryGrant>,
    pub minimum_expiry: InstantValue,
    pub required_horizon: InstantValue,
}
#[allow(clippy::too_many_arguments)]
pub fn read_current_floor_roster(
    view: &ReadView<'_>,
    g: u64,
    prior: PersistedLogId,
    group: &GroupDescriptor,
    root_route: &MetaScopeRoute,
    floor: &GroupRecoveryFloor,
    now: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<Option<SelectedFloorRoster>> {
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let group_raw = need(
        view,
        Family::State,
        &directory::group_key(g, &group.group_id).map_err(err)?,
    )?;
    let (gi, actual) = GroupDescriptor::decode(&group_raw).map_err(err)?;
    if gi > prior.index
        || actual != *group
        || floor.membership != group.membership_log_id
        || floor.require_applied(prior).is_err()
        || floor.group_id != root_route.group_id
        || floor.cluster_incarnation != root_route.cluster_incarnation
        || now >= floor.effective_deadline()
        || floor.invalidated_at.is_some()
    {
        return Ok(None);
    }
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        membership_limits,
    )
    .map_err(err)?;
    if group
        .require_current_membership(&membership, prior)
        .is_err()
    {
        return Ok(None);
    }
    let (_, directory) = DirectoryBudget::decode(&need(
        view,
        Family::State,
        &directory::directory_budget_key(g).map_err(err)?,
    )?)
    .map_err(err)?;
    if directory.groups == 0
        || directory.scopes == 0
        || directory.scopes > MAX_RECOVERY_SCOPES as u64
        || directory.transfers != 0
    {
        return Ok(None);
    }
    let pending = match view
        .read(
            Family::State,
            &scope::scope_recovery_pending_key(g).map_err(err)?,
        )
        .map_err(err)?
        .map(|r| meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&r))
        .transpose()
        .map_err(err)?
    {
        None => None,
        Some(meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(p)) => {
            Some(p)
        }
        Some(meta_protocol::group::floor::advance::GroupRecoveryPending::FloorAdvance(p)) => {
            if p.prior
                .require_selected(floor, &floor.encode().map_err(err)?)
                .is_err()
            {
                return Ok(None);
            }
            None
        }
    };
    let mut skipped = false;
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&need(
        view,
        Family::HardState,
        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
    )?)
    .map_err(err)?;
    let mut local = match meta_protocol::scope::local::LocalScopeRoster::begin(
        &directory,
        &marker,
        root_route,
        prior,
        pending.as_ref(),
    ) {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let required = floor.minimum_retained_through();
    let mut minimum = None;
    let mut routes = Vec::new();
    let mut grants = Vec::new();
    let (lo, hi) = directory::scope_range(g).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    loop {
        let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("floor scope scan no progress"));
        }
        for row in page.records {
            let target = ScopeRoute::decode(&row.value).map_err(err)?;
            let route = target.binding().map_err(err)?;
            let root = route.scope_id == ROOT_DIRECTORY_SCOPE;
            if directory::scope_key(g, &route.scope_id).map_err(err)? != row.key
                || target.directory_revision > prior.index
                || route.group_id != root_route.group_id
                || route.cluster_incarnation != root_route.cluster_incarnation
            {
                return Ok(None);
            }
            if target.state == RouteState::Provisioning {
                if local.observe(&target, None).is_err() {
                    return Ok(None);
                }
                let Some(p) = &pending else { return Ok(None) };
                if skipped
                    || p.require_route(&target, group, &group_raw, prior).is_err()
                    || !floor.floor().at_or_before(p.created)
                    || floor.floor().index >= p.created.index
                {
                    return Ok(None);
                }
                skipped = true;
                continue;
            }
            if !target.permits_ordinary(&route).map_err(err)?
                || target.directory_revision > floor.floor().index
                || routes.len() >= MAX_RECOVERY_SCOPES
            {
                return Ok(None);
            }
            let q = if root {
                None
            } else {
                Some(
                    ScopeRecoveryQualified::decode(&need(
                        view,
                        Family::State,
                        &release::scope_recovery_qualified_key(g, &route.scope_id).map_err(err)?,
                    )?)
                    .map_err(err)?,
                )
            };
            if local.observe(&target, q.as_ref()).is_err() {
                return Ok(None);
            }
            let role_key = role::role_key(g, &route.scope_id).map_err(err)?;
            let raw = need(view, Family::State, &role_key)?;
            let cell = RecoveryRoleSlots::decode(&raw).map_err(err)?;
            if !cell.revision.at_or_before(prior) {
                return Ok(None);
            }
            let v = if root
                && cell
                    .current
                    .as_ref()
                    .is_some_and(|v| v.usage == RecoveryVersionUse::Ordinary)
            {
                cell.current
                    .as_ref()
                    .ok_or_else(|| err("root recovery role missing"))?
            } else {
                let Ok(v) = cell.current_for_floor(floor.floor()) else {
                    return Ok(None);
                };
                v
            };
            let role = &v.record;
            let ak = directory::actor_enrollment_key(g, role.credential_sha256).map_err(err)?;
            let ar = need(view, Family::State, &ak)?;
            let facts =
                RootAdminFacts::from_original(&root_raw, &row.value, &group_raw, &ar, prior)
                    .map_err(err)?;
            let process = RootActorProcess::for_actor(&facts.actor).map_err(err)?;
            let (ir, actual) = RootActorProcess::decode(&need(
                view,
                Family::State,
                &process.key(g).map_err(err)?,
            )?)
            .map_err(err)?;
            if ir > prior.index
                || actual != process
                || role.actor.execution_id
                    != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
            {
                return Ok(None);
            }
            let (br, binding, activation) = state::decode_route(&need(
                view,
                Family::State,
                &state::route_key(g, &route.scope_id).map_err(err)?,
            )?)
            .map_err(err)?;
            let (cr, clock) = state::decode_clock(&need(
                view,
                Family::State,
                &state::clock_key(g, &route.scope_id).map_err(err)?,
            )?)
            .map_err(err)?;
            if br > prior.index
                || cr > prior.index
                || binding != route
                || activation != 1
                || now < clock
            {
                return Ok(None);
            }
            let (ar, anchor) = AnchorState::decode(&need(
                view,
                Family::State,
                &state::anchor_key(g, ROOT_DIRECTORY_SCOPE, &role.actor.execution_id)
                    .map_err(err)?,
            )?)
            .map_err(err)?;
            let (ir, index) = OwnerIndex::decode(&need(
                view,
                Family::Auxiliary,
                &state::owner_index_key(
                    g,
                    ROOT_DIRECTORY_SCOPE,
                    &anchor.anchor.owner_id,
                    &anchor.anchor.owner_incarnation,
                    &anchor.anchor.execution_id,
                )
                .map_err(err)?,
            )?)
            .map_err(err)?;
            if ar > prior.index
                || ir > prior.index
                || index.token != anchor.anchor.fencing_token
                || index.version != anchor.version
            {
                return Ok(None);
            }
            let mut checks = crate::snapshot::admin::AdminPreimages::default();
            let role_sha = v.record_sha256().map_err(err)?;
            if if root && v.usage == RecoveryVersionUse::Ordinary {
                role.require_current(
                    &facts,
                    &route,
                    &role.actor,
                    &anchor,
                    role.credential_sha256,
                    INSTALL,
                    prior,
                    clock,
                    now,
                )
                .is_err()
            } else {
                crate::snapshot::admin::require_qualified_recovery_admin(
                    view,
                    g,
                    &route,
                    &role.actor,
                    &anchor,
                    role.credential_sha256,
                    prior,
                    floor.floor(),
                    membership_limits,
                    clock,
                    now,
                    &mut checks,
                )?
                .is_none()
            } {
                return Ok(None);
            }
            let (pr, policy) = ArchiveRetentionPolicy::decode(&need(
                view,
                Family::State,
                &state::archive_retention_key(g, &route.scope_id).map_err(err)?,
            )?)
            .map_err(err)?;
            if pr > prior.index || policy.scope_id != route.scope_id {
                return Ok(None);
            } // Read-only existing exact committed floor: preserve its original proven horizon. New issuance uses the separate current policy roster.
            for node in &group.replica_nodes {
                if !node.voter {
                    continue;
                }
                let key =
                    grant::grant_key(g, &route.scope_id, node.placement.node_id).map_err(err)?;
                let cell =
                    RecoveryGrantSlots::decode(&need(view, Family::State, &key)?).map_err(err)?;
                if !cell.revision.at_or_before(prior) {
                    return Ok(None);
                }
                let Some(v) = cell.current.as_ref() else {
                    return Ok(None);
                };
                let target_log = match (&v.usage, root) {
                    (RecoveryVersionUse::Ordinary, true)
                        if v.record.issued_log.at_or_before(floor.floor())
                            && floor.floor().at_or_before(v.record.maximum_target_log) =>
                    {
                        floor.floor()
                    }
                    (
                        RecoveryVersionUse::Qualified {
                            floor: bound,
                            activation,
                            proof_sha256,
                            ..
                        },
                        _,
                    ) if *bound == floor.floor()
                        && *activation == floor.recorded_at
                        && *proof_sha256 == floor.proof_sha256 =>
                    {
                        floor.floor()
                    }
                    (
                        RecoveryVersionUse::QualifiedAdvance {
                            attempt,
                            floor: bound,
                            activation,
                            proof_sha256,
                        },
                        _,
                    ) if *bound == floor.floor()
                        && *activation == floor.recorded_at
                        && *proof_sha256 == floor.proof_sha256
                        && floor
                            .advanced_from
                            .as_ref()
                            .is_some_and(|v| v.attempt == *attempt) =>
                    {
                        floor.floor()
                    }
                    _ => return Ok(None),
                };
                let grant = &v.record;
                if grant.original_authority_sha256 != role_sha
                    || grant
                        .require_current(
                            &route,
                            &node.placement,
                            &role.actor,
                            role.credential_sha256,
                            &anchor,
                            prior,
                            target_log,
                            clock,
                            now,
                        )
                        .is_err()
                {
                    return Ok(None);
                }
                let expiry = grant
                    .expires_at
                    .min(role.expires_at)
                    .min(anchor.anchor.expires_at);
                minimum = Some(minimum.map_or(expiry, |t: InstantValue| t.min(expiry)));
                grants.push(SelectedRecoveryGrant {
                    route: route.clone(),
                    actor: role.actor.clone(),
                    credential: role.credential_sha256,
                    target: node.placement.clone(),
                    revision: grant.last_change_log.index,
                    issued: grant.issued_log,
                    sha256: v.record_sha256().map_err(err)?,
                });
            }
            routes.push(route);
        }
        if !page.has_more {
            break;
        }
    }
    if local.finish().is_err()
        || routes.len() as u64 + u64::from(skipped) != directory.scopes
        || pending.is_some() != skipped
        || routes.iter().all(|r| r.scope_id != ROOT_DIRECTORY_SCOPE)
    {
        return Ok(None);
    }
    routes.sort_by(|a, b| a.scope_id.cmp(&b.scope_id));
    grants.sort_by(|a, b| {
        a.route
            .scope_id
            .cmp(&b.route.scope_id)
            .then(a.target.node_id.cmp(&b.target.node_id))
    });
    Ok(Some(SelectedFloorRoster {
        routes,
        grants,
        minimum_expiry: minimum.ok_or_else(|| err("current floor grant roster empty"))?,
        required_horizon: required,
    }))
}
