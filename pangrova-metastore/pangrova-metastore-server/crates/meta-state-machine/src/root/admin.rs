//! Sole same-root administrator current authority gate for typed root operations.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::actor::RootActorRejection,
    root::directory::{
        self, GroupDescriptor, RootActorEnrollment, RootActorProcess, RootActorRole, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    state,
    storage::{MembershipLimits, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
pub(crate) struct CurrentRootAdmin {
    pub(crate) previous: u64,
    pub(crate) route: MetaScopeRoute,
    pub(crate) clock_key: Vec<u8>,
    pub(crate) clock_raw: Vec<u8>,
    pub(crate) administrator: RootActorEnrollment,
    pub(crate) group: GroupDescriptor,
    pub(crate) group_raw: Vec<u8>,
}
pub(crate) fn authorize(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<meta_protocol::storage::PersistedLogId>,
    requested: &MetaScopeRoute,
    activation_version: u64,
    certificate: [u8; 32],
    admin_revision: u64,
    observed: InstantValue,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
) -> io::Result<Result<CurrentRootAdmin, RootActorRejection>> {
    let route_key = state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let route_raw = view.read(Family::State, &route_key).map_err(err)?;
    batch
        .compare(Family::State, &route_key, route_raw.as_deref())
        .map_err(err)?;
    let Some(route_raw) = route_raw else {
        return Ok(Err(RootActorRejection::StaleRoute));
    };
    let before = previous.ok_or_else(|| err("root route before explicit applied baseline"))?;
    let prev = before.index;
    let genesis_key = meta_protocol::root::genesis::ROOT_GENESIS_KEY;
    let raw = need(view, Family::HardState, genesis_key)?;
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
    if marker
        .committed_at
        .is_none_or(|id| !id.at_or_before(before))
        || marker
            .ready
            .as_ref()
            .is_none_or(|r| !r.ready_at.at_or_before(before))
    {
        return Err(err(
            "root actor command before exact committed signed genesis",
        ));
    }
    batch
        .compare(Family::HardState, genesis_key, Some(&raw))
        .map_err(err)?;

    let (rr, route, activation) = state::decode_route(&route_raw).map_err(err)?;
    prior(rr, prev)?;
    if route != *requested || activation != activation_version {
        return Ok(Err(RootActorRejection::StaleRoute));
    }
    let directory_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let directory_raw = need(view, Family::State, &directory_key)?;
    let directory = ScopeRoute::decode(&directory_raw).map_err(err)?;
    prior(directory.directory_revision, prev)?;
    if directory.binding().map_err(err)? != route
        || directory.state != directory::RouteState::Active
        || directory.transfer_id.is_some()
    {
        return Ok(Err(RootActorRejection::StaleRoute));
    }
    batch
        .compare(Family::State, &directory_key, Some(&directory_raw))
        .map_err(err)?;
    // One actual original current root descriptor and full selected membership
    // gate precedes every authorized replay/new effect. ApplyCore compares the
    // same APPLIED_MEMBERSHIP_KEY raw preimage exactly once.
    let group_key = directory::group_key(g, &route.group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, group) = GroupDescriptor::decode(&group_raw).map_err(err)?;
    prior(gr, prev)?;
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        membership_limits,
    )
    .map_err(err)?;
    if group.group_id != route.group_id
        || group.cluster_incarnation != route.cluster_incarnation
        || group
            .require_current_membership(&membership, before)
            .is_err()
    {
        return Ok(Err(RootActorRejection::StaleRoute));
    }
    batch
        .compare(Family::State, &group_key, Some(&group_raw))
        .map_err(err)?;

    // Actual current administrator on this same root scope, not an external
    // role bool or caller-authorized revision. Ingress binds cert to mTLS.
    let administrator_key = directory::actor_enrollment_key(g, certificate).map_err(err)?;
    let administrator_raw = view.read(Family::State, &administrator_key).map_err(err)?;
    batch
        .compare(
            Family::State,
            &administrator_key,
            administrator_raw.as_deref(),
        )
        .map_err(err)?;
    let Some(administrator_raw) = administrator_raw else {
        return Ok(Err(RootActorRejection::PermissionDenied));
    };
    let (ar, admin) = RootActorEnrollment::decode(&administrator_raw).map_err(err)?;
    prior(ar, prev)?;
    if admin.certificate_sha256 != certificate {
        return Err(err("root actor credential key mismatch"));
    }
    if ar != admin_revision
        || !admin.active
        || admin.role != RootActorRole::Administrator
        || admin.cluster_incarnation != route.cluster_incarnation
        || admin.root_authority_epoch != route.authority_epoch
        || admin.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
        || admin.registry_authority_epoch != route.authority_epoch
    {
        return Ok(Err(RootActorRejection::PermissionDenied));
    }
    let admin_process = RootActorProcess::for_actor(&admin).map_err(err)?;
    let admin_process_key = admin_process.key(g).map_err(err)?;
    let admin_process_raw = need(view, Family::State, &admin_process_key)?;
    let (pr, process) = RootActorProcess::decode(&admin_process_raw).map_err(err)?;
    prior(pr, prev)?;
    if process != admin_process {
        return Err(err("root admin process index mismatch"));
    }
    batch
        .compare(Family::State, &admin_process_key, Some(&admin_process_raw))
        .map_err(err)?;
    let clock_key = state::clock_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (cr, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(cr, prev)?;
    if observed < floor {
        return Ok(Err(RootActorRejection::ClockRegression));
    }
    Ok(Ok(CurrentRootAdmin {
        previous: prev,
        route,
        clock_key,
        clock_raw,
        administrator: admin,
        group,
        group_raw,
    }))
}

/// Exact current non-root route qualification; never infer activation from a
/// directory Active bit. Compare the selected immutable qualification in the
/// caller's single mutation batch.
pub(crate) fn scope_qualified(
    view: &ReadView<'_>,
    g: u64,
    route: &ScopeRoute,
    before: meta_protocol::storage::PersistedLogId,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    if route.stable_scope_id == ROOT_DIRECTORY_SCOPE {
        return Ok(true);
    }
    let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
        g,
        &route.stable_scope_id,
    )
    .map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(false);
    };
    let q = meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&raw)
        .map_err(err)?;
    if q.require_route(route, before).is_err() {
        return Ok(false);
    }
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    Ok(true)
}
