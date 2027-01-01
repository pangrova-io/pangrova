//! Planner-owned source reservation decisions.
//! Source bootstrap admission only. Derive every reservation from the same
//! actual selected RocksDB cut used for the retained log count/bytes. No
//! independent durable counter or locally originated source authorization.
use super::ReservationCut;
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand},
    group::floor::advance::{FloorAdvanceAction, FloorAdvanceAttempt, GroupRecoveryPending},
    root::directory::{self, DirectoryBudget, SECURITY_SOURCE_PUBLICATION_SCOPE},
    root::scope::{self, RegistryProvisionPolicy, ScopeRecoveryPending},
    source::bootstrap::import::{self, SourceBootstrapAction, SourceBootstrapImportProgress},
    source::bootstrap::receipt::{self, SourceBootstrapReceipt},
    source::policy::{self, SourceScopePolicy},
    state,
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("exact source log reservation state absent"))
}
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "exact original source bootstrap phase or current scope differs",
    )
}
#[derive(Clone, Copy, Debug)]
pub struct RepairRoster {
    pub scopes: u64,
    pub voters: u64,
    pub pending_targets: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceRepairKind {
    Renew,
    Emergency,
}
#[derive(Debug)]
pub struct SourceImportReserve {
    pub created: PersistedLogId,
    pub route: MetaScopeRoute,
    pub remaining: u64,
    pub consumes_next: bool,
    pub special: Option<SourceRepairKind>,
}
#[derive(Debug)]
pub enum SourceReservation {
    None,
    Control,
    Provision {
        pages: u32,
        roster: RepairRoster,
    },
    ScopeProvision {
        roster: RepairRoster,
    },
    TargetProvision {
        roster: RepairRoster,
    },
    FloorBegin {
        roster: RepairRoster,
    },
    SourceImport(SourceImportReserve),
    Pending {
        remaining: u64,
        consumes_next: bool,
        reserved_recovery: bool,
        root_recovery_control: bool,
    },
}
/// Actual original selected root directory roster only. A signed pending
/// group is counted until its exact active witness atomically replaces it.
pub(super) fn repair_roster(
    view: &ReadView<'_>,
    cut: &ReservationCut,
    marker: Option<&meta_protocol::root::genesis::RootGenesisCommitment>,
) -> io::Result<Option<RepairRoster>> {
    use meta_protocol::group::provision::{
        group_provision_key, group_provision_range, GroupProvisionWitness,
    };
    if marker.is_none_or(|m| m.retention_released.is_none()) {
        return Ok(None);
    }
    let generation = cut.state.generation;
    let applied = cut.applied()?;
    let (revision, budget) = DirectoryBudget::decode(&need(
        view,
        Family::State,
        &directory::directory_budget_key(generation).map_err(err)?,
    )?)
    .map_err(err)?;
    if revision > applied.index || budget.groups == 0 || budget.scopes == 0 {
        return Err(err("actual repair roster budget provenance"));
    }
    let membership = &cut.state.membership;
    if membership.log_id.is_none() || membership.membership.configs.len() != 1 {
        return Err(denied());
    }
    let voters = u64::try_from(membership.membership.configs[0].len()).map_err(err)?;
    let (lo, hi) = group_provision_range(generation).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut seen = 1u64;
    let mut pending_targets = 0u64;
    let max = GroupProvisionWitness::max_encoded_bytes()
        .map_err(err)?
        .checked_add(state::max_state_key_bytes())
        .ok_or_else(|| err("group witness scan bound overflow"))?;
    loop {
        let page = cursor.next_page(1, max).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("group witness scan made no progress"));
        }
        for row in page.records {
            let witness = GroupProvisionWitness::decode(&row.value).map_err(err)?;
            if group_provision_key(generation, witness.group_id()).map_err(err)? != row.key
                || !witness.revision().at_or_before(applied)
            {
                return Err(err("group witness repair roster provenance differs"));
            }
            seen = seen
                .checked_add(1)
                .ok_or_else(|| err("group witness count overflow"))?;
            if seen > budget.groups {
                return Err(err(
                    "group witness roster exceeds selected directory budget",
                ));
            }
            if matches!(witness, GroupProvisionWitness::Pending(_)) {
                pending_targets = pending_targets
                    .checked_add(1)
                    .ok_or_else(|| err("pending target count overflow"))?;
            }
        }
        if !page.has_more {
            break;
        }
    }
    if seen != budget.groups {
        return Err(err("group witness roster incomplete"));
    }
    Ok(Some(RepairRoster {
        scopes: budget.scopes,
        voters,
        pending_targets,
    }))
}
pub(super) fn plan(
    view: &ReadView<'_>,
    command: &TypedCommand,
    cut: &ReservationCut,
    repair: Option<RepairRoster>,
    crypto: Option<&rustls::crypto::CryptoProvider>,
) -> io::Result<SourceReservation> {
    use meta_protocol::group::provision::{
        group_provision_key, GroupProvisionWitness, RootGroupAction, RootGroupCommand,
    };
    let generation = cut.state.generation;
    let pending = view
        .read(
            Family::State,
            &scope::scope_recovery_pending_key(generation).map_err(err)?,
        )
        .map_err(err)?
        .map(|raw| GroupRecoveryPending::decode(&raw).map_err(err))
        .transpose()?;
    if let TypedCommand::RootScope(command) = command {
        let intent = command.intent().map_err(err)?;
        if pending.is_some() {
            return Err(denied());
        }
        let mut roster = repair.ok_or_else(denied)?;
        roster.scopes = roster
            .scopes
            .checked_add(1)
            .ok_or_else(|| err("scope roster overflow"))?;
        return Ok(
            if let RegistryProvisionPolicy::SecuritySourcePublication(policy) = intent.spec.policy {
                SourceReservation::Provision {
                    pages: policy.initial_authority.pages,
                    roster,
                }
            } else {
                SourceReservation::ScopeProvision { roster }
            },
        );
    }
    if let TypedCommand::RootGroup(RootGroupCommand::Root(c)) = command {
        let intent = c.intent().map_err(err)?;
        match intent.action {
            RootGroupAction::Provision(_) => {
                if pending.is_some() {
                    return Err(denied());
                }
                let mut roster = repair.ok_or_else(denied)?;
                roster.pending_targets = roster
                    .pending_targets
                    .checked_add(1)
                    .ok_or_else(|| err("target reserve overflow"))?;
                return Ok(SourceReservation::TargetProvision { roster });
            }
            RootGroupAction::Activate {
                ref group_id,
                ref proof,
            } => {
                let raw = need(
                    view,
                    Family::State,
                    &group_provision_key(generation, group_id).map_err(err)?,
                )?;
                let GroupProvisionWitness::Pending(selected) =
                    GroupProvisionWitness::decode(&raw).map_err(err)?
                else {
                    return Err(denied());
                };
                proof.require(&selected).map_err(err)?;
                if pending.is_none() {
                    return Ok(SourceReservation::Control);
                }
            }
            RootGroupAction::Refresh {
                ref group_id,
                ref authorization,
            } => {
                let raw = need(
                    view,
                    Family::State,
                    &group_provision_key(generation, group_id).map_err(err)?,
                )?;
                let GroupProvisionWitness::Pending(selected) =
                    GroupProvisionWitness::decode(&raw).map_err(err)?
                else {
                    return Err(denied());
                };
                if authorization.created != selected.created
                    || authorization.previous_authorization_sha256
                        != selected.authorization_sha256().map_err(err)?
                {
                    return Err(denied());
                }
                if pending.is_none() {
                    return Ok(SourceReservation::Control);
                }
            }
        }
    }
    if let TypedCommand::FloorAdvance(c) = command {
        let (_, action) = c.details().map_err(err)?;
        if let FloorAdvanceAction::Begin { expected_prior } = action {
            if pending.is_some() {
                return Err(denied());
            }
            let (floor, raw) = cut.require_floor()?;
            expected_prior.require_selected(floor, raw).map_err(err)?;
            return Ok(SourceReservation::FloorBegin {
                roster: repair.ok_or_else(denied)?,
            });
        }
    }
    let qualifier = matches!(command,TypedCommand::SourceAuthority(c) if matches!(&c.intent,meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(_)));
    let Some(pending) = pending else {
        if qualifier
            || matches!(
                command,
                TypedCommand::SourceBootstrap(_) | TypedCommand::FloorAdvance(_)
            )
        {
            return Err(denied());
        }
        return Ok(SourceReservation::None);
    };
    let pending = match pending {
        GroupRecoveryPending::ScopeProvision(p) => p,
        GroupRecoveryPending::FloorAdvance(p) => {
            if qualifier || matches!(command, TypedCommand::SourceBootstrap(_)) {
                return Err(denied());
            }
            let reserved_recovery = exact_floor_recovery(view, cut, &p, command)?;
            let root_recovery_control = matches!(
                command,
                TypedCommand::RootRecoveryAnchor(_)
                    | TypedCommand::RootEmergency(_)
                    | TypedCommand::ArchiveControl(_)
            );
            return Ok(SourceReservation::Pending {
                remaining: 0,
                consumes_next: false,
                reserved_recovery,
                root_recovery_control,
            });
        }
    };
    // Only the exact current pending recovery roster or existing root
    // recovery anchor/original backup control may use reserved recovery capacity.
    // Root roles, enrollments and ordinary grants cannot inherit privilege.
    let root_recovery_control = matches!(
        command,
        TypedCommand::RootRecoveryAnchor(_)
            | TypedCommand::RootEmergency(_)
            | TypedCommand::ArchiveControl(_)
    );
    let reserved_recovery = exact_pending_recovery(view, cut, &pending, command)?;
    if pending.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
        if qualifier || matches!(command, TypedCommand::SourceBootstrap(_)) {
            return Err(denied());
        }
        return Ok(SourceReservation::Pending {
            remaining: 0,
            consumes_next: false,
            reserved_recovery,
            root_recovery_control,
        });
    }
    let applied = cut.applied()?;
    if !pending.created.at_or_before(applied) {
        return Err(err("source pending marker beyond actual applied state"));
    }
    let (policy_revision, policy) = SourceScopePolicy::decode(&need(
        view,
        Family::State,
        &policy::source_scope_policy_key(generation).map_err(err)?,
    )?)
    .map_err(err)?;
    if policy_revision > applied.index {
        return Err(err("source policy beyond applied state"));
    }
    use meta_protocol::source::qualification::{
        catalog_config_qualification_key, InstallCatalogConfigQualification,
    };
    let config = view
        .read(
            Family::State,
            &catalog_config_qualification_key(generation).map_err(err)?,
        )
        .map_err(err)?
        .map(|raw| InstallCatalogConfigQualification::decode(&raw).map_err(err))
        .transpose()?;
    if let Some((revision, qualified)) = &config {
        if *revision > applied.index {
            return Err(err("source config qualification beyond applied state"));
        }
        qualified.require_policy(&policy).map_err(err)?;
    }
    let progress = view
        .read(
            Family::State,
            &import::source_bootstrap_import_progress_key(generation).map_err(err)?,
        )
        .map_err(err)?
        .map(|raw| SourceBootstrapImportProgress::decode(&raw).map_err(err))
        .transpose()?;
    if config.is_none() && progress.is_some() {
        return Err(err(
            "source progress without original catalog config qualification",
        ));
    }
    let ordinal = if let Some((revision, progress)) = &progress {
        if *revision > applied.index {
            return Err(err("source import progress beyond applied state"));
        }
        progress.require_current(&pending, &policy).map_err(err)?;
        progress.next_ordinal
    } else {
        0
    };
    let remaining_pages = policy
        .initial_authority
        .pages
        .checked_sub(ordinal)
        .ok_or_else(|| err("signed source page count exceeded"))?;
    let receipt = view
        .read(
            Family::State,
            &receipt::source_bootstrap_receipt_key(generation).map_err(err)?,
        )
        .map_err(err)?
        .map(|raw| SourceBootstrapReceipt::decode(&raw).map_err(err))
        .transpose()?;
    if let Some(receipt) = receipt {
        receipt
            .evidence
            .require_current(&pending, &policy, applied)
            .map_err(err)?;
        if !receipt.admitted.at_or_before(applied)
            || remaining_pages != 0
            || !progress
                .as_ref()
                .ok_or_else(|| err("source qualification lacks complete import"))?
                .1
                .complete(&pending, &policy)
                .map_err(err)?
        {
            return Err(err("source qualification exceeds exact validated progress"));
        }
        if qualifier || matches!(command, TypedCommand::SourceBootstrap(_)) {
            return Err(denied());
        }
        return Ok(SourceReservation::Pending {
            remaining: 0,
            consumes_next: false,
            reserved_recovery,
            root_recovery_control,
        });
    }
    let remaining = u64::from(remaining_pages)
        .checked_add(1 + u64::from(config.is_none()))
        .ok_or_else(|| err("source remaining phase count overflow"))?;
    let consumes_next = match command {
        TypedCommand::SourceBootstrap(c) => {
            if config.is_none() {
                return Err(denied());
            }
            let intent = c.intent().map_err(err)?;
            if intent.target_route != pending.route {
                return Err(denied());
            }
            match intent.action {
                SourceBootstrapAction::ImportPage(page) => {
                    crate::source::SourceImportView {
                        view,
                        generation,
                        previous: applied,
                        clock: c.observed_at,
                        policy: &policy,
                        pending: &pending,
                        provider: crypto.ok_or_else(denied)?,
                    }
                    .check_page(&page)?
                    .map_err(|_| denied())?;
                }
                SourceBootstrapAction::VerifyComplete(evidence) => {
                    if remaining_pages != 0
                        || !progress
                            .as_ref()
                            .ok_or_else(denied)?
                            .1
                            .complete(&pending, &policy)
                            .map_err(err)?
                    {
                        return Err(denied());
                    }
                    evidence
                        .require_current(&pending, &policy, applied)
                        .map_err(err)?;
                }
            }
            true
        }
        TypedCommand::SourceAuthority(c) if qualifier => {
            let meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(intent) =
                &c.intent
            else {
                return Err(denied());
            };
            if config.is_some() || c.route != pending.route {
                return Err(denied());
            }
            intent.require_policy(&policy).map_err(err)?;
            true
        }
        _ => false,
    };
    let root = meta_protocol::root::directory::ScopeRoute::decode(&need(
        view,
        Family::State,
        &directory::scope_key(
            generation,
            meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE,
        )
        .map_err(err)?,
    )?)
    .map_err(err)?;
    if root.state != meta_protocol::root::directory::RouteState::Active
        || root.transfer_id.is_some()
    {
        return Err(denied());
    }
    let root_route = root.binding().map_err(err)?;
    let special = source_repair(view, cut, &pending, &root_route, command, crypto)?;
    Ok(SourceReservation::SourceImport(SourceImportReserve {
        created: pending.created,
        route: root_route,
        remaining,
        consumes_next,
        special,
    }))
}

/// One original selected repair command, never generic maintenance traffic.
/// Deterministic Apply repeats the full original authorization.
fn source_repair(
    view: &ReadView<'_>,
    cut: &ReservationCut,
    pending: &ScopeRecoveryPending,
    root: &MetaScopeRoute,
    command: &TypedCommand,
    crypto: Option<&rustls::crypto::CryptoProvider>,
) -> io::Result<Option<SourceRepairKind>> {
    use meta_protocol::{
        root::anchor::{RootRecoveryAnchorAction, ROOT_RECOVERY_EXECUTION_ID},
        root::directory::{
            RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
        },
        state::{AnchorState, OwnerIndex},
    };
    let g = cut.state.generation;
    let applied = cut.applied()?;
    if !matches!(
        command,
        TypedCommand::RootRecoveryAnchor(_) | TypedCommand::RootEmergency(_)
    ) {
        return Ok(None);
    }
    let raw = need(
        view,
        Family::State,
        &directory::group_key(g, &pending.route.group_id).map_err(err)?,
    )?;
    let (_, group) = directory::GroupDescriptor::decode(&raw).map_err(err)?;
    let membership = &cut.state.membership;
    group
        .require_current_membership(membership, applied)
        .map_err(err)?;
    let selected = directory::ScopeRoute::decode(&need(
        view,
        Family::State,
        &directory::scope_key(g, &pending.route.scope_id).map_err(err)?,
    )?)
    .map_err(err)?;
    pending
        .require_route(&selected, &group, &raw, applied)
        .map_err(err)?;
    let (_, clock) = state::decode_clock(&need(
        view,
        Family::State,
        &state::clock_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
    )?)
    .map_err(err)?;
    let (kind, op) = match command {
        TypedCommand::RootRecoveryAnchor(c) => {
            let i = c.intent().map_err(err)?;
            let RootRecoveryAnchorAction::Renew { expected_token } = i.action else {
                return Err(denied());
            };
            if &c.route != root || c.observed_at < clock {
                return Err(denied());
            }
            let raw = need(
                view,
                Family::State,
                &directory::actor_enrollment_key(g, i.administrator_certificate).map_err(err)?,
            )?;
            let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
            if rev != i.administrator_revision
                || rev > applied.index
                || actor.role != RootActorRole::Administrator
                || !actor.active
                || actor.certificate_sha256 != i.administrator_certificate
                || actor.cluster_incarnation != root.cluster_incarnation
                || actor.root_authority_epoch != root.authority_epoch
                || actor.registry_authority_epoch != root.authority_epoch
                || actor.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            {
                return Err(denied());
            }
            let process = RootActorProcess::for_actor(&actor).map_err(err)?;
            let (pr, current) = RootActorProcess::decode(&need(
                view,
                Family::State,
                &process.key(g).map_err(err)?,
            )?)
            .map_err(err)?;
            if pr > applied.index || current != process {
                return Err(denied());
            }
            let (ar, anchor) = AnchorState::decode(&need(
                view,
                Family::State,
                &state::authoritative_anchor_key(g, ROOT_RECOVERY_EXECUTION_ID).map_err(err)?,
            )?)
            .map_err(err)?;
            let (ir, index) = OwnerIndex::decode(&need(
                view,
                Family::Auxiliary,
                &state::authoritative_owner_index_key(
                    g,
                    &anchor.anchor.owner_id,
                    &anchor.anchor.owner_incarnation,
                    ROOT_RECOVERY_EXECUTION_ID,
                )
                .map_err(err)?,
            )?)
            .map_err(err)?;
            if ar > applied.index
                || ir != ar
                || index.token != expected_token
                || index.version != anchor.version
                || anchor.anchor.fencing_token != expected_token
                || anchor.anchor.owner_id != actor.logical_id
                || anchor.anchor.owner_incarnation != actor.process_incarnation
                || anchor.anchor.expires_at <= c.observed_at
            {
                return Err(denied());
            }
            if meta_protocol::root::anchor::plan(
                &i,
                &actor.logical_id,
                &actor.process_incarnation,
                c.observed_at,
                Some(&anchor),
                Some(index),
                None,
            )
            .map_err(err)?
            .is_none()
            {
                return Err(denied());
            }
            (SourceRepairKind::Renew, i.operation_id)
        }
        TypedCommand::RootEmergency(c) => {
            let i = c.intent().map_err(err)?;
            if &i.route != root
                || c.observed_at < clock
                || i.post_release
                    .as_ref()
                    .is_none_or(|v| v.membership != group.membership_log_id)
            {
                return Err(denied());
            }
            if !matches!(
                crate::root::emergency::prepare_current_emergency(
                    view,
                    g,
                    applied,
                    c,
                    c.presented_certificate_sha256,
                    crate::PROTOCOL_MEMBERSHIP_LIMITS,
                    crypto.ok_or_else(denied)?
                )?,
                crate::root::emergency::EmergencyPreflight::ReadyForProposal
            ) {
                return Err(denied());
            }
            (SourceRepairKind::Emergency, i.operation_id)
        }
        _ => return Err(denied()),
    };
    // A known original receipt is status/replay, never another retained
    // physical reserved command. Missing merely permits the separate
    // original unresolved-log guard, not a claim of non-submission.
    if view
        .read(
            Family::Auxiliary,
            &state::receipt_key(g, ROOT_DIRECTORY_SCOPE, &op).map_err(err)?,
        )
        .map_err(err)?
        .is_some()
    {
        return Err(denied());
    }
    Ok(Some(kind))
}

fn exact_pending_recovery(
    view: &ReadView<'_>,
    cut: &ReservationCut,
    pending: &ScopeRecoveryPending,
    command: &TypedCommand,
) -> io::Result<bool> {
    use meta_protocol::{
        scope::recovery::slots::RecoveryAttemptIdentity,
        snapshot::role::{GrantAction, RoleAction},
    };
    let generation = cut.state.generation;
    let attempt = RecoveryAttemptIdentity {
        pending_scope_id: pending.route.scope_id.clone(),
        created: pending.created,
    };
    let (route, target) = match command {
        TypedCommand::ScopeRecoveryRelease(c) => {
            if c.proof().map_err(err)?.pending != *pending {
                return Ok(false);
            }
            (pending.route.clone(), None)
        }
        TypedCommand::SnapshotArchiveAdminRole(c) => {
            let (i, _) = c.details().map_err(err)?;
            if !matches!(i.action,RoleAction::IssueRecovery{attempt:a,..} if a==attempt) {
                return Ok(false);
            }
            (i.route, None)
        }
        TypedCommand::SnapshotInstallGrant(c) => {
            let (i, _) = c.details().map_err(err)?;
            if !matches!(i.action,GrantAction::IssueRecovery{attempt:a,..} if a==attempt) {
                return Ok(false);
            }
            (i.route, Some(i.target))
        }
        _ => return Ok(false),
    };
    let applied = cut.applied()?;
    let raw = need(
        view,
        Family::State,
        &directory::group_key(generation, &pending.route.group_id).map_err(err)?,
    )?;
    let (_, group) = directory::GroupDescriptor::decode(&raw).map_err(err)?;
    let membership = &cut.state.membership;
    group
        .require_current_membership(membership, applied)
        .map_err(err)?;
    let dir = directory::ScopeRoute::decode(&need(
        view,
        Family::State,
        &directory::scope_key(generation, &pending.route.scope_id).map_err(err)?,
    )?)
    .map_err(err)?;
    pending
        .require_route(&dir, &group, &raw, applied)
        .map_err(err)?;
    let selected = directory::ScopeRoute::decode(&need(
        view,
        Family::State,
        &directory::scope_key(generation, &route.scope_id).map_err(err)?,
    )?)
    .map_err(err)?;
    if selected.binding().map_err(err)? != route
        || route.group_id != pending.route.group_id
        || route.cluster_incarnation != pending.route.cluster_incarnation
    {
        return Ok(false);
    }
    if selected.state != directory::RouteState::Active && route != pending.route {
        return Ok(false);
    }
    Ok(target.is_none_or(|t| {
        group
            .replica_nodes
            .iter()
            .any(|n| n.voter && n.placement == t)
    }))
}

fn exact_floor_recovery(
    view: &ReadView<'_>,
    cut: &ReservationCut,
    pending: &meta_protocol::group::floor::advance::FloorAdvancePending,
    command: &TypedCommand,
) -> io::Result<bool> {
    use meta_protocol::{
        root::directory::{self, RouteState},
        snapshot::role::{GrantAction, RoleAction},
    };
    let g = cut.state.generation;
    let attempt = FloorAdvanceAttempt::from_pending(pending).map_err(err)?;
    let (route, target) = match command {
        TypedCommand::FloorAdvance(c) => {
            let (_, action) = c.details().map_err(err)?;
            if !matches!(action,FloorAdvanceAction::Release(ref proof) if proof.pending==*pending)
                && !matches!(action,FloorAdvanceAction::Cancel{attempt:ref a,..} if a==&attempt)
            {
                return Ok(false);
            }
            (pending.route.clone(), None)
        }
        TypedCommand::SnapshotArchiveAdminRole(c) => {
            let (i, _) = c.details().map_err(err)?;
            if !matches!(i.action,RoleAction::IssueFloorAdvance{attempt:ref a,..} if a==&attempt) {
                return Ok(false);
            }
            (i.route, None)
        }
        TypedCommand::SnapshotInstallGrant(c) => {
            let (i, _) = c.details().map_err(err)?;
            if !matches!(i.action,GrantAction::IssueFloorAdvance{attempt:ref a,..} if a==&attempt) {
                return Ok(false);
            }
            (i.route, Some(i.target))
        }
        _ => return Ok(false),
    };
    let applied = cut.applied()?;
    let (floor, floor_raw) = cut.require_floor()?;
    let cancel = match command {
        TypedCommand::FloorAdvance(c) => match c.details().map_err(err)?.1 {
            FloorAdvanceAction::Cancel {
                expected_current, ..
            } => Some(expected_current),
            _ => None,
        },
        _ => None,
    };
    if let Some(ref expected) = cancel {
        if expected.require_selected(floor, floor_raw).is_err()
            || pending
                .prior
                .require_held_lineage(floor, floor_raw, pending.created)
                .is_err()
        {
            return Ok(false);
        }
    } else if pending.prior.require_selected(floor, floor_raw).is_err() {
        return Ok(false);
    }
    let raw = need(
        view,
        Family::State,
        &directory::group_key(g, &pending.route.group_id).map_err(err)?,
    )?;
    let (_, group) = directory::GroupDescriptor::decode(&raw).map_err(err)?;
    let membership = &cut.state.membership;
    group
        .require_current_membership(membership, applied)
        .map_err(err)?;
    if (cancel.is_none() && group.membership_log_id != pending.membership)
        || !pending.created.at_or_before(applied)
    {
        return Ok(false);
    }
    let selected = directory::ScopeRoute::decode(&need(
        view,
        Family::State,
        &directory::scope_key(g, &route.scope_id).map_err(err)?,
    )?)
    .map_err(err)?;
    if selected.state != RouteState::Active
        || selected.binding().map_err(err)? != route
        || route.cluster_incarnation != pending.route.cluster_incarnation
        || route.group_id != pending.route.group_id
    {
        return Ok(false);
    }
    Ok(target.is_none_or(|t| {
        group
            .replica_nodes
            .iter()
            .any(|n| n.voter && n.placement == t)
    }))
}
