//! Source bootstrap admission only. Derive every reservation from the same
//! actual selected RocksDB cut used for the retained log count/bytes. No
//! independent durable counter or locally originated source authorization.
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand},
    group::floor::advance::{FloorAdvanceAction, FloorAdvanceAttempt, GroupRecoveryPending},
    root::directory::{self, DirectoryBudget, SECURITY_SOURCE_PUBLICATION_SCOPE},
    root::scope::{self, RegistryProvisionPolicy, ScopeRecoveryPending},
    source::bootstrap::import::{self, SourceBootstrapAction, SourceBootstrapImportProgress},
    source::bootstrap::receipt::{self, SourceBootstrapReceipt},
    source::policy::{self, SourceScopePolicy},
    state,
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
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
#[derive(Clone, Copy)]
pub(in crate::log_store) struct RepairRoster {
    scopes: u64,
    voters: u64,
    pending_targets: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::log_store) enum SourceRepairKind {
    Renew,
    Emergency,
}
pub(in crate::log_store) struct SourceImportReserve {
    pub created: PersistedLogId,
    pub route: MetaScopeRoute,
    pub remaining: u64,
    pub consumes_next: bool,
    pub special: Option<SourceRepairKind>,
}
pub(in crate::log_store) enum SourceReservation {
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
pub(crate) struct RootProposalCapacity {
    pub(in crate::log_store) used: (u64, u64, u64, u64),
    pub(in crate::log_store) source: SourceReservation,
    pub(in crate::log_store) repair: Option<RepairRoster>,
    pub(in crate::log_store) coverage:
        Option<crate::log_store::retention::coverage::CoverageReserve>,
    pub(in crate::log_store) receipt: Option<crate::log_store::retention::receipt::ReceiptReserve>,
    pub(in crate::log_store) receipt_fence:
        Option<(meta_protocol::storage::PersistedVote, PersistedLogId)>,
}
impl RootProposalCapacity {
    pub(crate) fn receipt_fence(
        &self,
    ) -> Option<(meta_protocol::storage::PersistedVote, PersistedLogId)> {
        self.receipt_fence
    }

    #[cfg(test)]
    pub(crate) fn fixture_source_import(&self) -> Option<(u64, bool, Option<&'static str>)> {
        match &self.source {
            SourceReservation::SourceImport(p) => Some((
                p.remaining,
                p.consumes_next,
                p.special.map(|k| match k {
                    SourceRepairKind::Renew => "renew",
                    SourceRepairKind::Emergency => "emergency",
                }),
            )),
            _ => None,
        }
    }
    pub(crate) fn require(self, max_encoded: usize, reserved: bool) -> io::Result<()> {
        use super::{
            require_floor_advance_begin, require_proposal, require_repair_reserve,
            require_source_pending, require_source_provision,
        };
        let reserve = |r: RepairRoster| {
            require_repair_reserve(
                self.used,
                max_encoded,
                r.scopes,
                r.voters,
                r.pending_targets,
            )
        };
        let receipt_left = self
            .receipt
            .as_ref()
            .map(|r| {
                r.remaining
                    .checked_sub(u64::from(r.consumes))
                    .ok_or_else(|| err("receipt reserve underflow"))
            })
            .transpose()?
            .unwrap_or(0);
        let source_left = match &self.source {
            SourceReservation::Provision { pages, .. } => u64::from(*pages)
                .checked_add(4)
                .ok_or_else(|| err("receipt/source reserve overflow"))?,
            SourceReservation::SourceImport(s) => s
                .remaining
                .checked_sub(u64::from(s.consumes_next))
                .ok_or_else(|| err("receipt source import reserve underflow"))?,
            SourceReservation::Pending {
                remaining,
                consumes_next,
                ..
            } => remaining
                .checked_sub(u64::from(*consumes_next))
                .ok_or_else(|| err("receipt source remaining underflow"))?,
            _ => 0,
        };
        let ordinary_used = if self.receipt_fence.is_some() {
            super::receipt_ordinary_cut(
                self.used,
                self.receipt
                    .as_ref()
                    .map_or((0, 0), |r| r.consensus_overhead),
            )?
        } else {
            self.used
        };
        if let Some(r) = &self.receipt {
            let exact_repair = reserved
                || matches!(
                    &self.source,
                    SourceReservation::FloorBegin { .. }
                        | SourceReservation::Pending {
                            reserved_recovery: true,
                            ..
                        }
                );
            let left = receipt_left
                .checked_add(source_left)
                .ok_or_else(|| err("receipt/source total reserve overflow"))?;
            let repair_controls = match &self.source {
                SourceReservation::FloorBegin { roster } => super::repair_control_entries(
                    roster.scopes,
                    roster.voters,
                    roster.pending_targets,
                )?,
                _ => 0,
            };
            // Actual physical total remains checked independently of the
            // designated consensus overhead attributed to the upper half.
            super::require_receipt_window(self.used, max_encoded, left, true, repair_controls)?;
            super::require_receipt_window(
                if exact_repair && !r.consumes {
                    self.used
                } else {
                    ordinary_used
                },
                max_encoded,
                left,
                exact_repair && !r.consumes,
                repair_controls,
            )?;
        }
        if let Some(c) = &self.coverage {
            let other = match &self.source {
                SourceReservation::Provision { pages, .. } => u64::from(*pages)
                    .checked_add(4)
                    .ok_or_else(|| err("coverage/source provision reserve overflow"))?,
                SourceReservation::SourceImport(s) => s
                    .remaining
                    .checked_sub(u64::from(s.consumes_next))
                    .ok_or_else(|| err("coverage source import reserve underflow"))?,
                SourceReservation::Pending {
                    remaining,
                    consumes_next,
                    ..
                } => remaining
                    .checked_sub(u64::from(*consumes_next))
                    .ok_or_else(|| err("coverage source remaining underflow"))?,
                _ => 0,
            };
            let other = other
                .checked_add(receipt_left)
                .ok_or_else(|| err("coverage/receipt reserve overflow"))?;
            let exact_repair = reserved
                || matches!(
                    &self.source,
                    SourceReservation::FloorBegin { .. }
                        | SourceReservation::Pending {
                            reserved_recovery: true,
                            ..
                        }
                );
            let paused = !c.consumes
                && exact_repair
                && c.needs_intermediate
                && !super::coverage_full_fits(self.used, max_encoded, c.full_remaining, other)?;
            // A completed leaf waiting for its actual intermediate floor
            // does not reserve the *next* window during that exact repair.
            // Only the original floor/repair gate below can spend upper
            // capacity. No new coverage control can enter while paused.
            if !paused {
                super::require_coverage_window(
                    self.used,
                    max_encoded,
                    c.full_remaining,
                    c.window_remaining,
                    c.consumes,
                    other,
                    c.needs_intermediate,
                    c.starting_next,
                    exact_repair,
                )?;
            }
        }

        match self.source {
            SourceReservation::None => {
                if !reserved {
                    if let Some(r) = self.repair {
                        reserve(r)?;
                    }
                }
                require_proposal(ordinary_used, max_encoded, reserved)
            }
            SourceReservation::Control => require_proposal(self.used, max_encoded, true),
            SourceReservation::Provision { pages, roster: r } => require_source_provision(
                self.used,
                max_encoded,
                pages,
                r.scopes,
                r.voters,
                r.pending_targets,
            ),
            SourceReservation::ScopeProvision { roster }
            | SourceReservation::TargetProvision { roster } => {
                reserve(roster)?;
                require_proposal(self.used, max_encoded, false)
            }
            SourceReservation::FloorBegin { roster: r } => require_floor_advance_begin(
                self.used,
                max_encoded,
                r.scopes,
                r.voters,
                r.pending_targets,
            ),
            SourceReservation::SourceImport(p) => require_source_pending(
                ordinary_used,
                max_encoded,
                p.remaining,
                p.consumes_next,
                false,
            ),
            SourceReservation::Pending {
                remaining,
                consumes_next,
                reserved_recovery,
                root_recovery_control,
            } => require_source_pending(
                ordinary_used,
                max_encoded,
                remaining,
                consumes_next,
                reserved_recovery || (root_recovery_control && reserved),
            ),
        }
    }
}
/// Actual original selected root directory roster only. A signed pending
/// group is counted until its exact active witness atomically replaces it.
pub(in crate::log_store) fn repair_roster(
    view: &ReadView<'_>,
    limits: MembershipLimits,
) -> io::Result<Option<RepairRoster>> {
    use meta_protocol::{
        group::provision::{group_provision_key, group_provision_range, GroupProvisionWitness},
        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    };
    let Some(marker) = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(err)?
    else {
        return Ok(None);
    };
    if RootGenesisCommitment::decode(&marker)
        .map_err(err)?
        .retention_released
        .is_none()
    {
        return Ok(None);
    }
    let generation = state::decode_active_generation(&need(
        view,
        Family::HardState,
        state::ACTIVE_GENERATION_KEY,
    )?)
    .map_err(err)?;
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
    let (revision, budget) = DirectoryBudget::decode(&need(
        view,
        Family::State,
        &directory::directory_budget_key(generation).map_err(err)?,
    )?)
    .map_err(err)?;
    if revision > applied.index || budget.groups == 0 || budget.scopes == 0 {
        return Err(err("actual repair roster budget provenance"));
    }
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        limits,
    )
    .map_err(err)?;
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
pub(in crate::log_store) fn selected(
    view: &ReadView<'_>,
    command: &TypedCommand,
    membership_limits: MembershipLimits,
    repair: Option<RepairRoster>,
    crypto: Option<&rustls::crypto::CryptoProvider>,
) -> io::Result<SourceReservation> {
    use meta_protocol::group::provision::{
        group_provision_key, GroupProvisionWitness, RootGroupAction, RootGroupCommand,
    };
    let generation = state::decode_active_generation(&need(
        view,
        Family::HardState,
        state::ACTIVE_GENERATION_KEY,
    )?)
    .map_err(err)?;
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
            let raw = need(
                view,
                Family::State,
                &meta_protocol::group::floor::group_recovery_floor_key(generation).map_err(err)?,
            )?;
            let floor =
                meta_protocol::group::floor::GroupRecoveryFloor::decode(&raw).map_err(err)?;
            expected_prior.require_selected(&floor, &raw).map_err(err)?;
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
            let reserved_recovery =
                exact_floor_recovery(view, generation, &p, command, membership_limits)?;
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
    let reserved_recovery =
        exact_pending_recovery(view, generation, &pending, command, membership_limits)?;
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
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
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
                    if remaining_pages == 0 || page.ordinal != ordinal {
                        return Err(denied());
                    }
                    page.require_current(&pending, &policy, applied)
                        .map_err(err)?;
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
    let special = source_repair(
        view,
        generation,
        applied,
        &pending,
        &root_route,
        command,
        membership_limits,
        crypto,
    )?;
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
    g: u64,
    applied: PersistedLogId,
    pending: &ScopeRecoveryPending,
    root: &MetaScopeRoute,
    command: &TypedCommand,
    limits: MembershipLimits,
    crypto: Option<&rustls::crypto::CryptoProvider>,
) -> io::Result<Option<SourceRepairKind>> {
    use meta_protocol::{
        root::anchor::{RootRecoveryAnchorAction, ROOT_RECOVERY_EXECUTION_ID},
        root::directory::{
            RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
        },
        state::{AnchorState, OwnerIndex},
    };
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
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        limits,
    )
    .map_err(err)?;
    group
        .require_current_membership(&membership, applied)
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
                meta_state_machine::root::emergency::prepare_current_emergency(
                    view,
                    g,
                    applied,
                    c,
                    c.presented_certificate_sha256,
                    limits,
                    crypto.ok_or_else(denied)?
                )?,
                meta_state_machine::root::emergency::EmergencyPreflight::ReadyForProposal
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
    generation: u64,
    pending: &ScopeRecoveryPending,
    command: &TypedCommand,
    limits: MembershipLimits,
) -> io::Result<bool> {
    use meta_protocol::{
        scope::recovery::slots::RecoveryAttemptIdentity,
        snapshot::role::{GrantAction, RoleAction},
    };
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
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
    let raw = need(
        view,
        Family::State,
        &directory::group_key(generation, &pending.route.group_id).map_err(err)?,
    )?;
    let (_, group) = directory::GroupDescriptor::decode(&raw).map_err(err)?;
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        limits,
    )
    .map_err(err)?;
    group
        .require_current_membership(&membership, applied)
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
    g: u64,
    pending: &meta_protocol::group::floor::advance::FloorAdvancePending,
    command: &TypedCommand,
    limits: MembershipLimits,
) -> io::Result<bool> {
    use meta_protocol::{
        root::directory::{self, RouteState},
        snapshot::role::{GrantAction, RoleAction},
    };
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
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
    let floor_raw = need(
        view,
        Family::State,
        &meta_protocol::group::floor::group_recovery_floor_key(g).map_err(err)?,
    )?;
    let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&floor_raw).map_err(err)?;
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
        if expected.require_selected(&floor, &floor_raw).is_err()
            || pending
                .prior
                .require_held_lineage(&floor, &floor_raw, pending.created)
                .is_err()
        {
            return Ok(false);
        }
    } else if pending.prior.require_selected(&floor, &floor_raw).is_err() {
        return Ok(false);
    }
    let raw = need(
        view,
        Family::State,
        &directory::group_key(g, &pending.route.group_id).map_err(err)?,
    )?;
    let (_, group) = directory::GroupDescriptor::decode(&raw).map_err(err)?;
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        limits,
    )
    .map_err(err)?;
    group
        .require_current_membership(&membership, applied)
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
