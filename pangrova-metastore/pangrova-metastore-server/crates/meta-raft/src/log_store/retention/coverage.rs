//! Bounded physical coverage admission from the same selected owner and
//! signed retained suffix. One archive pivot is one committed Step; its
//! worst path is Prepare + both START/Admit/Observe + Step = eight logs.
use meta_protocol::{
    command::TypedCommand,
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    receipt::archive::{
        control::ArchiveAction,
        index::coverage::{extension::ExtensionPhase, CoverageProgress},
        retention::ArchiveRetentionPolicy,
        safety::ArchiveSafetyBarrier,
        transfer::ArchiveTransferState,
        ArchiveRoot,
    },
    state::{self, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use sha2::Digest;
use std::io;
fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(error)?
        .ok_or_else(|| error("coverage physical selected record absent"))
}
fn checked(n: u64, m: u64) -> io::Result<u64> {
    n.checked_add(m)
        .ok_or_else(|| error("coverage physical work-window overflow"))
}
fn slot_remaining(phase: &ExtensionPhase) -> u64 {
    match phase {
        ExtensionPhase::Sufficient | ExtensionPhase::Observed { .. } => 0,
        ExtensionPhase::Reserved => 3,
        ExtensionPhase::Started { .. } => 2,
        ExtensionPhase::Admitted(_) => 1,
    }
}
#[derive(Debug)]
pub(in crate::log_store) struct CoverageReserve {
    pub full_remaining: u64,
    pub window_remaining: u64,
    pub consumes: bool,
    pub needs_intermediate: bool,
    pub starting_next: bool,
}
fn progress_remaining(p: &CoverageProgress, count: u64) -> io::Result<(u64, u64)> {
    let left = count
        .checked_sub(p.steps)
        .ok_or_else(|| error("coverage cursor exceeds exact archive count"))?;
    if left == 0 {
        return Ok((1, 1));
    } // actual Complete
    let first = if let Some(extension) = &p.extension {
        1 + slot_remaining(&extension.page.phase) + slot_remaining(&extension.receipt.phase)
    } else {
        8
    };
    let full = checked(
        checked(
            first,
            (left - 1)
                .checked_mul(8)
                .ok_or_else(|| error("coverage future leaf count overflow"))?,
        )?,
        1,
    )?;
    let window = checked(first, u64::from(left == 1))?;
    Ok((full, window))
}
fn coverage_action(action: &ArchiveAction) -> bool {
    matches!(
        action,
        ArchiveAction::BeginCoverage { .. }
            | ArchiveAction::StepCoverage { .. }
            | ArchiveAction::CompleteCoverage { .. }
            | ArchiveAction::CancelCoverage { .. }
            | ArchiveAction::PrepareCoverageExtension { .. }
            | ArchiveAction::StartCoverageExtension { .. }
            | ArchiveAction::AdmitCoverageExtension { .. }
            | ArchiveAction::ObserveCoverageExtension { .. }
    )
}
fn exact_phase(
    p: &CoverageProgress,
    action: &ArchiveAction,
    observed: meta_protocol::command::InstantValue,
    count: u64,
) -> io::Result<(bool, bool)> {
    let hash = p.commitment().map_err(error)?;
    let extension = p.extension.as_ref();
    Ok(match action {
        ArchiveAction::StepCoverage {
            expected_progress, ..
        } if *expected_progress == hash
            && p.steps < count
            && extension.is_none_or(|v| {
                slot_remaining(&v.page.phase) == 0 && slot_remaining(&v.receipt.phase) == 0
            }) =>
        {
            (true, extension.is_none())
        }
        ArchiveAction::PrepareCoverageExtension {
            expected_progress, ..
        } if *expected_progress == hash && p.steps < count && extension.is_none() => (true, true),
        ArchiveAction::StartCoverageExtension {
            expected_progress,
            kind,
            ..
        } if *expected_progress == hash
            && extension
                .is_some_and(|v| matches!(&v.slot(*kind).phase, ExtensionPhase::Reserved)) =>
        {
            (true, false)
        }
        ArchiveAction::AdmitCoverageExtension {
            expected_progress,
            provider,
            kind,
            start,
            claim,
        } if *expected_progress == hash
            && extension.is_some_and(
                |v| matches!(&v.slot(*kind).phase,ExtensionPhase::Started{at,..} if at==start),
            )
            && p.extension_claim(*kind, provider).map_err(error)? == *claim =>
        {
            (true, false)
        }
        ArchiveAction::ObserveCoverageExtension {
            expected_progress,
            kind,
            claim,
            ..
        } if *expected_progress == hash
            && extension.is_some_and(
                |v| matches!(&v.slot(*kind).phase,ExtensionPhase::Admitted(a) if a.claim==*claim),
            ) =>
        {
            (true, false)
        }
        ArchiveAction::CompleteCoverage {
            expected_progress, ..
        } if *expected_progress == hash && p.steps == count && extension.is_none() => (true, false),
        ArchiveAction::CancelCoverage {
            expected_progress, ..
        } if *expected_progress == hash && p.can_cancel_at(observed) => (true, false),
        _ => (false, false),
    })
}
/// Exact prior qualified floor scope roster. The current selected record of
/// every active prior scope must still match; pending new scope cannot mint
/// a coverage reservation. No arbitrary caller path or provider I/O.
pub(in crate::log_store) fn selected(
    view: &ReadView<'_>,
    command: Option<&TypedCommand>,
    maximum_command: usize,
) -> io::Result<Option<CoverageReserve>> {
    let expected = match command {
        Some(TypedCommand::ArchiveControl(c)) => {
            c.is_coverage_control(maximum_command).map_err(error)?
        }
        _ => false,
    };
    let g = state::decode_active_generation(&need(
        view,
        Family::HardState,
        state::ACTIVE_GENERATION_KEY,
    )?)
    .map_err(error)?;
    let Some(raw) = view
        .read(Family::State, &group_recovery_floor_key(g).map_err(error)?)
        .map_err(error)?
    else {
        if expected {
            return Err(error(
                "coverage control requires actual released recovery floor",
            ));
        }
        return Ok(None);
    };
    let floor = GroupRecoveryFloor::decode(&raw).map_err(error)?;
    let applied = PersistedLogId::decode(&need(view, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(error)?;
    floor.require_applied(applied).map_err(error)?;
    let mut result = CoverageReserve {
        full_remaining: 0,
        window_remaining: 0,
        consumes: false,
        needs_intermediate: false,
        starting_next: false,
    };
    let mut active_count = 0;
    let mut beginning = false;
    for scope in &floor.captured_archive.scopes {
        let route = &scope.route;
        let scope = &route.scope_id;
        // Ordinary proposals pay one bounded safety-cell lookup per captured
        // scope; only an active cursor or exact archive target decodes the full
        // scoped metadata. Hard decode is discovery only, never authority.
        let safety_raw = need(
            view,
            Family::State,
            &state::archive_safety_key(g, scope).map_err(error)?,
        )?;
        let (_, summary) =
            ArchiveSafetyBarrier::decode(&safety_raw, 8 * 1024 * 1024).map_err(error)?;
        let target = matches!(command,Some(TypedCommand::ArchiveControl(c)) if c.route==*route);
        if summary.coverage.progress.is_none() && !target {
            continue;
        }
        let (_, actual, _) = state::decode_route(&need(
            view,
            Family::State,
            &state::route_key(g, scope).map_err(error)?,
        )?)
        .map_err(error)?;
        if actual != *route {
            return Err(error("coverage physical prior scope route differs"));
        }
        let policy_raw = need(
            view,
            Family::State,
            &state::archive_retention_key(g, scope).map_err(error)?,
        )?;
        let (_, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(error)?;
        let (_, budget) = ReceiptBudget::decode(&need(
            view,
            Family::State,
            &state::receipt_budget_key(g, scope).map_err(error)?,
        )?)
        .map_err(error)?;
        let limits = policy.limits(&budget).map_err(error)?;
        let (_, root) = ArchiveRoot::decode(
            &need(
                view,
                Family::State,
                &state::archive_root_key(g, scope).map_err(error)?,
            )?,
            limits,
        )
        .map_err(error)?;
        let (_, transfer) = ArchiveTransferState::decode(
            &need(
                view,
                Family::State,
                &state::archive_transfer_key(g, scope).map_err(error)?,
            )?,
            limits.max_object_bytes,
        )
        .map_err(error)?;
        let (_, safety) =
            ArchiveSafetyBarrier::decode(&safety_raw, limits.max_object_bytes).map_err(error)?;
        let selected_command = match command {
            Some(TypedCommand::ArchiveControl(c)) if c.route == *route => {
                let (_, action) = c.decode_for_policy(limits).map_err(error)?;
                if coverage_action(&action) {
                    Some((c, action))
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(p) = &safety.coverage.progress {
            if p.identity.route != *route
                || p.identity.policy != <[u8; 32]>::from(sha2::Sha256::digest(&policy_raw))
            {
                return Err(error("coverage physical progress route/policy mismatch"));
            }
            p.require_selected(&root, &transfer, applied, limits)
                .map_err(error)?;
            active_count += 1;
            let (full, window) = progress_remaining(p, root.count)?;
            result.full_remaining = checked(result.full_remaining, full)?;
            result.window_remaining = checked(result.window_remaining, window)?;
            if p.steps > 0
                && p.steps < root.count
                && p.extension.is_none()
                && !p.advanced_at.at_or_before(floor.floor())
            {
                result.needs_intermediate = true;
            }
            if let Some((c, a)) = selected_command {
                let (consumes, starting) = exact_phase(p, &a, c.observed_at, root.count)?;
                if !consumes {
                    return Err(error(
                        "coverage physical proposal differs from exact current cursor phase",
                    ));
                }
                result.consumes = true;
                result.starting_next = starting;
            }
        } else if let Some((c, a)) = selected_command {
            let ArchiveAction::BeginCoverage {
                expected_safety, ..
            } = a
            else {
                return Err(error("coverage proposal has no selected progress"));
            };
            if root.count == 0
                || expected_safety != <[u8; 32]>::from(sha2::Sha256::digest(&safety_raw))
                || c.expected_root != root.commitment(limits).map_err(error)?
                || c.expected_policy_sha256 != <[u8; 32]>::from(sha2::Sha256::digest(&policy_raw))
            {
                return Err(error("coverage begin differs from exact selected scope"));
            }
            beginning = true;
            result.consumes = true;
            result.starting_next = true;
            result.full_remaining = checked(
                result.full_remaining,
                checked(
                    2,
                    root.count
                        .checked_mul(8)
                        .ok_or_else(|| error("coverage future count overflow"))?,
                )?,
            )?;
            result.window_remaining =
                checked(result.window_remaining, 9 + u64::from(root.count == 1))?;
        }
    }
    if beginning && active_count != 0 {
        return Err(error(
            "one current coverage cursor must finish its bounded window before another begins",
        ));
    }
    if expected && !result.consumes {
        return Err(error(
            "coverage scope is not in exact prior qualified local roster",
        ));
    }
    if result.full_remaining == 0 {
        return Ok(None);
    }
    Ok(Some(result))
}
pub(in crate::log_store) fn needs_intermediate(
    reserve: &CoverageReserve,
    used: (u64, u64, u64, u64),
    max: usize,
) -> io::Result<bool> {
    Ok(reserve.needs_intermediate
        && !super::coverage_full_fits(used, max, reserve.full_remaining, 0)?)
}
