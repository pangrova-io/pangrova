//! One leader ReadIndex chooses the current owner, safety barrier and hot
//! receipt. No provider access or write is allowed while this view is pinned.
use super::*;
use crate::recovery_floor_guard::{self, Gate};
use meta_protocol::{
    receipt_archive_model::retention::{
        advance_terminal_watermark, latest_archive_upload_deadline,
    },
    scope_recovery_slots::RecoveryRoleSlots,
    snapshot_admin_role,
};
use meta_storage::{ScanStart, StateFamily};

fn eligible(
    cut: &ReceiptScopeCut,
    g: u64,
    key: &[u8],
    bytes: Vec<u8>,
    through: u64,
    before: InstantValue,
) -> io::Result<Option<Hot>> {
    let receipt = state_model::decode_operation_receipt(
        &bytes,
        cut.limits.max_receipt_payload,
        cut.limits.max_roster_anchors,
    )
    .map_err(err)?;
    let operation = receipt.operation_id().map_err(err)?;
    let scope = &cut.root.scope_id;
    if state_model::receipt_key(g, scope, operation).map_err(err)? != key {
        return Err(err("archive terminal receipt identity mismatch"));
    }
    if !within_terminal_watermark(&receipt, through, before).map_err(err)?
        || classify_terminal_receipt(scope, &receipt).map_err(err)?
            != TerminalReceiptClass::EligibleTerminal
    {
        return Ok(None);
    }
    Ok(Some(Hot {
        operation: operation.to_vec(),
        receipt,
        bytes,
    }))
}

fn occupied_bytes(key: &[u8], value: &[u8]) -> io::Result<u64> {
    key.len()
        .checked_add(value.len())
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| err("terminal receipt length overflow"))
}

fn select_hot(
    inner: &Inner,
    view: &ReadView<'_>,
    g: u64,
    cut: &ReceiptScopeCut,
    through: u64,
    before: InstantValue,
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
) -> io::Result<Option<Hot>> {
    let scope = &cut.root.scope_id;
    if let Some(active) = cut.transfer.active.receipt() {
        let key = state_model::receipt_key(g, scope, &active.operation_id).map_err(err)?;
        let raw = need(view, Family::Auxiliary, &key)?;
        if occupied_bytes(&key, &raw)? > cut.budget.used_bytes || sha(&raw) != active.receipt_sha256
        {
            return Err(err("active archive receipt changed"));
        }
        return eligible(cut, g, &key, raw, through, before);
    }
    let (start, end) = state_model::receipt_range(g, scope).map_err(err)?;
    let mut cursor = view
        .state_cursor(
            StateFamily::Auxiliary,
            ScanStart::Inclusive(&start),
            Some(&end),
        )
        .map_err(err)?;
    let mut count = 0u64;
    let mut bytes = 0u64;
    loop {
        deadline
            .check(clock.now()?, None)
            .map_err(|_| err("receipt selection deadline"))?;
        let page = cursor
            .next_page(
                inner.apply_limits.scan_records,
                inner.apply_limits.scan_bytes,
            )
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("receipt selection made no progress"));
        }
        for row in page.records {
            count = count
                .checked_add(1)
                .ok_or_else(|| err("terminal receipt count overflow"))?;
            bytes = bytes
                .checked_add(occupied_bytes(&row.key, &row.value)?)
                .ok_or_else(|| err("terminal receipt length overflow"))?;
            if count > cut.budget.used_count || bytes > cut.budget.used_bytes {
                return Err(err("terminal receipt roster exceeds policy"));
            }
            if let Some(hot) = eligible(cut, g, &row.key, row.value, through, before)? {
                return Ok(Some(hot));
            }
        }
        if !page.has_more {
            if count != cut.budget.used_count || bytes != cut.budget.used_bytes {
                return Err(err(
                    "terminal receipt roster disagrees with committed occupancy",
                ));
            }
            return Ok(None);
        }
    }
}

/// An original ACK can be verified under a shorter current authorization.
/// A fresh upload needs the whole original operation, with immutable
/// retention strictly beyond it. Never synthesize a shorter START.
fn dispatch_deadline(
    phase: Option<&SlotPhase>,
    now: InstantValue,
    authorized: InstantValue,
    horizon: InstantValue,
    outer: ReadDeadline,
) -> Result<ReadDeadline, ReadFailure> {
    if matches!(phase, Some(SlotPhase::Acknowledged(..))) {
        return outer
            .shorten_recovery_to(now, authorized.min(horizon))
            .map_err(|_| ReadFailure::DeadlineExceeded);
    }
    let required_end = outer.absolute_deadline();
    let latest = match phase {
        None | Some(SlotPhase::Reserved) => {
            latest_archive_upload_deadline(horizon).map_err(|_| ReadFailure::Unavailable)?
        }
        _ => horizon,
    };
    if required_end.validate_micros().is_err() || required_end > authorized.min(latest) {
        return Err(ReadFailure::DeadlineExceeded);
    }
    Ok(outer)
}

pub(crate) async fn select(
    raft: &ActualRaft,
    credential: [u8; 32],
    provider: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Option<ReceiptRetirementWork>, ReadFailure> {
    let reading = clock.clone();
    let selected = with_verified_view(
        raft,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, now| {
            let g = selected.generation;
            let Gate::Proven(floor) = recovery_floor_guard::selected(
                view,
                Some(&inner.placement),
                inner.entry_limits.membership,
            )?
            else {
                return Ok(Ok(None));
            };
            if floor.pending.is_some() || floor.require_time(now).is_err() {
                return Ok(Ok(None));
            }
            let floor = &floor.floor;
            floor.require_applied(applied).map_err(err)?;
            for captured in &floor.captured_archive.scopes {
                let route = &captured.route;
                if !terminal_archive_scope(&route.scope_id) {
                    continue;
                }
                let key = snapshot_admin_role::role_key(g, &route.scope_id).map_err(err)?;
                let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
                    continue;
                };
                let roles = RecoveryRoleSlots::decode(&raw).map_err(err)?;
                if !roles.revision.at_or_before(applied) {
                    return inner.corrupt("archive role beyond current cut");
                }
                let Ok(role) = roles.scoped_ordinary() else {
                    continue;
                };
                if role.record.credential_sha256 != credential || role.record.expires_at <= now {
                    continue;
                }
                let owner = ArchiveAuthority {
                    actor: role.record.actor.clone(),
                    credential_sha256: credential,
                    scoped_role_sha256: role.record_sha256().map_err(err)?,
                };
                // Select the current scoped authority before issuing a new barrier.
                // Root-only verification privileges never authorize a new transfer.
                let cut = match selected_receipt_scope(
                    inner,
                    view,
                    selected,
                    cluster,
                    group,
                    applied,
                    now,
                    route,
                    &owner,
                    provider,
                    credential,
                    true,
                    inner.snapshot_limits,
                    deadline,
                )? {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                if cut.maintenance {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                if cut.budget.used_count == 0 && !cut.transfer.active.is_idle() {
                    return Ok(Err(ReadFailure::Unavailable));
                }
                if cut.safety.coverage.progress.is_some() || cut.budget.used_count == 0 {
                    continue;
                }
                let verified = cut
                    .safety
                    .require_current(
                        &owner,
                        &cut.root,
                        &cut.policy,
                        cut.route_sha,
                        cluster,
                        group,
                        applied,
                        now,
                        cut.limits,
                    )
                    .ok();
                let (through, before, horizon) = if let Some(v) = verified {
                    (
                        v.safe_through_revision,
                        v.safe_before,
                        v.required_archive_through,
                    )
                } else {
                    if !cut.transfer.active.is_idle() {
                        return Ok(Err(ReadFailure::Unavailable));
                    }
                    let until = floor.backup.required_horizon();
                    if captured.root != cut.root
                        || captured.transfer != cut.transfer
                        || captured.root_raw_sha256 != cut.root_raw_sha
                        || captured.transfer_raw_sha256 != cut.transfer_raw_sha
                        || captured.policy_raw_sha256 != cut.policy_sha
                        || floor.backup.applied().index < cut.policy.safe_through_revision
                        || floor.retained_through < until
                        || cut
                            .root
                            .min_retained_through
                            .is_some_and(|minimum| minimum < until)
                        || until < cut.policy.required_archive_horizon(now).map_err(err)?
                    {
                        continue;
                    }
                    let max =
                        advance_terminal_watermark(&cut.policy, applied.index, now).map_err(err)?;
                    (floor.backup.applied().index, max.safe_before, until)
                };
                // Scanning the pinned local view performs no provider I/O.
                // An idle scope without eligible receipts must not consume
                // another scope's dispatch window.
                let Some(hot) = select_hot(
                    inner,
                    view,
                    g,
                    &cut,
                    through,
                    before,
                    deadline,
                    reading.as_ref(),
                )?
                else {
                    if !cut.transfer.active.is_idle() {
                        return Ok(Err(ReadFailure::Unavailable));
                    }
                    continue;
                };
                let phase = cut
                    .transfer
                    .active
                    .receipt()
                    .map(|active| &active.index.as_ref().unwrap_or(&active.receipt).phase);
                let bounded = match dispatch_deadline(
                    phase,
                    now,
                    floor.effective_deadline().min(cut.expires),
                    horizon,
                    deadline,
                ) {
                    Ok(d) => d,
                    Err(e) => return Ok(Err(e)),
                };
                let next = if verified.is_none() {
                    Transition::Local(ArchiveAction::IssueSafetyBarrier {
                        backup: floor.backup.clone(),
                    })
                } else if cut.policy.safe_before != before
                    || cut.policy.safe_through_revision != through
                {
                    Transition::Local(ArchiveAction::AdvanceWatermark)
                } else {
                    advance(
                        &cut,
                        route,
                        &owner,
                        hot,
                        bounded.absolute_deadline(),
                        horizon,
                    )?
                };
                return Ok(Ok(Some(ReceiptRetirementWork {
                    route: route.clone(),
                    activation: cut.activation,
                    root: cut.root_commitment,
                    policy: cut.policy_sha,
                    owner,
                    limits: cut.limits,
                    observed: now,
                    applied,
                    deadline: bounded,
                    next,
                })));
            }
            Ok(Ok(None))
        },
    )
    .await?;
    if let Some(work) = &selected.value {
        crate::state_machine::read::check_publication(
            work.deadline,
            clock.as_ref(),
            selected.observed,
            work.deadline.absolute_deadline(),
        )?;
    }
    Ok(selected.value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn new_upload_requires_the_original_deadline_before_retention() {
        let now = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let horizon = InstantValue {
            epoch_second: 120,
            nano: 0,
        };
        let end = latest_archive_upload_deadline(horizon).unwrap();
        let operation = |absolute| {
            ReadDeadline::start_recovery(now, absolute, Duration::from_secs(20)).unwrap()
        };
        for phase in [None, Some(&SlotPhase::Reserved)] {
            assert!(matches!(
                dispatch_deadline(phase, now, horizon, horizon, operation(horizon)),
                Err(ReadFailure::DeadlineExceeded)
            ));
            let outer = operation(end);
            let d = dispatch_deadline(phase, now, end, horizon, outer).unwrap();
            assert_eq!(d.absolute_deadline(), end);
            assert_eq!(d.monotonic_end(), outer.monotonic_end());
        }
    }
}
