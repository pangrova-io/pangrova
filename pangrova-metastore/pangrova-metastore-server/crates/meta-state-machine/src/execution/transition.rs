//! Pure execution owner transitions over a verified roster and read-window proof.
//! The parent selects the records and stages the resulting batch.

use meta_protocol::{
    command::{AnchorReceipt, InstantValue},
    execution::owner::{
        require_scope, CoordinatorWork, ExecutionAction, ExecutionOwnerBudget,
        ExecutionOwnerIntent, ExecutionOwnerOutcome, ExecutionOwnerReceipt,
        ExecutionOwnerRejection, ExecutionTokenHighwater, WindowProof,
    },
    state::{self, AnchorState, OwnerIndex},
    storage::CodecError,
};

#[cfg(test)]
mod tests;

/// Original process all-live renewal: one exact immutable receipt + all
/// original anchor/index mutations or none. No caller list, no per-anchor loop
/// over distinct committed transactions. Roster supplied by actual selected
/// complete owner-index scan, sorted by stable execution ID.
pub(super) struct BulkRenewalPlan {
    pub(super) receipt: ExecutionOwnerReceipt,
    pub(super) changed: Vec<AnchorState>,
}
pub(super) fn plan_owned_leases(
    intent: &ExecutionOwnerIntent,
    now: InstantValue,
    revision: u64,
    roster: &[(AnchorState, OwnerIndex)],
    highwater: ExecutionTokenHighwater,
    policy: ExecutionOwnerBudget,
    receipt_budget: state::ReceiptBudget,
) -> Result<BulkRenewalPlan, CodecError> {
    intent.validate()?;
    now.validate_micros()?;
    policy.validate()?;
    receipt_budget.validate()?;
    let lease = match intent.action {
        ExecutionAction::RenewOwned { lease_millis } => Some(lease_millis),
        ExecutionAction::YieldOwned => None,
        _ => return Err(CodecError::Kind),
    };
    if now >= intent.absolute_deadline || revision == 0 {
        return Err(CodecError::Inconsistent);
    }
    let digest = intent.digest()?;
    let make = |outcome| ExecutionOwnerReceipt {
        operation_id: intent.operation_id.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        owner: intent.owner.clone(),
        outcome,
    };
    let reject = || BulkRenewalPlan {
        receipt: make(ExecutionOwnerOutcome::OwnedLeaseCapacity),
        changed: Vec::new(),
    };
    if lease.is_some_and(|ms| ms > policy.max_lease_millis)
        || roster.len() > receipt_budget.max_roster_anchors as usize
    {
        return Ok(reject());
    }
    if roster.len() > usize::try_from(policy.anchors).map_err(|_| CodecError::Bounds)? {
        return Err(CodecError::Inconsistent);
    }
    let expiry = match lease {
        Some(ms) => state::plus_millis(now, ms)?,
        None => now,
    };
    let mut changes = Vec::new();
    let mut last = None;
    for (a, index) in roster {
        a.encode(revision)?;
        let v = &a.anchor;
        require_scope(state::execution_owner_scope(&v.execution_id)?)?;
        if v.owner_id != intent.owner.identity.coordinator_id
            || v.owner_incarnation != intent.owner.identity.incarnation
            || index.token != v.fencing_token
            || index.version != a.version
            || last.is_some_and(|l: &str| l >= v.execution_id.as_str())
        {
            return Err(CodecError::Inconsistent);
        }
        last = Some(v.execution_id.as_str());
        highwater.require_issued(v.fencing_token)?;
        if v.acquired_at > now {
            return Err(CodecError::Inconsistent);
        }
        if !a.retired && v.expires_at > now {
            // Yield always shortens both leases. A drain-only successor may
            // finish cleanup but cannot resume the original execution.
            if lease.is_some() && a.recovery_drain_state == 0 {
                if let Some((id, token)) = &a.quality_parent {
                    let Ok(i) = roster.binary_search_by(|(p, _)| p.anchor.execution_id.cmp(id))
                    else {
                        return Err(CodecError::Inconsistent);
                    };
                    let parent = &roster[i].0;
                    if parent.retired
                        || parent.quality_parent.is_some()
                        || parent.anchor.fencing_token != *token
                        || parent.query_tenant != a.query_tenant
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    if parent.anchor.expires_at <= now
                        || !parent.coordinator_work_pending()
                        || parent.recovery_drain_state != 0
                    {
                        continue;
                    }
                }
            }
            let mut next = a.clone();
            next.anchor.expires_at = expiry;
            next.version = next.version.checked_add(1).ok_or(CodecError::Bounds)?;
            next.encode(revision)?;
            changes.push(next);
        }
    }
    let result = if lease.is_some() {
        ExecutionOwnerOutcome::RenewedOwned {
            anchors: changes.iter().map(|a| a.anchor.clone()).collect(),
        }
    } else {
        ExecutionOwnerOutcome::YieldedOwned {
            count: u32::try_from(changes.len()).map_err(|_| CodecError::Bounds)?,
        }
    };
    let receipt = make(result);
    match receipt.encode(receipt_budget.max_receipt_payload as usize) {
        Ok(_) => Ok(BulkRenewalPlan {
            receipt,
            changed: changes,
        }),
        Err(CodecError::Bounds) => Ok(reject()),
        Err(e) => Err(e),
    }
}
pub(super) struct ExecutionPlan {
    pub(super) anchor: AnchorState,
    pub(super) token: ExecutionTokenHighwater,
    pub(super) allocated: bool,
}
/// Deterministic private planning after exact selected owning process and
/// original physical window roster. No caller fence allocation or drain flag.
pub(super) fn plan(
    intent: &ExecutionOwnerIntent,
    now: InstantValue,
    current: Option<&AnchorState>,
    index: Option<OwnerIndex>,
    window_proof: &WindowProof,
    highwater: ExecutionTokenHighwater,
    policy: ExecutionOwnerBudget,
) -> Result<Result<ExecutionPlan, ExecutionOwnerRejection>, CodecError> {
    use ExecutionOwnerRejection::*;
    intent.validate()?;
    now.validate_micros()?;
    policy.validate()?;
    if matches!(
        intent.action,
        ExecutionAction::RenewOwned { .. }
            | ExecutionAction::YieldOwned
            | ExecutionAction::ClaimExpired { .. }
    ) || now >= intent.absolute_deadline
        || window_proof.summary().execution_id != intent.execution_id
    {
        return Ok(Err(Conflict));
    }
    if let Some(old) = current {
        old.validate_transition()?;
        if old.retired {
            return Ok(Err(Conflict));
        }
        if old.anchor.execution_id != intent.execution_id
            || index.is_none_or(|i| i.token != old.anchor.fencing_token || i.version != old.version)
        {
            return Err(CodecError::Inconsistent);
        }
        highwater.require_issued(old.anchor.fencing_token)?;
    } else if index.is_some() {
        return Err(CodecError::Inconsistent);
    }
    let owner = &intent.owner.identity;
    let (anchor, token, allocated) = match (&intent.action, current, index) {
        (
            ExecutionAction::AcquireFresh { lease_millis }
            | ExecutionAction::AcquireTenant { lease_millis, .. }
            | ExecutionAction::AcquireQualityRead { lease_millis, .. },
            None,
            None,
        ) => {
            if *lease_millis > policy.max_lease_millis {
                return Ok(Err(Capacity));
            }
            if !window_proof.positively_drained() {
                return Ok(Err(Protected));
            }
            let (token, next) = highwater.issue()?;
            let quality_parent = if let ExecutionAction::AcquireQualityRead {
                parent_execution_id,
                parent_fencing_token,
                ..
            } = &intent.action
            {
                if *parent_fencing_token >= next {
                    return Ok(Err(Conflict));
                }
                Some((parent_execution_id.clone(), *parent_fencing_token))
            } else {
                None
            };
            (
                AnchorState {
                    shuffle_sealed: false,
                    publication_revision: None,
                    anchor: AnchorReceipt {
                        execution_id: intent.execution_id.clone(),
                        owner_id: owner.coordinator_id.clone(),
                        owner_incarnation: owner.incarnation.clone(),
                        fencing_token: next,
                        acquired_at: now,
                        expires_at: state::plus_millis(now, *lease_millis)?,
                    },
                    version: 1,
                    recovery_drain_state: 0,
                    retired: false,
                    query_tenant: match &intent.action {
                        ExecutionAction::AcquireTenant { tenant_id, .. }
                        | ExecutionAction::AcquireQualityRead { tenant_id, .. } => {
                            Some(tenant_id.clone())
                        }
                        _ => None,
                    },
                    coordinator_work: None,
                    quality_parent,
                },
                token,
                true,
            )
        }
        (ExecutionAction::SealShuffle { old }, Some(current), Some(index)) => {
            if old.require(current, index).is_err()
                || old.owner_id != owner.coordinator_id
                || old.owner_incarnation != owner.incarnation
                || current.anchor.acquired_at > now
                || current.anchor.expires_at <= now
            {
                return Ok(Err(Conflict));
            }
            if current.recovery_drain_state != 0
                && (current.recovery_drain_state != 1
                    || current.coordinator_work_pending()
                    || !window_proof.positively_drained())
            {
                return Ok(Err(Protected));
            }
            let mut out = current.clone();
            out.shuffle_sealed = true;
            out.version = out.version.checked_add(1).ok_or(CodecError::Bounds)?;
            (out, highwater, false)
        }
        (
            ExecutionAction::ReserveCoordinatorWork { old, domain_id }
            | ExecutionAction::ExitCoordinatorWork { old, domain_id },
            Some(current),
            Some(index),
        ) => {
            if old.require(current, index).is_err()
                || old.owner_id != owner.coordinator_id
                || old.owner_incarnation != owner.incarnation
                || current.anchor.acquired_at > now
                || current.recovery_drain_state != 0
            {
                return Ok(Err(Conflict));
            }
            if current.quality_parent.is_some() {
                return Ok(Err(PermissionDenied));
            }
            let mut out = current.clone();
            if matches!(
                intent.action,
                ExecutionAction::ReserveCoordinatorWork { .. }
            ) {
                if current.anchor.expires_at <= now || current.coordinator_work.is_some() {
                    return Ok(Err(Conflict));
                }
                if current.query_tenant.is_none() {
                    return Ok(Err(PermissionDenied));
                }
                out.coordinator_work = Some(CoordinatorWork {
                    token: old.token,
                    domain_id: domain_id.clone(),
                    incarnation_id: owner.incarnation.clone(),
                    exited: false,
                });
            } else {
                // Joining the original local work remains valid after lease expiry.
                // This records the exit only. It cannot renew or retire the grant.
                let Some(work) = out.coordinator_work.as_mut() else {
                    return Ok(Err(Conflict));
                };
                if work.exited
                    || work.token != old.token
                    || work.domain_id != *domain_id
                    || work.incarnation_id != owner.incarnation
                {
                    return Ok(Err(Conflict));
                }
                work.exited = true;
            }
            out.version = out.version.checked_add(1).ok_or(CodecError::Bounds)?;
            (out, highwater, false)
        }
        (
            ExecutionAction::RecoverCoordinatorWork { old, domain_id, .. },
            Some(current),
            Some(index),
        ) => {
            if old.require(current, index).is_err()
                || current.anchor.expires_at > now
                || old.owner_id != owner.coordinator_id
                || old.owner_incarnation == owner.incarnation
                || current.query_tenant.is_none()
                || current.quality_parent.is_some()
                || current.recovery_drain_state != 0
            {
                return Ok(Err(Conflict));
            }
            let mut out = current.clone();
            let Some(work) = &mut out.coordinator_work else {
                return Ok(Err(Conflict));
            };
            if work.exited
                || work.token != old.token
                || work.domain_id != *domain_id
                || work.incarnation_id != old.owner_incarnation
            {
                return Ok(Err(Conflict));
            }
            if !window_proof.positively_drained() {
                return Ok(Err(Protected));
            }
            // A new fence names only this retirement. Never issue a successor lease.
            let (token, next) = highwater.issue()?;
            work.exited = true;
            out.anchor.owner_incarnation = owner.incarnation.clone();
            out.anchor.fencing_token = next;
            out.anchor.acquired_at = now;
            out.anchor.expires_at = now;
            out.retired = true;
            out.recovery_drain_state = 2;
            out.version = out.version.checked_add(1).ok_or(CodecError::Bounds)?;
            (out, token, true)
        }
        (ExecutionAction::ReplaceExpired { old, lease_millis }, Some(current), Some(index)) => {
            if old.require(current, index).is_err() || current.anchor.expires_at > now {
                return Ok(Err(Conflict));
            }
            if *lease_millis > policy.max_lease_millis {
                return Ok(Err(Capacity));
            }
            if current.coordinator_work_pending() || !window_proof.positively_drained() {
                return Ok(Err(Protected));
            }
            let (token, next) = highwater.issue()?;
            let mut out = current.clone();
            out.anchor.owner_id = owner.coordinator_id.clone();
            out.anchor.owner_incarnation = owner.incarnation.clone();
            out.anchor.fencing_token = next;
            out.anchor.acquired_at = now;
            out.anchor.expires_at = state::plus_millis(now, *lease_millis)?;
            out.version = out.version.checked_add(1).ok_or(CodecError::Bounds)?;
            out.recovery_drain_state = 1;
            (out, token, true)
        }
        (
            ExecutionAction::Yield { old } | ExecutionAction::Retire { old },
            Some(current),
            Some(index),
        ) => {
            if old.require(current, index).is_err()
                || old.owner_id != owner.coordinator_id
                || old.owner_incarnation != owner.incarnation
                || current.anchor.expires_at <= now
                || current.anchor.acquired_at > now
            {
                return Ok(Err(Conflict));
            }
            let mut out = current.clone();
            if matches!(intent.action, ExecutionAction::Retire { .. }) {
                if !window_proof.positively_drained() || current.coordinator_work_pending() {
                    return Ok(Err(Protected));
                }
                out.retired = true;
            }
            out.anchor.expires_at = now;
            out.version = out.version.checked_add(1).ok_or(CodecError::Bounds)?;
            (out, highwater, false)
        }
        _ => return Ok(Err(Conflict)),
    };
    anchor.validate_transition()?;
    Ok(Ok(ExecutionPlan {
        anchor,
        token,
        allocated,
    }))
}
