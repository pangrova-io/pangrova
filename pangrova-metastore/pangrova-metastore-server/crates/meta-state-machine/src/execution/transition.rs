//! Pure execution owner transitions over a verified roster and read-window proof.
//! The parent selects the records and stages the resulting batch.

use meta_protocol::{
    command::{AnchorReceipt, InstantValue},
    execution::owner::{
        require_scope, ExecutionAction, ExecutionOwnerBudget, ExecutionOwnerIntent,
        ExecutionOwnerOutcome, ExecutionOwnerReceipt, ExecutionOwnerRejection,
        ExecutionTokenHighwater, WindowProof,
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
        old.encode(1)?;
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
            | ExecutionAction::AcquireTenant { lease_millis, .. },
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
            (
                AnchorState {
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
                        ExecutionAction::AcquireTenant { tenant_id, .. } => Some(tenant_id.clone()),
                        _ => None,
                    },
                    coordinator_work_token: None,
                    coordinator_work_identity: None,
                    coordinator_work_exited: false,
                    quality_parent: None,
                },
                token,
                true,
            )
        }
        (ExecutionAction::ReplaceExpired { old, lease_millis }, Some(current), Some(index)) => {
            if old.require(current, index).is_err() || current.anchor.expires_at > now {
                return Ok(Err(Conflict));
            }
            if *lease_millis > policy.max_lease_millis {
                return Ok(Err(Capacity));
            }
            if current.coordinator_work_token.is_some() && !current.coordinator_work_exited
                || !window_proof.positively_drained()
            {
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
                if !window_proof.positively_drained()
                    || current.coordinator_work_token.is_some() && !current.coordinator_work_exited
                {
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
    anchor.encode(1)?;
    Ok(Ok(ExecutionPlan {
        anchor,
        token,
        allocated,
    }))
}
