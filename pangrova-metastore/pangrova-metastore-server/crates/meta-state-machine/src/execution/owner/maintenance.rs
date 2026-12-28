//! Only the authenticated, pinned execution apply plan may change either leadership slot.
//! The singleton slot, clock and exact original receipt share one atomic batch.
use super::*;
use model::LeadershipTerm;

fn plan(
    current: Option<LeadershipTerm>,
    intent: &ExecutionOwnerIntent,
    revision: u64,
    now: InstantValue,
    member_expiry: InstantValue,
    max_millis: i64,
) -> Result<LeadershipTerm, Reject> {
    if now >= intent.absolute_deadline || now >= member_expiry {
        return Err(Reject::Conflict);
    }
    let expiry = |lease: i64| {
        if lease <= 0 || lease > max_millis {
            return Err(Reject::Conflict);
        }
        Ok(state::plus_millis(now, lease)
            .map_err(|_| Reject::Capacity)?
            .min(member_expiry))
    };
    match &intent.action {
        ExecutionAction::AcquireLeadership {
            purpose,
            lease_millis,
        } => {
            if current.is_some_and(|v| !v.released && v.expires_at > now) {
                return Err(Reject::Conflict);
            }
            Ok(LeadershipTerm {
                purpose: *purpose,
                holder: intent.owner.clone(),
                epoch: i64::try_from(revision).map_err(|_| Reject::Capacity)?,
                acquired_at: now,
                expires_at: expiry(*lease_millis)?,
                released: false,
            })
        }
        ExecutionAction::RenewLeadership {
            epoch,
            lease_millis,
            ..
        } => {
            let mut term = current
                .filter(|v| v.held_by(&intent.owner, *epoch, now))
                .ok_or(Reject::Conflict)?;
            let until = expiry(*lease_millis)?;
            if until < term.expires_at {
                return Err(Reject::Conflict);
            }
            term.expires_at = until;
            Ok(term)
        }
        ExecutionAction::ReleaseLeadership { epoch, .. } => {
            let mut term = current
                .filter(|v| v.held_by(&intent.owner, *epoch, now))
                .ok_or(Reject::Conflict)?;
            term.released = true;
            Ok(term)
        }
        _ => Err(Reject::Conflict),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stage(
    view: &ReadView<'_>,
    g: u64,
    prev: u64,
    revision: u64,
    intent: &ExecutionOwnerIntent,
    now: InstantValue,
    member_expiry: InstantValue,
    max_millis: i64,
    batch: &mut AtomicBatch,
    advance: &impl Fn(&mut AtomicBatch) -> io::Result<()>,
) -> io::Result<TypedResponse> {
    let scope = EXECUTION_OWNER_SCOPE;
    let purpose = intent
        .action
        .leadership_purpose()
        .ok_or_else(|| err("leadership intent missing purpose"))?;
    let key = purpose.key(g).map_err(err)?;
    let raw = need(view, Family::State, &key)?;
    let (last, current) = LeadershipTerm::decode_slot(&raw, purpose).map_err(err)?;
    prior(last, prev)?;
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    let digest = intent.digest().map_err(err)?;
    let term = match plan(current, intent, revision, now, member_expiry, max_millis) {
        Ok(term) => term,
        Err(reason) => {
            advance(batch)?;
            return Ok(TypedResponse::ExecutionOwnerRejected {
                operation_id: intent.operation_id.clone(),
                intent_sha256: digest,
                applied_revision: revision,
                reason,
            });
        }
    };
    let next = term.encode(revision).map_err(err)?;
    let receipt = ExecutionOwnerReceipt {
        operation_id: intent.operation_id.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        owner: intent.owner.clone(),
        outcome: ExecutionOwnerOutcome::Leadership { term },
    };
    let budget_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let before = need(view, Family::State, &budget_key)?;
    let (revision_before, budget) = ReceiptBudget::decode(&before).map_err(err)?;
    prior(revision_before, prev)?;
    let op = OperationReceipt::ExecutionOwner(receipt.clone());
    let Some((after, encoded)) = budget.admit_receipt(scope, &op).map_err(err)? else {
        advance(batch)?;
        return Ok(TypedResponse::NotAdmitted {
            operation_id: intent.operation_id.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    let receipt_key = state::receipt_key(g, scope, &intent.operation_id).map_err(err)?;
    batch
        .compare(Family::State, &budget_key, Some(&before))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    batch.put(Family::State, &key, &next).map_err(err)?;
    batch
        .put(
            Family::State,
            &budget_key,
            &after.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &encoded)
        .map_err(err)?;
    advance(batch)?;
    Ok(TypedResponse::ExecutionOwner(receipt))
}
