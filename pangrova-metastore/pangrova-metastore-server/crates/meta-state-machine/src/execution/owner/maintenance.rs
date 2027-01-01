//! Leadership terms, expired predecessors, the clock and exact original
//! receipt are committed by one authenticated execution apply plan.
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
    // A Coordinator may own several maintenance attempts. Never allow a
    // different attempt under the same process fence to renew or release.
    if !matches!(intent.action, ExecutionAction::AcquireLeadership { .. })
        && current.as_ref().map(|term| term.purpose) != intent.action.leadership_purpose()
    {
        return Err(Reject::Conflict);
    }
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

/// Only a new table blocked by quota needs to look for abandoned terms.
/// Bound the scan by the charged roster. Keep removals tentative until the
/// replacement and its operation receipt have both been admitted.
#[allow(clippy::too_many_arguments)]
fn reclaim_expired(
    view: &ReadView<'_>,
    g: u64,
    prev: u64,
    now: InstantValue,
    capacity: CommittedCapacity,
    mut budget: ExecutionOwnerBudget,
    cost: u64,
    expired: &mut Vec<meta_storage::ScanRecord>,
) -> io::Result<Option<ExecutionOwnerBudget>> {
    let prefix = state::generation_prefix(g).map_err(err)?;
    let (lo, hi) = model::LeadershipPurpose::table_range(g).map_err(err)?;
    let mut rows = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut remaining = budget.table_terms;
    loop {
        let page = rows
            .next_page(capacity.page_records(), capacity.page_bytes())
            .map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("table term range made no progress"));
        }
        for row in page.records {
            remaining = remaining
                .checked_sub(1)
                .ok_or_else(|| err("unaccounted table term"))?;
            let relative = row
                .key
                .strip_prefix(prefix.as_slice())
                .ok_or_else(|| err("wrong table term generation"))?;
            let record =
                model::validate_relative_record(false, relative, &row.value).map_err(err)?;
            prior(record.revision, prev)?;
            let model::ExecutionRelativeValue::Leadership(_, Some(term)) = record.value else {
                return Err(err("invalid table term record"));
            };
            if term.expires_at > now {
                continue;
            }
            let bytes = (row.key.len() + row.value.len()) as u64;
            budget = budget
                .replace_table_term(bytes, 0)
                .map_err(err)?
                .ok_or_else(|| err("invalid expired term charge"))?;
            expired.push(row);
            if let Some(next) = budget.replace_table_term(0, cost).map_err(err)? {
                return Ok(Some(next));
            }
        }
        if !page.has_more {
            return if remaining == 0 {
                Ok(None)
            } else {
                Err(err("missing table term"))
            };
        }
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
    owner_budget: ExecutionOwnerBudget,
    capacity: CommittedCapacity,
    batch: &mut AtomicBatch,
    advance: &impl Fn(&mut AtomicBatch) -> io::Result<()>,
) -> io::Result<TypedResponse> {
    let scope = EXECUTION_OWNER_SCOPE;
    let purpose = intent
        .action
        .leadership_purpose()
        .ok_or_else(|| err("leadership intent missing purpose"))?;
    let key = purpose.key(g).map_err(err)?;
    let raw = view.read(Family::State, &key).map_err(err)?;
    let current = match &raw {
        Some(bytes) => {
            let (last, term) = LeadershipTerm::decode_slot(bytes, purpose).map_err(err)?;
            prior(last, prev)?;
            term
        }
        None if purpose.table().is_some() => None,
        None => return Err(err("missing singleton leadership slot")),
    };
    batch
        .compare(Family::State, &key, raw.as_deref())
        .map_err(err)?;
    let digest = intent.digest().map_err(err)?;
    let term = match plan(
        current,
        intent,
        revision,
        now,
        member_expiry,
        owner_budget.max_lease_millis,
    ) {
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
    let remove = purpose.table().is_some() && term.released;
    let next = term.encode(revision).map_err(err)?;
    // The acquisition epoch is the committed log index. A released table
    // slot can be reclaimed without making an earlier epoch reusable.
    let mut expired = Vec::new();
    let updated = if purpose.table().is_some() {
        let occupied = |bytes: &[u8]| (key.len() + bytes.len()) as u64;
        let old_cost = raw.as_deref().map_or(0, occupied);
        let next_cost = if remove { 0 } else { occupied(&next) };
        let mut charged = owner_budget
            .replace_table_term(old_cost, next_cost)
            .map_err(err)?;
        if charged.is_none() && raw.is_none() {
            charged = reclaim_expired(
                view,
                g,
                prev,
                now,
                capacity,
                owner_budget,
                next_cost,
                &mut expired,
            )?;
        }
        let Some(charged) = charged else {
            advance(batch)?;
            return Ok(TypedResponse::ExecutionOwnerRejected {
                operation_id: intent.operation_id.clone(),
                intent_sha256: digest,
                applied_revision: revision,
                reason: Reject::Capacity,
            });
        };
        Some(charged)
    } else {
        None
    };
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
    for row in expired {
        batch
            .compare(Family::State, &row.key, Some(&row.value))
            .map_err(err)?;
        batch.delete(Family::State, &row.key).map_err(err)?;
    }
    if let Some(charged) = updated {
        batch
            .put(
                Family::State,
                &model::budget_key(g).map_err(err)?,
                &charged.encode(revision).map_err(err)?,
            )
            .map_err(err)?;
    }
    if remove {
        batch.delete(Family::State, &key).map_err(err)?;
    } else {
        batch.put(Family::State, &key, &next).map_err(err)?;
    }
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
