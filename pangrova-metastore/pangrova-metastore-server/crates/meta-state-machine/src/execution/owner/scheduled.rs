//! Expiry discovery is owned by execution. The journal owns the only
//! closure of verified initial frames and completion of verified CDC terminal
//! frames. Never invent a receipt, a new event, or a new owner.
use super::*;
use meta_protocol::{
    execution::{
        owner::{LeadershipTerm, ScheduledQualityCursor},
        tenant::QuerySlot,
    },
    journal::acceptance::ScheduledQualityClosure,
};
const PAGE_ROWS: usize = 16;

#[cfg(test)]
mod tests;

#[allow(clippy::too_many_arguments)]
pub(super) fn stage(
    view: &ReadView<'_>,
    hard: &crate::SelectedHardState,
    before: PersistedLogId,
    applied: PersistedLogId,
    intent: &ExecutionOwnerIntent,
    now: InstantValue,
    budget: ExecutionOwnerBudget,
    capacity: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
    batch: &mut AtomicBatch,
    advance: &impl Fn(&mut AtomicBatch) -> io::Result<()>,
) -> io::Result<TypedResponse> {
    let g = hard.generation;
    let ExecutionAction::CloseExpiredScheduledQuality {
        maintenance_epoch,
        after,
    } = &intent.action
    else {
        return Err(err("scheduled recovery action mismatch"));
    };
    let op = &intent.operation_id;
    let digest = intent.digest().map_err(err)?;
    let reject = |reason| TypedResponse::ExecutionOwnerRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: applied.index,
        reason,
    };
    let term_key = meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl
        .key(g)
        .map_err(err)?;
    let tv = need(view, Family::State, &term_key)?;
    let (tr, term) = LeadershipTerm::decode_slot(
        &tv,
        meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
    )
    .map_err(err)?;
    prior(tr, before.index)?;
    batch
        .compare(Family::State, &term_key, Some(&tv))
        .map_err(err)?;
    let Some(term) = term.filter(|t| t.held_by(&intent.owner, *maintenance_epoch, now)) else {
        return Ok(reject(Reject::PermissionDenied));
    };
    let (lo, hi) = model::expiry_range(g, now).map_err(err)?;
    let key;
    let start = if let Some(after) = after {
        if after.eligible_after > now {
            return Ok(reject(Reject::Conflict));
        }
        key = model::expiry_key(g, after.eligible_after, &after.execution_id).map_err(err)?;
        ScanStart::Exclusive(&key)
    } else {
        ScanStart::Inclusive(&lo)
    };
    let mut cursor = view
        .state_cursor(StateFamily::Auxiliary, start, Some(&hi))
        .map_err(err)?;
    let page = cursor
        .next_page(
            PAGE_ROWS.min(capacity.page_records()),
            capacity.page_bytes(),
        )
        .map_err(err)?;
    let count = page.records.len();
    if count == 0 && page.has_more {
        return Err(err("scheduled recovery scan made no progress"));
    }
    let mut next = None;
    for (position, row) in page.records.into_iter().enumerate() {
        let expiry = ExecutionExpiryIndex::decode(&row.value).map_err(err)?;
        prior(expiry.revision(), before.index)?;
        let id = &expiry.execution_id;
        if expiry.key(g).map_err(err)? != row.key || expiry.eligible_after > now {
            return Err(err("scheduled recovery expiry key mismatch"));
        }
        next = (position + 1 < count || page.has_more).then(|| ScheduledQualityCursor {
            eligible_after: expiry.eligible_after,
            execution_id: id.clone(),
        });
        let ak = state::authoritative_anchor_key(g, id).map_err(err)?;
        let av = need(view, Family::State, &ak)?;
        let (ar, anchor) = AnchorState::decode(&av).map_err(err)?;
        prior(ar, before.index)?;
        let pk = model::protection_key(g, id).map_err(err)?;
        let pv = need(view, Family::State, &pk)?;
        let (pr, protection) = ExecutionProtection::decode(&pv).map_err(err)?;
        prior(pr, before.index)?;
        expiry.require(&anchor, ar, &protection, pr).map_err(err)?;
        if anchor.coordinator_work_pending() || anchor.query_tenant.is_none() {
            continue;
        }
        let Some(candidate) = crate::source::journal::closure::verified_scheduled(
            view, hard, before, &anchor, budget, capacity, term.epoch, provider, batch,
        )?
        else {
            continue;
        };
        let retire_cdc = candidate.retire_cdc;
        if retire_cdc {
            let slots = super::super::tenant::SelectedSlots {
                view,
                generation: g,
                previous: before,
                capacity,
                budget,
            };
            if anchor.quality_parent.is_some()
                || anchor.shuffle_sealed
                || !slots.no_quality_child(id, Some(batch))?
                || !crate::source::maintenance::permits_retirement(
                    view,
                    g,
                    before.index,
                    id,
                    Some(batch),
                )?
                || !crate::source::shuffle_readers_clear(view, g, before, &anchor.anchor)?
            {
                // Do not install a closure without the matching retirement.
                return Ok(TypedResponse::ScheduledQualityScan {
                    operation_id: op.clone(),
                    intent_sha256: digest,
                    applied_revision: applied.index,
                    next,
                });
            }
        }
        let proof = windows(
            view,
            g,
            id,
            before.index,
            Some(&protection),
            budget,
            capacity,
            Some(batch),
        )?;
        if !proof.positively_drained() {
            return Err(err("expiry index contains protected scheduled execution"));
        }
        let slot = QuerySlot::for_anchor(&anchor)
            .ok_or_else(|| err("scheduled recovery without tenant"))?;
        let sk = slot.key(g).map_err(err)?;
        let sv = need(view, Family::Auxiliary, &sk)?;
        let (sr, current) = QuerySlot::decode(&sv).map_err(err)?;
        prior(sr, before.index)?;
        if slot != current {
            return Err(err("scheduled recovery tenant slot mismatch"));
        }
        let ok = state::authoritative_owner_index_key(
            g,
            &anchor.anchor.owner_id,
            &anchor.anchor.owner_incarnation,
            id,
        )
        .map_err(err)?;
        let ov = need(view, Family::Auxiliary, &ok)?;
        let (ir, index) = OwnerIndex::decode(&ov).map_err(err)?;
        if ir != ar || index.version != anchor.version || index.token != anchor.anchor.fencing_token
        {
            return Err(err("scheduled recovery execution owner mismatch"));
        }
        for (family, key, value) in [
            (Family::State, &ak, &av),
            (Family::State, &pk, &pv),
            (Family::Auxiliary, &row.key, &row.value),
            (Family::Auxiliary, &sk, &sv),
            (Family::Auxiliary, &ok, &ov),
        ] {
            batch.compare(family, key, Some(value)).map_err(err)?;
        }
        let rb_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
        let rb_raw = need(view, Family::State, &rb_key)?;
        let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
        prior(rr, before.index)?;
        let proof = ScheduledQualityClosure {
            operation_id: op.clone(),
            intent_sha256: digest,
            original_epoch: candidate.original_epoch,
            maintenance_revision: tr,
            maintenance: term,
            anchor_expiry: anchor.anchor.expires_at,
            observed_at: now,
            applied,
        };
        let mut pair = candidate.close(g, view, proof, budget, rb, batch)?;
        let receipt = ExecutionOwnerReceipt {
            operation_id: op.clone(),
            intent_sha256: digest,
            absolute_deadline: intent.absolute_deadline,
            applied_revision: applied.index,
            owner: intent.owner.clone(),
            outcome: ExecutionOwnerOutcome::ScheduledQuality {
                closed: Some(pair.identity.clone()),
                next,
            },
        };
        let Some((balance, encoded)) = pair
            .receipts
            .admit_receipt(
                EXECUTION_OWNER_SCOPE,
                &OperationReceipt::ExecutionOwner(receipt.clone()),
            )
            .map_err(err)?
        else {
            return Ok(reject(Reject::Capacity));
        };
        let rk = state::receipt_key(g, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
        batch
            .compare(Family::State, &rb_key, Some(&rb_raw))
            .map_err(err)?;
        batch.compare(Family::Auxiliary, &rk, None).map_err(err)?;
        batch
            .put(
                Family::State,
                &rb_key,
                &balance.encode(applied.index).map_err(err)?,
            )
            .map_err(err)?;
        batch.put(Family::Auxiliary, &rk, &encoded).map_err(err)?;
        if retire_cdc {
            // Retain the historical fence. No process inherits a lease or a right
            // to replay the offset. Release only the matching slot and expiry.
            let mut retired = anchor;
            retired.retired = true;
            retired.version = retired
                .version
                .checked_add(1)
                .ok_or_else(|| err("CDC anchor overflow"))?;
            let next_anchor = retired.encode(applied.index).map_err(err)?;
            let next_owner = OwnerIndex {
                token: index.token,
                version: retired.version,
            }
            .encode(applied.index)
            .map_err(err)?;
            let old = sum(
                sum(byte_count(&ak, &av)?, byte_count(&ok, &ov)?)?,
                sum(byte_count(&sk, &sv)?, byte_count(&row.key, &row.value)?)?,
            )?;
            let new = sum(
                byte_count(&ak, &next_anchor)?,
                byte_count(&ok, &next_owner)?,
            )?;
            pair.budget = pair
                .budget
                .replace_occupancy(old, new, false, false)
                .map_err(err)?
                .ok_or_else(|| err("CDC retirement exceeds execution budget"))?;
            batch.put(Family::State, &ak, &next_anchor).map_err(err)?;
            batch
                .put(Family::Auxiliary, &ok, &next_owner)
                .map_err(err)?;
            batch.delete(Family::Auxiliary, &sk).map_err(err)?;
            batch.delete(Family::Auxiliary, &row.key).map_err(err)?;
        }
        batch
            .put(
                Family::State,
                &model::budget_key(g).map_err(err)?,
                &pair.budget.encode(applied.index).map_err(err)?,
            )
            .map_err(err)?;
        pair.stage(batch)?;
        advance(batch)?;
        return Ok(TypedResponse::ExecutionOwner(receipt));
    }
    // A scan with no closure is only a cursor observation. It never consumes
    // a hot receipt or advances the execution clock.
    Ok(TypedResponse::ScheduledQualityScan {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: applied.index,
        next,
    })
}
