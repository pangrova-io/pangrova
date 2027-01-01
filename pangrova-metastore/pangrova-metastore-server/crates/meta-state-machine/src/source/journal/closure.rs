//! Resolve only the exact verified transfer of an expired scheduled execution.
//! Never synthesize an accepted event or erase the physical custody chain.
use super::*;
use crate::preimage::need;
use meta_protocol::{
    execution::owner::ClosedScheduledQuality,
    source::{input::FrameTransferPhase, query},
    state::AnchorState,
};

pub(crate) struct VerifiedReservation {
    key: Vec<u8>,
    raw: Vec<u8>,
    revision: u64,
    record: QueryJournalRecord,
    terminal: Option<(
        meta_protocol::journal::provider::QueryJournalProviderPolicy,
        OriginalQueryAdmission,
        journal::VerifiedWriteCommit,
    )>,
    pub original_epoch: i64,
}

/// Selection remains bounded to one verified event of one expired anchor.
/// This deliberately reads historical admission evidence, not a fresh grant.
#[allow(clippy::too_many_arguments)]
pub(crate) fn verified_scheduled(
    view: &ReadView<'_>,
    hard: &crate::SelectedHardState,
    before: PersistedLogId,
    anchor: &AnchorState,
    budget: ExecutionOwnerBudget,
    capacity: CommittedCapacity,
    successor: i64,
    crypto: &rustls::crypto::CryptoProvider,
    batch: &mut AtomicBatch,
) -> io::Result<Option<VerifiedReservation>> {
    let g = hard.generation;
    let max = budget.max_journal_event_bytes;
    let id = &anchor.anchor.execution_id;
    let key = journal::query_acceptance_key(g, id).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(None);
    };
    let (revision, record) = QueryJournalRecord::decode(&raw, max).map_err(err)?;
    prior(revision, before.index)?;
    record.require_at(before).map_err(err)?;
    if record.query_id() != id {
        return Err(err("scheduled recovery primary key mismatch"));
    }
    if anchor.coordinator_work_pending() || anchor.retired || anchor.recovery_drain_state != 0 {
        return Ok(None);
    }
    let (owner, tenant, event, target, transfer, commit) = match &record {
        QueryJournalRecord::Pending(p)
            if anchor.coordinator_work.is_none()
                && p.draft.assignment_statement_sha256.is_none() =>
        {
            (
                &p.draft.owner,
                &p.draft.subject.tenant,
                p.draft.event_id,
                &p.draft.target,
                &p.transfer,
                None,
            )
        }
        QueryJournalRecord::Accepted {
            value,
            write_commit: Some(link),
            terminal_transfer: Some(t),
            terminal_proof: None,
            ..
        } if anchor.coordinator_work.as_ref().is_some_and(|w| w.exited)
            && value.terminal.is_none()
            && t.draft.owner == value.original_owner
            && t.draft.state == journal::TerminalQueryState::Finished =>
        {
            (
                &t.draft.owner,
                &value.subject.tenant,
                t.draft.event_id,
                &t.draft.target,
                &t.transfer,
                Some(link),
            )
        }
        _ => return Ok(None),
    };
    let FrameTransferPhase::Verified {
        revision: object, ..
    } = &transfer.phase
    else {
        return Ok(None);
    };
    require_journal_owner(
        owner,
        &anchor.anchor,
        anchor.coordinator_work.as_ref(),
        false,
    )?;
    if anchor.query_tenant.as_ref() != Some(tenant) {
        return Err(err("scheduled recovery anchor tenant mismatch"));
    }
    let ak = query::admission_key(g, id.as_bytes()).map_err(err)?;
    let av = need(view, Family::State, &ak)?;
    let (ar, admission) = OriginalQueryAdmission::decode(&av).map_err(err)?;
    prior(ar, before.index)?;
    record.require_original_admission(&admission).map_err(err)?;
    if commit.is_some() && !matches!(admission.origin, query::QueryOrigin::ScheduledCdc(_)) {
        return Ok(None);
    }
    let Some((epoch, _, _)) = admission.origin.maintenance_term() else {
        return Ok(None);
    };
    if epoch >= successor
        || !crate::task::window::execution_drained(
            view,
            g,
            id,
            before.index,
            capacity,
            budget.bytes,
        )?
    {
        return Ok(None);
    }
    if ar >= transfer.reserved_at.index {
        return Err(err("scheduled recovery admission order mismatch"));
    }
    let pk = query_journal_provider_key(g).map_err(err)?;
    let pv = need(view, Family::State, &pk)?;
    let (pr, provider) = QueryJournalProviderAuthority::decode(&pv).map_err(err)?;
    prior(pr, before.index)?;
    provider.verify_selected(crypto).map_err(err)?;
    if provider.policy.maximum_event_bytes != max {
        return Err(err("journal recovery policy mismatch"));
    }
    provider
        .policy
        .require_revision(id, event, target, object)
        .map_err(err)?;
    let terminal = if let Some(link) = commit {
        let mut selected =
            Selected::at_prior_committed(view, g, before, hard.membership.clone(), capacity);
        let Some(receipt) = super::write::selected_commit(&mut selected, link)? else {
            return Ok(None);
        };
        if selected.exhausted {
            return Ok(None);
        }
        selected.compare(batch)?;
        Some((provider.policy, admission, receipt))
    } else {
        None
    };
    batch.compare(Family::State, &ak, Some(&av)).map_err(err)?;
    batch.compare(Family::State, &pk, Some(&pv)).map_err(err)?;
    Ok(Some(VerifiedReservation {
        key,
        raw,
        revision,
        record,
        terminal,
        original_epoch: epoch,
    }))
}

pub(crate) struct ClosedPair {
    key: Vec<u8>,
    primary: Vec<u8>,
    index_key: Vec<u8>,
    index: Vec<u8>,
    pub identity: ClosedScheduledQuality,
    pub budget: ExecutionOwnerBudget,
    pub receipts: ReceiptBudget,
}
impl ClosedPair {
    pub fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        batch
            .put(Family::State, &self.key, &self.primary)
            .map_err(err)?;
        batch
            .put(Family::Auxiliary, &self.index_key, &self.index)
            .map_err(err)
    }
}

impl VerifiedReservation {
    pub fn close(
        self,
        g: u64,
        view: &ReadView<'_>,
        proof: journal::ScheduledQualityClosure,
        budget: ExecutionOwnerBudget,
        receipts: ReceiptBudget,
        batch: &mut AtomicBatch,
    ) -> io::Result<ClosedPair> {
        let max = budget.max_journal_event_bytes;
        let applied = proof.applied.index;
        let index = QueryJournalIdempotency::for_record(&self.record, max).map_err(err)?;
        let index_key =
            journal::query_idempotency_key(g, &index.principal, index.idempotency_key_sha256)
                .map_err(err)?;
        let index_raw = need(view, Family::Auxiliary, &index_key)?;
        if index.encode(self.revision).map_err(err)? != index_raw {
            return Err(err("scheduled recovery primary/index mismatch"));
        }
        let occupancy = JournalPairOccupancy::for_record(
            g,
            &self.record,
            self.revision,
            &index,
            self.revision,
            max,
        )
        .map_err(err)?;
        let (count, bytes) = QueryJournalReceipt::future_receipt_reserve(
            &self.record,
            receipts.max_receipt_payload as usize,
        )
        .map_err(err)?;
        let (event_id, draft_sha256) = self
            .record
            .selected_transfer(self.terminal.is_some(), max)
            .map_err(err)?;
        let identity = ClosedScheduledQuality {
            execution_id: index.query_id.clone(),
            event_id,
            draft_sha256,
            verified_revision: self.revision,
        };
        let next = match self.terminal {
            Some((policy, admission, receipt)) => self
                .record
                .recover_verified_cdc(&policy, &admission, &receipt, &proof)
                .map_err(err)?,
            None => {
                let QueryJournalRecord::Pending(original) = self.record else {
                    return Err(err("scheduled closure without pending record"));
                };
                QueryJournalRecord::Closed { original, proof }
            }
        };
        if next.future_receipt_count() != 0 {
            return Err(err("scheduled closure left outstanding receipts"));
        }
        let next_index = QueryJournalIdempotency::for_record(&next, max).map_err(err)?;
        let next_occupancy =
            JournalPairOccupancy::for_record(g, &next, applied, &next_index, applied, max)
                .map_err(err)?;
        let budget = budget
            .replace_journal_pair(Some(occupancy), Some(next_occupancy))
            .map_err(err)?
            .ok_or_else(|| err("scheduled closure exceeded reserved journal occupancy"))?;
        // Only this exact verified event owns these future slots.
        // The caller admits the recovery receipt against the resulting balance.
        let receipts = ReceiptBudget {
            reserved_count: receipts
                .reserved_count
                .checked_sub(count)
                .ok_or_else(|| err("missing scheduled receipt slots"))?,
            reserved_bytes: receipts
                .reserved_bytes
                .checked_sub(bytes)
                .ok_or_else(|| err("missing scheduled receipt bytes"))?,
            ..receipts
        };
        receipts.validate().map_err(err)?;
        batch
            .compare(Family::State, &self.key, Some(&self.raw))
            .map_err(err)?;
        batch
            .compare(Family::Auxiliary, &index_key, Some(&index_raw))
            .map_err(err)?;
        Ok(ClosedPair {
            key: self.key,
            primary: next.encode(applied, max).map_err(err)?,
            index_key,
            index: next_index.encode(applied).map_err(err)?,
            identity,
            budget,
            receipts,
        })
    }
}
