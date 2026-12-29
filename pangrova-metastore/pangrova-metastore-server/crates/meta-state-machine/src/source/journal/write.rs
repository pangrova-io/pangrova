// SPDX-License-Identifier: Apache-2.0
//! A successful guarded table CAS and its execution mapping are one batch.
//! The execution owner accounts the journal pair. The source owner accounts
//! the catalog mutation and single original receipt.
use super::*;

pub(in crate::source) struct WriteCommitPlan {
    max: u64,
    primary: (Vec<u8>, Vec<u8>),
    index: (Vec<u8>, Vec<u8>),
    budget: (Vec<u8>, Vec<u8>),
}

impl WriteCommitPlan {
    pub(in crate::source) fn references(&self) -> io::Result<journal::WriteReferences> {
        let (_, record) = QueryJournalRecord::decode(&self.primary.1, self.max).map_err(err)?;
        record
            .write_references(self.max)
            .map_err(err)?
            .ok_or_else(|| err("missing original commit proof"))
    }
    pub(in crate::source) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (family, (key, value)) in [
            (Family::State, self.primary),
            (Family::Auxiliary, self.index),
            (Family::State, self.budget),
        ] {
            batch.put(family, &key, &value).map_err(err)?;
        }
        Ok(())
    }
}

pub(in crate::source) fn plan_commit(
    selected: &mut Selected<'_, '_>,
    execution: &str,
    cmd: &SourceAuthorityCommand,
    receipt: &SourceAuthorityReceipt,
    applied: PersistedLogId,
) -> io::Result<Option<WriteCommitPlan>> {
    let g = selected.generation;
    let budget_key = owner::budget_key(g).map_err(err)?;
    let Some(raw) = selected.get(budget_key.clone())? else {
        return Ok(None);
    };
    let (br, budget) = ExecutionOwnerBudget::decode(&raw).map_err(err)?;
    prior(br, selected.previous)?;
    let max = budget.max_journal_event_bytes;
    let Some((pr, record)) = selected_record(selected, execution, max)? else {
        return Ok(None);
    };
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let Some((ir, index)) = selected_index(
        selected,
        &expected.principal,
        expected.idempotency_key_sha256,
    )?
    else {
        return Ok(None);
    };
    if selected.exhausted || pr != ir || index != expected {
        return Ok(None);
    }
    let Ok(next) = record.bind_write_commit(cmd, receipt, applied, max) else {
        return Ok(None);
    };
    let revision = applied.index;
    let before = JournalPairOccupancy::for_record(g, &record, pr, &index, ir, max).map_err(err)?;
    let after =
        JournalPairOccupancy::for_record(g, &next, revision, &index, revision, max).map_err(err)?;
    let Some(budget) = budget
        .replace_journal_pair(Some(before), Some(after))
        .map_err(err)?
    else {
        return Ok(None);
    };
    Ok(Some(WriteCommitPlan {
        max,
        primary: (
            journal::query_acceptance_key(g, execution).map_err(err)?,
            next.encode(revision, max).map_err(err)?,
        ),
        index: (
            journal::query_idempotency_key(g, &expected.principal, expected.idempotency_key_sha256)
                .map_err(err)?,
            index.encode(revision).map_err(err)?,
        ),
        budget: (budget_key, budget.encode(revision).map_err(err)?),
    }))
}

pub(super) fn selected_commit(
    selected: &mut Selected<'_, '_>,
    link: &journal::JournalWriteCommit,
) -> io::Result<Option<journal::VerifiedWriteCommit>> {
    let g = selected.generation;
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let Some(raw) = selected.get(state::receipt_budget_key(g, scope).map_err(err)?)? else {
        return Ok(None);
    };
    let (br, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    prior(br, selected.previous)?;
    let key = state::receipt_key(g, scope, link.operation()).map_err(err)?;
    let Some(raw) = selected.get_family(Family::Auxiliary, key)? else {
        return Ok(None);
    };
    let receipt =
        SourceAuthorityReceipt::decode(&raw, budget.max_receipt_payload as usize).map_err(err)?;
    link.require_receipt(&receipt).map(Some).map_err(err)
}
