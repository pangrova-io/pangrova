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

pub(in crate::source) fn committed(
    selected: &mut Selected<'_, '_>,
    execution: &str,
) -> io::Result<Option<journal::JournalWriteCommit>> {
    let max = meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((_, record)) = selected_record(selected, execution, max)? else {
        return Ok(None);
    };
    let Some(link) = record.write_commit() else {
        return Ok(None);
    };
    Ok(selected_commit(selected, link)?.map(|_| link.clone()))
}

/// Reopens the original authorized SQL proposal and exact committed SourceAuthority receipt on this view.
pub(in crate::source) fn committed_proof(selected:&mut Selected<'_, '_>,execution:&str)
    ->io::Result<Option<journal::VerifiedWriteCommit>> {
    let max=meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((_,record))=selected_record(selected,execution,max)? else{return Ok(None)};
    let Some(link)=record.write_commit() else{return Ok(None)};
    selected_commit(selected,link)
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
    let verified = link.require_receipt(&receipt).map_err(err)?;
    if let Some(original) = link.paimon_publication() {
        let key = original.key(g).map_err(err)?;
        let Some((revision, SourceCell::PaimonPublication(row))) = selected.table_cell(key)? else {
            return Ok(None);
        };
        if revision != link.committed_at.index || &row.original != original {
            return Err(err("Paimon publication differs from its original journal commit"));
        }
    }
    if let Some(original) = link.lance_publication() {
        let key = original.key(g).map_err(err)?;
        let Some((revision, SourceCell::LancePublication(row))) = selected.table_cell(key)? else {
            return Ok(None);
        };
        if revision != link.committed_at.index {
            return Err(err("Lance publication outside the original journal commit"));
        }
        link.require_lance_pair(&row).map_err(err)?;
        if !apply::lance_ordinary_slot::retained_winners(selected, &row)? {
            return Ok(None);
        }
    }
    Ok(Some(verified))
}

/// A live statement alone cannot authorize external metadata generation. The
/// original redo must be durably verified and the candidate must not yet exist.
pub(in crate::source) fn has_redo(
    selected: &mut Selected<'_, '_>,
    query: &meta_protocol::source::quality::WriteQualityQuery,
) -> io::Result<bool> {
    Ok(original_redo(selected,query)?.is_some())
}

/// Return the exact authenticated frame, never caller-provided identity or latest object.
pub(in crate::source) fn original_redo(
    selected:&mut Selected<'_,'_>,query:&meta_protocol::source::quality::WriteQualityQuery,
)->io::Result<Option<(meta_protocol::object::ImmutableObjectRef,PersistedLogId,[u8;16])>>{
    let max=meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((_,QueryJournalRecord::Accepted{value,custody,write_commit:None,terminal_transfer:None,..}))=selected_record(selected,&query.owner.execution_id,max)? else{return Ok(None);};
    let [redo]=custody.frames() else{return Ok(None);};
    if value.terminal.is_some() || value.subject.principal!=query.scope.principal||value.subject.tenant!=query.scope.target.tenant
       || redo.draft.owner!=query.owner||redo.draft.acceptance_sha256!=query.acceptance_sha256||redo.draft.commit_fingerprint!=query.commit_fingerprint
       || redo.draft.source_intent_sha256.is_some()||selected.exhausted{return Ok(None);}
    Ok(redo.committed().map_err(err)?.map(|(object,history)|(object,history.committed_at,redo.draft.event_id)))
}

/// A stage and a completed execution window are not a publication claim.
/// The digest must belong to the one acknowledged redo of the original CDC owner.
pub(in crate::source) fn pending_event(
    selected: &mut Selected<'_, '_>,
    execution: &str,
    fingerprint: [u8;32],
) -> io::Result<bool> {
    let max = meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((_, QueryJournalRecord::Accepted {
        value, custody, write_commit: None, terminal_transfer: None, ..
    })) = selected_record(selected, execution, max)? else {
        return Ok(false);
    };
    let [redo] = custody.frames() else {return Ok(false)};
    Ok(value.terminal.is_none()
        && redo.draft.owner == value.original_owner
        && redo.draft.acceptance_sha256 == value.accepted.acceptance_sha256
        && redo.draft.commit_fingerprint == fingerprint
        && redo.draft.source_intent_sha256.is_none()
        && redo.committed().map_err(err)?.is_some()
        && !selected.exhausted)
}
