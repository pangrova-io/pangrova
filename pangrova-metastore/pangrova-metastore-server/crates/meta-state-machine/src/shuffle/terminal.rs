//! Narrow history proof for the terminal leg of an adopted read.
//! No caller-supplied roster or scope can stand in for the retained roots.
use super::*;
use meta_protocol::{
    journal::acceptance::QueryJournalRecord,
    shuffle::ledger::{CLEANED, CLEANING},
    source::{
        publication::DdlExecutionOwner,
        query::{admission_key, OriginalQueryAdmission, QueryOrigin},
        subject::source_subject_key,
    },
    task::window::{
        execution_roots_range, task_window_root_key, TaskWindowRoot, SHUFFLE_WINDOW_PREFIX,
    },
};
use meta_storage::{ScanStart, StateFamily};

fn matches_owner(actual: &Owner, expected: &DdlExecutionOwner) -> bool {
    actual.query == expected.execution_id
        && actual.id == expected.owner_id
        && actual.incarnation == expected.owner_incarnation
        && u64::try_from(expected.fence) == Ok(actual.token)
}

/// Match a successor on live reserve/transfer or on recovery of the original
/// journal. A not-yet-reserved successor may have an in-flight window at a
/// snapshot cut. That cut is never sufficient to start the terminal transfer.
pub fn require_shuffle_journal(
    view: &ReadView<'_>,
    g: u64,
    before: PersistedLogId,
    anchor: &AnchorState,
    record: &QueryJournalRecord,
    reserve: Option<&DdlExecutionOwner>,
    mut get: impl FnMut(Vec<u8>) -> io::Result<Option<Vec<u8>>>,
) -> io::Result<bool> {
    let QueryJournalRecord::Accepted {
        value,
        custody,
        write_commit: None,
        ..
    } = record
    else {
        return Ok(false);
    };
    let old = &value.original_owner;
    let id = &old.execution_id;
    let current = &anchor.anchor;
    // Selection precedes receipt lookup. Keep exact receipt reads available,
    // but never replace an already selected or committed terminal signer.
    let recorded = record.shuffle_successor();
    let successor = recorded.or(reserve);
    if (record.active_accepted().is_none() && recorded.is_none())
        || !custody.frames().is_empty()
        || !value.explicit_key
        || value.assignment_statement_sha256.is_some()
        || current.execution_id != *id
        || current.fencing_token <= old.fence
        || anchor.query_tenant.as_ref() != Some(&value.subject.tenant)
        || anchor.quality_parent.is_some()
        || anchor.coordinator_work_pending()
        || (!record.terminal() && (anchor.retired || anchor.recovery_drain_state != 1))
        || (successor.is_some() && !anchor.shuffle_sealed)
    {
        return Ok(false);
    }
    if let Some(v) = successor {
        if v.execution_id != *id
            || v.fence <= old.fence
            || v.fence > current.fencing_token
            || (!record.terminal() && v.fence != current.fencing_token)
            || (v.fence == current.fencing_token
                && (v.owner_id != current.owner_id
                    || v.owner_incarnation != current.owner_incarnation))
            || reserve.is_some_and(|owner| owner != v)
        {
            return Ok(false);
        }
    }
    let Some(raw) = get(admission_key(g, id.as_bytes()).map_err(err)?)? else {
        return Ok(false);
    };
    let (cut, admission) = OriginalQueryAdmission::decode(&raw).map_err(err)?;
    prior(cut, before.index)?;
    if admission.origin != QueryOrigin::Ordinary
        || record.require_original_admission(&admission).is_err()
        || get(source_subject_key(g, id.as_bytes()).map_err(err)?)?.is_some()
    {
        return Ok(false);
    }
    let mut row = |key: Key<'_>| -> io::Result<Option<Row>> {
        let k = key.encode(g).map_err(err)?;
        let Some(raw) = get(k.clone())? else {
            return Ok(None);
        };
        let value = validate_relative_record(false, &k[9..], &raw).map_err(err)?;
        prior(value.revision, before.index)?;
        Ok(Some(value.row))
    };
    let Some(Row::Proof(p, _)) = row(Key::Proof(id))? else {
        return Ok(false);
    };
    let Some(Row::Scope(scope, _)) = row(Key::Scope(id))? else {
        return Ok(false);
    };
    let Some(Row::Book(book)) = row(Key::Book(id))? else {
        return Ok(false);
    };
    let current_owner = |owner: &Owner| {
        owner.query == *id
            && owner.id == current.owner_id
            && owner.incarnation == current.owner_incarnation
            && u64::try_from(current.fencing_token) == Ok(owner.token)
    };
    let authorized = |owner: &Owner| {
        matches_owner(owner, old)
            || match successor {
                Some(v) => matches_owner(owner, v),
                None => current_owner(owner),
            }
    };
    // A subsequent cleanup can take custody of the scope (modes 2 and 9).
    // It cannot replace the historical proof signer or start a transfer.
    let later_cleanup = record.terminal()
        && matches!(book.phase, CLEANING | CLEANED)
        && current_owner(&scope)
        && successor.is_some_and(|v| v.fence < current.fencing_token);
    if !p.recoverable
        || p.issuances.is_empty()
        || p.event != value.accepted.event_id
        || p.admission != proof::admission_digest(value)
        || !authorized(&p.owner)
        || (!authorized(&scope) && !later_cleanup)
        || successor.is_some_and(|v| !matches_owner(&p.owner, v))
        || !matches!(row(Key::ProofPage(id, p.root))?, Some(Row::ProofPage(_)))
        || !matches!(row(Key::Page(id, book.root))?, Some(Row::Page(_)))
    {
        return Ok(false);
    }
    // Sealing fences new work. Check every actual window, including any
    // unrelated task not named by the successor, before admitting START.
    let (lo, hi) = execution_roots_range(g, id).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut count = 0;
    let mut original_count = 0;
    let mut remaining = p
        .issuances
        .iter()
        .map(|v| (v.window(id).window_id, v))
        .collect::<std::collections::BTreeMap<_, _>>();
    loop {
        let page = cursor.next_page(16, 128 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Ok(false);
        }
        for entry in page.records {
            count += 1;
            if count > 128 {
                return Ok(false);
            }
            let (cut, root) = TaskWindowRoot::decode(&entry.value).map_err(err)?;
            prior(cut, before.index)?;
            let key = task_window_root_key(g, &root.identity).map_err(err)?;
            if key != entry.key
                || get(key)?.as_deref() != Some(entry.value.as_slice())
                || root.identity.attempt_number != 1
                || !root.identity.window_id.starts_with(SHUFFLE_WINDOW_PREFIX)
                || root.identity.window_id.len() != SHUFFLE_WINDOW_PREFIX.len() + 8
                || root.quota.slot_count != 1
                || root.roster.expected_slots != 1
                || root.roster.plan_roster_sha256 != root.roster.manifest.content_sha256
            {
                return Ok(false);
            }
            let f = &root.owner_fence;
            let from_original = f.fencing_token == old.fence;
            if from_original {
                original_count += 1;
                if f.owner_id != old.owner_id || f.owner_incarnation != old.owner_incarnation {
                    return Ok(false);
                }
            } else if let Some(v) = successor {
                if f.fencing_token != v.fence
                    || f.owner_id != v.owner_id
                    || f.owner_incarnation != v.owner_incarnation
                {
                    return Ok(false);
                }
            } else {
                // A snapshot may observe a new reservation before proof publication.
                if f.require_anchor(anchor).is_err() {
                    return Ok(false);
                }
            }
            let Some(issue) = remaining.remove(&root.identity.window_id) else {
                if successor.is_none() && !from_original {
                    continue;
                }
                return Ok(false);
            };
            if u64::try_from(f.fencing_token) != Ok(issue.owner_token)
                || issue.seal != root.roster.plan_roster_sha256
                || ((from_original || successor.is_some()) && !root.released)
                || (!from_original && successor.is_some() && !issue.exited)
            {
                return Ok(false);
            }
        }
        if !page.has_more {
            break;
        }
    }
    Ok(original_count > 0 && remaining.is_empty())
}
