// SPDX-License-Identifier: Apache-2.0
//! Settle the same original occurrence only from its committed terminal and
//! after the execution layer has proved all of its physical work drained.
use super::*;
use meta_protocol::{
    command::{AnchorReceipt, InstantValue},
    journal::acceptance::{QueryJournalRecord, query_acceptance_key},
    source::{
        materialization::{
            MaterializationCell as Cell, ScheduleRecord, ScheduleTerminal, schedule_key,
        },
        query::{OriginalQueryAdmission, QueryOrigin, admission_key},
    },
    storage::PersistedLogId,
};

pub(crate) struct ScheduleRetirement {
    compare: [(Vec<u8>, Vec<u8>); 3],
    key: Vec<u8>,
    value: Vec<u8>,
}

impl ScheduleRetirement {
    /// The original retirement command and the schedule settlement must commit
    /// together. No service-side timer may independently release this lease.
    pub(crate) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (key, raw) in &self.compare {
            batch.compare_shared(Family::State, key, Some(raw)).map_err(err)?;
        }
        batch
            .put(Family::State, &self.key, &self.value)
            .map_err(err)
    }
}

pub(crate) fn plan_schedule_retirement(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    original: &AnchorReceipt,
    now: InstantValue,
    revision: u64,
    max_event_bytes: u64,
) -> io::Result<Option<ScheduleRetirement>> {
    let admission_key = admission_key(g, original.execution_id.as_bytes()).map_err(err)?;
    let Some(admission_raw) = view.read(Family::State, &admission_key).map_err(err)? else {
        // Ordinary anchors may precede the original admission. A real
        // scheduled lease cannot be found without its original authority.
        return Ok(None);
    };
    let (admitted, admission) = OriginalQueryAdmission::decode(&admission_raw).map_err(err)?;
    prior(admitted, applied.index)?;
    let QueryOrigin::ScheduledMaterialization(run) = admission.origin else {
        return Ok(None);
    };
    if run.query_id() != original.execution_id
        || admission.query_operation_id != original.execution_id.as_bytes()
    {
        return Err(err("schedule retirement original admission changed"));
    }
    let key = schedule_key(g, &admission.owner.tenant, &run.incarnation).map_err(err)?;
    let raw = view
        .read(Family::State, &key)
        .map_err(err)?
        .ok_or_else(|| err("schedule retirement original schedule missing"))?;
    let (selected, Cell::Schedule(schedule)) = Cell::decode(&raw).map_err(err)? else {
        return Err(err("schedule retirement has different row kind"));
    };
    prior(selected, applied.index)?;
    // An acceptance may have failed before the schedule was acquired. It has
    // no occurrence lease to release. Never release another original query.
    let Some(lease) = &schedule.lease else {
        return Ok(None);
    };
    if lease.execution_id != original.execution_id {
        return Ok(None);
    }
    if !crate::source::read::materialization_schedule::lease_matches(lease, run)
        || schedule.incarnation != run.incarnation
        || schedule.name.tenant != admission.owner.tenant
    {
        return Err(err("schedule retirement changed original claim"));
    }
    let journal_key = query_acceptance_key(g, &original.execution_id).map_err(err)?;
    let journal_raw = view
        .read(Family::State, &journal_key)
        .map_err(err)?
        .ok_or_else(|| err("schedule retirement original journal missing"))?;
    let (journal_at, journal) =
        QueryJournalRecord::decode(&journal_raw, max_event_bytes).map_err(err)?;
    prior(journal_at, applied.index)?;
    journal.require_at(applied).map_err(err)?;
    journal
        .require_original_admission(&admission)
        .map_err(err)?;
    let QueryJournalRecord::Accepted {
        value,
        terminal_proof: Some(proof),
        ..
    } = journal
    else {
        return Err(err("schedule retirement lacks committed original terminal"));
    };
    let Some(terminal) = value.terminal else {
        return Err(err("schedule retirement terminal event missing"));
    };
    let accepted = &value.original_owner;
    if accepted.execution_id != original.execution_id
        || accepted.owner_id != original.owner_id
        || accepted.owner_incarnation != original.owner_incarnation
        || accepted.fence != original.fencing_token
        || value.subject != admission.owner
        || value.idempotency_key_sha256 != run.key()
        || value.sql_admission_sha256 != admission.commitment().map_err(err)?
    {
        return Err(err("schedule retirement original journal owner changed"));
    }
    let settlement = ScheduleTerminal {
        execution_id: original.execution_id.clone(),
        terminal_event: terminal.event_id,
        terminal_revision: proof.committed_at.index,
        settled_at: now,
    };
    // A committed immutable publication, not a query's status, is the only
    // success fact. A response can be lost after the generation won.
    let next = if lease.revoked {
        schedule.settle_revoked(settlement)
    } else if lease.published_generation.is_some() {
        schedule.settle_success(settlement)
    } else {
        // Preserve the original scheduler's default bounded retry and
        // automatic suspension policy. Never interpret an unverified
        // terminal failure reason as a benign concurrency deferral.
        schedule.settle_failure(settlement, default_backoff(&schedule), Some(8))
    }
    .map_err(err)?;
    let value = Cell::Schedule(Box::new(next))
        .encode(revision)
        .map_err(err)?;
    Ok(Some(ScheduleRetirement {
        compare: [
            (admission_key, admission_raw),
            (journal_key, journal_raw),
            (key.clone(), raw),
        ],
        key,
        value,
    }))
}

// Original MaterializationScheduler defaults: two minute base, one hour
// ceiling, 8 failures; its 31*Java String.hashCode jitter is reproduced using
// integer arithmetic to ensure deterministic Raft application.
fn default_backoff(schedule: &ScheduleRecord) -> u64 {
    let failures = schedule.consecutive_failures.saturating_add(1);
    let name = &schedule.name;
    let canonical = format!(
        "{}/{}.{}.{}",
        name.tenant, name.catalog, name.schema, name.table
    );
    let hash = canonical
        .encode_utf16()
        .fold(0i32, |v, c| v.wrapping_mul(31).wrapping_add(i32::from(c)));
    let percent = 90 + (31i64 * i64::from(hash) + i64::from(failures)).rem_euclid(21);
    let scaled =
        (120_000u64 << (failures.saturating_sub(1).min(20))).saturating_mul(percent as u64) / 100;
    scaled.clamp(1, 3_600_000)
}
