// SPDX-License-Identifier: Apache-2.0
//! An execution lease alone cannot authorize a CDC window. Join the active
//! journal, original admission and unique occurrence index before any new work.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::query::QueryOrigin,
};

pub(in crate::source) fn active(
    selected: &mut Selected<'_, '_>,
    query: &str,
    tenant: &str,
    principal: &str,
    now: InstantValue,
    writer: Option<&meta_protocol::source::quality::WriteQualityQuery>,
) -> io::Result<Option<crate::source::read::CdcWindow>> {
    let Some((_, admission)) = selected.admission_record(query.as_bytes())? else {
        return Ok(None);
    };
    let QueryOrigin::ScheduledCdc(run) = admission.origin else {
        return Ok(None);
    };
    if admission.owner.tenant != tenant
        || admission.owner.principal != principal
        || admission.admitted_at > now
        || admission.expires_at <= now
    {
        return Ok(None);
    }
    let Some(raw) = selected.get(owner::budget_key(selected.generation).map_err(err)?)? else {
        return Ok(None);
    };
    let (br, budget) = ExecutionOwnerBudget::decode(&raw).map_err(err)?;
    prior(br, selected.previous)?;
    let max = budget.max_journal_event_bytes;
    let Some((revision, record)) = selected_record(selected, query, max)? else {
        return Ok(None);
    };
    let Some(accepted) = record.active_accepted() else {
        return Ok(None);
    };
    let owner = &accepted.original_owner;
    if writer.is_some_and(|q| {
        q.owner != *owner
            || q.acceptance_sha256 != accepted.accepted.acceptance_sha256
            || q.scope.authorization_revision != run.authorization_revision
    }) {
        return Ok(None);
    }
    let Some(anchor) = selected.original_execution_anchor(
        query,
        &owner.owner_id,
        &owner.owner_incarnation,
        owner.fence,
    )?
    else {
        return Ok(None);
    };
    if anchor.retired
        || anchor.quality_parent.is_some()
        || anchor.recovery_drain_state != 0
        || anchor.anchor.expires_at <= now
        || anchor.anchor.acquired_at > now
        || anchor.query_tenant.as_deref() != Some(tenant)
        || anchor.coordinator_work.as_ref().is_none_or(|w| {
            w.exited || w.token != owner.fence || w.incarnation_id != owner.owner_incarnation
        })
        || record.require_original_admission(&admission).is_err()
    {
        return Ok(None);
    }
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    if selected_index(selected, principal, run.key(tenant))? != Some((revision, expected)) {
        return Ok(None);
    }
    let Some(mut window) =
        selected.scheduled_cdc_window(run, &admission.owner, Some(owner), now)?
    else {
        return Ok(None);
    };
    if writer.is_some_and(|q| !window.admits_table(q.scope.target.table_uuid)) {
        return Ok(None);
    }
    window.until = window
        .until
        .min(admission.expires_at)
        .min(anchor.anchor.expires_at);
    Ok(Some(window))
}
