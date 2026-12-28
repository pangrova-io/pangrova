//! A scheduled quality read can only enqueue under the original maintenance
//! leader. The admission is evidence of intent, never a replacement lease.
use super::*;
use meta_protocol::{command::InstantValue, source::query::QueryOrigin};

pub(super) fn initial_expiry(
    selected: &mut Selected<'_, '_>,
    current: &OwnedDdl,
    admission: &OriginalQueryAdmission,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let until = owner_expiry(current, Some(admission));
    if let QueryOrigin::ScheduledRun(run) = admission.origin {
        if current.anchor.recovery_drain_state != 0 {
            return Ok(None);
        }
        return Ok(selected
            .scheduled_run_until(run, &admission.owner, Some(&current.owner), now)?
            .map(|v| until.min(v)));
    }
    let Some((epoch, holder_generation, holder_token)) = admission.origin.maintenance_term() else {
        return Ok(Some(until));
    };
    // The exact member was already selected by ddl_owner_purpose. Read it
    // from the same pinned preimages so a new registration cannot inherit
    // another registration's still-unexpired scheduling right.
    let owner = &current.owner;
    let g = selected.generation;
    let Some(raw) = selected.get(coordinator::member_key(g, &owner.owner_id).map_err(err)?)? else {
        return Ok(None);
    };
    let (rev, member) = CoordinatorMembershipCell::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    let fence = member.member.fence;
    if fence.identity.coordinator_id != owner.owner_id
        || fence.identity.incarnation != owner.owner_incarnation
        || fence.generation != holder_generation
        || fence.token != holder_token
        || current.anchor.recovery_drain_state != 0
    {
        return Ok(None);
    }
    Ok(maintenance_until(selected, &fence, epoch, now)?.map(|expiry| until.min(expiry)))
}

pub(in crate::source) fn maintenance_until(
    selected: &mut Selected<'_, '_>,
    fence: &coordinator::CoordinatorFence,
    epoch: i64,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    if !current_scope_clock(selected, EXECUTION_OWNER_SCOPE, now)? {
        return Ok(None);
    }
    let Some(raw) = selected.get(
        meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl
            .key(selected.generation)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (revision, term) = owner::LeadershipTerm::decode_slot(
        &raw,
        meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
    )
    .map_err(err)?;
    prior(revision, selected.previous)?;
    Ok(term
        .filter(|term| term.held_by(fence, epoch, now))
        .map(|term| term.expires_at))
}

// The immutable query ID and its scoped idempotency index must agree, including
// on absence. A timeout is never proof of non-acceptance or of a result.
pub(in crate::source) fn quality_observation(
    selected: &mut Selected<'_, '_>,
    intent: &meta_protocol::source::quality::QualityAuditIntent,
    principal: &str,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<
    Option<(
        meta_protocol::source::quality::QualityObservation,
        u64,
        Option<InstantValue>,
    )>,
> {
    use journal::TerminalQueryState as T;
    use meta_protocol::source::{quality::QualityObservation as O, query::scheduled_query_id};
    let Some((authority, _)) = selected_journal_policy(selected, provider)? else {
        return Ok(None);
    };
    let max = authority.policy.maximum_event_bytes;
    let key = intent.occurrence();
    let query = scheduled_query_id(&key);
    let index = selected_index(selected, principal, key)?;
    let primary = selected_record(selected, &query, max)?;
    let admission = selected.admission_record(query.as_bytes())?;
    if selected.exhausted {
        return Ok(None);
    }
    let Some((rev, admission)) = admission else {
        return Ok((index.is_none() && primary.is_none()).then_some((
            O::Absent,
            intent.rule_id,
            None,
        )));
    };
    let QueryOrigin::ScheduledRun(run) = admission.origin else {
        return Ok(None);
    };
    if run.epoch != intent.epoch
        || run.holder_generation != intent.holder.generation
        || run.holder_token != intent.holder.token
        || run.rule_id != intent.rule_id
        || run.scheduled_epoch_second != intent.scheduled_epoch_second
        || admission.owner.tenant != intent.tenant
        || admission.owner.principal != principal
    {
        return Ok(None);
    }
    let Some((revision, record)) = primary else {
        return Ok(index.is_none().then_some((O::Frozen, rev, None)));
    };
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    if index != Some((revision, expected))
        || revision <= rev
        || record.require_original_admission(&admission).is_err()
        || !record.require_retained_at(now).map_err(err)?
    {
        return Ok(None);
    }
    let expiry = record
        .accepted()
        .map(|v| v.replay_valid_through())
        .transpose()
        .map_err(err)?
        .flatten();
    let observed = match record {
        QueryJournalRecord::Closed { .. } => O::Closed,
        QueryJournalRecord::Pending(_) => O::Pending,
        QueryJournalRecord::Accepted { value, .. } => match value.terminal.map(|v| v.state) {
            None => O::Accepted,
            Some(T::Failed) => O::Failed,
            Some(T::Cancelled) => O::Cancelled,
            Some(T::Finished) => O::Finished,
        },
    };
    Ok(Some((observed, revision, expiry)))
}
