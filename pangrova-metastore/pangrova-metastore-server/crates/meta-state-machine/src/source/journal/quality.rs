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
    let Some(raw) = selected.get(owner::maintenance_key(selected.generation).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, term) = owner::MaintenanceTerm::decode_slot(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    Ok(term
        .filter(|term| term.held_by(fence, epoch, now))
        .map(|term| term.expires_at))
}
