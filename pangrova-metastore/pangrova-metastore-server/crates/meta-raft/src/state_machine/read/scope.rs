//! Physical scope binding and committed clock floor on a pinned state view.
use super::{err, ReadFailure};
use crate::state_machine::apply_core::{Inner, Selected};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    state_model,
    storage_model::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::io;

/// Return the activation version from this exact route row only after the
/// binding and its clock floor both pass the selected applied boundary.
pub(in crate::state_machine) fn exact_scope(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    expected: &MetaScopeRoute,
) -> io::Result<Result<u64, ReadFailure>> {
    if expected.cluster_incarnation != cluster || expected.group_id != group {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let scope = &expected.scope_id;
    let Some(route) = view
        .read(
            Family::State,
            &state_model::route_key(selected.generation, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    let (rev, binding, activation) = state_model::decode_route(&route).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if rev > applied.index {
        return inner.corrupt("read route beyond exact applied boundary");
    }
    if &binding != expected {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let Some(clock) = view
        .read(
            Family::State,
            &state_model::clock_key(selected.generation, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("read scope missing committed clock");
    };
    let (rev, floor) = state_model::decode_clock(&clock).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if rev > applied.index {
        return inner.corrupt("read scope clock exceeds applied");
    }
    if observed < floor {
        return Ok(Err(ReadFailure::Unavailable));
    }
    Ok(Ok(activation))
}
