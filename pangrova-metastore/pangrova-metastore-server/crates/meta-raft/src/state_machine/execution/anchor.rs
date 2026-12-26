//! Execution anchor selection at a verified, pinned group revision.
use crate::state_machine::{
    apply::Selected,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
    read::deadline::ReadDeadline,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{AnchorReceipt, InstantValue, MetaScopeRoute},
    state::{self, AnchorState},
    storage::PersistedLogId,
};
use meta_storage::Family;
use std::{io, sync::Arc};
#[derive(Clone, Debug)]
pub struct AnchorRequest {
    pub route: MetaScopeRoute,
    pub execution_id: String,
    pub absolute_deadline: InstantValue,
    pub minimum_applied_revision: Option<u64>,
}
#[derive(Debug, Eq, PartialEq)]
pub struct AnchorObservation {
    pub route: MetaScopeRoute,
    pub execution_id: String,
    pub applied_revision: u64,
    pub observed_at: InstantValue,
    pub live: Option<AnchorReceipt>,
}

/// The current anchor can expire before the Coordinator. A live value
/// lost during encoding is unavailable and never turns into known absence.
#[derive(Debug)]
pub struct AnchorPublication {
    pub(in crate::state_machine) actor: crate::state_machine::ReadPublication,
    pub(in crate::state_machine) live_expires_at: Option<InstantValue>,
}
impl AnchorPublication {
    pub fn check(&self, clock: &dyn TrustedReadClock) -> Result<(), ReadFailure> {
        let wall = self.actor.checked_at(clock)?;
        if self.live_expires_at.is_some_and(|end| wall >= end) {
            return Err(ReadFailure::Unavailable);
        }
        Ok(())
    }
}

pub type AnchorOutcome = Result<(AnchorObservation, AnchorPublication), ReadFailure>;

fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[cfg(test)]
pub(in crate::state_machine) async fn read_current_anchor(
    raft: &ActualRaft,
    request: AnchorRequest,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<AnchorObservation, ReadFailure> {
    read_current_anchor_checked(raft, request, deadline, clock, |_, _, _, _, _| Ok(())).await
}
pub(in crate::state_machine) async fn read_current_anchor_checked<F>(
    raft: &ActualRaft,
    request: AnchorRequest,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    verify: F,
) -> Result<AnchorObservation, ReadFailure>
where
    F: FnOnce(&Selected, &[u8], &[u8], PersistedLogId, InstantValue) -> Result<(), ReadFailure>
        + Send
        + 'static,
{
    if request.absolute_deadline != deadline.absolute
        || request.route.validate().is_err()
        || request.minimum_applied_revision == Some(0)
        || state::anchor_key(1, &request.route.scope_id, &request.execution_id).is_err()
    {
        return Err(ReadFailure::Unavailable);
    }
    let route = request.route.clone();
    let execution_id = request.execution_id.clone();
    let got = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = verify(selected, cluster, group, applied, observed) {
                return Ok(Err(e));
            }
            if request
                .minimum_applied_revision
                .is_some_and(|v| applied.index < v)
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &request.route,
            )? {
                return Ok(Err(e));
            }
            let key = state::anchor_key(
                selected.generation,
                &request.route.scope_id,
                &request.execution_id,
            )
            .map_err(err)?;
            let live = if let Some(bytes) = view.read(Family::State, &key).map_err(err)? {
                let (rev, a) = AnchorState::decode(&bytes).map_err(|e| {
                    inner.db.quarantine();
                    err(e)
                })?;
                if rev > applied.index || a.anchor.execution_id != request.execution_id {
                    return inner.corrupt("read anchor identity or revision mismatch");
                }
                if a.anchor.acquired_at > observed {
                    return Ok(Err(ReadFailure::Unavailable));
                }
                if a.anchor.expires_at > observed {
                    Some(a.anchor)
                } else {
                    None
                }
            } else {
                None
            };
            Ok(Ok(live))
        },
    )
    .await?;
    Ok(AnchorObservation {
        route,
        execution_id,
        applied_revision: got.applied.index,
        observed_at: got.observed,
        live: got.value,
    })
}
