//! Execution anchor selection at a verified, pinned group revision.
use super::{
    apply_core::Selected,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
    read_deadline::ReadDeadline,
};
use crate::ActualRaft;
use meta_protocol::{
    command_model::{AnchorReceipt, InstantValue, MetaScopeRoute},
    state_model::{self, AnchorState},
    storage_model::PersistedLogId,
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
pub enum AnchorOutcome {
    Observation {
        route: MetaScopeRoute,
        execution_id: String,
        applied_revision: u64,
        observed_at: InstantValue,
        live: Option<AnchorReceipt>,
    },
    Unavailable(ReadFailure),
}
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[cfg(test)]
pub(super) async fn read_current_anchor(
    raft: &ActualRaft,
    request: AnchorRequest,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> AnchorOutcome {
    read_current_anchor_checked(raft, request, deadline, clock, |_, _, _, _, _| Ok(())).await
}
pub(super) async fn read_current_anchor_checked<F>(
    raft: &ActualRaft,
    request: AnchorRequest,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    verify: F,
) -> AnchorOutcome
where
    F: FnOnce(&Selected, &[u8], &[u8], PersistedLogId, InstantValue) -> Result<(), ReadFailure>
        + Send
        + 'static,
{
    if request.absolute_deadline != deadline.absolute
        || request.route.validate().is_err()
        || request.minimum_applied_revision == Some(0)
        || state_model::anchor_key(1, &request.route.scope_id, &request.execution_id).is_err()
    {
        return AnchorOutcome::Unavailable(ReadFailure::Unavailable);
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
            let key = state_model::anchor_key(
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
    .await;
    match got {
        Ok(v) => AnchorOutcome::Observation {
            route,
            execution_id,
            applied_revision: v.applied.index,
            observed_at: v.observed,
            live: v.value,
        },
        Err(e) => AnchorOutcome::Unavailable(e),
    }
}
