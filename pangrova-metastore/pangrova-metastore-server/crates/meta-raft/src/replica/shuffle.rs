//! One verified read selects the exact Shuffle enrollment and both routes.
use super::{
    read::with_verified_view, ReadDeadline, ReadFailure, ReadPublication, TrustedReadClock,
};
use crate::ActualRaft;
use meta_protocol::{
    command::InstantValue,
    shuffle::{
        record::Refusal,
        registration::{Authority, Digest},
    },
    storage::PersistedLogId,
};
use meta_state_machine::shuffle::Selection;
pub use meta_state_machine::shuffle::{Observation, Query, Scope};
use std::sync::Arc;

pub struct Cut {
    pub observation: Result<Observation, Refusal>,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub publication: ReadPublication,
}

pub(crate) async fn read(
    root: &ActualRaft,
    auth: Authority,
    cert: Digest,
    query: Query,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Cut, ReadFailure> {
    let until = auth.deadline;
    let selected = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if cluster != auth.custody.cluster_incarnation || group != auth.custody.group_id {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let mut batch = meta_storage::AtomicBatch::new(inner.limits);
            let mut selection = Selection {
                view,
                g: selected.generation,
                before: applied,
                at: observed,
                batch: &mut batch,
            };
            let result = selection.inspect(&auth, cert, inner.entry_limits.membership, query)?;
            Ok(Ok(result))
        },
    )
    .await?;
    let expires = match &selected.value {
        Ok(Observation::Live(t, _, _)) => until.min(*t),
        Ok(Observation::Proof(v)) => until.min(v.expires),
        _ => until,
    };
    Ok(Cut {
        observation: selected.value,
        applied: selected.applied,
        observed: selected.observed,
        publication: ReadPublication::new(deadline, selected.observed, expires),
    })
}
