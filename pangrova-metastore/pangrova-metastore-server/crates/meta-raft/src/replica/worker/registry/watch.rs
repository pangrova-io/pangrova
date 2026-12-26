//! Fresh Watch selection and authorization on each poll.
use super::{map_read, now, WorkerAuthorizedWatch, WorkerReadActorIdentity, WorkerWatchRequest};
use crate::{
    replica::{
        authority::selection::{
            authorize_live as authorize, exact_membership, short_deadline_until,
        },
        read::deadline::ReadDeadline,
        read::{with_verified_view, ReadFailure, TrustedReadClock},
        worker::view::SelectedWorkerScope,
        ReadPublication,
    },
    ActualRaft,
};
use meta_protocol::worker::WORKER_REGISTRY_SCOPE;
use std::sync::Arc;

pub(crate) async fn read_worker_watch(
    root: &ActualRaft,
    coordinator: &ActualRaft,
    worker: &ActualRaft,
    request: WorkerWatchRequest,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    verify_cursor: impl FnOnce(&WorkerReadActorIdentity) -> bool,
) -> Result<WorkerAuthorizedWatch, ReadFailure> {
    if request.route.scope_id != WORKER_REGISTRY_SCOPE || request.route != request.cursor.route {
        return Err(ReadFailure::StaleRoute);
    }
    let before = authorize(
        root,
        coordinator,
        request.route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    if !verify_cursor(&WorkerReadActorIdentity::from_context(&before)) {
        return Err(ReadFailure::StaleRoute);
    }
    let deadline = short_deadline_until(deadline, before.authority_expires_at(), clock.as_ref())?;
    let lookup = before.clone();
    let route = request.route;
    let c = clock.clone();
    let selected = with_verified_view(
        worker,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if observed < lookup.observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) =
                exact_membership(selected, &lookup.cut.target_group, cluster, group, applied)
            {
                return Ok(Err(e));
            }
            let scope = match SelectedWorkerScope::select(
                inner, view, selected, cluster, group, applied, observed, route, deadline,
            )? {
                Ok(scope) => scope,
                Err(error) => return Ok(Err(error)),
            };
            if applied.term != request.cursor.applied.term
                || applied.node_id != request.cursor.applied.node_id
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let mut latest = observed;
            let mut trusted = || now(c.as_ref(), &mut latest);
            let session = match scope.open(Some(request.activation_version), &mut trusted) {
                Ok(s) => s,
                Err(e) => return Ok(Err(map_read(&inner.db, e))),
            };
            let page = match session.watch_page(
                &request.cursor,
                request.max_events,
                request.max_bytes,
                &mut trusted,
            ) {
                Ok(v) => v,
                Err(e) => return Ok(Err(map_read(&inner.db, e))),
            };
            Ok(Ok((session.revision().clone(), page, latest)))
        },
    )
    .await?;
    let after = authorize(
        root,
        coordinator,
        before.cut.target.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    if !before.unchanged_at(&after, selected.value.2) {
        return Err(ReadFailure::Unavailable);
    }
    let publication = ReadPublication::new(deadline, after.observed, deadline.absolute_deadline());
    publication.check(clock.as_ref())?;
    Ok(WorkerAuthorizedWatch {
        revision: selected.value.0,
        page: selected.value.1,
        actor: WorkerReadActorIdentity::from_context(&after),
        deadline,
        publication,
    })
}
