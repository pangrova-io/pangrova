//! Point reads under current Coordinator or exact Worker self authority.
use super::{
    map_read, now, WorkerAuthorizedPoint, WorkerPointAuthorization, WorkerPointRequest,
    WorkerReadActorIdentity,
};
use crate::replica::{
    authority::selection::{authorize_worker_point, authorize_worker_self, PointActor},
    worker::view::WorkerPoint,
};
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

pub(crate) async fn read_worker_point(
    root: &ActualRaft,
    coordinator: &ActualRaft,
    worker: &ActualRaft,
    request: WorkerPointRequest,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerAuthorizedPoint, ReadFailure> {
    if request.route.scope_id != WORKER_REGISTRY_SCOPE || request.worker_id.is_empty() {
        return Err(ReadFailure::StaleRoute);
    }
    let before = authorize_worker_point(
        root,
        coordinator,
        worker,
        &request,
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let (target_group, before_observed, expiry) = match &before {
        PointActor::Coordinator(v) => (
            v.cut.target_group.clone(),
            v.observed,
            v.authority_expires_at(),
        ),
        PointActor::WorkerSelf(v) => (
            v.cut.target_group.clone(),
            v.observed,
            v.authority_expires_at(),
        ),
    };
    let deadline = short_deadline_until(deadline, expiry, clock.as_ref())?;
    let route = request.route;
    let c = clock.clone();
    let worker_id = request.worker_id.clone();
    let expected = request.expected;
    let minimum = request.minimum;
    let selected = with_verified_view(
        worker,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if observed < before_observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_membership(selected, &target_group, cluster, group, applied) {
                return Ok(Err(e));
            }
            let scope = match SelectedWorkerScope::select(
                inner, view, selected, cluster, group, applied, observed, route, deadline,
            )? {
                Ok(scope) => scope,
                Err(error) => return Ok(Err(error)),
            };
            if minimum.is_some_and(|min| !min.at_or_before(applied)) {
                return Ok(Err(ReadFailure::Unavailable));
            }
            let mut latest = observed;
            let mut trusted = || now(c.as_ref(), &mut latest);
            let session = match scope.open(None, &mut trusted) {
                Ok(s) => s,
                Err(e) => return Ok(Err(map_read(&inner.db, e))),
            };
            let point = match session.point(&worker_id, expected.as_ref(), &mut trusted) {
                Ok(p) => p,
                Err(e) => return Ok(Err(map_read(&inner.db, e))),
            };
            Ok(Ok((session.revision().clone(), point, latest)))
        },
    )
    .await?;
    let (authorization, reauthorized_at) = match before {
        PointActor::Coordinator(prev) => {
            let after = authorize(
                root,
                coordinator,
                prev.cut.target.clone(),
                certificate,
                deadline,
                clock.clone(),
            )
            .await?;
            if !prev.unchanged_at(&after, selected.value.2) {
                return Err(ReadFailure::Unavailable);
            }
            (
                WorkerPointAuthorization::Coordinator(WorkerReadActorIdentity::from_context(
                    &after,
                )),
                after.observed,
            )
        }
        PointActor::WorkerSelf(prev) => {
            let after = authorize_worker_self(
                root,
                worker,
                prev.cut.target.clone(),
                request.worker_id.clone(),
                certificate,
                deadline,
                clock.clone(),
            )
            .await?;
            if !prev.unchanged_at(&after, selected.value.2) {
                return Err(ReadFailure::Unavailable);
            }
            if let WorkerPoint::Member(observation) = &selected.value.1 {
                if after.cut.enrollment.worker_admission_domain_id.as_deref()
                    != Some(
                        observation
                            .member
                            .fence
                            .identity
                            .admission_domain_id
                            .as_str(),
                    )
                {
                    return Err(ReadFailure::PermissionDenied);
                }
            }
            let observed = after.observed;
            (WorkerPointAuthorization::WorkerSelf(after), observed)
        }
    };
    // A rollback between the second authorization and publication must
    // invalidate the result even when the original observation is older.
    let publication = ReadPublication::new(deadline, reauthorized_at, deadline.absolute_deadline());
    publication.check(clock.as_ref())?;
    Ok(WorkerAuthorizedPoint {
        revision: selected.value.0,
        point: selected.value.1,
        authorization,
        publication,
    })
}
