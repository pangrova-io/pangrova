//! One ready Root selection for each authorization. GetWorker chooses the
//! certificate's role inside this view. No selection survives the request.
//! A second, role-specific authorization still encloses the domain cut.
use super::enrollment::{select_root, Request, Selection};
use super::{
    coordinator_lease, exact_membership, exact_scope, with_verified_view, ActualRaft, Arc,
    CoordinatorPurpose, DirectoryCut, InstantValue, MetaScopeRoute, PersistedLogId, ReadDeadline,
    ReadFailure, TrustedReadClock, VerifiedActorContext, VerifiedWorkerSelfContext, WorkerSelfCut,
};
use meta_protocol::worker_model::WORKER_REGISTRY_SCOPE;
pub(in crate::state_machine) enum PointActor {
    Coordinator(VerifiedActorContext),
    WorkerSelf(VerifiedWorkerSelfContext),
}

pub(in crate::state_machine) async fn authorize_worker_point(
    root: &ActualRaft,
    coordinator: &ActualRaft,
    worker: &ActualRaft,
    request: &crate::state_machine::WorkerPointRequest,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<PointActor, ReadFailure> {
    let requested = Request::Point {
        worker_id: request.worker_id.clone(),
        constrained: request.expected.is_some() || request.minimum.is_some(),
    };
    let selected = select_root(
        root,
        requested,
        request.route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    match selected.value {
        Selection::Coordinator(cut) => verify_coordinator(
            coordinator,
            cut,
            selected.applied,
            selected.observed,
            deadline,
            clock,
            true,
        )
        .await
        .map(PointActor::Coordinator),
        Selection::WorkerSelf(cut) => verify_worker(
            worker,
            cut,
            selected.applied,
            selected.observed,
            deadline,
            clock,
        )
        .await
        .map(PointActor::WorkerSelf),
    }
}

/// Soft telemetry also requires the exact original enrollment and live floor.
pub(in crate::state_machine) async fn authorize_worker_self_root(
    root: &ActualRaft,
    target: MetaScopeRoute,
    worker_id: String,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(WorkerSelfCut, PersistedLogId, InstantValue), ReadFailure> {
    if worker_id.is_empty() || target.scope_id != WORKER_REGISTRY_SCOPE {
        return Err(ReadFailure::PermissionDenied);
    }
    let selected = select_root(
        root,
        Request::WorkerSelf(worker_id),
        target,
        certificate,
        deadline,
        clock,
    )
    .await?;
    let Selection::WorkerSelf(cut) = selected.value else {
        return Err(ReadFailure::PermissionDenied);
    };
    Ok((cut, selected.applied, selected.observed))
}

pub(in crate::state_machine) async fn authorize_worker_self(
    root: &ActualRaft,
    worker: &ActualRaft,
    target: MetaScopeRoute,
    worker_id: String,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedWorkerSelfContext, ReadFailure> {
    let (cut, root_applied, root_observed) = authorize_worker_self_root(
        root,
        target,
        worker_id,
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    verify_worker(worker, cut, root_applied, root_observed, deadline, clock).await
}

async fn verify_worker(
    worker: &ActualRaft,
    cut: WorkerSelfCut,
    root_applied: PersistedLogId,
    root_observed: InstantValue,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedWorkerSelfContext, ReadFailure> {
    let certificate = cut.enrollment.certificate_sha256;
    let worker_view = with_verified_view(
        worker,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if observed < root_observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_membership(selected, &cut.target_group, cluster, group, applied) {
                return Ok(Err(e));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &cut.target,
            )? {
                return Ok(Err(e));
            }
            Ok(Ok(cut))
        },
    )
    .await?;
    Ok(VerifiedWorkerSelfContext {
        certificate,
        cut: worker_view.value,
        root_applied,
        worker_applied: worker_view.applied,
        observed: worker_view.observed,
    })
}

pub(super) async fn authorize_with_floor(
    root: &ActualRaft,
    registry: &ActualRaft,
    target: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    ordinary: bool,
) -> Result<VerifiedActorContext, ReadFailure> {
    let selected = select_root(
        root,
        Request::Coordinator { ordinary },
        target,
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let Selection::Coordinator(cut) = selected.value else {
        return Err(ReadFailure::PermissionDenied);
    };
    verify_coordinator(
        registry,
        cut,
        selected.applied,
        selected.observed,
        deadline,
        clock,
        ordinary,
    )
    .await
}

async fn verify_coordinator(
    registry: &ActualRaft,
    cut: DirectoryCut,
    root_applied: PersistedLogId,
    root_observed: InstantValue,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    ordinary: bool,
) -> Result<VerifiedActorContext, ReadFailure> {
    let certificate = cut.enrollment.certificate_sha256;
    let member = with_verified_view(
        registry,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if observed < root_observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_membership(selected, &cut.registry_group, cluster, group, applied)
            {
                return Ok(Err(e));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &cut.registry,
            )? {
                return Ok(Err(e));
            }
            coordinator_lease(
                inner,
                view,
                selected,
                applied,
                observed,
                &cut.enrollment,
                cut.enrollment_revision,
                &cut.registry,
                &cut.target,
                CoordinatorPurpose::ExistingExecutionRead,
            )
            .map(|result| result.map(|lease| (cut, lease)))
        },
    )
    .await?;
    let (cut, lease) = member.value;
    if ordinary
        && cut
            .ordinary_floor
            .is_none_or(|(_, until)| member.observed >= until)
    {
        return Err(ReadFailure::Unavailable);
    }
    Ok(VerifiedActorContext {
        certificate,
        fence: lease.fence,
        member_revision: lease.member_revision,
        credential_revision: lease.credential_revision,
        member_expires_at: lease.expires_at,
        cut,
        root_applied,
        registry_applied: member.applied,
        observed: member.observed,
    })
}
