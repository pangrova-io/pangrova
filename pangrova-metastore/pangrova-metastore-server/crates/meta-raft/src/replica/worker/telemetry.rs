//! Strongly consistent Worker soft telemetry authorization. It never writes
//! Raft, snapshots, receipts or per-sample history; the service-only store
//! owns the one current observation after exact Ready fence authorization.
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::{
        authorize_live as authorize, authorize_worker_self_root, exact_membership,
        short_deadline_until, WorkerSelfCut,
    },
    read::deadline::ReadDeadline,
    read::{check_publication, exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
    worker::view::WorkerReadRevision,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    state,
    storage::PersistedLogId,
    worker::telemetry::WorkerSoftTelemetryStamp,
    worker::{
        self, WorkerFence, WorkerLeaseRecord, WorkerLifecycle, WorkerRegistrationRecord,
        WORKER_REGISTRY_SCOPE,
    },
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[derive(Clone, Debug)]
pub struct WorkerTelemetryReadMember {
    pub lease: WorkerLeaseRecord,
}
#[derive(Clone, Debug)]
pub struct WorkerTelemetryReadAuthorization {
    pub revision: WorkerReadRevision,
    pub member: Option<WorkerTelemetryReadMember>,
    /// The service may have to wait for the local telemetry store after
    /// reauthorization. The original Worker selection predates this floor.
    pub reauthorized_at: InstantValue,
}

struct CurrentWorker {
    generation: u64,
    activation_version: u64,
    lease: Option<WorkerLeaseRecord>,
    qualified_worker_pool_id: Option<String>,
}

fn load_current_worker(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    worker_id: &str,
) -> io::Result<Result<CurrentWorker, ReadFailure>> {
    let generation = selected.generation;
    let Some(raw) = view
        .read(
            Family::State,
            &state::route_key(generation, &route.scope_id).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    let (revision, binding, activation_version) = state::decode_route(&raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if revision > applied.index || &binding != route {
        return inner.corrupt("worker telemetry route binding differs");
    }
    if activation_version == 0 {
        return inner.corrupt("worker telemetry route activation is zero");
    }
    let registration_key =
        worker::registration_key_by_id(generation, WORKER_REGISTRY_SCOPE, worker_id)
            .map_err(err)?;
    let lease_key =
        worker::lease_key_by_id(generation, WORKER_REGISTRY_SCOPE, worker_id).map_err(err)?;
    let registration_raw = view.read(Family::State, &registration_key).map_err(err)?;
    let lease_raw = view.read(Family::State, &lease_key).map_err(err)?;
    match (registration_raw, lease_raw) {
        (None, None) => Ok(Ok(CurrentWorker {
            generation,
            activation_version,
            lease: None,
            qualified_worker_pool_id: None,
        })),
        (Some(registration_raw), Some(lease_raw)) => {
            let registration =
                WorkerRegistrationRecord::decode(&registration_raw).map_err(|e| {
                    inner.db.quarantine();
                    err(e)
                })?;
            let lease = WorkerLeaseRecord::decode(&lease_raw).map_err(|e| {
                inner.db.quarantine();
                err(e)
            })?;
            let member = worker::WorkerMember::join_records(registration.clone(), lease.clone())
                .map_err(|e| {
                    inner.db.quarantine();
                    err(e)
                })?;
            if registration.revision > applied.index || lease.revision > applied.index {
                return inner.corrupt("worker telemetry record beyond applied revision");
            }
            if member.fence.identity.worker_id != worker_id
                || lease.fence.identity.worker_id != worker_id
            {
                return inner.corrupt("worker telemetry member key identity differs");
            }
            if member.registered_at > observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            Ok(Ok(CurrentWorker {
                generation,
                activation_version,
                qualified_worker_pool_id: member.qualified_worker_pool_id,
                lease: Some(lease),
            }))
        }
        _ => inner.corrupt("worker telemetry static/lease pair incomplete"),
    }
}

struct ReportSnapshot {
    cut: WorkerSelfCut,
    root_applied: PersistedLogId,
    worker_applied: PersistedLogId,
    observed: InstantValue,
    generation: u64,
    activation_version: u64,
    lease: WorkerLeaseRecord,
    qualified_worker_pool_id: Option<String>,
}

async fn report_snapshot(
    root: &ActualRaft,
    worker: &ActualRaft,
    route: &MetaScopeRoute,
    worker_id: &str,
    expected: &WorkerFence,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ReportSnapshot, ReadFailure> {
    let (cut, root_applied, root_observed) = authorize_worker_self_root(
        root,
        route.clone(),
        worker_id.to_owned(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let lookup = cut.clone();
    let route_view = route.clone();
    let worker_id_view = worker_id.to_owned();
    let expected_view = expected.clone();
    let view = with_verified_view(
        worker,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if observed < root_observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) =
                exact_membership(selected, &lookup.target_group, cluster, group, applied)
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
                &route_view,
            )? {
                return Ok(Err(e));
            }
            let current = match load_current_worker(
                inner,
                view,
                selected,
                applied,
                observed,
                &route_view,
                &worker_id_view,
            )? {
                Ok(current) => current,
                Err(e) => return Ok(Err(e)),
            };
            let Some(lease) = current.lease else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let Ok(enrolled) = lookup.enrollment.worker_identity() else {
                return inner.corrupt("worker self enrollment identity malformed");
            };
            if lease.fence.identity != enrolled || lease.fence != expected_view {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            if current.qualified_worker_pool_id != lookup.enrollment.qualified_worker_pool_id {
                return inner.corrupt("immutable worker pool differs from current root enrollment");
            }
            if lease.lifecycle != WorkerLifecycle::Ready || lease.expires_at <= observed {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            if observed >= lookup.ordinary_floor.1 {
                return Ok(Err(ReadFailure::Unavailable));
            }
            Ok(Ok((
                current.generation,
                current.activation_version,
                lease,
                current.qualified_worker_pool_id,
            )))
        },
    )
    .await?;
    let (generation, activation_version, lease, qualified_worker_pool_id) = view.value;
    Ok(ReportSnapshot {
        cut,
        root_applied,
        worker_applied: view.applied,
        observed: view.observed,
        generation,
        activation_version,
        lease,
        qualified_worker_pool_id,
    })
}

/// Authorize one exact current Ready Worker fence report with fresh ReadIndex
/// and unchanged re-authorization. No CoordinatorFence is synthesized.
pub(crate) async fn report_worker_soft_telemetry(
    root: &ActualRaft,
    worker: &ActualRaft,
    route: MetaScopeRoute,
    worker_id: String,
    expected: WorkerFence,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerSoftTelemetryStamp, ReadFailure> {
    if route.scope_id != WORKER_REGISTRY_SCOPE
        || worker_id.is_empty()
        || expected.identity.worker_id != worker_id
    {
        return Err(ReadFailure::PermissionDenied);
    }
    expected
        .validate()
        .map_err(|_| ReadFailure::PermissionDenied)?;
    let before = report_snapshot(
        root,
        worker,
        &route,
        &worker_id,
        &expected,
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let expires = before.lease.expires_at.min(before.cut.ordinary_floor.1);
    let bounded = short_deadline_until(deadline, expires, clock.as_ref())?;
    let after = report_snapshot(
        root,
        worker,
        &route,
        &worker_id,
        &expected,
        certificate,
        bounded,
        clock.clone(),
    )
    .await?;
    if before.cut != after.cut
        || !before.root_applied.at_or_before(after.root_applied)
        || !before.worker_applied.at_or_before(after.worker_applied)
        || before.generation != after.generation
        || before.activation_version != after.activation_version
        || before.lease != after.lease
        || before.qualified_worker_pool_id != after.qualified_worker_pool_id
        || after.observed < before.observed
    {
        return Err(ReadFailure::Unavailable);
    }
    check_publication(deadline, clock.as_ref(), after.observed, bounded.absolute)?;
    let binding = WorkerSoftTelemetryStamp {
        route: after.cut.target,
        generation: after.generation,
        activation_version: after.activation_version,
        applied: after.worker_applied,
        observed_at: after.observed,
        expires_at: bounded.absolute,
        worker_id,
        fence: after.lease.fence.clone(),
        static_revision: after.lease.registration_revision,
        static_record_sha256: after.lease.registration_record_sha256,
        lease_revision: after.lease.revision,
        lease_expires_at: after.lease.expires_at,
    };
    binding.validate().map_err(|_| ReadFailure::Unavailable)?;
    Ok(binding)
}

/// Coordinator read uses the existing exact point-read authorization plus the
/// current Ready non-expired Worker lease and fresh re-authorization.
pub(crate) async fn read_worker_soft_telemetry(
    root: &ActualRaft,
    coordinator: &ActualRaft,
    worker: &ActualRaft,
    route: MetaScopeRoute,
    worker_id: String,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerTelemetryReadAuthorization, ReadFailure> {
    if route.scope_id != WORKER_REGISTRY_SCOPE || worker_id.is_empty() {
        return Err(ReadFailure::StaleRoute);
    }
    let before = authorize(
        root,
        coordinator,
        route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let deadline = short_deadline_until(deadline, before.authority_expires_at(), clock.as_ref())?;
    let lookup = before.clone();
    let route_view = route.clone();
    let worker_id_view = worker_id.clone();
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
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route_view,
            )? {
                return Ok(Err(e));
            }
            let current = match load_current_worker(
                inner,
                view,
                selected,
                applied,
                observed,
                &route_view,
                &worker_id_view,
            )? {
                Ok(current) => current,
                Err(e) => return Ok(Err(e)),
            };
            let member = current
                .lease
                .filter(|lease| {
                    lease.lifecycle == WorkerLifecycle::Ready && lease.expires_at > observed
                })
                .map(|lease| WorkerTelemetryReadMember { lease });
            let expires_at = member.as_ref().map_or(deadline.absolute, |m| {
                deadline.absolute.min(m.lease.expires_at)
            });
            let revision = WorkerReadRevision {
                route: route_view,
                activation_version: current.activation_version,
                generation: current.generation,
                applied,
                observed_at: observed,
                expires_at,
            };
            Ok(Ok((revision, member)))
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
    if !before.unchanged_at(&after, selected.observed) {
        return Err(ReadFailure::Unavailable);
    }
    let (revision, member) = selected.value;
    check_publication(
        deadline,
        clock.as_ref(),
        after.observed,
        revision.expires_at,
    )?;
    Ok(WorkerTelemetryReadAuthorization {
        revision,
        member,
        reauthorized_at: after.observed,
    })
}
