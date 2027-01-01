//! Select the Root enrollment, permanent process and authorized routes
//! on the same pinned, ready directory revision.
use super::{
    decode_group, decode_scope, err, exact_membership, exact_scope, require_live_ordinary_floor,
    require_qualified_scope, require_ready_root, with_verified_view, ActualRaft, Arc, DirectoryCut,
    Inner, MetaScopeRoute, PersistedLogId, ReadDeadline, ReadFailure, ReadView,
    RootActorEnrollment, Selected, TrustedReadClock, WorkerSelfCut, COORDINATOR_REGISTRY_SCOPE,
    ROOT_DIRECTORY_SCOPE,
};
use meta_protocol::root::directory::{self, RootActorProcess, RootActorRole};
use meta_storage::Family;
use std::io;

pub(super) enum Request {
    Coordinator {
        ordinary: bool,
    },
    TaskWindow {
        ordinary: bool,
    },
    WorkerSelf(String),
    Point {
        worker_id: String,
        constrained: bool,
    },
}

pub(super) enum Selection {
    Coordinator(DirectoryCut),
    WorkerSelf(WorkerSelfCut),
}

fn enrollment_at(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    certificate: [u8; 32],
) -> io::Result<Option<(u64, RootActorEnrollment)>> {
    let key = directory::actor_enrollment_key(selected.generation, certificate).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(None);
    };
    let (revision, enrollment) = RootActorEnrollment::decode(&raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if revision > applied.index || enrollment.certificate_sha256 != certificate {
        return inner.corrupt("root actor enrollment key/revision mismatch");
    }
    Ok(Some((revision, enrollment)))
}

pub(super) async fn select_root(
    root: &ActualRaft,
    request: Request,
    target: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<crate::replica::read::PinnedResult<Selection>, ReadFailure> {
    if certificate == [0; 32] {
        return Err(ReadFailure::PermissionDenied);
    }
    with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = require_ready_root(inner, view, selected, applied)? {
                return Ok(Err(e));
            }
            // For a point request reject a foreign role or a constrained Worker
            // before consulting the requested route, just like a standalone probe.
            let (self_id, ordinary, actor, task_window) = match request {
                Request::Point {
                    worker_id,
                    constrained,
                } => {
                    let Some(actor) = enrollment_at(inner, view, selected, applied, certificate)?
                    else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    let id = match actor.1.role {
                        RootActorRole::Coordinator => None,
                        RootActorRole::Worker if !constrained => Some(worker_id),
                        _ => return Ok(Err(ReadFailure::PermissionDenied)),
                    };
                    (id, true, Some(actor), false)
                }
                Request::WorkerSelf(id) => (Some(id), true, None, false),
                Request::Coordinator { ordinary } => (None, ordinary, None, false),
                Request::TaskWindow { ordinary } => (None, ordinary, None, true),
            };
            let Some(root_scope) = decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let root_route = root_scope.binding().map_err(err)?;
            if root_scope.state != directory::RouteState::Active
                || root_scope.transfer_id.is_some()
                || root_route.group_id != group
                || root_route.cluster_incarnation != cluster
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
                &root_route,
            )? {
                return Ok(Err(e));
            }
            let Some(root_group) = decode_group(inner, view, selected, group, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            if let Err(e) = exact_membership(selected, &root_group, cluster, group, applied) {
                return Ok(Err(e));
            }
            if self_id.is_some() && target.cluster_incarnation != cluster {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let Some(target_scope) =
                decode_scope(inner, view, selected, &target.scope_id, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            if !target_scope.permits_ordinary(&target).map_err(err)? {
                return Ok(Err(ReadFailure::StaleRoute));
            }

            let coordinator = if self_id.is_none() {
                let Some(registry_scope) = decode_scope(
                    inner,
                    view,
                    selected,
                    COORDINATOR_REGISTRY_SCOPE,
                    cluster,
                    applied,
                )?
                else {
                    return Ok(Err(ReadFailure::Unavailable));
                };
                let registry = registry_scope.binding().map_err(err)?;
                if !registry_scope.permits_ordinary(&registry).map_err(err)? {
                    return Ok(Err(ReadFailure::Unavailable));
                }
                let Some(registry_group) =
                    decode_group(inner, view, selected, &registry.group_id, cluster, applied)?
                else {
                    return Ok(Err(ReadFailure::Unavailable));
                };

                Some((registry_scope, registry, registry_group))
            } else {
                None
            };
            let Some(target_group) =
                decode_group(inner, view, selected, &target.group_id, cluster, applied)?
            else {
                return Ok(Err(if self_id.is_some() {
                    ReadFailure::StaleRoute
                } else {
                    ReadFailure::Unavailable
                }));
            };
            let (enrollment_revision, enrollment) = match actor {
                Some(actor) => actor,
                None => match enrollment_at(inner, view, selected, applied, certificate)? {
                    Some(actor) => actor,
                    None => return Ok(Err(ReadFailure::PermissionDenied)),
                },
            };
            let permanent_process_sha256 =
                process_digest(inner, view, selected, applied, &enrollment)?;
            if let Some(worker_id) = self_id {
                if !enrollment.permits_worker_self_read(
                    &root_route,
                    &target,
                    certificate,
                    &worker_id,
                ) {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                if let Err(e) =
                    require_qualified_scope(inner, view, selected, &target_scope, applied)?
                {
                    return Ok(Err(e));
                }
                let ordinary_floor = match require_live_ordinary_floor(inner, view, observed)? {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };

                return Ok(Ok(Selection::WorkerSelf(WorkerSelfCut {
                    enrollment_revision,
                    enrollment,
                    permanent_process_sha256,
                    root: root_route,
                    target,
                    root_group,
                    target_group,
                    ordinary_floor,
                })));
            }
            let Some((registry_scope, registry, registry_group)) = coordinator else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            if task_window {
                if !enrollment.permits_task_window_read(&root_route, &target, certificate) {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
            } else if !enrollment.permits_coordinator_read(&root_route, &registry, &target, certificate) {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            for scope in [&target_scope, &registry_scope] {
                if let Err(e) = require_qualified_scope(inner, view, selected, scope, applied)? {
                    return Ok(Err(e));
                }
            }
            let ordinary_floor = if ordinary {
                require_live_ordinary_floor(inner, view, observed)?.ok()
            } else {
                None
            };

            Ok(Ok(Selection::Coordinator(DirectoryCut {
                enrollment_revision,
                enrollment,
                permanent_process_sha256,
                root: root_route,
                target: target.clone(),
                registry: if task_window { target } else { registry },
                root_group,
                registry_group: if task_window { target_group.clone() } else { registry_group },
                target_group,
                ordinary_floor,
            })))
        },
    )
    .await
}

fn process_digest(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    enrollment: &RootActorEnrollment,
) -> io::Result<meta_common::digest::Sha256Digest> {
    let process = RootActorProcess::for_actor(enrollment).map_err(err)?;
    let Some(process_raw) = view
        .read(
            Family::State,
            &process.key(selected.generation).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("root actor missing exact process index");
    };
    let (pr, index) = RootActorProcess::decode(&process_raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if pr > applied.index || index != process {
        return inner.corrupt("root actor process index mismatch");
    }

    Ok(meta_common::digest::sha256(&process_raw))
}
