//! Actual original Worker self-membership admission and original receipt
//! resolution. Root actor and Worker singleton scope are intentionally the
//! same current selected group; cross-group prechecks grant no mutation.
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::{decode_group, decode_scope, exact_membership, require_ready_root},
    read::deadline::ReadDeadline,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
    worker::view::WorkerReadRevision,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveLimits, ArchiveRoot,
    },
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, RouteState,
        ROOT_DIRECTORY_SCOPE,
    },
    state::{self, OperationReceipt, ReceiptBudget},
    worker::{
        WorkerAdmissionAuthority, WorkerIdentity, WorkerOutcome, WorkerReceipt,
        WORKER_REGISTRY_SCOPE,
    },
};
use meta_storage::{Family, ReadView};
use sha2::{Digest, Sha256};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn actor_cut(
    current: &WorkerMutationCut,
    route: &MetaScopeRoute,
) -> meta_protocol::receipt::admission::ReceiptAdmissionActorCut {
    use meta_protocol::receipt::admission::ReceiptAdmissionActorCut;
    let a = &current.authority;
    ReceiptAdmissionActorCut {
        certificate_sha256: a.certificate_sha256,
        enrollment_revision: a.enrollment_revision,
        enrollment_sha256: a.enrollment_sha256,
        permanent_process_sha256: a.permanent_process_sha256,
        root_route: current.root_route.clone(),
        registry_route: route.clone(),
        scope_route: route.clone(),
        coordinator: None,
    }
}
struct WorkerMutationCut {
    root_route: MetaScopeRoute,
    qualified_worker_pool_id: Option<String>,
    identity: WorkerIdentity,
    authority: WorkerAdmissionAuthority,
    revision: WorkerReadRevision,
    archive_root: ArchiveRoot,
    archive_limits: ArchiveLimits,
}
fn selected_worker_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: meta_protocol::storage::PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
) -> io::Result<Result<WorkerMutationCut, ReadFailure>> {
    if route.scope_id != WORKER_REGISTRY_SCOPE
        || route.group_id != group
        || route.cluster_incarnation != cluster
        || certificate == [0; 32]
    {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    if let Err(e) = require_ready_root(inner, view, selected, applied)? {
        return Ok(Err(e));
    }
    let Some(marker_raw) = view
        .read(
            Family::HardState,
            meta_protocol::root::genesis::ROOT_GENESIS_KEY,
        )
        .map_err(err)?
    else {
        return inner.corrupt("worker self root marker absent");
    };
    let marker =
        meta_protocol::root::genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(applied))
    {
        return Ok(Err(ReadFailure::Unavailable));
    }

    let Some(root) = decode_scope(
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
    let root_route = root.binding().map_err(err)?;
    if root.state != RouteState::Active
        || root.transfer_id.is_some()
        || root_route.group_id != group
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
    let Some(worker_scope) = decode_scope(
        inner,
        view,
        selected,
        WORKER_REGISTRY_SCOPE,
        cluster,
        applied,
    )?
    else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    if worker_scope.state != RouteState::Active || worker_scope.binding().map_err(err)? != *route {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    if let Err(e) = exact_scope(
        inner, view, selected, cluster, group, applied, observed, route,
    )? {
        return Ok(Err(e));
    }
    let Some(descriptor) = decode_group(inner, view, selected, group, cluster, applied)? else {
        return Ok(Err(ReadFailure::Unavailable));
    };
    if let Err(e) = exact_membership(selected, &descriptor, cluster, group, applied) {
        return Ok(Err(e));
    }
    let Some(raw) = view
        .read(
            Family::State,
            &directory::actor_enrollment_key(selected.generation, certificate).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if rev > applied.index || actor.certificate_sha256 != certificate {
        return inner.corrupt("worker self root enrollment key/revision mismatch");
    }
    if !actor.active
        || actor.role != RootActorRole::Worker
        || actor.cluster_incarnation != cluster
        || actor.root_authority_epoch != root_route.authority_epoch
        || actor.registry_authority_epoch != route.authority_epoch
        || actor.allowed_scopes.as_slice() != [WORKER_REGISTRY_SCOPE.to_vec()]
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let process = RootActorProcess::for_actor(&actor).map_err(err)?;
    let Some(process_raw) = view
        .read(
            Family::State,
            &process.key(selected.generation).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("worker self root enrollment missing process index");
    };
    let (pr, index) = RootActorProcess::decode(&process_raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if pr > applied.index || index != process {
        return inner.corrupt("worker self root process identity mismatch");
    }
    if let Err(e) = crate::replica::authority::selection::require_qualified_scope(
        inner,
        view,
        selected,
        &worker_scope,
        applied,
    )? {
        return Ok(Err(e));
    }
    let Ok(identity) = actor.worker_identity() else {
        return inner.corrupt("worker self enrollment identity malformed");
    };
    let authority = WorkerAdmissionAuthority {
        certificate_sha256: certificate,
        enrollment_revision: rev,
        enrollment_sha256: Sha256::digest(&raw).into(),
        root_authority_epoch: root_route.authority_epoch,
        registry_authority_epoch: route.authority_epoch,
        permanent_process_sha256: Sha256::digest(&process_raw).into(),
    };
    let g = selected.generation;
    let scope = WORKER_REGISTRY_SCOPE;
    let Some(route_raw) = view
        .read(Family::State, &state::route_key(g, scope).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("worker physical route missing");
    };
    let (rr, r, activation_version) = state::decode_route(&route_raw).map_err(err)?;
    if rr > applied.index || r != *route {
        return inner.corrupt("worker physical route mismatch");
    }
    let Some(budget) = view
        .read(
            Family::State,
            &state::receipt_budget_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("worker receipt budget missing");
    };
    let (br, budget) = ReceiptBudget::decode(&budget).map_err(err)?;
    if br > applied.index {
        return inner.corrupt("worker receipt budget beyond applied");
    }
    let Some(policy) = view
        .read(
            Family::State,
            &state::archive_retention_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("worker archive policy missing");
    };
    let (pr, policy) = ArchiveRetentionPolicy::decode(&policy).map_err(err)?;
    if pr > applied.index || policy.scope_id != scope {
        return inner.corrupt("worker archive policy mismatch");
    };
    let archive_limits = policy.limits(&budget).map_err(err)?;
    let Some(root_raw) = view
        .read(
            Family::State,
            &state::archive_root_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("worker archive root missing");
    };
    let (ar, archive_root) = ArchiveRoot::decode(&root_raw, archive_limits).map_err(err)?;
    if ar > applied.index || archive_root.scope_id != scope {
        return inner.corrupt("worker archive root mismatch");
    }
    let cap = InstantValue {
        epoch_second: deadline
            .start_wall
            .epoch_second
            .checked_add(5)
            .ok_or_else(|| err("worker read wall cap overflow"))?,
        nano: deadline.start_wall.nano,
    };
    let expires_at = deadline.absolute.min(cap);
    Ok(Ok(WorkerMutationCut {
        root_route,
        qualified_worker_pool_id: actor.qualified_worker_pool_id,
        identity,
        authority,
        revision: WorkerReadRevision {
            route: route.clone(),
            activation_version,
            generation: g,
            applied,
            observed_at: observed,
            expires_at,
        },
        archive_root,
        archive_limits,
    }))
}
/// Reuses the original current Worker transport selection. A small Resolve
/// has no original mutation body; its current exact identity/pool is still
/// independently selected and later compared to the archived original.
pub(in crate::replica) struct ColdWorkerActor {
    pub(in crate::replica) facts: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
    pub(in crate::replica) identity: WorkerIdentity,
    pub(in crate::replica) pool: Option<String>,
    pub(in crate::replica) expires: InstantValue,
}
#[allow(clippy::too_many_arguments)]
pub(in crate::replica) fn select_cold_worker_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: meta_protocol::storage::PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    intent: Option<&meta_protocol::receipt::admission::ReceiptAdmissionIntent>,
    mutation: bool,
    deadline: ReadDeadline,
) -> io::Result<Result<ColdWorkerActor, ReadFailure>> {
    use meta_protocol::receipt::admission::ReceiptAdmissionIntent;
    let current = match selected_worker_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        route,
        certificate,
        deadline,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    if let Some(intent) = intent {
        match intent {
            ReceiptAdmissionIntent::WorkerMutation(v)
                if mutation && v.identity == current.identity && v.scope_id == route.scope_id =>
            {
                ()
            }
            ReceiptAdmissionIntent::WorkerResolve { .. } if !mutation => (),
            _ => return Ok(Err(ReadFailure::PermissionDenied)),
        }
    }
    let mut expires = current.revision.expires_at;
    if mutation {
        let (_, floor_deadline) =
            match crate::replica::authority::selection::require_live_ordinary_floor(
                inner, view, observed,
            )? {
                Ok(floor) => floor,
                Err(e) => return Ok(Err(e)),
            };
        expires = expires.min(floor_deadline);
    }
    let facts = actor_cut(&current, route);
    Ok(Ok(ColdWorkerActor {
        facts,
        identity: current.identity,
        pool: current.qualified_worker_pool_id,
        expires,
    }))
}
pub(crate) struct WorkerPreparedMutation {
    pub publication: crate::replica::ReadPublication,
    pub identity: WorkerIdentity,
    pub authority: WorkerAdmissionAuthority,
    pub activation: u64,
    pub observed: InstantValue,
    pub evidence: Option<ArchiveAdmissionEvidence>,
    pub cold_actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
}
pub(crate) async fn prepare_worker_mutation(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerPreparedMutation, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match selected_worker_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
                deadline,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let (_, floor_deadline) =
                match crate::replica::authority::selection::require_live_ordinary_floor(
                    inner, view, observed,
                )? {
                    Ok(floor) => floor,
                    Err(e) => return Ok(Err(e)),
                };
            let evidence = if current.archive_root.count == 0 {
                Some(
                    current
                        .archive_root
                        .empty_admission_evidence(current.archive_limits)
                        .map_err(err)?,
                )
            } else {
                None
            };
            let cold_actor = actor_cut(&current, &route);
            Ok(Ok(WorkerPreparedMutation {
                publication: crate::replica::ReadPublication::new(
                    deadline,
                    observed,
                    current.revision.expires_at.min(floor_deadline),
                ),
                identity: current.identity,
                authority: current.authority,
                activation: current.revision.activation_version,
                observed,
                evidence,
                cold_actor,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
#[derive(Debug)]
pub enum WorkerOperationStatus {
    Receipt(WorkerReceipt),
    KnownMissing { revision: WorkerReadRevision },
    Unavailable,
}
pub(crate) struct WorkerResolveOutcome {
    pub status: WorkerOperationStatus,
    pub publication: crate::replica::ReadPublication,
    pub actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
    pub activation_version: u64,
}
pub(crate) async fn resolve_worker_operation(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    operation_id: Vec<u8>,
    intent_sha256: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerResolveOutcome, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match selected_worker_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
                deadline,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let actor = actor_cut(&current, &route);
            let activation_version = current.revision.activation_version;
            let expires = current.revision.expires_at;
            let key = state::receipt_key(selected.generation, WORKER_REGISTRY_SCOPE, &operation_id)
                .map_err(err)?;
            let status = match view.read(Family::Auxiliary, &key).map_err(err)? {
                None => {
                    if current.archive_root.count == 0 {
                        WorkerOperationStatus::KnownMissing {
                            revision: current.revision,
                        }
                    } else {
                        WorkerOperationStatus::Unavailable
                    }
                }
                Some(raw) => {
                    let receipt = state::decode_operation_receipt(
                        &raw,
                        current.archive_limits.max_receipt_payload,
                        current.archive_limits.max_roster_anchors,
                    )
                    .map_err(err)?;
                    if receipt.operation_id().map_err(err)? != operation_id
                        || receipt.applied_revision().map_err(err)? > applied.index
                    {
                        return inner.corrupt("worker receipt key/revision mismatch");
                    };
                    let OperationReceipt::Worker(receipt) = receipt else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    if receipt.identity != current.identity
                        || receipt.intent_sha256 != intent_sha256
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    if receipt
                        .require_qualified_pool(current.qualified_worker_pool_id.as_deref())
                        .is_err()
                    {
                        return inner.corrupt(
                            "worker receipt qualified pool differs from permanent enrollment",
                        );
                    };
                    if receipt.outcome == WorkerOutcome::NotAdmitted {
                        return inner
                            .corrupt("ephemeral Worker NotAdmitted in original durable receipt");
                    };
                    WorkerOperationStatus::Receipt(receipt)
                }
            };
            Ok(Ok((status, expires, actor, activation_version)))
        },
    )
    .await?;
    let (status, expires, actor, activation_version) = cut.value;
    Ok(WorkerResolveOutcome {
        status,
        publication: crate::replica::ReadPublication::new(deadline, cut.observed, expires),
        actor,
        activation_version,
    })
}
