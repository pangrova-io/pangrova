//! Original co-located execution authority. No expired/missing equivalence,
//! caller-supplied role, or archive-absence inference.
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::{self, VerifiedActorContext},
    read::deadline::ReadDeadline,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
};
use crate::{replica::ReadPublication, ActualRaft};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::CoordinatorFence,
    execution::owner::{ExecutionOwnerIntent, ExecutionOwnerReceipt},
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveLimits, ArchiveRoot,
    },
    root::directory::EXECUTION_OWNER_SCOPE,
    state::{self, AnchorState, OperationReceipt, OwnerIndex, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(in crate::replica) fn require_route(route: &MetaScopeRoute) -> Result<(), ReadFailure> {
    if route.scope_id != EXECUTION_OWNER_SCOPE || route.validate().is_err() {
        Err(ReadFailure::StaleRoute)
    } else {
        Ok(())
    }
}
pub(in crate::replica) async fn authorization(
    root: &ActualRaft,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    require_route(route)?;
    let v = selection::authorize(root, root, route.clone(), certificate, deadline, clock).await?;
    if v.cut.root.group_id != route.group_id || v.cut.registry.group_id != route.group_id {
        return Err(ReadFailure::StaleRoute);
    }
    Ok(v)
}
/// The last ReadIndex may complete after the Coordinator lease expires.
/// Check the caller deadline and lease at one final instant for every result,
/// including known absence and replayed receipts.
pub(in crate::replica) async fn task_window_authorization(
    root: &ActualRaft,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    require_route(route)?;
    let v = selection::authorize_task_window(root, root, route.clone(), certificate, deadline, clock).await?;
    if v.cut.root.group_id != route.group_id || v.cut.registry.group_id != route.group_id {
        return Err(ReadFailure::StaleRoute);
    }
    Ok(v)
}

pub(in crate::replica) async fn finish(
    root: &ActualRaft,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    before: &VerifiedActorContext,
    observed: InstantValue,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ReadPublication, ReadFailure> {
    let after = if before.task_window {
        task_window_authorization(root, route, certificate, deadline, clock.clone()).await?
    } else {
        authorization(root, route, certificate, deadline, clock.clone()).await?
    };
    verify_publication(before, &after, observed, deadline, clock.as_ref())
}

fn verify_publication(
    before: &VerifiedActorContext,
    after: &VerifiedActorContext,
    observed: InstantValue,
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
) -> Result<ReadPublication, ReadFailure> {
    if !before.unchanged_at(after, observed) {
        return Err(ReadFailure::Unavailable);
    }
    let publication = ReadPublication::new(deadline, after.observed, after.authority_expires_at());
    publication.check(clock)?;
    Ok(publication)
}
pub(in crate::replica) fn check_selected(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    ctx: &VerifiedActorContext,
) -> io::Result<Result<(), ReadFailure>> {
    if observed < ctx.observed
        || !ctx.registry_applied.at_or_before(applied)
        || observed >= ctx.member_expires_at
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    if let Err(e) =
        selection::exact_membership(selected, &ctx.cut.target_group, cluster, group, applied)
    {
        return Ok(Err(e));
    }
    if let Err(e) = exact_scope(
        inner, view, selected, cluster, group, applied, observed, route,
    )? {
        return Ok(Err(e));
    }
    let Some(raw) = view
        .read(
            Family::HardState,
            meta_protocol::root::genesis::ROOT_GENESIS_KEY,
        )
        .map_err(err)?
    else {
        return inner.corrupt("execution root retention marker absent");
    };
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(applied))
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    Ok(Ok(()))
}
/// Same exact existing Coordinator ReadIndex/fence proof, either original
/// live mutation or explicit read-only receipt resolution.
pub(in crate::replica) async fn cold_execution_authorization(
    root: &ActualRaft,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    intent: Option<&meta_protocol::receipt::admission::ReceiptAdmissionIntent>,
    mutation: bool,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    require_route(route)?;
    let task_window = intent.is_some_and(|intent| {
        matches!(
            intent,
            meta_protocol::receipt::admission::ReceiptAdmissionIntent::TaskWindow { .. }
        )
    });
    let current = match (mutation, task_window) {
        (true, true) => {
            selection::authorize_task_window_live(root, root, route.clone(), certificate, deadline, clock)
                .await?
        }
        (true, false) => {
            selection::authorize_live(root, root, route.clone(), certificate, deadline, clock).await?
        }
        (false, true) => {
            task_window_authorization(root, route, certificate, deadline, clock).await?
        }
        (false, false) => authorization(root, route, certificate, deadline, clock).await?,
    };
    if let Some(intent) = intent {
        match intent {
            meta_protocol::receipt::admission::ReceiptAdmissionIntent::Execution {
                intent,
                resolve,
            } if *resolve != mutation && intent.owner == current.fence => {}
            meta_protocol::receipt::admission::ReceiptAdmissionIntent::TaskWindow {
                intent,
                resolve,
            } if *resolve != mutation && intent.owner == current.fence => {}
            _ => return Err(ReadFailure::PermissionDenied),
        }
    }
    Ok(current)
}
pub(in crate::replica) fn cold_execution_facts(
    v: &VerifiedActorContext,
) -> io::Result<meta_protocol::receipt::admission::ReceiptAdmissionActorCut> {
    use meta_protocol::receipt::admission::{ReceiptAdmissionActorCut, ReceiptCoordinatorCut};
    use sha2::{Digest, Sha256};
    Ok(ReceiptAdmissionActorCut {
        certificate_sha256: v.certificate,
        enrollment_revision: v.cut.enrollment_revision,
        enrollment_sha256: Sha256::digest(
            v.cut
                .enrollment
                .encode(v.cut.enrollment_revision)
                .map_err(err)?,
        )
        .into(),
        permanent_process_sha256: v.cut.permanent_process_sha256,
        root_route: v.cut.root.clone(),
        registry_route: v.cut.registry.clone(),
        scope_route: v.cut.target.clone(),
        coordinator: Some(ReceiptCoordinatorCut {
            fence: v.fence.clone(),
            member_revision: v.member_revision,
            credential_revision: v.credential_revision,
            expires_at: v.member_expires_at,
        }),
    })
}
pub(in crate::replica) fn selected_archive(
    inner: &Inner,
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
) -> io::Result<(u64, ArchiveRoot, ArchiveLimits)> {
    let need = |key: &[u8]| {
        view.read(Family::State, key)
            .map_err(err)?
            .ok_or_else(|| err("execution scope missing original selected row"))
    };
    let (rr, actual, activation) = state::decode_route(&need(
        &state::route_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?,
    )?)
    .map_err(err)?;
    let (br, budget) = ReceiptBudget::decode(&need(
        &state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?,
    )?)
    .map_err(err)?;
    let (pr, policy) = ArchiveRetentionPolicy::decode(&need(
        &state::archive_retention_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?,
    )?)
    .map_err(err)?;
    let limits = policy.limits(&budget).map_err(err)?;
    let (ar, archive) = ArchiveRoot::decode(
        &need(&state::archive_root_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?)?,
        limits,
    )
    .map_err(err)?;
    if [rr, br, pr, ar].iter().any(|value| *value > applied.index)
        || actual != *route
        || policy.scope_id != EXECUTION_OWNER_SCOPE
        || archive.scope_id != EXECUTION_OWNER_SCOPE
    {
        return inner.corrupt("execution selected archive/route mismatch");
    }
    Ok((activation, archive, limits))
}
pub(crate) struct PreparedExecution {
    pub enrollment_revision: u64,
    pub observed: InstantValue,
    pub activation: u64,
    pub evidence: Option<ArchiveAdmissionEvidence>,
    pub publication: ReadPublication,
    pub cold_actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
}

pub(crate) async fn prepare(
    root: &ActualRaft,
    route: &MetaScopeRoute,
    owner: &CoordinatorFence,
    certificate: [u8; 32],
    task_window: bool,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<PreparedExecution, ReadFailure> {
    require_route(route)?;
    let before = if task_window {
        selection::authorize_task_window_live(root, root, route.clone(), certificate, deadline, clock.clone())
            .await?
    } else {
        selection::authorize_live(
            root,
            root,
            route.clone(),
            certificate,
            deadline,
            clock.clone(),
        )
        .await?
    };
    if &before.fence != owner {
        return Err(ReadFailure::PermissionDenied);
    }
    let route_copy = route.clone();
    let context = before.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = check_selected(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route_copy,
                &context,
            )? {
                return Ok(Err(e));
            }
            let (activation, archive, limits) =
                selected_archive(inner, view, selected.generation, applied, &route_copy)?;
            let evidence = if archive.count == 0 {
                Some(archive.empty_admission_evidence(limits).map_err(err)?)
            } else {
                None
            };
            Ok(Ok((activation, evidence)))
        },
    )
    .await?;
    let after = if task_window {
        selection::authorize_task_window_live(root, root, route.clone(), certificate, deadline, clock.clone())
            .await?
    } else {
        selection::authorize_live(
            root,
            root,
            route.clone(),
            certificate,
            deadline,
            clock.clone(),
        )
        .await?
    };
    let publication = verify_publication(&before, &after, cut.observed, deadline, clock.as_ref())?;
    Ok(PreparedExecution {
        enrollment_revision: after.cut.enrollment_revision,
        observed: after.observed,
        activation: cut.value.0,
        evidence: cut.value.1,
        publication,
        cold_actor: cold_execution_facts(&after).map_err(|_| ReadFailure::PermissionDenied)?,
    })
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecutionOperationStatus {
    Receipt(ExecutionOwnerReceipt),
    KnownMissing {
        applied: PersistedLogId,
        observed: InstantValue,
    },
    Unavailable,
}
/// A local answer is final. An archive lookup carries the original
/// execution authority and activation selected under the same ReadIndex.
pub(crate) enum ReceiptResolution<T> {
    Known(T),
    Archived {
        actor: Box<meta_protocol::receipt::admission::ReceiptAdmissionActorCut>,
        activation: u64,
    },
}

pub(crate) async fn resolve(
    root: &ActualRaft,
    route: MetaScopeRoute,
    intent: ExecutionOwnerIntent,
    digest: [u8; 32],
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(ReceiptResolution<ExecutionOperationStatus>, ReadPublication), ReadFailure> {
    let before = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    if before.fence != intent.owner
        || intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest
    {
        return Err(ReadFailure::PermissionDenied);
    }
    resolve_receipt(
        root,
        before,
        deadline,
        clock,
        intent.operation_id.clone(),
        |applied, observed| ExecutionOperationStatus::KnownMissing { applied, observed },
        move |receipt| {
            let OperationReceipt::ExecutionOwner(receipt) = receipt else {
                return Err(ReadFailure::PermissionDenied);
            };
            if receipt.intent_sha256 != digest || receipt.require_replay(&intent).is_err() {
                return Err(ReadFailure::PermissionDenied);
            }
            Ok(ExecutionOperationStatus::Receipt(receipt))
        },
    )
    .await
}

/// ExecutionOwner and TaskWindow share a receipt key space, archive and
/// publication fence. Each domain still validates its own replay payload.
pub(in crate::replica) async fn resolve_receipt<T: Send + 'static>(
    root: &ActualRaft,
    before: VerifiedActorContext,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    operation_id: Vec<u8>,
    missing: fn(PersistedLogId, InstantValue) -> T,
    replay: impl FnOnce(OperationReceipt) -> Result<T, ReadFailure> + Send + 'static,
) -> Result<(ReceiptResolution<T>, ReadPublication), ReadFailure> {
    let ctx = before.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = check_selected(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &ctx.cut.target,
                &ctx,
            )? {
                return Ok(Err(e));
            }
            let (activation, archive, limits) =
                selected_archive(inner, view, selected.generation, applied, &ctx.cut.target)?;
            let key = state::receipt_key(selected.generation, EXECUTION_OWNER_SCOPE, &operation_id)
                .map_err(err)?;
            let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
                return Ok(Ok(if archive.count == 0 {
                    ReceiptResolution::Known(missing(applied, observed))
                } else {
                    ReceiptResolution::Archived {
                        actor: Box::new(cold_execution_facts(&ctx)?),
                        activation,
                    }
                }));
            };
            let receipt = state::decode_operation_receipt(
                &raw,
                limits.max_receipt_payload,
                limits.max_roster_anchors,
            )
            .map_err(err)?;
            if receipt.operation_id().map_err(err)? != operation_id
                || receipt.applied_revision().map_err(err)? > applied.index
            {
                return inner.corrupt("execution original receipt key/revision mismatch");
            }
            Ok(replay(receipt).map(ReceiptResolution::Known))
        },
    )
    .await?;
    let publication = finish(
        root,
        &before.cut.target,
        before.certificate,
        &before,
        cut.observed,
        deadline,
        clock,
    )
    .await?;
    Ok((cut.value, publication))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionOwnership {
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub anchor: Option<AnchorState>,
    pub retirement_ready: bool,
    pub resumable_shuffle: bool,
}
pub(crate) async fn read_ownership(
    root: &ActualRaft,
    route: MetaScopeRoute,
    execution_id: String,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(ExecutionOwnership, ReadPublication), ReadFailure> {
    if state::execution_owner_scope(&execution_id).map_err(|_| ReadFailure::PermissionDenied)?
        != EXECUTION_OWNER_SCOPE
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let before = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    let ctx = before.clone();
    let r = route.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = check_selected(
                inner, view, selected, cluster, group, applied, observed, &r, &ctx,
            )? {
                return Ok(Err(e));
            }
            let key =
                state::authoritative_anchor_key(selected.generation, &execution_id).map_err(err)?;
            let anchor = if let Some(raw) = view.read(Family::State, &key).map_err(err)? {
                let (rev, a) = AnchorState::decode(&raw).map_err(err)?;
                if rev > applied.index || a.anchor.execution_id != execution_id {
                    return inner.corrupt("execution ownership primary mismatch");
                }
                let ik = state::authoritative_owner_index_key(
                    selected.generation,
                    &a.anchor.owner_id,
                    &a.anchor.owner_incarnation,
                    &execution_id,
                )
                .map_err(err)?;
                let Some(raw) = view.read(Family::Auxiliary, &ik).map_err(err)? else {
                    return inner.corrupt("execution ownership reverse absent");
                };
                let (ir, index) = OwnerIndex::decode(&raw).map_err(err)?;
                if ir != rev
                    || ir > applied.index
                    || index.token != a.anchor.fencing_token
                    || index.version != a.version
                {
                    return inner.corrupt("execution ownership reverse mismatch");
                }
                Some(a)
            } else {
                None
            };
            let retirement_ready = match &anchor {
                Some(anchor) => meta_state_machine::retirement_ready(
                    view,
                    selected.generation,
                    applied,
                    anchor,
                    observed,
                )?,
                None => false,
            };
            let resumable_shuffle = match &anchor {
                Some(anchor) if anchor.anchor.expires_at <= observed => {
                    meta_state_machine::resumable_shuffle(
                        view, selected.generation, applied, anchor, observed,
                        &mut meta_storage::AtomicBatch::new(inner.limits),
                    )?
                }
                _ => false,
            };
            Ok(Ok(ExecutionOwnership {
                retirement_ready,
                resumable_shuffle,
                applied,
                observed,
                anchor,
            }))
        },
    )
    .await?;
    let publication = finish(
        root,
        &route,
        certificate,
        &before,
        cut.observed,
        deadline,
        clock,
    )
    .await?;
    Ok((cut.value, publication))
}

/// Exact historical term from one authorized execution cut. Loss of the
/// current lease does not erase its last fencing epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeadershipObservation {
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub term: Option<meta_protocol::execution::owner::LeadershipTerm>,
}

pub(crate) async fn read_leadership(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    purpose: meta_protocol::execution::owner::LeadershipPurpose,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(LeadershipObservation, ReadPublication), ReadFailure> {
    use meta_protocol::execution::owner::LeadershipTerm;
    let before = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    let ctx = before.clone();
    let r = route.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(failure) = check_selected(
                inner, view, selected, cluster, group, applied, observed, &r, &ctx,
            )? {
                return Ok(Err(failure));
            }
            let key = purpose.key(selected.generation).map_err(err)?;
            let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
                if purpose.table().is_some() {
                    return Ok(Ok(LeadershipObservation {
                        applied,
                        observed,
                        term: None,
                    }));
                }
                return inner.corrupt("leadership term slot absent");
            };
            let (revision, term) = LeadershipTerm::decode_slot(&raw, purpose).map_err(err)?;
            if revision > applied.index {
                return inner.corrupt("leadership term above selected execution cut");
            }
            Ok(Ok(LeadershipObservation {
                applied,
                observed,
                term,
            }))
        },
    )
    .await?;
    let publication = finish(
        root,
        &route,
        certificate,
        &before,
        cut.observed,
        deadline,
        clock,
    )
    .await?;
    Ok((cut.value, publication))
}
