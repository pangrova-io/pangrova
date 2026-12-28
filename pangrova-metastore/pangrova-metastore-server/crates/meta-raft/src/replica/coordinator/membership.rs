//! Actual current Coordinator enrollment and original membership receipt
//! authority before registration/Ready. Only the same enrolled TLS process
//! may mutate or resolve its original operation; no caller-assigned role.
mod endpoint;
mod point;
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::{decode_group, decode_scope, exact_membership, require_ready_root},
    read::deadline::ReadDeadline,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
};
use crate::ActualRaft;
pub(crate) use endpoint::read_endpoint;
pub use endpoint::CurrentCoordinatorEndpoint;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipIntent,
        CoordinatorMembershipReceipt, COORDINATOR_REGISTRY_SCOPE,
    },
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveLimits, ArchiveRoot,
    },
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, RouteState,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CurrentCoordinatorEnrollment {
    pub route: MetaScopeRoute,
    pub certificate: [u8; 32],
    pub enrollment_revision: u64,
    pub identity: CoordinatorIdentity,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    /// The exact registration CAS value, including an expired or retired member.
    /// Only a verified absence can produce None. This is never a lease or exit proof.
    pub member_fence: Option<CoordinatorFence>,
}
pub(super) struct SelectedCoordinator {
    certificate: [u8; 32],
    pub(super) enrollment_revision: u64,
    pub(super) identity: CoordinatorIdentity,
    pub(super) allowed_scopes: Vec<Vec<u8>>,
    activation: u64,
    archive: ArchiveRoot,
    limits: ArchiveLimits,
}
pub(super) fn selected_coordinator(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
) -> io::Result<Result<SelectedCoordinator, ReadFailure>> {
    if route.scope_id != COORDINATOR_REGISTRY_SCOPE
        || route.cluster_incarnation != cluster
        || route.group_id != group
        || certificate == [0; 32]
    {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    if let Err(e) = require_ready_root(inner, view, selected, applied)? {
        return Ok(Err(e));
    }
    let Some(marker_raw) = view
        .read(Family::HardState, ROOT_GENESIS_KEY)
        .map_err(err)?
    else {
        return inner.corrupt("root physical marker absent");
    };
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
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
        return Ok(Err(ReadFailure::StaleRoute));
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
    let Some(registry) = decode_scope(
        inner,
        view,
        selected,
        COORDINATOR_REGISTRY_SCOPE,
        cluster,
        applied,
    )?
    else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    if registry.state != RouteState::Active || registry.binding().map_err(err)? != *route {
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
    let g = selected.generation;
    let scope = COORDINATOR_REGISTRY_SCOPE;
    let Some(raw) = view
        .read(
            Family::State,
            &directory::actor_enrollment_key(g, certificate).map_err(err)?,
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
        return inner.corrupt("coordinator root enrollment key/revision mismatch");
    }
    if !actor.active
        || actor.role != RootActorRole::Coordinator
        || actor.cluster_incarnation != cluster
        || actor.root_authority_epoch != root_route.authority_epoch
        || actor.registry_authority_epoch != route.authority_epoch
        || actor.allowed_scopes.binary_search(&scope.to_vec()).is_err()
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let process = RootActorProcess::for_actor(&actor).map_err(err)?;
    let Some(process_raw) = view
        .read(Family::State, &process.key(g).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("coordinator root permanent process missing");
    };
    let (pr, index) = RootActorProcess::decode(&process_raw).map_err(err)?;
    if pr > applied.index || index != process {
        return inner.corrupt("coordinator root permanent process mismatch");
    }
    if let Err(e) = crate::replica::authority::selection::require_qualified_scope(
        inner, view, selected, &registry, applied,
    )? {
        return Ok(Err(e));
    }
    let allowed_scopes = actor.allowed_scopes;
    let identity = CoordinatorIdentity {
        coordinator_id: actor.logical_id,
        incarnation: actor.process_incarnation,
    };
    let Some(raw) = view
        .read(Family::State, &state::route_key(g, scope).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("coordinator selected physical route missing");
    };
    let (rr, r, activation) = state::decode_route(&raw).map_err(err)?;
    if rr > applied.index || r != *route {
        return inner.corrupt("coordinator selected route invalid");
    }
    let Some(raw) = view
        .read(
            Family::State,
            &state::receipt_budget_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("coordinator selected receipt budget missing");
    };
    let (br, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    if br > applied.index {
        return inner.corrupt("coordinator receipt budget future");
    }
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_retention_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("coordinator selected archive policy missing");
    };
    let (pr, policy) = ArchiveRetentionPolicy::decode(&raw).map_err(err)?;
    if pr > applied.index || policy.scope_id != scope {
        return inner.corrupt("coordinator archive policy mismatch");
    }
    let limits = policy.limits(&budget).map_err(err)?;
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_root_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("coordinator selected archive root missing");
    };
    let (ar, archive) = ArchiveRoot::decode(&raw, limits).map_err(err)?;
    if ar > applied.index || archive.scope_id != scope {
        return inner.corrupt("coordinator archive root mismatch");
    }
    Ok(Ok(SelectedCoordinator {
        certificate,
        enrollment_revision: rev,
        identity,
        allowed_scopes,
        activation,
        archive,
        limits,
    }))
}
fn exact_actor(c: &SelectedCoordinator, intent: &CoordinatorMembershipIntent) -> bool {
    c.certificate == intent.certificate_sha256
        && c.enrollment_revision == intent.enrollment_revision
        && c.identity == *intent.action.actor()
}
pub(crate) async fn read_enrollment(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CurrentCoordinatorEnrollment, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let c = match selected_coordinator(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
            )? {
                Ok(c) => c,
                Err(e) => return Ok(Err(e)),
            };
            let member_fence = c.member_fence(inner, view, selected.generation, applied, &route)?;
            Ok(Ok(CurrentCoordinatorEnrollment {
                route,
                certificate: c.certificate,
                enrollment_revision: c.enrollment_revision,
                identity: c.identity,
                applied,
                observed,
                member_fence,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn prepare(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    intent: CoordinatorMembershipIntent,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(InstantValue, u64, Option<ArchiveAdmissionEvidence>), ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let c = match selected_coordinator(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
            )? {
                Ok(c) => c,
                Err(e) => return Ok(Err(e)),
            };
            if !exact_actor(&c, &intent) {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            if let Err(e) = crate::replica::authority::selection::require_live_ordinary_floor(
                inner, view, observed,
            )? {
                return Ok(Err(e));
            }
            let evidence = if c.archive.count == 0 {
                Some(c.archive.empty_admission_evidence(c.limits).map_err(err)?)
            } else {
                None
            };
            Ok(Ok((observed, c.activation, evidence)))
        },
    )
    .await?;
    Ok(cut.value)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoordinatorOperationStatus {
    Receipt(CoordinatorMembershipReceipt),
    KnownMissing {
        applied: PersistedLogId,
        observed: InstantValue,
    },
    Unavailable,
}
pub(crate) async fn resolve(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    intent: CoordinatorMembershipIntent,
    digest: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorOperationStatus, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let c = match selected_coordinator(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
            )? {
                Ok(c) => c,
                Err(e) => return Ok(Err(e)),
            };
            if !exact_actor(&c, &intent) || intent.digest().map_err(err)? != digest {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let key = state::receipt_key(
                selected.generation,
                COORDINATOR_REGISTRY_SCOPE,
                &intent.operation_id,
            )
            .map_err(err)?;
            let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
                return Ok(Ok(if c.archive.count == 0 {
                    CoordinatorOperationStatus::KnownMissing { applied, observed }
                } else {
                    CoordinatorOperationStatus::Unavailable
                }));
            };
            let r = state::decode_operation_receipt(
                &raw,
                c.limits.max_receipt_payload,
                c.limits.max_roster_anchors,
            )
            .map_err(err)?;
            if r.operation_id().map_err(err)? != intent.operation_id
                || r.applied_revision().map_err(err)? > applied.index
            {
                return inner.corrupt("coordinator original operation key/revision mismatch");
            }
            let OperationReceipt::CoordinatorMembership(r) = r else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if r.intent_sha256 != digest
                || r.fence.identity != c.identity
                || r.absolute_deadline != intent.absolute_deadline
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(CoordinatorOperationStatus::Receipt(r)))
        },
    )
    .await?;
    Ok(cut.value)
}
