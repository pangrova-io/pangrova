//! Actual SourceAuthority preflight and status. A single selected current
//! co-located root/registry/source read, and the same state-owner transport
//! and original action qualification before any receipt disclosure.
mod caller;
mod cdc;
mod mutation;
pub(crate) mod worker;
mod protected_preplan;
use crate::replica::archive::admission::transport_actor_cut;
use crate::replica::ReadPublication;
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::{decode_group, decode_scope, exact_membership, require_ready_root},
    read::deadline::ReadDeadline,
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
};
use crate::ActualRaft;
pub(crate) use caller::SourceCaller;
use meta_protocol::receipt::admission::ReceiptAdmissionPurpose;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::{
        retention::{AdmissionDecision, ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveLimits, ArchiveRoot, ReceiptKind,
    },
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::publication::{SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent},
    source::transport::{registry_scope, SourceTransportActor},
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
pub(crate) use mutation::{prepare, SourceAuthorityPrepared, SourceMutation};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceAuthorityOriginal {
    pub route: MetaScopeRoute,
    pub operation_id: Vec<u8>,
    pub absolute_deadline: InstantValue,
    pub intent_sha256: [u8; 32],
    pub intent: SourceIntent,
    /// Exact caller/provider-admitted immutable archive evidence. Absent evidence
    /// is fail-closed when the selected archive root is nonempty; it never grants
    /// absence, permission or a new operation.
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
fn selected_route(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    scope: &[u8],
) -> io::Result<Result<(MetaScopeRoute, u64), ReadFailure>> {
    let Some(directory) = decode_scope(inner, view, selected, scope, cluster, applied)? else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    let route = directory.binding().map_err(err)?;
    if route.group_id != group || !directory.permits_ordinary(&route).map_err(err)? {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    // exact_scope checks this binding and applied revision on the same
    // physical row from which it returns the activation version.
    let activation = match exact_scope(
        inner, view, selected, cluster, group, applied, observed, &route,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    if scope != ROOT_DIRECTORY_SCOPE {
        let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
            selected.generation,
            scope,
        )
        .map_err(err)?;
        let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
            return inner.corrupt("active source transport scope missing recovery qualification");
        };
        let q = meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&raw)
            .map_err(err)?;
        if q.require_route(&directory, applied).is_err() {
            return Ok(Err(ReadFailure::StaleRoute));
        }
    }
    Ok(Ok((route, activation)))
}

/// Registry routing is fixed by the role. Administrator, issuer and
/// provider roles can name one of the two already checked bindings.
fn actor_registry(
    role: &RootActorRole,
    root: &MetaScopeRoute,
    target: &MetaScopeRoute,
    select: impl FnOnce(&[u8]) -> io::Result<Result<(MetaScopeRoute, u64), ReadFailure>>,
) -> io::Result<Result<MetaScopeRoute, ReadFailure>> {
    let scope = registry_scope(role).map_err(err)?;
    if scope == root.scope_id {
        return Ok(Ok(root.clone()));
    }
    if scope == target.scope_id {
        return Ok(Ok(target.clone()));
    }
    Ok(select(scope)?.map(|(route, _)| route))
}

pub(in crate::replica) enum ActorTarget<'a> {
    Expected(&'a MetaScopeRoute),
    WorkerExecution,
}

pub(in crate::replica) struct EnrolledActor {
    target: MetaScopeRoute,
    pub(in crate::replica) activation: u64,
    pub(in crate::replica) transport: SourceTransportActor,
    pub(in crate::replica) enrollment: RootActorEnrollment,
    execution: Option<MetaScopeRoute>,
}

pub(in crate::replica) fn select_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    expected_route: &MetaScopeRoute,
    role: &RootActorRole,
    certificate: [u8; 32],
    expected_revision: Option<u64>,
) -> io::Result<Result<(MetaScopeRoute, u64, SourceTransportActor), ReadFailure>> {
    Ok(select_enrolled_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        ActorTarget::Expected(expected_route),
        role,
        certificate,
        expected_revision,
    )?
    .map(|v| (v.target, v.activation, v.transport)))
}
pub(in crate::replica) fn select_enrolled_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    request: ActorTarget<'_>,
    role: &RootActorRole,
    certificate: [u8; 32],
    expected_revision: Option<u64>,
) -> io::Result<Result<EnrolledActor, ReadFailure>> {
    let route = |scope: &[u8]| {
        selected_route(
            inner, view, selected, cluster, group, applied, observed, scope,
        )
    };
    // A Worker does not supply a source or execution route. Both must be
    // selected before the actor from this very view. No caller can pass a
    // previously checked route or reuse it across barriers.
    let (source, execution) = match request {
        ActorTarget::WorkerExecution => {
            if *role != RootActorRole::Worker {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let source = match route(SECURITY_SOURCE_PUBLICATION_SCOPE)? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let (execution, _) = match route(directory::EXECUTION_OWNER_SCOPE)? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            (Some(source), Some(execution))
        }
        ActorTarget::Expected(expected) => {
            if expected.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
                && !(expected.scope_id == directory::EXECUTION_OWNER_SCOPE
                    && matches!(
                        role,
                        RootActorRole::Coordinator
                            | RootActorRole::QueryJournalProvider
                            | RootActorRole::TaskWindow
                    ))
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            (None, None)
        }
    };
    if certificate == [0; 32] {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let marker = match require_ready_root(inner, view, selected, applied)? {
        Ok(marker) => marker,
        Err(e) => return Ok(Err(e)),
    };
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(applied))
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    let Some(descriptor) = decode_group(inner, view, selected, group, cluster, applied)? else {
        return Ok(Err(ReadFailure::Unavailable));
    };
    if let Err(e) = exact_membership(selected, &descriptor, cluster, group, applied) {
        return Ok(Err(e));
    }
    let (root, _) = match route(ROOT_DIRECTORY_SCOPE)? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let g = selected.generation;
    let Some(actor_raw) = view
        .read(
            Family::State,
            &directory::actor_enrollment_key(g, certificate).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (revision, actor) = RootActorEnrollment::decode(&actor_raw).map_err(err)?;
    if actor.certificate_sha256 != certificate
        || actor.role != *role
        || !actor.active
        || actor.cluster_incarnation != cluster
        || actor.root_authority_epoch != root.authority_epoch
        || expected_revision.is_some_and(|r| r != revision)
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let process = RootActorProcess::for_actor(&actor).map_err(err)?;
    let Some(process_raw) = view
        .read(Family::State, &process.key(g).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("source transport actual root actor process missing");
    };
    let (target, activation) = match request {
        ActorTarget::WorkerExecution => {
            source.ok_or_else(|| err("missing selected Worker source"))?
        }
        ActorTarget::Expected(expected) => match route(&expected.scope_id)? {
            Ok(v) if &v.0 == expected => v,
            Ok(_) => return Ok(Err(ReadFailure::StaleRoute)),
            Err(e) => return Ok(Err(e)),
        },
    };
    let registry = match actor_registry(role, &root, &target, route)? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let Ok(transport_actor) = SourceTransportActor::from_selected(
        role,
        root,
        registry,
        &target,
        certificate,
        &actor_raw,
        &process_raw,
        applied,
    ) else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    Ok(Ok(EnrolledActor {
        target,
        activation,
        transport: transport_actor,
        enrollment: actor,
        execution,
    }))
}
fn select_transport(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    original: &SourceAuthorityOriginal,
    certificate: [u8; 32],
) -> io::Result<Result<SourceAuthorityCommand, ReadFailure>> {
    if original.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let (role, expected_certificate, expected_revision) = original.intent.transport_subject();
    if certificate != expected_certificate {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let (target, activation, transport_actor) = match select_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        &original.route,
        &role,
        certificate,
        expected_revision,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let command = SourceAuthorityCommand {
        route: target,
        operation_id: original.operation_id.clone(),
        absolute_deadline: original.absolute_deadline,
        intent: original.intent.clone(),
        intent_sha256: original.intent_sha256,
        observed_at: observed,
        activation_version: activation,
        archive_evidence: None,
        transport_actor,
    };
    if command.digest().map_err(err)? != command.intent_sha256 {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    Ok(Ok(command))
}
fn select(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    original: &SourceAuthorityOriginal,
    certificate: [u8; 32],
) -> io::Result<
    Result<
        (
            SourceAuthorityCommand,
            ArchiveRoot,
            ArchiveLimits,
            Option<InstantValue>,
        ),
        ReadFailure,
    >,
> {
    let command = match select_transport(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        original,
        certificate,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    qualify_command(inner, view, selected, applied, observed, command)
}

fn qualify_command(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    observed: InstantValue,
    command: SourceAuthorityCommand,
) -> io::Result<
    Result<
        (
            SourceAuthorityCommand,
            ArchiveRoot,
            ArchiveLimits,
            Option<InstantValue>,
        ),
        ReadFailure,
    >,
> {
    let g = selected.generation;
    let membership = crate::codec::stored_from_library(&selected.applied.1);
    let Some(authorization) = meta_state_machine::source::qualify_source_transport(
        view,
        g,
        applied,
        &command.route,
        &command.intent,
        &command.transport_actor,
        observed,
        membership,
        inner.apply_limits,
        inner.crypto_provider()?,
    )?
    else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let Some(raw) = view
        .read(
            Family::State,
            &state::receipt_budget_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("source receipt budget missing");
    };
    let (br, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_retention_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("source archive policy missing");
    };
    let (pr, policy) = ArchiveRetentionPolicy::decode(&raw).map_err(err)?;
    let limits = policy.limits(&budget).map_err(err)?;
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_root_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("source archive root missing");
    };
    let (ar, archive) = ArchiveRoot::decode(&raw, limits).map_err(err)?;
    if [br, pr, ar].iter().any(|n| *n > applied.index)
        || policy.scope_id != scope
        || archive.scope_id != scope
    {
        return inner.corrupt("source archive selected mismatch");
    }
    Ok(Ok((command, archive, limits, authorization.expires_at)))
}
/// Narrow only an already identified replay. Expiry can never prove absence
/// or let the operation proceed as a new proposal. Both hot and archived
/// receipts carry the original session expiry.
fn replay_deadline(
    deadline: ReadDeadline,
    observed: InstantValue,
    receipt: &SourceAuthorityReceipt,
) -> Result<ReadDeadline, ReadFailure> {
    use meta_protocol::source::{publication::SourceOutcome, session::sql_session_replay_until};
    let SourceOutcome::SqlSession { expires_at, .. } = &receipt.outcome else {
        return Ok(deadline);
    };
    let horizon = sql_session_replay_until(*expires_at).map_err(|_| ReadFailure::Unavailable)?;
    deadline
        .shorten_to(observed, horizon)
        .map_err(|_| ReadFailure::Unavailable)
}

fn known_receipt(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    command: &SourceAuthorityCommand,
    limits: ArchiveLimits,
) -> io::Result<Result<Option<SourceAuthorityReceipt>, ReadFailure>> {
    let result = selected_receipt(inner, view, selected, applied, command, limits)?;
    if let Ok(Some(receipt)) = &result {
        if receipt.intent_sha256 != command.intent_sha256
            || receipt.absolute_deadline != command.absolute_deadline
            || command.intent.require_outcome(&receipt.outcome).is_err()
        {
            return Ok(Err(ReadFailure::PermissionDenied));
        }
    }
    Ok(result)
}

fn selected_receipt(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    command: &SourceAuthorityCommand,
    limits: ArchiveLimits,
) -> io::Result<Result<Option<SourceAuthorityReceipt>, ReadFailure>> {
    let key = state::receipt_key(
        selected.generation,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &command.operation_id,
    )
    .map_err(err)?;
    let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
        return Ok(Ok(None));
    };
    let value = state::decode_operation_receipt(
        &raw,
        limits.max_receipt_payload,
        limits.max_roster_anchors,
    )
    .map_err(err)?;
    if value.operation_id().map_err(err)? != command.operation_id
        || value.applied_revision().map_err(err)? > applied.index
    {
        return inner.corrupt("source current receipt key/revision mismatch");
    }
    let OperationReceipt::SourceAuthority(receipt) = value else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    Ok(Ok(Some(receipt)))
}
pub(crate) enum SourceAuthorityResolved {
    Status(SourceAuthorityStatus),
    Cold {
        original: SourceAuthorityOriginal,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}
fn source_root_route(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    applied: PersistedLogId,
) -> io::Result<Option<MetaScopeRoute>> {
    let Some(directory) = decode_scope(
        inner,
        view,
        selected,
        ROOT_DIRECTORY_SCOPE,
        cluster,
        applied,
    )?
    else {
        return Ok(None);
    };
    if directory.state != directory::RouteState::Active || directory.transfer_id.is_some() {
        return Ok(None);
    }
    Ok(Some(directory.binding().map_err(err)?))
}
pub(in crate::replica) fn root_actor_cut(
    a: &crate::replica::root::control::CurrentRootActor,
    scope_route: MetaScopeRoute,
) -> meta_protocol::receipt::admission::ReceiptAdmissionActorCut {
    meta_protocol::receipt::admission::ReceiptAdmissionActorCut {
        certificate_sha256: a.enrollment.certificate_sha256,
        enrollment_revision: a.enrollment_revision,
        enrollment_sha256: a.enrollment_sha256,
        permanent_process_sha256: a.permanent_process_sha256,
        root_route: a.route.clone(),
        registry_route: a.route.clone(),
        scope_route,
        coordinator: None,
    }
}
/// Exact cold-admission original actor selection for every SourceAuthority
/// receipt purpose. Only the selected current source/admin actor is returned.
#[allow(clippy::too_many_arguments)]
pub(in crate::replica) fn select_cold_source_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    intent: &meta_protocol::receipt::admission::ReceiptAdmissionIntent,
    mutation: bool,
    requested_until: InstantValue,
) -> io::Result<
    Result<
        (
            meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
            InstantValue,
        ),
        ReadFailure,
    >,
> {
    use meta_protocol::receipt::admission::ReceiptAdmissionIntent as I;
    match intent {
        I::SourceAuthority { preimage, .. } | I::SourceCdcStatus { preimage, .. } => {
            let resolve = match intent {
                I::SourceAuthority { resolve, .. } => *resolve,
                I::SourceCdcStatus { .. } if intent.operation_id().is_ok() => true,
                _ => return Ok(Err(ReadFailure::PermissionDenied)),
            };
            if resolve == mutation {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            if let meta_protocol::source::publication::SourceIntent::QualifyCatalogConfig(q) =
                &preimage.intent
            {
                if certificate != q.administrator_certificate_sha256 {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                let Some(root) = source_root_route(inner, view, selected, cluster, applied)? else {
                    return Ok(Err(ReadFailure::StaleRoute));
                };
                let (actor, _, _, _) =
                    match crate::replica::source::bootstrap::select_pending_domain(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        observed,
                        &root,
                        certificate,
                        q.administrator_certificate_sha256,
                        q.administrator_enrollment_revision,
                        route,
                        mutation,
                        SECURITY_SOURCE_PUBLICATION_SCOPE,
                    )? {
                        Ok(v) => v,
                        Err(e) => return Ok(Err(e)),
                    };
                return Ok(Ok((root_actor_cut(&actor, route.clone()), requested_until)));
            }
            let original = SourceAuthorityOriginal {
                route: route.clone(),
                operation_id: preimage.operation_id.clone(),
                absolute_deadline: preimage.absolute_deadline,
                intent_sha256: preimage.digest().map_err(err)?,
                intent: preimage.intent.clone(),
                archive_evidence: None,
            };
            let (command, _, _, expires) = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &original,
                certificate,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            // Reauthorization can select a shorter lease under the same credential.
            // Bound this archive read before the provider sees a request.
            let end = expires.map_or(requested_until, |lease| requested_until.min(lease));
            Ok(Ok((
                transport_actor_cut(&command.transport_actor, route.clone()),
                end,
            )))
        }
        I::SourceBootstrap {
            intent: bootstrap,
            resolve,
        } => {
            if *resolve == mutation {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            if &bootstrap.target_route != route
                || certificate != bootstrap.administrator_certificate
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(root) = source_root_route(inner, view, selected, cluster, applied)? else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let (actor, _, _, _) = match crate::replica::source::bootstrap::select_pending_domain(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root,
                certificate,
                bootstrap.administrator_certificate,
                bootstrap.administrator_revision,
                &bootstrap.target_route,
                mutation,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok((root_actor_cut(&actor, route.clone()), requested_until)))
        }
        I::SourceAuthorityHistory { read } => {
            if mutation {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let (_, _, transport) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                route,
                &RootActorRole::AuthenticationIssuer,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let provider = inner.crypto_provider()?;
            let result = match read {
                meta_protocol::source::session::SqlSessionReceiptRead::Assignment(i) => {
                    meta_state_machine::source::read_source_sql_session(
                        view,
                        selected.generation,
                        applied,
                        route,
                        i,
                        &transport,
                        observed,
                        membership,
                        inner.apply_limits,
                        provider,
                        None,
                    )?
                }
                meta_protocol::source::session::SqlSessionReceiptRead::Open(i) => {
                    meta_state_machine::source::read_source_sql_open_receipt(
                        view,
                        selected.generation,
                        applied,
                        route,
                        i,
                        &transport,
                        observed,
                        membership,
                        inner.apply_limits,
                        provider,
                        None,
                    )?
                }
            };
            use meta_state_machine::source::SourceSqlSessionRead;
            let operation = read.operation_id().map_err(err)?;
            let valid_through = match result {
                SourceSqlSessionRead::ArchiveRequired {
                    operation_id,
                    valid_through,
                } if operation_id == operation => valid_through,
                SourceSqlSessionRead::Observed(value) => value.valid_through,
                SourceSqlSessionRead::Rejected { valid_through, .. } => valid_through,
                _ => return Ok(Err(ReadFailure::PermissionDenied)),
            };
            Ok(Ok((
                transport_actor_cut(&transport, route.clone()),
                requested_until.min(valid_through),
            )))
        }
        _ => Ok(Err(ReadFailure::PermissionDenied)),
    }
}

/// Provider reverse-authority actor check independent of an intent body. It
/// supports every exact active source role plus the pending admin bootstrap.
#[allow(clippy::too_many_arguments)]
pub(in crate::replica) fn select_source_grant_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    role: &RootActorRole,
    expected_revision: u64,
) -> io::Result<Result<meta_protocol::receipt::admission::ReceiptAdmissionActorCut, ReadFailure>> {
    if certificate == [0; 32] {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    match role {
        RootActorRole::Administrator => {
            let Some(root) = source_root_route(inner, view, selected, cluster, applied)? else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let (actor, _, _, _) = match crate::replica::source::bootstrap::select_pending_domain(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root,
                certificate,
                certificate,
                expected_revision,
                route,
                false,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(root_actor_cut(&actor, route.clone())))
        }
        RootActorRole::Coordinator
        | RootActorRole::Worker
        | RootActorRole::TaskWindow
        | RootActorRole::AuthenticationIssuer
        | RootActorRole::CatalogConfigProvider
        | RootActorRole::SemanticDefinitionProvider
        | RootActorRole::QualityResultProvider => {
            let (_, _, transport) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                route,
                role,
                certificate,
                Some(expected_revision),
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(transport_actor_cut(&transport, route.clone())))
        }
        _ => Ok(Err(ReadFailure::PermissionDenied)),
    }
}
/// Resolve exact hot/archived operation admission under one pinned selected
/// view. An empty committed archive yields its canonical empty admission
/// evidence; a nonempty archive requires supplied exact proof. Missing or
/// unverifiable proof is explicit not-admitted-unavailable, never a new op.
fn resolve_archive_admission(
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    operation: &[u8],
    intent_sha256: [u8; 32],
    archive: &ArchiveRoot,
    limits: ArchiveLimits,
    supplied: Option<&ArchiveAdmissionEvidence>,
) -> io::Result<(AdmissionDecision, Option<ArchiveAdmissionEvidence>)> {
    let evidence = if archive.count == 0 {
        Some(archive.empty_admission_evidence(limits).map_err(err)?)
    } else {
        supplied.cloned()
    };
    let decision = meta_state_machine::archive::decide_selected(
        view,
        selected.generation,
        applied.index,
        meta_state_machine::archive::OperationIdentity {
            scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
            operation,
            kind: ReceiptKind::SourceAuthority,
            intent_sha256,
        },
        evidence.as_ref(),
        None,
    )?;
    Ok((decision, evidence))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceAuthorityStatus {
    Receipt(SourceAuthorityReceipt),
    CdcConflict,
    KnownMissing {
        applied: PersistedLogId,
        observed: InstantValue,
    },
    Unavailable,
}
#[cfg(test)]
pub(crate) async fn resolve(
    root: &ActualRaft,
    original: SourceAuthorityOriginal,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(SourceAuthorityResolved, ReadPublication), ReadFailure> {
    resolve_request(root, original, caller, deadline, clock, None).await
}

pub(crate) async fn resolve_request(
    root: &ActualRaft,
    original: SourceAuthorityOriginal,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    cdc_id: Option<[u8; 16]>,
) -> Result<(SourceAuthorityResolved, ReadPublication), ReadFailure> {
    let purpose = if let Some(id) = cdc_id {
        original.cdc_status(id)?;
        ReceiptAdmissionPurpose::SourceCdcStatus
    } else {
        ReceiptAdmissionPurpose::SourceAuthorityResolve
    };
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (command, archive, limits, expires) = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &original,
                caller.certificate,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if let Err(e) =
                caller.require_command(purpose, &command)
            {
                return Ok(Err(e));
            }
            let finish = |value| Ok(Ok((value, expires.unwrap_or(deadline.absolute))));
            if cdc_id.is_some() {
                return match cdc::read(
                    inner, view, selected, applied, observed, original, &command, &archive, limits,
                )? {
                    Ok(result) => finish(result),
                    Err(reason) => Ok(Err(reason)),
                };
            }
            match known_receipt(inner, view, selected, applied, &command, limits)? {
                Ok(Some(r)) => finish(SourceAuthorityResolved::Status(
                    SourceAuthorityStatus::Receipt(r),
                )),
                Ok(None) => {
                    if archive.count == 0 {
                        return finish(SourceAuthorityResolved::Status(
                            SourceAuthorityStatus::KnownMissing { applied, observed },
                        ));
                    }
                    if original.archive_evidence.is_none() {
                        return finish(SourceAuthorityResolved::Cold {
                            original,
                            actor: transport_actor_cut(
                                &command.transport_actor,
                                command.route.clone(),
                            ),
                            activation_version: command.activation_version,
                        });
                    }
                    let (decision, _) = resolve_archive_admission(
                        view,
                        &selected,
                        applied,
                        &command.operation_id,
                        command.intent_sha256,
                        &archive,
                        limits,
                        original.archive_evidence.as_ref(),
                    )?;
                    match decision {
                        AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r)) => {
                            if r.intent_sha256 != command.intent_sha256
                                || r.absolute_deadline != command.absolute_deadline
                                || command.intent.require_outcome(&r.outcome).is_err()
                            {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                            finish(SourceAuthorityResolved::Status(
                                SourceAuthorityStatus::Receipt(r),
                            ))
                        }
                        AdmissionDecision::ExactReplay(_) | AdmissionDecision::Conflict => {
                            Ok(Err(ReadFailure::PermissionDenied))
                        }
                        AdmissionDecision::ProvenNewOperation => {
                            finish(SourceAuthorityResolved::Status(
                                SourceAuthorityStatus::KnownMissing { applied, observed },
                            ))
                        }
                        AdmissionDecision::NotAdmittedUnavailable => finish(
                            SourceAuthorityResolved::Status(SourceAuthorityStatus::Unavailable),
                        ),
                    }
                }
                Err(e) => Ok(Err(e)),
            }
        },
    )
    .await?;
    let (value, expires) = cut.value;
    let deadline = match &value {
        SourceAuthorityResolved::Status(SourceAuthorityStatus::Receipt(receipt)) => {
            replay_deadline(deadline, cut.observed, receipt)?
        }
        _ => deadline,
    };
    Ok((value, ReadPublication::new(deadline, cut.observed, expires)))
}

#[derive(Clone, Debug)]
pub struct SourceSelectedObservation<T> {
    pub route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub revision: u64,
    pub value: T,
}
pub(crate) async fn read_catalog_config_transfer(
    root: &ActualRaft,
    original: SourceAuthorityOriginal,
    purpose: meta_protocol::source::catalog::CatalogConfigReadPurpose,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<
    SourceSelectedObservation<meta_protocol::source::catalog::CatalogConfigTransfer>,
    ReadFailure,
> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let command = match select_transport(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &original,
                certificate,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let Some((revision, value)) = meta_state_machine::source::read_catalog_config_transfer(
                view,
                selected.generation,
                applied,
                &command.route,
                &command.intent,
                purpose,
                &command.transport_actor,
                observed,
                membership,
                inner.apply_limits,
                inner.crypto_provider()?,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            Ok(Ok(SourceSelectedObservation {
                route: command.route,
                applied,
                observed,
                revision,
                value,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn read_source_query_admission(
    root: &ActualRaft,
    original: SourceAuthorityOriginal,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<
    (
        SourceSelectedObservation<meta_protocol::source::query::OriginalQueryAdmission>,
        crate::replica::ReadPublication,
    ),
    ReadFailure,
> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let command = match select_transport(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &original,
                certificate,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let Some((revision, value, floor)) =
                meta_state_machine::source::read_source_query_admission(
                    view,
                    selected.generation,
                    applied,
                    &command,
                    observed,
                    membership,
                    inner.apply_limits,
                    inner.crypto_provider()?,
                )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let end = value.expires_at.min(floor);
            Ok(Ok((
                SourceSelectedObservation {
                    route: command.route,
                    applied,
                    observed,
                    revision,
                    value,
                },
                end,
            )))
        },
    )
    .await?;
    let (selection, end) = cut.value;
    let publication = crate::replica::ReadPublication::new(deadline, cut.observed, end);
    let latest = publication.checked_at(clock.as_ref())?;
    Ok((
        selection,
        crate::replica::ReadPublication::new(deadline, latest, end),
    ))
}

#[derive(Clone, Debug)]
pub struct CurrentSourceActorObservation {
    pub route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires_at: InstantValue,
    pub role: RootActorRole,
    pub actor: SourceTransportActor,
}
pub(crate) async fn read_current_source_actor(
    root: &ActualRaft,
    route: MetaScopeRoute,
    role: RootActorRole,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CurrentSourceActorObservation, ReadFailure> {
    if !matches!(
        role,
        RootActorRole::AuthenticationIssuer
            | RootActorRole::CatalogConfigProvider
            | RootActorRole::SemanticDefinitionProvider
            | RootActorRole::QualityResultProvider
    ) {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (route, _, actor) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                &role,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let expires_at = deadline
                .absolute
                .min(state::plus_millis(deadline.start_wall, 5000).map_err(err)?);
            if expires_at <= observed {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            }
            Ok(Ok(CurrentSourceActorObservation {
                route,
                applied,
                observed,
                expires_at,
                role,
                actor,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}

#[derive(Clone, Debug)]
pub enum OriginalSqlSessionRead {
    Known(meta_protocol::source::session::SqlSessionReadIntent),
    Open(meta_protocol::source::session::SqlSessionOpenReadIntent),
}
#[derive(Clone, Debug)]
pub enum SelectedSqlSessionObservation {
    Observed {
        selected:
            SourceSelectedObservation<meta_protocol::source::session::SqlSessionReadObservation>,
        expires_at: InstantValue,
        publication: crate::replica::ReadPublication,
    },
    Rejected {
        reason: meta_protocol::source::session::SqlSessionRejection,
        publication: crate::replica::ReadPublication,
    },
}
#[derive(Clone, Debug)]
pub(crate) enum SourceSqlSessionReadOutcome {
    Selected(SelectedSqlSessionObservation),
    Cold {
        route: MetaScopeRoute,
        intent: OriginalSqlSessionRead,
        operation_id: Vec<u8>,
        publication: crate::replica::ReadPublication,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}
#[derive(Clone, Debug)]
pub struct CoordinatorMetadataRead<T> {
    pub route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires_at: InstantValue,
    pub publication: crate::replica::ReadPublication,
    pub value: T,
}
/// An absent membership is a successful observation, distinct from unavailable.
#[derive(Clone, Debug)]
pub struct TenantMembershipObservation {
    pub active_execution_count: Option<u64>,
    pub authorization_revision: u64,
    pub active: Option<(String, meta_protocol::source::acl::TenantQueryLimits)>,
}

pub type TenantMembershipRead = CoordinatorMetadataRead<TenantMembershipObservation>;
pub type CatalogAclReadObservation =
    CoordinatorMetadataRead<meta_state_machine::source::EffectiveCatalogAcl>;
pub type ManagedIcebergCatalogReadObservation =
    CoordinatorMetadataRead<meta_protocol::managed::iceberg::ManagedIcebergCatalogRead>;

// The wire cut keeps the original observation. Transport must also honor
// the later Raft sample and the same lease-limited wall and monotonic budget.
fn metadata_publication(
    limit: ReadDeadline,
    observed: InstantValue,
    clock: &dyn TrustedReadClock,
) -> Result<crate::replica::ReadPublication, ReadFailure> {
    let latest =
        crate::replica::ReadPublication::new(limit, observed, limit.absolute).checked_at(clock)?;
    Ok(crate::replica::ReadPublication::new(
        limit,
        latest,
        limit.absolute,
    ))
}

/// These reads can start new work and carry no proof of an existing execution.
/// Select the Ready process, current credential and domain rows on one ReadIndex
/// snapshot. A draining process may only finish explicitly existing work.
pub(in crate::replica) async fn with_coordinator_metadata<T, F>(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    read: F,
) -> Result<CoordinatorMetadataRead<T>, ReadFailure>
where
    T: Send + 'static,
    F: FnOnce(
            &Inner,
            &ReadView<'_>,
            &Selected,
            PersistedLogId,
            InstantValue,
            &MetaScopeRoute,
            &SourceTransportActor,
        ) -> io::Result<Option<T>>
        + Send
        + 'static,
{
    use crate::replica::authority::selection::read_coordinator_lease;
    use meta_protocol::coordinator::CoordinatorPurpose;

    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let EnrolledActor {
                target,
                transport,
                enrollment,
                ..
            } = match select_enrolled_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                ActorTarget::Expected(&route),
                &RootActorRole::Coordinator,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let lease = match read_coordinator_lease(
                inner,
                view,
                selected,
                applied,
                observed,
                &enrollment,
                transport.enrollment_revision,
                &transport.registry_route,
                &target,
                CoordinatorPurpose::NewQuery,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Ok(limit) = deadline.shorten_to(observed, lease.expires_at) else {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            };
            let Some(value) = read(
                inner, view, selected, applied, observed, &target, &transport,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            Ok(Ok((target, value, limit)))
        },
    )
    .await?;
    let (route, value, limit) = cut.value;
    let publication = metadata_publication(limit, cut.observed, clock.as_ref())?;
    Ok(CoordinatorMetadataRead {
        route,
        applied: cut.applied,
        observed: cut.observed,
        expires_at: limit.absolute,
        publication,
        value,
    })
}

/// Exact current catalog/ACL observation for one authenticated Coordinator
/// actor and selected source snapshot. The authenticated TLS certificate is the
/// only actor identity; tenant/principal are SQL session values, never actor
/// credentials. Missing/inactive membership or stale ACL revision is denied.
pub(crate) async fn read_catalog_acl(
    root: &ActualRaft,
    route: MetaScopeRoute,
    tenant: Option<String>,
    principal: String,
    check: Option<meta_state_machine::source::CatalogAclCheck>,
    expected_authorization_revision: Option<u64>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CatalogAclReadObservation, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, observed, target, transport_actor| {
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            meta_state_machine::source::read_catalog_acl(
                view,
                selected.generation,
                applied,
                target,
                tenant.as_deref(),
                &principal,
                check.as_ref(),
                expected_authorization_revision,
                transport_actor,
                observed,
                membership,
                inner.apply_limits,
            )
        },
    )
    .await
}
impl<T> CoordinatorMetadataRead<T> {
    fn limit_publication(
        &mut self,
        clock: &dyn TrustedReadClock,
        valid_through: InstantValue,
    ) -> Result<(), ReadFailure> {
        let limit = self.publication.continuation_until(clock, valid_through)?;
        self.publication = metadata_publication(limit, limit.start_wall, clock)?;
        self.expires_at = limit.absolute;
        Ok(())
    }
}

/// Catalog identity, accepted SDK version, grants and execution use one ReadIndex.
pub(crate) async fn read_iceberg_input(
    root: &ActualRaft,
    route: MetaScopeRoute,
    request: meta_protocol::managed::iceberg::IcebergInputRequest,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::managed::iceberg::IcebergInput>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_iceberg_input(
                view,
                selected.generation,
                applied,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                &meta_state_machine::source::IcebergInputContext {
                    source_route: target,
                    transport: actor,
                    now: observed,
                    provider: inner.crypto_provider()?,
                },
                &request,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Pin the exact Ready Coordinator, original maintenance term and immutable rule
/// cut in one ReadIndex view. The scheduling result grants no execution authority.
pub(crate) async fn read_realtime_event_publication(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::event::posting::Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::event::posting::Observation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_realtime_event_publication(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.crypto_provider()?,
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_realtime_event_slot(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::event::slot::Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::event::slot::Observation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_realtime_event_slot(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_lance_ordinary_slot(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::ordinary::Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::ordinary::Observation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_lance_ordinary_slot(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_generated_work(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::generated::Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::generated::Page>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_generated_work(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_lance_namespace(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::lance::namespace::Lookup,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::lance::namespace::Observed>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_lance_namespace(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_lance_blob_acceptance(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::lance::BlobQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::lance::BlobAcceptance>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_lance_blob_acceptance(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_lance_declaration(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::lance::Query,
    worker: Option<meta_protocol::source::lance::preplan::Worker>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
 ) -> Result<CoordinatorMetadataRead<meta_protocol::source::lance::Observation>, ReadFailure> {
    if let Some(authorized)=worker {
        return protected_preplan::read(root,route,query,authorized,certificate,deadline,clock).await;
    }
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_lance_declaration(
                view,
                selected.generation,
                applied,
                target,
                &query,
                inner.crypto_provider()?,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_running_streams(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::stream::RunningQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::stream::RunningPage>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_running_streams(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_scheduled_quality_rules(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::quality::QualityScheduleQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::quality::QualityScheduleRead>, ReadFailure>
{
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_scheduled_quality_rules(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Select all data and grants from the same view and retain the shorter recovery floor.
pub(crate) async fn read_quality_rules(
    root: &ActualRaft,
    route: MetaScopeRoute,
    selector: meta_protocol::source::quality::QualitySelector,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::quality::QualityRead>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_quality_rules(
                view,
                selected.generation,
                applied,
                target,
                &selector,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Renewal belongs to the original Root administrator. It is deliberately
/// independent of the observer's Coordinator role and NewQuery lease.
pub(crate) async fn read_native_renewal(
    root: &ActualRaft,
    route: MetaScopeRoute,
    expected_policy: [u8; 32],
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<[u8; 32]>, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let actor = match select_enrolled_actor(
                inner, view, selected, cluster, group, applied, observed,
                ActorTarget::Expected(&route), &RootActorRole::Administrator, certificate, None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Some((custody, until)) = meta_state_machine::source::read_native_renewal(
                view,
                selected.generation,
                applied,
                &actor.target,
                expected_policy,
                &actor.transport,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let Ok(limit) = deadline.shorten_to(observed, until) else {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            };
            Ok(Ok((actor.target, custody, limit)))
        },
    ).await?;
    let (route, value, limit) = cut.value;
    let publication = metadata_publication(limit, cut.observed, clock.as_ref())?;
    Ok(CoordinatorMetadataRead {
        route, applied: cut.applied, observed: cut.observed, expires_at: limit.absolute, publication, value,
    })
}

pub(crate) async fn read_native_origin_observation(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::managed::origin::observation::ObservationQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::managed::origin::observation::OriginalObservation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_native_origin_observation(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_ordinary_iceberg_append(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::managed::iceberg::OrdinaryAppendPage,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_ordinary_iceberg_append(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_ordinary_iceberg_preparation(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::managed::iceberg::OrdinaryAppendPreparation,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_ordinary_iceberg_preparation(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_ordinary_native_original(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::managed::format::OrdinaryNativeQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_ordinary_native_original(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_managed_native_slot(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::managed::format::ManagedNativeSlotQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_managed_native_slot(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_private_native_prepared(root:&ActualRaft,route:MetaScopeRoute,
    query:meta_protocol::managed::format::PrivateNativePreparedQuery,tenant:String,principal:String,catalog:String,
    certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
    ->Result<CoordinatorMetadataRead<meta_protocol::managed::format::PrivateNativeObservation>,ReadFailure>{
    let mut result=with_coordinator_metadata(root,route,certificate,deadline,clock.clone(),
        move |inner,view,selected,applied,observed,target,actor|{
            meta_state_machine::source::read_private_native_prepared(view,selected.generation,applied,target,&query,
                &tenant,&principal,&catalog,actor,observed,crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,inner.crypto_provider()?)
        }).await?;
    result.limit_publication(clock.as_ref(),result.value.valid_through)?;Ok(result)
}

pub(crate) async fn read_private_native_original(root:&ActualRaft,route:MetaScopeRoute,
    query:meta_protocol::managed::format::PrivateNativeQuery,tenant:String,principal:String,catalog:String,
    certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
    ->Result<CoordinatorMetadataRead<meta_protocol::managed::format::PrivateNativeObservation>,ReadFailure>{
    let mut result=with_coordinator_metadata(root,route,certificate,deadline,clock.clone(),
        move |inner,view,selected,applied,observed,target,actor|{
            meta_state_machine::source::read_private_native_original(view,selected.generation,applied,target,&query,
                &tenant,&principal,&catalog,actor,observed,crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,inner.crypto_provider()?)
        }).await?;
    result.limit_publication(clock.as_ref(),result.value.valid_through)?;Ok(result)
}

pub(crate) async fn read_write_quality_rules(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::quality::WriteQualityQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::quality::QualityRead>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_write_quality_rules(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_quality_result(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::quality::QualityResultQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::quality::QualityResultRead>, ReadFailure>
{
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_quality_result(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Select all data and grants from the same view and retain the shorter recovery floor.
pub(crate) async fn read_index_directory(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::indexing::Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::indexing::Observation>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_index_directory(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Select all data and grants from the same view and retain the shorter recovery floor.
pub(crate) async fn read_materialization_schedule_page(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::materialization::MaterializationScheduleQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::materialization::MaterializationSchedulePage>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root, route, certificate, deadline, clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_materialization_schedule_page(
                view, selected.generation, applied, target, &query, actor, observed,
                crate::codec::stored_from_library(&selected.applied.1), inner.apply_limits,
            )
        },
    ).await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

pub(crate) async fn read_materialization_pin_state(
    root:&ActualRaft,route:MetaScopeRoute,query:meta_protocol::source::materialization::ReaderPinStateQuery,
    certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
    ->Result<CoordinatorMetadataRead<meta_protocol::source::materialization::ReaderPinStateObservation>,ReadFailure>{
    let mut result=with_coordinator_metadata(root,route,certificate,deadline,clock.clone(),
        move |inner,view,selected,applied,observed,target,actor|{
            meta_state_machine::source::read_materialization_pin_state(view,selected.generation,applied,target,&query,actor,observed,
                crate::codec::stored_from_library(&selected.applied.1),inner.apply_limits)
        }).await?;
    result.limit_publication(clock.as_ref(),result.value.valid_through)?;Ok(result)
}

pub(crate) async fn read_materialization_publications(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: meta_protocol::source::materialization::PublicationQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<
    CoordinatorMetadataRead<meta_protocol::source::materialization::PublicationRead>,
    ReadFailure,
> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_materialization_publications(
                view,
                selected.generation,
                applied,
                target,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Select all data and grants from the same view and retain the shorter recovery floor.
pub(crate) async fn read_semantic_view(
    root: &ActualRaft,
    route: MetaScopeRoute,
    scope: meta_protocol::source::semantic::SemanticScope,
    query: meta_protocol::source::semantic::SemanticQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<meta_protocol::source::semantic::SemanticRead>, ReadFailure> {
    let mut result = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, actor| {
            meta_state_machine::source::read_semantic_view(
                view,
                selected.generation,
                applied,
                target,
                &scope.tenant,
                &scope.principal,
                &scope.catalog,
                &scope.schema,
                scope.authorization_revision,
                &query,
                actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await?;
    result.limit_publication(clock.as_ref(), result.value.valid_through)?;
    Ok(result)
}

/// Exact bounded current managed Iceberg namespace/table binding observation
/// for one authenticated Coordinator actor and selected source cut.
pub(crate) async fn read_managed_iceberg_catalog(
    root: &ActualRaft,
    route: MetaScopeRoute,
    tenant: String,
    principal: String,
    catalog: String,
    query: meta_protocol::managed::iceberg::ManagedIcebergCatalogQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ManagedIcebergCatalogReadObservation, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, observed, target, transport_actor| {
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            meta_state_machine::source::read_managed_iceberg_catalog(
                view,
                selected.generation,
                applied,
                target,
                &tenant,
                &principal,
                &catalog,
                &query,
                transport_actor,
                observed,
                membership,
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await
}
/// Resolve one current principal without selecting catalog grants or FILE targets.
pub(crate) async fn read_tenant_membership(
    root: &ActualRaft,
    route: MetaScopeRoute,
    principal: String,
    execution_count_tenant: Option<String>,
    expected_revision: Option<u64>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<TenantMembershipRead, ReadFailure> {
    use meta_state_machine::source::SourceActiveTenantRead;
    let selected = with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock.clone(),
        move |inner, view, selected, applied, observed, target, transport| {
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            meta_state_machine::source::read_source_active_tenant(
                view,
                selected.generation,
                applied,
                target,
                &principal,
                execution_count_tenant.as_deref(),
                transport,
                observed,
                membership,
                inner.apply_limits,
            )
            .map(Some)
        },
    )
    .await?;
    let (authorization_revision, valid_through, active, active_execution_count) = match selected.value {
        SourceActiveTenantRead::Active {
            tenant_id,
            query_limits,
            active_execution_count,
            authorization_revision,
            valid_through,
        } => (
            authorization_revision,
            valid_through,
            Some((tenant_id, query_limits)),
            active_execution_count,
        ),
        SourceActiveTenantRead::Absent {
            authorization_revision,
            valid_through,
        } => (authorization_revision, valid_through, None, None),
        SourceActiveTenantRead::Unavailable => return Err(ReadFailure::Unavailable),
    };
    if expected_revision.is_some_and(|expected| expected != authorization_revision) {
        return Err(ReadFailure::PermissionDenied);
    }
    let limit = selected
        .publication
        .continuation_until(clock.as_ref(), valid_through)?;
    let publication = metadata_publication(limit, limit.start_wall, clock.as_ref())?;
    Ok(CoordinatorMetadataRead {
        route: selected.route,
        applied: selected.applied,
        observed: selected.observed,
        expires_at: limit.absolute,
        publication,
        value: TenantMembershipObservation {
            active_execution_count,
            authorization_revision,
            active,
        },
    })
}

/// Exact current FILE/Stage/storage-profile ACL observation for one authenticated
/// Coordinator actor and selected source snapshot. When tenant is absent, the
/// server resolves exactly one current membership for principal in that same
/// pinned snapshot; no caller-supplied tenant or role is trusted.
pub(crate) async fn read_file_acl(
    root: &ActualRaft,
    route: MetaScopeRoute,
    tenant: Option<String>,
    principal: String,
    check: Option<meta_state_machine::source::FileAclCheck>,
    expected_authorization_revision: Option<u64>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CatalogAclReadObservation, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, observed, target, transport_actor| {
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            meta_state_machine::source::read_file_acl(
                view,
                selected.generation,
                applied,
                target,
                tenant.as_deref(),
                &principal,
                check.as_ref(),
                expected_authorization_revision,
                transport_actor,
                observed,
                membership,
                inner.apply_limits,
            )
        },
    )
    .await
}
pub(crate) async fn read_source_sql_session(
    root: &ActualRaft,
    route: MetaScopeRoute,
    intent: OriginalSqlSessionRead,
    archive_evidence: Option<ArchiveAdmissionEvidence>,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SourceSqlSessionReadOutcome, ReadFailure> {
    use meta_state_machine::source::SourceSqlSessionRead;
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let (route, activation_version, actor) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                &RootActorRole::AuthenticationIssuer,
                caller.certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let actor_cut = transport_actor_cut(&actor, route.clone());
            if let Err(e) = caller.require_current(
                ReceiptAdmissionPurpose::SourceAuthorityHistoryRead,
                &actor_cut,
                activation_version,
            ) {
                return Ok(Err(e));
            }
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let result = match &intent {
                OriginalSqlSessionRead::Known(i) => {
                    meta_state_machine::source::read_source_sql_session(
                        view,
                        selected.generation,
                        applied,
                        &route,
                        i,
                        &actor,
                        observed,
                        membership,
                        inner.apply_limits,
                        inner.crypto_provider()?,
                        archive_evidence.as_ref(),
                    )?
                }
                OriginalSqlSessionRead::Open(i) => {
                    meta_state_machine::source::read_source_sql_open_receipt(
                        view,
                        selected.generation,
                        applied,
                        &route,
                        i,
                        &actor,
                        observed,
                        membership,
                        inner.apply_limits,
                        inner.crypto_provider()?,
                        archive_evidence.as_ref(),
                    )?
                }
            };
            if matches!(result, SourceSqlSessionRead::Unavailable) {
                return Ok(Err(ReadFailure::Unavailable));
            }
            Ok(Ok((route, intent, result, actor_cut, activation_version)))
        },
    )
    .await?;
    let (route, intent, result, actor_cut, activation_version) = cut.value;
    let observed = cut.observed;
    match result {
        SourceSqlSessionRead::Observed(value) => {
            let (expires_at, publication) =
                session_publication(deadline, observed, value.valid_through, clock.as_ref())?;
            let selected = SourceSelectedObservation {
                route,
                applied: cut.applied,
                observed,
                revision: value.row_revision,
                value,
            };
            Ok(SourceSqlSessionReadOutcome::Selected(
                SelectedSqlSessionObservation::Observed {
                    selected,
                    expires_at,
                    publication,
                },
            ))
        }
        SourceSqlSessionRead::Rejected {
            reason,
            valid_through,
        } => {
            let (_, publication) =
                session_publication(deadline, observed, valid_through, clock.as_ref())?;
            Ok(SourceSqlSessionReadOutcome::Selected(
                SelectedSqlSessionObservation::Rejected {
                    reason,
                    publication,
                },
            ))
        }
        SourceSqlSessionRead::ArchiveRequired {
            operation_id,
            valid_through,
        } => {
            let (_, publication) =
                session_publication(deadline, observed, valid_through, clock.as_ref())?;
            Ok(SourceSqlSessionReadOutcome::Cold {
                route,
                intent,
                operation_id,
                publication,
                actor: actor_cut,
                activation_version,
            })
        }
        SourceSqlSessionRead::Unavailable => Err(ReadFailure::Unavailable),
    }
}

// A historical OPEN or assignment can outlive the active session. Keep the
// selected replay horizon and any shorter deadline from cold admission.
fn session_publication(
    deadline: ReadDeadline,
    observed: InstantValue,
    valid_through: InstantValue,
    clock: &dyn TrustedReadClock,
) -> Result<(InstantValue, crate::replica::ReadPublication), ReadFailure> {
    let limit = deadline
        .shorten_to(observed, valid_through)
        .map_err(|_| ReadFailure::DeadlineExceeded)?;
    Ok((
        limit.absolute,
        metadata_publication(limit, observed, clock)?,
    ))
}

#[cfg(test)]
mod route_tests {
    use super::*;
    use meta_protocol::{
        coordinator::COORDINATOR_REGISTRY_SCOPE, root::directory::EXECUTION_OWNER_SCOPE,
        worker::WORKER_REGISTRY_SCOPE,
    };

    fn binding(scope: &[u8]) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"source-cluster".to_vec(),
            group_id: b"source-root".to_vec(),
            scope_id: scope.to_vec(),
            owner_epoch: 3,
            directory_revision: 5,
            authority_epoch: 7,
        }
    }

    #[test]
    fn role_registry_reuses_only_the_already_selected_scope() {
        use RootActorRole::*;
        let root = binding(ROOT_DIRECTORY_SCOPE);
        let source = binding(SECURITY_SOURCE_PUBLICATION_SCOPE);
        let execution = binding(EXECUTION_OWNER_SCOPE);
        for (role, target, expected) in [
            (Administrator, &source, &root),
            (AuthenticationIssuer, &source, &source),
            (CatalogConfigProvider, &source, &source),
            (SemanticDefinitionProvider, &source, &source),
            (QualityResultProvider, &source, &source),
            (QueryJournalProvider, &execution, &execution),
        ] {
            let selected = actor_registry(&role, &root, target, |_| panic!("duplicate route read"));
            assert_eq!(selected.unwrap().unwrap(), *expected);
        }
        for (role, scope) in [
            (Worker, WORKER_REGISTRY_SCOPE),
            (Coordinator, COORDINATOR_REGISTRY_SCOPE),
        ] {
            let mut reads = 0;
            let selected = actor_registry(&role, &root, &source, |key| {
                reads += 1;
                assert_eq!(key, scope);
                Ok(Ok((binding(key), 13)))
            });
            assert_eq!(selected.unwrap().unwrap(), binding(scope));
            assert_eq!(reads, 1);
            assert_eq!(
                actor_registry(&role, &root, &source, |_| Ok(Err(ReadFailure::StaleRoute)))
                    .unwrap(),
                Err(ReadFailure::StaleRoute)
            );
            assert!(
                actor_registry(&role, &root, &source, |_| Err(err("physical route read"))).is_err()
            );
        }
    }

    #[test]
    fn metadata_publication_retains_the_last_sample_and_the_shorter_limit() {
        struct Clock(InstantValue);
        impl TrustedReadClock for Clock {
            fn now(&self) -> io::Result<InstantValue> {
                Ok(self.0)
            }
        }
        let t = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let request = ReadDeadline::start(t(10), t(15)).unwrap();
        let limit = request.shorten_to(t(10), t(14)).unwrap();
        let publication = metadata_publication(limit, t(10), &Clock(t(12))).unwrap();
        assert_eq!(publication.check(&Clock(t(12))), Ok(()));
        assert_eq!(
            publication.check(&Clock(t(11))),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(
            publication.check(&Clock(t(14))),
            Err(ReadFailure::DeadlineExceeded)
        );
        assert!(request.check(t(14), Some(t(10))).is_ok());

        let limit = request.shorten_to(t(10), t(16)).unwrap();
        let publication = metadata_publication(limit, t(10), &Clock(t(12))).unwrap();
        assert_eq!(publication.check(&Clock(t(14))), Ok(()));
        assert_eq!(
            publication.check(&Clock(t(15))),
            Err(ReadFailure::DeadlineExceeded)
        );
    }

    #[test]
    fn session_delivery_keeps_historical_replay_and_cold_limits_distinct() {
        struct Clock(InstantValue);
        impl TrustedReadClock for Clock {
            fn now(&self) -> io::Result<InstantValue> {
                Ok(self.0)
            }
        }
        let t = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let d = ReadDeadline::start(t(10), t(15)).unwrap();
        let active_end = t(11);
        let replay_end = t(14);
        assert!(matches!(
            session_publication(d, t(10), active_end, &Clock(t(11))),
            Err(ReadFailure::DeadlineExceeded)
        ));
        let (end, proof) = session_publication(d, t(10), replay_end, &Clock(t(12))).unwrap();
        assert_eq!(end, replay_end);
        assert_eq!(proof.check(&Clock(t(11))), Err(ReadFailure::Unavailable));
        assert_eq!(proof.check(&Clock(t(13))), Ok(()));
        assert_eq!(
            proof.check(&Clock(t(14))),
            Err(ReadFailure::DeadlineExceeded)
        );
        let cold = d.shorten_to(t(10), t(13)).unwrap();
        let (end, proof) = session_publication(cold, t(11), replay_end, &Clock(t(12))).unwrap();
        assert_eq!(end, t(13));
        assert_eq!(
            proof.check(&Clock(t(13))),
            Err(ReadFailure::DeadlineExceeded)
        );
    }
}
