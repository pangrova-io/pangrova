//! Journal command authorization and original receipt selection share one
//! pinned view. Selection never extends the owner or caller lifetime.
use super::{
    err, with_verified_view, ActualRaft, Arc, InstantValue, MetaScopeRoute, PersistedLogId,
    QueryJournalTransferReadIntent, ReadDeadline, ReadFailure, RootActorRole, SourceTransportActor,
    TrustedReadClock,
};
use crate::replica::{
    apply::{Inner, Selected},
    archive::admission::{require_cold_continuation, transport_actor_cut},
    authority::selection::{decode_scope, read_coordinator_lease},
    source::authority::{select_enrolled_actor, ActorTarget},
    source::bootstrap::select_pending_domain,
    ReadPublication,
};
use meta_protocol::{
    coordinator::CoordinatorPurpose,
    journal::command::{
        JournalTransportRole, QueryJournalCommand, QueryJournalIntent, QueryJournalReceipt,
    },
    receipt::admission::{ReceiptAdmissionActorCut, ReceiptAdmissionPurpose},
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveLimits, ArchiveRoot,
    },
    root::directory::{RootActorEnrollment, EXECUTION_OWNER_SCOPE, ROOT_DIRECTORY_SCOPE},
    state::{self, OperationReceipt, ReceiptBudget},
};
use meta_storage::{Family, ReadView};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalOriginal {
    pub route: MetaScopeRoute,
    pub intent: QueryJournalIntent,
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
}
fn selected_archive(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
) -> std::io::Result<(ArchiveRoot, ArchiveLimits)> {
    let g = selected.generation;
    let scope = EXECUTION_OWNER_SCOPE;
    let Some(raw) = view
        .read(
            Family::State,
            &state::receipt_budget_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("journal receipt budget absent");
    };
    let (br, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_retention_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("journal archive policy absent");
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
        return inner.corrupt("journal archive root absent");
    };
    let (ar, archive) = ArchiveRoot::decode(&raw, limits).map_err(err)?;
    if [br, pr, ar].iter().any(|n| *n > applied.index)
        || policy.scope_id != scope
        || archive.scope_id != scope
    {
        return inner.corrupt("journal archive selected mismatch");
    }
    Ok((archive, limits))
}
pub(crate) struct JournalContinuation {
    pub(crate) actor: ReceiptAdmissionActorCut,
    pub(crate) activation_version: u64,
}

struct SelectedJournalCommand {
    command: QueryJournalCommand,
    enrollment: Option<RootActorEnrollment>,
    archive: ArchiveRoot,
    limits: ArchiveLimits,
    expires: InstantValue,
}

impl SelectedJournalCommand {
    // Read member and credential from the same pinned view as the command.
    // Provider and administrator intents never borrow the owner's lease.
    fn continuation(
        &self,
        inner: &Inner,
        view: &ReadView<'_>,
        selected: &Selected,
        applied: PersistedLogId,
    ) -> std::io::Result<Result<JournalContinuation, ReadFailure>> {
        let command = &self.command;
        let mut actor = transport_actor_cut(&command.transport, command.route.clone());
        if command.intent.transport_subject().0 == JournalTransportRole::Coordinator {
            let Some(enrollment) = &self.enrollment else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let lease = match read_coordinator_lease(
                inner,
                view,
                selected,
                applied,
                command.observed_at,
                enrollment,
                actor.enrollment_revision,
                &actor.registry_route,
                &actor.scope_route,
                CoordinatorPurpose::ExistingExecutionRead,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            actor.coordinator = Some(lease.into_receipt_cut());
        }
        Ok(Ok(JournalContinuation {
            actor,
            activation_version: command.activation_version,
        }))
    }
}

fn select_command(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    original: &QueryJournalOriginal,
    certificate: [u8; 32],
    pending_only: bool,
    requested_until: InstantValue,
) -> std::io::Result<Result<SelectedJournalCommand, ReadFailure>> {
    if original.route.scope_id != EXECUTION_OWNER_SCOPE {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let (role, cert, revision) = original.intent.transport_subject();
    if cert != certificate {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let (activation, transport, enrollment, archive, limits) = match role {
        JournalTransportRole::Administrator => {
            let Some(root) = decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let root_route = root.binding().map_err(err)?;
            let (actor, archive, limits, activation) = match select_pending_domain(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
                certificate,
                cert,
                revision,
                &original.route,
                pending_only,
                EXECUTION_OWNER_SCOPE,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let transport = SourceTransportActor {
                certificate_sha256: certificate,
                enrollment_revision: actor.enrollment_revision,
                enrollment_sha256: actor.enrollment_sha256,
                permanent_process_sha256: actor.permanent_process_sha256,
                root_route: actor.route.clone(),
                registry_route: actor.route,
            };
            (activation, transport, None, archive, limits)
        }
        role => {
            let role = match role {
                JournalTransportRole::Coordinator => RootActorRole::Coordinator,
                JournalTransportRole::JournalProvider => RootActorRole::QueryJournalProvider,
                JournalTransportRole::Administrator => {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
            };
            let actor = match select_enrolled_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                ActorTarget::Expected(&original.route),
                &role,
                certificate,
                Some(revision),
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let (archive, limits) = selected_archive(inner, view, selected, applied)?;
            (
                actor.activation,
                actor.transport,
                Some(actor.enrollment),
                archive,
                limits,
            )
        }
    };
    let command = QueryJournalCommand {
        route: original.route.clone(),
        intent: original.intent.clone(),
        operation_id: original.operation_id.clone(),
        intent_sha256: original.intent_sha256,
        absolute_deadline: original.absolute_deadline,
        observed_at: observed,
        activation_version: activation,
        transport,
        archive_evidence: None,
    };
    if command.validate().is_err() {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let expires = if matches!(command.intent, QueryJournalIntent::QualifyProvider { .. }) {
        requested_until
    } else {
        let membership = crate::codec::stored_from_library(&selected.applied.1);
        let Some(expires) = meta_state_machine::source::qualify_query_journal_transport(
            view,
            selected.generation,
            applied,
            &command,
            membership,
            inner.apply_limits,
            inner.crypto_provider()?,
            requested_until,
        )?
        else {
            return Ok(Err(ReadFailure::PermissionDenied));
        };
        expires
    };
    Ok(Ok(SelectedJournalCommand {
        command,
        enrollment,
        archive,
        limits,
        expires,
    }))
}
/// Same selected original role/owner validation as prepare/resolve. The
/// archived body never authorizes a new provider START or other effect.
#[allow(clippy::too_many_arguments)]
pub(in crate::replica) fn select_cold_journal_actor(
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
) -> std::io::Result<
    Result<
        (
            meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
            InstantValue,
        ),
        ReadFailure,
    >,
> {
    use meta_protocol::receipt::admission::ReceiptAdmissionIntent;
    let ReceiptAdmissionIntent::QueryJournal {
        intent: body,
        absolute_deadline,
        resolve,
    } = intent
    else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    if *resolve == mutation {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let original = QueryJournalOriginal {
        route: route.clone(),
        intent: body.clone(),
        operation_id: body.operation_id().map_err(err)?,
        intent_sha256: QueryJournalCommand::intent_digest(body, *absolute_deadline).map_err(err)?,
        absolute_deadline: *absolute_deadline,
    };
    let current = match select_command(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        &original,
        certificate,
        mutation,
        requested_until,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let mut expires = current.expires;
    if mutation && !current.command.intent.custody_only() {
        match crate::replica::authority::selection::require_live_ordinary_floor(
            inner, view, observed,
        )? {
            Ok((_, floor)) => expires = expires.min(floor),
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(current
        .continuation(inner, view, selected, applied)?
        .map(|cut| (cut.actor, expires)))
}
fn known_receipt(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    command: &QueryJournalCommand,
    limits: ArchiveLimits,
) -> std::io::Result<Result<Option<QueryJournalReceipt>, ReadFailure>> {
    let key = state::receipt_key(
        selected.generation,
        EXECUTION_OWNER_SCOPE,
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
        return inner.corrupt("journal selected receipt key/revision mismatch");
    }
    let OperationReceipt::QueryJournal(r) = value else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    if r.intent_sha256 != command.intent_sha256
        || r.absolute_deadline != command.absolute_deadline
        || command.intent.require_outcome(&r.outcome).is_err()
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    if let QueryJournalIntent::QualifyProvider {
        scope_policy_sha256,
        ..
    } = &command.intent
    {
        if !matches!(&r.outcome,meta_protocol::journal::command::QueryJournalOutcome::Qualified{policy_sha256,..} if policy_sha256==scope_policy_sha256)
        {
            return Ok(Err(ReadFailure::PermissionDenied));
        }
    }
    Ok(Ok(Some(r)))
}
fn require_new_qualification(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    command: &QueryJournalCommand,
) -> std::io::Result<bool> {
    use meta_protocol::{
        group::floor::advance::GroupRecoveryPending,
        journal::provider::{query_journal_provider_key, QueryJournalProviderAuthority},
        root::scope::scope_recovery_pending_key,
    };
    let QueryJournalIntent::QualifyProvider {
        scope_policy_sha256,
        created,
        evidence,
        ..
    } = &command.intent
    else {
        return Ok(false);
    };
    let g = selected.generation;
    let Some(raw) = view
        .read(Family::State, &scope_recovery_pending_key(g).map_err(err)?)
        .map_err(err)?
    else {
        return Ok(false);
    };
    let GroupRecoveryPending::ScopeProvision(pending) =
        GroupRecoveryPending::decode(&raw).map_err(err)?
    else {
        return Ok(false);
    };
    if pending.route != command.route
        || pending.created != *created
        || !created.at_or_before(applied)
    {
        return Ok(false);
    }
    let Some(raw) = view
        .read(Family::State, &query_journal_provider_key(g).map_err(err)?)
        .map_err(err)?
    else {
        return Ok(false);
    };
    let (pr, policy) = QueryJournalProviderAuthority::decode(&raw).map_err(err)?;
    Ok(pr <= applied.index
        && policy.scope_policy_sha256 == *scope_policy_sha256
        && policy
            .qualify(
                *scope_policy_sha256,
                evidence.clone(),
                inner.crypto_provider()?,
            )
            .is_ok())
}
pub(crate) enum QueryJournalPrepared {
    Known(QueryJournalReceipt),
    New(QueryJournalCommand),
    Cold(JournalContinuation),
}
pub(crate) async fn prepare(
    root: &ActualRaft,
    original: QueryJournalOriginal,
    certificate: [u8; 32],
    cold: Option<(ArchiveAdmissionEvidence, JournalContinuation)>,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(QueryJournalPrepared, ReadPublication), ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match select_command(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &original,
                certificate,
                true,
                deadline.absolute_deadline(),
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let command = &current.command;
            let limits = current.limits;
            let mut expires = current.expires;
            if let Some((_, expected)) = &cold {
                // A newly hot receipt can race the absence proof. Validate the
                // same actor and activation before either replay or proposal.
                let cut = match current.continuation(inner, view, selected, applied)? {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                if let Err(e) = require_cold_continuation(
                    ReceiptAdmissionPurpose::QueryJournalMutation,
                    &cut.actor,
                    cut.activation_version,
                    &expected.actor,
                    expected.activation_version,
                ) {
                    return Ok(Err(e));
                }
            }
            match known_receipt(inner, view, selected, applied, command, limits)? {
                Ok(Some(r)) => return Ok(Ok((QueryJournalPrepared::Known(r), expires))),
                Ok(None) => (),
                Err(e) => return Ok(Err(e)),
            }
            if observed >= command.absolute_deadline {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if matches!(&command.intent, QueryJournalIntent::QualifyProvider { .. }) {
                if !require_new_qualification(inner, view, selected, applied, command)? {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
            } else if !command.intent.custody_only() {
                match crate::replica::authority::selection::require_live_ordinary_floor(
                    inner, view, observed,
                )? {
                    Ok((_, floor)) => expires = expires.min(floor),
                    Err(e) => return Ok(Err(e)),
                }
            }
            if current.archive.count != 0 && cold.is_none() {
                return Ok(current
                    .continuation(inner, view, selected, applied)?
                    .map(|cut| (QueryJournalPrepared::Cold(cut), expires)));
            }
            if let Some((evidence, _)) = cold.as_ref() {
                use meta_protocol::receipt::archive::retention::{
                    resolve_admission, AdmissionDecision,
                };
                let proof = evidence.decode_for_policy(limits).map_err(err)?;
                if !matches!(
                    resolve_admission(
                        &current.archive,
                        &command.route.scope_id,
                        &command.operation_id,
                        meta_protocol::receipt::archive::ReceiptKind::QueryJournal,
                        command.intent_sha256,
                        None,
                        Some(&proof),
                        limits
                    ),
                    Ok(AdmissionDecision::ProvenNewOperation)
                ) {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
            }
            if let QueryJournalIntent::Start {
                selector, terminal, ..
            } = &command.intent
            {
                let intent = QueryJournalTransferReadIntent {
                    route: command.route.clone(),
                    selector: selector.clone(),
                    terminal: *terminal,
                    purpose:
                        meta_state_machine::source::JournalTransferReadPurpose::LiveOriginalOwner,
                };
                if !meta_state_machine::source::qualify_query_journal_start(
                    view,
                    selected.generation,
                    applied,
                    &intent,
                    &command.transport,
                    observed,
                    command.absolute_deadline,
                    crate::codec::stored_from_library(&selected.applied.1),
                    inner.apply_limits,
                    inner.crypto_provider()?,
                )? {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
            }
            let mut command = current.command;
            command.archive_evidence = match cold {
                Some((evidence, _)) => Some(evidence),
                None => Some(
                    current
                        .archive
                        .empty_admission_evidence(limits)
                        .map_err(err)?,
                ),
            };
            Ok(Ok((QueryJournalPrepared::New(command), expires)))
        },
    )
    .await?;
    let (result, expires) = cut.value;
    let publication = ReadPublication::new(deadline, cut.observed, expires);
    publication.check(clock.as_ref())?;
    Ok((result, publication))
}
pub(crate) enum QueryJournalResolve {
    Known(QueryJournalReceipt),
    Cold(JournalContinuation),
    Missing,
}
pub(crate) async fn resolve(
    root: &ActualRaft,
    original: QueryJournalOriginal,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(QueryJournalResolve, ReadPublication), ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match select_command(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &original,
                certificate,
                false,
                deadline.absolute_deadline(),
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let status = match known_receipt(
                inner,
                view,
                selected,
                applied,
                &current.command,
                current.limits,
            )? {
                Ok(Some(r)) => QueryJournalResolve::Known(r),
                Ok(None) if current.archive.count == 0 => QueryJournalResolve::Missing,
                Ok(None) => match current.continuation(inner, view, selected, applied)? {
                    Ok(cut) => QueryJournalResolve::Cold(cut),
                    Err(e) => return Ok(Err(e)),
                },
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok((status, current.expires)))
        },
    )
    .await?;
    let (result, expires) = cut.value;
    let publication = ReadPublication::new(deadline, cut.observed, expires);
    publication.check(clock.as_ref())?;
    Ok((result, publication))
}
