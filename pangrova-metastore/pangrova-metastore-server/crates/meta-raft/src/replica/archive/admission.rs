//! Cold original receipt admission uses the same current selected actor,
//! root directory and original immutable archive owner. No caller-chosen
//! location, digest-only authority, new provider write or recovery fallback.
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::{
        self, decode_group, decode_scope, exact_membership, VerifiedActorContext,
    },
    read::deadline::ReadDeadline,
    read::with_verified_view,
    root::backup::BackupAuthorityObservation,
    root::control::load_root_actor,
    OperationClock, ReadFailure, TrustedReadClock,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::COORDINATOR_REGISTRY_SCOPE,
    index::pages::{PathReadLimits, MAX_PAGE_BYTES},
    index::DEPTH,
    object::ImmutableObjectRef,
    receipt::admission::{
        ReceiptAdmissionActorCut, ReceiptAdmissionIntent, ReceiptAdmissionPurpose,
    },
    receipt::archive::{
        index::{OriginalReadUse, OriginalReadWitness, WitnessProofSource},
        retention::{
            resolve_admission, resolve_historical_admission, AdmissionDecision,
            ArchiveAdmissionEvidence,
        },
        transfer::ProviderIdentity,
        ReceiptKind,
    },
    root::directory::{self, RootActorEnrollment, RootActorRole, ROOT_DIRECTORY_SCOPE},
    storage::PersistedLogId,
    worker::WorkerIdentity,
};
use meta_storage::{Family, ReadView};
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::sync::Mutex;
use std::{io, io::Read, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn selected_operation_expiry(
    purpose: ReceiptAdmissionPurpose,
    original: Option<InstantValue>,
    requested: InstantValue,
    now: InstantValue,
) -> Result<InstantValue, ReadFailure> {
    let end = if purpose.is_mutation() {
        requested.min(original.ok_or(ReadFailure::PermissionDenied)?)
    } else {
        requested
    };
    if now >= end {
        return Err(ReadFailure::DeadlineExceeded);
    }
    Ok(end)
}
fn final_selected_clock(
    deadline: ReadDeadline,
    now: InstantValue,
    latest: InstantValue,
    expires: InstantValue,
) -> Result<(), ReadFailure> {
    deadline.check(now, Some(latest)).map_err(|e| match e {
        crate::replica::read::deadline::DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
        crate::replica::read::deadline::DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
    })?;
    if now >= expires {
        return Err(ReadFailure::DeadlineExceeded);
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct ReceiptAdmissionRequest {
    pub route: MetaScopeRoute,
    pub user_certificate: [u8; 32],
    pub intent: Arc<ReceiptAdmissionIntent>,
}
#[derive(Clone, Debug)]
pub struct ReceiptAdmissionSelection {
    pub request: ReceiptAdmissionRequest,
    pub actor: ReceiptAdmissionActorCut,
    pub actor_sha256: [u8; 32],
    pub archive: meta_state_machine::archive::SelectedArchiveRead,
    pub root_route: MetaScopeRoute,
    pub observed: InstantValue,
    pub latest_observed: InstantValue,
    pub expires_at: InstantValue,
    worker: Option<(WorkerIdentity, Option<String>)>,
    provider: Option<ProviderIdentity>,
    provider_logical_id: Option<String>,
    provider_process: Option<String>,
}
/// Shared bounded proof that a cold continuation was admitted under the
/// same full original actor cut (certificate, enrollment revision and digest,
/// permanent process, root/registry/scope routes and coordinator cut) and the
/// same archive activation as the preceding domain selection. Any change to
/// any encoded field is a denied continuation, never a silently partial match.
pub fn require_cold_continuation(
    purpose: ReceiptAdmissionPurpose,
    actual_actor: &ReceiptAdmissionActorCut,
    actual_activation: u64,
    expected_actor: &ReceiptAdmissionActorCut,
    expected_activation: u64,
) -> Result<(), ReadFailure> {
    let expected = expected_actor
        .commitment(purpose)
        .map_err(|_| ReadFailure::PermissionDenied)?;
    let actual = actual_actor
        .commitment(purpose)
        .map_err(|_| ReadFailure::PermissionDenied)?;
    if expected != actual || actual_activation != expected_activation {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(())
}
/// Identity cut for a non-Coordinator source transport actor under one
/// already selected scope route. Domain callers supply the transport facts.
pub(crate) fn transport_actor_cut(
    actor: &meta_protocol::source::transport::SourceTransportActor,
    scope_route: MetaScopeRoute,
) -> ReceiptAdmissionActorCut {
    ReceiptAdmissionActorCut {
        certificate_sha256: actor.certificate_sha256,
        enrollment_revision: actor.enrollment_revision,
        enrollment_sha256: actor.enrollment_sha256,
        permanent_process_sha256: actor.permanent_process_sha256,
        root_route: actor.root_route.clone(),
        registry_route: actor.registry_route.clone(),
        scope_route,
        coordinator: None,
    }
}
impl ReceiptAdmissionSelection {
    /// Verify this earlier/later cold selection still matches the original
    /// domain selection's full actor commitment and activation version.
    pub fn require_cold_continuation(
        &self,
        expected_actor: &ReceiptAdmissionActorCut,
        expected_activation: u64,
    ) -> Result<(), ReadFailure> {
        require_cold_continuation(
            self.request.intent.purpose(),
            &self.actor,
            self.archive.activation_version,
            expected_actor,
            expected_activation,
        )
    }
    pub fn same_current(&self, other: &Self) -> bool {
        self.request.route == other.request.route
            && self.request.user_certificate == other.request.user_certificate
            && self.request.intent == other.request.intent
            && self.actor == other.actor
            && self.actor_sha256 == other.actor_sha256
            && self.root_route == other.root_route
            && self.worker == other.worker
            && self.provider == other.provider
            && self.provider_logical_id == other.provider_logical_id
            && self.provider_process == other.provider_process
            && self.expires_at == other.expires_at
            && self.latest_observed <= other.observed
            && other.observed <= other.latest_observed
            && self.archive.same_archive_cut(&other.archive)
    }
    pub fn required_through(&self) -> io::Result<InstantValue> {
        self.archive
            .root
            .min_retained_through
            .ok_or_else(|| err("nonempty original archive retention absent"))
    }
    pub fn path_budget(&self) -> PathReadLimits {
        PathReadLimits {
            max_page_reads: DEPTH + 1,
            max_total_bytes: (DEPTH as u64 + 1)
                * self
                    .archive
                    .limits
                    .max_object_bytes
                    .min(MAX_PAGE_BYTES as u64),
        }
    }
    pub fn require_original_receipt_actor(
        &self,
        receipt: &meta_protocol::state::OperationReceipt,
    ) -> io::Result<bool> {
        use meta_protocol::state::OperationReceipt;
        let intent = &*self.request.intent;
        let operation = intent.operation_id().map_err(err)?;
        let digest = intent.intent_sha256().map_err(err)?;
        let history = intent.purpose().is_history_read();
        if receipt.operation_id().map_err(err)? != operation
            || receipt.applied_revision().map_err(err)? > self.archive.applied.index
        {
            return Ok(false);
        }
        if !history && receipt.intent_sha256().map_err(err)? != digest {
            return Ok(false);
        }
        Ok(match (intent, receipt) {
            (ReceiptAdmissionIntent::WorkerMutation(v), OperationReceipt::Worker(r)) => {
                self.worker.as_ref().is_some_and(|(identity, pool)| {
                    identity == &v.identity
                        && identity == &r.identity
                        && r.absolute_deadline == v.absolute_deadline
                        && r.require_qualified_pool(pool.as_deref()).is_ok()
                        && r.outcome != meta_protocol::worker::WorkerOutcome::NotAdmitted
                })
            }
            (ReceiptAdmissionIntent::WorkerResolve { .. }, OperationReceipt::Worker(r)) => {
                self.worker.as_ref().is_some_and(|(identity, pool)| {
                    identity == &r.identity
                        && r.require_qualified_pool(pool.as_deref()).is_ok()
                        && r.outcome != meta_protocol::worker::WorkerOutcome::NotAdmitted
                })
            }
            (
                ReceiptAdmissionIntent::Execution { intent, .. },
                OperationReceipt::ExecutionOwner(r),
            ) => r.require_replay(intent).is_ok(),
            (
                ReceiptAdmissionIntent::TaskWindow { intent, .. },
                OperationReceipt::TaskWindow(r),
            ) => r.require_replay(intent).is_ok(),
            (
                ReceiptAdmissionIntent::QueryJournal {
                    intent,
                    absolute_deadline,
                    ..
                },
                OperationReceipt::QueryJournal(r),
            ) => {
                r.absolute_deadline == *absolute_deadline
                    && intent.require_outcome(&r.outcome).is_ok()
                    && match intent {
                        meta_protocol::journal::command::QueryJournalIntent::QualifyProvider {
                            scope_policy_sha256,
                            ..
                        } => {
                            matches!(&r.outcome,meta_protocol::journal::command::QueryJournalOutcome::Qualified{policy_sha256,..} if scope_policy_sha256==policy_sha256)
                        }
                        _ => true,
                    }
            }
            (
                ReceiptAdmissionIntent::SourceAuthority { preimage, .. },
                OperationReceipt::SourceAuthority(r),
            ) => {
                r.absolute_deadline == preimage.absolute_deadline
                    && preimage.intent.require_outcome(&r.outcome).is_ok()
            }
            (
                ReceiptAdmissionIntent::SourceBootstrap { intent, .. },
                OperationReceipt::SourceAuthority(r),
            ) => intent
                .action
                .require_replay(r, &digest, intent.absolute_deadline)
                .is_ok(),
            (
                ReceiptAdmissionIntent::SourceCdcStatus { preimage, .. },
                OperationReceipt::SourceAuthority(r),
            ) => {
                // The original actor and deadline may differ from today's reader.
                // The source owner checks the selected consumer and lease on the final view.
                matches!(&r.outcome, meta_protocol::source::publication::SourceOutcome::Cdc(_))
                    && preimage.intent.require_outcome(&r.outcome).is_ok()
            }
            (
                ReceiptAdmissionIntent::SourceAuthorityHistory { read },
                OperationReceipt::SourceAuthority(r),
            ) => {
                use meta_protocol::{
                    source::publication::SourceOutcome, source::session::SqlSessionReceiptRead,
                };
                read.operation_id().map_err(err)? == r.operation_id
                    && match (read, &r.outcome) {
                        (
                            SqlSessionReceiptRead::Assignment(i),
                            SourceOutcome::SqlSession {
                                session_id,
                                revision,
                                closed: false,
                                ..
                            },
                        ) => *session_id == i.session_id && *revision > 0,
                        (
                            SqlSessionReceiptRead::Open(_),
                            SourceOutcome::SqlSession {
                                session_id,
                                revision: 0,
                                closed: false,
                                ..
                            },
                        ) => *session_id != [0; 16],
                        _ => false,
                    }
            }
            _ => false,
        })
    }
    /// Preserve a verified absence for the CDC read only. The admission decision remains
    /// unavailable, so no consumer can interpret this as permission for a new mutation.
    pub(crate) fn cdc_absence(&self, evidence: &ArchiveAdmissionEvidence) -> io::Result<bool> {
        use meta_protocol::receipt::archive::{lookup_historical, LookupDecision};
        if self.request.intent.purpose() != ReceiptAdmissionPurpose::SourceCdcStatus
            || self.archive.hot_receipt.is_some()
        {
            return Ok(false);
        }
        let proof = evidence.decode_for_policy(self.archive.limits).map_err(err)?;
        if proof.archived_receipt_bytes.is_some() || proof.membership.leaf.is_some() {
            return Ok(false);
        }
        let operation = self.request.intent.operation_id().map_err(err)?;
        Ok(matches!(
            lookup_historical(
                &self.archive.root,
                &self.request.route.scope_id,
                &operation,
                ReceiptKind::SourceAuthority,
                Some(&proof.membership),
                self.archive.limits,
            )
            .map_err(err)?,
            LookupDecision::ProvenNonmembership
        ))
    }

    pub fn decide(
        &self,
        evidence: Option<&ArchiveAdmissionEvidence>,
    ) -> io::Result<AdmissionDecision> {
        let identity = self.request.intent.operation_id().map_err(err)?;
        let digest = self.request.intent.intent_sha256().map_err(err)?;
        let proof = evidence
            .map(|e| e.decode_for_policy(self.archive.limits))
            .transpose()
            .map_err(err)?;
        let result = if self.request.intent.purpose().is_history_read() {
            resolve_historical_admission(
                &self.archive.root,
                &self.request.route.scope_id,
                &identity,
                self.request.intent.purpose().kind(),
                proof.as_ref(),
                self.archive.limits,
            )
            .map_err(err)?
        } else {
            resolve_admission(
                &self.archive.root,
                &self.request.route.scope_id,
                &identity,
                self.request.intent.purpose().kind(),
                digest,
                self.archive.hot_receipt.as_deref(),
                proof.as_ref(),
                self.archive.limits,
            )
            .map_err(err)?
        };
        if let AdmissionDecision::ExactReplay(r) = &result {
            if !self.require_original_receipt_actor(r)? {
                return Ok(AdmissionDecision::Conflict);
            }
        }
        Ok(result)
    }
}
pub struct ReceiptAdmissionResult {
    pub selected: ReceiptAdmissionSelection,
    pub evidence: Option<ArchiveAdmissionEvidence>,
    pub decision: AdmissionDecision,
    pub(crate) clock: Arc<OperationClock>,
}
impl ReceiptAdmissionResult {
    /// Keep the actual accumulated source through the original proposal owner;
    /// narrowing the existing deadline never reanchors the observation clock.
    pub(crate) fn finish_timing(
        &self,
        deadline: ReadDeadline,
    ) -> Result<(ReadDeadline, Arc<dyn TrustedReadClock>, InstantValue), ReadFailure> {
        let observed = self.clock.now().map_err(|_| ReadFailure::Unavailable)?;
        final_selected_clock(
            deadline,
            observed,
            self.selected.latest_observed,
            self.selected.expires_at,
        )?;
        let bounded = deadline
            .shorten_to(observed, self.selected.expires_at)
            .map_err(|_| ReadFailure::DeadlineExceeded)?;
        Ok((bounded, self.clock.clone(), observed))
    }
}
/// Both original real provider and root peer identities are independently
/// selected from the current root directory/membership under the same view.
#[allow(clippy::too_many_arguments)]
fn select_provider_peer(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    now: InstantValue,
    root: &MetaScopeRoute,
    provider: [u8; 32],
    peer: [u8; 32],
) -> io::Result<Result<(ProviderIdentity, String, String), ReadFailure>> {
    if provider == peer || provider == [0; 32] || peer == [0; 32] {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let Some(scope) = decode_scope(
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
    if scope.binding().map_err(err)? != *root || !scope.permits_ordinary(root).map_err(err)? {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let Some(descriptor) = decode_group(inner, view, selected, group, cluster, applied)? else {
        return Ok(Err(ReadFailure::Unavailable));
    };
    if let Err(e) = exact_membership(selected, &descriptor, cluster, group, applied) {
        return Ok(Err(e));
    }
    if !descriptor
        .replica_nodes
        .iter()
        .any(|n| n.voter && n.peer_certificate_sha256 == peer)
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let a = match load_root_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        now,
        root,
        provider,
        RootActorRole::BackupProvider,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    Ok(Ok((
        crate::replica::root::backup::provider_identity(&a),
        a.enrollment.logical_id,
        a.enrollment.process_incarnation,
    )))
}
async fn coordinator_context(
    root: &ActualRaft,
    request: &ReceiptAdmissionRequest,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Option<VerifiedActorContext>, ReadFailure> {
    match &*request.intent {
        ReceiptAdmissionIntent::Execution { .. } | ReceiptAdmissionIntent::TaskWindow { .. } => {
            Ok(Some(
                crate::replica::execution::owner::cold_execution_authorization(
                    root,
                    &request.route,
                    request.user_certificate,
                    Some(request.intent.as_ref()),
                    request.intent.purpose().is_mutation(),
                    deadline,
                    clock,
                )
                .await?,
            ))
        }
        ReceiptAdmissionIntent::QueryJournal {
            intent, resolve, ..
        } if intent.transport_subject().0
            == meta_protocol::journal::command::JournalTransportRole::Coordinator =>
        {
            let current = if !*resolve && !intent.custody_only() {
                selection::authorize_live(
                    root,
                    root,
                    request.route.clone(),
                    request.user_certificate,
                    deadline,
                    clock,
                )
                .await?
            } else {
                selection::authorize(
                    root,
                    root,
                    request.route.clone(),
                    request.user_certificate,
                    deadline,
                    clock,
                )
                .await?
            };
            Ok(Some(current))
        }
        _ => Ok(None),
    }
}
pub(crate) async fn select_receipt_admission(
    root: &ActualRaft,
    request: ReceiptAdmissionRequest,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    provider_peer: Option<([u8; 32], [u8; 32])>,
) -> Result<ReceiptAdmissionSelection, ReadFailure> {
    let purpose = request.intent.purpose();
    let operation = request
        .intent
        .operation_id()
        .map_err(|_| ReadFailure::PermissionDenied)?;
    if request.user_certificate == [0; 32]
        || purpose.require_scope(&request.route.scope_id).is_err()
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let ctx = coordinator_context(root, &request, deadline, clock.clone()).await?;
    let selected_ctx = ctx.clone();
    let original = request.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, now| {
            let mutation = purpose.is_mutation();
            let mut worker = None;
            let mut expires = match selected_operation_expiry(
                purpose,
                original.intent.absolute_deadline(),
                deadline.absolute_deadline(),
                now,
            ) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let actor = match &*original.intent {
                ReceiptAdmissionIntent::WorkerMutation(_)
                | ReceiptAdmissionIntent::WorkerResolve { .. } => {
                    let a = match crate::replica::worker::mutation::select_cold_worker_actor(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        now,
                        &original.route,
                        original.user_certificate,
                        Some(original.intent.as_ref()),
                        mutation,
                        deadline,
                    )? {
                        Ok(v) => v,
                        Err(e) => return Ok(Err(e)),
                    };
                    worker = Some((a.identity, a.pool));
                    expires = expires.min(a.expires);
                    a.facts
                }
                ReceiptAdmissionIntent::Execution { .. }
                | ReceiptAdmissionIntent::TaskWindow { .. } => {
                    let Some(ctx) = selected_ctx.as_ref() else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    if let Err(e) = crate::replica::execution::owner::check_selected(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        now,
                        &original.route,
                        ctx,
                    )? {
                        return Ok(Err(e));
                    }
                    expires = expires.min(ctx.authority_expires_at());
                    crate::replica::execution::owner::cold_execution_facts(ctx)?
                }
                ReceiptAdmissionIntent::QueryJournal { .. } => {
                    match crate::replica::query::journal::select_cold_journal_actor(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        now,
                        &original.route,
                        original.user_certificate,
                        original.intent.as_ref(),
                        mutation,
                        expires,
                    )? {
                        Ok((actor, end)) => {
                            expires = expires.min(end);
                            actor
                        }
                        Err(e) => return Ok(Err(e)),
                    }
                }
                ReceiptAdmissionIntent::SourceAuthority { .. }
                | ReceiptAdmissionIntent::SourceBootstrap { .. }
                | ReceiptAdmissionIntent::SourceAuthorityHistory { .. }
                | ReceiptAdmissionIntent::SourceCdcStatus { .. } => {
                    match crate::replica::source::authority::select_cold_source_actor(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        now,
                        &original.route,
                        original.user_certificate,
                        original.intent.as_ref(),
                        mutation,
                        expires,
                    )? {
                        Ok((actor, end)) => {
                            expires = end;
                            actor
                        }
                        Err(e) => return Ok(Err(e)),
                    }
                }
            };
            if let Some(ctx) = selected_ctx.as_ref() {
                let exact = crate::replica::execution::owner::cold_execution_facts(ctx)?;
                // The selected view and the enclosing coordinator authorization
                // must agree even across a renewal of the same process.
                if actor != exact {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                expires = expires.min(ctx.authority_expires_at());
            }
            if now >= expires {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            }
            let actor_sha256 = actor.commitment(purpose).map_err(err)?;
            let Some(archive) = meta_state_machine::archive::select_current_archive_read(
                view,
                selected.generation,
                applied,
                &original.route,
                &operation,
            )?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let root_route = actor.root_route.clone();
            let (provider, provider_logical_id, provider_process) =
                if let Some((provider, peer)) = provider_peer {
                    let (p, id, process) = match select_provider_peer(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        now,
                        &root_route,
                        provider,
                        peer,
                    )? {
                        Ok(v) => v,
                        Err(e) => return Ok(Err(e)),
                    };
                    (Some(p), Some(id), Some(process))
                } else {
                    (None, None, None)
                };
            Ok(Ok(ReceiptAdmissionSelection {
                request: original,
                actor,
                actor_sha256,
                archive,
                root_route,
                observed: now,
                latest_observed: now,
                expires_at: expires,
                worker,
                provider,
                provider_logical_id,
                provider_process,
            }))
        },
    )
    .await?;
    let mut latest = cut.observed;
    if let Some(before) = ctx {
        let Some(after) = coordinator_context(root, &request, deadline, clock.clone()).await?
        else {
            return Err(ReadFailure::PermissionDenied);
        };
        if !before.unchanged_at(&after, latest) {
            return Err(ReadFailure::Unavailable);
        }
        latest = after.observed;
    }
    let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
    final_selected_clock(deadline, now, latest, cut.value.expires_at)?;
    let mut value = cut.value;
    value.latest_observed = now;
    Ok(value)
}
/// Exact header for one original page/receipt range. Header admission only
/// allocates the bounded two-section spool; it cannot authorize SDK I/O.
#[derive(Clone, Debug)]
pub struct ReceiptAdmissionRangeClaim {
    pub root_route: MetaScopeRoute,
    pub scope_route: MetaScopeRoute,
    pub purpose: ReceiptAdmissionPurpose,
    pub kind: ReceiptKind,
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub user_certificate: [u8; 32],
    pub actor_sha256: [u8; 32],
    pub original_deadline: Option<InstantValue>,
    pub root_commitment: [u8; 32],
    pub expected_applied: PersistedLogId,
    pub original: ImmutableObjectRef,
    pub absolute_deadline: InstantValue,
    pub required_through: InstantValue,
    pub offset: u64,
    pub length: u64,
    pub intent_length: u64,
    pub intent_body_sha256: [u8; 32],
    pub witness_length: u64,
    pub witness_sha256: [u8; 32],
}
#[derive(Clone, Debug)]
pub struct ReceiptAdmissionPreflight {
    pub maximum_intent_bytes: u64,
    pub maximum_witness_bytes: u64,
    pub expires_at: InstantValue,
    pub provider: ProviderIdentity,
}
impl ReceiptAdmissionRangeClaim {
    fn validate(&self, deadline: ReadDeadline) -> bool {
        self.kind == self.purpose.kind()
            && self
                .purpose
                .require_scope(&self.scope_route.scope_id)
                .is_ok()
            && self.root_route.validate().is_ok()
            && self.scope_route.validate().is_ok()
            && self.root_route.scope_id == ROOT_DIRECTORY_SCOPE
            && self.root_route.cluster_incarnation == self.scope_route.cluster_incarnation
            && self.root_route.group_id == self.scope_route.group_id
            && !self.operation_id.is_empty()
            && self.operation_id.len() <= 128
            && self.expected_applied.index > 0
            && [
                self.intent_sha256,
                self.user_certificate,
                self.actor_sha256,
                self.root_commitment,
                self.intent_body_sha256,
                self.witness_sha256,
            ]
            .iter()
            .all(|v| *v != [0; 32])
            && self.intent_length > 0
            && self.intent_length <= self.purpose.maximum_body_bytes() as u64
            && self.witness_length >= 34
            && self.length > 0
            && self.original_deadline.is_some() == self.purpose.requires_original_deadline()
            && self
                .original_deadline
                .is_none_or(|v| v.validate().is_ok() && v.nano % 1000 == 0)
            && self.absolute_deadline.validate().is_ok()
            && self.absolute_deadline.nano % 1000 == 0
            && self.required_through.validate().is_ok()
            && self.required_through.nano % 1000 == 0
            && self.offset.checked_add(self.length).is_some_and(|end| {
                u64::try_from(self.original.size_bytes).is_ok_and(|size| end <= size)
            })
            && deadline.absolute_deadline() <= self.absolute_deadline
    }
    fn require_selected(
        &self,
        selected: &ReceiptAdmissionSelection,
        deadline: ReadDeadline,
    ) -> io::Result<bool> {
        let required = selected.required_through()?;
        Ok(selected.root_route == self.root_route
            && selected.archive.route == self.scope_route
            && selected.archive.operation_id() == self.operation_id
            && selected.archive.hot_receipt.is_none()
            && selected.archive.root_commitment().map_err(err)? == self.root_commitment
            && self.expected_applied.at_or_before(selected.archive.applied)
            && selected.actor_sha256 == self.actor_sha256
            && selected.request.user_certificate == self.user_certificate
            && selected.request.intent.purpose() == self.purpose
            && required == self.required_through
            && deadline.absolute_deadline() <= required
            && deadline.absolute_deadline() <= selected.expires_at)
    }
}
/// Header-only bounded selected preflight. It independently authenticates
/// the actual provider/root peer and currently enrolled user role before
/// any spool allocation, not authority to read any immutable object.
pub(crate) async fn preflight_receipt_admission(
    raft: &ActualRaft,
    claim: ReceiptAdmissionRangeClaim,
    provider: [u8; 32],
    peer: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ReceiptAdmissionPreflight, ReadFailure> {
    if !claim.validate(deadline)
        || claim.user_certificate == provider
        || claim.user_certificate == peer
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut=with_verified_view(raft,deadline,clock,move|inner,view,selected,cluster,group,applied,now|{
  let (p,_,_)=match select_provider_peer(inner,view,selected,cluster,group,applied,now,&claim.root_route,provider,peer)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let Some(raw)=view.read(Family::State,&directory::actor_enrollment_key(selected.generation,claim.user_certificate).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let(rev,a)=RootActorEnrollment::decode(&raw).map_err(err)?;
  if claim.purpose==ReceiptAdmissionPurpose::SourceCdcStatus && a.role!=RootActorRole::Coordinator {
   return Ok(Err(ReadFailure::PermissionDenied))
  }
  let source=claim.purpose.is_source_authority();
  let role=if source{matches!(a.role,RootActorRole::Administrator|RootActorRole::Coordinator|RootActorRole::Worker|RootActorRole::AuthenticationIssuer|RootActorRole::CatalogConfigProvider | RootActorRole::SemanticDefinitionProvider | RootActorRole::QualityResultProvider)}else{match claim.purpose{ReceiptAdmissionPurpose::WorkerMutation|ReceiptAdmissionPurpose::WorkerResolve=>a.role==RootActorRole::Worker,ReceiptAdmissionPurpose::ExecutionMutation|ReceiptAdmissionPurpose::ExecutionResolve=>a.role==RootActorRole::Coordinator,ReceiptAdmissionPurpose::TaskWindowMutation|ReceiptAdmissionPurpose::TaskWindowResolve=>a.role==RootActorRole::TaskWindow,_=>matches!(a.role,RootActorRole::Coordinator|RootActorRole::QueryJournalProvider|RootActorRole::Administrator)}};
  if !role||!a.active||a.certificate_sha256!=claim.user_certificate||a.cluster_incarnation!=cluster||a.root_authority_epoch!=claim.root_route.authority_epoch||rev>applied.index||
   (!source&&a.role!=RootActorRole::Administrator&&a.allowed_scopes.binary_search(&claim.scope_route.scope_id).is_err()){return Ok(Err(ReadFailure::PermissionDenied))}
  let process=directory::RootActorProcess::for_actor(&a).map_err(err)?;
  let Some(raw)=view.read(Family::State,&process.key(selected.generation).map_err(err)?).map_err(err)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let(r,v)=directory::RootActorProcess::decode(&raw).map_err(err)?;
  // All active root enrollments and their permanent process row are
  // atomically created with the same scalar revision; revoke is already
  // denied above. Do not reserve a bounded spool from a stale process cut.
  if r!=rev||r>applied.index||v!=process{return inner.corrupt("cold original active user process differs")}
  if source{
   let cut=match crate::replica::source::authority::select_source_grant_actor(inner,view,selected,cluster,group,applied,now,&claim.scope_route,claim.user_certificate,&a.role,rev)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
   if cut.commitment(claim.purpose).map_err(err)?!=claim.actor_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
  }else{match a.role{
   RootActorRole::Worker=>{
    let current=match crate::replica::worker::mutation::select_cold_worker_actor(inner,view,selected,cluster,group,applied,now,&claim.scope_route,claim.user_certificate,None,claim.purpose.is_mutation(),deadline)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
    if current.facts.commitment(claim.purpose).map_err(err)?!=claim.actor_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
   },
   RootActorRole::Coordinator|RootActorRole::QueryJournalProvider=>{
    let(_,_,transport)=match crate::replica::source::authority::select_actor(inner,view,selected,cluster,group,applied,now,&claim.scope_route,&a.role,claim.user_certificate,Some(rev))?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
    if a.role==RootActorRole::Coordinator{
     if matches!(claim.purpose,ReceiptAdmissionPurpose::ExecutionMutation){if let Err(e)=crate::replica::authority::selection::require_live_ordinary_floor(inner,view,now)?{return Ok(Err(e))}}
     // Original typed body and current exact Coordinator lease/fence remain
     // mandatory after the complete bounded spool, before any SDK read.
    }else{
     let facts=ReceiptAdmissionActorCut{certificate_sha256:transport.certificate_sha256,enrollment_revision:transport.enrollment_revision,enrollment_sha256:transport.enrollment_sha256,permanent_process_sha256:transport.permanent_process_sha256,root_route:transport.root_route,registry_route:transport.registry_route,scope_route:claim.scope_route.clone(),coordinator:None};
     if facts.commitment(claim.purpose).map_err(err)?!=claim.actor_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
    }
   },
   RootActorRole::TaskWindow=>{
    if !matches!(claim.purpose,ReceiptAdmissionPurpose::TaskWindowMutation|ReceiptAdmissionPurpose::TaskWindowResolve){return Ok(Err(ReadFailure::PermissionDenied))}
    let(_,_,transport)=match crate::replica::source::authority::select_actor(inner,view,selected,cluster,group,applied,now,&claim.scope_route,&a.role,claim.user_certificate,Some(rev))?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
    let Some(registry_scope)=decode_scope(inner,view,selected,COORDINATOR_REGISTRY_SCOPE,cluster,applied)? else{return Ok(Err(ReadFailure::StaleRoute))};
    let registry_route=match registry_scope.binding(){Ok(v)=>v,Err(_)=>return Ok(Err(ReadFailure::StaleRoute))};
    if registry_route.group_id!=group||registry_route.cluster_incarnation!=cluster||!registry_scope.permits_ordinary(&registry_route).map_err(err)?{return Ok(Err(ReadFailure::StaleRoute))}
    let lease=match crate::replica::authority::selection::task_window_coordinator_cut(inner,view,selected,applied,now,&a,&claim.root_route,&registry_route,&claim.scope_route)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
    if claim.purpose==ReceiptAdmissionPurpose::TaskWindowMutation{if let Err(e)=crate::replica::authority::selection::require_live_ordinary_floor(inner,view,now)?{return Ok(Err(e))}}
    let facts=ReceiptAdmissionActorCut{certificate_sha256:transport.certificate_sha256,enrollment_revision:transport.enrollment_revision,enrollment_sha256:transport.enrollment_sha256,permanent_process_sha256:transport.permanent_process_sha256,root_route:transport.root_route,registry_route:transport.registry_route,scope_route:claim.scope_route.clone(),coordinator:Some(lease.into_receipt_cut())};
    if facts.commitment(claim.purpose).map_err(err)?!=claim.actor_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
   },
   RootActorRole::Administrator=>{
    let current=match load_root_actor(inner,view,selected,cluster,group,applied,now,&claim.root_route,claim.user_certificate,RootActorRole::Administrator)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
    let facts=ReceiptAdmissionActorCut{certificate_sha256:current.enrollment.certificate_sha256,enrollment_revision:current.enrollment_revision,enrollment_sha256:current.enrollment_sha256,permanent_process_sha256:current.permanent_process_sha256,root_route:current.route.clone(),registry_route:current.route,scope_route:claim.scope_route.clone(),coordinator:None};
    if facts.commitment(claim.purpose).map_err(err)?!=claim.actor_sha256{return Ok(Err(ReadFailure::PermissionDenied))}
   },
   _=>return Ok(Err(ReadFailure::PermissionDenied)),
  }}
  let Some(archive)=meta_state_machine::archive::select_current_archive_read(view,selected.generation,applied,&claim.scope_route,&claim.operation_id)?else{return Ok(Err(ReadFailure::StaleRoute))};
  if archive.hot_receipt.is_some()||archive.root_commitment().map_err(err)?!=claim.root_commitment||!claim.expected_applied.at_or_before(applied)||archive.root.min_retained_through!=Some(claim.required_through)||claim.required_through<deadline.absolute_deadline()||claim.original.validate(archive.limits.max_object_bytes).is_err(){return Ok(Err(ReadFailure::PermissionDenied))}
  let max=PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:(DEPTH as u64+1)*archive.limits.max_object_bytes.min(MAX_PAGE_BYTES as u64)};
  let witness=OriginalReadWitness::maximum_stream_bytes(max).map_err(err)?;
  let intent=claim.purpose.maximum_body_bytes().min(inner.entry_limits.max_command_bytes) as u64;
  if claim.intent_length>intent||claim.witness_length>witness{return Ok(Err(ReadFailure::PermissionDenied))}
  let expires_at=match selected_operation_expiry(claim.purpose,claim.original_deadline,deadline.absolute_deadline(),now){Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  Ok(Ok(ReceiptAdmissionPreflight{maximum_intent_bytes:intent,maximum_witness_bytes:witness,expires_at,provider:p}))
 }).await?;
    Ok(cut.value)
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn verify_receipt_admission_range(
    raft: &ActualRaft,
    claim: ReceiptAdmissionRangeClaim,
    intent: Arc<dyn WitnessProofSource>,
    witness: Arc<dyn WitnessProofSource>,
    provider: [u8; 32],
    peer: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<BackupAuthorityObservation, ReadFailure> {
    let pre =
        preflight_receipt_admission(raft, claim.clone(), provider, peer, deadline, clock.clone())
            .await?;
    if intent.len() != claim.intent_length
        || intent.sha256() != claim.intent_body_sha256
        || witness.len() != claim.witness_length
        || witness.sha256() != claim.witness_sha256
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let c = claim.clone();
    let maximum_intent = pre.maximum_intent_bytes;
    let decoded = tokio::time::timeout_at(
        deadline.monotonic_end(),
        tokio::task::spawn_blocking(move || -> Result<ReceiptAdmissionIntent, ReadFailure> {
            let mut raw = Vec::new();
            let mut reader = intent
                .open_reader()
                .map_err(|_| ReadFailure::PermissionDenied)?;
            (&mut reader)
                .take(
                    maximum_intent
                        .checked_add(1)
                        .ok_or(ReadFailure::PermissionDenied)?,
                )
                .read_to_end(&mut raw)
                .map_err(|_| ReadFailure::Unavailable)?;
            if raw.len() as u64 != c.intent_length
                || <[u8; 32]>::from(Sha256::digest(&raw)) != c.intent_body_sha256
            {
                return Err(ReadFailure::PermissionDenied);
            }
            let body = ReceiptAdmissionIntent::decode_body(c.purpose, &raw, c.original_deadline)
                .map_err(|_| ReadFailure::PermissionDenied)?;
            if body
                .operation_id()
                .map_err(|_| ReadFailure::PermissionDenied)?
                != c.operation_id
                || body
                    .intent_sha256()
                    .map_err(|_| ReadFailure::PermissionDenied)?
                    != c.intent_sha256
            {
                return Err(ReadFailure::PermissionDenied);
            }
            Ok(body)
        }),
    )
    .await
    .map_err(|_| ReadFailure::DeadlineExceeded)?
    .map_err(|_| ReadFailure::Unavailable)??;
    let request = ReceiptAdmissionRequest {
        route: claim.scope_route.clone(),
        user_certificate: claim.user_certificate,
        intent: Arc::new(decoded),
    };
    let before = select_receipt_admission(
        raft,
        request.clone(),
        deadline,
        clock.clone(),
        Some((provider, peer)),
    )
    .await?;
    if !claim
        .require_selected(&before, deadline)
        .map_err(|_| ReadFailure::PermissionDenied)?
        || before.provider.as_ref() != Some(&pre.provider)
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let context = before.clone();
    let c = claim.clone();
    tokio::time::timeout_at(
        deadline.monotonic_end(),
        tokio::task::spawn_blocking(move || {
            if c.purpose.is_history_read() {
                OriginalReadWitness::require_historical_receipt_source(
                    witness.as_ref(),
                    &context.archive.root,
                    &context.archive.transfer,
                    &c.operation_id,
                    c.kind,
                    &c.original,
                    OriginalReadUse::Range {
                        offset: c.offset,
                        length: c.length,
                    },
                    context.archive.limits,
                    context.path_budget(),
                )
            } else {
                OriginalReadWitness::require_receipt_admission_source(
                    witness.as_ref(),
                    &context.archive.root,
                    &context.archive.transfer,
                    &c.operation_id,
                    c.kind,
                    c.intent_sha256,
                    &c.original,
                    OriginalReadUse::Range {
                        offset: c.offset,
                        length: c.length,
                    },
                    context.archive.limits,
                    context.path_budget(),
                )
            }
        }),
    )
    .await
    .map_err(|_| ReadFailure::DeadlineExceeded)?
    .map_err(|_| ReadFailure::Unavailable)?
    .map_err(|_| ReadFailure::PermissionDenied)?;
    let after = select_receipt_admission(
        raft,
        request,
        deadline,
        clock.clone(),
        Some((provider, peer)),
    )
    .await?;
    if !before.same_current(&after)
        || !claim
            .require_selected(&after, deadline)
            .map_err(|_| ReadFailure::PermissionDenied)?
    {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(BackupAuthorityObservation {
        publication: crate::replica::ReadPublication::new(
            deadline,
            after.latest_observed,
            after.expires_at,
        ),
        applied: after.archive.applied,
        expires_at: after.expires_at,
        provider: after.provider.ok_or(ReadFailure::Unavailable)?,
        provider_logical_id: after.provider_logical_id.ok_or(ReadFailure::Unavailable)?,
        provider_process_incarnation: after.provider_process.ok_or(ReadFailure::Unavailable)?,
        preview_claim_id: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    struct FixtureClock(Mutex<InstantValue>);
    impl TrustedReadClock for FixtureClock {
        fn now(&self) -> io::Result<InstantValue> {
            Ok(*self.0.lock().unwrap())
        }
    }
    #[test]
    fn same_cold_clock_rejects_rollback_above_initial_during_all_ranges() {
        let actual = Arc::new(FixtureClock(Mutex::new(t(1))));
        let deadline = ReadDeadline::start(t(1), t(9)).unwrap();
        let clock = OperationClock::new(actual.clone(), deadline, t(1)).unwrap();
        assert_eq!(clock.now().unwrap(), t(1));
        *actual.0.lock().unwrap() = t(4);
        assert_eq!(clock.now().unwrap(), t(4));
        *actual.0.lock().unwrap() = t(3);
        assert!(clock.now().is_err());
        assert!(clock.now().is_err());
        *actual.0.lock().unwrap() = t(5);
        assert!(
            clock.now().is_err(),
            "a recovered source cannot resurrect the failed workflow"
        );
    }
    #[test]
    fn reverse_receipt_delivery_uses_the_accumulated_clock_after_verification() {
        use crate::replica::ReadPublication;
        let source = Arc::new(FixtureClock(Mutex::new(t(10))));
        let deadline = ReadDeadline::start(t(10), t(15)).unwrap();
        let clock = OperationClock::new(source.clone(), deadline, t(10)).unwrap();
        *source.0.lock().unwrap() = t(11);
        let latest = clock.now().unwrap();
        let proof = ReadPublication::new(deadline, latest, t(14));
        *source.0.lock().unwrap() = t(13);
        assert_eq!(proof.check(clock.as_ref()), Ok(()));
        *source.0.lock().unwrap() = t(12);
        assert_eq!(proof.check(source.as_ref()), Ok(()));
        assert_eq!(proof.check(clock.as_ref()), Err(ReadFailure::Unavailable));
        *source.0.lock().unwrap() = t(13);
        assert_eq!(proof.check(clock.as_ref()), Err(ReadFailure::Unavailable));
    }
    fn test_actor(route: &MetaScopeRoute) -> ReceiptAdmissionActorCut {
        ReceiptAdmissionActorCut {
            certificate_sha256: [1; 32],
            enrollment_revision: 7,
            enrollment_sha256: [2; 32],
            permanent_process_sha256: [3; 32],
            root_route: MetaScopeRoute {
                scope_id: meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE.to_vec(),
                cluster_incarnation: route.cluster_incarnation.clone(),
                group_id: route.group_id.clone(),
                owner_epoch: route.owner_epoch,
                directory_revision: route.directory_revision,
                authority_epoch: route.authority_epoch,
            },
            registry_route: route.clone(),
            scope_route: route.clone(),
            coordinator: None,
        }
    }
    fn test_route(scope: &[u8]) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cold-continuation-cluster".to_vec(),
            group_id: b"cold-continuation-group".to_vec(),
            scope_id: scope.to_vec(),
            owner_epoch: 3,
            directory_revision: 5,
            authority_epoch: 7,
        }
    }
    #[test]
    fn cold_continuation_compares_full_actor_commitment_and_activation() {
        let route = test_route(meta_protocol::worker::WORKER_REGISTRY_SCOPE);
        let actor = test_actor(&route);
        let purpose = ReceiptAdmissionPurpose::WorkerMutation;
        assert_eq!(
            require_cold_continuation(purpose, &actor, 4, &actor, 4),
            Ok(())
        );
        // Every actor field is part of the commitment, so tampering with any
        // enrollment, process, route or coordinator detail is rejected.
        let mut tampered = actor.clone();
        tampered.enrollment_revision += 1;
        assert_eq!(
            require_cold_continuation(purpose, &tampered, 4, &actor, 4),
            Err(ReadFailure::PermissionDenied)
        );
        let mut tampered = actor.clone();
        tampered.enrollment_sha256[0] ^= 1;
        assert_eq!(
            require_cold_continuation(purpose, &actor, 4, &tampered, 4),
            Err(ReadFailure::PermissionDenied)
        );
        let mut tampered = actor.clone();
        tampered.permanent_process_sha256[0] ^= 1;
        assert_eq!(
            require_cold_continuation(purpose, &tampered, 4, &actor, 4),
            Err(ReadFailure::PermissionDenied)
        );
        let mut tampered = actor.clone();
        tampered.root_route.group_id = b"foreign".to_vec();
        assert_eq!(
            require_cold_continuation(purpose, &tampered, 4, &actor, 4),
            Err(ReadFailure::PermissionDenied)
        );
        let mut tampered = actor.clone();
        tampered.registry_route.authority_epoch += 1;
        assert_eq!(
            require_cold_continuation(purpose, &tampered, 4, &actor, 4),
            Err(ReadFailure::PermissionDenied)
        );
        let mut tampered = actor.clone();
        tampered.scope_route.owner_epoch += 1;
        assert_eq!(
            require_cold_continuation(purpose, &tampered, 4, &actor, 4),
            Err(ReadFailure::PermissionDenied)
        );
        assert_eq!(
            require_cold_continuation(purpose, &actor, 5, &actor, 4),
            Err(ReadFailure::PermissionDenied)
        );
        // A mismatched purpose/route pairing is inconsistent, never accepted.
        let wrong_route = test_route(meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE);
        assert_eq!(
            require_cold_continuation(
                ReceiptAdmissionPurpose::SourceAuthorityMutation,
                &actor,
                4,
                &test_actor(&wrong_route),
                4
            ),
            Err(ReadFailure::PermissionDenied)
        );
    }
    #[test]
    fn original_mutation_bounds_provider_deadline_and_latest_context_clock() {
        let p = ReceiptAdmissionPurpose::ExecutionMutation;
        let r = ReceiptAdmissionPurpose::ExecutionResolve;
        assert_eq!(
            selected_operation_expiry(p, Some(t(3)), t(9), t(1)).unwrap(),
            t(3)
        );
        assert!(selected_operation_expiry(p, Some(t(3)), t(9), t(3)).is_err());
        assert_eq!(
            selected_operation_expiry(r, Some(t(3)), t(9), t(4)).unwrap(),
            t(9)
        );
        assert!(selected_operation_expiry(p, None, t(9), t(1)).is_err());
        let deadline = ReadDeadline::start(t(1), t(9)).unwrap();
        assert!(matches!(
            final_selected_clock(deadline, t(2), t(3), t(9)),
            Err(ReadFailure::Unavailable)
        ));
        assert!(final_selected_clock(deadline, t(3), t(3), t(4)).is_ok());
        assert!(final_selected_clock(deadline, t(4), t(3), t(4)).is_err());
    }
}
