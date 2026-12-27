//! ReadIndex preparation and exact receipt resolution for the original
//! root-admin pending source bootstrap. No public read of business state.
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::decode_scope,
    read::deadline::ReadDeadline,
    read::{with_verified_view, ReadFailure, TrustedReadClock},
    root::control::{select_root_actor, CurrentRootActor, RootActorSelection},
    source::authority::{root_actor_cut, SourceCaller},
};
use crate::ActualRaft;
use meta_protocol::receipt::admission::ReceiptAdmissionPurpose;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::{
        retention::{AdmissionDecision, ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveLimits, ArchiveRoot, ReceiptKind,
    },
    root::actor::RootActorRejection,
    root::directory::{RootActorRole, RouteState, SECURITY_SOURCE_PUBLICATION_SCOPE},
    root::scope::scope_recovery_pending_key,
    source::bootstrap::command::SourceBootstrapIntent,
    source::bootstrap::import::{
        source_bootstrap_import_progress_key, SourceBootstrapAction, SourceBootstrapImportProgress,
    },
    source::policy::{source_scope_policy_key, SourceScopePolicy},
    source::publication::{
        SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent, SourceOutcome,
    },
    source::qualification::{catalog_config_qualification_key, InstallCatalogConfigQualification},
    source::transport::SourceTransportActor,
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub(in crate::replica) fn select_pending_domain(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    root_route: &MetaScopeRoute,
    certificate: [u8; 32],
    original_certificate: [u8; 32],
    original_revision: u64,
    target_route: &MetaScopeRoute,
    pending_only: bool,
    scope: &[u8],
) -> io::Result<Result<(CurrentRootActor, ArchiveRoot, ArchiveLimits, u64), ReadFailure>> {
    let RootActorSelection {
        actor,
        marker,
        descriptor,
        descriptor_raw: group_raw,
    } = match select_root_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        root_route,
        certificate,
        RootActorRole::Administrator,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    if actor.enrollment_revision != original_revision || certificate != original_certificate {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let g = selected.generation;
    if scope != SECURITY_SOURCE_PUBLICATION_SCOPE
        && scope != meta_protocol::root::directory::EXECUTION_OWNER_SCOPE
    {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(applied))
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    let Some(directory) = decode_scope(inner, view, selected, scope, cluster, applied)? else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    let route = directory.binding().map_err(err)?;
    if &route != target_route || route.group_id != group || route.cluster_incarnation != cluster {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    if directory.state == RouteState::Provisioning {
        let Some(raw) = view
            .read(Family::State, &scope_recovery_pending_key(g).map_err(err)?)
            .map_err(err)?
        else {
            return inner.corrupt("source pending route missing exact recovery witness");
        };
        let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending) =
            meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw)
                .map_err(err)?
        else {
            return inner
                .corrupt("scope provisioning route lacks exact selected scope recovery kind");
        };
        if pending
            .require_route(&directory, &descriptor, &group_raw, applied)
            .is_err()
        {
            return Ok(Err(ReadFailure::StaleRoute));
        }
    } else if pending_only || !directory.permits_ordinary(&route).map_err(err)? {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let Some(raw) = view
        .read(Family::State, &state::route_key(g, scope).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("source bootstrap physical route missing");
    };
    let (rr, physical, activation) = state::decode_route(&raw).map_err(err)?;
    if rr > applied.index || physical != route {
        return inner.corrupt("source bootstrap physical route mismatch");
    }
    let Some(raw) = view
        .read(
            Family::State,
            &state::receipt_budget_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("source bootstrap receipt quota missing");
    };
    let (br, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_retention_key(g, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("source bootstrap archive policy missing");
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
        return inner.corrupt("source bootstrap archive root missing");
    };
    let (ar, archive) = ArchiveRoot::decode(&raw, limits).map_err(err)?;
    if [br, pr, ar].iter().any(|r| *r > applied.index)
        || policy.scope_id != scope
        || archive.scope_id != scope
    {
        return inner.corrupt("source bootstrap archive selected mismatch");
    }
    Ok(Ok((actor, archive, limits, activation)))
}
pub(crate) enum SourceBootstrapPrepared {
    New {
        activation: u64,
        observed: InstantValue,
        proof: Option<ArchiveAdmissionEvidence>,
    },
    Known(SourceAuthorityReceipt),
    Rejected(RootActorRejection),
    Cold {
        intent: SourceBootstrapIntent,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}
pub(crate) enum SourceBootstrapResolved {
    Status(SourceBootstrapStatus),
    Cold {
        intent: SourceBootstrapIntent,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}
/// Resolve exact selected hot/archived bootstrap operation admission. Missing
/// or unverifiable proof for a nonempty archive is explicit unavailable, never
/// a new operation or archive absence permission.
fn archive_admission(
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    operation: &[u8],
    intent_sha256: [u8; 32],
    root: &ArchiveRoot,
    limits: ArchiveLimits,
    supplied: Option<&ArchiveAdmissionEvidence>,
) -> io::Result<(AdmissionDecision, Option<ArchiveAdmissionEvidence>)> {
    let evidence = if root.count == 0 {
        Some(root.empty_admission_evidence(limits).map_err(err)?)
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
pub(crate) async fn prepare(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    intent: SourceBootstrapIntent,
    archive_evidence: Option<ArchiveAdmissionEvidence>,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SourceBootstrapPrepared, ReadFailure> {
    let cut =
        with_verified_view(
            root,
            deadline,
            clock,
            move |inner, view, selected, cluster, group, applied, observed| {
                let (actor, root, limits, activation_version) = match select_pending_domain(
                    inner,
                    view,
                    selected,
                    cluster,
                    group,
                    applied,
                    observed,
                    &root_route,
                    caller.certificate,
                    intent.administrator_certificate,
                    intent.administrator_revision,
                    &intent.target_route,
                    true,
                    SECURITY_SOURCE_PUBLICATION_SCOPE,
                )? {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                let cold_actor = root_actor_cut(&actor, intent.target_route.clone());
                if let Err(e) = caller.require_current(
                    ReceiptAdmissionPurpose::SourceBootstrapMutation,
                    &cold_actor,
                    activation_version,
                ) {
                    return Ok(Err(e));
                }
                let g = selected.generation;
                let op = intent.operation_id().map_err(err)?;
                let digest = intent.digest().map_err(err)?;
                let receipt_key =
                    state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &op).map_err(err)?;
                if let Some(raw) = view.read(Family::Auxiliary, &receipt_key).map_err(err)? {
                    let value = state::decode_operation_receipt(
                        &raw,
                        limits.max_receipt_payload,
                        limits.max_roster_anchors,
                    )
                    .map_err(err)?;
                    if value.operation_id().map_err(err)? != op
                        || value.applied_revision().map_err(err)? > applied.index
                    {
                        return inner.corrupt("source bootstrap current hot receipt mismatch");
                    }
                    let OperationReceipt::SourceAuthority(r) = value else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    if intent
                        .action
                        .require_replay(&r, &digest, intent.absolute_deadline)
                        .is_err()
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    return Ok(Ok(SourceBootstrapPrepared::Known(r)));
                }
                let (decision, evidence) = archive_admission(
                    view,
                    &selected,
                    applied,
                    &op,
                    digest,
                    &root,
                    limits,
                    archive_evidence.as_ref(),
                )?;
                if root.count != 0 && archive_evidence.is_none() {
                    return Ok(Ok(SourceBootstrapPrepared::Cold {
                        intent: intent.clone(),
                        actor: cold_actor,
                        activation_version,
                    }));
                }
                match decision {
                    AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r)) => {
                        if intent
                            .action
                            .require_replay(&r, &digest, intent.absolute_deadline)
                            .is_err()
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        return Ok(Ok(SourceBootstrapPrepared::Known(r)));
                    }
                    AdmissionDecision::ExactReplay(_) | AdmissionDecision::Conflict => {
                        return Ok(Err(ReadFailure::PermissionDenied))
                    }
                    AdmissionDecision::NotAdmittedUnavailable => {
                        return Ok(Err(ReadFailure::Unavailable))
                    }
                    AdmissionDecision::ProvenNewOperation => {}
                }
                let Some(raw) = view
                    .read(Family::State, &scope_recovery_pending_key(g).map_err(err)?)
                    .map_err(err)?
                else {
                    return inner.corrupt("source pending witness disappeared");
                };
                let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(
                    pending,
                ) = meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw)
                    .map_err(err)?
                else {
                    return inner.corrupt(
                        "scope provisioning route lacks exact selected scope recovery kind",
                    );
                };
                let Some(raw) = view
                    .read(Family::State, &source_scope_policy_key(g).map_err(err)?)
                    .map_err(err)?
                else {
                    return inner.corrupt("source pending policy disappeared");
                };
                let (pr, policy) = SourceScopePolicy::decode(&raw).map_err(err)?;
                let Some(raw) = view
                    .read(
                        Family::State,
                        &catalog_config_qualification_key(g).map_err(err)?,
                    )
                    .map_err(err)?
                else {
                    return Ok(Err(ReadFailure::PermissionDenied));
                };
                let (qr, config) = InstallCatalogConfigQualification::decode(&raw).map_err(err)?;
                let provider = inner.crypto_provider()?;
                if pr > applied.index
                    || qr > applied.index
                    || qr < pr
                    || config.verify(&policy, provider).is_err()
                {
                    return inner.corrupt("source pending config qualifier mismatch");
                }
                let progress = view
                    .read(
                        Family::State,
                        &source_bootstrap_import_progress_key(g).map_err(err)?,
                    )
                    .map_err(err)?
                    .map(|raw| SourceBootstrapImportProgress::decode(&raw))
                    .transpose()
                    .map_err(err)?;
                if progress.as_ref().is_some_and(|(rev, p)| {
                    *rev > applied.index || p.require_current(&pending, &policy).is_err()
                }) {
                    return inner.corrupt("source bootstrap current progress mismatch");
                }
                let Some(proof) = evidence else {
                    return Ok(Err(ReadFailure::Unavailable));
                };
                match &intent.action {
                    SourceBootstrapAction::ImportPage(page) => {
                        let import = meta_state_machine::source::SourceImportView {
                            view,
                            generation: g,
                            previous: applied,
                            clock: observed,
                            policy: &policy,
                            pending: &pending,
                            provider,
                        };
                        // Only expose a page rejection after actor selection
                        // and proof that this is a new, authorized operation.
                        if let Err(reason) = import.check_page(page)? {
                            return Ok(Ok(SourceBootstrapPrepared::Rejected(reason)));
                        }
                    }
                    SourceBootstrapAction::VerifyComplete(evidence) => {
                        if !progress
                            .as_ref()
                            .is_some_and(|(_, p)| p.complete(&pending, &policy).unwrap_or(false))
                            || evidence
                                .verify(&pending, &policy, applied, provider)
                                .is_err()
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                    }
                }
                Ok(Ok(SourceBootstrapPrepared::New {
                    activation: actor.activation_version,
                    observed,
                    proof: Some(proof),
                }))
            },
        )
        .await?;
    Ok(cut.value)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceBootstrapStatus {
    Receipt(SourceAuthorityReceipt),
    KnownMissing { applied: PersistedLogId },
    Unavailable,
}
pub(crate) async fn resolve(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    intent: SourceBootstrapIntent,
    archive_evidence: Option<ArchiveAdmissionEvidence>,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SourceBootstrapResolved, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (actor, root, limits, activation_version) = match select_pending_domain(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
                caller.certificate,
                intent.administrator_certificate,
                intent.administrator_revision,
                &intent.target_route,
                false,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let cold_actor = root_actor_cut(&actor, intent.target_route.clone());
            if let Err(e) = caller.require_current(
                ReceiptAdmissionPurpose::SourceBootstrapResolve,
                &cold_actor,
                activation_version,
            ) {
                return Ok(Err(e));
            }
            let operation = intent.operation_id().map_err(err)?;
            let digest = intent.digest().map_err(err)?;
            let key = state::receipt_key(
                selected.generation,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &operation,
            )
            .map_err(err)?;
            if let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? {
                let value = state::decode_operation_receipt(
                    &raw,
                    limits.max_receipt_payload,
                    limits.max_roster_anchors,
                )
                .map_err(err)?;
                if value.operation_id().map_err(err)? != operation
                    || value.applied_revision().map_err(err)? > applied.index
                {
                    return inner
                        .corrupt("source bootstrap exact stored receipt key or revision mismatch");
                }
                let OperationReceipt::SourceAuthority(receipt) = value else {
                    return Ok(Err(ReadFailure::PermissionDenied));
                };
                if intent
                    .action
                    .require_replay(&receipt, &digest, intent.absolute_deadline)
                    .is_err()
                {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                return Ok(Ok(SourceBootstrapResolved::Status(
                    SourceBootstrapStatus::Receipt(receipt),
                )));
            }
            if root.count == 0 {
                return Ok(Ok(SourceBootstrapResolved::Status(
                    SourceBootstrapStatus::KnownMissing { applied },
                )));
            }
            if archive_evidence.is_none() {
                return Ok(Ok(SourceBootstrapResolved::Cold {
                    intent,
                    actor: cold_actor,
                    activation_version,
                }));
            }
            let (decision, _) = archive_admission(
                view,
                &selected,
                applied,
                &operation,
                digest,
                &root,
                limits,
                archive_evidence.as_ref(),
            )?;
            match decision {
                AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(receipt)) => {
                    if intent
                        .action
                        .require_replay(&receipt, &digest, intent.absolute_deadline)
                        .is_err()
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    Ok(Ok(SourceBootstrapResolved::Status(
                        SourceBootstrapStatus::Receipt(receipt),
                    )))
                }
                AdmissionDecision::ExactReplay(_) | AdmissionDecision::Conflict => {
                    Ok(Err(ReadFailure::PermissionDenied))
                }
                AdmissionDecision::ProvenNewOperation => Ok(Ok(SourceBootstrapResolved::Status(
                    SourceBootstrapStatus::KnownMissing { applied },
                ))),
                AdmissionDecision::NotAdmittedUnavailable => Ok(Ok(
                    SourceBootstrapResolved::Status(SourceBootstrapStatus::Unavailable),
                )),
            }
        },
    )
    .await?;
    Ok(cut.value)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogConfigQualificationOriginal {
    pub route: MetaScopeRoute,
    pub operation_id: Vec<u8>,
    pub absolute_deadline: InstantValue,
    pub intent_sha256: [u8; 32],
    pub qualification: InstallCatalogConfigQualification,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
fn accepted_qualification(
    original: &CatalogConfigQualificationOriginal,
    actor: CurrentRootActor,
    activation: u64,
    observed: InstantValue,
    proof: Option<ArchiveAdmissionEvidence>,
) -> Result<SourceAuthorityCommand, ReadFailure> {
    let transport_actor = SourceTransportActor {
        certificate_sha256: actor.enrollment.certificate_sha256,
        enrollment_revision: actor.enrollment_revision,
        enrollment_sha256: actor.enrollment_sha256,
        permanent_process_sha256: actor.permanent_process_sha256,
        root_route: actor.route.clone(),
        registry_route: actor.route,
    };
    let command = SourceAuthorityCommand {
        route: original.route.clone(),
        operation_id: original.operation_id.clone(),
        absolute_deadline: original.absolute_deadline,
        intent: SourceIntent::QualifyCatalogConfig(original.qualification.clone()),
        intent_sha256: original.intent_sha256,
        observed_at: observed,
        activation_version: activation,
        archive_evidence: proof,
        transport_actor,
    };
    if command
        .digest()
        .map_err(|_| ReadFailure::PermissionDenied)?
        != command.intent_sha256
    {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(command)
}
fn qualifier_receipt_matches(r: &SourceAuthorityReceipt, cmd: &SourceAuthorityCommand) -> bool {
    let SourceIntent::QualifyCatalogConfig(q) = &cmd.intent else {
        return false;
    };
    r.operation_id == cmd.operation_id
        && r.intent_sha256 == cmd.intent_sha256
        && r.absolute_deadline == cmd.absolute_deadline
        && matches!(&r.outcome,SourceOutcome::CatalogConfigQualified{policy_sha256,..} if *policy_sha256==q.scope_policy_sha256)
}
pub(crate) enum CatalogConfigPrepared {
    Known(SourceAuthorityReceipt),
    New(SourceAuthorityCommand),
    Cold {
        original: CatalogConfigQualificationOriginal,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}
pub(crate) enum CatalogConfigResolved {
    Status(SourceBootstrapStatus),
    Cold {
        original: CatalogConfigQualificationOriginal,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}
pub(crate) async fn prepare_qualification(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    original: CatalogConfigQualificationOriginal,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CatalogConfigPrepared, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let q = &original.qualification;
            let (actor, archive, limits, activation) = match select_pending_domain(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
                caller.certificate,
                q.administrator_certificate_sha256,
                q.administrator_enrollment_revision,
                &original.route,
                true,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let cold_actor = root_actor_cut(&actor, original.route.clone());
            if let Err(e) = caller.require_current(
                ReceiptAdmissionPurpose::SourceAuthorityMutation,
                &cold_actor,
                activation,
            ) {
                return Ok(Err(e));
            }
            let mut cmd = match accepted_qualification(&original, actor, activation, observed, None)
            {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let g = selected.generation;
            let key = state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &cmd.operation_id)
                .map_err(err)?;
            if let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? {
                let value = state::decode_operation_receipt(
                    &raw,
                    limits.max_receipt_payload,
                    limits.max_roster_anchors,
                )
                .map_err(err)?;
                if value.operation_id().map_err(err)? != cmd.operation_id
                    || value.applied_revision().map_err(err)? > applied.index
                {
                    return inner.corrupt("catalog config current receipt mismatch");
                }
                let OperationReceipt::SourceAuthority(r) = value else {
                    return Ok(Err(ReadFailure::PermissionDenied));
                };
                if !qualifier_receipt_matches(&r, &cmd) {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                return Ok(Ok(CatalogConfigPrepared::Known(r)));
            }
            let (decision, evidence) = archive_admission(
                view,
                &selected,
                applied,
                &cmd.operation_id,
                cmd.intent_sha256,
                &archive,
                limits,
                original.archive_evidence.as_ref(),
            )?;
            if archive.count != 0 && original.archive_evidence.is_none() {
                return Ok(Ok(CatalogConfigPrepared::Cold {
                    original: original.clone(),
                    actor: cold_actor,
                    activation_version: activation,
                }));
            }
            match decision {
                AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r)) => {
                    if !qualifier_receipt_matches(&r, &cmd) {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    return Ok(Ok(CatalogConfigPrepared::Known(r)));
                }
                AdmissionDecision::ExactReplay(_) | AdmissionDecision::Conflict => {
                    return Ok(Err(ReadFailure::PermissionDenied))
                }
                AdmissionDecision::NotAdmittedUnavailable => {
                    return Ok(Err(ReadFailure::Unavailable))
                }
                AdmissionDecision::ProvenNewOperation => {}
            }
            let Some(raw) = view
                .read(Family::State, &source_scope_policy_key(g).map_err(err)?)
                .map_err(err)?
            else {
                return inner.corrupt("source config pending policy absent");
            };
            let (pr, policy) = SourceScopePolicy::decode(&raw).map_err(err)?;
            if pr > applied.index || q.verify(&policy, inner.crypto_provider()?).is_err() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let key = catalog_config_qualification_key(g).map_err(err)?;
            if view.read(Family::State, &key).map_err(err)?.is_some() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(evidence) = evidence else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            cmd.archive_evidence = Some(evidence);
            if cmd.validate().is_err() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(CatalogConfigPrepared::New(cmd)))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn resolve_qualification(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    original: CatalogConfigQualificationOriginal,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CatalogConfigResolved, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let q = &original.qualification;
            let (actor, archive, limits, activation) = match select_pending_domain(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
                caller.certificate,
                q.administrator_certificate_sha256,
                q.administrator_enrollment_revision,
                &original.route,
                false,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let cold_actor = root_actor_cut(&actor, original.route.clone());
            if let Err(e) = caller.require_current(
                ReceiptAdmissionPurpose::SourceAuthorityResolve,
                &cold_actor,
                activation,
            ) {
                return Ok(Err(e));
            }
            let cmd = match accepted_qualification(&original, actor, activation, observed, None) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let key = state::receipt_key(
                selected.generation,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &cmd.operation_id,
            )
            .map_err(err)?;
            if let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? {
                let value = state::decode_operation_receipt(
                    &raw,
                    limits.max_receipt_payload,
                    limits.max_roster_anchors,
                )
                .map_err(err)?;
                if value.operation_id().map_err(err)? != cmd.operation_id
                    || value.applied_revision().map_err(err)? > applied.index
                {
                    return inner.corrupt("catalog qualifier exact selected receipt mismatch");
                }
                let OperationReceipt::SourceAuthority(r) = value else {
                    return Ok(Err(ReadFailure::PermissionDenied));
                };
                if !qualifier_receipt_matches(&r, &cmd) {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                return Ok(Ok(CatalogConfigResolved::Status(
                    SourceBootstrapStatus::Receipt(r),
                )));
            }
            if archive.count == 0 {
                return Ok(Ok(CatalogConfigResolved::Status(
                    SourceBootstrapStatus::KnownMissing { applied },
                )));
            }
            if original.archive_evidence.is_none() {
                return Ok(Ok(CatalogConfigResolved::Cold {
                    original,
                    actor: cold_actor,
                    activation_version: activation,
                }));
            }
            let (decision, _) = archive_admission(
                view,
                &selected,
                applied,
                &cmd.operation_id,
                cmd.intent_sha256,
                &archive,
                limits,
                original.archive_evidence.as_ref(),
            )?;
            match decision {
                AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r)) => {
                    if !qualifier_receipt_matches(&r, &cmd) {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    Ok(Ok(CatalogConfigResolved::Status(
                        SourceBootstrapStatus::Receipt(r),
                    )))
                }
                AdmissionDecision::ExactReplay(_) | AdmissionDecision::Conflict => {
                    Ok(Err(ReadFailure::PermissionDenied))
                }
                AdmissionDecision::ProvenNewOperation => Ok(Ok(CatalogConfigResolved::Status(
                    SourceBootstrapStatus::KnownMissing { applied },
                ))),
                AdmissionDecision::NotAdmittedUnavailable => Ok(Ok(CatalogConfigResolved::Status(
                    SourceBootstrapStatus::Unavailable,
                ))),
            }
        },
    )
    .await?;
    Ok(cut.value)
}
