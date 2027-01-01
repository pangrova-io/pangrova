//! One preflight for ordinary source commands and original task registration.
//! Registration derives an intent on the pinned view. Both forms then use
//! the same authorization, receipt lookup and archive admission.
use super::{
    SourceAuthorityOriginal, SourceCaller, known_receipt, qualify_command,
    resolve_archive_admission, select_actor, select_transport,
};
use crate::{
    ActualRaft,
    replica::{
        ReadDeadline, ReadFailure, ReadPublication, TrustedReadClock,
        archive::admission::transport_actor_cut, authority::selection::require_live_ordinary_floor,
        read::with_verified_view,
    },
};
use meta_protocol::receipt::admission::ReceiptAdmissionPurpose;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::retention::{AdmissionDecision, ArchiveAdmissionEvidence},
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::{
        publication::{SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent},
        task::{OriginalTaskEvidence, SourceTaskAction, SourceTaskIntent},
    },
    state::OperationReceipt,
};
use std::sync::Arc;

#[cfg(test)]
mod tests;

pub(crate) enum SourceMutation {
    Command(SourceAuthorityOriginal),
    Register {
        route: MetaScopeRoute,
        request: OriginalTaskEvidence,
        original_deadline: InstantValue,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
        expected_digest: Option<[u8; 32]>,
        status_only: bool,
    },
}

impl SourceMutation {
    pub(crate) fn status_only(&self) -> bool {
        matches!(self, Self::Register { status_only: true, .. })
    }

    fn require_registration_inputs(&self) -> Result<(), ReadFailure> {
        // Only the dedicated path may derive Register from the three original
        // frames. The derived intent remains valid for replay and resolution.
        let Self::Command(original) = self else {
            return Ok(());
        };
        if matches!(&original.intent,SourceIntent::LanceBlobReadControl(i) if !matches!(i.phase,meta_protocol::source::lance::read_control::Phase::Issue)){
            return Err(ReadFailure::PermissionDenied);
        }
        if let SourceIntent::Task(task) = &original.intent {
            if matches!(
                task.action,
                SourceTaskAction::Register { .. }
                    | SourceTaskAction::Finish { .. }
                    | SourceTaskAction::FinishOriginal { .. }
            ) || matches!(
                task.plan.source,
                meta_protocol::source::task::OriginalTaskSource::LanceGenesis(_)
                    | meta_protocol::source::task::OriginalTaskSource::LanceRetainedMedia(_)
                    | meta_protocol::source::task::OriginalTaskSource::LanceRetainedFile { .. }
            ) && matches!(
                task.action,
                SourceTaskAction::FreezePlan | SourceTaskAction::Issue { .. }
            ) {
                return Err(ReadFailure::PermissionDenied);
            }
        }
        Ok(())
    }
}

pub(crate) enum SourceAuthorityPrepared {
    Known(SourceAuthorityReceipt),
    New(SourceAuthorityCommand),
    Missing {
        applied: meta_protocol::storage::PersistedLogId,
        observed: InstantValue,
        intent_sha256: [u8; 32],
    },
    Cold {
        original: SourceAuthorityOriginal,
        registration: Option<OriginalTaskEvidence>,
        actor: meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        activation_version: u64,
    },
}

pub(crate) async fn prepare(
    root: &ActualRaft,
    mutation: SourceMutation,
    caller: SourceCaller,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(SourceAuthorityPrepared, ReadPublication), ReadFailure> {
    mutation.require_registration_inputs()?;
    let status_only = mutation.status_only();
    let purpose = if status_only {
        ReceiptAdmissionPurpose::SourceAuthorityResolve
    } else {
        ReceiptAdmissionPurpose::SourceAuthorityMutation
    };
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (command, registration, evidence) = match mutation {
                SourceMutation::Command(original) => {
                    let command = match select_transport(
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
                        Ok(value) => value,
                        Err(e) => return Ok(Err(e)),
                    };
                    (command, None, original.archive_evidence)
                }
                SourceMutation::Register {
                    route,
                    request,
                    original_deadline,
                    archive_evidence,
                    expected_digest,
                    status_only: _,
                } => {
                    if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
                        return Ok(Err(ReadFailure::StaleRoute));
                    }
                    let (route, activation_version, transport_actor) = match select_actor(
                        inner,
                        view,
                        selected,
                        cluster,
                        group,
                        applied,
                        observed,
                        &route,
                        &match &request {
                            OriginalTaskEvidence::Issued(_) => RootActorRole::Coordinator,
                            OriginalTaskEvidence::Finished(_)
                            | OriginalTaskEvidence::StageResult(_) | OriginalTaskEvidence::BlobReadControl(_) => RootActorRole::Worker,
                        },
                        caller.certificate,
                        None,
                    )? {
                        Ok(value) => value,
                        Err(e) => return Ok(Err(e)),
                    };
                    let membership = crate::codec::stored_from_library(&selected.applied.1);
                    let (operation_id, intent) = match &request {
                        OriginalTaskEvidence::BlobReadControl(input) => {
                            let Some(intent)=meta_state_machine::source::prepare_original_blob_read_control(
                                view,selected.generation,applied,&transport_actor,input,observed,membership,inner.apply_limits)?
                                else{return Ok(Err(ReadFailure::PermissionDenied));};
                            (intent.operation_id().map_err(std::io::Error::other)?,SourceIntent::LanceBlobReadControl(Box::new(intent)))
                        }
                        OriginalTaskEvidence::StageResult(input) => {
                            let Some(intent) =
                                meta_state_machine::source::prepare_original_stage_result(
                                    view,
                                    selected.generation,
                                    applied,
                                    &transport_actor,
                                    input,
                                    observed,
                                    membership,
                                    inner.apply_limits,
                                )?
                            else {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            };
                            (input.operation_id.clone(), SourceIntent::Stage(intent))
                        }
                        OriginalTaskEvidence::Issued(input) => {
                            let Some((plan, task)) =
                                meta_state_machine::source::prepare_original_task_selection(
                                    view,
                                    selected.generation,
                                    applied,
                                    &route,
                                    &transport_actor,
                                    input,
                                    observed,
                                    membership,
                                    inner.apply_limits,
                                    inner.crypto_provider()?,
                                )?
                            else {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            };
                            (
                                input.operation_id.clone(),
                                SourceIntent::Task(SourceTaskIntent {
                                    plan,
                                    accepted_actor_certificate_sha256: caller.certificate,
                                    action: SourceTaskAction::Register {
                                        task: Box::new(task),
                                    },
                                }),
                            )
                        }
                        OriginalTaskEvidence::Finished(input) => {
                            let Some((plan, terminal)) =
                                meta_state_machine::source::prepare_original_task_terminal(
                                    view,
                                    selected.generation,
                                    applied,
                                    &route,
                                    &transport_actor,
                                    input,
                                    observed,
                                    membership,
                                    inner.apply_limits,
                                    inner.crypto_provider()?,
                                )?
                            else {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            };
                            (
                                input.operation_id.clone(),
                                SourceIntent::Task(SourceTaskIntent {
                                    plan,
                                    accepted_actor_certificate_sha256: caller.certificate,
                                    action: SourceTaskAction::FinishOriginal {
                                        original_operation: match input
                                            .operation_id
                                            .as_slice()
                                            .try_into()
                                        {
                                            Ok(v) => v,
                                            Err(_) => {
                                                return Ok(Err(ReadFailure::PermissionDenied));
                                            }
                                        },
                                        task_id: input.task_id.clone(),
                                        terminal,
                                    },
                                }),
                            )
                        }
                    };
                    if intent.transport_subject().1 != caller.certificate {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let mut command = SourceAuthorityCommand {
                        route,
                        operation_id,
                        absolute_deadline: original_deadline,
                        intent,
                        intent_sha256: [0; 32],
                        observed_at: observed,
                        activation_version,
                        archive_evidence: None,
                        transport_actor,
                    };
                    let Ok(digest) = command.digest() else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    // Cold evidence is bound to the first selected plan. A different
                    // plan cannot inherit its proof, even under the same certificate.
                    if expected_digest.is_some_and(|expected| expected != digest) {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    command.intent_sha256 = digest;
                    (command, Some(request), archive_evidence)
                }
            };
            let (mut command, archive, limits, expires) =
                match qualify_command(inner, view, selected, applied, observed, command)? {
                    Ok(value) => value,
                    Err(e) => return Ok(Err(e)),
                };
            if let Err(e) =
                caller.require_command(purpose, &command)
            {
                return Ok(Err(e));
            }
            let finish = |value| Ok(Ok((value, expires.unwrap_or(deadline.absolute))));
            match known_receipt(inner, view, selected, applied, &command, limits)? {
                Ok(Some(receipt)) => return finish(SourceAuthorityPrepared::Known(receipt)),
                Ok(None) => (),
                Err(e) => return Ok(Err(e)),
            }
            if archive.count != 0 && evidence.is_none() {
                let actor = transport_actor_cut(&command.transport_actor, command.route.clone());
                let activation_version = command.activation_version;
                let original = SourceAuthorityOriginal {
                    route: command.route,
                    operation_id: command.operation_id,
                    absolute_deadline: command.absolute_deadline,
                    intent_sha256: command.intent_sha256,
                    intent: command.intent,
                    archive_evidence: None,
                };
                return finish(SourceAuthorityPrepared::Cold {
                    original,
                    registration,
                    actor,
                    activation_version,
                });
            }
            let (decision, evidence) = resolve_archive_admission(
                view,
                selected,
                applied,
                &command.operation_id,
                command.intent_sha256,
                &archive,
                limits,
                evidence.as_ref(),
            )?;
            match decision {
                AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(receipt)) => {
                    if receipt.intent_sha256 != command.intent_sha256
                        || receipt.absolute_deadline != command.absolute_deadline
                        || command.intent.require_outcome(&receipt.outcome).is_err()
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    return finish(SourceAuthorityPrepared::Known(receipt));
                }
                AdmissionDecision::ExactReplay(_) | AdmissionDecision::Conflict => {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                AdmissionDecision::NotAdmittedUnavailable => {
                    return Ok(Err(ReadFailure::Unavailable));
                }
                AdmissionDecision::ProvenNewOperation => (),
            }
            // A status request cannot reserve a command or pass a mutation to the proposer.
            if status_only {
                return finish(SourceAuthorityPrepared::Missing {
                    applied,
                    observed,
                    intent_sha256: command.intent_sha256,
                });
            }
            if !meta_state_machine::recovery::source_custody_completion(&command.intent) {
                if let Err(e) = require_live_ordinary_floor(inner, view, observed)? {
                    return Ok(Err(e));
                }
            }
            let Some(evidence) = evidence else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            command.archive_evidence = Some(evidence);
            if command.validate().is_err() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            finish(SourceAuthorityPrepared::New(command))
        },
    )
    .await?;
    let (value, expires) = cut.value;
    let deadline = match &value {
        SourceAuthorityPrepared::Known(receipt) => {
            super::replay_deadline(deadline, cut.observed, receipt)?
        }
        _ => deadline,
    };
    Ok((value, ReadPublication::new(deadline, cut.observed, expires)))
}
