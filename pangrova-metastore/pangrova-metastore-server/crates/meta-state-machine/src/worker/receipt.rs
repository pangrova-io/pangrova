//! Check the selected archive after Worker authorization, before staging a mutation.
use super::{err, ioerr};
use crate::archive::{decide_selected, OperationIdentity};
use meta_protocol::{
    command::TypedResponse,
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    state::{self, OperationReceipt},
    worker::{WorkerCommand, WorkerOutcome, WorkerReceipt, WorkerRejection},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

/// Leave stale routes to the normal typed rejection path. An exact replay
/// returns its original response and never executes the mutation again.
pub(super) fn resolve(
    view: &ReadView<'_>,
    generation: u64,
    previous: Option<u64>,
    revision: u64,
    command: &WorkerCommand,
    batch: &mut AtomicBatch,
) -> io::Result<Option<TypedResponse>> {
    command.validate().map_err(ioerr)?;
    let route = &command.route;
    let activation = command.activation_version;
    let scope = &command.intent.scope_id;
    let operation = &command.intent.operation_id;
    let kind = ReceiptKind::Worker;
    let digest = command.intent_sha256;
    let evidence = command.archive_evidence.as_ref();
    let deadline = command.intent.absolute_deadline;
    let route_key = state::route_key(generation, scope).map_err(ioerr)?;
    let Some(raw) = view.read(Family::State, &route_key).map_err(ioerr)? else {
        return Ok(None);
    };
    let (route_rev, current, current_activation) =
        state::decode_route(&raw).map_err(ioerr)?;
    let previous =
        previous.ok_or_else(|| err("current archive scope before explicit applied baseline"))?;
    if route_rev > previous {
        return Err(err("archive selected record exceeds applied boundary"));
    }
    if current.scope_id != *scope {
        return Err(err("archive normal gate route key mismatch"));
    }
    if &current != route || current_activation != activation {
        return Ok(None);
    }
    let result = decide_selected(
        view,
        generation,
        previous,
        OperationIdentity {
            scope,
            operation,
            kind,
            intent_sha256: digest,
        },
        evidence,
        Some(batch),
    )?;
    if matches!(&result, AdmissionDecision::ProvenNewOperation) {
        return Ok(None);
    }
    batch
        .compare(Family::State, &route_key, Some(&raw))
        .map_err(ioerr)?;
    let response = match result {
        AdmissionDecision::ExactReplay(receipt) => {
            if receipt.absolute_deadline().map_err(ioerr)? != deadline {
                return Err(err(
                    "exact archive operation digest changed original deadline",
                ));
            }
            match receipt {
                OperationReceipt::Worker(r) => {
                    if r.identity != command.intent.identity {
                        return Err(err("archive Worker replay original identity mismatch"));
                    }
                    TypedResponse::Worker(r)
                }
                _ => return Err(err("exact archive replay changed operation kind")),
            }
        }
        AdmissionDecision::Conflict => TypedResponse::Worker(WorkerReceipt {
            operation_id: operation.clone(),
            intent_sha256: digest,
            absolute_deadline: deadline,
            applied_revision: revision,
            identity: command.intent.identity.clone(),
            outcome: WorkerOutcome::Rejected(WorkerRejection::Conflict),
        }),
        AdmissionDecision::NotAdmittedUnavailable => TypedResponse::ArchiveUnavailable {
            operation_id: operation.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        },
        AdmissionDecision::ProvenNewOperation => {
            return Err(err("new operation cannot be terminal"))
        }
    };
    Ok(Some(response))
}
