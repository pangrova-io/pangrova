//! Decode the original task operation identically for submission and resolution.
use crate::{
    codec::{invalid, require_sha256_bytes, required, route, time},
    registry::fence,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    root::directory::EXECUTION_OWNER_SCOPE,
    rpc as wire,
    task::window::{
        read_manifest_ref_bytes, TaskWindowAction, TaskWindowCoverage, TaskWindowDrainState,
        TaskWindowIdentity, TaskWindowIntent, TaskWindowInterval, TaskWindowOutcome,
        TaskWindowOwnerFence, TaskWindowScopeFence, TaskWindowSinkContract,
        MAX_TASK_WINDOW_INTERVALS,
    },
};
use tonic::Status;

fn hash(value: Vec<u8>, name: &str) -> Result<[u8; 32], Status> {
    let value = require_sha256_bytes(value).map_err(|_| invalid(name))?;
    if value == [0; 32] {
        return Err(invalid(name));
    }
    Ok(value)
}
fn id16(value: Vec<u8>, name: &str) -> Result<[u8; 16], Status> {
    let value: [u8; 16] = value.try_into().map_err(|_| invalid(name))?;
    if value == [0; 16] {
        return Err(invalid(name));
    }
    Ok(value)
}
fn decode_owner_fence(
    value: Option<wire::TaskWindowOwnerFence>,
) -> Result<TaskWindowOwnerFence, Status> {
    let value = required(value, "task window owner fence")?;
    Ok(TaskWindowOwnerFence {
        execution_id: value.execution_id,
        owner_id: value.owner_id,
        owner_incarnation: value.owner_incarnation,
        fencing_token: required(value.fencing_token, "task window owner fencing token")?,
    })
}
fn decode_scope_fence(
    value: Option<wire::TaskWindowScopeFence>,
) -> Result<TaskWindowScopeFence, Status> {
    let value = required(value, "task window scope fence")?;
    Ok(TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation,
        group_id: value.group_id,
        scope_id: value.scope_id,
        owner_epoch: required(value.owner_epoch, "task window owner epoch")?,
        authority_epoch: required(value.authority_epoch, "task window authority epoch")?,
    })
}
fn decode_intervals(
    values: Vec<wire::TaskWindowInterval>,
) -> Result<Vec<TaskWindowInterval>, Status> {
    if values.len() > MAX_TASK_WINDOW_INTERVALS {
        return Err(invalid("task window coverage intervals"));
    }
    let mut intervals = Vec::with_capacity(values.len());
    for value in values {
        intervals.push(TaskWindowInterval {
            start: required(value.start, "task window interval start")?,
            end: required(value.end, "task window interval end")?,
        });
    }
    TaskWindowCoverage::from_intervals(&intervals)
        .map_err(|_| invalid("task window coverage intervals"))?;
    Ok(intervals)
}
fn decode_outcome(value: i32) -> Result<TaskWindowOutcome, Status> {
    match value {
        1 => Ok(TaskWindowOutcome::Finished),
        2 => Ok(TaskWindowOutcome::Failed),
        3 => Ok(TaskWindowOutcome::Cancelled),
        4 => Ok(TaskWindowOutcome::Unknown),
        _ => Err(invalid("task window completion outcome")),
    }
}
fn decode_drain(value: i32) -> Result<TaskWindowDrainState, Status> {
    match value {
        1 => Ok(TaskWindowDrainState::Active),
        2 => Ok(TaskWindowDrainState::Draining),
        3 => Ok(TaskWindowDrainState::Drained),
        _ => Err(invalid("task window drain state")),
    }
}
fn decode_sink(value: i32) -> Result<TaskWindowSinkContract, Status> {
    match value {
        1 => Ok(TaskWindowSinkContract::ExternalWrites),
        2 => Ok(TaskWindowSinkContract::PureIdempotent),
        _ => Err(invalid("task window sink contract")),
    }
}
fn optional_manifest(bytes: Vec<u8>) -> Result<Option<ImmutableObjectRef>, Status> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        read_manifest_ref_bytes(&bytes)
            .map(Some)
            .map_err(|_| invalid("canonical task window manifest reference"))
    }
}
pub(super) fn mutation(
    value: wire::TaskWindowMutationRequest,
) -> Result<(MetaScopeRoute, TaskWindowIntent, [u8; 32]), Status> {
    use wire::task_window_mutation_request::Action as A;
    let route = route(required(value.route, "task window execution route")?)?;
    if route.scope_id != EXECUTION_OWNER_SCOPE {
        return Err(invalid("task window execution scope"));
    }
    let identity = TaskWindowIdentity {
        execution_id: value.execution_id,
        window_id: value.window_id,
        attempt_number: required(value.window_attempt_number, "task window attempt number")?,
    };
    let action = match required(value.action, "task window action")? {
        A::Open(action) => {
            let manifest = read_manifest_ref_bytes(&action.canonical_roster_manifest_ref)
                .map_err(|_| invalid("canonical task window roster manifest reference"))?;
            TaskWindowAction::Open {
                owner_fence: decode_owner_fence(action.owner_fence)?,
                scope_fence: decode_scope_fence(action.scope_fence)?,
                reserved_credits: required(
                    action.reserved_credits,
                    "task window reserved credits",
                )?,
                slot_count: required(action.slot_count, "task window slot count")?,
                plan_roster_sha256: hash(action.plan_roster_sha256, "task window plan roster SHA")?,
                participant_set_sha256: hash(
                    action.participant_set_sha256,
                    "task window participant set SHA",
                )?,
                roster_manifest: manifest,
                expected_slots: required(action.expected_slots, "task window expected slots")?,
                expires_at: time(required(action.expires_at, "task window expiry")?)?,
            }
        }
        A::Reserve(action) => TaskWindowAction::Reserve {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            task_id: action.task_id,
            sink: decode_sink(action.sink)?,
            roster_entry_sha256: hash(action.roster_entry_sha256, "task window roster entry SHA")?,
            credit_cost: required(action.credit_cost, "task window credit cost")?,
            attempt_id: id16(action.attempt_id, "task window attempt id")?,
        },
        A::Dispatch(action) => TaskWindowAction::Dispatch {
            worker: action
                .worker
                .map(|w| -> Result<_, Status> {
                    Ok(meta_protocol::worker::WorkerEndpoint {
                        worker_id: w.worker_id,
                        host: w.host,
                        http_port: u16::try_from(w.http_port)
                            .map_err(|_| invalid("dispatch HTTP port"))?,
                    })
                })
                .transpose()?,
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            attempt_number: required(action.attempt_number, "task window attempt number")?,
            attempt_id: id16(action.attempt_id, "task window attempt id")?,
            worker_incarnation_sha256: hash(
                action.worker_incarnation_sha256,
                "task window worker incarnation SHA",
            )?,
            task_id: action.task_id,
            plan_roster_sha256: hash(action.plan_roster_sha256, "task window plan roster SHA")?,
            request_checksum: hash(action.request_checksum, "task window request checksum")?,
        },
        A::Complete(action) => TaskWindowAction::Complete {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            attempt_number: required(action.attempt_number, "task window attempt number")?,
            attempt_id: id16(action.attempt_id, "task window attempt id")?,
            request_checksum: hash(action.request_checksum, "task window request checksum")?,
            outcome: decode_outcome(action.outcome)?,
            coverage: decode_intervals(action.coverage)?,
            drain_state: decode_drain(action.drain_state)?,
            winning_attempt_number: action.winning_attempt_number,
            output_manifest: optional_manifest(action.canonical_output_manifest_ref)?,
            report_sha256: hash(action.report_sha256, "task window report SHA")?,
            original_paimon_mutation_report: (!action.original_paimon_mutation_report.is_empty()).then_some(action.original_paimon_mutation_report),
            original_materialization_report: (!action.original_materialization_report.is_empty()).then_some(action.original_materialization_report),
        },
        A::Cancel(action) => TaskWindowAction::Cancel {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            attempt_number: required(action.attempt_number, "task window attempt number")?,
            attempt_id: id16(action.attempt_id, "task window attempt id")?,
            request_checksum: require_sha256_bytes(action.request_checksum)
                .map_err(|_| invalid("task window request checksum"))?,
            cancel_window: required(action.cancel_window, "task window cancel flag")?,
            proven_drain: required(action.proven_drain, "task window drain proof flag")?,
            drain_proof_sha256: if action.drain_proof_sha256.is_empty() {
                None
            } else {
                Some(hash(
                    action.drain_proof_sha256,
                    "task window drain proof SHA",
                )?)
            },
        },
        A::CloseEmpty(action) => TaskWindowAction::CloseEmpty {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            opened_revision: required(action.opened_revision, "task window opening revision")?,
        },
        A::Replace(action) => TaskWindowAction::Replace {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            superseded_attempt_number: required(
                action.superseded_attempt_number,
                "task window superseded attempt",
            )?,
            superseded_attempt_id: id16(
                action.superseded_attempt_id,
                "task window superseded attempt id",
            )?,
            new_attempt_number: required(action.new_attempt_number, "task window new attempt")?,
            new_attempt_id: id16(action.new_attempt_id, "task window new attempt id")?,
            credit_cost: required(action.credit_cost, "task window credit cost")?,
        },
    };
    let intent = TaskWindowIntent {
        operation_id: value.operation_id,
        identity,
        owner: fence(required(value.owner, "task window Coordinator fence")?)?,
        absolute_deadline: time(required(
            value.absolute_deadline,
            "task window absolute deadline",
        )?)?,
        action,
    };
    intent
        .validate()
        .map_err(|_| invalid("invalid task window intent"))?;
    let digest = hash(value.intent_sha256, "task window intent SHA")?;
    if intent
        .digest()
        .map_err(|_| invalid("task window intent digest"))?
        != digest
    {
        return Err(invalid("task window intent digest mismatch"));
    }
    Ok((route, intent, digest))
}

pub(super) fn read(
    value: wire::ReadTaskWindowRequest,
) -> Result<(MetaScopeRoute, TaskWindowIdentity, InstantValue), Status> {
    let route = route(required(value.route, "task window read route")?)?;
    if route.scope_id != EXECUTION_OWNER_SCOPE {
        return Err(invalid("task window execution scope"));
    }
    let identity = TaskWindowIdentity {
        execution_id: value.execution_id,
        window_id: value.window_id,
        attempt_number: required(value.window_attempt_number, "task window attempt number")?,
    };
    identity
        .validate()
        .map_err(|_| invalid("invalid task window identity"))?;
    let absolute = time(required(
        value.absolute_deadline,
        "task window read deadline",
    )?)?;
    Ok((route, identity, absolute))
}
