//! Sole authenticated TaskWindow service and per-method bounded transport.
//! mTLS identity, ReadDeadline, try-acquire admission and idempotent resolve
//! are enforced before any state-owner proposal; no generic KV surface.
use std::{collections::BTreeMap, convert::Infallible, sync::Arc, task::{Context, Poll}};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute, TypedResponse},
    immutable_root_ref::ImmutableObjectRef,
    rpc as wire,
    root_directory_model::EXECUTION_OWNER_SCOPE,
    storage_model::PersistedLogId,
    task_window_model::{
        manifest_ref_canonical_bytes, read_manifest_ref_bytes, TaskWindowAction,
        TaskWindowCoverage, TaskWindowDrainState, TaskWindowIdentity, TaskWindowIntent,
        TaskWindowInterval, TaskWindowOutcome, TaskWindowOwnerFence, TaskWindowReceipt,
        TaskWindowReceiptOutcome, TaskWindowRejection, TaskWindowScopeFence, TaskWindowSinkContract,
        TaskWindowSnapshot, MAX_TASK_WINDOW_INTENT_BYTES,
    },
};
use meta_raft::{
    node::RunningGroup,
    state_machine::{
        ReadFailure, TrustedReadClock, TaskWindowOperationStatus,
        read_deadline::{ReadDeadline, DeadlineFailure},
    },
};
use prost::Message;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status, body::Body as TonicBody, codegen::{Body, BoxFuture, Service, StdError, http}, server::NamedService};

use super::{
    anchor_service::{invalid, required, route, time, wire_route, wire_time},
    coordinator_membership_service::{fence, wf},
    peer_service::certificate,
};

const MUTATE_PATH: &str = "/pangrova.protocol.meta.v1.TaskWindowService/MutateTaskWindow";
const RESOLVE_PATH: &str = "/pangrova.protocol.meta.v1.TaskWindowService/ResolveTaskWindow";
const READ_PATH: &str = "/pangrova.protocol.meta.v1.TaskWindowService/ReadTaskWindow";
pub const TASK_WINDOW_MUTATE_REQUEST_BYTES: usize = MAX_TASK_WINDOW_INTENT_BYTES + 8 * 1024;
pub const TASK_WINDOW_RESOLVE_REQUEST_BYTES: usize = TASK_WINDOW_MUTATE_REQUEST_BYTES + 4 * 1024;
pub const TASK_WINDOW_READ_REQUEST_BYTES: usize = 16 * 1024;
pub const TASK_WINDOW_REPLY_BYTES: usize = 64 * 1024;

fn exact32(value: Vec<u8>, name: &str) -> Result<[u8; 32], Status> {
    value.try_into().map_err(|_| invalid(name))
}
fn hash(value: Vec<u8>, name: &str) -> Result<[u8; 32], Status> {
    let value = exact32(value, name)?;
    if value == [0; 32] { return Err(invalid(name)); }
    Ok(value)
}
fn id16(value: Vec<u8>, name: &str) -> Result<[u8; 16], Status> {
    let value: [u8; 16] = value.try_into().map_err(|_| invalid(name))?;
    if value == [0; 16] { return Err(invalid(name)); }
    Ok(value)
}
fn wire_owner_fence(value: TaskWindowOwnerFence) -> wire::TaskWindowOwnerFence {
    wire::TaskWindowOwnerFence {
        execution_id: value.execution_id,
        owner_id: value.owner_id,
        owner_incarnation: value.owner_incarnation,
        fencing_token: Some(value.fencing_token),
    }
}
fn decode_owner_fence(value: Option<wire::TaskWindowOwnerFence>) -> Result<TaskWindowOwnerFence, Status> {
    let value = required(value, "task window owner fence")?;
    Ok(TaskWindowOwnerFence {
        execution_id: value.execution_id,
        owner_id: value.owner_id,
        owner_incarnation: value.owner_incarnation,
        fencing_token: required(value.fencing_token, "task window owner fencing token")?,
    })
}
fn wire_scope_fence(value: TaskWindowScopeFence) -> wire::TaskWindowScopeFence {
    wire::TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation,
        group_id: value.group_id,
        scope_id: value.scope_id,
        owner_epoch: Some(value.owner_epoch),
        authority_epoch: Some(value.authority_epoch),
    }
}
fn decode_scope_fence(value: Option<wire::TaskWindowScopeFence>) -> Result<TaskWindowScopeFence, Status> {
    let value = required(value, "task window scope fence")?;
    Ok(TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation,
        group_id: value.group_id,
        scope_id: value.scope_id,
        owner_epoch: required(value.owner_epoch, "task window owner epoch")?,
        authority_epoch: required(value.authority_epoch, "task window authority epoch")?,
    })
}
fn decode_intervals(values: Vec<wire::TaskWindowInterval>) -> Result<Vec<TaskWindowInterval>, Status> {
    let mut intervals = Vec::with_capacity(values.len());
    for value in values {
        intervals.push(TaskWindowInterval {
            start: required(value.start, "task window interval start")?,
            end: required(value.end, "task window interval end")?,
        });
    }
    TaskWindowCoverage::from_intervals(&intervals).map_err(|_| invalid("task window coverage intervals"))?;
    Ok(intervals)
}
fn wire_intervals(coverage: TaskWindowCoverage) -> Vec<wire::TaskWindowInterval> {
    coverage.intervals(64).unwrap_or_default().into_iter().map(|interval| wire::TaskWindowInterval {
        start: Some(interval.start), end: Some(interval.end),
    }).collect()
}
fn wire_bitmap(coverage: TaskWindowCoverage) -> Vec<u8> { coverage.bits.to_be_bytes().to_vec() }
fn outcome_number(value: TaskWindowOutcome) -> i32 { value as i32 }
fn drain_number(value: TaskWindowDrainState) -> i32 { value as i32 }
fn decode_outcome(value: i32) -> Result<TaskWindowOutcome, Status> {
    match value {
        1 => Ok(TaskWindowOutcome::Finished), 2 => Ok(TaskWindowOutcome::Failed),
        3 => Ok(TaskWindowOutcome::Cancelled), 4 => Ok(TaskWindowOutcome::Unknown),
        _ => Err(invalid("task window completion outcome")),
    }
}
fn decode_drain(value: i32) -> Result<TaskWindowDrainState, Status> {
    match value {
        1 => Ok(TaskWindowDrainState::Active), 2 => Ok(TaskWindowDrainState::Draining),
        3 => Ok(TaskWindowDrainState::Drained), _ => Err(invalid("task window drain state")),
    }
}
fn decode_sink(value: i32) -> Result<TaskWindowSinkContract, Status> {
    match value {
        1 => Ok(TaskWindowSinkContract::ExternalWrites), 2 => Ok(TaskWindowSinkContract::PureIdempotent),
        _ => Err(invalid("task window sink contract")),
    }
}
fn optional_manifest(bytes: Vec<u8>) -> Result<Option<ImmutableObjectRef>, Status> {
    if bytes.is_empty() { Ok(None) } else { read_manifest_ref_bytes(&bytes).map(Some).map_err(|_| invalid("canonical task window manifest reference")) }
}
fn mutation(value: wire::TaskWindowMutationRequest) -> Result<(MetaScopeRoute, TaskWindowIntent, [u8; 32]), Status> {
    use wire::task_window_mutation_request::Action as A;
    let route = route(required(value.route, "task window execution route")?)?;
    if route.scope_id != EXECUTION_OWNER_SCOPE { return Err(invalid("task window execution scope")); }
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
                reserved_credits: required(action.reserved_credits, "task window reserved credits")?,
                slot_count: required(action.slot_count, "task window slot count")?,
                plan_roster_sha256: hash(action.plan_roster_sha256, "task window plan roster SHA")?,
                participant_set_sha256: hash(action.participant_set_sha256, "task window participant set SHA")?,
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
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            attempt_number: required(action.attempt_number, "task window attempt number")?,
            attempt_id: id16(action.attempt_id, "task window attempt id")?,
            worker_incarnation_sha256: hash(action.worker_incarnation_sha256, "task window worker incarnation SHA")?,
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
        },
        A::Cancel(action) => TaskWindowAction::Cancel {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            attempt_number: required(action.attempt_number, "task window attempt number")?,
            attempt_id: id16(action.attempt_id, "task window attempt id")?,
            request_checksum: exact32(action.request_checksum, "task window request checksum")?,
            cancel_window: required(action.cancel_window, "task window cancel flag")?,
            proven_drain: required(action.proven_drain, "task window drain proof flag")?,
            drain_proof_sha256: if action.drain_proof_sha256.is_empty() {
                None
            } else {
                Some(hash(action.drain_proof_sha256, "task window drain proof SHA")?)
            },
        },
        A::Replace(action) => TaskWindowAction::Replace {
            owner_fence: decode_owner_fence(action.owner_fence)?,
            slot_index: required(action.slot_index, "task window slot index")?,
            superseded_attempt_number: required(action.superseded_attempt_number, "task window superseded attempt")?,
            superseded_attempt_id: id16(action.superseded_attempt_id, "task window superseded attempt id")?,
            new_attempt_number: required(action.new_attempt_number, "task window new attempt")?,
            new_attempt_id: id16(action.new_attempt_id, "task window new attempt id")?,
            credit_cost: required(action.credit_cost, "task window credit cost")?,
        },
    };
    let intent = TaskWindowIntent {
        operation_id: value.operation_id,
        identity,
        owner: fence(required(value.owner, "task window Coordinator fence")?)?,
        absolute_deadline: time(required(value.absolute_deadline, "task window absolute deadline")?)?,
        action,
    };
    intent.validate().map_err(|_| invalid("invalid task window intent"))?;
    let digest = hash(value.intent_sha256, "task window intent SHA")?;
    if intent.digest().map_err(|_| invalid("task window intent digest"))? != digest {
        return Err(invalid("task window intent digest mismatch"));
    }
    Ok((route, intent, digest))
}
fn wire_receipt(value: TaskWindowReceipt) -> Result<wire::TaskWindowMutationReceipt, ReadFailure> {
    let outcome = match value.outcome {
        TaskWindowReceiptOutcome::Opened {
            owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
            participant_set_sha256, roster_manifest, expected_slots, expires_at,
        } => wire::task_window_mutation_receipt::Outcome::Opened(wire::TaskWindowOpenedOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            scope_fence: Some(wire_scope_fence(scope_fence)),
            reserved_credits: Some(reserved_credits),
            slot_count: Some(slot_count),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            participant_set_sha256: participant_set_sha256.to_vec(),
            canonical_roster_manifest_ref: roster_manifest,
            expected_slots: Some(expected_slots),
            expires_at: Some(wire_time(expires_at)),
        }),
        TaskWindowReceiptOutcome::Reserved {
            owner_fence, slot_index, task_id, sink, attempt_number, attempt_id, roster_entry_sha256, credit_cost,
        } => wire::task_window_mutation_receipt::Outcome::Reserved(wire::TaskWindowReservedOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            slot_index: Some(slot_index),
            task_id,
            sink: sink as i32,
            attempt_number: Some(attempt_number),
            attempt_id: attempt_id.to_vec(),
            roster_entry_sha256: roster_entry_sha256.to_vec(),
            credit_cost: Some(credit_cost),
        }),
        TaskWindowReceiptOutcome::Dispatched {
            owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
            task_id, plan_roster_sha256, request_checksum,
        } => wire::task_window_mutation_receipt::Outcome::Dispatched(wire::TaskWindowDispatchedOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            slot_index: Some(slot_index),
            attempt_number: Some(attempt_number),
            attempt_id: attempt_id.to_vec(),
            worker_incarnation_sha256: worker_incarnation_sha256.to_vec(),
            task_id,
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            request_checksum: request_checksum.to_vec(),
        }),
        TaskWindowReceiptOutcome::Completed {
            owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
            drain_state, winning_attempt_number, coverage, output_manifest, report_sha256,
        } => wire::task_window_mutation_receipt::Outcome::Completed(wire::TaskWindowCompletedOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            slot_index: Some(slot_index),
            attempt_number: Some(attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            outcome: outcome_number(outcome),
            coverage: wire_intervals(coverage),
            drain_state: drain_number(drain_state),
            winning_attempt_number,
            canonical_output_manifest_ref: output_manifest,
            report_sha256: report_sha256.to_vec(),
        }),
        TaskWindowReceiptOutcome::Cancelled {
            owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
            cancel_window, proven_drain,
        } => wire::task_window_mutation_receipt::Outcome::Cancelled(wire::TaskWindowCancelledOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            slot_index: Some(slot_index),
            attempt_number: Some(attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            cancel_window: Some(cancel_window),
            proven_drain: Some(proven_drain),
        }),
        TaskWindowReceiptOutcome::Replaced {
            owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
            new_attempt_number, new_attempt_id, credit_cost,
        } => wire::task_window_mutation_receipt::Outcome::Replaced(wire::TaskWindowReplacedOutcome {
            owner_fence: Some(wire_owner_fence(owner_fence)),
            slot_index: Some(slot_index),
            superseded_attempt_number: Some(superseded_attempt_number),
            superseded_attempt_id: superseded_attempt_id.to_vec(),
            new_attempt_number: Some(new_attempt_number),
            new_attempt_id: new_attempt_id.to_vec(),
            credit_cost: Some(credit_cost),
        }),
    };
    let wire = wire::TaskWindowMutationReceipt {
        operation_id: value.operation_id,
        intent_sha256: value.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(value.absolute_deadline)),
        applied_revision: Some(value.applied_revision),
        owner: Some(wf(value.owner)),
        execution_id: value.identity.execution_id,
        window_id: value.identity.window_id,
        window_attempt_number: Some(value.identity.attempt_number),
        state: value.state as i32,
        coverage_bitmap: wire_bitmap(value.coverage),
        confirmed_frontier: Some(value.confirmed_frontier),
        released: Some(value.released),
        credits_used: Some(value.credits_used),
        slots_reserved: Some(value.slots_reserved),
        outcome: Some(outcome),
    };
    if wire.encoded_len() + 8 > TASK_WINDOW_REPLY_BYTES { return Err(ReadFailure::Unavailable); }
    Ok(wire)
}
fn wire_log(value: PersistedLogId) -> wire::RaftLogId {
    wire::RaftLogId { term: Some(value.term), node_id: Some(value.node_id), index: Some(value.index) }
}
fn wire_observation(
    route: &MetaScopeRoute, applied: PersistedLogId, observed: InstantValue, snapshot: TaskWindowSnapshot,
) -> Result<wire::TaskWindowObservation, ReadFailure> {
    let root = snapshot.root;
    let mut slots = Vec::with_capacity(snapshot.slots.len());
    for slot in &snapshot.slots {
        let attempt = slot.attempts.last().ok_or(ReadFailure::Unavailable)?;
        let terminal = attempt.terminal.as_ref();
        let dispatch = attempt.dispatch.as_ref();
        let output_manifest = terminal
            .and_then(|terminal| terminal.output_manifest.as_ref())
            .map(manifest_ref_canonical_bytes)
            .transpose()
            .map_err(|_| ReadFailure::Unavailable)?
            .unwrap_or_default();
        slots.push(wire::TaskWindowSlotObservation {
            slot_index: Some(slot.slot_index),
            task_id: slot.task_id.clone(),
            sink: slot.sink as i32,
            attempt_number: Some(attempt.attempt_number),
            attempt_id: attempt.attempt_id.to_vec(),
            state: attempt.state as i32,
            outcome: terminal.map_or(0, |terminal| outcome_number(terminal.outcome)),
            drain_state: terminal.map_or(0, |terminal| drain_number(terminal.drain_state)),
            winning_attempt_number: terminal.and_then(|terminal| terminal.winning_attempt_number),
            coverage_bitmap: terminal.map_or_else(Vec::new, |terminal| wire_bitmap(terminal.coverage)),
            worker_incarnation_sha256: dispatch.map_or_else(Vec::new, |dispatch| dispatch.worker_incarnation_sha256.to_vec()),
            plan_roster_sha256: dispatch.map_or_else(Vec::new, |dispatch| dispatch.plan_roster_sha256.to_vec()),
            request_checksum: dispatch.map_or_else(Vec::new, |dispatch| dispatch.request_checksum.to_vec()),
            canonical_output_manifest_ref: output_manifest,
            credit_released: Some(attempt.credit_released),
        });
    }
    let wire = wire::TaskWindowObservation {
        route: Some(wire_route(route.clone())),
        applied: Some(wire_log(applied)),
        observed_at: Some(wire_time(observed)),
        execution_id: root.identity.execution_id.clone(),
        window_id: root.identity.window_id.clone(),
        window_attempt_number: Some(root.identity.attempt_number),
        owner_fence: Some(wire_owner_fence(root.owner_fence.clone())),
        state: root.state as i32,
        coverage_bitmap: wire_bitmap(root.coverage),
        confirmed_frontier: Some(root.confirmed_frontier),
        released: Some(root.released),
        credits_used: Some(root.credits_used),
        slots_reserved: Some(root.slots_reserved),
        scope_fence: Some(wire_scope_fence(root.quota.scope_fence.clone())),
        reserved_credits: Some(root.quota.reserved_credits),
        slot_count: Some(root.quota.slot_count),
        plan_roster_sha256: root.roster.plan_roster_sha256.to_vec(),
        participant_set_sha256: root.roster.participant_set_sha256.to_vec(),
        canonical_roster_manifest_ref: manifest_ref_canonical_bytes(&root.roster.manifest)
            .map_err(|_| ReadFailure::Unavailable)?,
        expected_slots: Some(root.roster.expected_slots),
        expires_at: Some(wire_time(root.expiry)),
        slots,
    };
    if wire.encoded_len() + 8 > TASK_WINDOW_REPLY_BYTES { return Err(ReadFailure::Unavailable); }
    Ok(wire)
}
fn unavailable(reason: i32) -> wire::TaskWindowUnavailable { wire::TaskWindowUnavailable { reason } }
fn rejection(value: TaskWindowRejection) -> wire::TaskWindowUnavailable {
    unavailable(match value {
        TaskWindowRejection::PermissionDenied => 2,
        TaskWindowRejection::StaleRoute => 1,
        TaskWindowRejection::StaleOwnerFence => 5,
        TaskWindowRejection::StaleScopeFence => 6,
        TaskWindowRejection::ClockRegression => 7,
        TaskWindowRejection::Conflict => 3,
        TaskWindowRejection::Capacity => 4,
        TaskWindowRejection::DrainUnproven => 8,
        TaskWindowRejection::UnknownOutcome => 9,
        TaskWindowRejection::WindowClosed => 10,
        TaskWindowRejection::Expired => 11,
        TaskWindowRejection::ArchiveUnavailable => 14,
        TaskWindowRejection::StaleAttempt => 15,
    })
}
fn failure(value: ReadFailure) -> wire::TaskWindowUnavailable {
    unavailable(match value {
        ReadFailure::NoQuorum => 12,
        ReadFailure::StaleRoute => 1,
        ReadFailure::PermissionDenied => 2,
        ReadFailure::DeadlineExceeded => 13,
        ReadFailure::Unavailable => 14,
    })
}

pub struct TaskWindowService {
    root: Arc<RunningGroup>,
    groups: BTreeMap<Vec<u8>, Arc<RunningGroup>>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl TaskWindowService {
    pub fn new(
        root: Arc<RunningGroup>, groups: Vec<Arc<RunningGroup>>, max_groups: usize,
        clock: Arc<dyn TrustedReadClock>, maximum_concurrent: usize,
    ) -> std::io::Result<Self> {
        let cluster = &root.placement().cluster_incarnation;
        if max_groups == 0 || groups.is_empty() || groups.len() > max_groups
            || maximum_concurrent == 0 || maximum_concurrent > 64
        {
            return Err(std::io::Error::other("invalid exact task window host authority"));
        }
        let mut map = BTreeMap::new();
        for group in groups {
            if group.placement().cluster_incarnation != *cluster
                || map.insert(group.placement().group_id.clone(), group).is_some()
            {
                return Err(std::io::Error::other("duplicate or foreign task window group"));
            }
        }
        if map.get(&root.placement().group_id).is_none_or(|owned| !Arc::ptr_eq(owned, &root)) {
            return Err(std::io::Error::other("task window root is not exact owned host group"));
        }
        Ok(Self {
            root, groups: map, clock, admission: Arc::new(Semaphore::new(maximum_concurrent)),
        })
    }
    pub fn into_server(self) -> TaskWindowTransport<Self> { TaskWindowTransport::new(self) }
    fn deadline(&self, absolute: InstantValue) -> Result<ReadDeadline, ReadFailure> {
        ReadDeadline::start(self.clock.now().map_err(|_| ReadFailure::Unavailable)?, absolute)
            .map_err(|error| match error {
                DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
                DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
            })
    }
    fn target(&self, route: &MetaScopeRoute) -> Result<Arc<RunningGroup>, ReadFailure> {
        if route.scope_id != EXECUTION_OWNER_SCOPE
            || route.cluster_incarnation != self.root.placement().cluster_incarnation
        {
            return Err(ReadFailure::StaleRoute);
        }
        let target = self.groups.get(&route.group_id).cloned().ok_or(ReadFailure::StaleRoute)?;
        if !Arc::ptr_eq(&target, &self.root) { return Err(ReadFailure::StaleRoute); }
        Ok(target)
    }
}
#[tonic::async_trait]
impl wire::task_window_service_server::TaskWindowService for TaskWindowService {
    async fn mutate_task_window(
        &self, request: Request<wire::TaskWindowMutationRequest>,
    ) -> Result<Response<wire::TaskWindowMutationResponse>, Status> {
        use wire::task_window_mutation_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self.admission.try_acquire().map_err(|_| Status::resource_exhausted("task window admission"))?;
        let (route, intent, digest) = mutation(request.into_inner())?;
        let result = async {
            let deadline = self.deadline(intent.absolute_deadline)?;
            let target = self.target(&route)?;
            match target.mutate_task_window(route, intent, digest, certificate, deadline, self.clock.clone()).await? {
                TypedResponse::TaskWindow(receipt) => Ok(R::Receipt(wire_receipt(receipt)?)),
                TypedResponse::TaskWindowRejected { reason, .. } => Ok(R::Unavailable(rejection(reason))),
                TypedResponse::NotAdmitted { .. } => Ok(R::Unavailable(unavailable(4))),
                TypedResponse::ArchiveUnavailable { .. } => Ok(R::Unavailable(unavailable(14))),
                _ => Err(ReadFailure::Unavailable),
            }
        }.await.unwrap_or_else(|error| R::Unavailable(failure(error)));
        Ok(Response::new(wire::TaskWindowMutationResponse { result: Some(result) }))
    }
    async fn resolve_task_window(
        &self, request: Request<wire::ResolveTaskWindowRequest>,
    ) -> Result<Response<wire::ResolveTaskWindowResponse>, Status> {
        use wire::resolve_task_window_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self.admission.try_acquire().map_err(|_| Status::resource_exhausted("task window admission"))?;
        let value = request.into_inner();
        let absolute = time(required(value.status_deadline, "task window status deadline")?)?;
        let (route, intent, digest) = mutation(required(value.original, "original task window mutation")?)?;
        let operation_id = intent.operation_id.clone();
        let result = async {
            let deadline = self.deadline(absolute)?;
            let target = self.target(&route)?;
            match target.resolve_task_window(route, intent, digest, certificate, deadline, self.clock.clone()).await? {
                TaskWindowOperationStatus::Receipt(receipt) => Ok(R::Receipt(wire_receipt(receipt)?)),
                TaskWindowOperationStatus::KnownMissing { applied, observed } => Ok(R::Missing(wire::TaskWindowMissing {
                    operation_id,
                    intent_sha256: digest.to_vec(),
                    applied: Some(wire::RaftLogId { term: Some(applied.term), node_id: Some(applied.node_id), index: Some(applied.index) }),
                    observed_at: Some(wire_time(observed)),
                })),
                TaskWindowOperationStatus::Unavailable => Err(ReadFailure::Unavailable),
            }
        }.await.unwrap_or_else(|error| R::Unavailable(failure(error)));
        Ok(Response::new(wire::ResolveTaskWindowResponse { result: Some(result) }))
    }
    async fn read_task_window(
        &self, request: Request<wire::ReadTaskWindowRequest>,
    ) -> Result<Response<wire::ReadTaskWindowResponse>, Status> {
        use wire::read_task_window_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self.admission.try_acquire().map_err(|_| Status::resource_exhausted("task window admission"))?;
        let value = request.into_inner();
        let route = route(required(value.route, "task window read route")?)?;
        if route.scope_id != EXECUTION_OWNER_SCOPE { return Err(invalid("task window execution scope")); }
        let identity = TaskWindowIdentity {
            execution_id: value.execution_id,
            window_id: value.window_id,
            attempt_number: required(value.window_attempt_number, "task window attempt number")?,
        };
        if identity.validate().is_err() { return Err(invalid("invalid task window identity")); }
        let absolute = time(required(value.absolute_deadline, "task window read deadline")?)?;
        let result = async {
            let deadline = self.deadline(absolute)?;
            let target = self.target(&route)?;
            match target.read_task_window(route.clone(), identity, certificate, deadline, self.clock.clone()).await? {
                Some((snapshot, applied, observed)) => {
                    Ok(R::Observation(wire_observation(&route, applied, observed, snapshot)?))
                }
                None => Ok(R::Absent(wire::TaskWindowKnownAbsent {})),
            }
        }.await.unwrap_or_else(|error| R::Unavailable(failure(error)));
        Ok(Response::new(wire::ReadTaskWindowResponse { result: Some(result) }))
    }
}

pub struct TaskWindowTransport<T: wire::task_window_service_server::TaskWindowService> {
    mutate: wire::task_window_service_server::TaskWindowServiceServer<T>,
    resolve: wire::task_window_service_server::TaskWindowServiceServer<T>,
    read: wire::task_window_service_server::TaskWindowServiceServer<T>,
}
impl<T: wire::task_window_service_server::TaskWindowService> Clone for TaskWindowTransport<T> {
    fn clone(&self) -> Self {
        Self { mutate: self.mutate.clone(), resolve: self.resolve.clone(), read: self.read.clone() }
    }
}
impl<T: wire::task_window_service_server::TaskWindowService> TaskWindowTransport<T> {
    pub fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            mutate: wire::task_window_service_server::TaskWindowServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(TASK_WINDOW_MUTATE_REQUEST_BYTES)
                .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES),
            resolve: wire::task_window_service_server::TaskWindowServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(TASK_WINDOW_RESOLVE_REQUEST_BYTES)
                .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES),
            read: wire::task_window_service_server::TaskWindowServiceServer::from_arc(inner)
                .max_decoding_message_size(TASK_WINDOW_READ_REQUEST_BYTES)
                .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES),
        }
    }
}
impl<T: wire::task_window_service_server::TaskWindowService> NamedService for TaskWindowTransport<T> {
    const NAME: &'static str = <wire::task_window_service_server::TaskWindowServiceServer<T> as NamedService>::NAME;
}
impl<T: wire::task_window_service_server::TaskWindowService, B> Service<http::Request<B>> for TaskWindowTransport<T>
where B: Body + Send + 'static, B::Error: Into<StdError> + Send + 'static {
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        match request.uri().path() {
            MUTATE_PATH => self.mutate.call(request),
            RESOLVE_PATH => self.resolve.call(request),
            READ_PATH => self.read.call(request),
            _ => self.mutate.call(request),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{net::TcpListener, sync::oneshot};

    struct Probe { entered: Arc<AtomicUsize> }
    #[tonic::async_trait]
    impl wire::task_window_service_server::TaskWindowService for Probe {
        async fn mutate_task_window(&self, _: Request<wire::TaskWindowMutationRequest>) -> Result<Response<wire::TaskWindowMutationResponse>, Status> {
            self.entered.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(wire::TaskWindowMutationResponse { result: None }))
        }
        async fn resolve_task_window(&self, _: Request<wire::ResolveTaskWindowRequest>) -> Result<Response<wire::ResolveTaskWindowResponse>, Status> {
            self.entered.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(wire::ResolveTaskWindowResponse { result: None }))
        }
        async fn read_task_window(&self, _: Request<wire::ReadTaskWindowRequest>) -> Result<Response<wire::ReadTaskWindowResponse>, Status> {
            self.entered.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(wire::ReadTaskWindowResponse { result: None }))
        }
    }
    #[tokio::test]
    async fn task_window_exact_method_limits_precede_generated_handler() {
        let entered = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(tonic::transport::Server::builder()
            .add_service(TaskWindowTransport::new(Probe { entered: entered.clone() }))
            .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async { let _ = stopped.await; }));
        let mut client = wire::task_window_service_client::TaskWindowServiceClient::connect(format!("http://{address}")).await.unwrap()
            .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES + 4096);
        let denied = |status: Status| assert!(matches!(status.code(), tonic::Code::OutOfRange | tonic::Code::ResourceExhausted));
        let oversized_read = wire::ReadTaskWindowRequest { window_id: vec![1; TASK_WINDOW_READ_REQUEST_BYTES + 1], ..Default::default() };
        denied(client.read_task_window(oversized_read).await.unwrap_err());
        assert_eq!(entered.load(Ordering::SeqCst), 0);
        client.read_task_window(wire::ReadTaskWindowRequest::default()).await.unwrap();
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        let oversized_mutate = wire::TaskWindowMutationRequest { operation_id: vec![1; TASK_WINDOW_MUTATE_REQUEST_BYTES + 1], ..Default::default() };
        denied(client.mutate_task_window(oversized_mutate).await.unwrap_err());
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        client.mutate_task_window(wire::TaskWindowMutationRequest::default()).await.unwrap();
        assert_eq!(entered.load(Ordering::SeqCst), 2);
        client.resolve_task_window(wire::ResolveTaskWindowRequest::default()).await.unwrap();
        assert_eq!(entered.load(Ordering::SeqCst), 3);
        drop(client);
        let _ = stop.send(());
        task.await.unwrap().unwrap();
    }
    #[test]
    fn task_window_wire_mutation_rejects_noncanonical_and_maps_reasons() {
        assert_eq!(rejection(TaskWindowRejection::DrainUnproven).reason, 8);
        assert_eq!(rejection(TaskWindowRejection::UnknownOutcome).reason, 9);
        assert_eq!(failure(ReadFailure::DeadlineExceeded).reason, 13);
        let invalid = wire::TaskWindowMutationRequest::default();
        assert!(mutation(invalid).is_err());
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let request = wire::TaskWindowMutationRequest {
            route: Some(wire_route(route)),
            operation_id: b"op".to_vec(),
            execution_id: "execution".into(),
            window_id: b"window".to_vec(),
            window_attempt_number: Some(1),
            owner: Some(wf(meta_protocol::coordinator_model::CoordinatorFence {
                identity: meta_protocol::coordinator_model::CoordinatorIdentity { coordinator_id: "coord".into(), incarnation: "inc".into() },
                generation: 1, token: 1,
            })),
            absolute_deadline: Some(wire_time(InstantValue { epoch_second: 100, nano: 0 })),
            intent_sha256: vec![1; 32],
            action: Some(wire::task_window_mutation_request::Action::Open(wire::TaskWindowOpenAction::default())),
        };
        assert!(mutation(request).is_err());
    }
}
