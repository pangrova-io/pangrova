//! Task window proposals and reads. Each scenario supplies its own deadline.
use super::{
    coordinator::wire_fence,
    wire::{wire_route, wire_time},
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::{ImmutableObjectRef, ObjectProvider},
    rpc as wire,
    task::window::{
        completion_report_digest, manifest_ref_canonical_bytes, TaskWindowAction,
        TaskWindowAttemptTerminal, TaskWindowCoverage, TaskWindowDrainState, TaskWindowIdentity,
        TaskWindowIntent, TaskWindowOutcome, TaskWindowOwnerFence, TaskWindowScopeFence,
        TaskWindowSinkContract,
    },
};
use tonic::transport::Channel;

pub(super) type TaskWindowClient =
    wire::task_window_service_client::TaskWindowServiceClient<Channel>;

pub(super) fn live_window_manifest(key: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [0x41; 32],
        object_key: key.into(),
        version_id: "live-v1".into(),
        size_bytes: 64,
        content_sha256: [0x42; 32],
    }
}

pub(super) fn live_owner_fence(anchor: &wire::CurrentExecutionAnchor) -> TaskWindowOwnerFence {
    TaskWindowOwnerFence {
        execution_id: anchor.execution_id.clone(),
        owner_id: anchor.owner_id.clone(),
        owner_incarnation: anchor.owner_incarnation.clone(),
        fencing_token: anchor.fencing_token.expect("live anchor fencing token"),
    }
}

fn wire_window_owner_fence(value: &TaskWindowOwnerFence) -> wire::TaskWindowOwnerFence {
    wire::TaskWindowOwnerFence {
        execution_id: value.execution_id.clone(),
        owner_id: value.owner_id.clone(),
        owner_incarnation: value.owner_incarnation.clone(),
        fencing_token: Some(value.fencing_token),
    }
}

fn wire_window_scope_fence(value: &TaskWindowScopeFence) -> wire::TaskWindowScopeFence {
    wire::TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation.clone(),
        group_id: value.group_id.clone(),
        scope_id: value.scope_id.clone(),
        owner_epoch: Some(value.owner_epoch),
        authority_epoch: Some(value.authority_epoch),
    }
}

pub(super) fn wire_interval(start: u32, end: u32) -> wire::TaskWindowInterval {
    wire::TaskWindowInterval {
        start: Some(start),
        end: Some(end),
    }
}

pub(super) fn live_request(slot: u32) -> [u8; 32] {
    [0x20 + slot as u8; 32]
}

pub(super) fn live_attempt_id(slot: u32) -> [u8; 16] {
    [0x40 + slot as u8; 16]
}

pub(super) fn live_open_action(
    route: &MetaScopeRoute,
    owner_fence: &TaskWindowOwnerFence,
    expected_slots: u32,
    slot_count: u32,
    reserved_credits: u64,
    expires_at: InstantValue,
) -> TaskWindowAction {
    TaskWindowAction::Open {
        owner_fence: owner_fence.clone(),
        scope_fence: TaskWindowScopeFence::from_route(route).unwrap(),
        reserved_credits,
        slot_count,
        plan_roster_sha256: [1; 32],
        participant_set_sha256: [2; 32],
        roster_manifest: live_window_manifest("task-window/live-roster"),
        expected_slots,
        expires_at,
    }
}

pub(super) fn live_reserve_action(
    owner_fence: &TaskWindowOwnerFence,
    slot: u32,
    sink: TaskWindowSinkContract,
    attempt_id: [u8; 16],
    credit_cost: u64,
) -> TaskWindowAction {
    TaskWindowAction::Reserve {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        task_id: format!("task-{slot}"),
        sink,
        roster_entry_sha256: [3 + slot as u8; 32],
        credit_cost,
        attempt_id,
    }
}

pub(super) fn live_dispatch_action(
    owner_fence: &TaskWindowOwnerFence,
    slot: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
) -> TaskWindowAction {
    TaskWindowAction::Dispatch {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        worker: None,
        worker_incarnation_sha256: [0x30 + slot as u8; 32],
        task_id: format!("task-{slot}"),
        plan_roster_sha256: [1; 32],
        request_checksum: live_request(slot),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn live_complete_action(
    identity: &TaskWindowIdentity,
    owner_fence: &TaskWindowOwnerFence,
    slot: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
    outcome: TaskWindowOutcome,
    coverage: Vec<wire::TaskWindowInterval>,
    drain: TaskWindowDrainState,
    winning: Option<u32>,
    output: Option<ImmutableObjectRef>,
) -> TaskWindowAction {
    let intervals: Vec<meta_protocol::task::window::TaskWindowInterval> = coverage
        .iter()
        .map(|value| meta_protocol::task::window::TaskWindowInterval {
            start: value.start.unwrap(),
            end: value.end.unwrap(),
        })
        .collect();
    let bits = TaskWindowCoverage::from_intervals(&intervals).unwrap();
    let terminal = TaskWindowAttemptTerminal {
        outcome,
        drain_state: drain,
        winning_attempt_number: winning,
        coverage: bits,
        output_manifest: output.clone(),
        report_sha256: [0x55; 32],
        native_fragment_sha256: None,
    };
    let report = completion_report_digest(
        identity,
        slot,
        attempt_number,
        attempt_id,
        live_request(slot),
        &format!("task-{slot}"),
        &terminal,
    )
    .unwrap();
    TaskWindowAction::Complete {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        request_checksum: live_request(slot),
        outcome,
        coverage: intervals,
        drain_state: drain,
        winning_attempt_number: winning,
        output_manifest: output,
        report_sha256: report,
        original_materialization_report: None,
        original_paimon_mutation_report: None,
    }
}

fn live_window_action(action: &TaskWindowAction) -> wire::task_window_mutation_request::Action {
    use wire::task_window_mutation_request::Action as A;
    match action {
        TaskWindowAction::Open {
            owner_fence,
            scope_fence,
            reserved_credits,
            slot_count,
            plan_roster_sha256,
            participant_set_sha256,
            roster_manifest,
            expected_slots,
            expires_at,
        } => A::Open(wire::TaskWindowOpenAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            scope_fence: Some(wire_window_scope_fence(scope_fence)),
            reserved_credits: Some(*reserved_credits),
            slot_count: Some(*slot_count),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            participant_set_sha256: participant_set_sha256.to_vec(),
            canonical_roster_manifest_ref: manifest_ref_canonical_bytes(roster_manifest).unwrap(),
            expected_slots: Some(*expected_slots),
            expires_at: Some(wire_time(*expires_at)),
        }),
        TaskWindowAction::Reserve {
            owner_fence,
            slot_index,
            task_id,
            sink,
            roster_entry_sha256,
            credit_cost,
            attempt_id,
        } => A::Reserve(wire::TaskWindowReserveAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            task_id: task_id.clone(),
            sink: *sink as i32,
            roster_entry_sha256: roster_entry_sha256.to_vec(),
            credit_cost: Some(*credit_cost),
            attempt_id: attempt_id.to_vec(),
        }),
        TaskWindowAction::Dispatch {
            owner_fence,
            slot_index,
            attempt_number,
            attempt_id,
            worker,
            worker_incarnation_sha256,
            task_id,
            plan_roster_sha256,
            request_checksum,
        } => A::Dispatch(wire::TaskWindowDispatchAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            worker: worker.as_ref().map(|w| wire::TaskWindowWorker {
                worker_id: w.worker_id.clone(),
                host: w.host.clone(),
                http_port: u32::from(w.http_port),
            }),
            worker_incarnation_sha256: worker_incarnation_sha256.to_vec(),
            task_id: task_id.clone(),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            request_checksum: request_checksum.to_vec(),
        }),
        TaskWindowAction::Complete {
            owner_fence,
            slot_index,
            attempt_number,
            attempt_id,
            request_checksum,
            outcome,
            coverage,
            drain_state,
            winning_attempt_number,
            output_manifest,
            report_sha256,
            original_materialization_report,
            original_paimon_mutation_report,
        } => A::Complete(wire::TaskWindowCompleteAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            outcome: *outcome as i32,
            coverage: coverage
                .iter()
                .map(|interval| wire_interval(interval.start, interval.end))
                .collect(),
            drain_state: *drain_state as i32,
            winning_attempt_number: *winning_attempt_number,
            canonical_output_manifest_ref: output_manifest
                .as_ref()
                .map(|manifest| manifest_ref_canonical_bytes(manifest).unwrap())
                .unwrap_or_default(),
            report_sha256: report_sha256.to_vec(),
            original_paimon_mutation_report: original_paimon_mutation_report.clone().unwrap_or_default(),
            original_materialization_report: original_materialization_report.clone().unwrap_or_default(),
        }),
        TaskWindowAction::Cancel {
            owner_fence,
            slot_index,
            attempt_number,
            attempt_id,
            request_checksum,
            cancel_window,
            proven_drain,
            drain_proof_sha256,
        } => A::Cancel(wire::TaskWindowCancelAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            cancel_window: Some(*cancel_window),
            proven_drain: Some(*proven_drain),
            drain_proof_sha256: drain_proof_sha256
                .map(|value| value.to_vec())
                .unwrap_or_default(),
        }),
        TaskWindowAction::CloseEmpty {
            owner_fence,
            opened_revision,
        } => A::CloseEmpty(wire::TaskWindowCloseEmptyAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            opened_revision: Some(*opened_revision),
        }),
        TaskWindowAction::Replace {
            owner_fence,
            slot_index,
            superseded_attempt_number,
            superseded_attempt_id,
            new_attempt_number,
            new_attempt_id,
            credit_cost,
        } => A::Replace(wire::TaskWindowReplaceAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            superseded_attempt_number: Some(*superseded_attempt_number),
            superseded_attempt_id: superseded_attempt_id.to_vec(),
            new_attempt_number: Some(*new_attempt_number),
            new_attempt_id: new_attempt_id.to_vec(),
            credit_cost: Some(*credit_cost),
        }),
    }
}

pub(super) fn live_window_request_with_digest(
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
    intent_sha256: Vec<u8>,
) -> wire::TaskWindowMutationRequest {
    wire::TaskWindowMutationRequest {
        route: Some(wire_route(route)),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.identity.execution_id.clone(),
        window_id: intent.identity.window_id.clone(),
        window_attempt_number: Some(intent.identity.attempt_number),
        owner: Some(wire_fence(&intent.owner)),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256,
        action: Some(live_window_action(&intent.action)),
    }
}

pub(super) fn live_window_request(
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
) -> wire::TaskWindowMutationRequest {
    live_window_request_with_digest(route, intent, intent.digest().unwrap().to_vec())
}

pub(super) async fn live_window_mutate(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
) -> Result<wire::TaskWindowMutationReceipt, i32> {
    let reply = client
        .mutate_task_window(live_window_request(route, intent))
        .await
        .expect("live TaskWindow RPC")
        .into_inner();
    match reply.result {
        Some(wire::task_window_mutation_response::Result::Receipt(receipt)) => Ok(receipt),
        Some(wire::task_window_mutation_response::Result::Unavailable(unavailable)) => {
            Err(unavailable.reason)
        }
        other => panic!("live TaskWindow mutation result differs: {other:?}"),
    }
}

pub(super) async fn live_window_read(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    identity: &TaskWindowIdentity,
    deadline: InstantValue,
) -> Result<wire::TaskWindowObservation, i32> {
    let reply = client
        .read_task_window(wire::ReadTaskWindowRequest {
            route: Some(wire_route(route)),
            execution_id: identity.execution_id.clone(),
            window_id: identity.window_id.clone(),
            window_attempt_number: Some(identity.attempt_number),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("live TaskWindow read RPC")
        .into_inner();
    match reply.result {
        Some(wire::read_task_window_response::Result::Observation(observation)) => Ok(observation),
        Some(wire::read_task_window_response::Result::Unavailable(unavailable)) => {
            Err(unavailable.reason)
        }
        other => panic!("live TaskWindow read result differs: {other:?}"),
    }
}
