use super::{
    admission, admit,
    reply::{failure, receipt, rejection},
    request::{mutation, read},
    start,
    transport::{
        TaskWindowTransport, TASK_WINDOW_MUTATE_REQUEST_BYTES, TASK_WINDOW_READ_REQUEST_BYTES,
        TASK_WINDOW_REPLY_BYTES, TASK_WINDOW_RESOLVE_REQUEST_BYTES,
    },
};
use crate::{
    codec::{wire_route, wire_time},
    registry::wire_coordinator_fence,
};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    coordinator_model::{CoordinatorFence, CoordinatorIdentity},
    root_directory_model::EXECUTION_OWNER_SCOPE,
    rpc as wire,
    state_model::GroupPlacementIdentity,
    task_window_model::{
        TaskWindowCoverage, TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowReceipt,
        TaskWindowReceiptOutcome, TaskWindowRejection, TaskWindowState,
    },
};
use meta_raft::state_machine::{ReadFailure, TrustedReadClock};
use prost::Message;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{io, sync::Arc};
use tokio::{net::TcpListener, sync::oneshot};
use tonic::{Request, Response, Status};

struct Probe {
    entered: Arc<AtomicUsize>,
}
#[tonic::async_trait]
impl wire::task_window_service_server::TaskWindowService for Probe {
    async fn mutate_task_window(
        &self,
        _: Request<wire::TaskWindowMutationRequest>,
    ) -> Result<Response<wire::TaskWindowMutationResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::TaskWindowMutationResponse {
            result: None,
        }))
    }
    async fn resolve_task_window(
        &self,
        _: Request<wire::ResolveTaskWindowRequest>,
    ) -> Result<Response<wire::ResolveTaskWindowResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ResolveTaskWindowResponse {
            result: None,
        }))
    }
    async fn read_task_window(
        &self,
        _: Request<wire::ReadTaskWindowRequest>,
    ) -> Result<Response<wire::ReadTaskWindowResponse>, Status> {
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
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(TaskWindowTransport::new(Probe {
                entered: entered.clone(),
            }))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            ),
    );
    let mut client = wire::task_window_service_client::TaskWindowServiceClient::connect(format!(
        "http://{address}"
    ))
    .await
    .unwrap()
    .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES + 4096);
    let denied = |status: Status| {
        assert!(matches!(
            status.code(),
            tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
        ))
    };
    let oversized_read = wire::ReadTaskWindowRequest {
        window_id: vec![1; TASK_WINDOW_READ_REQUEST_BYTES + 1],
        ..Default::default()
    };
    denied(client.read_task_window(oversized_read).await.unwrap_err());
    assert_eq!(entered.load(Ordering::SeqCst), 0);
    client
        .read_task_window(wire::ReadTaskWindowRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    let oversized_mutate = wire::TaskWindowMutationRequest {
        operation_id: vec![1; TASK_WINDOW_MUTATE_REQUEST_BYTES + 1],
        ..Default::default()
    };
    denied(
        client
            .mutate_task_window(oversized_mutate)
            .await
            .unwrap_err(),
    );
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    client
        .mutate_task_window(wire::TaskWindowMutationRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    let resolve = |size| wire::ResolveTaskWindowRequest {
        original: Some(wire::TaskWindowMutationRequest {
            operation_id: vec![1; size],
            ..Default::default()
        }),
        ..Default::default()
    };
    denied(
        client
            .resolve_task_window(resolve(TASK_WINDOW_RESOLVE_REQUEST_BYTES + 1))
            .await
            .unwrap_err(),
    );
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    client
        .resolve_task_window(wire::ResolveTaskWindowRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 3);
    let larger = resolve(TASK_WINDOW_MUTATE_REQUEST_BYTES);
    assert!(larger.encoded_len() > TASK_WINDOW_MUTATE_REQUEST_BYTES);
    assert!(larger.encoded_len() <= TASK_WINDOW_RESOLVE_REQUEST_BYTES);
    client.resolve_task_window(larger).await.unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 4);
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
        owner: Some(wire_coordinator_fence(
            meta_protocol::coordinator_model::CoordinatorFence {
                identity: meta_protocol::coordinator_model::CoordinatorIdentity {
                    coordinator_id: "coord".into(),
                    incarnation: "inc".into(),
                },
                generation: 1,
                token: 1,
            },
        )),
        absolute_deadline: Some(wire_time(InstantValue {
            epoch_second: 100,
            nano: 0,
        })),
        intent_sha256: vec![1; 32],
        action: Some(wire::task_window_mutation_request::Action::Open(
            wire::TaskWindowOpenAction::default(),
        )),
    };
    assert!(mutation(request).is_err());
}

struct Clock(InstantValue);
impl TrustedReadClock for Clock {
    fn now(&self) -> io::Result<InstantValue> {
        Ok(self.0)
    }
}

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

#[test]
fn exact_execution_root_and_separate_admission_are_required() {
    assert!(admission(0).is_err());
    assert!(admission(65).is_err());
    assert_eq!(admission(64).unwrap().available_permits(), 64);
    let slots = admission(1).unwrap();
    let held = slots.try_acquire().unwrap();
    // Certificate authentication must precede saturation and decoding.
    assert!(
        matches!(admit(&slots,&Request::new(())),Err(status) if status.code()==tonic::Code::Unauthenticated)
    );
    assert!(slots.try_acquire().is_err());
    drop(held);
    assert_eq!(slots.available_permits(), 1);

    let root = GroupPlacementIdentity {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"root".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let route = MetaScopeRoute {
        cluster_incarnation: root.cluster_incarnation.clone(),
        group_id: root.group_id.clone(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let request = wire::ReadTaskWindowRequest {
        route: Some(wire_route(route.clone())),
        execution_id: "execution".into(),
        window_id: b"window".to_vec(),
        window_attempt_number: Some(1),
        absolute_deadline: Some(wire_time(at(15))),
    };
    let (decoded, identity, absolute) = read(request.clone()).unwrap();
    assert_eq!(decoded, route);
    assert_eq!(identity.attempt_number, 1);
    let selected = |r: &MetaScopeRoute| start(&Clock(at(10)), &root, r, absolute);
    assert_eq!(selected(&route).unwrap().absolute_deadline(), absolute);
    for other in [
        MetaScopeRoute {
            group_id: b"hosted-nonroot".to_vec(),
            ..route.clone()
        },
        MetaScopeRoute {
            cluster_incarnation: b"other".to_vec(),
            ..route.clone()
        },
        MetaScopeRoute {
            scope_id: b"other".to_vec(),
            ..route.clone()
        },
    ] {
        assert_eq!(selected(&other).unwrap_err(), ReadFailure::StaleRoute);
    }
    assert_eq!(
        read(wire::ReadTaskWindowRequest {
            window_attempt_number: None,
            ..request
        })
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn receipt_publication_uses_the_requested_deadline_without_rewriting_the_original() {
    let owner = CoordinatorFence {
        identity: CoordinatorIdentity {
            coordinator_id: "coord".into(),
            incarnation: "inc".into(),
        },
        generation: 1,
        token: 1,
    };
    let identity = TaskWindowIdentity {
        execution_id: "execution".into(),
        window_id: b"window".to_vec(),
        attempt_number: 1,
    };
    let owner_fence = TaskWindowOwnerFence {
        execution_id: identity.execution_id.clone(),
        owner_id: owner.identity.coordinator_id.clone(),
        owner_incarnation: owner.identity.incarnation.clone(),
        fencing_token: 1,
    };
    let intent = meta_protocol::task_window_model::TaskWindowIntent {
        operation_id: b"replace".to_vec(),
        identity,
        owner,
        absolute_deadline: at(12),
        action: meta_protocol::task_window_model::TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [1; 16],
            new_attempt_number: 2,
            new_attempt_id: [2; 16],
            credit_cost: 1,
        },
    };
    let saved = TaskWindowReceipt {
        operation_id: intent.operation_id.clone(),
        intent_sha256: intent.digest().unwrap(),
        absolute_deadline: intent.absolute_deadline,
        applied_revision: 12,
        owner: intent.owner.clone(),
        identity: intent.identity.clone(),
        state: TaskWindowState::Open,
        coverage: TaskWindowCoverage { bits: 3 },
        confirmed_frontier: 2,
        released: false,
        credits_used: 1,
        slots_reserved: 2,
        outcome: TaskWindowReceiptOutcome::Replaced {
            owner_fence,
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [1; 16],
            new_attempt_number: 2,
            new_attempt_id: [2; 16],
            credit_cost: 1,
        },
    };
    // A different task can complete a contiguous range before this replacement.
    saved.require_replay(&intent).unwrap();
    let publish = |value, deadline, sample, authorized_at, expires_at| {
        receipt(value, || {
            meta_raft::state_machine::check_publication(
                deadline,
                &Clock(at(sample)),
                at(authorized_at),
                at(expires_at),
            )
        })
    };
    let submit =
        super::ReadDeadline::for_request(&Clock(at(10)), intent.absolute_deadline).unwrap();
    assert_eq!(
        publish(saved.clone(), submit, 12, 10, 20).unwrap_err(),
        ReadFailure::DeadlineExceeded
    );

    let resolve = super::ReadDeadline::for_request(&Clock(at(13)), at(17)).unwrap();
    let observed = publish(saved.clone(), resolve, 14, 14, 16).unwrap();
    assert_eq!(observed.operation_id, intent.operation_id);
    assert_eq!(observed.intent_sha256, saved.intent_sha256);
    assert_eq!(observed.original_deadline, Some(wire_time(at(12))));
    assert_eq!(observed.applied_revision, Some(12));
    assert_eq!(observed.coverage_bitmap, 3u64.to_be_bytes());
    assert_eq!(observed.confirmed_frontier, Some(2));
    assert!(matches!(
        observed.outcome,
        Some(wire::task_window_mutation_receipt::Outcome::Replaced(_))
    ));
    assert_eq!(
        publish(saved.clone(), resolve, 11, 14, 16).unwrap_err(),
        ReadFailure::Unavailable
    );
    // Still inside the status deadline, but before the latest authorization.
    assert_eq!(
        publish(saved.clone(), resolve, 14, 15, 16).unwrap_err(),
        ReadFailure::Unavailable
    );
    assert_eq!(
        publish(saved.clone(), resolve, 16, 14, 16).unwrap_err(),
        ReadFailure::PermissionDenied
    );
    assert_eq!(
        publish(saved, resolve, 17, 14, 20).unwrap_err(),
        ReadFailure::DeadlineExceeded
    );
}
