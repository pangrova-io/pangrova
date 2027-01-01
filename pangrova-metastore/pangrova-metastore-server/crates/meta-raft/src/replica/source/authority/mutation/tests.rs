//! The write boundary must distinguish the origin of a task selection even
//! when its internal command is a valid canonical receipt preimage.
use super::*;
use meta_common::digest::sha256;
use meta_protocol::{
    object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider},
    root::directory::EXECUTION_OWNER_SCOPE,
    source::task::frames::{
        write_output_binding::Binding, TaskAdmissionSealRequest, TaskAttemptId, TaskRequest,
        WriteOutputBinding,
    },
    source::{
        acl::TableIdentity,
        publication::{SourceIdentity, SourceIntentPreimage},
        stage::StageWorker,
        task::{
            frames, OriginalSourceTask, OriginalSourceTaskPlan, OriginalTaskOwner,
            OriginalTaskSelectionRequest, OriginalTaskSource, OriginalTaskTerminal, SourceTaskFrameIntent, TaskFrameAction,
            TaskFrameRole,
        },
    },
    worker::{WorkerFence, WorkerIdentity},
};

const DEADLINE: InstantValue = InstantValue {
    epoch_second: 19,
    nano: 0,
};

fn route() -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        owner_epoch: 1,
        authority_epoch: 1,
        directory_revision: 1,
    }
}

fn frame(key: &str, raw: &[u8]) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [1; 32],
        object_key: key.into(),
        version_id: "v1".into(),
        content_sha256: sha256(raw),
        size_bytes: raw.len() as i64,
    }
}

fn command(intent: SourceIntent) -> SourceMutation {
    let preimage = SourceIntentPreimage {
        scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        operation_id: vec![3; 32],
        absolute_deadline: DEADLINE,
        intent,
    };
    let original = SourceIntentPreimage::decode(&preimage.encode().unwrap()).unwrap();
    assert_eq!(original, preimage);
    SourceMutation::Command(SourceAuthorityOriginal {
        route: route(),
        intent_sha256: original.digest().unwrap(),
        operation_id: original.operation_id,
        absolute_deadline: original.absolute_deadline,
        intent: original.intent,
        archive_evidence: None,
    })
}

fn task_inputs() -> (
    OriginalTaskSelectionRequest,
    OriginalSourceTaskPlan,
    OriginalSourceTask,
) {
    let attempt = TaskAttemptId {
        query_or_job_id: "query".into(),
        task_id: "task".into(),
        ..Default::default()
    };
    let raw_request = frames::encode_original_task_request(&TaskRequest {
        attempt: Some(attempt.clone()),
        deadline_epoch_ms: 19_000,
        ..Default::default()
    });
    let raw_seal = frames::encode_task_admission_seal(&TaskAdmissionSealRequest {
        attempt: Some(attempt),
        deadline_epoch_ms: 19_000,
        ..Default::default()
    });
    let raw_write_binding = frames::encode_write_output_binding(&WriteOutputBinding {
        binding: Some(Binding::Lance(Default::default())),
    });
    let request = OriginalTaskSelectionRequest {
        operation_id: vec![3; 32],
        execution_id: "query".into(),
        task_id: "task".into(),
        worker_id: "worker".into(),
        request_frame: frame("frames/request", &raw_request),
        write_binding_frame: frame("frames/logical", &raw_write_binding),
        raw_request,
        raw_seal,
        raw_write_binding,
        authorization_receipt_sha256: [2; 32],
        partitions: vec![(0, 0)],
    };
    request.validate_selector().unwrap();
    let plan = OriginalSourceTaskPlan {
        authority: OriginalTaskOwner {
            source: OriginalTaskSource::Lance(SourceIdentity {
                table: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "raw".into(),
                    table: "events".into(),
                },
                table_id: "table-id".into(),
                dataset_uri: "s3://bucket/dataset".into(),
                generation: 1,
                deployment_incarnation: "deployment".into(),
                deployment_revision: 7,
                exact_storage_scope_sha256: [4; 32],
            }),
            execution_scope: EXECUTION_OWNER_SCOPE.to_vec(),
            execution: request.execution_id.clone(),
            principal: "writer".into(),
            owner: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 5,
            coordinator_certificate_sha256: [5; 32],
            coordinator_enrollment_revision: 6,
            query_admission_sha256: [6; 32],
            authorization_receipt_sha256: request.authorization_receipt_sha256,
            base_head_revision: 8,
            base_version: 9,
            base_schema_sha256: [7; 32],
        },
        original_write_binding: request.write_binding_frame.clone(),
        logical_allocation_sha256: [8; 32],
        partitions: request.partitions.clone(),
    };
    let task = OriginalSourceTask {
        execution: request.execution_id.clone(),
        task_id: request.task_id.clone(),
        stage: 0,
        partition: 0,
        plan_sha256: plan.commitment().unwrap(),
        worker: StageWorker {
            fence: WorkerFence {
                identity: WorkerIdentity {
                    worker_id: request.worker_id.clone(),
                    admission_domain_id: "10101010-1010-1010-1010-101010101010".into(),
                    incarnation_id: "11111111-1111-1111-1111-111111111111".into(),
                },
                generation: 1,
                token: 2,
            },
            certificate_sha256: [9; 32],
            enrollment_revision: 3,
            registration_revision: 4,
        },
        admission_seal_sha256: sha256(&request.raw_seal),
        attempt_sha256: [10; 32],
        issued_task_sha256: [11; 32],
        physical_inventory_sha256: [12; 32],
        exact_request: request.request_frame.clone(),
        deadline_epoch_ms: 19_000,
        terminal: None,
    };
    task.require_plan(&plan).unwrap();
    (request, plan, task)
}

#[test]
fn only_original_frames_can_initiate_registration() {
    let (request, plan, task) = task_inputs();
    let register = command(SourceIntent::Task(SourceTaskIntent {
        accepted_actor_certificate_sha256: plan.coordinator_certificate_sha256,
        plan,
        action: SourceTaskAction::Register {
            task: Box::new(task),
        },
    }));
    assert_eq!(
        register.require_registration_inputs(),
        Err(ReadFailure::PermissionDenied)
    );

    // The dedicated RPC can still reach the live selection and authorization checks.
    let dedicated = SourceMutation::Register {
        route: route(),
        request: OriginalTaskEvidence::Issued(request),
        original_deadline: DEADLINE,
        archive_evidence: None,
        expected_digest: None,
        status_only: false,
    };
    dedicated.require_registration_inputs().unwrap();
}

#[test]
fn ordinary_task_actions_and_frame_reservation_keep_their_command_path() {
    let (_, plan, task) = task_inputs();
    for action in [
        SourceTaskAction::FreezePlan,
        SourceTaskAction::Issue { task: Box::new(task.clone()) },
        SourceTaskAction::Finish {
            task_id: task.task_id.clone(),
            terminal: OriginalTaskTerminal {
                report_sequence: 1,
                report_sha256: [13; 32],
                winner: frame("frames/winner", b"winner"),
                rows: 2,
                bytes: 128,
                objects: 1,
            },
        },
        SourceTaskAction::Elect {
            fingerprint: [14; 32],
        },
    ] {
        let actor = if matches!(action, SourceTaskAction::Finish { .. }) {
            task.worker.certificate_sha256
        } else {
            plan.coordinator_certificate_sha256
        };
        let derived_only = matches!(action, SourceTaskAction::Finish {..});
        let checked=command(SourceIntent::Task(SourceTaskIntent {
            plan: plan.clone(),
            accepted_actor_certificate_sha256: actor,
            action,
        }))
        .require_registration_inputs();
        if derived_only { assert_eq!(checked, Err(ReadFailure::PermissionDenied)); } else { checked.unwrap(); }
    }

    // Reserve also has tag 5 under the same wire discriminator as Register.
    let binding = plan.original_write_binding;
    let reserve = SourceTaskFrameIntent {
        accepted_actor_certificate_sha256: plan.authority.coordinator_certificate_sha256,
        owner: plan.authority,
        role: TaskFrameRole::Logical,
        action: TaskFrameAction::Reserve {
            target: ImmutableObjectTarget {
                provider: binding.provider,
                scope_sha256: binding.scope_sha256,
                object_key: binding.object_key,
                size_bytes: binding.size_bytes,
                content_sha256: binding.content_sha256,
            },
        },
    };
    assert_eq!(reserve.tag(), 5);
    command(SourceIntent::TaskFrame(reserve))
        .require_registration_inputs()
        .unwrap();
}
