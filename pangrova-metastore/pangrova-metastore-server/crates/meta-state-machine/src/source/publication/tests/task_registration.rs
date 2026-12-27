use super::*;
use meta_protocol::source::query::QueryOrigin;

#[test]
fn original_task_registration_plan_is_exact_idempotent_and_rejects_conflicts() {
    use meta_protocol::{
        object::ObjectProvider,
        root::directory::{RootActorEnrollment, RootActorRole},
        source::input::FrameProviderPolicy,
        source::stage::{CurrentStageWorker, SignedSourceQualification, StageWorker},
        source::task::{
            CurrentSourceTask, CurrentTaskRegistration, OriginalSourceTask, OriginalSourceTaskPlan,
            SourceTaskAction, SourceTaskIntent, TaskFrameRole,
        },
        worker::{WorkerFence, WorkerIdentity, WorkerLifecycle, WorkerMember, WorkerRegistration},
    };
    let auth = OriginalSecurity::new();
    let roles = [&auth.writer_grants];
    let mut source = OriginalSource::new();
    let base = source.reservation.candidate.clone();
    source.head.version = 1;
    source.head.rows = base.rows;
    source.head.head_revision = 2;
    source.head.accepted = Some(base);
    let route = route();
    let mut root = route.clone();
    root.scope_id = meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE.to_vec();
    let mut registry = route.clone();
    registry.scope_id = meta_protocol::worker::WORKER_REGISTRY_SCOPE.to_vec();
    let owner = sessions::SqlOwner {
        tenant: "tenant".into(),
        principal: "writer".into(),
    };
    let admission = OriginalQueryAdmission {
        owner: owner.clone(),
        query_operation_id: b"write".to_vec(),
        origin: QueryOrigin::Session {
            id: [22; 16],
            revision: 0,
        },
        admitted_at: at(2),
        expires_at: at(100),
        raw_request_fingerprint: [21; 32],
        scoped_request_fingerprint: QueryOrigin::Session {
            id: [22; 16],
            revision: 0,
        }
        .scoped_fingerprint(&owner, [21; 32]),
        effective_properties_sha256: [23; 32],
    };
    let frame_ref = |content: Hash, role: u8, task: &str| ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [30; 32],
        object_key: format!(
            "private/original-frames/{}/{}/{}/{}.pb",
            hex(&Sha256::digest(b"write").into()),
            role,
            if task.is_empty() {
                "logical".into()
            } else {
                hex(&Sha256::digest(task.as_bytes()).into())
            },
            hex(&content)
        ),
        version_id: "immutable-version".into(),
        size_bytes: 32,
        content_sha256: content,
    };
    let plan = OriginalSourceTaskPlan {
        authority: meta_protocol::source::task::OriginalTaskOwner {
            source: meta_protocol::source::task::OriginalTaskSource::Lance(
                source.head.source.clone(),
            ),
            execution_scope: execution_route().scope_id,
            execution: "write".into(),
            principal: "writer".into(),
            owner: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 3,
            coordinator_certificate_sha256: [25; 32],
            coordinator_enrollment_revision: 1,
            query_admission_sha256: admission.commitment().unwrap(),
            authorization_receipt_sha256: [17; 32],
            base_head_revision: 2,
            base_version: 1,
            base_schema_sha256: [12; 32],
        },
        logical_allocation_sha256: [31; 32],
        original_write_binding: frame_ref([32; 32], 1, ""),
        partitions: vec![(0, 0)],
    };
    let identity = WorkerIdentity {
        worker_id: "worker".into(),
        admission_domain_id: "01234567-89ab-cdef-0123-456789abcdef".into(),
        incarnation_id: "12345678-89ab-cdef-0123-456789abcdef".into(),
    };
    let fence = WorkerFence {
        identity: identity.clone(),
        generation: 1,
        token: 2,
    };
    let worker = StageWorker {
        fence: fence.clone(),
        certificate_sha256: [3; 32],
        enrollment_revision: 3,
        registration_revision: 5,
    };
    let enrollment = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: [3; 32],
        role: RootActorRole::Worker,
        logical_id: identity.worker_id.clone(),
        process_incarnation: identity.incarnation_id.clone(),
        worker_admission_domain_id: Some(identity.admission_domain_id.clone()),
        root_authority_epoch: 2,
        registry_authority_epoch: 2,
        active: true,
        allowed_scopes: vec![meta_protocol::worker::WORKER_REGISTRY_SCOPE.to_vec()],
    };
    let member = WorkerMember {
        qualified_worker_pool_id: None,
        registration: WorkerRegistration {
            identity,
            host: "host".into(),
            http_port: 1,
            transport_port: 2,
            protocol_version: 2,
            rack_id: None,
            data_locality: vec![],
            result_port: 3,
            capability_inventory: vec![1, 2, 3],
            copy_tls_port: 4,
            shuffle: None,
            cdc_ingest_supported: false,
            stage: None,
        },
        fence,
        lifecycle: WorkerLifecycle::Ready,
        registered_at: at(1),
        expires_at: at(100),
        revision: 6,
        registration_revision: 5,
    };
    let release = SignedSourceQualification {
        stable_scope_sha256: plan
            .source
            .lance()
            .unwrap()
            .stable_scope(&plan.base_schema_sha256)
            .unwrap(),
        acceptance_sha256: [18; 32],
        inventory_sha256: Sha256::digest(&member.registration.capability_inventory).into(),
        retirement_enabled: true,
        frame_provider: FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [30; 32],
            key_prefix: "private/original-frames".into(),
            purpose_mask: 15,
        },
        frame_authority_sha256: [19; 32],
    };
    let w = || CurrentStageWorker {
        source_route: &route,
        root_route: &root,
        worker_registry_route: &registry,
        selected_enrollment: &enrollment,
        enrollment_revision: 3,
        selected_worker: &member,
        selected_signed_source_release: &release,
        current_at: at(10),
    };
    let current = CurrentSourceTask {
        head: &source.head,
        route: &route,
        execution_route: &source.execution_route,
        acl: auth.writer_acl(&roles),
        catalog: &source.catalog,
        anchor: &source.anchor,
        admission: &admission,
        current_at: at(10),
        coordinator_certificate_sha256: [25; 32],
        coordinator_enrollment_revision: 1,
    };
    let task = OriginalSourceTask {
        execution: "write".into(),
        task_id: "task1".into(),
        stage: 0,
        partition: 0,
        plan_sha256: plan.commitment().unwrap(),
        worker: worker.clone(),
        admission_seal_sha256: [33; 32],
        attempt_sha256: [34; 32],
        issued_task_sha256: [35; 32],
        physical_inventory_sha256: [36; 32],
        exact_request: frame_ref([37; 32], 2, "task1"),
        deadline_epoch_ms: 20000,
        terminal: None,
    };
    let facts = || CurrentTaskRegistration {
        current: &current,
        worker: w(),
        signed_source: &release,
        selected_plan: None,
        selected_task: None,
        selected_partition: None,
        logical_frame: None,
        request_frame: None,
        journal: None,
    };
    let tc = |action, actor, op: &[u8]| {
        command(
            SourceIntent::Task(SourceTaskIntent {
                plan: plan.clone(),
                accepted_actor_certificate_sha256: actor,
                action,
            }),
            op,
        )
    };
    let register = tc(
        SourceTaskAction::Register {
            task: Box::new(task.clone()),
        },
        [25; 32],
        b"register",
    );
    assert_eq!(
        SourceAuthorityCommand::decode_payload(
            &register.encode_payload(MAX_SOURCE_COMMAND_BYTES).unwrap(),
            1,
            MAX_SOURCE_COMMAND_BYTES
        )
        .unwrap(),
        register
    );
    let (plan_cells, receipt) = plan_task_registration(&register, &facts(), None, 10, 1).unwrap();
    assert!(!plan_cells.entered_now);
    assert_eq!(plan_cells.cells.len(), 5);
    assert!(matches!(
        receipt.outcome,
        SourceOutcome::TaskProgress { action: 5, .. }
    ));
    for cell in &plan_cells.cells {
        assert_eq!(
            SourceCell::decode(&cell.encode(10).unwrap()).unwrap().1,
            *cell
        );
    }
    let selected_plan = plan_cells
        .cells
        .iter()
        .find_map(|c| {
            if let SourceCell::TaskPlan(v) = c {
                Some(v)
            } else {
                None
            }
        })
        .unwrap();
    let selected_task = plan_cells
        .cells
        .iter()
        .find_map(|c| {
            if let SourceCell::Task(v) = c {
                Some(v)
            } else {
                None
            }
        })
        .unwrap();
    let selected_partition = plan_cells
        .cells
        .iter()
        .find_map(|c| {
            if let SourceCell::TaskPartition(v) = c {
                Some(v)
            } else {
                None
            }
        })
        .unwrap();
    let mut selected_logical = None;
    let mut selected_request = None;
    for cell in &plan_cells.cells {
        if let SourceCell::TaskFrame(frame) = cell {
            match frame.role {
                TaskFrameRole::Logical => selected_logical = Some(frame),
                _ => selected_request = Some(frame),
            }
        }
    }
    let selected_logical = selected_logical.unwrap();
    let selected_request = selected_request.unwrap();
    let selected = CurrentTaskRegistration {
        selected_plan: Some(selected_plan),
        selected_task: Some(selected_task),
        selected_partition: Some(selected_partition),
        logical_frame: Some(selected_logical),
        request_frame: Some(selected_request),
        ..facts()
    };
    let (replay, replay_receipt) =
        plan_task_registration(&register, &selected, Some(&receipt), 11, 1).unwrap();
    assert!(replay.cells.is_empty());
    assert!(!replay.entered_now);
    assert_eq!(replay_receipt, receipt);
    // Exact duplicate registration without the prior operation receipt still mutates nothing.
    let (duplicate, duplicate_receipt) =
        plan_task_registration(&register, &selected, None, 12, 1).unwrap();
    assert!(duplicate.cells.is_empty());
    assert!(matches!(
        duplicate_receipt.outcome,
        SourceOutcome::TaskProgress { action: 5, .. }
    ));
    // A conflicting existing plan, task or missing frame is rejected deterministically.
    let mut wrong_plan = plan.clone();
    wrong_plan.partitions = vec![(0, 0), (0, 1)];
    let wrong_plan_facts = CurrentTaskRegistration {
        selected_plan: Some(&wrong_plan),
        ..facts()
    };
    assert!(plan_task_registration(&register, &wrong_plan_facts, None, 13, 1).is_err());
    let mut wrong_task = task.clone();
    wrong_task.attempt_sha256 = [99; 32];
    let wrong_task_facts = CurrentTaskRegistration {
        selected_plan: Some(selected_plan),
        selected_task: Some(&wrong_task),
        selected_partition: Some(selected_partition),
        logical_frame: Some(selected_logical),
        request_frame: Some(selected_request),
        ..facts()
    };
    assert!(plan_task_registration(&register, &wrong_task_facts, None, 13, 1).is_err());
    let missing_logical = CurrentTaskRegistration {
        selected_plan: Some(selected_plan),
        selected_task: None,
        selected_partition: None,
        logical_frame: None,
        request_frame: None,
        ..facts()
    };
    assert!(plan_task_registration(&register, &missing_logical, None, 13, 1).is_err());
    let mut request = meta_protocol::source::task::OriginalTaskSelectionRequest {
        operation_id: vec![1; 32],
        execution_id: "write".into(),
        task_id: "task1".into(),
        worker_id: "worker".into(),
        raw_request: vec![1],
        raw_seal: vec![2],
        raw_write_binding: vec![3],
        write_binding_frame: plan.original_write_binding.clone(),
        request_frame: task.exact_request.clone(),
        authorization_receipt_sha256: [17; 32],
        partitions: vec![(0, 0)],
    };
    assert!(request.validate_selector().is_ok());
    request.partitions = vec![(0, 1), (0, 0)];
    assert!(request.validate_selector().is_err());
    request.partitions = vec![(0, 0)];
    request.authorization_receipt_sha256 = [0; 32];
    assert!(request.validate_selector().is_err());
    request.authorization_receipt_sha256 = [17; 32];
    request.operation_id = vec![1; 31];
    assert!(request.validate_selector().is_err());
}
