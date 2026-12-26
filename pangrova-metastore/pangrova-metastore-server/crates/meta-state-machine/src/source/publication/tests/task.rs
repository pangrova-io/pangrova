use super::*;

#[test]
fn original_task_election_precedes_frame_reserve_and_exact_start_replay_cannot_reenter() {
    use meta_protocol::{
        immutable_root_ref::ImmutableObjectTarget,
        root_directory_model::{RootActorEnrollment, RootActorRole},
        source_input_frame::{FrameProviderPolicy, FrameTransferPhase, OriginalStageInputFrame},
        source_prepare_model::{
            CurrentSourcePrepare, OriginalPublicationAllocation, SourcePrepareAction,
            SourcePrepareIntent,
        },
        source::stage::{
            CurrentStageWorker, OriginalStageIssue, SignedSourceQualification, StageWorker,
            original_worker_transaction,
            state::{SourceStageAction, SourceStageIntent},
            transition::CurrentSourceFrame,
        },
        source_task_model::{
            CurrentSourceTask, CurrentTaskCommand, CurrentTaskFrame, OriginalSourceTask,
            OriginalSourceTaskPlan, OriginalTaskFrame, OriginalTaskPartition, OriginalTaskTerminal,
            SourceTaskAction, SourceTaskFrameIntent, SourceTaskIntent, TaskFrameAction,
            TaskFrameRole,
        },
        worker_model::{
            WorkerFence, WorkerIdentity, WorkerLifecycle, WorkerMember, WorkerRegistration,
        },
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
    root.scope_id = meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE.to_vec();
    let mut registry = route.clone();
    registry.scope_id = meta_protocol::worker_model::WORKER_REGISTRY_SCOPE.to_vec();
    let owner = sessions::SqlOwner {
        tenant: "tenant".into(),
        principal: "writer".into(),
    };
    let admission = OriginalQueryAdmission {
        owner: owner.clone(),
        query_operation_id: b"write".to_vec(),
        session_id: [22; 16],
        session_revision: 0,
        admitted_at: at(2),
        expires_at: at(100),
        raw_request_fingerprint: [21; 32],
        scoped_request_fingerprint: OriginalQueryAdmission::scoped_fingerprint(
            &owner, [22; 16], 0, [21; 32],
        ),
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
        authority: meta_protocol::source_task_model::OriginalTaskOwner {
            source: meta_protocol::source_task_model::OriginalTaskSource::Lance(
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
        allowed_scopes: vec![meta_protocol::worker_model::WORKER_REGISTRY_SCOPE.to_vec()],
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
    // The new role2 selected status checks the exact originally committed canonical attempt,
    // not a separate caller-provided current epoch, owner or worker identity.
    {
        use meta_protocol::original_v2::pangrova::protocol::v2::{
            ExecutionOwnerIdentity, TaskAttemptId, WorkerExecutionIdentity,
        };
        use meta_protocol::source_task_model::canonical_attempt;
        let epoch = source.execution_route.authority_epoch;
        let mut attempt = TaskAttemptId {
            query_or_job_id: task.execution.clone(),
            task_id: task.task_id.clone(),
            stage_id: 0,
            partition_id: 0,
            plan_epoch: 1,
            attempt_id: 1,
            fencing_token: 1,
            control_epoch: epoch,
            execution_owner: Some(ExecutionOwnerIdentity {
                owner_id: plan.owner.clone(),
                owner_incarnation: plan.owner_incarnation.clone(),
                fencing_token: plan.fence as u64,
            }),
            worker_execution_identity: Some(WorkerExecutionIdentity {
                admission_domain_id: task.worker.fence.identity.admission_domain_id.clone(),
                incarnation_id: task.worker.fence.identity.incarnation_id.clone(),
            }),
        };
        let mut selected = task.clone();
        let raw = canonical_attempt(&attempt);
        selected.attempt_sha256 = Sha256::digest(&raw).into();
        let require = meta_protocol::source_task_model::require_selected_worker_attempt;
        assert!(require(&raw, &selected, &plan, epoch).is_ok());
        assert!(require(&raw, &selected, &plan, epoch + 1).is_err());
        let mut malformed = raw.clone();
        malformed.extend([0x58, 0x01]);
        selected.attempt_sha256 = Sha256::digest(&malformed).into();
        assert!(require(&malformed, &selected, &plan, epoch).is_err());
        attempt.stage_id = 1;
        let foreign_stage = canonical_attempt(&attempt);
        selected.attempt_sha256 = Sha256::digest(&foreign_stage).into();
        assert!(require(&foreign_stage, &selected, &plan, epoch).is_err());
        attempt.stage_id = 0;
        attempt.partition_id = 1;
        let foreign_partition = canonical_attempt(&attempt);
        selected.attempt_sha256 = Sha256::digest(&foreign_partition).into();
        assert!(require(&foreign_partition, &selected, &plan, epoch).is_err());
        attempt.partition_id = 0;
        attempt.execution_owner.as_mut().unwrap().owner_id = "foreign".into();
        let raw = canonical_attempt(&attempt);
        selected.attempt_sha256 = Sha256::digest(&raw).into();
        assert!(require(&raw, &selected, &plan, epoch).is_err());
    }
    let drive_frame = |role: TaskFrameRole,
                       reference: &ImmutableObjectRef,
                       selected_plan: Option<&OriginalSourceTaskPlan>,
                       selected_index: Option<&OriginalTaskPartition>,
                       selected_task: Option<&OriginalSourceTask>|
     -> (OriginalTaskFrame, Option<OriginalTaskPartition>) {
        let fc = |action, op: &[u8]| {
            command(
                SourceIntent::TaskFrame(SourceTaskFrameIntent {
                    owner: plan.authority.clone(),
                    role: role.clone(),
                    accepted_actor_certificate_sha256: [25; 32],
                    action,
                }),
                op,
            )
        };
        let facts = CurrentTaskFrame {
            current: &current,
            signed_source: &release,
            plan: selected_plan,
            partition: selected_index,
            task: selected_task,
            frame: None,
            journal: None,
        };
        let target = ImmutableObjectTarget {
            provider: reference.provider,
            scope_sha256: reference.scope_sha256,
            object_key: reference.object_key.clone(),
            size_bytes: reference.size_bytes,
            content_sha256: reference.content_sha256,
        };
        let reserved = plan_task_frame(
            &fc(TaskFrameAction::Reserve { target }, b"task-frame-reserve"),
            &facts,
            None,
            7,
            1,
        )
        .unwrap()
        .0
        .cells;
        let index = reserved.iter().find_map(|v| {
            if let SourceCell::TaskPartition(i) = v {
                Some(i.clone())
            } else {
                None
            }
        });
        let Some(SourceCell::TaskFrame(r)) = reserved.last() else {
            panic!()
        };
        let facts = CurrentTaskFrame {
            partition: index.as_ref().or(selected_index),
            frame: Some(r),
            ..facts
        };
        let started = plan_task_frame(
            &fc(TaskFrameAction::Start, b"task-frame-start"),
            &facts,
            None,
            8,
            1,
        )
        .unwrap();
        assert!(started.0.entered_now);
        let SourceCell::TaskFrame(start) = &started.0.cells[0] else {
            panic!()
        };
        let facts = CurrentTaskFrame {
            frame: Some(start),
            ..facts
        };
        assert!(
            !plan_task_frame(
                &fc(TaskFrameAction::Start, b"task-frame-start"),
                &facts,
                Some(&started.1),
                9,
                1
            )
            .unwrap()
            .0
            .entered_now
        );
        assert!(
            plan_task_frame(
                &fc(TaskFrameAction::Start, b"task-frame-other"),
                &facts,
                None,
                9,
                1
            )
            .is_err()
        );
        let FrameTransferPhase::Started { start_sha256 } = start.phase else {
            panic!()
        };
        let verified = fc(
            TaskFrameAction::Verify {
                start_sha256,
                revision: reference.clone(),
            },
            b"task-frame-verify",
        );
        assert!(plan_task_frame(&verified, &facts, None, 9, 1).is_err());
        let ack = plan_task_frame(
            &fc(
                TaskFrameAction::Ack {
                    start_sha256,
                    revision: reference.clone(),
                },
                b"task-frame-ack",
            ),
            &facts,
            None,
            9,
            1,
        )
        .unwrap()
        .0
        .cells;
        let SourceCell::TaskFrame(ack) = &ack[0] else {
            panic!()
        };
        let result = plan_task_frame(
            &verified,
            &CurrentTaskFrame {
                frame: Some(ack),
                ..facts
            },
            None,
            10,
            1,
        )
        .unwrap()
        .0
        .cells;
        let SourceCell::TaskFrame(result) = &result[0] else {
            panic!()
        };
        (result.clone(), index)
    };
    let (logical_frame, _) = drive_frame(
        TaskFrameRole::Logical,
        &plan.original_write_binding,
        None,
        None,
        None,
    );
    let blank = CurrentTaskCommand {
        current: &current,
        selected_plan: None,
        worker: None,
        task: None,
        partition: None,
        selected_frame: Some(&logical_frame),
        complete_roster: &[],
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
    let freeze = tc(SourceTaskAction::FreezePlan, [25; 32], b"freeze");
    assert_eq!(
        plan_task(&freeze, &blank, None, 10, 1).unwrap().0.cells,
        vec![SourceCell::TaskPlan(plan.clone())]
    );
    let issue = tc(
        SourceTaskAction::Issue { task: task.clone() },
        [25; 32],
        b"issue",
    );
    let (task_frame, reserved_index) = drive_frame(
        TaskFrameRole::Request {
            stage: 0,
            partition: 0,
            task: "task1".into(),
        },
        &task.exact_request,
        Some(&plan),
        None,
        None,
    );
    let reserved_index = reserved_index.unwrap();
    let issued = CurrentTaskCommand {
        selected_plan: Some(&plan),
        worker: Some(w()),
        partition: Some(&reserved_index),
        selected_frame: Some(&task_frame),
        ..blank
    };
    let (issued_plan, receipt) = plan_task(&issue, &issued, None, 11, 1).unwrap();
    assert!(issued_plan.entered_now);
    assert_eq!(issued_plan.cells.len(), 2);
    let SourceCell::TaskPartition(index) = &issued_plan.cells[1] else {
        panic!()
    };
    let replay = CurrentTaskCommand {
        task: Some(&task),
        partition: Some(index),
        worker: Some(w()),
        ..issued
    };
    assert!(
        !plan_task(&issue, &replay, Some(&receipt), 12, 1)
            .unwrap()
            .0
            .entered_now
    );
    let elect = tc(
        SourceTaskAction::Elect {
            fingerprint: [8; 32],
        },
        [25; 32],
        b"elect",
    );
    assert!(plan_task(&elect, &replay, None, 12, 1).is_err());
    let terminal = OriginalTaskTerminal {
        report_sequence: 1,
        report_sha256: [38; 32],
        winner: frame_ref([39; 32], 3, "task1"),
        rows: 2,
        bytes: 32,
        objects: 1,
    };
    let finish = tc(
        SourceTaskAction::Finish {
            task_id: "task1".into(),
            terminal: terminal.clone(),
        },
        [3; 32],
        b"finish",
    );
    let (winner_frame, _) = drive_frame(
        TaskFrameRole::Winner {
            stage: 0,
            partition: 0,
            task: "task1".into(),
        },
        &terminal.winner,
        Some(&plan),
        Some(index),
        Some(&task),
    );
    let replay = CurrentTaskCommand {
        selected_frame: Some(&winner_frame),
        worker: Some(w()),
        ..replay
    };
    let finished = plan_task(&finish, &replay, None, 13, 1).unwrap().0.cells;
    let SourceCell::Task(finished_task) = &finished[0] else {
        panic!()
    };
    let roster = [finished_task.clone()];
    let electoral = CurrentTaskCommand {
        complete_roster: &roster,
        task: Some(finished_task),
        partition: Some(index),
        worker: Some(w()),
        ..replay
    };
    let elected = plan_task(&elect, &electoral, None, 14, 1).unwrap().0.cells;
    let SourceCell::Journal(journal) = &elected[0] else {
        panic!()
    };
    assert_eq!(journal.elected_rows, 2);
    assert_ne!(journal.elected_cohort_sha256, [37; 32]);
    let a = OriginalPublicationAllocation::new(&source.head, journal).unwrap();
    let stage_issue = OriginalStageIssue {
        allocation_sha256: a.commitment().unwrap(),
        producer: worker,
        signed_release_sha256: release.acceptance_sha256,
        invocation_id: "native-stage".into(),
        request_sha256: [40; 32],
        transaction_uuid: original_worker_transaction(
            &a,
            50,
            &member_to_stage(&enrollment, &member),
        )
        .unwrap(),
        timestamp_nanos: 50,
        stage_bytes: 1024,
        metadata_bytes: 64 * 1024,
    };
    let write = SourcePrepareIntent {
        source: a.source.clone(),
        execution_scope_id: execution_route().scope_id,
        execution_id: a.execution_id.clone(),
        principal: plan.principal.clone(),
        owner_id: plan.owner.clone(),
        owner_incarnation: plan.owner_incarnation.clone(),
        fence: 3,
        coordinator_certificate_sha256: [25; 32],
        coordinator_enrollment_revision: 1,
        fingerprint: a.fingerprint,
        expected_base_head_revision: 2,
        expected_base_version: 1,
        exact_elected_journal_sha256: journal.commitment().unwrap(),
        action: SourcePrepareAction::Allocate,
    };
    let prepare = CurrentSourcePrepare {
        route: &route,
        execution_route: &source.execution_route,
        effective_at: at(10),
        acl: auth.writer_acl(&roles),
        anchor: &source.anchor,
        catalog: &source.catalog,
        head: &source.head,
        journal,
        allocation: Some(&a),
        sealed: None,
        selected_stage: None,
        coordinator_certificate_sha256: [25; 32],
        coordinator_enrollment_revision: 1,
    };
    let target = ImmutableObjectTarget {
        provider: ObjectProvider::S3,
        scope_sha256: [30; 32],
        object_key: format!(
            "private/original-frames/{}/{}.pb",
            hex(&a.fingerprint),
            hex(&stage_issue.request_sha256)
        ),
        size_bytes: 32,
        content_sha256: stage_issue.request_sha256,
    };
    let sc = |action, op: &[u8]| {
        command(
            SourceIntent::Stage(SourceStageIntent {
                write: write.clone(),
                accepted_actor_certificate_sha256: [25; 32],
                action,
            }),
            op,
        )
    };
    let frame_blank = CurrentSourceFrame {
        original: &prepare,
        worker: w(),
        transfer: None,
        frame: None,
    };
    let reserve = sc(
        SourceStageAction::FrameReserve {
            stage_issue: stage_issue.clone(),
            target: target.clone(),
        },
        b"frame-r",
    );
    let mut wrong = target.clone();
    wrong.object_key = "other/private".into();
    assert!(
        plan_frame(
            &sc(
                SourceStageAction::FrameReserve {
                    stage_issue: stage_issue.clone(),
                    target: wrong
                },
                b"wrong"
            ),
            &frame_blank,
            None,
            15,
            1
        )
        .is_err()
    );
    let reserve_cells = plan_frame(&reserve, &frame_blank, None, 15, 1)
        .unwrap()
        .0
        .cells;
    let SourceCell::FrameTransfer(t) = &reserve_cells[0] else {
        panic!()
    };
    let start = sc(SourceStageAction::FrameStart, b"frame-start");
    let reserved = CurrentSourceFrame {
        transfer: Some(t),
        worker: w(),
        ..frame_blank
    };
    let (start_state, start_receipt) = plan_frame(&start, &reserved, None, 16, 1).unwrap();
    assert!(start_state.entered_now);
    let SourceCell::FrameTransfer(started) = &start_state.cells[0] else {
        panic!()
    };
    let started_fact = CurrentSourceFrame {
        transfer: Some(started),
        worker: w(),
        ..reserved
    };
    assert!(
        !plan_frame(&start, &started_fact, Some(&start_receipt), 17, 1)
            .unwrap()
            .0
            .entered_now
    );
    assert!(
        plan_frame(
            &sc(SourceStageAction::FrameStart, b"other-start"),
            &started_fact,
            None,
            17,
            1
        )
        .is_err()
    );
    let FrameTransferPhase::Started { start_sha256 } = started.phase else {
        panic!()
    };
    let revision = ImmutableObjectRef {
        provider: target.provider,
        scope_sha256: target.scope_sha256,
        object_key: target.object_key.clone(),
        version_id: "v1".into(),
        size_bytes: target.size_bytes,
        content_sha256: target.content_sha256,
    };
    let frame = OriginalStageInputFrame {
        fingerprint: a.fingerprint,
        allocation_sha256: a.commitment().unwrap(),
        cohort_sha256: a.elected_cohort_sha256,
        exact_frame: revision.clone(),
        producer: stage_issue.producer.clone(),
        transaction_uuid: stage_issue.transaction_uuid,
        timestamp_nanos: stage_issue.timestamp_nanos,
        stage_bytes: stage_issue.stage_bytes,
        metadata_bytes: stage_issue.metadata_bytes,
        rows: a.elected_rows,
    };
    let verify = sc(
        SourceStageAction::FrameVerify {
            start_sha256,
            frame: frame.clone(),
        },
        b"frame-verify",
    );
    assert!(plan_frame(&verify, &started_fact, None, 17, 1).is_err());
    let ack = plan_frame(
        &sc(
            SourceStageAction::FrameAck {
                start_sha256,
                revision,
            },
            b"frame-ack",
        ),
        &started_fact,
        None,
        17,
        1,
    )
    .unwrap()
    .0
    .cells;
    let SourceCell::FrameTransfer(acknowledged) = &ack[0] else {
        panic!()
    };
    let acknowledged_fact = CurrentSourceFrame {
        transfer: Some(acknowledged),
        worker: w(),
        ..started_fact
    };
    let verified = plan_frame(&verify, &acknowledged_fact, None, 18, 1)
        .unwrap()
        .0
        .cells;
    assert_eq!(verified[0], SourceCell::StageInputFrame(frame));
    assert!(matches!(&verified[1],SourceCell::FrameTransfer(t) if t.phase_number()==4));
    for row in issued_plan.cells.iter().chain(verified.iter()) {
        assert_eq!(
            SourceCell::decode(&row.encode(18).unwrap()).unwrap().1,
            *row
        );
    }
    fn member_to_stage(e: &RootActorEnrollment, m: &WorkerMember) -> StageWorker {
        StageWorker {
            fence: m.fence.clone(),
            certificate_sha256: e.certificate_sha256,
            enrollment_revision: 3,
            registration_revision: m.registration_revision,
        }
    }
}
