use super::*;

#[test]
fn original_reserve_precedes_selected_independent_stage_and_is_exactly_replayable() {
    use meta_protocol::source::prepare::{
        CurrentSourcePrepare, OriginalQualifiedStageSeal, SourcePrepareAction, SourcePrepareIntent,
    };
    let auth = OriginalSecurity::new();
    let roles = [&auth.writer_grants];
    let original = prior_lance_head();
    let mut candidate = original.reservation.candidate.clone();
    candidate.version = 2;
    candidate.rows = 4;
    candidate.parent_pack_sha256 = Some(
        original
            .head
            .accepted
            .as_ref()
            .unwrap()
            .extent_pack
            .content_sha256,
    );
    candidate.extent_member_count += 1;
    candidate.extent_data_bytes += 32;
    let route = route();
    let intent = SourcePrepareIntent {
        source: original.head.source.clone(),
        execution_scope_id: execution_route().scope_id,
        execution_id: "write".into(),
        principal: "writer".into(),
        owner_id: "coord".into(),
        owner_incarnation: "inc".into(),
        fence: 3,
        coordinator_certificate_sha256: [25; 32],
        coordinator_enrollment_revision: 1,
        fingerprint: original.journal.fingerprint,
        expected_base_head_revision: 2,
        expected_base_version: 1,
        exact_elected_journal_sha256: original.journal.commitment().unwrap(),
        action: SourcePrepareAction::Allocate,
    };
    let cmd = command(
        SourceIntent::Prepare(intent.clone()),
        &intent.operation_id().unwrap(),
    );
    assert_eq!(
        SourceAuthorityCommand::decode_payload(
            &cmd.encode_payload(MAX_SOURCE_COMMAND_BYTES).unwrap(),
            1,
            MAX_SOURCE_COMMAND_BYTES
        )
        .unwrap(),
        cmd
    );
    let current = CurrentSourcePrepare {
        observed_genesis_stage:None,
        empty_declaration: None,
        route: &route,
        execution_route: &original.execution_route,
        effective_at: at(10),
        acl: auth.writer_acl(&roles),
        anchor: &original.anchor,
        catalog: &original.catalog,
        head: &original.head,
        journal: &original.journal,
        allocation: None,
        sealed: None,
        selected_stage: None,
        coordinator_certificate_sha256: [25; 32],
        coordinator_enrollment_revision: 1,
    };
    let (allocated, receipt) = plan_prepare(&cmd, &current, None, 10, 1).unwrap();
    let SourceCell::Allocated(allocation) = &allocated[0] else {
        panic!("allocation required")
    };
    assert_eq!(
        SourceCell::decode(&allocated[0].encode(10).unwrap())
            .unwrap()
            .1,
        allocated[0]
    );
    let retained = CurrentSourcePrepare {
        allocation: Some(allocation),
        ..current
    };
    assert!(plan_prepare(&cmd, &retained, Some(&receipt), 11, 1)
        .unwrap()
        .0
        .is_empty());
    let stage = OriginalQualifiedStageSeal {
        allocation_sha256: allocation.commitment().unwrap(),
        source: allocation.source.clone(),
        execution_id: allocation.execution_id.clone(),
        fingerprint: allocation.fingerprint,
        candidate,
        elected_objects_sha256: [31; 32],
        original_preparation_sha256: [32; 32],
        original_stage_request_sha256: [33; 32],
        original_verified_retirement_sha256: [34; 32],
        original_candidate_observation_sha256: [35; 32],
        delta_rows: 2,
        delta_data_objects: 1,
        delta_data_bytes: 32,
        producer_worker_id: "worker-a".into(),
        observer_worker_id: "worker-b".into(),
    };
    let seal_intent = SourcePrepareIntent {
        action: SourcePrepareAction::Seal {
            selected_stage_sha256: stage.commitment().unwrap(),
        },
        ..intent
    };
    let seal_cmd = command(
        SourceIntent::Prepare(seal_intent.clone()),
        &seal_intent.operation_id().unwrap(),
    );
    assert!(plan_prepare(&seal_cmd, &retained, None, 12, 1).is_err()); // no selected receipt, no seal
    let mut wrong = stage.clone();
    wrong.observer_worker_id = wrong.producer_worker_id.clone();
    assert!(wrong.commitment().is_err());
    let observed = CurrentSourcePrepare {
        selected_stage: Some(&stage),
        ..retained
    };
    let (prepared, seal_receipt) = plan_prepare(&seal_cmd, &observed, None, 12, 1).unwrap();
    let SourceCell::Reservation(sealed) = &prepared[0] else {
        panic!("sealed reservation required")
    };
    assert_eq!(
        sealed.original_allocation_sha256,
        allocation.commitment().unwrap()
    );
    assert_eq!(allocated[0].key(1).unwrap(), prepared[0].key(1).unwrap());
    let committed = CurrentSourcePrepare {
        allocation: None,
        sealed: Some(sealed),
        ..observed
    };
    assert!(
        plan_prepare(&seal_cmd, &committed, Some(&seal_receipt), 13, 1)
            .unwrap()
            .0
            .is_empty()
    );
    let denied = OriginalSecurity {
        writer_grants: RoleGrants {
            role: "writer-role".into(),
            grants: Vec::new(),
        },
        ..OriginalSecurity::new()
    };
    let denied_roles = [&denied.writer_grants];
    let revoked = CurrentSourcePrepare {
        acl: denied.writer_acl(&denied_roles),
        ..committed
    };
    assert!(plan_prepare(&seal_cmd, &revoked, Some(&seal_receipt), 13, 1).is_err());
}

/// The prior head is a test input. The V2 head below must be produced by the normal acceptance decision.
fn prior_lance_head() -> OriginalSource {
    let mut original = OriginalSource::new();
    let mut base = original.reservation.candidate.clone();
    base.membership_id = [50; 32];
    base.manifest_relative_path =
        format!("_pangrova/prepared/{}.manifest", hex(&base.membership_id));
    base.manifest.object_key = format!("events/{}", base.manifest_relative_path);
    base.extent_pack.object_key = format!(
        "events/_pangrova/blob-extents/{}/{}.bin",
        hex(&base.membership_id),
        hex(&base.extent_pack.content_sha256)
    );
    original.head.version = 1;
    original.head.rows = base.rows;
    original.head.accepted = Some(base);
    original.head.head_revision = 2;
    original
}

#[test]
fn signed_bootstrap_lance_history_replays_the_original_accepted_append() {
    use meta_common::hex::encode_lower;
    use meta_protocol::source::{
        bootstrap::import::SourceBootstrapCell,
        prepare::OriginalPublicationAllocation,
        task::{elect_original_cohort, TaskFrameRole},
    };

    let history = include_str!("../../../../../../../pangrova-metastore-client/src/test/resources/bootstrap/lance-accepted-v2.hex");
    let mut rows = Vec::new();
    for line in history
        .lines()
        .filter_map(|line| line.strip_prefix("2 false "))
    {
        let (relative, value) = line.split_once(' ').unwrap();
        let raw: Vec<u8> = value
            .as_bytes()
            .chunks_exact(2)
            .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
            .collect();
        let (revision, cell) = SourceCell::decode(&raw).unwrap();
        assert_eq!(revision, 1);
        let (key, canonical) = SourceBootstrapCell::Source(cell.clone())
            .encode_selected(1, 1)
            .unwrap();
        assert_eq!(encode_lower(&key[9..]), relative);
        assert_eq!(encode_lower(&canonical), value);
        rows.push(cell);
    }

    use SourceCell::*;
    let [Head(head), Journal(journal), Reservation(reservation), task_cells @ ..] = rows.as_slice()
    else {
        panic!("incomplete original Lance history")
    };
    let [TaskPlan(plan), Task(task), TaskPartition(index), frames @ ..] = task_cells else {
        panic!("incomplete elected task")
    };
    let [TaskFrame(logical), TaskFrame(request), TaskFrame(winner), stages @ ..] = frames else {
        panic!("incomplete verified task frames")
    };
    let [StageInputFrame(frame), FrameTransfer(transfer), Stage(stage), ObservedStage(seal)] =
        stages
    else {
        panic!("incomplete observed stage")
    };
    logical
        .require_verified(
            &plan.authority,
            &TaskFrameRole::Logical,
            &plan.original_write_binding,
        )
        .unwrap();
    request
        .require_verified(
            &plan.authority,
            &TaskFrameRole::Request {
                stage: task.stage,
                partition: task.partition,
                task: task.task_id.clone(),
            },
            &task.exact_request,
        )
        .unwrap();
    winner
        .require_verified(
            &plan.authority,
            &TaskFrameRole::Winner {
                stage: task.stage,
                partition: task.partition,
                task: task.task_id.clone(),
            },
            &task.terminal.as_ref().unwrap().winner,
        )
        .unwrap();
    index.require_task(task).unwrap();
    let elected = elect_original_cohort(plan, std::slice::from_ref(task)).unwrap();
    let mut original = prior_lance_head();
    original.journal.elected_cohort_sha256 = elected.commitment().unwrap();
    original.journal.elected_fragments_sha256 = elected.fragments_sha256().unwrap();
    original.journal.elected_rows = elected.rows().unwrap();
    let allocation = OriginalPublicationAllocation::new(&original.head, &original.journal).unwrap();
    transfer.require_allocation(&allocation).unwrap();
    assert_eq!(transfer.stage_issue, stage.issue);
    assert!(matches!(
        &transfer.phase,
        meta_protocol::source::input::FrameTransferPhase::Verified {revision, ..}
            if revision == &frame.exact_frame
    ));
    assert_eq!(frame.cohort_sha256, allocation.elected_cohort_sha256);
    assert_eq!(frame.allocation_sha256, allocation.commitment().unwrap());
    assert_eq!(frame.exact_frame.content_sha256, stage.issue.request_sha256);
    assert_eq!(stage.phase(), 6);
    assert_eq!(stage.observed_seal_sha256, Some(seal.commitment().unwrap()));
    assert_eq!(
        stage.issue.producer.fence.identity.worker_id,
        seal.producer_worker_id
    );
    assert_eq!(
        stage
            .observer
            .as_ref()
            .unwrap()
            .observer
            .fence
            .identity
            .worker_id,
        seal.observer_worker_id
    );
    assert_eq!(
        stage.retirement.as_ref().unwrap().response_sha256,
        seal.original_verified_retirement_sha256
    );
    original.reservation = seal.prepare(&allocation).unwrap();
    let security = OriginalSecurity::new();
    let roles = [&security.writer_grants];
    let accept = command(SourceIntent::Accept(original.intent()), b"publish");
    let authorized = plan_accept(
        &accept,
        &original.current(&accept, &security, &roles),
        None,
        21,
    )
    .unwrap();
    original.commit(authorized);
    assert_eq!(&original.head, head);
    assert_eq!(&original.journal, journal);
    assert_eq!(&original.reservation, reservation);
}

#[test]
fn lance_sql_fixture_preserves_the_original_writer_and_grants_a_separate_namespace_owner() {
    use meta_common::hex::encode_lower;
    use meta_protocol::source::bootstrap::import::SourceBootstrapCell;
    let role = "lance-owners".to_owned();
    let principal = "lake-owner".to_owned();
    let mut owner = grant(3, "OWNER", None, "bootstrap");
    owner.schema = Some("*".into());
    owner.table = Some("*".into());
    let mut expected = String::new();
    for cell in [
        AclCell::Membership(TenantMembership {
            tenant: "tenant".into(),
            principal: principal.clone(),
            role: "MEMBER".into(),
        }),
        AclCell::DirectRoles(DirectRoleAssignments {
            principal,
            roles: vec![role.clone()],
        }),
        AclCell::RoleGrants(RoleGrants {
            role,
            grants: vec![owner],
        }),
        AclCell::GrantChildren(GrantChildren {
            parent: 3,
            children: vec![],
        }),
        AclCell::Membership(TenantMembership {
            tenant: "tenant".into(),
            principal: "lake-producer".into(),
            role: "ADMIN".into(),
        }),
    ] {
        let (key, value) = SourceBootstrapCell::Acl(cell)
            .encode_selected(1, 1)
            .unwrap();
        expected.push_str(&format!(
            "1 false {} {}\n",
            encode_lower(&key[9..]),
            encode_lower(&value)
        ));
    }
    assert_eq!(expected,include_str!("../../../../../../../pangrova-metastore-client/src/test/resources/bootstrap/lance-owners.hex"));
}
