{
    let impossible_execution = provision_scope_request(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::ExecutionOwner(
            wire::RootExecutionOwnerScopePolicy {
                max_anchors: Some(8),
                max_protections: Some(8),
                max_windows: Some(8),
                max_windows_per_execution: Some(2),
                max_bytes: Some(u64::MAX),
                max_lease_millis: Some(60_000),
                max_journal_records: Some(16),
                max_journal_bytes: Some(512 * 1024),
                journal_provider: Some(wire::RootQueryJournalProviderPolicy {
                    provider: 1,
                    provider_scope_sha256: vec![41; 32],
                    exact_key_prefix: "fixture/query-journal".into(),
                    signer_sha256: operator_pin.to_vec(),
                    maximum_event_bytes: Some(65536),
                }),
                max_task_windows: Some(2),
                max_task_window_slots: Some(5),
                max_task_window_credits: Some(4),
            },
        ),
        "archive/execution-impossible",
        [30; 32],
        b"provision-execution-impossible",
    )
    .await;
    assert_eq!(
        impossible_execution.expect_err("overflowing execution budget must reject capacity"),
        6
    );
    // Root authority remains live and readable after the rejected requests.
    let health = admin
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(wire_route(&root_route)),
            absolute_deadline: Some(wire_deadline(&advancing, 20)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        health.result,
        Some(wire::read_root_recovery_actor_response::Result::Actor(_))
    ));

    // ---- Worker scope budget: max two live member rows and one retired
    // tombstone, independent of Coordinator and ExecutionOwner budgets. ----
    let (worker_route, worker_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::Worker(wire::RootWorkerScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(2),
            max_retired_identities: Some(1),
            max_bytes: Some(4 * 1024 * 1024),
            max_watch_events: Some(128),
        }),
        "archive/worker",
        [22; 32],
        b"provision-worker",
    )
    .await
    .expect("provision worker scope");
    let mut routes = active_nonroot.clone();
    routes.push(worker_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &advancing,
        &root_route,
        &anchor,
        &routes,
        &worker_pending,
        authority_expiry,
        3,
    )
    .await;
    let recover_leader = recover_on_current_leader(
        &groups,
        &servings,
        &user_addrs,
        &provider,
        admin_leaf,
        clock.clone(),
        "worker-scope",
    )
    .await;
    assert_eq!(
        recover_leader, first_leader,
        "root leader changed during worker-scope setup"
    );
    active_nonroot.push(worker_route.clone());

    // ---- Coordinator scope budget: one coordinator member row. ----
    let (coord_route, coord_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::Coordinator(wire::RootCoordinatorScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(1),
            max_retired: Some(1),
            max_credentials: Some(2),
            max_bytes: Some(4 * 1024 * 1024),
        }),
        "archive/coordinator",
        [23; 32],
        b"provision-coordinator",
    )
    .await
    .expect("provision coordinator scope");
    let mut routes = active_nonroot.clone();
    routes.push(coord_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &advancing,
        &root_route,
        &anchor,
        &routes,
        &coord_pending,
        authority_expiry,
        3,
    )
    .await;
    let recover_leader = recover_on_current_leader(
        &groups,
        &servings,
        &user_addrs,
        &provider,
        admin_leaf,
        clock.clone(),
        "coordinator-scope",
    )
    .await;
    assert_eq!(
        recover_leader, first_leader,
        "root leader changed during coordinator-scope setup"
    );
    active_nonroot.push(coord_route.clone());

    // ---- Execution owner scope budget with all bounded runtime admission
    // dimensions. ----
    let execution_budget = meta_protocol::execution::owner::ExecutionOwnerBudget {
        max_anchors: 3,
        max_protections: 3,
        max_windows: 8,
        max_windows_per_execution: 2,
        max_bytes: 4 * 1024 * 1024,
        max_lease_millis: 60_000,
        anchors: 0,
        protections: 0,
        windows: 0,
        bytes: 0,
        max_journal_records: 16,
        max_journal_bytes: 512 * 1024,
        max_journal_event_bytes: 65536,
        journal_records: 0,
        journal_bytes: 0,
        journal_reserved_bytes: 0,
        max_task_windows: 2,
        max_task_window_slots: 5,
        max_task_window_credits: 4,
        task_windows: 0,
        task_window_slots: 0,
        task_window_credits: 0,
        released_task_records: 0,
            table_terms: 0,
    };
    let journal_policy = QueryJournalProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [41; 32],
        key_prefix: "fixture/query-journal".into(),
        signer_sha256: operator_pin,
        maximum_event_bytes: 65536,
    };
    let execution_spec = RootScopeSpec {
        policy: RegistryProvisionPolicy::ExecutionOwner {
            budget: execution_budget,
            journal_provider: journal_policy.clone(),
        },
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 64,
            max_bytes: 4 * 1024 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [24; 32],
            key_prefix: "archive/execution".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60_000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let execution_policy_sha = execution_spec.commitment().unwrap();
    let (execution_route, execution_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::ExecutionOwner(
            wire::RootExecutionOwnerScopePolicy {
                max_anchors: Some(3),
                max_protections: Some(3),
                max_windows: Some(8),
                max_windows_per_execution: Some(2),
                max_bytes: Some(4 * 1024 * 1024),
                max_lease_millis: Some(60_000),
                max_journal_records: Some(16),
                max_journal_bytes: Some(512 * 1024),
                journal_provider: Some(wire::RootQueryJournalProviderPolicy {
                    provider: 1,
                    provider_scope_sha256: vec![41; 32],
                    exact_key_prefix: "fixture/query-journal".into(),
                    signer_sha256: operator_pin.to_vec(),
                    maximum_event_bytes: Some(65536),
                }),
                max_task_windows: Some(2),
                max_task_window_slots: Some(5),
                max_task_window_credits: Some(4),
            },
        ),
        "archive/execution",
        [24; 32],
        b"provision-execution",
    )
    .await
    .expect("provision execution scope");
    let journal_commitment = hex(&journal_policy.commitment().unwrap());
    let journal_body = role_acceptance_body(
        "META_QUERY_JOURNAL_PROVIDER",
        &format!("META_QUERY_JOURNAL_V17:{journal_commitment}"),
    );
    let journal_evidence = SignedOriginalReleaseRole {
        signer_key: operator_pub,
        signature: pki::sign_operator(dir, &journal_body).try_into().unwrap(),
        body: journal_body,
    };
    let qualify_deadline = shift(clock.now().unwrap(), 30);
    let qualify_intent = QueryJournalIntent::QualifyProvider {
        scope_policy_sha256: execution_policy_sha,
        created: execution_pending.created,
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        evidence: journal_evidence,
    };
    let qualify_digest =
        QueryJournalCommand::intent_digest(&qualify_intent, qualify_deadline).unwrap();
    let qualify_body = qualify_intent.encode_body().unwrap();
    let mut journal_admin = wire::query_journal_service_client::QueryJournalServiceClient::new(
        admin_channel.clone(),
    );
    let qualify_reply = journal_admin
        .mutate_query_journal(wire::QueryJournalMutationRequest {
            route: Some(wire_route(&execution_pending.route)),
            operation_id: qualify_intent.operation_id().unwrap(),
            absolute_deadline: Some(wire_time(qualify_deadline)),
            intent_sha256: qualify_digest.to_vec(),
            action: Some(
                wire::query_journal_mutation_request::Action::QualifyProvider(
                    wire::IntentEnvelope::from_body(1, qualify_body),
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    match qualify_reply.result {
        Some(wire::query_journal_mutation_response::Result::Receipt(receipt)) => {
            match receipt.outcome {
                Some(wire::query_journal_mutation_receipt::Outcome::Qualified(outcome)) => {
                    assert_eq!(outcome.scope_policy_sha256, execution_policy_sha.to_vec());
                }
                other => panic!("journal provider qualification outcome differs: {other:?}"),
            }
        }
        other => panic!("journal provider qualification failed: {other:?}"),
    }
    let mut routes = active_nonroot.clone();
    routes.push(execution_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &advancing,
        &root_route,
        &anchor,
        &routes,
        &execution_pending,
        authority_expiry,
        3,
    )
    .await;
    let recover_leader = recover_on_current_leader(
        &groups,
        &servings,
        &user_addrs,
        &provider,
        admin_leaf,
        clock.clone(),
        "execution-scope",
    )
    .await;
    assert_eq!(
        recover_leader, first_leader,
        "root leader changed during execution-scope setup"
    );
    active_nonroot.push(execution_route.clone());
    assert_eq!(active_nonroot.len(), 4);

    // ---- Enroll root actors for two Coordinators and three Workers. ----
    let coord_scopes = vec![
        COORDINATOR_REGISTRY_SCOPE.to_vec(),
        EXECUTION_OWNER_SCOPE.to_vec(),
        SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        WORKER_REGISTRY_SCOPE.to_vec(),
    ];
    enroll_actor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        coord_a_leaf,
        1,
        "coordinator-a",
        "inc-one",
        None,
        coord_scopes.clone(),
        b"enroll-coord-a",
    )
    .await;
    enroll_actor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        coord_b_leaf,
        1,
        "coordinator-b",
        "inc-two",
        None,
        coord_scopes.clone(),
        b"enroll-coord-b",
    )
    .await;
    let domain = DOMAIN.to_string();
    let w_a = WorkerIdentity {
        worker_id: "worker-a".into(),
        admission_domain_id: domain.clone(),
        incarnation_id: "00000000-0000-0000-0000-000000000011".into(),
    };
    let w_b = WorkerIdentity {
        worker_id: "worker-b".into(),
        admission_domain_id: domain.clone(),
        incarnation_id: "00000000-0000-0000-0000-000000000012".into(),
    };
    let w_c = WorkerIdentity {
        worker_id: "worker-c".into(),
        admission_domain_id: domain.clone(),
        incarnation_id: "00000000-0000-0000-0000-000000000013".into(),
    };
    enroll_actor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        worker_a_leaf,
        2,
        "worker-a",
        &w_a.incarnation_id,
        Some(domain.clone()),
        vec![WORKER_REGISTRY_SCOPE.to_vec()],
        b"enroll-worker-a",
    )
    .await;
    enroll_actor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        worker_b_leaf,
        2,
        "worker-b",
        &w_b.incarnation_id,
        Some(domain.clone()),
        vec![WORKER_REGISTRY_SCOPE.to_vec()],
        b"enroll-worker-b",
    )
    .await;
    enroll_actor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        worker_c_leaf,
        2,
        "worker-c",
        &w_c.incarnation_id,
        Some(domain.clone()),
        vec![WORKER_REGISTRY_SCOPE.to_vec()],
        b"enroll-worker-c",
    )
    .await;

    let coord_a_channel = mtls_channel(dir, user_addrs[first_leader], "coord-a").await;
    let mut coord_a = CoordClient::new(coord_a_channel.clone());
    let mut coord_b =
        CoordClient::new(mtls_channel(dir, user_addrs[first_leader], "coord-b").await);
    let mut exec_client = ExecutionClient::new(coord_a_channel.clone());
    let mut task_client = TaskWindowClient::new(coord_a_channel.clone());
    let mut worker_a =
        WorkerClient::new(mtls_channel(dir, user_addrs[first_leader], "worker-a").await);
    let mut worker_b =
        WorkerClient::new(mtls_channel(dir, user_addrs[first_leader], "worker-b").await);
    let mut worker_c =
        WorkerClient::new(mtls_channel(dir, user_addrs[first_leader], "worker-c").await);
    let d30 = || shift(clock.now().unwrap(), 30);

    // Unenrolled certificate authorization denial on a live user listener.
    let mut unlisted_client =
        CoordClient::new(mtls_channel(dir, user_addrs[first_leader], "unlisted").await);
    let denied_enrollment = unlisted_client
        .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
            endpoint: None,
            route: Some(wire_route(&coord_route)),
            absolute_deadline: Some(wire_time(d30())),
        })
        .await
        .unwrap()
        .into_inner();
    match denied_enrollment.result {
        Some(wire::read_coordinator_enrollment_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4)
        }
        other => {
            panic!("unlisted TLS identity coordinator enrollment must be denied: {other:?}")
        }
    }

    async fn read_enrollment(
        client: &mut CoordClient,
        route: &MetaScopeRoute,
        deadline: InstantValue,
    ) -> wire::CurrentCoordinatorEnrollment {
        let reply = client
            .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
                endpoint: None,
                route: Some(wire_route(route)),
                absolute_deadline: Some(wire_time(deadline)),
            })
            .await
            .unwrap()
            .into_inner();
        match reply.result {
            Some(wire::read_coordinator_enrollment_response::Result::Enrollment(e)) => e,
            other => panic!("coordinator enrollment read failed: {other:?}"),
        }
    }
    let coord_a_enrollment = read_enrollment(&mut coord_a, &coord_route, d30()).await;
    let coord_a_rev = coord_a_enrollment.enrollment_revision.unwrap();
    assert_eq!(coord_a_enrollment.certificate_sha256, coord_a_leaf.to_vec());
    let coord_b_enrollment = read_enrollment(&mut coord_b, &coord_route, d30()).await;
    let coord_b_rev = coord_b_enrollment.enrollment_revision.unwrap();
    let coord_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-a".into(),
            incarnation: "inc-one".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord_reg.clone(), None, 60_000);
    let register_req = coord_request(
        &coord_route,
        coord_a_leaf,
        coord_a_rev,
        b"coord-register-a",
        d30(),
        action,
        wire_action,
    );
    let register_reply = coord_a
        .mutate_coordinator_membership(register_req)
        .await
        .unwrap()
        .into_inner();
    let register_receipt = coord_receipt(register_reply);
    assert_eq!(register_receipt.lifecycle, 1);
    let fence1 = fence_from_wire(register_receipt.fence.as_ref().unwrap());
    // A separate logical ID cannot observe coordinator-a through enrollment.
    {
        let isolated = read_enrollment(&mut coord_b, &coord_route, d30()).await;
        assert_eq!(isolated.identity, coord_b_enrollment.identity);
        assert!(matches!(
            isolated.member,
            Some(wire::current_coordinator_enrollment::Member::MemberAbsent(_))
        ));
    }
    let baseline_reply = coord_a
        .read_coordinator_catalog_baseline(wire::ReadCoordinatorCatalogBaselineRequest {
            registry_route: Some(wire_route(&coord_route)),
            expected: Some(wire_fence(&fence1)),
            absolute_deadline: Some(wire_time(d30())),
            max_page_records: Some(16),
            max_response_bytes: Some(1024 * 1024),
            start: Some(
                wire::read_coordinator_catalog_baseline_request::Start::Fresh(
                    wire::StartWorkerList {},
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    let complete = match baseline_reply.result {
        Some(wire::read_coordinator_catalog_baseline_response::Result::Page(page)) => {
            match page.continuation {
                Some(wire::coordinator_catalog_baseline_page::Continuation::Complete(c)) => c,
                other => panic!("catalog baseline did not complete: {other:?}"),
            }
        }
        other => panic!("catalog baseline failed: {other:?}"),
    };
    let baseline_wire = complete.baseline.clone().expect("baseline");
    let baseline_rust = baseline_from_wire(&baseline_wire);
    let (action, wire_action) = coord_mark_ready(
        fence1.clone(),
        baseline_rust,
        baseline_wire,
        complete.completed_seal.clone(),
    );
    let ready_coord = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-ready-a",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(ready_coord.lifecycle, 2);

    // Stale coordinator fence renewal denial does not advance membership.
    let mut wrong_fence = fence1.clone();
    wrong_fence.token += 1;
    let (action, wire_action) = coord_renew(wrong_fence, 60_000);
    assert_eq!(
        coord_rejected(
            coord_mutate(
                &mut coord_a,
                &coord_route,
                coord_a_leaf,
                coord_a_rev,
                b"coord-renew-stale",
                d30(),
                action,
                wire_action
            )
            .await
        ),
        6
    );

    // Worker scope budget: two successful member rows, third rejected by quota.
    let receipt_a = worker_mutate(
        &mut worker_a,
        true,
        &worker_route,
        b"worker-a-register",
        &w_a,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_a),
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    let registered_a = worker_member(&receipt_a);
    assert_eq!(registered_a.lease.as_ref().unwrap().lifecycle, 1);
    let fence_a = member_fence(registered_a);
    let receipt_b = worker_mutate(
        &mut worker_b,
        true,
        &worker_route,
        b"worker-b-register",
        &w_b,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_b),
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    let registered_b = worker_member(&receipt_b);
    assert_eq!(registered_b.lease.as_ref().unwrap().lifecycle, 1);
    let fence_b = member_fence(registered_b);
    include!("scene_03_execution_and_windows.rs");
}
