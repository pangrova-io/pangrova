use super::*;

#[test]
fn actual_three_voter_scope_budgets_and_runtime_admissions() {
    run_qualification(
        "meta-budget-admission-qualification",
        actual_three_voter_scope_budgets_and_runtime_admissions_inner,
    );
}

async fn actual_three_voter_scope_budgets_and_runtime_admissions_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-budget-admission-qual-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let coord_a_leaf = pki::issue_cert(dir, "coord-a");
    let coord_b_leaf = pki::issue_cert(dir, "coord-b");
    let worker_a_leaf = pki::issue_cert(dir, "worker-a");
    let worker_b_leaf = pki::issue_cert(dir, "worker-b");
    let worker_c_leaf = pki::issue_cert(dir, "worker-c");
    let unlisted_leaf = pki::issue_cert(dir, "unlisted");
    let _ = unlisted_leaf;
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    let storage_names = ["node-0", "node-1", "node-2"];
    let processes = vec![
        b"root-proc-0".to_vec(),
        b"root-proc-1".to_vec(),
        b"root-proc-2".to_vec(),
    ];
    let mut peer_leaves = Vec::with_capacity(3);
    for node in 0..3u64 {
        private(&dir.join(storage_names[node as usize]));
        peer_leaves.push(pki::issue_cert(dir, &format!("peer-{node}")));
        let _ = pki::issue_cert(dir, &format!("user-{node}"));
    }
    let peer_leaves: Vec<[u8; 32]> = peer_leaves;
    let addrs = reserve_addrs(7);
    let peer_addrs: Vec<SocketAddr> = addrs[0..3].to_vec();
    let user_addrs: Vec<SocketAddr> = addrs[3..6].to_vec();
    let provider_addr = addrs[6];
    let system_now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let base = InstantValue {
        epoch_second: i64::try_from(system_now.as_secs()).unwrap(),
        nano: (system_now.subsec_nanos() / 1000) * 1000,
    };
    let advancing = Arc::new(AdvancingClock::new(base));
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let replica_nodes: Vec<ReplicaNode> = (0..3u64)
        .map(|node| ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: ROOT_GROUP.to_vec(),
                node_id: node,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: format!("zone-{node}"),
            peer_endpoint: format!("https://{}", peer_addrs[node as usize]),
            peer_certificate_sha256: peer_leaves[node as usize],
            process_incarnation: processes[node as usize].clone(),
        })
        .collect();
    let root_descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: ROOT_GROUP.to_vec(),
        replica_nodes,
        voter_configs: vec![vec![0, 1, 2]],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: 3,
        capability_set: FEATURES,
    };
    let (command, verified) = build_root_genesis(
        dir,
        root_descriptor.clone(),
        admin_leaf,
        operator_pub,
        operator_pin,
        base,
        crypto.as_ref(),
    );
    verified.require_current(clock.now().unwrap()).unwrap();
    for node in 0..3usize {
        verified
            .require_process(
                &root_descriptor.replica_nodes[node].placement,
                peer_leaves[node],
                &processes[node],
            )
            .unwrap();
    }

    // Three real signed root runtimes with distinct durable RocksDB stores,
    // peer/user TLS leaves and process incarnations.
    let mut starts = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let verified = verified.clone();
        let command = command.clone();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        starts.spawn(async move {
            let boot = start_bootstrap_root_node(
                dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                RootStart::Fresh,
                verified,
                command,
                clock,
                crypto,
            )
            .await
            .unwrap_or_else(|error| panic!("start root voter {node} failed: {error}"));
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = starts.join_next().await {
        boots.push(result.unwrap());
    }
    let genesis_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut genesis_committed = false;
    while !genesis_committed {
        for (_, boot) in boots.iter_mut() {
            match boot.propose_genesis().await {
                Ok(meta_protocol::command::TypedResponse::ControlApplied { .. }) => {
                    genesis_committed = true;
                    break;
                }
                Ok(other) => panic!("unexpected signed root Genesis result: {other:?}"),
                Err(error)
                    if error.to_string()
                        == "root peer listener inactive or not current local leader" => {}
                Err(error) => panic!("signed root Genesis outcome unavailable: {error}"),
            }
        }
        if !genesis_committed {
            assert!(
                tokio::time::Instant::now() < genesis_deadline,
                "signed 3-voter root Genesis proposal deadline"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let committed_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut all_committed = true;
        for (_, boot) in &boots {
            match boot.status().await.unwrap() {
                meta_raft::node::RootBootstrapStatus::Committed(_) => {}
                meta_raft::node::RootBootstrapStatus::Pending => all_committed = false,
            }
        }
        if all_committed {
            break;
        }
        assert!(
            tokio::time::Instant::now() < committed_deadline,
            "all three root voters did not commit Genesis"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut closing = tokio::task::JoinSet::new();
    for (_, boot) in boots {
        closing.spawn(boot.shutdown());
    }
    while let Some(result) = closing.join_next().await {
        result.unwrap().unwrap();
    }
    let mut resumes = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let verified = verified.clone();
        let command = command.clone();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        resumes.spawn(async move {
            let boot = start_bootstrap_root_node(
                dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                RootStart::ResumePending,
                verified,
                command,
                clock,
                crypto,
            )
            .await
            .unwrap();
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = resumes.join_next().await {
        boots.push(result.unwrap());
    }
    let mut ready_tasks = tokio::task::JoinSet::new();
    for (node, mut boot) in boots {
        ready_tasks.spawn(async move {
            boot.await_initial_ready(Duration::from_secs(60))
                .await
                .unwrap();
            let host = boot.into_committed().await.unwrap();
            (node, host)
        });
    }
    let mut hosts: Vec<Option<runtime::RunningHost>> = (0..3).map(|_| None).collect();
    while let Some(result) = ready_tasks.join_next().await {
        let (node, host) = result.unwrap();
        hosts[node] = Some(host);
    }
    let mut groups: Vec<Option<Arc<meta_raft::node::RunningGroup>>> =
        (0..3).map(|_| None).collect();
    for node in 0..3usize {
        groups[node] = hosts[node].as_ref().unwrap().group(ROOT_GROUP);
        assert!(
            groups[node].is_some(),
            "signed root voter {node} owner absent"
        );
    }
    let bootstrap_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    let mut servings: Vec<Option<runtime::RunningUserHost>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        let host = hosts[node].take().unwrap();
        let cfg = root_config_node(
            dir,
            node as u64,
            &storage_names[node],
            peer_addrs[node],
            user_addrs[node],
            provider_addr,
            provider_leaf,
        )
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
        servings[node] = Some(
            host.start_user_listener(ROOT_GROUP, cfg, clock.clone(), crypto.clone())
                .await
                .unwrap(),
        );
    }

    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        user_addrs[bootstrap_leader],
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
    )
    .await;
    // Election may settle on a different voter once all three user listeners
    // are live; bind the provider reverse authority and admin channel to the
    // actual current leader rather than the pre-listener election sample.
    let current_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[current_leader]);
    let mut admin =
        RecoveryControl::new(mtls_channel(dir, user_addrs[current_leader], "admin").await);
    let (root_route, admin_rev) =
        find_root_route_and_admin(&mut admin, &advancing, admin_leaf).await;
    enroll_actor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        provider_leaf,
        5,
        "backup-provider",
        "provider-inc",
        None,
        vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        b"enroll-provider",
    )
    .await;
    let anchor =
        acquire_root_anchor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev).await;
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let root_role_sha = issue_root_role(
        &mut admin,
        &advancing,
        &root_route,
        &anchor,
        authority_expiry,
    )
    .await;
    for node in 0..3u64 {
        let grant = issue_root_grant(
            &mut admin,
            &advancing,
            &root_route,
            &anchor,
            root_role_sha,
            node,
            authority_expiry,
        )
        .await;
        assert_ne!(grant, [0; 32], "empty root voter {node} grant");
    }
    // The enrollment, anchor and role grants above are separate proposals.
    // Select the recovery owner only after all three grants commit. A host
    // sampled before the grants can already be a follower at dispatch.
    let first_leader = recover_on_current_leader(
        &groups,
        &servings,
        &user_addrs,
        &provider,
        admin_leaf,
        clock.clone(),
        "initial-root",
    )
    .await;
    let admin_channel = mtls_channel(dir, user_addrs[first_leader], "admin").await;
    let mut admin = RecoveryControl::new(admin_channel.clone());
    assert!(
        provider.put_calls.load(Ordering::Acquire) >= 2,
        "root backup provider PUT protocol was not exercised"
    );
    assert!(
        provider.reverse_reads.load(Ordering::Acquire) > 0,
        "root backup reverse authority was not exercised"
    );

    // ---- Create source publication scope and seed the exact empty catalog
    // baseline required for Coordinator MarkReady. ----
    let (source_policy, source_rows) = source_policy_fixture(operator_pin);
    let source_policy_sha = source_policy.commitment().unwrap();
    let (source_route, source_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(
            &source_policy,
        )),
        "archive/source",
        [21; 32],
        b"provision-source",
    )
    .await
    .expect("provision source scope");
    let mut source_admin = wire::source_bootstrap_service_client::SourceBootstrapServiceClient::new(
        admin_channel.clone(),
    );
    let catalog_body = role_acceptance_body(
        "META_CATALOG_CONFIG_PROVIDER",
        &format!(
            "META_CATALOG_CONFIG_V17:{}",
            hex(&source_policy.catalog_config_provider.commitment().unwrap())
        ),
    );
    let catalog_sig = pki::sign_operator(dir, &catalog_body);
    let qualification = InstallCatalogConfigQualification {
        scope_policy_sha256: source_policy_sha,
        administrator_certificate_sha256: admin_leaf,
        administrator_enrollment_revision: admin_rev,
        evidence: SignedOriginalReleaseRole {
            signer_key: operator_pub,
            body: catalog_body.clone(),
            signature: catalog_sig.clone().try_into().unwrap(),
        },
    };
    let cat_op = b"catalog-config-qualification".to_vec();
    let cat_deadline = shift(clock.now().unwrap(), 30);
    let cat_digest = catalog_intent_digest(
        &root_route,
        &source_pending.route,
        &cat_op,
        cat_deadline,
        &qualification,
        clock.now().unwrap(),
    );
    let cat_reply = source_admin
        .install_catalog_config_qualification(wire::InstallCatalogConfigQualificationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            operation_id: cat_op,
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(cat_deadline)),
            intent_sha256: cat_digest.to_vec(),
            scope_policy_sha256: source_policy_sha.to_vec(),
            signer_public_key: operator_pub.to_vec(),
            canonical_original_acceptance: catalog_body,
            detached_signature: catalog_sig.to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    match cat_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::CatalogQualification(q)) => {
                assert_eq!(q.policy_sha256, source_policy_sha.to_vec());
            }
            other => panic!("catalog qualification outcome differs: {other:?}"),
        },
        other => panic!("catalog qualification failed: {other:?}"),
    }
    let mut page = SourceBootstrapImportPage {
        pending: source_pending.clone(),
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        ordinal: 0,
        rows: source_rows,
        signer_key: operator_pub,
        signature: [0; 64],
    };
    let page_body = page.canonical_signed_body().unwrap();
    page.signature = pki::sign_operator(dir, &page_body).try_into().unwrap();
    let page_bytes = page.encode().unwrap();
    let page_deadline = shift(clock.now().unwrap(), 30);
    let page_intent = meta_protocol::source::bootstrap::command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: page_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::ImportPage(page.clone()),
    };
    let page_digest = page_intent.digest().unwrap();
    let page_reply = source_admin
        .mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(page_deadline)),
            intent_sha256: page_digest.to_vec(),
            action: Some(wire::source_bootstrap_mutation_request::Action::ImportPage(
                wire::SourceBootstrapImport {
                    signed_canonical_page: page_bytes,
                },
            )),
        })
        .await
        .unwrap()
        .into_inner();
    match page_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Page(_)) => {}
            other => panic!("source page outcome differs: {other:?}"),
        },
        other => panic!("source page import failed: {other:?}"),
    }
    let mut evidence = SourceBootstrapEvidence {
        pending: source_pending.clone(),
        observed_cut: source_pending.created,
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        signer_key: operator_pub,
        signature: [0; 64],
    };
    let evidence_body = evidence.canonical_signed_body().unwrap();
    evidence.signature = pki::sign_operator(dir, &evidence_body).try_into().unwrap();
    let evidence_bytes = evidence.encode().unwrap();
    let complete_deadline = shift(clock.now().unwrap(), 30);
    let complete_intent = meta_protocol::source::bootstrap::command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: complete_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::VerifyComplete(evidence),
    };
    let complete_digest = complete_intent.digest().unwrap();
    let complete_reply = source_admin
        .mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(complete_deadline)),
            intent_sha256: complete_digest.to_vec(),
            action: Some(
                wire::source_bootstrap_mutation_request::Action::VerifyComplete(
                    wire::SourceBootstrapComplete {
                        signed_canonical_evidence: evidence_bytes,
                    },
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    match complete_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Complete(_)) => {}
            other => panic!("source complete outcome differs: {other:?}"),
        },
        other => panic!("source completion failed: {other:?}"),
    }
    let mut active_nonroot = Vec::new();
    stage_scope_recovery(
        &mut admin,
        &advancing,
        &root_route,
        &anchor,
        &[source_pending.route.clone()],
        &source_pending,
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
        "source-scope",
    )
    .await;
    assert_eq!(
        recover_leader, first_leader,
        "root leader changed during source-scope setup"
    );
    active_nonroot.push(source_route.clone());

    // Immutable budget creation semantics: exact replay returns the original
    // receipt; a different operation id for an existing scope conflicts.
    let replay = provision_scope_request(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(
            &source_policy,
        )),
        "archive/source",
        [21; 32],
        b"provision-source",
    )
    .await
    .expect("exact scope replay");
    assert_eq!(
        from_wire_route(replay.provisioned_route.as_ref().unwrap()),
        source_route
    );
    let conflict = provision_scope_request(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(
            &source_policy,
        )),
        "archive/source",
        [21; 32],
        b"provision-source-conflict",
    )
    .await;
    assert_eq!(
        conflict.expect_err("duplicate scope budget provision must conflict"),
        5
    );

    // Bounded invalid scope budget is rejected before proposal; cluster health
    // is proven by the subsequent valid provisions below.
    let invalid_coordinator = provision_scope_request(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::Coordinator(wire::RootCoordinatorScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(0),
            max_retired: Some(1),
            max_credentials: Some(1),
            max_bytes: Some(1024 * 1024),
        }),
        "archive/coordinator-invalid",
        [29; 32],
        b"provision-coordinator-invalid",
    )
    .await;
    assert_eq!(
        invalid_coordinator.expect_err("invalid zero-member budget must be rejected"),
        3
    );
    let impossible_execution = provision_scope_request(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        &advancing,
        wire::provision_root_scope::Policy::ExecutionOwner(wire::RootExecutionOwnerScopePolicy {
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
        }),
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
        wire::provision_root_scope::Policy::ExecutionOwner(wire::RootExecutionOwnerScopePolicy {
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
        }),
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
    let mut journal_admin =
        wire::query_journal_service_client::QueryJournalServiceClient::new(admin_channel.clone());
    let qualify_reply = journal_admin
        .mutate_query_journal(wire::QueryJournalMutationRequest {
            route: Some(wire_route(&execution_pending.route)),
            operation_id: qualify_intent.operation_id().unwrap(),
            absolute_deadline: Some(wire_time(qualify_deadline)),
            intent_sha256: qualify_digest.to_vec(),
            action: Some(
                wire::query_journal_mutation_request::Action::QualifyProvider(
                    wire::JournalQualifyProviderIntent {
                        canonical_original_body: qualify_body,
                    },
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
        other => panic!("unlisted TLS identity coordinator enrollment must be denied: {other:?}"),
    }

    async fn read_enrollment(
        client: &mut CoordClient,
        route: &MetaScopeRoute,
        deadline: InstantValue,
    ) -> wire::CurrentCoordinatorEnrollment {
        let reply = client
            .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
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
    let over_worker = worker_mutate(
        &mut worker_c,
        true,
        &worker_route,
        b"worker-c-register",
        &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_c),
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&over_worker),
        wire::worker_mutation_rejected::Reason::Capacity as i32
    );

    // Stale Worker fence denial.
    let mut stale_worker_fence = fence_a.clone();
    stale_worker_fence.token += 1;
    let stale_renew = worker_mutate(
        &mut worker_a,
        false,
        &worker_route,
        b"worker-a-stale-renew",
        &w_a,
        WorkerAction::Renew {
            expected: stale_worker_fence,
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&stale_renew),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );

    // Coordinator registration quota independent of the already-full Worker budget.
    let coord_b_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-b".into(),
            incarnation: "inc-two".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord_b_reg, None, 60_000);
    let over_coordinator = coord_mutate(
        &mut coord_b,
        &coord_route,
        coord_b_leaf,
        coord_b_rev,
        b"coord-register-b",
        d30(),
        action,
        wire_action,
    )
    .await;
    assert_eq!(
        coord_rejected(over_coordinator),
        wire::coordinator_membership_outcome::Rejection::Capacity as i32
    );
    // Stale/invalid post-retire transitions remain typed rejections; valid
    // renew proves the exhausted Coordinator budget did not poison state.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_coord = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-renew-a",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renewed_coord.lifecycle, 2);

    // Worker retirement tombstone quota: first unregister succeeds, second
    // exceeds max_retired_identities=1 and is rejected without mutation.
    let retired_a = worker_mutate(
        &mut worker_a,
        false,
        &worker_route,
        b"worker-a-unregister",
        &w_a,
        WorkerAction::Unregister {
            expected: fence_a.clone(),
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_member(&retired_a).lease.as_ref().unwrap().lifecycle,
        4
    );
    let over_retired = worker_mutate(
        &mut worker_b,
        false,
        &worker_route,
        b"worker-b-unregister",
        &w_b,
        WorkerAction::Unregister {
            expected: fence_b.clone(),
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&over_retired),
        wire::worker_mutation_rejected::Reason::Capacity as i32
    );

    // Cross-scope isolation: Worker exhaustion does not reduce Coordinator
    // receipt/member accounting; Coordinator exhaustion did not block Workers.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_again = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-renew-after-worker",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renewed_again.lifecycle, 2);

    // ---- ExecutionOwner budget: anchors, exact replay/conflict, stale
    // authorization, bounded lease and out-of-quota rejection. ----
    let main_execution = "budget-exec-main";
    let acquire_main = ExecutionOwnerIntent {
        operation_id: b"anchor-main".to_vec(),
        execution_id: main_execution.into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    let main_receipt = execution_mutate(&mut exec_client, &execution_route, &acquire_main)
        .await
        .expect("acquire main execution anchor");
    let main_anchor = match &main_receipt.outcome {
        Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
            ownership.anchor.clone().expect("main execution anchor")
        }
        other => panic!("main anchor outcome differs: {other:?}"),
    };
    let owner_fence = live_owner_fence(&main_anchor);
    assert_eq!(owner_fence.owner_id, "coordinator-a");
    let replay_receipt = execution_mutate(&mut exec_client, &execution_route, &acquire_main)
        .await
        .expect("exact acquire replay");
    assert_eq!(replay_receipt, main_receipt);
    let mut conflicting = acquire_main.clone();
    conflicting.action = ExecutionAction::AcquireFresh {
        lease_millis: 30_000,
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &conflicting)
            .await
            .expect_err("conflicting anchor intent"),
        4
    );
    let mut stale_owner = fence1.clone();
    stale_owner.generation += 1;
    let stale_yield = ExecutionOwnerIntent {
        operation_id: b"anchor-stale-yield".to_vec(),
        execution_id: String::new(),
        owner: stale_owner,
        absolute_deadline: d30(),
        action: ExecutionAction::YieldOwned,
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &stale_yield)
            .await
            .expect_err("stale coordinator fence"),
        104,
        "stale coordinator fence must fail closed with unavailable PermissionDenied"
    );
    let impossible_lease = ExecutionOwnerIntent {
        operation_id: b"anchor-impossible-lease".to_vec(),
        execution_id: "budget-exec-impossible".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_001,
        },
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &impossible_lease)
            .await
            .expect_err("lease beyond budget"),
        6
    );
    for index in 2..=3u8 {
        let intent = ExecutionOwnerIntent {
            operation_id: format!("anchor-{index}").into_bytes(),
            execution_id: format!("budget-exec-{index}"),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: ExecutionAction::AcquireFresh {
                lease_millis: 60_000,
            },
        };
        let _ = execution_mutate(&mut exec_client, &execution_route, &intent)
            .await
            .unwrap_or_else(|error| panic!("anchor {index} failed: {error}"));
    }
    let over_anchor = ExecutionOwnerIntent {
        operation_id: b"anchor-over-quota".to_vec(),
        execution_id: "budget-exec-over".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &over_anchor)
            .await
            .expect_err("anchor max_anchors quota"),
        6
    );
    let current_main =
        execution_read_ownership(&mut exec_client, &execution_route, main_execution, d30())
            .await
            .expect("read main ownership")
            .expect("main ownership present");
    assert_eq!(current_main.0.fencing_token, main_anchor.fencing_token);
    // Coordination remains usable after execution budget exhaustion.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_after_exec = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-renew-after-exec",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renewed_after_exec.lifecycle, 2);

    // ---- TaskWindow quota/admission semantics. ----
    let scope_fence = TaskWindowScopeFence::from_route(&execution_route).unwrap();
    let stale_identity = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"stale-owner-fence".to_vec(),
        attempt_number: 1,
    };
    let mut bad_owner = owner_fence.clone();
    bad_owner.fencing_token += 1;
    let stale_owner_intent = TaskWindowIntent {
        operation_id: b"tw-stale-owner".to_vec(),
        identity: stale_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Open {
            owner_fence: bad_owner,
            scope_fence: scope_fence.clone(),
            reserved_credits: 1,
            slot_count: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: live_window_manifest("task-window/stale"),
            expected_slots: 1,
            expires_at: shift(clock.now().unwrap(), 60),
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &stale_owner_intent)
            .await
            .err(),
        Some(5)
    );
    let stale_scope_intent = TaskWindowIntent {
        operation_id: b"tw-stale-scope".to_vec(),
        identity: stale_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Open {
            owner_fence: owner_fence.clone(),
            scope_fence: {
                let mut wrong = scope_fence.clone();
                wrong.authority_epoch += 1;
                wrong
            },
            reserved_credits: 1,
            slot_count: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: live_window_manifest("task-window/stale"),
            expected_slots: 1,
            expires_at: shift(clock.now().unwrap(), 60),
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &stale_scope_intent)
            .await
            .err(),
        Some(6)
    );
    assert!(
        live_window_read_optional(&mut task_client, &execution_route, &stale_identity, d30())
            .await
            .unwrap()
            .is_none()
    );

    // Impossible TaskWindow action rejected by strict wire validation before
    // proposal; valid action exceeding execution budget rejects Capacity.
    let impossible_identity = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"impossible-credits".to_vec(),
        attempt_number: 1,
    };
    let impossible_action = live_open_action(
        &execution_route,
        &owner_fence,
        1,
        1,
        1_000_001,
        shift(clock.now().unwrap(), 60),
    );
    let impossible_intent = TaskWindowIntent {
        operation_id: b"tw-impossible-credits".to_vec(),
        identity: impossible_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: impossible_action,
    };
    let status =
        live_window_mutate_status(&mut task_client, &execution_route, &impossible_intent).await;
    assert_eq!(
        status
            .expect_err("invalid task window credits must fail request validation")
            .code(),
        tonic::Code::InvalidArgument
    );
    let over_quota_identity = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"over-budget-credits".to_vec(),
        attempt_number: 1,
    };
    let over_quota_intent = TaskWindowIntent {
        operation_id: b"tw-over-budget-credits".to_vec(),
        identity: over_quota_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            5,
            shift(clock.now().unwrap(), 60),
        ),
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &over_quota_intent)
            .await
            .err(),
        Some(4)
    );
    assert!(live_window_read_optional(
        &mut task_client,
        &execution_route,
        &over_quota_identity,
        d30()
    )
    .await
    .unwrap()
    .is_none());

    // Window A: bounded concurrent reservations against reserved_credits=2.
    let window_a = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-a".to_vec(),
        attempt_number: 1,
    };
    let open_a = TaskWindowIntent {
        operation_id: b"tw-open-a".to_vec(),
        identity: window_a.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            4,
            4,
            2,
            shift(clock.now().unwrap(), 120),
        ),
    };
    let opened_a = live_window_mutate(&mut task_client, &execution_route, &open_a)
        .await
        .expect("open window a");
    assert_eq!(opened_a.state, 1);
    assert_eq!(opened_a.released, Some(false));
    let reserve_intents: Vec<TaskWindowIntent> = (0..4u32)
        .map(|slot| TaskWindowIntent {
            operation_id: format!("tw-reserve-a-{slot}").into_bytes(),
            identity: window_a.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(
                &owner_fence,
                slot,
                TaskWindowSinkContract::ExternalWrites,
                live_attempt_id(slot),
                1,
            ),
        })
        .collect();
    let mut concurrent_clients = Vec::new();
    for _ in 0..4 {
        concurrent_clients.push(TaskWindowClient::new(
            mtls_channel(dir, user_addrs[first_leader], "coord-a").await,
        ));
    }
    let mut reserve_tasks = tokio::task::JoinSet::new();
    for (client, intent) in concurrent_clients.into_iter().zip(reserve_intents.iter()) {
        let route = execution_route.clone();
        let intent = intent.clone();
        reserve_tasks.spawn(async move {
            let mut client = client;
            let result = live_window_mutate(&mut client, &route, &intent).await;
            (intent.operation_id.clone(), result)
        });
    }
    let mut reserved_results = Vec::new();
    while let Some(result) = reserve_tasks.join_next().await {
        reserved_results.push(result.unwrap());
    }
    assert_eq!(reserved_results.len(), 4);
    let mut successful = Vec::new();
    let mut rejected = 0usize;
    for (op, result) in &reserved_results {
        match result {
            Ok(receipt) => {
                assert!(matches!(
                    receipt.outcome,
                    Some(wire::task_window_mutation_receipt::Outcome::Reserved(_))
                ));
                successful.push((op.clone(), receipt.clone()));
            }
            Err(4) => rejected += 1,
            Err(other) => panic!("unexpected concurrent reservation rejection {other} for {op:?}"),
        }
    }
    assert_eq!(
        successful.len(),
        2,
        "exactly reserved_credits=2 concurrent reservations may succeed"
    );
    assert_eq!(
        rejected, 2,
        "remaining concurrent reservations must fail Capacity"
    );
    let observation_a = live_window_read(&mut task_client, &execution_route, &window_a, d30())
        .await
        .expect("read window a");
    assert_eq!(observation_a.slots_reserved, Some(2));
    assert_eq!(observation_a.credits_used, Some(2));
    assert_eq!(observation_a.state, 1);
    let (winning_op, winning_receipt) = &successful[0];
    let winning_intent = reserve_intents
        .iter()
        .find(|intent| &intent.operation_id == winning_op)
        .unwrap();
    let replay_reserve = live_window_mutate(&mut task_client, &execution_route, winning_intent)
        .await
        .expect("exact reserve replay");
    assert_eq!(&replay_reserve, winning_receipt);
    let mut conflict_intent = winning_intent.clone();
    conflict_intent.operation_id = winning_op.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut conflict_intent.action {
        *attempt_id = [0x9a; 16];
    }
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &conflict_intent)
            .await
            .err(),
        Some(3)
    );
    let after_replay = live_window_read(&mut task_client, &execution_route, &window_a, d30())
        .await
        .expect("read after replay");
    assert_eq!(after_replay.slots_reserved, Some(2));
    assert_eq!(after_replay.credits_used, Some(2));
    // Release both reserved attempts; the final cancel closes the window and
    // returns its full task-window quota to the execution budget.
    let reserved_slots: Vec<u32> = successful
        .iter()
        .map(|(_, receipt)| match receipt.outcome.as_ref().unwrap() {
            wire::task_window_mutation_receipt::Outcome::Reserved(r) => r.slot_index.unwrap(),
            _ => unreachable!(),
        })
        .collect();
    for (index, slot) in reserved_slots.iter().enumerate() {
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-a-{slot}").into_bytes(),
            identity: window_a.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: *slot,
                attempt_number: 1,
                attempt_id: live_attempt_id(*slot),
                request_checksum: [0; 32],
                cancel_window: index + 1 == reserved_slots.len(),
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route, &cancel)
            .await
            .expect("cancel reserved window a slot");
        if index + 1 == reserved_slots.len() {
            assert_eq!(receipt.state, 3);
            assert_eq!(receipt.released, Some(true));
            assert_eq!(receipt.credits_used, Some(0));
        }
    }

    // Window B: dispatched PureIdempotent replacement holds superseded credit
    // until exact proven drain settles it (the S27 quota-release bug fix).
    let window_b = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-b".to_vec(),
        attempt_number: 1,
    };
    let open_b = TaskWindowIntent {
        operation_id: b"tw-open-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            2,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &open_b)
        .await
        .expect("open window b");
    let reserve_b = TaskWindowIntent {
        operation_id: b"tw-reserve-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::PureIdempotent,
            [0x71; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &reserve_b)
        .await
        .expect("reserve b");
    let dispatch_b1 = TaskWindowIntent {
        operation_id: b"tw-dispatch-b1".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 1, [0x71; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route, &dispatch_b1)
        .await
        .expect("dispatch b1");
    let replace_b = TaskWindowIntent {
        operation_id: b"tw-replace-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [0x71; 16],
            new_attempt_number: 2,
            new_attempt_id: [0x72; 16],
            credit_cost: 1,
        },
    };
    live_window_mutate(&mut task_client, &execution_route, &replace_b)
        .await
        .expect("replace b");
    let after_replace_b = live_window_read(&mut task_client, &execution_route, &window_b, d30())
        .await
        .expect("read b after replace");
    assert_eq!(after_replace_b.credits_used, Some(2));
    let drain_b1 = TaskWindowIntent {
        operation_id: b"tw-cancel-b1-proven".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x71; 16],
            request_checksum: live_request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    let drained_b1 = live_window_mutate(&mut task_client, &execution_route, &drain_b1)
        .await
        .expect("proven drain superseded dispatched attempt");
    assert_eq!(drained_b1.state, 1);
    assert_eq!(drained_b1.credits_used, Some(1));
    assert!(matches!(
        drained_b1.outcome,
        Some(wire::task_window_mutation_receipt::Outcome::Cancelled(_))
    ));
    let after_drain_b = live_window_read(&mut task_client, &execution_route, &window_b, d30())
        .await
        .expect("read b after drain");
    assert_eq!(after_drain_b.credits_used, Some(1));
    assert_eq!(after_drain_b.slots_reserved, Some(1));
    let dispatch_b2 = TaskWindowIntent {
        operation_id: b"tw-dispatch-b2".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x72; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route, &dispatch_b2)
        .await
        .expect("dispatch b2");
    let complete_b2 = TaskWindowIntent {
        operation_id: b"tw-complete-b2".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_complete_action(
            &window_b,
            &owner_fence,
            0,
            2,
            [0x72; 16],
            TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)],
            TaskWindowDrainState::Drained,
            Some(2),
            Some(live_window_manifest("task-window/b-output")),
        ),
    };
    let completed_b = live_window_mutate(&mut task_client, &execution_route, &complete_b2)
        .await
        .expect("complete b2");
    assert_eq!(completed_b.state, 2);
    assert_eq!(completed_b.released, Some(true));
    assert_eq!(completed_b.credits_used, Some(0));

    // Window/slot/credit max quota rejection matrix.
    let open_window = |id: &str, slots: u32, slot_count: u32, credits: u64| TaskWindowIntent {
        operation_id: format!("tw-open-{id}").into_bytes(),
        identity: TaskWindowIdentity {
            execution_id: main_execution.into(),
            window_id: id.as_bytes().to_vec(),
            attempt_number: 1,
        },
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            slots,
            slot_count,
            credits,
            shift(clock.now().unwrap(), 120),
        ),
    };
    let window_c = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-c".to_vec(),
        attempt_number: 1,
    };
    let window_d = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-d".to_vec(),
        attempt_number: 1,
    };
    live_window_mutate(
        &mut task_client,
        &execution_route,
        &open_window("budget-window-c", 1, 1, 1),
    )
    .await
    .expect("open c");
    live_window_mutate(
        &mut task_client,
        &execution_route,
        &open_window("budget-window-d", 1, 1, 1),
    )
    .await
    .expect("open d");
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route,
            &open_window("budget-window-e", 1, 1, 1)
        )
        .await
        .err(),
        Some(4)
    );
    // Cancel c and d (one reserved attempt each) to release quota.
    for (identity, op) in [(&window_c, "c"), (&window_d, "d")] {
        let reserve = TaskWindowIntent {
            operation_id: format!("tw-reserve-{op}").into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(
                &owner_fence,
                0,
                TaskWindowSinkContract::ExternalWrites,
                if op == "c" { [0x61; 16] } else { [0x62; 16] },
                1,
            ),
        };
        live_window_mutate(&mut task_client, &execution_route, &reserve)
            .await
            .expect("reserve c or d");
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-window-{op}").into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: 0,
                attempt_number: 1,
                attempt_id: if op == "c" { [0x61; 16] } else { [0x62; 16] },
                request_checksum: [0; 32],
                cancel_window: true,
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route, &cancel)
            .await
            .expect("cancel window c or d");
        assert_eq!(receipt.state, 3);
        assert_eq!(receipt.released, Some(true));
    }
    let window_f = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-f".to_vec(),
        attempt_number: 1,
    };
    live_window_mutate(
        &mut task_client,
        &execution_route,
        &open_window("budget-window-f", 4, 4, 2),
    )
    .await
    .expect("open f");
    // Two more attempts would exceed max_task_window_slots=5 (windows=2 fits).
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route,
            &open_window("budget-window-slots", 2, 2, 1)
        )
        .await
        .err(),
        Some(4)
    );
    // One more slot fits but credits 2+3=5 exceed max_task_window_credits=4.
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route,
            &open_window("budget-window-credits", 1, 1, 3)
        )
        .await
        .err(),
        Some(4)
    );
    let reserve_f = TaskWindowIntent {
        operation_id: b"tw-reserve-f".to_vec(),
        identity: window_f.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x63; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &reserve_f)
        .await
        .expect("reserve f");
    let cancel_f = TaskWindowIntent {
        operation_id: b"tw-cancel-window-f".to_vec(),
        identity: window_f.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x63; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    let cancelled_f = live_window_mutate(&mut task_client, &execution_route, &cancel_f)
        .await
        .expect("cancel window f");
    assert_eq!(cancelled_f.state, 3);
    assert_eq!(cancelled_f.released, Some(true));

    // ---- Leader failover with quorum and linear reads. ----
    let failover_window = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"failover-window".to_vec(),
        attempt_number: 1,
    };
    let failover_open = TaskWindowIntent {
        operation_id: b"tw-open-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            1,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &failover_open)
        .await
        .expect("open failover window");
    let failover_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x51; 16],
            1,
        ),
    };
    let failover_reserve_receipt =
        live_window_mutate(&mut task_client, &execution_route, &failover_reserve)
            .await
            .expect("reserve failover window");
    let old_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    groups[old_leader] = None;
    servings[old_leader]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let new_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(
        new_leader, old_leader,
        "stopped root leader was not replaced under quorum"
    );
    provider.set_root_addr(user_addrs[new_leader]);
    let failover_channel = mtls_channel(dir, user_addrs[new_leader], "coord-a").await;
    let mut task_fail = TaskWindowClient::new(failover_channel.clone());
    let mut exec_fail = ExecutionClient::new(failover_channel.clone());
    let mut coord_fail = CoordClient::new(failover_channel.clone());
    let failover_observed =
        live_window_read(&mut task_fail, &execution_route, &failover_window, d30())
            .await
            .expect("linear TaskWindow read on new leader");
    assert_eq!(failover_observed.state, 1);
    assert_eq!(failover_observed.slots_reserved, Some(1));
    assert_eq!(failover_observed.credits_used, Some(1));
    assert_eq!(failover_observed.released, Some(false));
    let failover_anchor =
        execution_read_ownership(&mut exec_fail, &execution_route, main_execution, d30())
            .await
            .expect("linear execution ownership read on new leader")
            .expect("main anchor after failover");
    assert_eq!(failover_anchor.0.fencing_token, main_anchor.fencing_token);
    let failover_enrollment = read_enrollment(&mut coord_fail, &coord_route, d30()).await;
    assert_eq!(
        failover_enrollment.certificate_sha256,
        coord_a_leaf.to_vec()
    );
    // Exact replay/conflict survive the new leader and never double charge.
    let replay_failover = live_window_mutate(&mut task_fail, &execution_route, &failover_reserve)
        .await
        .expect("exact failover reservation replay");
    assert_eq!(replay_failover, failover_reserve_receipt);
    let mut failover_conflict = failover_reserve.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut failover_conflict.action {
        *attempt_id = [0x9b; 16];
    }
    assert_eq!(
        live_window_mutate(&mut task_fail, &execution_route, &failover_conflict)
            .await
            .err(),
        Some(3)
    );
    let cancel_failover = TaskWindowIntent {
        operation_id: b"tw-cancel-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x51; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    let cancelled_failover = live_window_mutate(&mut task_fail, &execution_route, &cancel_failover)
        .await
        .expect("cancel failover window on new leader");
    assert_eq!(cancelled_failover.state, 3);
    assert_eq!(cancelled_failover.released, Some(true));
    // Quota release on the new leader allows opening a replacement window.
    let post_failover_window = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"post-failover-window".to_vec(),
        attempt_number: 1,
    };
    let post_failover_open = TaskWindowIntent {
        operation_id: b"tw-open-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            1,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_fail, &execution_route, &post_failover_open)
        .await
        .expect("open post-failover window with released quota");
    let post_failover_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x52; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_fail, &execution_route, &post_failover_reserve)
        .await
        .expect("reserve post-failover window");
    let post_failover_cancel = TaskWindowIntent {
        operation_id: b"tw-cancel-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x52; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    let cancelled_post =
        live_window_mutate(&mut task_fail, &execution_route, &post_failover_cancel)
            .await
            .expect("cancel post-failover window");
    assert_eq!(cancelled_post.released, Some(true));

    // Minority denial: stop a second voter, leaving 1/3 alive; linear reads
    // and writes must fail closed without serving stale authority.
    let second_stopped = (0..3usize)
        .find(|node| *node != new_leader && groups[*node].is_some())
        .unwrap();
    groups[second_stopped] = None;
    servings[second_stopped]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let minority_read = live_window_read(
        &mut task_fail,
        &execution_route,
        &post_failover_window,
        d30(),
    )
    .await;
    assert!(
        minority_read.is_err(),
        "TaskWindow linear read served without root quorum: {minority_read:?}"
    );
    let minority_exec =
        execution_read_ownership(&mut exec_fail, &execution_route, main_execution, d30()).await;
    assert!(
        minority_exec.is_err(),
        "execution ownership read served without root quorum: {minority_exec:?}"
    );
    let minority_open = live_window_mutate(
        &mut task_fail,
        &execution_route,
        &open_window("minority-window", 1, 1, 1),
    )
    .await;
    assert!(
        minority_open.is_err(),
        "TaskWindow mutation admitted without root quorum: {minority_open:?}"
    );

    // Rejoin both stopped voters through ordinary `serve` authority.
    for node in [old_leader, second_stopped] {
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let (serving, group) = start_existing_serving_node(
            dir,
            node as u64,
            &storage_name,
            peer_addrs[node],
            user_addrs[node],
            provider_addr,
            provider_leaf,
            &process,
            clock.clone(),
            crypto.clone(),
        )
        .await
        .unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let leader_after_rejoin = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.clear_authority_channels();
    provider.set_root_addr(user_addrs[leader_after_rejoin]);
    let rejoin_channel = mtls_channel(dir, user_addrs[leader_after_rejoin], "coord-a").await;
    let mut task_restart = TaskWindowClient::new(rejoin_channel.clone());
    let mut exec_restart = ExecutionClient::new(rejoin_channel.clone());
    let mut coord_restart = CoordClient::new(rejoin_channel.clone());
    let post_rejoin_read = live_window_read(
        &mut task_restart,
        &execution_route,
        &post_failover_window,
        d30(),
    )
    .await
    .expect("linear read after quorum rejoin");
    assert_eq!(post_rejoin_read.state, 3);
    assert_eq!(post_rejoin_read.released, Some(true));
    assert!(
        execution_read_ownership(&mut exec_restart, &execution_route, main_execution, d30())
            .await
            .expect("ownership read after rejoin")
            .is_some()
    );
    let _ = read_enrollment(&mut coord_restart, &coord_route, d30()).await;

    // ---- Restart durability of budget accounting, reservations and the
    // drained superseded-attempt state. ----
    let restart_window = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"restart-window".to_vec(),
        attempt_number: 1,
    };
    let restart_open = TaskWindowIntent {
        operation_id: b"tw-open-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            2,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_open)
        .await
        .expect("open restart window");
    let restart_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::PureIdempotent,
            [0x81; 16],
            1,
        ),
    };
    let restart_reserve_receipt =
        live_window_mutate(&mut task_restart, &execution_route, &restart_reserve)
            .await
            .expect("reserve restart window");
    let restart_dispatch_1 = TaskWindowIntent {
        operation_id: b"tw-dispatch-restart-1".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 1, [0x81; 16]),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_dispatch_1)
        .await
        .expect("dispatch restart attempt 1");
    let restart_replace = TaskWindowIntent {
        operation_id: b"tw-replace-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [0x81; 16],
            new_attempt_number: 2,
            new_attempt_id: [0x82; 16],
            credit_cost: 1,
        },
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_replace)
        .await
        .expect("replace restart attempt");
    let restart_drain_1 = TaskWindowIntent {
        operation_id: b"tw-drain-restart-1".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x81; 16],
            request_checksum: live_request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([0x88; 32]),
        },
    };
    let drained_restart = live_window_mutate(&mut task_restart, &execution_route, &restart_drain_1)
        .await
        .expect("drain superseded restart attempt");
    assert_eq!(drained_restart.credits_used, Some(1));
    let restart_dispatch_2 = TaskWindowIntent {
        operation_id: b"tw-dispatch-restart-2".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x82; 16]),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_dispatch_2)
        .await
        .expect("dispatch restart attempt 2");
    let before_restart =
        live_window_read(&mut task_restart, &execution_route, &restart_window, d30())
            .await
            .expect("read restart window before restart");
    assert_eq!(before_restart.state, 1);
    assert_eq!(before_restart.slots_reserved, Some(1));
    assert_eq!(before_restart.credits_used, Some(1));
    assert_eq!(before_restart.released, Some(false));
    assert_eq!(before_restart.slots.len(), 1);
    assert_eq!(before_restart.slots[0].attempt_number, Some(2));
    assert_eq!(before_restart.slots[0].state, 2);
    assert_eq!(before_restart.slots[0].credit_released, Some(false));

    for node in 0..3usize {
        groups[node] = None;
        if let Some(serving) = servings[node].take() {
            serving.shutdown().await.unwrap();
        }
    }
    let mut restarts = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        let clock = clock.clone();
        let crypto = crypto.clone();
        restarts.spawn(async move {
            let (serving, group) = start_existing_serving_node(
                &dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                clock,
                crypto,
            )
            .await
            .unwrap();
            (node, serving, group)
        });
    }
    while let Some(result) = restarts.join_next().await {
        let (node, serving, group) = result.unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let restarted_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.clear_authority_channels();
    provider.set_root_addr(user_addrs[restarted_leader]);
    let restart_channel = mtls_channel(dir, user_addrs[restarted_leader], "coord-a").await;
    let mut task_after = TaskWindowClient::new(restart_channel.clone());
    let mut exec_after = ExecutionClient::new(restart_channel.clone());
    let mut coord_after = CoordClient::new(restart_channel.clone());
    let after_restart = live_window_read(&mut task_after, &execution_route, &restart_window, d30())
        .await
        .expect("read restart window after full restart");
    assert_eq!(after_restart.state, 1);
    assert_eq!(after_restart.slots_reserved, Some(1));
    assert_eq!(after_restart.credits_used, Some(1));
    assert_eq!(after_restart.released, Some(false));
    assert_eq!(after_restart.slots.len(), 1);
    assert_eq!(after_restart.slots[0].attempt_number, Some(2));
    assert_eq!(after_restart.slots[0].state, 2);
    assert_eq!(after_restart.slots[0].credit_released, Some(false));
    let after_main =
        execution_read_ownership(&mut exec_after, &execution_route, main_execution, d30())
            .await
            .expect("read execution ownership after restart")
            .expect("anchor survives restart");
    assert_eq!(after_main.0.fencing_token, main_anchor.fencing_token);
    let after_enrollment = read_enrollment(&mut coord_after, &coord_route, d30()).await;
    assert_eq!(after_enrollment.certificate_sha256, coord_a_leaf.to_vec());
    // Exact original receipt replay and conflict survive full restart.
    let replay_after_restart =
        live_window_mutate(&mut task_after, &execution_route, &restart_reserve)
            .await
            .expect("exact reserve replay after restart");
    assert_eq!(replay_after_restart, restart_reserve_receipt);
    let mut conflict_after_restart = restart_reserve.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut conflict_after_restart.action {
        *attempt_id = [0x9c; 16];
    }
    assert_eq!(
        live_window_mutate(&mut task_after, &execution_route, &conflict_after_restart)
            .await
            .err(),
        Some(3)
    );
    // Persisted scope quotas remain exhausted after restart (no reset of
    // Coordinator member, Worker member/retired or ExecutionOwner anchor
    // occupancy).
    let mut coord_b_after =
        CoordClient::new(mtls_channel(dir, user_addrs[restarted_leader], "coord-b").await);
    let (action, wire_action) = coord_register(
        CoordinatorRegistration {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator-b".into(),
                incarnation: "inc-two".into(),
            },
            host: "coordinator.example".into(),
            http_port: 8080,
            capabilities: None,
        },
        None,
        60_000,
    );
    let over_coord_after = coord_mutate(
        &mut coord_b_after,
        &coord_route,
        coord_b_leaf,
        coord_b_rev,
        b"coord-register-b-after-restart",
        d30(),
        action,
        wire_action,
    )
    .await;
    assert_eq!(
        coord_rejected(over_coord_after),
        wire::coordinator_membership_outcome::Rejection::Capacity as i32
    );
    let mut worker_c_after =
        WorkerClient::new(mtls_channel(dir, user_addrs[restarted_leader], "worker-c").await);
    let over_worker_after = worker_mutate(
        &mut worker_c_after,
        true,
        &worker_route,
        b"worker-c-register-after-restart",
        &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_c),
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&over_worker_after),
        wire::worker_mutation_rejected::Reason::Capacity as i32
    );
    let over_anchor_after = ExecutionOwnerIntent {
        operation_id: b"anchor-after-restart-over".to_vec(),
        execution_id: "budget-exec-after-restart-over".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    assert_eq!(
        execution_mutate(&mut exec_after, &execution_route, &over_anchor_after)
            .await
            .expect_err("persisted anchor quota"),
        6
    );
    // Complete the replacement attempt after restart: persisted superseded
    // custody and window quota accounting release exactly.
    let restart_complete = TaskWindowIntent {
        operation_id: b"tw-complete-restart-2".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_complete_action(
            &restart_window,
            &owner_fence,
            0,
            2,
            [0x82; 16],
            TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)],
            TaskWindowDrainState::Drained,
            Some(2),
            Some(live_window_manifest("task-window/restart-output")),
        ),
    };
    let completed_restart =
        live_window_mutate(&mut task_after, &execution_route, &restart_complete)
            .await
            .expect("complete restart replacement after restart");
    assert_eq!(completed_restart.state, 2);
    assert_eq!(completed_restart.released, Some(true));
    assert_eq!(completed_restart.credits_used, Some(0));
    let after_complete =
        live_window_read(&mut task_after, &execution_route, &restart_window, d30())
            .await
            .expect("read completed restart window");
    assert_eq!(after_complete.released, Some(true));
    // Full quota is free: two fresh windows both fit within max_task_windows=2.
    let post_one = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"post-restart-one".to_vec(),
        attempt_number: 1,
    };
    let post_two = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"post-restart-two".to_vec(),
        attempt_number: 1,
    };
    for identity in [&post_one, &post_two] {
        let open = TaskWindowIntent {
            operation_id: format!("tw-open-{}", String::from_utf8_lossy(&identity.window_id))
                .into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_open_action(
                &execution_route,
                &owner_fence,
                1,
                1,
                1,
                shift(clock.now().unwrap(), 120),
            ),
        };
        live_window_mutate(&mut task_after, &execution_route, &open)
            .await
            .expect("open post-restart window within released quota");
    }
    for (identity, attempt) in [(&post_one, [0x91; 16]), (&post_two, [0x92; 16])] {
        let reserve = TaskWindowIntent {
            operation_id: format!(
                "tw-reserve-{}",
                String::from_utf8_lossy(&identity.window_id)
            )
            .into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(
                &owner_fence,
                0,
                TaskWindowSinkContract::ExternalWrites,
                attempt,
                1,
            ),
        };
        live_window_mutate(&mut task_after, &execution_route, &reserve)
            .await
            .expect("reserve post-restart window");
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-{}", String::from_utf8_lossy(&identity.window_id))
                .into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: 0,
                attempt_number: 1,
                attempt_id: attempt,
                request_checksum: [0; 32],
                cancel_window: true,
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let cancelled = live_window_mutate(&mut task_after, &execution_route, &cancel)
            .await
            .expect("cancel post-restart window");
        assert_eq!(cancelled.released, Some(true));
    }

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}
