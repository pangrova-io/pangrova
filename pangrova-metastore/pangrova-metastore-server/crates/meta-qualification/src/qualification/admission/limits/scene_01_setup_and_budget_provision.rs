{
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
            match meta_server::qualification_support::propose_genesis(boot).await {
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
    let initial_recovery = recover_on_current_leader(
        &groups,
        &servings,
        &user_addrs,
        &provider,
        admin_leaf,
        clock.clone(),
        "initial-root",
    );
    let first_leader = match scenario {
        Scenario::Admissions => initial_recovery.await,
        Scenario::PeerRecovery => Box::pin(peer_recovery::observe(
            &provider,
            &groups,
            &user_addrs,
            peer_recovery::Phase::Initial,
            initial_recovery,
        ))
        .await,
    };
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
    let mut source_admin =
        wire::source_bootstrap_service_client::SourceBootstrapServiceClient::new(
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
    let source_recovery = recover_on_current_leader(
        &groups,
        &servings,
        &user_addrs,
        &provider,
        admin_leaf,
        clock.clone(),
        "source-scope",
    );
    let recover_leader = match scenario {
        Scenario::Admissions => source_recovery.await,
        Scenario::PeerRecovery => Box::pin(peer_recovery::observe(
            &provider,
            &groups,
            &user_addrs,
            peer_recovery::Phase::Source,
            source_recovery,
        ))
        .await,
    };
    assert_eq!(
        recover_leader, first_leader,
        "root leader changed during source-scope setup"
    );
    if scenario == Scenario::PeerRecovery {
        drop(groups);
        for serving in servings.into_iter().flatten() {
            serving.shutdown().await.unwrap();
        }
        provider_stop.send(()).unwrap();
        drop(provider);
        provider_task.await.unwrap();
        return;
    }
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
    include!("scene_02_scope_provisioning.rs");
}
