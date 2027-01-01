{
    use meta_protocol::receipt::archive::transfer::{ProviderDispatch, SlotPhase};
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-three-voter-root-before-ack-qual-{}-{}",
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
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    let storage_names = vec!["node-0", "node-1", "node-2"];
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
            failure_domain: format!("zone-root-{node}"),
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

    // Three real signed 3-voter root hosts over distinct durable RocksDB
    // stores, TLS leaves and process incarnations.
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
    let genesis_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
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
    let committed_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let mut all_committed = true;
        for (_, boot) in &boots {
            match boot.status().await.unwrap() {
                meta_raft::node::RootBootstrapStatus::Committed(_) => {}
                meta_raft::node::RootBootstrapStatus::Pending => all_committed = false,
            }
            assert!(
                !boot.is_ready().await.unwrap(),
                "root Ready committed before all committed Genesis was observed"
            );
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

    // Signed pending recovery of the same three durable stores.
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
            boot.await_initial_ready(Duration::from_secs(45))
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
    let mut groups: Vec<Option<Arc<RunningGroup>>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        groups[node] = hosts[node].as_ref().unwrap().group(ROOT_GROUP);
        assert!(
            groups[node].is_some(),
            "signed root voter {node} owner absent"
        );
    }
    let first_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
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
    let counters = ProviderCounters::default();
    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        user_addrs[first_leader],
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;
    let mut admin =
        RecoveryControl::new(mtls_channel(dir, user_addrs[first_leader], "admin").await);
    let (root_route, admin_rev) =
        find_root_route_and_admin(&mut admin, &advancing, admin_leaf).await;
    enroll_provider(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        provider_leaf,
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
        let grant_sha = issue_root_grant(
            &mut admin,
            &advancing,
            &root_route,
            &anchor,
            root_role_sha,
            node,
            authority_expiry,
        )
        .await;
        assert_ne!(grant_sha, [0; 32], "empty voter {node} grant record");
    }
    drop(admin);

    // Phase 1: capture completes and Begin commits, then provider preflight
    // fails before any START/PUT/ACK. The immutable artifact is node-local to
    // the old leader only.
    assert_eq!(counters.preflight_calls.load(Ordering::Acquire), 0);
    counters.fail_preflight_at.store(3, Ordering::Release);
    let old_leader = first_leader;
    let failed = servings[old_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await;
    assert!(
        failed.is_err(),
        "simulated post-Begin preflight outage was ignored"
    );
    assert_eq!(counters.preflight_calls.load(Ordering::Acquire), 3);
    assert_eq!(
        counters.connections.load(Ordering::Acquire),
        1,
        "three administrator preflights must share one mutual TLS connection"
    );
    assert_eq!(counters.put_calls.load(Ordering::Acquire), 0);
    assert_eq!(counters.admits.load(Ordering::Acquire), 0);
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), 0);
    let now = clock.now().unwrap();
    let active = groups[old_leader]
        .as_ref()
        .unwrap()
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await
        .unwrap();
    let plan = match active {
        RootBackupRecoveryStatus::Active(plan) => plan,
        _ => panic!("post-Begin preflight failure did not leave an active durable capture"),
    };
    assert_eq!(
        plan.sequence(),
        1,
        "initial capture did not reserve its first sequence"
    );
    assert!(matches!(
        plan.active().unwrap().manifest.phase,
        SlotPhase::Reserved
    ));
    assert!(matches!(
        plan.active().unwrap().content.phase,
        SlotPhase::Reserved
    ));
    let first_artifact = snapshot_artifact_path(
        dir,
        &storage_names[old_leader],
        &plan.capture().manifest_sha256,
    );
    assert!(
        first_artifact.is_file(),
        "old leader did not retain the exact captured artifact"
    );
    let original_artifact = fs::read(&first_artifact).unwrap();
    assert!(!original_artifact.is_empty());

    // Corrupt and partial node-local artifacts must fail closed: neither
    // abandon nor a new provider dispatch may occur.
    counters.fail_preflight_at.store(0, Ordering::Release);
    let mut corrupted = original_artifact.clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0x5a;
    for bad in [
        corrupted,
        original_artifact[..original_artifact.len() / 2].to_vec(),
    ] {
        fs::write(&first_artifact, &bad).unwrap();
        let denied = servings[old_leader]
            .as_ref()
            .unwrap()
            .run_root_recovery(recovery_deadline(clock.as_ref()))
            .await;
        assert!(
            denied.is_err(),
            "corrupt or partial local capture artifact was accepted"
        );
        assert_eq!(
            counters.preflight_calls.load(Ordering::Acquire),
            3,
            "corrupt capture dispatched new provider work"
        );
        assert_eq!(counters.put_calls.load(Ordering::Acquire), 0);
        assert_eq!(counters.admits.load(Ordering::Acquire), 0);
        assert_eq!(counters.verify_calls.load(Ordering::Acquire), 0);
        let status = groups[old_leader]
            .as_ref()
            .unwrap()
            .root_backup_recovery_status(
                admin_leaf,
                clock.clone(),
                ReadDeadline::start(clock.now().unwrap(), shift(clock.now().unwrap(), 2))
                    .unwrap(),
            )
            .await
            .unwrap();
        match status {
            RootBackupRecoveryStatus::Active(actual) => {
                assert_eq!(
                    actual.sequence(),
                    1,
                    "corrupt artifact abandoned the active attempt"
                );
                assert_eq!(
                    actual.capture().manifest_sha256,
                    plan.capture().manifest_sha256
                );
            }
            _ => panic!("corrupt artifact changed the selected active attempt"),
        }
    }
    fs::write(&first_artifact, &original_artifact).unwrap();
    include!("failover_recapture.rs");
}
