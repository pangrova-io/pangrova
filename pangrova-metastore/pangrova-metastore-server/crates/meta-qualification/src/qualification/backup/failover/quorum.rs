use super::*;

pub(super) async fn run() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-three-voter-root-backup-qual-{}-{}",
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

    // Three real signed 3-voter root hosts, each with its own durable
    // RocksDB store, TLS leaf and process incarnation.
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

    // Signed pending recovery of the same three durable stores: stop every
    // Fresh owner, then reopen explicitly with the original signed enrollment.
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

    let mut settings = Vec::new();
    let mut servings: Vec<Option<runtime::RunningUserHost>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        let host = hosts[node].take().unwrap();
        let mut validated = root_config_node(
            dir,
            node as u64,
            &storage_names[node],
            peer_addrs[node],
            user_addrs[node],
            provider_addr,
            provider_leaf,
        )
        .validate()
        .unwrap();
        let cfg = validated.take_user_listener().unwrap();
        settings.push(
            meta_server::qualification_support::QualificationPeerHost::from_validated(validated)
                .unwrap(),
        );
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

    // First capture reaches durable provider ACKs for both exact slots, then
    // the provider rejects content Verify. State remains the exact
    // Acknowledged content attempt with both immutable objects in custody.
    counters
        .fail_next_content_verify
        .store(true, Ordering::Release);
    let failed = servings[first_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await;
    assert!(
        failed.is_err(),
        "simulated provider Verify outage was ignored"
    );
    assert!(
        !counters.fail_next_content_verify.load(Ordering::Acquire),
        "content verify failure injection was not exercised"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "manifest and content were not both PUT before outage"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "manifest and content were not both admitted before outage"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "manifest verify and failed content verify were not each attempted once"
    );
    assert_eq!(counters.objects.lock().unwrap().len(), 2);
    let reverse_before_failover = counters.reverse_reads.load(Ordering::Acquire);
    assert!(
        reverse_before_failover >= 4,
        "actual reverse authority protocol was not exercised"
    );
    let stored_before_failover: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    assert_eq!(stored_before_failover.len(), 2);

    // Leader outage: quorum 2/3 elects a new leader and must expose the
    // durable active capture; the provider reconnects to the new leader.
    let old_leader = first_leader;
    let old_serving = servings[old_leader].take().unwrap();
    groups[old_leader] = None;
    old_serving.shutdown().await.unwrap();
    let new_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(new_leader, old_leader, "stopped leader was not replaced");
    provider.set_root_addr(user_addrs[new_leader]);
    let failed_actor =
        RecoveryControl::new(mtls_channel(dir, user_addrs[new_leader], "admin").await)
            .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
                route: Some(wire_route(&root_route)),
                absolute_deadline: Some(wire_deadline(&advancing, 10)),
            })
            .await
            .unwrap()
            .into_inner();
    assert!(
        matches!(
            failed_actor.result,
            Some(wire::read_root_recovery_actor_response::Result::Actor(_))
        ),
        "quorum 2/3 could not serve root authority after leader failover"
    );

    // Rejoin the stopped voter through ordinary `serve` authority, then wait
    // until the current leader observes the durable active capture.
    let (rejoined_serving, rejoined_group) = start_existing_serving_node(
        dir,
        old_leader as u64,
        &storage_names[old_leader],
        peer_addrs[old_leader],
        user_addrs[old_leader],
        provider_addr,
        provider_leaf,
        &processes[old_leader],
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    servings[old_leader] = Some(rejoined_serving);
    groups[old_leader] = Some(rejoined_group);
    let current_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[current_leader]);
    let active = wait_group_status(
        groups[current_leader].as_ref().expect("live root leader"),
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Active(_)),
        "active capture visible on root leader",
    )
    .await;

    // Resume capture on the current leader: the verified manifest is reused
    // and both provider objects are read again, never PUT/admitted again; the
    // acknowledged content slot is verified once; release collects all three
    // voter proofs.
    let resumed = servings[current_leader]
        .as_ref()
        .expect("current leader serving")
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert!(
        resumed.released_at.index > 0,
        "3-voter resume did not complete root recovery release"
    );
    assert!(
        resumed.floor_hydration.unwrap(),
        "3-voter release did not hydrate the released floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "resumed capture re-PUT an already acknowledged object"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "resumed capture repeated provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        3,
        "resumed capture did not verify acknowledged and new slots exactly once"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) >= 5,
        "all-voter release did not read back provider objects"
    );
    assert!(
        counters.authorized_read_calls.load(Ordering::Acquire) >= 5,
        "all-voter provider reads bypassed reverse root authority"
    );
    assert!(
        counters.reverse_reads.load(Ordering::Acquire) > reverse_before_failover,
        "provider reverse authority was not exercised after failover"
    );
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(
            stored.len(),
            2,
            "resumed capture did not retain manifest plus content"
        );
        for (key, sha, bytes) in &stored_before_failover {
            let original = stored
                .get(key)
                .expect("original manifest object lost across failover");
            assert_eq!(original.content_sha256, *sha);
            assert_eq!(original.bytes, *bytes);
        }
    }
    let released_at = resumed.released_at;
    let released_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    wait_group_status(
        groups[released_leader].as_ref().expect("live root leader"),
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released state visible on root leader",
    )
    .await;

    let RootBackupRecoveryStatus::Active(plan) = active else {
        unreachable!("active capture was verified before release")
    };
    let leader = groups[released_leader].as_ref().unwrap();
    let follower = groups[(released_leader + 1) % groups.len()]
        .as_ref()
        .unwrap();
    Box::pin(snapshot::transfer(
        dir,
        &settings[released_leader],
        leader,
        follower,
        &plan,
        &counters,
        released_at,
    ))
    .await;

    // Full three-voter process restart through ordinary serve authority must
    // consume the released state idempotently with no provider PUT/admit/verify.
    for node in 0..3usize {
        groups[node] = None;
    }
    for node in 0..3usize {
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
    provider.set_root_addr(user_addrs[restarted_leader]);
    let repeated = servings[restarted_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert_eq!(repeated.released_at, released_at);
    repeated.floor_hydration.unwrap();
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "released 3-voter restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "released 3-voter restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        3,
        "released 3-voter restart replayed provider verification"
    );

    // Insufficient quorum: only one voter remains. Backup status reads and
    // recovery advancement must fail closed without a current root quorum.
    let keep = restarted_leader;
    for node in 0..3usize {
        if node != keep {
            groups[node] = None;
            if let Some(serving) = servings[node].take() {
                serving.shutdown().await.unwrap();
            }
        }
    }
    let lone_group = groups[keep].clone().unwrap();
    let now = clock.now().unwrap();
    let denied_status = lone_group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await;
    assert!(
        denied_status.is_err(),
        "root backup status was served without an actual root quorum"
    );
    let mut lone_admin = RecoveryControl::new(mtls_channel(dir, user_addrs[keep], "admin").await);
    let actor_reply = lone_admin
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(wire_route(&root_route)),
            absolute_deadline: Some(wire_deadline(&advancing, 2)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(
            actor_reply.result,
            Some(wire::read_root_recovery_actor_response::Result::Unavailable(_))
        ),
        "root authority read succeeded without quorum"
    );
    drop(lone_admin);
    let lone_serving = servings[keep].as_ref().unwrap();
    let now = clock.now().unwrap();
    let denied_recovery = lone_serving
        .run_root_recovery(
            ReadDeadline::start_recovery(now, shift(now, 3), Duration::from_secs(3)).unwrap(),
        )
        .await;
    assert!(
        denied_recovery.is_err(),
        "root recovery proceeded without an actual root quorum"
    );
    drop(lone_group);
    groups[keep] = None;
    servings[keep].take().unwrap().shutdown().await.unwrap();

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}
