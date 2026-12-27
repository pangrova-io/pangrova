use super::*;

pub(super) async fn run() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-root-backup-completed-qual-{}-{}",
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
    let root_peer_leaf = pki::issue_cert(dir, "peer-0");
    let _root_user_leaf = pki::issue_cert(dir, "user-0");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();

    let addrs = reserve_addrs(3);
    let (root_peer, root_user, provider_addr) = (addrs[0], addrs[1], addrs[2]);
    let system_now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let base = InstantValue {
        epoch_second: i64::try_from(system_now.as_secs()).unwrap(),
        nano: (system_now.subsec_nanos() / 1000) * 1000,
    };
    let advancing = Arc::new(AdvancingClock::new(base));
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let root_placement = GroupPlacementIdentity {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: ROOT_GROUP.to_vec(),
        node_id: 0,
        storage_generation: 1,
    };
    let root_descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: ROOT_GROUP.to_vec(),
        replica_nodes: vec![ReplicaNode {
            placement: root_placement.clone(),
            voter: true,
            failure_domain: "zone-root".into(),
            peer_endpoint: format!("https://{root_peer}"),
            peer_certificate_sha256: root_peer_leaf,
            process_incarnation: b"root-proc".to_vec(),
        }],
        voter_configs: vec![vec![0]],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: 1,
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
    verified
        .require_process(&root_placement, root_peer_leaf, b"root-proc")
        .unwrap();
    private(&dir.join("node-root"));
    let validated = root_config(dir, root_peer, root_user, provider_addr, provider_leaf)
        .validate()
        .unwrap();
    let mut boot = runtime::start_root(
        validated,
        RootStart::Fresh,
        verified,
        command,
        b"root-proc",
        Arc::new(LocalRootAuthority::new(clock.clone())),
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    boot.await_initial_ready(Duration::from_secs(30))
        .await
        .unwrap();
    let host = boot.into_committed().await.unwrap();
    let group = host.group(ROOT_GROUP).unwrap();
    let user_cfg = root_config(dir, root_peer, root_user, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(ROOT_GROUP, user_cfg, clock.clone(), crypto.clone())
        .await
        .unwrap();

    let counters = ProviderCounters::default();
    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        root_user,
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;

    let mut admin = RecoveryControl::new(mtls_channel(dir, root_user, "admin").await);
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
    let grant_sha = issue_root_grant(
        &mut admin,
        &advancing,
        &root_route,
        &anchor,
        root_role_sha,
        0,
        authority_expiry,
    )
    .await;
    assert_ne!(grant_sha, [0; 32]);
    drop(admin);

    // Fail the immutable provider retention read during post-Finish release
    // qualification so the durable backup stops in Completed state.
    counters
        .fail_next_retention_read
        .store(true, Ordering::Release);
    let failed = status::recover(&serving, clock.as_ref(), &["Idle", "Idle", "Completed"]).await;
    assert!(
        failed.is_err(),
        "simulated post-Finish retention read outage was ignored"
    );
    assert!(
        !counters.fail_next_retention_read.load(Ordering::Acquire),
        "retention read failure injection was not exercised"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "capture did not PUT exactly the manifest and content slots"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "capture did not admit exactly the manifest and content slots"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "capture did not verify both slots once before release"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) >= 4,
        "provider was not read for Finish proof and release qualification"
    );
    let read_before_restart = counters.read_calls.load(Ordering::Acquire);
    let authorized_before_restart = counters.authorized_read_calls.load(Ordering::Acquire);
    assert!(
        authorized_before_restart >= 4,
        "provider reads were not authorized through the root backup authority"
    );
    let stored_before_restart: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    assert_eq!(stored_before_restart.len(), 2);
    let now = clock.now().unwrap();
    let status = group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 5)).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(status, RootBackupRecoveryStatus::Completed { .. }),
        "capture did not stop in durable Completed state"
    );
    let now = clock.now().unwrap();
    assert!(
        !group
            .hydrate_current_recovery_floor(ReadDeadline::start(now, shift(now, 5)).unwrap())
            .await
            .unwrap(),
        "Completed backup advanced a floor before retention release"
    );
    drop(group);
    serving.shutdown().await.unwrap();
    drop(provider);

    // Restart the same root process on its permanent durable store while the
    // completed backup has not yet released retention.
    let (resumed_serving, resumed_group) = start_existing_serving_node(
        dir,
        0,
        "node-root",
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        b"root-proc",
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    let now = clock.now().unwrap();
    let status = resumed_group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 5)).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(status, RootBackupRecoveryStatus::Completed { .. }),
        "ordinary restart lost the durable Completed backup state"
    );
    assert!(
        !resumed_group
            .hydrate_current_recovery_floor(ReadDeadline::start(now, shift(now, 5)).unwrap())
            .await
            .unwrap(),
        "Completed restart hydrated an unsafe floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "Completed restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "Completed restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "Completed restart replayed provider verification"
    );
    assert_eq!(
        counters.read_calls.load(Ordering::Acquire),
        read_before_restart,
        "Completed restart performed provider read before recovery dispatch"
    );

    status::reject_provider(&resumed_serving, clock.as_ref(), provider_leaf, &counters).await;
    let resumed = status::recover(&resumed_serving, clock.as_ref(), &["Completed"])
        .await
        .unwrap();
    assert!(
        resumed.released_at.index > 0,
        "Completed restart did not release retention"
    );
    assert!(
        resumed.floor_hydration.unwrap(),
        "Completed resume did not hydrate the released floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "Completed resume re-PUT a known provider object"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "Completed resume repeated provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "Completed resume repeated provider verification"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) > read_before_restart,
        "Completed resume did not re-read the provider manifest for release"
    );
    assert!(
        counters.authorized_read_calls.load(Ordering::Acquire) > authorized_before_restart,
        "Completed resume provider reads were not reauthorized"
    );
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(
            stored.len(),
            2,
            "Completed resume changed provider object count"
        );
        for (key, sha, bytes) in &stored_before_restart {
            let original = stored
                .get(key)
                .expect("original provider object lost across restart");
            assert_eq!(original.content_sha256, *sha);
            assert_eq!(original.bytes, *bytes);
        }
    }
    let released_at = resumed.released_at;
    wait_group_status(
        &resumed_group,
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released after completed restart",
    )
    .await;
    drop(resumed_group);
    resumed_serving.shutdown().await.unwrap();

    // A further restart consumes the released state idempotently with no new
    // provider PUT/admission/verification and rehydrates the proven floor.
    let (mut final_serving, final_group) = start_existing_serving_node(
        dir,
        0,
        "node-root",
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        b"root-proc",
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    let repeated = status::recover(&final_serving, clock.as_ref(), &["Released", "Released"])
        .await
        .unwrap();
    assert_eq!(repeated.released_at, released_at);
    let now = clock.now().unwrap();
    wait_group_status(
        &final_group,
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released idempotence across restart",
    )
    .await;
    assert!(
        !final_group
            .hydrate_current_recovery_floor(ReadDeadline::start(now, shift(now, 5)).unwrap())
            .await
            .is_err(),
        "released restart floor hydration failed"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "released restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "released restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "released restart replayed provider verification"
    );
    final_serving.start_floor_maintenance().unwrap();
    assert!(
        final_serving.user_running(),
        "maintenance host is not serving"
    );
    drop(final_group);
    final_serving.shutdown().await.unwrap();

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
}
