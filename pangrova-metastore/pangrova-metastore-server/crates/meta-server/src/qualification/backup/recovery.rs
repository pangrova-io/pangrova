use super::*;

#[test]
fn actual_root_backup_provider_reverse_authority_and_restart_recovery() {
    run_qualification(
        "meta-root-backup-recovery-qualification",
        actual_root_backup_provider_reverse_authority_and_restart_recovery_inner,
    );
}

async fn actual_root_backup_provider_reverse_authority_and_restart_recovery_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-root-backup-recovery-qual-{}-{}",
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
    assert_eq!(pem_leaf(&dir.join("admin.pem")), admin_leaf);
    assert_eq!(pem_leaf(&dir.join("provider.pem")), provider_leaf);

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
    let body = RootGenesisBody {
        operator_signer_sha256: operator_pin,
        group: root_descriptor.clone(),
        admin: RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: CLUSTER.to_vec(),
            certificate_sha256: admin_leaf,
            role: RootActorRole::Administrator,
            logical_id: "admin".into(),
            process_incarnation: "admin-inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        },
        directory_budget: DirectoryBudget {
            max_groups: 8,
            max_scopes: 8,
            max_transfers: 1,
            max_actors: 32,
            max_bytes: 8 * 1024 * 1024,
            groups: 0,
            scopes: 0,
            transfers: 0,
            actors: 0,
            bytes: 0,
            reserved_group_bytes: 0,
        },
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 32,
            max_bytes: 1024 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: 2048,
        max_group_bytes: 64 * 1024 * 1024,
        unreleased_max_log_entries: 512,
        unreleased_max_log_bytes: 512 * 1024 * 1024,
        clock: base,
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            key_prefix: "archive/root".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60_000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let command = RootGenesisCommand::from_body(&body).unwrap();
    let root_manifest = RootBootstrapManifest {
        descriptor: root_descriptor.clone(),
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(base, -2),
        expires_at: shift(base, 300),
    };
    let manifest_body = root_manifest.canonical_bytes().unwrap();
    let mut signed_manifest = manifest_body.clone();
    signed_manifest.extend(pki::sign_operator(dir, &manifest_body));
    let verified = Arc::new(
        VerifiedRootBootstrap::verify(
            &signed_manifest,
            &operator_pub,
            operator_pin,
            crypto.as_ref(),
            base,
        )
        .unwrap(),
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
    let user_cfg = root_config(dir, root_peer, root_user, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(ROOT_GROUP, user_cfg, clock.clone(), crypto.clone())
        .await
        .unwrap();

    let counters = ProviderCounters {
        check_admission: true,
        ..Default::default()
    };
    let (_provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        root_user,
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;

    let admin_channel = mtls_channel(dir, root_user, "admin").await;
    let mut admin =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            admin_channel.clone(),
        );
    let deadline = |secs: i64| wire_time(shift(clock.now().unwrap(), secs));
    let (root_route, admin_rev) = {
        let mut found = None;
        for revision in 1..=32u64 {
            let candidate = MetaScopeRoute {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: ROOT_GROUP.to_vec(),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: revision,
                authority_epoch: 1,
            };
            let reply = admin
                .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
                    route: Some(wire_route(&candidate)),
                    absolute_deadline: Some(deadline(20)),
                })
                .await
                .unwrap()
                .into_inner();
            if let Some(wire::read_root_recovery_actor_response::Result::Actor(a)) = reply.result {
                assert_eq!(a.certificate_sha256, admin_leaf.to_vec());
                found = Some((candidate, a.enrollment_revision.unwrap()));
                break;
            }
        }
        found.expect("actual root directory route revision")
    };
    async fn mutate_root(
        client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
            Channel,
        >,
        request: wire::RootRecoveryMutationRequest,
    ) -> wire::root_recovery_mutation_response::Result {
        client
            .mutate_root_recovery(request)
            .await
            .unwrap()
            .into_inner()
            .result
            .expect("root recovery response result")
    }
    let enroll = |cert: [u8; 32],
                  role: i32,
                  logical_id: &str,
                  process_incarnation: &str,
                  scopes: Vec<Vec<u8>>,
                  op: &[u8],
                  admin_rev: u64| wire::RootRecoveryMutationRequest {
        route: Some(wire_route(&root_route)),
        operation_id: Some(op.to_vec()),
        absolute_deadline: Some(deadline(30)),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(
            wire::RootEnrollActor {
                certificate_sha256: cert.to_vec(),
                role,
                logical_id: logical_id.into(),
                process_incarnation: process_incarnation.into(),
                worker_admission_domain_id: None,
                allowed_scope_ids: scopes,
                registry_authority_epoch: Some(1),
                qualified_worker_pool_id: None,
            },
        )),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };
    match mutate_root(
        &mut admin,
        enroll(
            provider_leaf,
            5,
            "backup-provider",
            "provider-inc",
            vec![ROOT_DIRECTORY_SCOPE.to_vec()],
            b"enroll-provider",
            admin_rev,
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, provider_leaf.to_vec());
        }
        other => panic!("provider enrollment failed: {other:?}"),
    }
    let anchor_reply = match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: Some(b"acquire-root".to_vec()),
            absolute_deadline: Some(deadline(30)),
            action: Some(wire::root_recovery_mutation_request::Action::Acquire(
                wire::RootAcquireRecoveryAnchor {
                    lease_millis: Some(300_000),
                },
            )),
            original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
            original_admin_enrollment_revision: Some(admin_rev),
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Anchor(r) => r.anchor.unwrap(),
        other => panic!("anchor acquire failed: {other:?}"),
    };
    let anchor = wire::RootRecoveryActorFence {
        execution_id: anchor_reply.execution_id,
        owner_id: anchor_reply.owner_id,
        owner_incarnation: anchor_reply.owner_incarnation,
        fencing_token: anchor_reply.fencing_token,
    };
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let root_role_sha = match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: None,
            absolute_deadline: Some(deadline(30)),
            action: Some(wire::root_recovery_mutation_request::Action::Role(
                wire::RootSnapshotRoleChange {
                    expected_role_sha256: None,
                    action: Some(wire::root_snapshot_role_change::Action::Issue(
                        wire::RootSnapshotRoleIssue {
                            anchor: Some(anchor.clone()),
                            capabilities: Some(3),
                            expires_at: Some(wire_time(authority_expiry)),
                        },
                    )),
                    target_route: Some(wire_route(&root_route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r.record_sha256,
        other => panic!("root role issue failed: {other:?}"),
    };
    match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: None,
            absolute_deadline: Some(deadline(30)),
            action: Some(wire::root_recovery_mutation_request::Action::Grant(
                wire::RootSnapshotGrantChange {
                    target: Some(wire::RootSnapshotTarget {
                        cluster_incarnation: CLUSTER.to_vec(),
                        group_id: ROOT_GROUP.to_vec(),
                        node_id: Some(0),
                        storage_generation: Some(1),
                    }),
                    anchor: Some(anchor.clone()),
                    expected_role_sha256: root_role_sha,
                    expected_grant_sha256: None,
                    action: Some(wire::root_snapshot_grant_change::Action::Issue(
                        wire::RootSnapshotGrantIssue {
                            maximum_target: Some(wire_log(PersistedLogId {
                                term: 1,
                                node_id: 0,
                                index: 1_000_000,
                            })),
                            expires_at: Some(wire_time(authority_expiry)),
                        },
                    )),
                    target_route: Some(wire_route(&root_route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            assert_eq!(r.record_sha256.len(), 32)
        }
        other => panic!("root grant issue failed: {other:?}"),
    };

    // First capture reaches durable provider ACK for the manifest, then the
    // provider fails its Verify RPC. The root must keep the exact original
    // Acknowledged slot and expose no release.
    counters.fail_next_verify.store(true, Ordering::Release);
    let failed = status::recover(&serving, clock.as_ref(), &["Idle", "Idle"]).await;
    assert!(
        failed.is_err(),
        "simulated provider Verify outage was ignored"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        1,
        "only manifest was PUT before outage"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        1,
        "only manifest was admitted before outage"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        1,
        "failed verify was attempted once"
    );
    let reverse_before_restart = counters.reverse_reads.load(Ordering::Acquire);
    assert!(
        reverse_before_restart >= 4,
        "actual reverse authority protocol was not exercised"
    );
    assert_eq!(counters.objects.lock().unwrap().len(), 1);
    let stored_before_restart: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    drop(admin);
    serving.shutdown().await.unwrap();

    // Restart the root through ordinary `serve` authority. The provider keeps
    // custody of the exact original object across the root process loss.
    let resumed_serving = start_existing_serving_root(
        dir,
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    status::reject_provider(&resumed_serving, clock.as_ref(), provider_leaf, &counters).await;
    // Dispatch once, refresh after manifest and content, and observe durable Finish.
    let resumed = status::recover(
        &resumed_serving,
        clock.as_ref(),
        &["Active", "Active", "Active", "Completed"],
    )
    .await
    .unwrap();
    assert!(
        resumed.released_at.index > 0,
        "restart did not complete root recovery release"
    );
    resumed.floor_hydration.unwrap();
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
        counters.read_calls.load(Ordering::Acquire) >= 2,
        "completed backup was not read back from provider"
    );
    assert!(
        counters.authorized_read_calls.load(Ordering::Acquire) >= 2,
        "provider reads bypassed reverse root authority"
    );
    assert!(counters.reverse_reads.load(Ordering::Acquire) > reverse_before_restart);
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(
            stored.len(),
            2,
            "resumed capture did not retain manifest plus content"
        );
        for (key, sha, bytes) in &stored_before_restart {
            let original = stored
                .get(key)
                .expect("original manifest object lost across restart");
            assert_eq!(original.content_sha256, *sha);
            assert_eq!(original.bytes, *bytes);
        }
    }
    resumed_serving.shutdown().await.unwrap();

    // A second ordinary-serve restart consumes the durable released state
    // idempotently and accepts real floor maintenance without new provider PUT/Verify.
    let mut final_serving = start_existing_serving_root(
        dir,
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    let repeated = status::recover(&final_serving, clock.as_ref(), &["Released", "Released"])
        .await
        .unwrap();
    assert_eq!(repeated.released_at, resumed.released_at);
    repeated.floor_hydration.unwrap();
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
        3,
        "released restart replayed provider verification"
    );
    final_serving.start_floor_maintenance().unwrap();
    assert!(
        final_serving.user_running(),
        "maintenance host is not serving"
    );
    final_serving.shutdown().await.unwrap();

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
}

#[test]
fn actual_root_backup_completed_state_restart_before_release() {
    run_qualification(
        "meta-root-backup-completed-restart-qualification",
        actual_root_backup_completed_state_restart_before_release_inner,
    );
}

async fn actual_root_backup_completed_state_restart_before_release_inner() {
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
