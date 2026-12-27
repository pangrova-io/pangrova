{
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-remote-host-qual-{}-{}-{}-{}",
        std::process::id(),
        voter_count,
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT_QUALIFICATION_PATH.fetch_add(1, Ordering::Relaxed)
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let root_peer_leaf = pki::issue_cert(dir, "peer-0");
    let _root_user_leaf = pki::issue_cert(dir, "user-0");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let target_cert_names: Vec<String> = (0..voter_count)
        .map(|node| format!("target-peer-{node}"))
        .collect();
    let target_leaves: Vec<[u8; 32]> = target_cert_names
        .iter()
        .map(|name| pki::issue_cert(dir, name))
        .collect();
    let target_processes: Vec<Vec<u8>> = (0..voter_count)
        .map(|node| format!("target-proc-{node}").into_bytes())
        .collect();
    let target_storage_names: Vec<String> = (0..voter_count)
        .map(|node| format!("node-target-{node}"))
        .collect();
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    assert_eq!(pem_leaf(&dir.join("admin.pem")), admin_leaf);
    for (name, leaf) in target_cert_names.iter().zip(&target_leaves) {
        assert_eq!(pem_leaf(&dir.join(format!("{name}.pem"))), *leaf);
    }

    let addrs = reserve_addrs(3 + voter_count);
    let (root_peer, root_user, provider_addr) = (addrs[0], addrs[1], addrs[2]);
    let target_peers: Vec<SocketAddr> = addrs[3..].to_vec();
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

    let provider = ProviderStub {
        root: dir.clone(),
        root_addr: root_user,
        provider_leaf,
        admin_leaf,
        clock: advancing.clone(),
        objects: Arc::new(Mutex::new(HashMap::new())),
        authority_channel: Arc::new(tokio::sync::OnceCell::new()),
    };
    let provider_listener = TcpListener::bind(provider_addr).await.unwrap();
    let provider_dir = dir.clone();
    let (provider_stop, provider_stopped) = tokio::sync::oneshot::channel::<()>();
    let provider_task = {
        let service = provider.clone();
        tokio::spawn(async move {
            let tls = ServerTlsConfig::new()
                .identity(Identity::from_pem(
                    fs::read(provider_dir.join("provider.pem")).unwrap(),
                    fs::read(provider_dir.join("provider.key")).unwrap(),
                ))
                .client_ca_root(Certificate::from_pem(
                    fs::read(provider_dir.join("ca.pem")).unwrap(),
                ))
                .client_auth_optional(false);
            Server::builder()
            .tls_config(tls)
            .unwrap()
            .add_service(
                wire::meta_backup_provider_service_server::MetaBackupProviderServiceServer::new(
                    service,
                ),
            )
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(provider_listener),
                async move {
                    let _ = provider_stopped.await;
                },
            )
            .await
            .unwrap();
        })
    };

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
            if let Some(wire::read_root_recovery_actor_response::Result::Actor(a)) =
                reply.result
            {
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
    let now = clock.now().unwrap();
    let recovery_deadline =
        ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
    let released = serving.run_root_recovery(recovery_deadline).await.unwrap();
    assert!(released.released_at.index > 0);
    released.floor_hydration.unwrap();

    // Build and sign the exact original nonroot group bootstrap against this
    // running root's committed descriptor/route cut.
    let root_raw = root_descriptor
        .encode(root_route.directory_revision)
        .unwrap();
    let root_descriptor_sha256: [u8; 32] = Sha256::digest(&root_raw).into();
    let root_membership = root_descriptor.membership_log_id;
    let target_descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: TARGET_GROUP.to_vec(),
        replica_nodes: (0..voter_count)
            .map(|node| ReplicaNode {
                placement: GroupPlacementIdentity {
                    cluster_incarnation: CLUSTER.to_vec(),
                    group_id: TARGET_GROUP.to_vec(),
                    node_id: node as u64,
                    storage_generation: 1,
                },
                voter: true,
                failure_domain: format!("zone-target-{node}"),
                peer_endpoint: format!("https://{}", target_peers[node]),
                peer_certificate_sha256: target_leaves[node],
                process_incarnation: target_processes[node].clone(),
            })
            .collect(),
        voter_configs: vec![(0..voter_count as u64).collect()],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: voter_count as u8,
        capability_set: FEATURES,
    };
    let membership_limits = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 16,
        max_nodes: 32,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    let target_membership = PersistedStoredMembership {
        log_id: Some(target_descriptor.membership_log_id),
        membership: PersistedMembership {
            configs: target_descriptor.voter_configs.clone(),
            nodes: target_descriptor
                .replica_nodes
                .iter()
                .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
                .collect(),
        },
    };
    let initial_membership_sha256: [u8; 32] =
        Sha256::digest(target_membership.encode(membership_limits).unwrap()).into();
    let descriptor_sha256: [u8; 32] =
        Sha256::digest(target_descriptor.encode(1).unwrap()).into();
    let bootstrap_body = GroupBootstrapBody {
        root_route: root_route.clone(),
        target_group_id: TARGET_GROUP.to_vec(),
        descriptor_sha256,
        initial_membership_sha256,
        capability_set: FEATURES,
        max_group_records: 512,
        max_group_bytes: 16 * 1024 * 1024,
        unreleased_max_log_entries: 128,
        unreleased_max_log_bytes: 64 * 1024 * 1024,
    };
    let bootstrap_manifest = GroupBootstrapManifest {
        operation_id: b"provision-data".to_vec(),
        root_membership,
        root_descriptor_sha256,
        descriptor: target_descriptor.clone(),
        initializer: 0,
        body: bootstrap_body,
        not_before: shift(base, -2),
        expires_at: shift(base, 300),
    };
    let manifest_bytes = bootstrap_manifest.canonical_bytes().unwrap();
    let signature = pki::sign_operator(dir, &manifest_bytes);
    let signed_bootstrap = SignedGroupBootstrap {
        manifest: bootstrap_manifest.clone(),
        operator_key: operator_pub,
        signature: signature.try_into().unwrap(),
    };
    let signed_bytes = signed_bootstrap.encode().unwrap();
    let signed_path = dir.join("signed-target.bin");
    private_file(&signed_path, &signed_bytes);
    let tampered_path = dir.join("tampered-target.bin");
    let mut tampered = signed_bytes.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 1;
    private_file(&tampered_path, &tampered);
    include!("activation_scenario.rs");
}
