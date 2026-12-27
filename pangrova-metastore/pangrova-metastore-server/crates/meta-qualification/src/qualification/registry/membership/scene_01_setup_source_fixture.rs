{
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-registry-membership-qual-{scenario:?}-{}-{}",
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
    let admin_leaf = cert(dir, "admin");
    let peer_leaf = cert(dir, "peer-0");
    let _user_leaf = cert(dir, "user-0");
    let provider_leaf = cert(dir, "provider");
    let worker_a1_leaf = cert(dir, "worker-a1");
    let worker_a2_leaf = cert(dir, "worker-a2");
    let worker_a3_leaf = cert(dir, "worker-a3");
    let worker_foreign_leaf = cert(dir, "worker-foreign");
    let worker_b_leaf = cert(dir, "worker-b");
    let worker_c_leaf = cert(dir, "worker-c");
    let coord1_leaf = cert(dir, "coord-1");
    let coord2_leaf = cert(dir, "coord-2");

    let addrs = reserve_addrs(3);
    let (peer_addr, user_addr, provider_addr) = (addrs[0], addrs[1], addrs[2]);

    let operator_pub = signer_key(dir, "operator");
    let operator_key_sha: [u8; 32] = Sha256::digest(operator_pub).into();
    let source_pub = signer_key(dir, "source-signer");
    let catalog_pub = signer_key(dir, "catalog-signer");
    let journal_pub = signer_key(dir, "journal-signer");
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let advancing = Arc::new(AdvancingClock::new(
        SystemReadClock::default().now().unwrap(),
    ));
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let base_now = clock.now().unwrap();

    let placement = GroupPlacementIdentity {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: GROUP.to_vec(),
        node_id: 0,
        storage_generation: 1,
    };
    let descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: GROUP.to_vec(),
        replica_nodes: vec![ReplicaNode {
            placement: placement.clone(),
            voter: true,
            failure_domain: "zone-0".into(),
            peer_endpoint: format!("https://{peer_addr}"),
            peer_certificate_sha256: peer_leaf,
            process_incarnation: b"proc-0".to_vec(),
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
        operator_signer_sha256: operator_key_sha,
        group: descriptor.clone(),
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
            max_groups: 1,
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
        clock: base_now,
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
    assert_eq!(
        command.body().unwrap().canonical_bytes().unwrap(),
        command.canonical_body
    );
    let genesis_archive = body.archive().unwrap();
    genesis_archive
        .retention
        .limits(&body.receipt_budget)
        .unwrap();
    genesis_archive.retention.encode(1).unwrap();
    meta_protocol::state::encode_clock(body.clock, 1).unwrap();
    body.receipt_budget.encode(1).unwrap();
    let mut dbg_budget = body.directory_budget.clone();
    dbg_budget.groups = 1;
    dbg_budget.scopes = 1;
    dbg_budget.actors = 1;
    dbg_budget.bytes = 1234;
    dbg_budget.encode(1).unwrap();
    body.group.encode(1).unwrap();
    body.admin.encode(1).unwrap();
    body.directory_budget.encode(0).unwrap();
    body.receipt_budget.encode(0).unwrap();
    genesis_archive
        .transfer
        .encode(0, body.max_object_bytes)
        .unwrap();
    genesis_archive
        .barrier
        .encode(0, body.max_object_bytes)
        .unwrap();
    meta_protocol::receipt::archive::backup::max_encoded_bytes().unwrap();
    let root_scope = body.route(1).unwrap();
    let root_binding = root_scope.binding().unwrap();
    meta_protocol::state::encode_route(&root_binding, 1, 1).unwrap();
    let limits = genesis_archive
        .retention
        .limits(&body.receipt_budget)
        .unwrap();
    genesis_archive.root.encode(1, limits).unwrap();
    genesis_archive
        .transfer
        .encode(1, limits.max_object_bytes)
        .unwrap();
    genesis_archive
        .barrier
        .encode(1, limits.max_object_bytes)
        .unwrap();
    let marker = meta_protocol::root::genesis::RootGenesisCommitment {
        operator_signer_sha256: body.operator_signer_sha256,
        signed_manifest_sha256: [1; 32],
        root_genesis_sha256: body.digest().unwrap(),
        initial_membership_sha256: [2; 32],
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        committed_at: Some(PersistedLogId {
            term: 1,
            node_id: 0,
            index: 1,
        }),
        ready: None,
        retention_released: None,
    };
    let history = meta_protocol::root::genesis::RootGenesisHistory {
        marker,
        canonical_genesis: body.canonical_bytes().unwrap(),
        canonical_ready: None,
        canonical_release: None,
    };
    history.encode().unwrap();
    history.max_encoded_bytes().unwrap();
    let manifest = RootBootstrapManifest {
        descriptor: descriptor.clone(),
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(base_now, -2),
        expires_at: shift(base_now, 300),
    };
    let manifest_body = manifest.canonical_bytes().unwrap();
    let manifest_sig = sign_ed25519(dir, "operator", &manifest_body);
    let mut signed_manifest = manifest_body;
    signed_manifest.extend(manifest_sig);
    let verified = Arc::new(
        VerifiedRootBootstrap::verify(
            &signed_manifest,
            &operator_pub,
            operator_key_sha,
            crypto.as_ref(),
            base_now,
        )
        .unwrap(),
    );
    verified.require_current(clock.now().unwrap()).unwrap();
    verified
        .require_process(&placement, peer_leaf, b"proc-0")
        .unwrap();
    let membership_limits = meta_protocol::storage::MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 16,
        max_nodes: 32,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    verified
        .manifest()
        .expected_membership(membership_limits)
        .unwrap();

    private(&dir.join("node-root"));
    let validated = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap();
    let mut boot = runtime::start_root(
        validated,
        RootStart::Fresh,
        verified,
        command,
        b"proc-0",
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
    let worker_group = Arc::downgrade(&host.group(GROUP).unwrap());
    let user_cfg = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(GROUP, user_cfg, clock.clone(), crypto.clone())
        .await
        .unwrap();

    let provider = ProviderStub {
        root: dir.clone(),
        root_addr: user_addr,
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

    let admin_channel = mtls_channel(dir, user_addr, "admin").await;
    let admin_target = admin_channel.clone();
    let mut admin =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            admin_target,
        );

    // The base time is captured once; all test deadlines are relative with microsecond precision.
    let deadline = |secs: i64| wire_time(shift(clock.now().unwrap(), secs));
    let (root_route, admin_rev) = {
        let mut found = None;
        for revision in 1..=32u64 {
            let candidate = meta_protocol::command::MetaScopeRoute {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: GROUP.to_vec(),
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
                assert_eq!(a.logical_id, "admin");
                assert_eq!(a.process_incarnation, "admin-inc");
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
        let response = client
            .mutate_root_recovery(request)
            .await
            .unwrap()
            .into_inner();
        response.result.expect("root recovery response result")
    }

    let enroll = |cert: [u8; 32],
                  role: i32,
                  logical_id: &str,
                  process_incarnation: &str,
                  worker_domain: Option<String>,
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
                worker_admission_domain_id: worker_domain,
                allowed_scope_ids: scopes,
                registry_authority_epoch: Some(1),
                qualified_worker_pool_id: None,
            },
        )),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };

    // Enroll the real backup provider identity, then acquire the one reserved
    // root recovery anchor and grant its initial capture role + voter grant.
    match mutate_root(
        &mut admin,
        enroll(
            provider_leaf,
            5,
            "backup-provider",
            "provider-inc",
            None,
            vec![ROOT_DIRECTORY_SCOPE.to_vec()],
            b"enroll-provider",
            admin_rev,
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, provider_leaf.to_vec());
            assert_eq!(r.active, Some(true));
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
    let max_target = PersistedLogId {
        term: 1,
        node_id: 0,
        index: 1_000_000,
    };
    let role_issue =
        |expected_role: Option<Vec<u8>>,
         target_route: &meta_protocol::command::MetaScopeRoute,
         action: wire::root_snapshot_role_change::Action| {
            wire::RootRecoveryMutationRequest {
                route: Some(wire_route(&root_route)),
                operation_id: None,
                absolute_deadline: Some(deadline(30)),
                action: Some(wire::root_recovery_mutation_request::Action::Role(
                    wire::RootSnapshotRoleChange {
                        expected_role_sha256: expected_role,
                        action: Some(action),
                        target_route: Some(wire_route(target_route)),
                    },
                )),
                original_admin_certificate_sha256: None,
                original_admin_enrollment_revision: None,
            }
        };
    let grant_issue =
        |target_route: &meta_protocol::command::MetaScopeRoute,
         role_sha: &[u8],
         action: wire::root_snapshot_grant_change::Action| {
            wire::RootRecoveryMutationRequest {
                route: Some(wire_route(&root_route)),
                operation_id: None,
                absolute_deadline: Some(deadline(30)),
                action: Some(wire::root_recovery_mutation_request::Action::Grant(
                    wire::RootSnapshotGrantChange {
                        target: Some(wire::RootSnapshotTarget {
                            cluster_incarnation: CLUSTER.to_vec(),
                            group_id: GROUP.to_vec(),
                            node_id: Some(0),
                            storage_generation: Some(1),
                        }),
                        anchor: Some(anchor.clone()),
                        expected_role_sha256: role_sha.to_vec(),
                        expected_grant_sha256: None,
                        action: Some(action),
                        target_route: Some(wire_route(target_route)),
                    },
                )),
                original_admin_certificate_sha256: None,
                original_admin_enrollment_revision: None,
            }
        };
    let root_role_sha = match mutate_root(
        &mut admin,
        role_issue(
            None,
            &root_route,
            wire::root_snapshot_role_change::Action::Issue(wire::RootSnapshotRoleIssue {
                anchor: Some(anchor.clone()),
                capabilities: Some(3),
                expires_at: Some(wire_time(authority_expiry)),
            }),
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            assert_eq!(r.record_sha256.len(), 32);
            r.record_sha256
        }
        other => panic!("root role issue failed: {other:?}"),
    };
    match mutate_root(
        &mut admin,
        grant_issue(
            &root_route,
            &root_role_sha,
            wire::root_snapshot_grant_change::Action::Issue(wire::RootSnapshotGrantIssue {
                maximum_target: Some(wire_log(max_target)),
                expires_at: Some(wire_time(authority_expiry)),
            }),
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            assert_eq!(r.record_sha256.len(), 32)
        }
        other => panic!("root grant issue failed: {other:?}"),
    }
    recover_once(&serving, clock.clone()).await;

    let domain = DOMAIN.to_string();
    let worker = |id: &str, inc: &str| WorkerIdentity {
        worker_id: id.into(),
        admission_domain_id: domain.clone(),
        incarnation_id: inc.into(),
    };
    let w_a1 = worker("worker-a", "00000000-0000-0000-0000-000000000011");
    let w_a2 = worker("worker-a", "00000000-0000-0000-0000-000000000012");
    let w_a3 = worker("worker-a", "00000000-0000-0000-0000-000000000015");
    let w_b = worker("worker-b", "00000000-0000-0000-0000-000000000013");
    let w_c = worker("worker-c", "00000000-0000-0000-0000-000000000014");
    let coord_scopes = vec![
        COORDINATOR_REGISTRY_SCOPE.to_vec(),
        meta_protocol::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
        SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        WORKER_REGISTRY_SCOPE.to_vec(),
    ];
    // Sign a real tenant, membership, direct role and exact storage-profile grant.
    let mut source_rows = vec![
        SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(1)),
        SourceBootstrapCell::Acl(AclCell::Tenant(TenantAuthority {
            tenant: "tenant-a".into(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
            query_limits: meta_protocol::source::acl::TenantQueryLimits {
                max_concurrent_queries: 32,
                max_queued_queries: 64,
                max_daily_query_count: 10_000,
                max_daily_scan_bytes: 1_099_511_627_776,
            },
        })),
        SourceBootstrapCell::Acl(AclCell::Membership(TenantMembership {
            tenant: "tenant-a".into(),
            principal: "alice".into(),
            role: "MEMBER".into(),
        })),
        SourceBootstrapCell::Acl(AclCell::DirectRoles(DirectRoleAssignments {
            principal: "alice".into(),
            roles: vec!["reader".into()],
        })),
        SourceBootstrapCell::Acl(AclCell::RoleGrants(RoleGrants {
            role: "reader".into(),
            grants: vec![OriginalGrant {
                id: 1,
                privilege: "VIEW_STORAGE_PROFILE".into(),
                object_type: "STORAGE_PROFILE".into(),
                catalog: Some("media".into()),
                schema: None,
                table: None,
                column: None,
                with_grant_option: false,
                cascade_revoke: false,
                granted_by: Some("admin".into()),
                granted_at: base_now,
                parent_grant_id: None,
            }],
        })),
        // Imported grants require a complete child index, including leaves.
        SourceBootstrapCell::Acl(AclCell::GrantChildren(GrantChildren {
            parent: 1,
            children: vec![],
        })),
        SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-a").unwrap(),
        )),
    ];
    include!("scene_02_source_and_roles.rs");
}
