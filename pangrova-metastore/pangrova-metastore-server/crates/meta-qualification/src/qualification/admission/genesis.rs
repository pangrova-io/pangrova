use super::*;

pub(super) fn root_genesis_body(
    descriptor: GroupDescriptor,
    admin_leaf: [u8; 32],
    operator_pin: [u8; 32],
    base: InstantValue,
) -> RootGenesisBody {
    RootGenesisBody {
        operator_signer_sha256: operator_pin,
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
            max_groups: 8,
            max_scopes: 8,
            max_transfers: 1,
            max_actors: 16,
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
            max_count: 64,
            max_bytes: 4 * 1024 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: 2048,
        max_group_bytes: 64 * 1024 * 1024,
        unreleased_max_log_entries: 1024,
        unreleased_max_log_bytes: 1024 * 1024 * 1024,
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
    }
}

pub(super) fn build_root_genesis(
    dir: &Path,
    descriptor: GroupDescriptor,
    admin_leaf: [u8; 32],
    operator_pub: [u8; 32],
    operator_pin: [u8; 32],
    base: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> (RootGenesisCommand, Arc<VerifiedRootBootstrap>) {
    let body = root_genesis_body(descriptor.clone(), admin_leaf, operator_pin, base);
    let command = RootGenesisCommand::from_body(&body).unwrap();
    let manifest = RootBootstrapManifest {
        descriptor,
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(base, -2),
        expires_at: shift(base, 300),
    };
    let manifest_body = manifest.canonical_bytes().unwrap();
    let mut signed_manifest = manifest_body.clone();
    signed_manifest.extend(pki::sign_operator(dir, &manifest_body));
    let verified = Arc::new(
        VerifiedRootBootstrap::verify(&signed_manifest, &operator_pub, operator_pin, crypto, base)
            .unwrap(),
    );
    (command, verified)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn start_bootstrap_root_node(
    dir: PathBuf,
    node: u64,
    storage_name: &str,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
    process: &[u8],
    mode: RootStart,
    verified: Arc<VerifiedRootBootstrap>,
    command: RootGenesisCommand,
    clock: Arc<dyn TrustedReadClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> std::io::Result<runtime::BootstrappingHost> {
    let validated = root_config_node(
        dir.as_path(),
        node,
        storage_name,
        peer,
        user,
        provider,
        provider_leaf,
    )
    .validate()?;
    runtime::start_root(
        validated,
        mode,
        verified,
        command,
        process,
        Arc::new(LocalRootAuthority::new(clock.clone())),
        clock,
        crypto,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn start_existing_serving_node(
    dir: &Path,
    node: u64,
    storage_name: &str,
    root_peer: SocketAddr,
    root_user: SocketAddr,
    provider_addr: SocketAddr,
    provider_leaf: [u8; 32],
    process: &[u8],
    clock: Arc<dyn TrustedReadClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> std::io::Result<(runtime::RunningUserHost, Arc<meta_raft::node::RunningGroup>)> {
    let validated = root_config_node(
        dir,
        node,
        storage_name,
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
    )
    .validate()?;
    let host = runtime::start_existing_root(
        validated,
        ROOT_GROUP,
        process,
        Arc::new(LocalRootAuthority::new(clock.clone())),
        crypto.clone(),
        clock.clone(),
    )
    .await?;
    let group = host
        .group(ROOT_GROUP)
        .ok_or_else(|| std::io::Error::other("actual root group missing"))?;
    let user_cfg = root_config_node(
        dir,
        node,
        storage_name,
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
    )
    .validate()?
    .take_user_listener()?;
    let serving = host
        .start_user_listener(ROOT_GROUP, user_cfg, clock, crypto)
        .await?;
    Ok((serving, group))
}

pub(super) async fn wait_root_leader(
    groups: &[Option<Arc<meta_raft::node::RunningGroup>>],
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
) -> usize {
    let end = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        for (node, slot) in groups.iter().enumerate() {
            let Some(group) = slot else { continue };
            if group.is_local_leader().await {
                let now = clock.now().unwrap();
                let deadline = ReadDeadline::start(now, shift(now, 2)).unwrap();
                if group
                    .root_backup_recovery_status(admin_leaf, clock.clone(), deadline)
                    .await
                    .is_ok()
                {
                    return node;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < end,
            "actual signed root leader election deadline"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn find_root_route_and_admin(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    admin_leaf: [u8; 32],
) -> (MetaScopeRoute, u64) {
    for revision in 1..=64u64 {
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
                absolute_deadline: Some(wire_deadline(clock, 20)),
            })
            .await
            .unwrap()
            .into_inner();
        if let Some(wire::read_root_recovery_actor_response::Result::Actor(a)) = reply.result {
            assert_eq!(a.certificate_sha256, admin_leaf.to_vec());
            return (candidate, a.enrollment_revision.unwrap());
        }
    }
    panic!("actual root directory route revision")
}
