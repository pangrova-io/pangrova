use super::*;

pub(super) struct ControlledClock {
    state: Mutex<ClockState>,
}
struct ClockState {
    value: InstantValue,
    last: Option<InstantValue>,
}
impl ControlledClock {
    pub(super) fn new(value: InstantValue) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ClockState { value, last: None }),
        })
    }
    pub(super) fn value(&self) -> InstantValue {
        self.state.lock().unwrap().value
    }
    pub(super) fn advance(&self, seconds: i64) -> InstantValue {
        let mut state = self.state.lock().unwrap();
        state.value = shift(state.value, seconds);
        state.value
    }
    pub(super) fn set_to(&self, value: InstantValue) {
        self.state.lock().unwrap().value = value;
    }
}
impl TrustedReadClock for ControlledClock {
    fn now(&self) -> std::io::Result<InstantValue> {
        let mut state = self.state.lock().unwrap();
        let value = state.value;
        if state.last.is_some_and(|last| value < last) {
            return Err(std::io::Error::other("trusted host wall time regressed"));
        }
        state.last = Some(value);
        Ok(value)
    }
}

pub(super) fn config(
    root: &Path,
    node: u64,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_cert: [u8; 32],
) -> OperatorConfig {
    let mut j = crate::config_fixture::fixture();
    let work = root.join(format!("node-{node}"));
    j["storage_root"] = serde_json::json!(work);
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": root.join("ca.pem"),
        "certificate_pem": root.join(format!("peer-{node}.pem")),
        "private_key_pem": root.join(format!("peer-{node}.key"))
    });
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({
        "ca_pem": root.join("ca.pem"),
        "certificate_pem": root.join(format!("user-{node}.pem")),
        "private_key_pem": root.join(format!("user-{node}.key"))
    });
    j["authority"]["backup_provider"] = serde_json::json!({
        "https_uri": format!("https://{provider}"),
        "dns_name": "127.0.0.1",
        "certificate_sha256_hex": hex(&provider_cert),
        "ca_pem": root.join("ca.pem"),
        "admin_certificate_pem": root.join("backup-admin.pem"),
        "admin_private_key_pem": root.join("backup-admin.key"),
        "max_captured_witness_bytes": 269485865u64,
        "captured_witness_spool_bytes": 1094851748u64,
        "captured_witness_scope_bytes": 1094851748u64
    });
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(GROUP));
    j["groups"][0]["node_id"] = serde_json::json!(node);
    let st = &mut j["groups"][0]["storage"];
    let value = meta_protocol::receipt::archive::backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state::max_state_value_bytes().unwrap());
    let key = meta_protocol::state::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    st["supported_features"] = serde_json::json!(201);
    st["batch_value_bytes"] = serde_json::json!(value.max(4 * 1024 * 1024));
    st["batch_total_bytes"] = serde_json::json!(64 * 1024 * 1024);
    st["snapshot"]["max_records"] = serde_json::json!(512);
    st["snapshot"]["max_stream_bytes"] = serde_json::json!(16 * 1024 * 1024);
    st["snapshot"]["max_value_bytes"] = serde_json::json!(value);
    st["apply"]["scan_bytes"] = serde_json::json!(record.max(2 * 1024 * 1024));
    st["artifact"]["stage_bytes"] = serde_json::json!(mutation.max(2 * 1024 * 1024));
    st["artifact"]["gc_bytes"] = serde_json::json!(mutation.max(2 * 1024 * 1024));
    st["artifact"]["artifact_bytes"] = serde_json::json!(64 * 1024 * 1024);
    st["artifact"]["max_inactive_records"] = serde_json::json!(1024);
    st["artifact"]["max_inactive_bytes"] = serde_json::json!(32 * 1024 * 1024);
    st["artifact"]["uniqueness_records"] = serde_json::json!(512);
    st["artifact"]["uniqueness_bytes"] = serde_json::json!(16 * 1024 * 1024);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

pub(super) struct StartedRoot {
    pub(super) serving: runtime::RunningUserHost,
    pub(super) user_addr: SocketAddr,
}

pub(super) async fn start_fresh_root(
    dir: &Path,
    admin_cert: [u8; 32],
    peer_addr: SocketAddr,
    user_addr: SocketAddr,
    provider_addr: SocketAddr,
    provider_cert: [u8; 32],
    clock: Arc<ControlledClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> StartedRoot {
    let now = clock.value();
    let leaf = pki::issue_cert(dir, "peer-0");
    pki::issue_cert(dir, "user-0");
    let operator_key = pki::operator_key(dir);
    let operator_sha: [u8; 32] = Sha256::digest(operator_key).into();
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
            peer_certificate_sha256: leaf,
            process_incarnation: b"proc-0".to_vec(),
        }],
        voter_configs: vec![vec![0]],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: 1,
        capability_set: 201,
    };
    let body = RootGenesisBody {
        operator_signer_sha256: operator_sha,
        group: descriptor.clone(),
        admin: RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: CLUSTER.to_vec(),
            certificate_sha256: admin_cert,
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
            max_scopes: 1,
            max_transfers: 1,
            max_actors: 32,
            max_bytes: 512 * 1024,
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
            max_bytes: 256 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: 512,
        max_group_bytes: 16 * 1024 * 1024,
        unreleased_max_log_entries: 128,
        unreleased_max_log_bytes: 256 * 1024 * 1024,
        clock: now,
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            key_prefix: "clock/root".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let command = RootGenesisCommand::from_body(&body).unwrap();
    let manifest = RootBootstrapManifest {
        descriptor: descriptor.clone(),
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(now, -2),
        expires_at: shift(now, 300),
    };
    let manifest_body = manifest.canonical_bytes().unwrap();
    let signature = pki::sign_operator(dir, &manifest_body);
    let mut signed = manifest_body;
    signed.extend(signature);
    let verified = Arc::new(
        VerifiedRootBootstrap::verify(&signed, &operator_key, operator_sha, crypto.as_ref(), now)
            .unwrap(),
    );
    private(&dir.join("node-0"));
    let validated = config(dir, 0, peer_addr, user_addr, provider_addr, provider_cert)
        .validate()
        .unwrap();
    let clock_trait: Arc<dyn TrustedReadClock> = clock.clone();
    let mut boot = runtime::start_root(
        validated,
        RootStart::Fresh,
        verified,
        command,
        b"proc-0",
        Arc::new(LocalRootAuthority::new(clock_trait.clone())),
        clock_trait.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    boot.await_initial_ready(Duration::from_secs(30))
        .await
        .unwrap();
    let host = boot.into_committed().await.unwrap();
    let user_cfg = config(dir, 0, peer_addr, user_addr, provider_addr, provider_cert)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(GROUP, user_cfg, clock_trait, crypto)
        .await
        .unwrap();
    StartedRoot { serving, user_addr }
}

pub(super) async fn start_existing_root(
    dir: &Path,
    peer_addr: SocketAddr,
    user_addr: SocketAddr,
    provider_addr: SocketAddr,
    provider_cert: [u8; 32],
    clock: Arc<ControlledClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> StartedRoot {
    let validated = config(dir, 0, peer_addr, user_addr, provider_addr, provider_cert)
        .validate()
        .unwrap();
    let clock_trait: Arc<dyn TrustedReadClock> = clock.clone();
    let host = runtime::start_existing_root(
        validated,
        GROUP,
        b"proc-0",
        Arc::new(LocalRootAuthority::new(clock_trait.clone())),
        crypto.clone(),
        clock_trait.clone(),
    )
    .await
    .unwrap();
    let user_cfg = config(dir, 0, peer_addr, user_addr, provider_addr, provider_cert)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(GROUP, user_cfg, clock_trait, crypto)
        .await
        .unwrap();
    StartedRoot { serving, user_addr }
}

pub(super) async fn connect(dir: &Path, addr: SocketAddr, leaf: &str) -> Channel {
    let tls = ClientTlsConfig::new()
        .domain_name("127.0.0.1")
        .ca_certificate(Certificate::from_pem(fs::read(dir.join("ca.pem")).unwrap()))
        .identity(Identity::from_pem(
            fs::read(dir.join(format!("{leaf}.pem"))).unwrap(),
            fs::read(dir.join(format!("{leaf}.key"))).unwrap(),
        ));
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(10))
        .connect()
        .await
        .unwrap()
}

pub(super) async fn read_actor(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        Channel,
    >,
    route: &wire::ReadRoute,
    deadline: InstantValue,
) -> wire::read_root_recovery_actor_response::Result {
    let response = client
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(route.clone()),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("root actor read transport")
        .into_inner();
    response.result.expect("root actor read result")
}

pub(super) async fn mutate(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        Channel,
    >,
    request: wire::RootRecoveryMutationRequest,
) -> wire::root_recovery_mutation_response::Result {
    let response = client
        .mutate_root_recovery(request)
        .await
        .expect("root recovery mutation transport")
        .into_inner();
    response.result.expect("root recovery mutation result")
}

pub(super) async fn resolve(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        Channel,
    >,
    original: &wire::RootRecoveryMutationRequest,
    deadline: InstantValue,
) -> wire::resolve_root_recovery_operation_response::Result {
    let response = client
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(original.clone()),
            status_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("root recovery resolve transport")
        .into_inner();
    response.result.expect("root recovery resolve result")
}

pub(super) fn enroll_request(
    route: &wire::ReadRoute,
    admin: [u8; 32],
    admin_revision: u64,
    target: [u8; 32],
    operation: &[u8],
    logical_id: &str,
    process_incarnation: &str,
    deadline: InstantValue,
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(route.clone()),
        operation_id: Some(operation.to_vec()),
        original_admin_certificate_sha256: Some(admin.to_vec()),
        original_admin_enrollment_revision: Some(admin_revision),
        absolute_deadline: Some(wire_time(deadline)),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(
            wire::RootEnrollActor {
                certificate_sha256: target.to_vec(),
                role: 5, // BackupProvider: root-scope enrollments are allowed before retention release
                logical_id: logical_id.into(),
                process_incarnation: process_incarnation.into(),
                worker_admission_domain_id: None,
                qualified_worker_pool_id: None,
                allowed_scope_ids: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
                registry_authority_epoch: Some(1),
            },
        )),
    }
}

pub(super) fn anchor_request(
    route: &wire::ReadRoute,
    admin: [u8; 32],
    admin_revision: u64,
    operation: &[u8],
    action: wire::root_recovery_mutation_request::Action,
    deadline: InstantValue,
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(route.clone()),
        operation_id: Some(operation.to_vec()),
        original_admin_certificate_sha256: Some(admin.to_vec()),
        original_admin_enrollment_revision: Some(admin_revision),
        absolute_deadline: Some(wire_time(deadline)),
        action: Some(action),
    }
}
