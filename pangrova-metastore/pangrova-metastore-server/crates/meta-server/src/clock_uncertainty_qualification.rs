//! S12 physical clock uncertainty/skew qualification at the real MetaServer
//! runtime and pinned mTLS service surface. It uses the actual production
//! runtime, RocksDB groups, peer/user listeners and typed services with only
//! the injected `TrustedReadClock` controlled by the qualification fixture.
//! Production `meta-server` uses `SystemReadClock`, which rejects local wall
//! regression; this fixture covers bounded forward steps, regression errors
//! and a restart whose fresh clock starts behind the persisted committed
//! clock floor.
use super::{
    config::OperatorConfig, current_root_authority::CurrentRootAuthority,
    runtime::{self, RootStart},
    system_clock::SystemReadClock,
};
use meta_protocol::{
    bootstrap_model::{RootBootstrapManifest, VerifiedRootBootstrap},
    command_model::InstantValue,
    immutable_root_ref::ObjectProvider,
    receipt_archive_model::transfer::ArchiveNamespace,
    root_directory_model::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    root_genesis::{RootGenesisBody, RootGenesisCommand},
    rpc as wire,
    state_model::{GroupPlacementIdentity, ReceiptBudget},
    storage_model::PersistedLogId,
};
use meta_raft::state_machine::TrustedReadClock;
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

#[path = "../tests/support/pki.rs"]
mod pki;

const CLUSTER: &[u8] = b"actual-clock-uncertainty-root";
const GROUP: &[u8] = b"root";

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn private(path: &Path) {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path).unwrap();
}

fn hex(v: &[u8]) -> String {
    v.iter().map(|b| format!("{b:02x}")).collect()
}

fn shift(t: InstantValue, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second.checked_add(seconds).unwrap(),
        nano: t.nano,
    }
}

fn wire_time(t: InstantValue) -> wire::AnchorInstant {
    wire::AnchorInstant {
        epoch_second: Some(t.epoch_second),
        nano: Some(t.nano),
    }
}

struct ControlledClock {
    state: Mutex<ClockState>,
}
struct ClockState {
    value: InstantValue,
    last: Option<InstantValue>,
}
impl ControlledClock {
    fn new(value: InstantValue) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ClockState { value, last: None }),
        })
    }
    fn value(&self) -> InstantValue {
        self.state.lock().unwrap().value
    }
    fn advance(&self, seconds: i64) -> InstantValue {
        let mut state = self.state.lock().unwrap();
        state.value = shift(state.value, seconds);
        state.value
    }
    fn set_to(&self, value: InstantValue) {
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

fn config(
    root: &Path,
    node: u64,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_cert: [u8; 32],
) -> OperatorConfig {
    let mut j = super::config_model::tests::fixture();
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
    let value = meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state_model::max_state_value_bytes().unwrap());
    let key = meta_protocol::state_model::max_state_key_bytes();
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

struct StartedRoot {
    serving: runtime::RunningUserHost,
    user_addr: SocketAddr,
}

async fn start_fresh_root(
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
        VerifiedRootBootstrap::verify(
            &signed,
            &operator_key,
            operator_sha,
            crypto.as_ref(),
            now,
        )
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
        Arc::new(CurrentRootAuthority::new(clock_trait.clone())),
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
    StartedRoot {
        serving,
        user_addr,
    }
}

async fn start_existing_root(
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
        Arc::new(CurrentRootAuthority::new(clock_trait.clone())),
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
    StartedRoot {
        serving,
        user_addr,
    }
}

async fn connect(dir: &Path, addr: SocketAddr, leaf: &str) -> Channel {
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

async fn read_actor(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>,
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

async fn mutate(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>,
    request: wire::RootRecoveryMutationRequest,
) -> wire::root_recovery_mutation_response::Result {
    let response = client
        .mutate_root_recovery(request)
        .await
        .expect("root recovery mutation transport")
        .into_inner();
    response.result.expect("root recovery mutation result")
}

async fn resolve(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>,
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

fn enroll_request(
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

fn anchor_request(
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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn actual_clock_forward_backward_skew_and_restart_floor_are_fail_closed() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let base = SystemReadClock::default().now().unwrap();
    let path = std::env::temp_dir().join(format!(
        "pangrova-clock-uncertainty-{}-{}",
        std::process::id(),
        base.epoch_second
    ));
    private(&path);
    let fixture = Fixture(fs::canonicalize(path).unwrap());
    let dir = &fixture.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    pki::issue_cert(dir, "backup-admin");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let sockets: Vec<TcpListener> = (0..3).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addrs: Vec<SocketAddr> = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
    let (peer_addr, user_addr, provider_addr) = (addrs[0], addrs[1], addrs[2]);
    drop(sockets);
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let clock = ControlledClock::new(base);
    let started = start_fresh_root(
        dir,
        admin_leaf,
        peer_addr,
        user_addr,
        provider_addr,
        provider_leaf,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect(dir, started.user_addr, "admin").await,
        );

    // Resolve the initial root directory revision from the real actor read.
    let mut route = None;
    for revision in 1..=32u64 {
        let candidate = wire::ReadRoute {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: GROUP.to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: Some(1),
            directory_revision: Some(revision),
            authority_epoch: Some(1),
        };
        if let wire::read_root_recovery_actor_response::Result::Actor(actor) =
            read_actor(&mut client, &candidate, shift(base, 10)).await
        {
            assert_eq!(actor.certificate_sha256, admin_leaf.to_vec());
            route = Some((candidate, actor.enrollment_revision.unwrap()));
            break;
        }
    }
    let (route, admin_revision) = route.expect("actual root directory route revision");

    // Baseline committed at wall time T0.
    let baseline_cert = pki::issue_cert(dir, "clock-baseline");
    let baseline_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        baseline_cert,
        b"clock-baseline",
        "clock-baseline",
        "clock-baseline-inc",
        shift(base, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(baseline_receipt) =
        mutate(&mut client, baseline_request.clone()).await
    else {
        panic!("baseline actor enrollment did not commit");
    };
    assert!(baseline_receipt.applied_revision.unwrap() > 0);

    // Bounded forward wall step (+60s): an old-deadline request is rejected,
    // fresh bounded work still commits, and previously committed receipts stay
    // exact and readable.
    let forward = clock.advance(60);
    let stale_cert = pki::issue_cert(dir, "clock-stale");
    let stale_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        stale_cert,
        b"clock-stale-deadline",
        "clock-stale",
        "clock-stale-inc",
        shift(base, 30),
    );
    match mutate(&mut client, stale_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(
                unavailable.reason, 4,
                "client clock behind server skew must fail as deadline"
            );
        }
        other => panic!("stale deadline accepted under forward skew: {other:?}"),
    }
    assert!(matches!(
        resolve(&mut client, &stale_request, shift(forward, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Missing(_)
    ));
    assert!(matches!(
        resolve(&mut client, &baseline_request, shift(forward, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Actor(r) if r == baseline_receipt
    ));
    let forward_cert = pki::issue_cert(dir, "clock-forward");
    let forward_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        forward_cert,
        b"clock-forward-ok",
        "clock-forward",
        "clock-forward-inc",
        shift(forward, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(forward_receipt) =
        mutate(&mut client, forward_request.clone()).await
    else {
        panic!("fresh deadline under bounded forward skew did not commit");
    };
    assert!(forward_receipt.applied_revision.unwrap() > baseline_receipt.applied_revision.unwrap());

    // A real bounded root-recovery lease expires at T_forward + 1s. Exact
    // replay of the original acquire receipt remains idempotent after expiry;
    // a new renewal must fail closed and never extend the lease.
    let acquire_request = anchor_request(
        &route,
        admin_leaf,
        admin_revision,
        b"clock-anchor-acquire",
        wire::root_recovery_mutation_request::Action::Acquire(wire::RootAcquireRecoveryAnchor {
            lease_millis: Some(1000),
        }),
        shift(forward, 30),
    );
    let wire::root_recovery_mutation_response::Result::Anchor(anchor_receipt) =
        mutate(&mut client, acquire_request.clone()).await
    else {
        panic!("root recovery anchor acquire did not commit");
    };
    let anchor = anchor_receipt.anchor.clone().expect("anchor presence");
    assert_eq!(anchor.expires_at, Some(wire_time(shift(forward, 1))));
    let expired = clock.advance(5);
    assert_eq!(expired, shift(forward, 5));
    let expired_acquire = mutate(&mut client, acquire_request.clone()).await;
    let wire::root_recovery_mutation_response::Result::Anchor(replayed_anchor) = expired_acquire else {
        panic!("exact original anchor receipt did not replay after expiry");
    };
    assert_eq!(replayed_anchor, anchor_receipt);
    let renew_request = anchor_request(
        &route,
        admin_leaf,
        admin_revision,
        b"clock-anchor-renew",
        wire::root_recovery_mutation_request::Action::Renew(wire::RootRenewRecoveryAnchor {
            expected_fencing_token: anchor.fencing_token,
            lease_millis: Some(1000),
        }),
        shift(expired, 30),
    );
    match mutate(&mut client, renew_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(
                unavailable.reason, 5,
                "expired root recovery anchor conflict expected"
            );
        }
        other => panic!("expired anchor renewal was admitted: {other:?}"),
    }
    assert!(matches!(
        resolve(&mut client, &acquire_request, shift(expired, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Anchor(r) if r == anchor_receipt
    ));

    // A trusted clock source that steps backward returns a regression error;
    // every deadline-dependent service observation is unavailable, no
    // mutation is admitted and no receipt changes. Returning to the last
    // accepted wall sample resumes service without unsafe state.
    clock.set_to(shift(expired, -30));
    let failed_cert = pki::issue_cert(dir, "clock-regressed");
    let failed_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        failed_cert,
        b"clock-regressed-write",
        "clock-regressed",
        "clock-regressed-inc",
        shift(expired, 30),
    );
    match mutate(&mut client, failed_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("clock regression admitted a mutation: {other:?}"),
    }
    match read_actor(&mut client, &route, shift(expired, 10)).await {
        wire::read_root_recovery_actor_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("clock regression admitted a read observation: {other:?}"),
    }
    clock.set_to(expired);
    assert!(matches!(
        resolve(&mut client, &baseline_request, shift(expired, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Actor(r) if r == baseline_receipt
    ));
    let recovered_cert = pki::issue_cert(dir, "clock-recovered");
    let recovered_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        recovered_cert,
        b"clock-recovered-write",
        "clock-recovered",
        "clock-recovered-inc",
        shift(expired, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(recovered_receipt) =
        mutate(&mut client, recovered_request.clone()).await
    else {
        panic!("write after clock recovery did not commit");
    };
    assert!(recovered_receipt.applied_revision.unwrap() > forward_receipt.applied_revision.unwrap());
    let committed_floor = expired;

    // Restart with a fresh clock object behind the persisted committed clock
    // floor (so in-memory monotonic regression state is empty). Reads and
    // writes must fail closed until the clock is at or ahead of that floor.
    drop(client);
    started.serving.shutdown().await.unwrap();
    let behind = shift(committed_floor, -120);
    let behind_clock = ControlledClock::new(behind);
    let restarted = start_existing_root(
        dir,
        peer_addr,
        user_addr,
        provider_addr,
        provider_leaf,
        behind_clock.clone(),
        crypto.clone(),
    )
    .await;
    let mut behind_client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect(dir, restarted.user_addr, "admin").await,
        );
    match read_actor(&mut behind_client, &route, shift(behind, 10)).await {
        wire::read_root_recovery_actor_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("restart with clock behind persisted floor admitted read: {other:?}"),
    }
    let behind_cert = pki::issue_cert(dir, "clock-behind");
    let behind_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        behind_cert,
        b"clock-behind-write",
        "clock-behind",
        "clock-behind-inc",
        shift(behind, 30),
    );
    match mutate(&mut behind_client, behind_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            assert_eq!(unavailable.reason, 8);
        }
        other => panic!("restart with clock behind persisted floor admitted mutation: {other:?}"),
    }
    // Move the restarted clock ahead of the persisted floor: prior committed
    // state is exact and new work commits.
    let restored = shift(committed_floor, 10);
    behind_clock.set_to(restored);
    assert!(matches!(
        resolve(&mut behind_client, &baseline_request, shift(restored, 10)).await,
        wire::resolve_root_recovery_operation_response::Result::Actor(r) if r == baseline_receipt
    ));
    let restored_cert = pki::issue_cert(dir, "clock-restored");
    let restored_request = enroll_request(
        &route,
        admin_leaf,
        admin_revision,
        restored_cert,
        b"clock-restored-write",
        "clock-restored",
        "clock-restored-inc",
        shift(restored, 30),
    );
    let wire::root_recovery_mutation_response::Result::Actor(restored_receipt) =
        mutate(&mut behind_client, restored_request).await
    else {
        panic!("write after clock exceeded persisted floor did not commit");
    };
    assert!(restored_receipt.applied_revision.unwrap() > recovered_receipt.applied_revision.unwrap());
    drop(behind_client);
    restarted.serving.shutdown().await.unwrap();
}
