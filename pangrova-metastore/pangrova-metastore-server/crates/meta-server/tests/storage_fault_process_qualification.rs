#![cfg(unix)]
#![recursion_limit = "256"]
//! Real compiled `meta-server` OS-process storage and basic fault
//! qualification. Each case launches the actual production binary with
//! pinned mTLS, commits real root metadata over the production RPC, stops the
//! process with SIGKILL or a corrupted/read-only storage tree, and verifies
//! acknowledged state survives or startup fails closed.
//!
//! The fixtures deliberately live only in per-test temporary directories.
//! Nothing here constitutes full production S12 qualification: disk-full,
//! slow-disk/latency injection, long-run S2 stability, live-mutation fault
//! injection and physical clock uncertainty remain open.
use meta_protocol::{
    bootstrap_model::RootBootstrapManifest,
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
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Child, ChildStderr, Command, ExitStatus, Stdio},
    sync::mpsc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "support/pki.rs"]
mod pki;

const BIN: &str = env!("CARGO_BIN_EXE_meta-server");
const ROOT_GROUP: &[u8] = b"root";
const GROUP_COMPONENT: &str = "group-root";
const PROCESS_INCARNATION: &[u8] = b"proc-0";

struct TempRoot(PathBuf);
impl Drop for TempRoot {
    fn drop(&mut self) {
        force_remove_dir_all(&self.0);
    }
}

fn force_remove_dir_all(path: &Path) {
    if fs::remove_dir_all(path).is_ok() {
        return;
    }
    fn make_accessible(path: &Path) {
        let Ok(metadata) = fs::symlink_metadata(path) else {
            return;
        };
        if metadata.file_type().is_symlink() {
            return;
        }
        if metadata.is_dir() {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
            if let Ok(entries) = fs::read_dir(path) {
                for entry in entries.flatten() {
                    make_accessible(&entry.path());
                }
            }
        } else {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }
    }
    make_accessible(path);
    let _ = fs::remove_dir_all(path);
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn private_dir(path: &Path) -> PathBuf {
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(path).unwrap();
    fs::canonicalize(path).unwrap()
}

fn private_file(path: &Path, bytes: &[u8]) {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true).mode(0o600);
    options.open(path).unwrap().write_all(bytes).unwrap();
}

fn now_utc() -> InstantValue {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    InstantValue {
        epoch_second: i64::try_from(duration.as_secs()).unwrap(),
        nano: (duration.subsec_nanos() / 1000) * 1000,
    }
}

fn shift(time: InstantValue, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: time.epoch_second + seconds,
        nano: time.nano,
    }
}

fn reserve_ports(count: usize) -> Vec<TcpListener> {
    (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect()
}

fn reserve_addrs(count: usize) -> Vec<SocketAddr> {
    let sockets = reserve_ports(count);
    let addrs = sockets
        .iter()
        .map(|socket| socket.local_addr().unwrap())
        .collect();
    drop(sockets);
    addrs
}

fn path_arg(path: &Path) -> String {
    path.display().to_string()
}

struct Fixture {
    _root: TempRoot,
    dir: PathBuf,
    cluster: Vec<u8>,
    user_addr: SocketAddr,
    user_leaf: [u8; 32],
    admin_cert: [u8; 32],
    readonly_cert: [u8; 32],
    key_sha: [u8; 32],
    manifest: PathBuf,
    genesis: PathBuf,
    key_path: PathBuf,
    provider_addr: SocketAddr,
    provider_cert: [u8; 32],
    _provider_socket: TcpListener,
    config: PathBuf,
}

fn write_node_config(
    cert_dir: &Path,
    storage_root: &Path,
    config_path: &Path,
    cluster: &[u8],
    node_id: u64,
    peer_addr: SocketAddr,
    user_addr: SocketAddr,
    provider_addr: SocketAddr,
    provider_cert: [u8; 32],
) {
    let value = meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state_model::max_state_value_bytes().unwrap());
    let key = meta_protocol::state_model::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    let config = serde_json::json!({
        "cluster_incarnation_hex": hex(cluster),
        "storage_root": storage_root,
        "peer_bind": peer_addr.to_string(),
        "tls": {
            "ca_pem": cert_dir.join("ca.pem"),
            "certificate_pem": cert_dir.join(format!("peer-{node_id}.pem")),
            "private_key_pem": cert_dir.join(format!("peer-{node_id}.key"))
        },
        "authority": {
            "kind": "root",
            "user_listener": {
                "bind": user_addr.to_string(),
                "tls": {
                    "ca_pem": cert_dir.join("ca.pem"),
                    "certificate_pem": cert_dir.join(format!("user-{node_id}.pem")),
                    "private_key_pem": cert_dir.join(format!("user-{node_id}.key"))
                },
                "requests": 16,
                "per_connection": 8,
                "admin_requests": 8,
                "provider_control_requests": 2,
                "admission": {
                    "max_connections": 8,
                    "worker_list_sessions": 4,
                    "worker_scan_bytes": 8388608,
                    "catalog_sessions": 2,
                    "catalog_capture_records": 512,
                    "catalog_capture_bytes": 8388608,
                    "catalog_total_bytes": 100663296,
                    "catalog_workflow_millis": 60000,
                    "source_requests": 4,
                    "source_bootstrap_requests": 1,
                    "group_provision_requests": 1,
                    "query_journal_requests": 4,
                    "task_window_requests": 4
                }
            },
            "backup_provider": {
                "https_uri": format!("https://{provider_addr}"),
                "dns_name": "127.0.0.1",
                "certificate_sha256_hex": hex(&provider_cert),
                "ca_pem": cert_dir.join("ca.pem"),
                "admin_certificate_pem": cert_dir.join("backup-admin.pem"),
                "admin_private_key_pem": cert_dir.join("backup-admin.key"),
                "max_captured_witness_bytes": 269485865u64,
                "captured_witness_spool_bytes": 1094851748u64,
                "captured_witness_scope_bytes": 1094851748u64
            }
        },
        "host": {
            "max_groups": 2,
            "blocking_workers": 4,
            "peer_requests": 8,
            "max_per_connection": 4,
            "max_raft_queue_slots": 128,
            "max_buffered_payload_bytes": 4294967296u64,
            "connect_ms": 1000,
            "peer_rpc_ms": 2000,
            "startup_ms": 60000,
            "shutdown_ms": 30000,
            "peer_recovery_requests": 2,
            "peer_role_requests": 2,
            "root_directory_requests": 4,
            "provider_io_workers": 2,
            "recovery_operation_ms": 120000,
            "ack_persistence_ms": 5000
        },
        "groups": [{
            "group_id_hex": hex(ROOT_GROUP),
            "node_id": node_id,
            "storage_generation": 1,
            "directory_component": GROUP_COMPONENT,
            "storage": {
                "batch_entries": 512,
                "batch_key_bytes": 4096,
                "batch_value_bytes": value.max(4 * 1024 * 1024),
                "batch_total_bytes": 64 * 1024 * 1024,
                "log_entries": 128,
                "log_bytes": 8 * 1024 * 1024,
                "log_page_entries": 2,
                "log_page_bytes": 3 * 1024 * 1024,
                "recovery_ms": 60000,
                "max_live_index": 4096,
                "max_live_term": 1024,
                "max_entry_payload_bytes": 2 * 1024 * 1024 + 256,
                "max_command_bytes": 2 * 1024 * 1024,
                "supported_features": 201,
                "membership": {
                    "max_configs": 4,
                    "max_voters_per_config": 16,
                    "max_nodes": 32,
                    "max_endpoint_bytes": 256,
                    "max_payload_bytes": 4096
                },
                "apply": {
                    "max_anchors": 16,
                    "max_receipt_bytes": 32768,
                    "scan_records": 17,
                    "scan_bytes": record.max(2 * 1024 * 1024)
                },
                "snapshot": {
                    "max_manifest_bytes": 65536,
                    "max_records": 512,
                    "max_stream_bytes": 16 * 1024 * 1024,
                    "max_key_bytes": 2048,
                    "max_value_bytes": value
                },
                "artifact": {
                    "stage_records": 16,
                    "stage_bytes": mutation.max(2 * 1024 * 1024),
                    "artifact_files": 32,
                    "artifact_bytes": 64 * 1024 * 1024,
                    "max_inactive_records": 1024,
                    "max_inactive_bytes": 32 * 1024 * 1024,
                    "gc_records": 16,
                    "gc_bytes": mutation.max(2 * 1024 * 1024),
                    "uniqueness_records": 512,
                    "uniqueness_bytes": 16 * 1024 * 1024
                }
            },
            "raft": {
                "election_min_ms": 150,
                "election_max_ms": 300,
                "heartbeat_ms": 50,
                "heartbeat_min_ms": 10,
                "install_snapshot_timeout_ms": 10000,
                "max_payload_entries": 2,
                "max_append_entries": 2,
                "replication_lag_threshold": 64,
                "snapshot_logs_since_last": 64,
                "snapshot_max_chunk_size": 65536,
                "max_in_snapshot_log_to_keep": 16,
                "purge_batch_size": 8,
                "api_channel_size": 16,
                "api_batch_capacity": 2,
                "api_batch_linger_ms": 0,
                "notification_channel_size": 16,
                "state_machine_channel_size": 16
            }
        }]
    });
    private_file(config_path, &serde_json::to_vec(&config).unwrap());
}

fn setup_fixture(name: &str) -> Fixture {
    let base = std::env::temp_dir().join(format!(
        "pangrova-storage-fault-{name}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = private_dir(&base);
    pki::write_ca(&dir);
    let mut sockets = reserve_ports(3);
    let provider_socket = sockets.pop().unwrap();
    let provider_addr = provider_socket.local_addr().unwrap();
    let user_addr = sockets.pop().unwrap().local_addr().unwrap();
    let peer_addr = sockets.pop().unwrap().local_addr().unwrap();
    drop(sockets);

    let cluster = format!("storage-fault-{name}").into_bytes();
    let admin_cert = pki::issue_cert(&dir, "admin");
    let _backup_admin = pki::issue_cert(&dir, "backup-admin");
    let provider_cert = pki::issue_cert(&dir, "provider");
    let _unauthorized = pki::issue_cert(&dir, "unauthorized");
    let peer_leaf = pki::issue_cert(&dir, "peer-0");
    let user_leaf = pki::issue_cert(&dir, "user-0");
    let readonly_cert = pki::issue_cert(&dir, "readonly-probe");
    let op_key = pki::operator_key(&dir);
    let key_sha: [u8; 32] = Sha256::digest(op_key).into();

    let descriptor = GroupDescriptor {
        cluster_incarnation: cluster.clone(),
        group_id: ROOT_GROUP.to_vec(),
        replica_nodes: vec![ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: cluster.clone(),
                group_id: ROOT_GROUP.to_vec(),
                node_id: 0,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: "zone-0".into(),
            peer_endpoint: format!("https://{peer_addr}"),
            peer_certificate_sha256: peer_leaf,
            process_incarnation: PROCESS_INCARNATION.to_vec(),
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
    let now = now_utc();
    let body = RootGenesisBody {
        operator_signer_sha256: key_sha,
        group: descriptor.clone(),
        admin: RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: cluster.clone(),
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
            key_prefix: "storage-fault/root".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let command = RootGenesisCommand::from_body(&body).unwrap();
    let genesis = dir.join("genesis.bin");
    private_file(&genesis, &command.canonical_body);
    let manifest_body = RootBootstrapManifest {
        descriptor,
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(now, -2),
        expires_at: shift(now, 300),
    };
    let manifest = pki::sign_manifest(&dir, &manifest_body.canonical_bytes().unwrap());
    let key_path = dir.join("operator.pub");
    let storage_root = private_dir(&dir.join("node-0"));
    let config = dir.join("config-0.json");
    write_node_config(
        &dir,
        &storage_root,
        &config,
        &cluster,
        0,
        peer_addr,
        user_addr,
        provider_addr,
        provider_cert,
    );
    Fixture {
        _root: TempRoot(dir.clone()),
        dir,
        cluster,
        user_addr,
        user_leaf,
        admin_cert,
        readonly_cert,
        key_sha,
        manifest,
        genesis,
        key_path,
        provider_addr,
        provider_cert,
        _provider_socket: provider_socket,
        config,
    }
}

struct ManagedProcess {
    child: Option<Child>,
    label: String,
}
impl ManagedProcess {
    fn spawn(mut command: Command, label: String) -> Self {
        command.stdout(Stdio::null()).stderr(Stdio::piped());
        let child = command
            .spawn()
            .unwrap_or_else(|error| panic!("spawn actual meta-server process for {label}: {error}"));
        Self {
            child: Some(child),
            label,
        }
    }
    fn pid(&self) -> u32 {
        self.child.as_ref().expect("running process").id()
    }
    fn take_stderr(&mut self) -> ChildStderr {
        self.child
            .as_mut()
            .expect("running process")
            .stderr
            .take()
            .expect("stderr piped")
    }
    fn stop_gracefully(&mut self, timeout: Duration) {
        let mut child = self.child.take().expect("running process");
        let pid = child.id();
        let sent = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("send SIGTERM");
        assert!(sent.success(), "SIGTERM failed for {}", self.label);
        let deadline = Instant::now() + timeout;
        let status = loop {
            match child.try_wait().expect("poll child exit") {
                Some(status) => break status,
                None => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        panic!("{} did not exit within {timeout:?}", self.label);
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        };
        assert!(
            status.success(),
            "{} exited non-zero on SIGTERM: {status:?}",
            self.label
        );
    }
    fn kill_abruptly(&mut self, timeout: Duration) -> ExitStatus {
        let mut child = self.child.take().expect("running process");
        let pid = child.id();
        let sent = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .expect("send SIGKILL");
        assert!(sent.success(), "SIGKILL failed for {}", self.label);
        let deadline = Instant::now() + timeout;
        loop {
            match child.try_wait().expect("poll child exit") {
                Some(status) => {
                    assert!(
                        !status.success(),
                        "{} unexpectedly reported success after SIGKILL: {status:?}",
                        self.label
                    );
                    assert_eq!(
                        status.signal(),
                        Some(9),
                        "{} was not terminated by SIGKILL: {status:?}",
                        self.label
                    );
                    return status;
                }
                None => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        panic!("{} did not terminate after SIGKILL within {timeout:?}", self.label);
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        }
    }
}
impl Drop for ManagedProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let pid = child.id();
            let _ = Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status();
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn await_listener_ready(stderr: ChildStderr, timeout: Duration) -> Option<u64> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        let mut notified = false;
        for line in reader.lines().map_while(Result::ok) {
            if std::env::var_os("PANGROVA_META_TEST_CHILD_STDERR").is_some() {
                eprintln!("[child-stderr] {line}");
            }
            if !notified {
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) {
                    match value.get("event").and_then(|event| event.as_str()) {
                        Some("listener_ready") => {
                            let index = value.get("applied_index").and_then(|index| index.as_u64());
                            let _ = tx.send(Ok(index));
                            notified = true;
                        }
                        Some("startup_failed") => {
                            let _ = tx.send(Err(line));
                            notified = true;
                        }
                        _ => {}
                    }
                }
            }
        }
        if !notified {
            let _ = tx.send(Err("child stderr closed before listener_ready".to_string()));
        }
    });
    match rx.recv_timeout(timeout) {
        Ok(Ok(index)) => index,
        Ok(Err(line)) => panic!("meta-server startup failed: {line}"),
        Err(error) => panic!("timed out awaiting listener_ready: {error}"),
    }
}

fn spawn_fresh(fixture: &Fixture) -> ManagedProcess {
    let mut command = Command::new(BIN);
    let config = path_arg(&fixture.config);
    let root_hex = hex(ROOT_GROUP);
    let process_hex = hex(PROCESS_INCARNATION);
    let manifest = path_arg(&fixture.manifest);
    let genesis = path_arg(&fixture.genesis);
    let key = path_arg(&fixture.key_path);
    let key_hex = hex(&fixture.key_sha);
    command.args([
        "fresh-root",
        &config,
        &root_hex,
        &process_hex,
        &manifest,
        &genesis,
        &key,
        &key_hex,
    ]);
    ManagedProcess::spawn(command, "fresh-root".into())
}

fn spawn_serve(config: &Path, label: &str) -> ManagedProcess {
    let mut command = Command::new(BIN);
    let config_arg = path_arg(config);
    let root_hex = hex(ROOT_GROUP);
    let process_hex = hex(PROCESS_INCARNATION);
    command.args(["serve", &config_arg, &root_hex, &process_hex]);
    ManagedProcess::spawn(command, label.into())
}

async fn connect_channel(
    dir: &Path,
    addr: SocketAddr,
    client_name: &str,
) -> tonic::transport::Channel {
    let tls = tonic::transport::ClientTlsConfig::new()
        .domain_name("127.0.0.1")
        .ca_certificate(tonic::transport::Certificate::from_pem(
            fs::read(dir.join("ca.pem")).unwrap(),
        ))
        .identity(tonic::transport::Identity::from_pem(
            fs::read(dir.join(format!("{client_name}.pem"))).unwrap(),
            fs::read(dir.join(format!("{client_name}.key"))).unwrap(),
        ));
    tonic::transport::Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap()
}

fn root_wire_route(cluster: &[u8], directory_rev: u64) -> wire::ReadRoute {
    wire::ReadRoute {
        cluster_incarnation: cluster.to_vec(),
        group_id: ROOT_GROUP.to_vec(),
        scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
        owner_epoch: Some(1),
        directory_revision: Some(directory_rev),
        authority_epoch: Some(1),
    }
}

fn enroll_backup_provider_request(
    cluster: &[u8],
    directory_rev: u64,
    admin_cert: [u8; 32],
    op_id: &[u8],
    target_cert: [u8; 32],
    logical_id: &str,
    process_incarnation: &str,
    deadline: InstantValue,
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(root_wire_route(cluster, directory_rev)),
        operation_id: Some(op_id.to_vec()),
        original_admin_certificate_sha256: Some(admin_cert.to_vec()),
        original_admin_enrollment_revision: Some(directory_rev),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(deadline.epoch_second),
            nano: Some(deadline.nano),
        }),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(
            wire::RootEnrollActor {
                certificate_sha256: target_cert.to_vec(),
                role: 5, // RootActorRole::BackupProvider (non-admin, read-only on ROOT_DIRECTORY_SCOPE)
                logical_id: logical_id.to_string(),
                process_incarnation: process_incarnation.to_string(),
                worker_admission_domain_id: None,
                qualified_worker_pool_id: None,
                allowed_scope_ids: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
                registry_authority_epoch: Some(1),
            },
        )),
    }
}

async fn commit_readonly_actor(
    fixture: &Fixture,
    genesis_rev: u64,
    operation_id: &[u8],
) -> (wire::RootRecoveryMutationRequest, wire::RootActorMutationReceipt) {
    let channel = connect_channel(&fixture.dir, fixture.user_addr, "admin").await;
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(channel);
    let request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        operation_id,
        fixture.readonly_cert,
        "readonly-probe",
        "readonly-probe-inc",
        shift(now_utc(), 120),
    );
    let response = client
        .mutate_root_recovery(request.clone())
        .await
        .expect("execute real production root enrollment RPC")
        .into_inner();
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt)) = response.result else {
        panic!("expected committed RootActorMutationReceipt, got {response:?}");
    };
    assert_eq!(receipt.certificate_sha256, fixture.readonly_cert.to_vec());
    assert_eq!(receipt.active, Some(true));
    assert!(
        receipt.applied_revision.unwrap() > genesis_rev,
        "commit did not advance durable revision: {receipt:?}"
    );
    (request, receipt)
}

async fn resolve_actor_receipt(
    dir: &Path,
    user_addr: SocketAddr,
    original: &wire::RootRecoveryMutationRequest,
) -> wire::RootActorMutationReceipt {
    let channel = connect_channel(dir, user_addr, "admin").await;
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(channel);
    let deadline = shift(now_utc(), 10);
    let resolved = client
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(original.clone()),
            status_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(deadline.epoch_second),
                nano: Some(deadline.nano),
            }),
        })
        .await
        .expect("execute production resolve_root_recovery_operation")
        .into_inner();
    match resolved.result {
        Some(wire::resolve_root_recovery_operation_response::Result::Actor(receipt)) => receipt,
        other => panic!("original committed root actor receipt is not readable: {other:?}"),
    }
}

fn run_probe_ready(
    dir: &Path,
    user_addr: SocketAddr,
    server_leaf: [u8; 32],
    client_name: &str,
    cluster: &[u8],
    directory_rev: u64,
    timeout_ms: u64,
) -> std::process::Output {
    Command::new(BIN)
        .args([
            "probe-ready",
            &format!("https://{user_addr}"),
            "127.0.0.1",
            &hex(&server_leaf),
            &path_arg(&dir.join("ca.pem")),
            &path_arg(&dir.join(format!("{client_name}.pem"))),
            &path_arg(&dir.join(format!("{client_name}.key"))),
            &hex(cluster),
            &hex(ROOT_GROUP),
            &hex(ROOT_DIRECTORY_SCOPE),
            "1",
            &directory_rev.to_string(),
            "1",
            &timeout_ms.to_string(),
        ])
        .output()
        .expect("execute meta-server probe-ready")
}

fn expect_serve_startup_failure(config: &Path, label: &str, timeout: Duration) -> String {
    let mut command = Command::new(BIN);
    let config_arg = path_arg(config);
    let root_hex = hex(ROOT_GROUP);
    let process_hex = hex(PROCESS_INCARNATION);
    command.args(["serve", &config_arg, &root_hex, &process_hex]);
    command.stdout(Stdio::null()).stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {label}: {error}"));
    let stderr = child.stderr.take().expect("stderr piped");
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let lines: Vec<String> = BufReader::new(stderr)
            .lines()
            .map_while(Result::ok)
            .collect();
        let _ = tx.send(lines.join("\n"));
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait().expect("poll child exit") {
            Some(status) => break status,
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let diagnostics = rx.recv_timeout(Duration::from_secs(5)).unwrap_or_default();
                    panic!(
                        "{label}: meta-server serve did not fail closed within {timeout:?}; stderr={diagnostics}"
                    );
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    };
    let diagnostics = rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap_or_else(|error| panic!("{label}: read child stderr: {error}"));
    let _ = reader.join();
    if std::env::var_os("PANGROVA_META_TEST_CHILD_STDERR").is_some() {
        eprintln!("[startup-failure] {label}: {diagnostics}");
    }
    assert!(
        !status.success(),
        "{label}: expected non-zero exit on damaged/read-only storage, got {status:?}; stderr={diagnostics}"
    );
    assert!(
        status.signal().is_none(),
        "{label}: expected ordinary fail-closed error exit, not signal {status:?}; stderr={diagnostics}"
    );
    assert!(
        !diagnostics.contains("\"event\":\"listener_ready\""),
        "{label}: emitted listener_ready despite failed storage: {diagnostics}"
    );
    assert!(
        diagnostics.contains("\"event\":\"startup_begin\""),
        "{label}: missing startup_begin lifecycle event: {diagnostics}"
    );
    assert!(
        diagnostics.contains("Error:"),
        "{label}: missing explicit production startup error: {diagnostics}"
    );
    diagnostics
}

fn collect_modes(path: &Path, entries: &mut Vec<(PathBuf, u32)>) {
    let metadata = fs::symlink_metadata(path).unwrap();
    assert!(
        !metadata.file_type().is_symlink(),
        "fixture tree must not contain symlinks: {}",
        path.display()
    );
    entries.push((path.to_owned(), metadata.permissions().mode()));
    if metadata.is_dir() {
        let mut children: Vec<PathBuf> = fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        children.sort();
        for child in children {
            collect_modes(&child, entries);
        }
    }
}

struct ReadOnlyTree {
    entries: Vec<(PathBuf, u32)>,
}
impl ReadOnlyTree {
    fn apply(root: &Path) -> Self {
        let mut entries = Vec::new();
        collect_modes(root, &mut entries);
        for (path, mode) in entries.iter().rev() {
            fs::set_permissions(path, fs::Permissions::from_mode(mode & !0o222)).unwrap();
        }
        Self { entries }
    }
    fn restore(&mut self) {
        let entries = std::mem::take(&mut self.entries);
        for (path, mode) in entries {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        }
    }
}
impl Drop for ReadOnlyTree {
    fn drop(&mut self) {
        if self.entries.is_empty() {
            return;
        }
        let entries = std::mem::take(&mut self.entries);
        for (path, mode) in entries {
            let _ = fs::set_permissions(&path, fs::Permissions::from_mode(mode));
        }
    }
}

fn copy_tree(source: &Path, destination: &Path) {
    let metadata = fs::symlink_metadata(source).unwrap();
    assert!(metadata.is_dir(), "expected directory {}", source.display());
    fs::create_dir(destination).unwrap();
    let mut children: Vec<PathBuf> = fs::read_dir(source)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    children.sort();
    for child in children {
        let child_metadata = fs::symlink_metadata(&child).unwrap();
        let target = destination.join(child.file_name().unwrap());
        if child_metadata.is_dir() {
            copy_tree(&child, &target);
        } else {
            assert!(child_metadata.is_file(), "unexpected non-file {}", child.display());
            fs::copy(&child, &target).unwrap();
            fs::set_permissions(
                &target,
                fs::Permissions::from_mode(child_metadata.permissions().mode()),
            )
            .unwrap();
        }
    }
    fs::set_permissions(
        destination,
        fs::Permissions::from_mode(metadata.permissions().mode()),
    )
    .unwrap();
}

fn durable_fingerprint(root: &Path) -> BTreeMap<String, (u64, [u8; 32])> {
    fn walk(base: &Path, current: &Path, out: &mut BTreeMap<String, (u64, [u8; 32])>) {
        let Ok(entries) = fs::read_dir(current) else {
            return;
        };
        let mut paths: Vec<PathBuf> = entries.map(|entry| entry.unwrap().path()).collect();
        paths.sort();
        for path in paths {
            let metadata = fs::symlink_metadata(&path).unwrap();
            let relative = path
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if metadata.is_dir() {
                out.insert(format!("{relative}/"), (0, [0; 32]));
                walk(base, &path, out);
            } else if metadata.is_file() {
                let name = path.file_name().unwrap().to_string_lossy();
                // RocksDB writes diagnostic LOG artifacts on every open; they
                // are not durable state. LOCK is an empty advisory lock file.
                if name == "LOG" || name.starts_with("LOG.") || name == "LOCK" {
                    continue;
                }
                let bytes = fs::read(&path).unwrap();
                out.insert(relative, (bytes.len() as u64, Sha256::digest(&bytes).into()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn find_wal_files(group_dir: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(group_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension().is_some_and(|extension| extension == std::ffi::OsStr::new("log"))
                && path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(|stem| !stem.is_empty() && stem.bytes().all(|byte| byte.is_ascii_digit()))
        })
        .collect();
    paths.sort();
    paths
}

fn find_manifest_files(group_dir: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(group_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("MANIFEST-"))
        })
        .collect();
    paths.sort();
    paths
}

fn flip_byte(path: &Path, offset: usize) {
    let mut bytes = fs::read(path).unwrap();
    assert!(
        bytes.len() > offset + 1,
        "durable fixture file {} is too short for corruption",
        path.display()
    );
    bytes[offset] ^= 0xff;
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();
}

fn truncate_file(path: &Path, new_len: u64) {
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_len(new_len).unwrap();
    file.sync_all().unwrap();
}

fn prepare_isolated_copy(
    fixture: &Fixture,
    backup_group: &Path,
    name: &str,
) -> (PathBuf, PathBuf, SocketAddr) {
    let storage_root = private_dir(&fixture.dir.join(format!("scenario-{name}")));
    copy_tree(backup_group, &storage_root.join(GROUP_COMPONENT));
    let config = fixture.dir.join(format!("config-{name}.json"));
    let addrs = reserve_addrs(2);
    write_node_config(
        &fixture.dir,
        &storage_root,
        &config,
        &fixture.cluster,
        0,
        addrs[0],
        addrs[1],
        fixture.provider_addr,
        fixture.provider_cert,
    );
    (storage_root, config, addrs[1])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_commit_survives_sigkill_and_ordinary_serve_restart() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_fixture("sigkill-restart");
    let mut process = spawn_fresh(&fixture);
    let first_pid = process.pid();
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root must emit committed genesis applied index");
    assert!(genesis_rev >= 1, "fresh root genesis revision must be positive");

    let (original_request, original_receipt) =
        commit_readonly_actor(&fixture, genesis_rev, b"storage-fault-sigkill-1").await;
    let pre_crash_receipt = resolve_actor_receipt(&fixture.dir, fixture.user_addr, &original_request).await;
    assert_eq!(pre_crash_receipt, original_receipt);

    process.kill_abruptly(Duration::from_secs(10));
    assert_ne!(first_pid, 0);

    let mut restarted = spawn_serve(&fixture.config, "serve-after-sigkill");
    assert_ne!(
        restarted.pid(),
        first_pid,
        "restart must be a fresh OS process"
    );
    let _ = await_listener_ready(restarted.take_stderr(), Duration::from_secs(30));

    let survived_receipt = resolve_actor_receipt(&fixture.dir, fixture.user_addr, &original_request).await;
    assert_eq!(
        survived_receipt, original_receipt,
        "RPO=0 violation: acknowledged root actor receipt changed after SIGKILL and ordinary serve restart"
    );

    let probe = run_probe_ready(
        &fixture.dir,
        fixture.user_addr,
        fixture.user_leaf,
        "readonly-probe",
        &fixture.cluster,
        genesis_rev,
        3000,
    );
    assert!(
        probe.status.success(),
        "post-SIGKILL probe-ready failed: {}",
        String::from_utf8_lossy(&probe.stderr)
    );
    let probe_json: serde_json::Value = serde_json::from_slice(&probe.stdout).unwrap();
    assert_eq!(probe_json["ready"], serde_json::json!(true));
    assert!(
        probe_json["applied_index"].as_u64().unwrap() >= original_receipt.applied_revision.unwrap(),
        "readiness applied index rolled behind committed receipt: {probe_json}"
    );
    restarted.stop_gracefully(Duration::from_secs(20));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupted_truncated_and_deleted_storage_files_fail_closed_without_replacement() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_fixture("corruption");
    let mut process = spawn_fresh(&fixture);
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root must emit committed genesis applied index");
    let (original_request, original_receipt) =
        commit_readonly_actor(&fixture, genesis_rev, b"storage-fault-corruption-1").await;
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &original_request).await,
        original_receipt
    );
    process.kill_abruptly(Duration::from_secs(10));

    let backup_root = private_dir(&fixture.dir.join("committed-backup"));
    let backup_group = backup_root.join(GROUP_COMPONENT);
    copy_tree(&fixture.dir.join("node-0").join(GROUP_COMPONENT), &backup_group);

    // An unmodified copy proves the isolated copy/config/port harness itself
    // recovers the original committed state before fault mutations begin.
    let (intact_storage, intact_config, intact_user_addr) =
        prepare_isolated_copy(&fixture, &backup_group, "intact-control");
    assert!(intact_storage.join(GROUP_COMPONENT).is_dir());
    let mut intact = spawn_serve(&intact_config, "serve-intact-copy-control");
    let _ = await_listener_ready(intact.take_stderr(), Duration::from_secs(30));
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, intact_user_addr, &original_request).await,
        original_receipt,
        "intact control copy did not recover original receipt"
    );
    intact.stop_gracefully(Duration::from_secs(20));

    let mut expectations: Vec<(&str, &str)> = vec![
        ("corrupt_wal", "corrupted WAL"),
        ("truncate_manifest", "truncated MANIFEST"),
        ("delete_current", "deleted CURRENT"),
        ("delete_wal", "deleted WAL"),
    ];
    for (mode, description) in expectations.drain(..) {
        let (storage_root, config, _) = prepare_isolated_copy(&fixture, &backup_group, mode);
        let group_dir = storage_root.join(GROUP_COMPONENT);
        match mode {
            "corrupt_wal" => {
                let wals = find_wal_files(&group_dir);
                assert!(!wals.is_empty(), "{mode}: fixture did not produce real WAL files");
                flip_byte(wals.last().unwrap(), 8);
            }
            "truncate_manifest" => {
                let manifests = find_manifest_files(&group_dir);
                assert!(
                    !manifests.is_empty(),
                    "{mode}: fixture did not produce a MANIFEST"
                );
                let manifest = manifests.last().unwrap();
                let len = fs::metadata(manifest).unwrap().len();
                assert!(len > 16, "{mode}: MANIFEST too short to truncate");
                truncate_file(manifest, len / 2);
            }
            "delete_current" => {
                fs::remove_file(group_dir.join("CURRENT")).unwrap();
            }
            "delete_wal" => {
                let wals = find_wal_files(&group_dir);
                assert!(!wals.is_empty(), "{mode}: fixture did not produce real WAL files");
                for wal in wals {
                    fs::remove_file(wal).unwrap();
                }
            }
            other => unreachable!("unknown corruption mode {other}"),
        }
        let before = durable_fingerprint(&group_dir);
        let diagnostics = expect_serve_startup_failure(
            &config,
            description,
            Duration::from_secs(20),
        );
        let expected_failure = match mode {
            "corrupt_wal" => "checksum mismatch",
            "truncate_manifest" => "unexpected group column-family roster",
            "delete_current" => "group storage directory I/O",
            "delete_wal" => "durable group identity mismatch",
            other => unreachable!("unknown corruption mode {other}"),
        };
        assert!(
            diagnostics.contains(expected_failure),
            "{description}: startup did not fail for the mutated durable file ({expected_failure}); diagnostics={diagnostics}"
        );
        assert!(
            !diagnostics.contains("\"event\":\"listener_ready\""),
            "{description}: readiness synthesized: {diagnostics}"
        );
        let after = durable_fingerprint(&group_dir);
        assert_eq!(
            after, before,
            "{description}: failed startup rewrote or created durable storage state instead of preserving the corrupted fixture"
        );
        if mode == "delete_current" {
            assert!(
                !group_dir.join("CURRENT").exists(),
                "{description}: CURRENT was recreated in an empty replacement state"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_only_storage_fails_safe_then_recovers_prior_state_after_permission_restore() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_fixture("read-only");
    let mut process = spawn_fresh(&fixture);
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root must emit committed genesis applied index");
    let (original_request, original_receipt) =
        commit_readonly_actor(&fixture, genesis_rev, b"storage-fault-read-only-1").await;
    process.kill_abruptly(Duration::from_secs(10));

    let storage_root = fixture.dir.join("node-0");
    let group_dir = storage_root.join(GROUP_COMPONENT);
    let durable_before = durable_fingerprint(&group_dir);
    let mut read_only = ReadOnlyTree::apply(&storage_root);
    let diagnostics =
        expect_serve_startup_failure(&fixture.config, "serve-with-read-only-storage", Duration::from_secs(20));
    assert!(
        diagnostics.contains("Permission denied") || diagnostics.contains("Read-only file system"),
        "read-only storage did not fail with an OS write-denial diagnostic: {diagnostics}"
    );
    assert!(
        !diagnostics.contains("\"event\":\"listener_ready\""),
        "read-only storage startup emitted readiness: {diagnostics}"
    );
    assert_eq!(
        durable_fingerprint(&group_dir),
        durable_before,
        "failed read-only startup altered durable storage state"
    );
    read_only.restore();

    let mut recovered = spawn_serve(&fixture.config, "serve-after-permission-restore");
    let _ = await_listener_ready(recovered.take_stderr(), Duration::from_secs(30));
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &original_request).await,
        original_receipt,
        "prior committed receipt did not survive fail-safe read-only attempt"
    );
    recovered.stop_gracefully(Duration::from_secs(20));
}

