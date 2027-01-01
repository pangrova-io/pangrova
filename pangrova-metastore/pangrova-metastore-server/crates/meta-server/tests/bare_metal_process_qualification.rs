#![recursion_limit = "256"]
//! Bare-metal five-gate OS-process qualification and S1 latency/throughput
//! measurements against the compiled `meta-server` executable.
//! Single-host multi-process tests exercise process identity, mTLS transport,
//! durability, quorum loss/rejoin, and isolation; they do not substitute for
//! cross-physical-host HA qualification.
use meta_protocol::{
    command::InstantValue,
    object::ObjectProvider,
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::RootBootstrapManifest,
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    rpc as wire,
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "../../testing/process_denied.rs"]
mod denied;
#[path = "../../testing/pki.rs"]
mod pki;

const DEFAULT_BIN: &str = env!("CARGO_BIN_EXE_meta-server");

/// Qualification may extract a verified release artifact and point the
/// process tests at that exact binary. Unset means the Cargo-built executable.
fn bin_path() -> PathBuf {
    match std::env::var_os("PANGROVA_META_TEST_BINARY") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(DEFAULT_BIN),
    }
}

struct TempRoot(PathBuf);
impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct ManagedProcess {
    child: Option<Child>,
    node_id: u64,
}
impl ManagedProcess {
    fn spawn(mut cmd: Command, node_id: u64) -> Self {
        cmd.stdout(Stdio::null()).stderr(Stdio::piped());
        let child = cmd.spawn().expect("spawn actual meta-server process");
        let process = Self {
            child: Some(child),
            node_id,
        };
        // Check fresh, rejoined and restarted voters against the staged executable.
        assert_eq!(
            process_executable(process.pid()),
            fs::canonicalize(bin_path()).unwrap()
        );
        process
    }
    fn pid(&self) -> u32 {
        self.child.as_ref().expect("running process").id()
    }
    fn is_alive(&mut self) -> bool {
        matches!(
            self.child.as_mut().expect("running process").try_wait(),
            Ok(None)
        )
    }
    fn take_stderr(&mut self) -> std::process::ChildStderr {
        self.child
            .as_mut()
            .expect("running process")
            .stderr
            .take()
            .expect("stderr piped")
    }
    fn sample(&self, metrics: &std::sync::mpsc::Receiver<serde_json::Value>) -> serde_json::Value {
        let pid = self.pid();
        assert!(Command::new("kill")
            .args(["-USR1", &pid.to_string()])
            .status()
            .unwrap()
            .success());
        let sample = metrics.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(sample["pid"], pid);
        assert_eq!(sample["group"]["node_id"], self.node_id);
        sample
    }
    fn stop_gracefully(&mut self, timeout: Duration) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pid = child.id().to_string();
        let sig = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("send SIGTERM");
        assert!(sig.success(), "SIGTERM failed for node {}", self.node_id);
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("poll child exit") {
                assert!(
                    status.success(),
                    "node {} exited non-zero on SIGTERM: {status:?}",
                    self.node_id
                );
                return;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("node {} did not exit within {:?}", self.node_id, timeout);
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}
impl Drop for ManagedProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status();
            let end = Instant::now() + Duration::from_secs(5);
            while Instant::now() < end {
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn private_dir(path: &Path) -> PathBuf {
    let mut b = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(path).unwrap();
    fs::canonicalize(path).unwrap()
}

fn private_file(path: &Path, bytes: &[u8]) {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path).unwrap().write_all(bytes).unwrap();
}

fn issue_cert(dir: &Path, name: &str) -> [u8; 32] {
    pki::issue_cert(dir, name)
}

fn operator_key(dir: &Path) -> [u8; 32] {
    pki::operator_key(dir)
}

fn sign_manifest(dir: &Path, body: &[u8]) -> PathBuf {
    pki::sign_manifest(dir, body)
}

fn now_utc() -> InstantValue {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    InstantValue {
        epoch_second: i64::try_from(d.as_secs()).unwrap(),
        nano: (d.subsec_nanos() / 1000) * 1000,
    }
}

fn shift(t: InstantValue, secs: i64) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second + secs,
        nano: t.nano,
    }
}

fn reserve_ports(count: usize) -> Vec<TcpListener> {
    (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect()
}

fn write_node_config(
    dir: &Path,
    cluster: &[u8],
    node_id: u64,
    peer_addr: SocketAddr,
    user_addr: SocketAddr,
    provider_addr: SocketAddr,
    provider_cert: [u8; 32],
) -> PathBuf {
    let storage_root = private_dir(&dir.join(format!("node-{node_id}")));
    let value = meta_protocol::receipt::archive::backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state::max_state_value_bytes().unwrap());
    let key = meta_protocol::state::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    let cfg = serde_json::json!({
        "cluster_incarnation_hex": hex(cluster),
        "storage_root": storage_root,
        "peer_bind": peer_addr.to_string(),
        "tls": {
            "ca_pem": dir.join("ca.pem"),
            "certificate_pem": dir.join(format!("peer-{node_id}.pem")),
            "private_key_pem": dir.join(format!("peer-{node_id}.key"))
        },
        "authority": {
            "kind": "root",
            "user_listener": {
                "bind": user_addr.to_string(),
                "tls": {
                    "ca_pem": dir.join("ca.pem"),
                    "certificate_pem": dir.join(format!("user-{node_id}.pem")),
                    "private_key_pem": dir.join(format!("user-{node_id}.key"))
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
                "ca_pem": dir.join("ca.pem"),
                "admin_certificate_pem": dir.join("backup-admin.pem"),
                "admin_private_key_pem": dir.join("backup-admin.key"),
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
            "group_id_hex": hex(b"root"),
            "node_id": node_id,
            "storage_generation": 1,
            "directory_component": "group-root",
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
    let path = dir.join(format!("config-{node_id}.json"));
    private_file(&path, &serde_json::to_vec(&cfg).unwrap());
    path
}

fn await_listener_ready(stderr: std::process::ChildStderr, timeout: Duration) -> Option<u64> {
    observe_listener(stderr, timeout).0
}

fn observe_listener(
    stderr: std::process::ChildStderr,
    timeout: Duration,
) -> (Option<u64>, std::sync::mpsc::Receiver<serde_json::Value>) {
    let (metrics, samples) = std::sync::mpsc::sync_channel(1);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        let mut notified = false;
        for line in reader.lines().map_while(Result::ok) {
            if std::env::var_os("PANGROVA_META_TEST_CHILD_STDERR").is_some() {
                eprintln!("[child-stderr] {line}");
            }
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            match v.get("event").and_then(|e| e.as_str()) {
                Some("listener_ready") if !notified => {
                    let _ = tx.send(Ok(v.get("applied_index").and_then(|i| i.as_u64())));
                    notified = true;
                }
                Some("startup_failed") if !notified => {
                    let _ = tx.send(Err(line));
                    notified = true;
                }
                Some("host_metrics") => {
                    let _ = metrics.try_send(v);
                }
                _ => {}
            }
        }
    });
    let index = rx
        .recv_timeout(timeout)
        .expect("timed out awaiting listener_ready")
        .expect("meta-server startup failed");
    (index, samples)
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
    Command::new(bin_path())
        .args([
            "probe-ready",
            &format!("https://{user_addr}"),
            "127.0.0.1",
            &hex(&server_leaf),
            &dir.join("ca.pem").display().to_string(),
            &dir.join(format!("{client_name}.pem")).display().to_string(),
            &dir.join(format!("{client_name}.key")).display().to_string(),
            &hex(cluster),
            &hex(b"root"),
            &hex(ROOT_DIRECTORY_SCOPE),
            "1",
            &directory_rev.to_string(),
            "1",
            &timeout_ms.to_string(),
        ])
        .output()
        .expect("execute meta-server probe-ready")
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
        group_id: b"root".to_vec(),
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

fn percentiles_us(samples: &mut [u128]) -> (u128, u128, u128) {
    samples.sort_unstable();
    let idx = |pct: usize| -> usize { ((samples.len() - 1) * pct) / 100 };
    (samples[idx(50)], samples[idx(95)], samples[idx(99)])
}

fn process_executable(pid: u32) -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        fs::read_link(format!("/proc/{pid}/exe")).expect("read running process executable link")
    }
    #[cfg(not(target_os = "linux"))]
    {
        let out = Command::new("ps")
            .args(["-ww", "-o", "command=", "-p", &pid.to_string()])
            .output()
            .expect("query running process command");
        assert!(
            out.status.success(),
            "ps command failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        let command = text
            .split_whitespace()
            .next()
            .expect("running process command path");
        fs::canonicalize(command).expect("canonical running process executable")
    }
}

fn process_rss_kib(pid: u32) -> u64 {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .expect("measure actual process RSS");
    assert!(
        out.status.success(),
        "ps rss failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .expect("parse actual process RSS KiB")
}

fn directory_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let child = entry.path();
        let Ok(metadata) = fs::symlink_metadata(&child) else {
            continue;
        };
        if metadata.is_dir() {
            total = total.saturating_add(directory_bytes(&child));
        } else if metadata.is_file() {
            total = total.saturating_add(metadata.len());
        }
    }
    total
}

fn setup_cluster_fixture(
    name: &str,
    voters: u64,
) -> (
    TempRoot,
    Vec<u8>,
    Vec<SocketAddr>,
    Vec<SocketAddr>,
    Vec<[u8; 32]>,
    [u8; 32],
    [u8; 32],
    PathBuf,
    PathBuf,
    PathBuf,
    TcpListener,
) {
    let base = std::env::temp_dir().join(format!(
        "pangrova-bm-{name}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = private_dir(&base);
    pki::write_ca(&dir);
    let mut sockets = reserve_ports((voters as usize) * 2 + 1);
    let provider_socket = sockets.pop().unwrap();
    let provider_addr = provider_socket.local_addr().unwrap();
    let peer_addrs: Vec<SocketAddr> = (0..voters as usize)
        .map(|i| sockets[i].local_addr().unwrap())
        .collect();
    let user_addrs: Vec<SocketAddr> = (0..voters as usize)
        .map(|i| sockets[voters as usize + i].local_addr().unwrap())
        .collect();
    drop(sockets);

    let cluster = format!("bm-cluster-{name}").into_bytes();
    let admin_cert = issue_cert(&dir, "admin");
    let _backup_admin = issue_cert(&dir, "backup-admin");
    let provider_cert = issue_cert(&dir, "provider");
    let _unauth = issue_cert(&dir, "unauthorized");

    let mut replica_nodes = Vec::new();
    let mut user_leaves = Vec::new();
    for n in 0..voters {
        let peer_leaf = issue_cert(&dir, &format!("peer-{n}"));
        let user_leaf = issue_cert(&dir, &format!("user-{n}"));
        user_leaves.push(user_leaf);
        replica_nodes.push(ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: cluster.clone(),
                group_id: b"root".to_vec(),
                node_id: n,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: format!("zone-{n}"),
            peer_endpoint: format!("https://{}", peer_addrs[n as usize]),
            peer_certificate_sha256: peer_leaf,
            process_incarnation: format!("proc-{n}").into_bytes(),
        });
        write_node_config(
            &dir,
            &cluster,
            n,
            peer_addrs[n as usize],
            user_addrs[n as usize],
            provider_addr,
            provider_cert,
        );
    }

    let op_key = operator_key(&dir);
    let op_key_sha: [u8; 32] = Sha256::digest(op_key).into();
    let now = now_utc();
    let descriptor = GroupDescriptor {
        cluster_incarnation: cluster.clone(),
        group_id: b"root".to_vec(),
        replica_nodes,
        voter_configs: vec![(0..voters).collect()],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: u8::try_from(voters).unwrap(),
        capability_set: 201,
    };
    let body = RootGenesisBody {
        operator_signer_sha256: op_key_sha,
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
            key_prefix: "bm/root".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let command = RootGenesisCommand::from_body(&body).unwrap();
    let genesis_path = dir.join("genesis.bin");
    private_file(&genesis_path, &command.canonical_body);
    let manifest = RootBootstrapManifest {
        descriptor,
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(now, -2),
        expires_at: shift(now, 300),
    };
    let manifest_path = sign_manifest(&dir, &manifest.canonical_bytes().unwrap());
    let key_path = dir.join("operator.pub");

    (
        TempRoot(dir),
        cluster,
        peer_addrs,
        user_addrs,
        user_leaves,
        admin_cert,
        op_key_sha,
        manifest_path,
        genesis_path,
        key_path,
        provider_socket,
    )
}

fn spawn_fresh(
    dir: &Path,
    node_id: u64,
    manifest: &Path,
    genesis: &Path,
    key: &Path,
    key_sha: [u8; 32],
) -> ManagedProcess {
    let mut cmd = Command::new(bin_path());
    cmd.args([
        "fresh-root",
        &dir.join(format!("config-{node_id}.json"))
            .display()
            .to_string(),
        &hex(b"root"),
        &hex(format!("proc-{node_id}").as_bytes()),
        &manifest.display().to_string(),
        &genesis.display().to_string(),
        &key.display().to_string(),
        &hex(&key_sha),
    ]);
    ManagedProcess::spawn(cmd, node_id)
}

fn spawn_serve(dir: &Path, node_id: u64) -> ManagedProcess {
    let mut cmd = Command::new(bin_path());
    cmd.args([
        "serve",
        &dir.join(format!("config-{node_id}.json"))
            .display()
            .to_string(),
        &hex(b"root"),
        &hex(format!("proc-{node_id}").as_bytes()),
    ]);
    ManagedProcess::spawn(cmd, node_id)
}

fn release_identity() -> (PathBuf, String, String) {
    let bin = bin_path();
    let bin_bytes = fs::read(&bin).expect("read compiled meta-server executable");
    let bin_sha = hex(&Sha256::digest(&bin_bytes));
    let ver = Command::new(&bin)
        .arg("--version")
        .output()
        .expect("run --version");
    assert!(ver.status.success());
    let ver_text = String::from_utf8(ver.stdout).unwrap();
    assert!(ver_text.starts_with("meta-server "), "{ver_text}");
    assert_eq!(
        ver_text.trim(),
        concat!("meta-server ", env!("CARGO_PKG_VERSION"))
    );
    if let Ok(expected) = std::env::var("PANGROVA_META_RELEASE_BINARY_SHA256") {
        assert_eq!(
            bin_sha, expected,
            "release artifact binary digest differs from running process"
        );
    }
    (bin, bin_sha, ver_text)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate_1_2_3_single_voter_os_process_readiness_durability_restart_and_s1() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // Gate 1: Provenance of exact compiled executable
    let (bin, bin_sha, ver_text) = release_identity();

    let (
        root,
        cluster,
        _peers,
        users,
        user_leaves,
        admin_cert,
        key_sha,
        manifest,
        genesis,
        key_path,
        _prov,
    ) = setup_cluster_fixture("single", 1);
    let dir = &root.0;
    let readonly_cert = issue_cert(dir, "readonly-probe");

    let mut proc0 = spawn_fresh(dir, 0, &manifest, &genesis, &key_path, key_sha);
    let pid0 = proc0.pid();
    // Running process identity must be the same verified executable bytes.
    assert_eq!(
        process_executable(pid0),
        fs::canonicalize(&bin).unwrap(),
        "running process executable differs from verified meta-server artifact"
    );
    eprintln!(
        "BARE_METAL_PROVENANCE bin={} sha256={bin_sha} version={} pid={pid0}",
        bin.display(),
        ver_text.trim()
    );
    if let Ok(expected) = std::env::var("PANGROVA_META_RELEASE_BINARY_SHA256") {
        eprintln!("BARE_METAL_RELEASE_IDENTITY verified=true sha256={expected}");
    }
    let (genesis, metrics) = observe_listener(proc0.take_stderr(), Duration::from_secs(30));
    let genesis_rev = genesis.expect("fresh-root must emit committed genesis index");
    assert!(genesis_rev >= 1);

    // Unauthorized client must fail readiness probe closed
    let unauth_out = run_probe_ready(
        dir,
        users[0],
        user_leaves[0],
        "unauthorized",
        &cluster,
        genesis_rev,
        3000,
    );
    assert!(
        !unauth_out.status.success(),
        "unauthorized client unexpectedly passed probe-ready"
    );

    assert!(unauth_out.stdout.is_empty());
    let denied = String::from_utf8(unauth_out.stderr).unwrap();
    assert!(
        denied.contains("PermissionDenied") && denied.contains("reason=4"),
        "{denied}"
    );

    // Admin enrolls a non-admin BackupProvider actor over real mTLS
    let admin_ch = connect_channel(dir, users[0], "admin").await;
    let mut admin_client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(admin_ch);
    let op_deadline = shift(now_utc(), 30);
    let enroll_req = enroll_backup_provider_request(
        &cluster,
        genesis_rev,
        admin_cert,
        b"bm-single-enroll-1",
        readonly_cert,
        "readonly-probe",
        "readonly-probe-inc",
        op_deadline,
    );
    let enroll_resp = admin_client
        .mutate_root_recovery(enroll_req.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(wire::root_recovery_mutation_response::Result::Actor(original_receipt)) =
        enroll_resp.result
    else {
        panic!("expected committed RootActorMutationReceipt, got {enroll_resp:?}");
    };
    assert_eq!(original_receipt.certificate_sha256, readonly_cert.to_vec());
    assert_eq!(original_receipt.active, Some(true));
    let committed_rev = original_receipt.applied_revision.unwrap();
    assert!(committed_rev > genesis_rev);

    // Gate 2: Genuine read-only readiness using non-admin certificate via actual CLI subprocess
    let probe_out = run_probe_ready(
        dir,
        users[0],
        user_leaves[0],
        "readonly-probe",
        &cluster,
        genesis_rev,
        3000,
    );
    assert!(
        probe_out.status.success(),
        "non-admin probe-ready failed: {}",
        String::from_utf8_lossy(&probe_out.stderr)
    );
    let probe_json: serde_json::Value = serde_json::from_slice(&probe_out.stdout).unwrap();
    assert_eq!(probe_json["ready"], serde_json::json!(true));
    assert!(probe_json["applied_index"].as_u64().unwrap() >= committed_rev);

    assert!(probe_json["group_membership"]["index"].as_u64().unwrap() <= committed_rev);
    let instant = |prefix: &str| {
        (
            probe_json[format!("{prefix}_epoch_second")]
                .as_i64()
                .unwrap(),
            probe_json[format!("{prefix}_nano")].as_u64().unwrap(),
        )
    };
    assert!(instant("observed") < instant("expires"));
    let stale = run_probe_ready(
        dir,
        users[0],
        user_leaves[0],
        "readonly-probe",
        &cluster,
        committed_rev,
        3000,
    );
    assert!(!stale.status.success() && stale.stdout.is_empty());
    let error = String::from_utf8(stale.stderr).unwrap();
    assert!(
        error.contains("WouldBlock") && error.contains("reason=3"),
        "{error}"
    );

    // Non-admin must NOT be allowed to mutate root recovery
    let ro_ch = connect_channel(dir, users[0], "readonly-probe").await;
    let mut ro_admin_client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            ro_ch.clone(),
        );
    let forbidden = ro_admin_client
        .mutate_root_recovery(enroll_req.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(
            forbidden.result,
            Some(wire::root_recovery_mutation_response::Result::Unavailable(reason))
                if reason.reason() == wire::RootRecoveryUnavailableReason::PermissionDenied
        ),
        "{forbidden:?}"
    );

    // Diagnostics use the process-local signal path and must leave its
    // existing authenticated channel usable.
    let sample = proc0.sample(&metrics);
    assert_eq!(sample["pid"], pid0);
    assert_eq!(sample["groups"]["running"], 1);
    assert_eq!(sample["group"]["state"], "Leader");
    assert_eq!(sample["group"]["node_id"], 0);
    assert!(sample["group"]["quorum_ack_age_ms"].is_u64());
    assert_eq!(
        sample["group"].get("leader_contact_age_ms"),
        Some(&serde_json::Value::Null)
    );
    assert_eq!(sample["diagnostics"]["queue_dropped_total"], 0);
    assert_eq!(sample["diagnostics"]["coalesced_samples_total"], 0);
    let activity = &sample["group"]["activity"];
    for key in [
        "leader_write_batches_total",
        "leader_write_entries_total",
        "storage_append_batches_total",
        "storage_append_entries_total",
        "apply_batches_total",
        "applied_entries_total",
    ] {
        assert!(activity[key].as_u64().unwrap() > 0, "{key}: {activity}");
    }
    assert_eq!(activity["append_requests_total"], 0);
    assert_eq!(activity["vote_requests_total"], 0);
    assert!(activity["heartbeat_rounds_total"].is_u64());
    assert!(sample["group"]["applied"].as_u64().unwrap() >= committed_rev);
    assert!(sample["user"]["active"].as_u64().unwrap() > 0);
    assert!(sample["user"]["accepted_total"].as_u64().unwrap() >= 4);
    assert!(sample["peer"]["connection_limit"].as_u64().unwrap() > 0);
    for key in ["received_bytes_total", "sent_bytes_total"] {
        assert!(sample["user"][key].as_u64().unwrap() > 0);
    }
    let status_limit = shift(now_utc(), 3);
    let after = admin_client
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(enroll_req.clone()),
            status_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(status_limit.epoch_second),
                nano: Some(status_limit.nano),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(after.result,
        Some(wire::resolve_root_recovery_operation_response::Result::Actor(saved)) if saved == original_receipt));
    drop(ro_admin_client);
    drop(ro_ch);
    drop(admin_client);

    // Gate 3: Clean SIGTERM shutdown & ordinary `serve` restart (NO signed bootstrap args)
    proc0.stop_gracefully(Duration::from_secs(20));

    // Use the complete target argument shape. A usage error would never
    // exercise the host authority check or detect an accidental disk open.
    for mode in ["fresh-target", "resume-target"] {
        let mut cmd = Command::new(bin_path());
        cmd.arg(mode)
            .arg(dir.join("config-0.json"))
            .arg(hex(b"root"))
            .arg(hex(b"proc-0"))
            .arg(&manifest)
            .args(["1", "0", "1"]);
        denied::reject_mixed_mode(mode, cmd);
    }
    let mut restarted = spawn_serve(dir, 0);
    let restarted_pid = restarted.pid();
    assert_ne!(restarted_pid, pid0, "restart must be a fresh OS process");
    assert_eq!(
        process_executable(restarted_pid),
        fs::canonicalize(&bin).unwrap(),
        "restarted process executable differs from verified meta-server artifact"
    );
    let _ = await_listener_ready(restarted.take_stderr(), Duration::from_secs(30));

    // Read back exact original receipt WITHOUT repeating mutation (RPO=0 proof)
    let admin_ch2 = connect_channel(dir, users[0], "admin").await;
    let mut admin_client2 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            admin_ch2,
        );
    let resolve_dl = shift(now_utc(), 10);
    let resolved = admin_client2
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(enroll_req),
            status_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(resolve_dl.epoch_second),
                nano: Some(resolve_dl.nano),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    let Some(wire::resolve_root_recovery_operation_response::Result::Actor(survived_receipt)) =
        resolved.result
    else {
        panic!("original receipt did not survive clean OS restart: {resolved:?}");
    };
    assert_eq!(
        survived_receipt, original_receipt,
        "RPO=0 violation: post-restart receipt differs"
    );

    // Non-admin readiness still succeeds after ordinary restart
    let probe_after = run_probe_ready(
        dir,
        users[0],
        user_leaves[0],
        "readonly-probe",
        &cluster,
        genesis_rev,
        3000,
    );
    assert!(
        probe_after.status.success(),
        "post-restart probe-ready failed: {}",
        String::from_utf8_lossy(&probe_after.stderr)
    );

    // S1 Single-voter ReadIndex latency/throughput benchmark (100 authorized mTLS RPCs)
    let ro_ch2 = connect_channel(dir, users[0], "readonly-probe").await;
    let mut dir_client =
        wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(ro_ch2);
    let mut latencies_us = Vec::with_capacity(100);
    let bench_start = Instant::now();
    for _ in 0..100 {
        let dl = shift(now_utc(), 5);
        let t0 = Instant::now();
        let resp = dir_client
            .resolve_scope_route(wire::ResolveScopeRouteRequest {
                root_route: Some(root_wire_route(&cluster, genesis_rev)),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                absolute_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(dl.epoch_second),
                    nano: Some(dl.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(matches!(
            resp.result,
            Some(wire::resolve_scope_route_response::Result::Route(_))
        ));
        latencies_us.push(t0.elapsed().as_micros());
    }
    let total_s = bench_start.elapsed().as_secs_f64();
    let (p50, p95, p99) = percentiles_us(&mut latencies_us);
    eprintln!(
        "S1_SINGLE_VOTER_READINDEX ops=100 total_s={total_s:.3} ops_per_s={:.1} p50_us={p50} p95_us={p95} p99_us={p99}",
        100.0 / total_s
    );
    let rss_kib = process_rss_kib(restarted.pid());
    let disk_bytes = directory_bytes(&dir.join("node-0"));
    assert!(rss_kib > 0 && disk_bytes > 0);
    eprintln!("S1_SINGLE_VOTER_RESOURCE rss_kib={rss_kib} disk_bytes={disk_bytes}");

    drop(dir_client);
    drop(admin_client2);
    restarted.stop_gracefully(Duration::from_secs(20));
}

#[path = "../../testing/process_voters.rs"]
mod voters;

async fn find_leader_index(
    dir: &Path,
    users: &[SocketAddr],
    leaves: &[[u8; 32]],
    active: &[usize],
    client_name: &str,
    cluster: &[u8],
    genesis_rev: u64,
    timeout: Duration,
) -> (usize, serde_json::Value) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        for &idx in active {
            let out = run_probe_ready(
                dir,
                users[idx],
                leaves[idx],
                client_name,
                cluster,
                genesis_rev,
                1500,
            );
            if out.status.success() {
                let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
                if json["ready"] == serde_json::json!(true) {
                    return (idx, json);
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no leader became ready among active nodes {active:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn gate_1_2_4_5_three_voter_os_processes_quorum_loss_rejoin_isolation_and_s1() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    voters::verify_release(3);
    let (
        root,
        cluster,
        _peers,
        users,
        user_leaves,
        admin_cert,
        key_sha,
        manifest,
        genesis,
        key_path,
        _prov,
    ) = setup_cluster_fixture("three", 3);
    let dir = &root.0;
    let probe1_cert = issue_cert(dir, "probe-1");
    let probe2_cert = issue_cert(dir, "probe-2");

    // Launch 3 separate OS meta-server processes (distinct PIDs, dirs, ports, certs)
    let mut procs: Vec<Option<ManagedProcess>> = (0..3u64)
        .map(|n| Some(spawn_fresh(dir, n, &manifest, &genesis, &key_path, key_sha)))
        .collect();
    let pids: Vec<u32> = procs.iter().map(|p| p.as_ref().unwrap().pid()).collect();
    assert_ne!(pids[0], pids[1]);
    assert_ne!(pids[1], pids[2]);
    assert_ne!(pids[0], pids[2]);

    let mut genesis_rev = None;
    let mut metrics = Vec::new();
    for p in procs.iter_mut() {
        let (idx, samples) =
            observe_listener(p.as_mut().unwrap().take_stderr(), Duration::from_secs(45));
        metrics.push(samples);
        let idx = idx.expect("each fresh-root voter must emit genesis index");
        if let Some(prev) = genesis_rev {
            assert_eq!(prev, idx);
        } else {
            genesis_rev = Some(idx);
        }
    }
    let genesis_rev = genesis_rev.unwrap();
    let mut campaign =
        voters::Campaign::new(dir, &cluster, genesis_rev, admin_cert, &users, &user_leaves);

    // Find current leader and commit op-1 (enroll non-admin probe-1)
    let (leader1, _) = find_leader_index(
        dir,
        &users,
        &user_leaves,
        &[0, 1, 2],
        "admin",
        &cluster,
        genesis_rev,
        Duration::from_secs(20),
    )
    .await;
    let ch1 = connect_channel(dir, users[leader1], "admin").await;
    let mut client1 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(ch1);
    let op1_req = enroll_backup_provider_request(
        &cluster,
        genesis_rev,
        admin_cert,
        b"bm-3v-op-1",
        probe1_cert,
        "probe-1",
        "probe-1-inc",
        shift(now_utc(), 60),
    );
    let r1 = client1
        .mutate_root_recovery(op1_req.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt1)) = r1.result else {
        panic!("3-voter op-1 failed: {r1:?}");
    };
    campaign.acknowledged(op1_req.clone(), receipt1.clone());
    drop(client1);

    // Non-admin probe-1 readiness succeeds on leader1
    let p1_out = run_probe_ready(
        dir,
        users[leader1],
        user_leaves[leader1],
        "probe-1",
        &cluster,
        genesis_rev,
        3000,
    );
    assert!(
        p1_out.status.success(),
        "probe-1 failed on 3-voter leader: {}",
        String::from_utf8_lossy(&p1_out.stderr)
    );

    // Sample after a real commit, before the failure campaign. No single
    // follower is required to have matched the leader at the sampling cut.
    let samples: Vec<_> = procs
        .iter()
        .zip(&metrics)
        .map(|(process, receiver)| process.as_ref().unwrap().sample(receiver))
        .collect();
    assert!(
        samples[leader1]["group"]["activity"]["leader_write_entries_total"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        samples.iter().any(|sample| {
            let group = &sample["group"];
            group["activity"]["append_requests_total"].as_u64().unwrap() > 0
                && group["leader_contact_age_ms"].is_u64()
                && group.get("quorum_ack_age_ms") == Some(&serde_json::Value::Null)
        }),
        "no local observation of inbound replication: {samples:?}"
    );

    // Gate 5 (Isolation) + Gate 4a (Quorum survival 3->2): stop the CURRENT LEADER OS process
    procs[leader1]
        .as_mut()
        .unwrap()
        .stop_gracefully(Duration::from_secs(20));
    procs[leader1] = None;
    let survivors: Vec<usize> = (0..3).filter(|&i| i != leader1).collect();
    for &s in &survivors {
        assert!(
            procs[s].as_mut().unwrap().is_alive(),
            "stopping leader {leader1} unexpectedly stopped sibling {s}"
        );
    }

    // Remaining 2/3 voters elect a new leader, preserve op-1 receipt (RPO=0), and commit op-2
    let (leader2, proof2) = find_leader_index(
        dir,
        &users,
        &user_leaves,
        &survivors,
        "probe-1",
        &cluster,
        genesis_rev,
        Duration::from_secs(25),
    )
    .await;
    assert_ne!(leader2, leader1);
    assert!(proof2["applied_index"].as_u64().unwrap() >= receipt1.applied_revision.unwrap());

    let ch2 = connect_channel(dir, users[leader2], "admin").await;
    let mut client2 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(ch2);
    let dl = shift(now_utc(), 10);
    let resolved1 = client2
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(op1_req.clone()),
            status_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(dl.epoch_second),
                nano: Some(dl.nano),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(resolved1.result, Some(wire::resolve_root_recovery_operation_response::Result::Actor(r)) if r == receipt1)
    );

    let op2_req = enroll_backup_provider_request(
        &cluster,
        genesis_rev,
        admin_cert,
        b"bm-3v-op-2",
        probe2_cert,
        "probe-2",
        "probe-2-inc",
        shift(now_utc(), 60),
    );
    let r2 = client2
        .mutate_root_recovery(op2_req.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt2)) = r2.result else {
        panic!("2/3 quorum op-2 failed: {r2:?}");
    };
    campaign.acknowledged(op2_req.clone(), receipt2.clone());
    drop(client2);

    // Gate 4b (Quorum loss fail-closed 2->1): stop leader2 so only 1/3 voter remains
    procs[leader2]
        .as_mut()
        .unwrap()
        .stop_gracefully(Duration::from_secs(20));
    procs[leader2] = None;
    let lone = *survivors.iter().find(|&&i| i != leader2).unwrap();
    assert!(
        procs[lone].as_mut().unwrap().is_alive(),
        "stopping node {leader2} unexpectedly stopped sibling {lone}"
    );

    let no_quorum_probe = run_probe_ready(
        dir,
        users[lone],
        user_leaves[lone],
        "probe-1",
        &cluster,
        genesis_rev,
        1500,
    );
    assert!(
        !no_quorum_probe.status.success(),
        "1/3 lone voter without quorum must NOT report ready"
    );
    campaign.require_minority_unavailable(lone).await;

    // Gate 4c (Rejoin & full convergence 1->3): restart BOTH stopped nodes in ordinary `serve` mode
    for stopped in [leader1, leader2] {
        let mut p = spawn_serve(dir, stopped as u64);
        let _ = await_listener_ready(p.take_stderr(), Duration::from_secs(30));
        procs[stopped] = Some(p);
    }

    let (leader3, proof3) = find_leader_index(
        dir,
        &users,
        &user_leaves,
        &[0, 1, 2],
        "probe-2",
        &cluster,
        genesis_rev,
        Duration::from_secs(25),
    )
    .await;
    assert!(proof3["applied_index"].as_u64().unwrap() >= receipt2.applied_revision.unwrap());

    let ch3 = connect_channel(dir, users[leader3], "admin").await;
    let mut client3 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(ch3);
    for (req, expected) in [(&op1_req, &receipt1), (&op2_req, &receipt2)] {
        let dl = shift(now_utc(), 10);
        let res = client3
            .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
                original: Some(req.clone()),
                status_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(dl.epoch_second),
                    nano: Some(dl.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            matches!(res.result, Some(wire::resolve_root_recovery_operation_response::Result::Actor(r)) if r == *expected)
        );
    }

    // S1 3-voter benchmark: 50 ReadIndex RPCs + 10 committed 3-voter Raft quorum writes
    let ro_ch = connect_channel(dir, users[leader3], "probe-1").await;
    let mut dir_client =
        wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(ro_ch);
    let mut read_us = Vec::with_capacity(50);
    let read_start = Instant::now();
    for _ in 0..50 {
        let dl = shift(now_utc(), 5);
        let t0 = Instant::now();
        let resp = dir_client
            .resolve_scope_route(wire::ResolveScopeRouteRequest {
                root_route: Some(root_wire_route(&cluster, genesis_rev)),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                absolute_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(dl.epoch_second),
                    nano: Some(dl.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        campaign.check_route(resp);
        read_us.push(t0.elapsed().as_micros());
    }
    let read_s = read_start.elapsed().as_secs_f64();
    let (rp50, rp95, rp99) = percentiles_us(&mut read_us);
    eprintln!(
        "S1_THREE_VOTER_READINDEX ops=50 total_s={read_s:.3} ops_per_s={:.1} p50_us={rp50} p95_us={rp95} p99_us={rp99}",
        50.0 / read_s
    );

    let mut write_us = Vec::with_capacity(10);
    let write_start = Instant::now();
    for i in 0..10u8 {
        let cert = [0x40u8 + i; 32];
        let req = enroll_backup_provider_request(
            &cluster,
            genesis_rev,
            admin_cert,
            format!("bm-s1-w-{i}").as_bytes(),
            cert,
            &format!("s1-actor-{i}"),
            &format!("s1-inc-{i}"),
            shift(now_utc(), 30),
        );
        let t0 = Instant::now();
        let resp = client3
            .mutate_root_recovery(req.clone())
            .await
            .unwrap()
            .into_inner();
        write_us.push(t0.elapsed().as_micros());
        campaign.record_write(req, resp);
    }
    let write_s = write_start.elapsed().as_secs_f64();
    let (wp50, wp95, wp99) = percentiles_us(&mut write_us);
    eprintln!(
        "S1_THREE_VOTER_COMMIT_WRITE ops=10 total_s={write_s:.3} ops_per_s={:.1} p50_us={wp50} p95_us={wp95} p99_us={wp99}",
        10.0 / write_s
    );
    let rss_kib = process_rss_kib(procs[leader3].as_ref().unwrap().pid());
    let disk_bytes = (0..3)
        .map(|n| directory_bytes(&dir.join(format!("node-{n}"))))
        .sum::<u64>();
    assert!(rss_kib > 0 && disk_bytes > 0);
    eprintln!("S1_THREE_VOTER_RESOURCE leader_rss_kib={rss_kib} total_disk_bytes={disk_bytes}");

    drop(dir_client);
    drop(client3);
    campaign
        .restart_and_verify(&mut procs, leader3, "probe-2")
        .await;
    for p in procs.iter_mut() {
        if let Some(mut proc) = p.take() {
            proc.stop_gracefully(Duration::from_secs(20));
        }
    }
    campaign.verify_stopped_replicas();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn gate_e5_five_voter_two_failure_quorum_survival_loss_and_rejoin() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    voters::verify_release(5);
    let (
        root,
        cluster,
        _peers,
        users,
        user_leaves,
        admin_cert,
        key_sha,
        manifest,
        genesis,
        key_path,
        _prov,
    ) = setup_cluster_fixture("five", 5);
    let dir = &root.0;
    let probe1_cert = issue_cert(dir, "five-probe-1");
    let probe2_cert = issue_cert(dir, "five-probe-2");

    let mut procs: Vec<Option<ManagedProcess>> = (0..5u64)
        .map(|n| Some(spawn_fresh(dir, n, &manifest, &genesis, &key_path, key_sha)))
        .collect();
    let mut genesis_rev = None;
    for p in procs.iter_mut() {
        let idx = await_listener_ready(p.as_mut().unwrap().take_stderr(), Duration::from_secs(45))
            .expect("each 5-voter fresh-root process must emit genesis index");
        if let Some(prev) = genesis_rev {
            assert_eq!(prev, idx);
        } else {
            genesis_rev = Some(idx);
        }
    }
    let genesis_rev = genesis_rev.unwrap();
    let mut campaign =
        voters::Campaign::new(dir, &cluster, genesis_rev, admin_cert, &users, &user_leaves);

    let (leader1, _) = find_leader_index(
        dir,
        &users,
        &user_leaves,
        &[0, 1, 2, 3, 4],
        "admin",
        &cluster,
        genesis_rev,
        Duration::from_secs(25),
    )
    .await;
    let ch1 = connect_channel(dir, users[leader1], "admin").await;
    let mut client1 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(ch1);
    let op1_req = enroll_backup_provider_request(
        &cluster,
        genesis_rev,
        admin_cert,
        b"bm-5v-op-1",
        probe1_cert,
        "five-probe-1",
        "five-probe-1-inc",
        shift(now_utc(), 60),
    );
    let r1 = client1
        .mutate_root_recovery(op1_req.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt1)) = r1.result else {
        panic!("5-voter op-1 failed: {r1:?}");
    };
    campaign.acknowledged(op1_req.clone(), receipt1.clone());
    drop(client1);

    // Tolerate TWO simultaneous voter losses (5 -> 3, quorum = 3)
    let first_follower = (0..5).find(|&i| i != leader1).unwrap();
    for victim in [leader1, first_follower] {
        procs[victim]
            .as_mut()
            .unwrap()
            .stop_gracefully(Duration::from_secs(20));
        procs[victim] = None;
    }
    let survivors: Vec<usize> = (0..5)
        .filter(|&i| i != leader1 && i != first_follower)
        .collect();
    for &s in &survivors {
        assert!(
            procs[s].as_mut().unwrap().is_alive(),
            "stopping two voters unexpectedly stopped sibling {s}"
        );
    }

    let (leader2, proof2) = find_leader_index(
        dir,
        &users,
        &user_leaves,
        &survivors,
        "five-probe-1",
        &cluster,
        genesis_rev,
        Duration::from_secs(25),
    )
    .await;
    assert!(proof2["applied_index"].as_u64().unwrap() >= receipt1.applied_revision.unwrap());

    let ch2 = connect_channel(dir, users[leader2], "admin").await;
    let mut client2 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(ch2);
    let op2_req = enroll_backup_provider_request(
        &cluster,
        genesis_rev,
        admin_cert,
        b"bm-5v-op-2",
        probe2_cert,
        "five-probe-2",
        "five-probe-2-inc",
        shift(now_utc(), 60),
    );
    let r2 = client2
        .mutate_root_recovery(op2_req.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt2)) = r2.result else {
        panic!("3/5 quorum op-2 failed: {r2:?}");
    };
    campaign.acknowledged(op2_req.clone(), receipt2.clone());
    drop(client2);

    // Loss of a 3rd voter (3 -> 2/5) must lose quorum and fail closed
    procs[leader2]
        .as_mut()
        .unwrap()
        .stop_gracefully(Duration::from_secs(20));
    procs[leader2] = None;
    let minority: Vec<usize> = survivors
        .iter()
        .copied()
        .filter(|&i| i != leader2)
        .collect();
    for &m in &minority {
        assert!(procs[m].as_mut().unwrap().is_alive());
        let no_quorum = run_probe_ready(
            dir,
            users[m],
            user_leaves[m],
            "five-probe-1",
            &cluster,
            genesis_rev,
            1500,
        );
        assert!(
            !no_quorum.status.success(),
            "2/5 minority voter {m} must NOT report ready"
        );
        campaign.require_minority_unavailable(m).await;
    }

    // Rejoin all three stopped voters in ordinary `serve` mode -> 5/5 convergence (RPO=0)
    for stopped in [leader1, first_follower, leader2] {
        let mut p = spawn_serve(dir, stopped as u64);
        let _ = await_listener_ready(p.take_stderr(), Duration::from_secs(30));
        procs[stopped] = Some(p);
    }
    let (leader3, proof3) = find_leader_index(
        dir,
        &users,
        &user_leaves,
        &[0, 1, 2, 3, 4],
        "five-probe-2",
        &cluster,
        genesis_rev,
        Duration::from_secs(25),
    )
    .await;
    assert!(proof3["applied_index"].as_u64().unwrap() >= receipt2.applied_revision.unwrap());

    let ch3 = connect_channel(dir, users[leader3], "admin").await;
    let mut client3 =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            ch3.clone(),
        );
    for (req, expected) in [(&op1_req, &receipt1), (&op2_req, &receipt2)] {
        let dl = shift(now_utc(), 10);
        let res = client3
            .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
                original: Some(req.clone()),
                status_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(dl.epoch_second),
                    nano: Some(dl.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            matches!(res.result, Some(wire::resolve_root_recovery_operation_response::Result::Actor(r)) if r == *expected)
        );
    }

    // S1 5-voter benchmark: ReadIndex reads and 3/5-quorum committed writes.
    let mut directory =
        wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(ch3);
    let mut read_us = Vec::with_capacity(25);
    let read_start = Instant::now();
    for _ in 0..25 {
        let dl = shift(now_utc(), 5);
        let t0 = Instant::now();
        let resp = directory
            .resolve_scope_route(wire::ResolveScopeRouteRequest {
                root_route: Some(root_wire_route(&cluster, genesis_rev)),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                absolute_deadline: Some(wire::AnchorInstant {
                    epoch_second: Some(dl.epoch_second),
                    nano: Some(dl.nano),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        campaign.check_route(resp);
        read_us.push(t0.elapsed().as_micros());
    }
    let read_s = read_start.elapsed().as_secs_f64();
    let (rp50, rp95, rp99) = percentiles_us(&mut read_us);
    eprintln!(
        "S1_FIVE_VOTER_READINDEX ops=25 total_s={read_s:.3} ops_per_s={:.1} p50_us={rp50} p95_us={rp95} p99_us={rp99}",
        25.0 / read_s
    );
    let mut write_us = Vec::with_capacity(5);
    let write_start = Instant::now();
    for i in 0..5u8 {
        let req = enroll_backup_provider_request(
            &cluster,
            genesis_rev,
            admin_cert,
            format!("bm-5v-s1-w-{i}").as_bytes(),
            [0x70u8 + i; 32],
            &format!("five-s1-actor-{i}"),
            &format!("five-s1-inc-{i}"),
            shift(now_utc(), 30),
        );
        let t0 = Instant::now();
        let resp = client3
            .mutate_root_recovery(req.clone())
            .await
            .unwrap()
            .into_inner();
        write_us.push(t0.elapsed().as_micros());
        campaign.record_write(req, resp);
    }
    let write_s = write_start.elapsed().as_secs_f64();
    let (wp50, wp95, wp99) = percentiles_us(&mut write_us);
    eprintln!(
        "S1_FIVE_VOTER_COMMIT_WRITE ops=5 total_s={write_s:.3} ops_per_s={:.1} p50_us={wp50} p95_us={wp95} p99_us={wp99}",
        5.0 / write_s
    );
    let rss_kib = process_rss_kib(procs[leader3].as_ref().unwrap().pid());
    let disk_bytes = (0..5)
        .map(|n| directory_bytes(&dir.join(format!("node-{n}"))))
        .sum::<u64>();
    assert!(rss_kib > 0 && disk_bytes > 0);
    eprintln!("S1_FIVE_VOTER_RESOURCE leader_rss_kib={rss_kib} total_disk_bytes={disk_bytes}");
    drop(directory);
    drop(client3);

    campaign
        .restart_and_verify(&mut procs, leader3, "five-probe-2")
        .await;
    for p in procs.iter_mut() {
        if let Some(mut proc) = p.take() {
            proc.stop_gracefully(Duration::from_secs(20));
        }
    }
    campaign.verify_stopped_replicas();
}

fn expect_mounted<T>(label: &str, result: Result<T, tonic::Status>) {
    match result {
        Ok(_) => panic!("{label} accepted an empty request"),
        Err(status) => {
            assert_eq!(
                status.code(),
                tonic::Code::InvalidArgument,
                "{label} did not reject the malformed request at its typed boundary: {status:?}"
            );
            assert!(
                !status.message().contains("transport probe only"),
                "{label} reached a test-only transport probe: {status:?}"
            );
        }
    }
}

/// Audit every real Meta v1 user/peer RPC against the compiled production
/// `meta-server` process over pinned mTLS. Each declared handler must be
/// mounted and reject an empty request through its real authority/state
/// checks (invalid argument), never UNIMPLEMENTED or a
/// test-only probe. `MetaBackupProviderService` is deliberately absent from
/// the MetaServer listener because it is the separate provider process role.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_listener_mounts_every_meta_rpc_handler() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (
        root,
        cluster,
        peers,
        users,
        _leaves,
        admin_cert,
        key_sha,
        manifest,
        genesis,
        key_path,
        _prov,
    ) = setup_cluster_fixture("mount", 1);
    let dir = &root.0;
    let mut proc0 = spawn_fresh(dir, 0, &manifest, &genesis, &key_path, key_sha);
    let genesis_rev = await_listener_ready(proc0.take_stderr(), Duration::from_secs(30))
        .expect("mount fixture meta-server root ready");
    let channel = connect_channel(dir, users[0], "admin").await;
    let deadline = || wire::AnchorInstant {
        epoch_second: Some(shift(now_utc(), 10).epoch_second),
        nano: Some(shift(now_utc(), 10).nano),
    };

    // ExecutionOwnerService (5)
    let mut execution =
        wire::execution_owner_service_client::ExecutionOwnerServiceClient::new(channel.clone());
    expect_mounted(
        "ExecutionOwnerService/ReadWorkerExecutionAuthority",
        execution
            .read_worker_execution_authority(wire::ReadWorkerExecutionAuthorityRequest::default())
            .await,
    );
    expect_mounted(
        "ExecutionOwnerService/ReadCurrentExecutionAnchor",
        execution
            .read_current_execution_anchor(wire::ReadCurrentExecutionAnchorRequest::default())
            .await,
    );
    expect_mounted(
        "ExecutionOwnerService/ReadLeadershipTerm",
        execution
            .read_leadership_term(wire::ReadLeadershipTermRequest::default())
            .await,
    );
    expect_mounted(
        "ExecutionOwnerService/ReadExecutionOwnership",
        execution
            .read_execution_ownership(wire::ReadExecutionOwnershipRequest::default())
            .await,
    );
    expect_mounted(
        "ExecutionOwnerService/MutateExecutionOwner",
        execution
            .mutate_execution_owner(wire::ExecutionOwnerMutationRequest::default())
            .await,
    );
    expect_mounted(
        "ExecutionOwnerService/ResolveExecutionOwner",
        execution
            .resolve_execution_owner(wire::ResolveExecutionOwnerRequest::default())
            .await,
    );

    // WorkerRegistryService (10)
    let mut workers =
        wire::worker_registry_service_client::WorkerRegistryServiceClient::new(channel.clone());
    expect_mounted(
        "WorkerRegistryService/MutateWorker",
        workers
            .mutate_worker(wire::WorkerMutationRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/MutateWorkerRegistration",
        workers
            .mutate_worker_registration(wire::WorkerMutationRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/ResolveWorkerOperation",
        workers
            .resolve_worker_operation(wire::ResolveWorkerOperationRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/GetWorker",
        workers.get_worker(wire::GetWorkerRequest::default()).await,
    );
    expect_mounted(
        "WorkerRegistryService/ReportWorkerSoftTelemetry",
        workers
            .report_worker_soft_telemetry(wire::ReportWorkerSoftTelemetryRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/ReadWorkerSoftTelemetry",
        workers
            .read_worker_soft_telemetry(wire::ReadWorkerSoftTelemetryRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/VerifyWorkerTelemetryPeer",
        workers
            .verify_worker_telemetry_peer(wire::VerifyWorkerTelemetryPeerRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/VerifyWorkerPrivatePeer",
        workers
            .verify_worker_private_peer(wire::VerifyWorkerPrivatePeerRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/ListWorkers",
        workers
            .list_workers(wire::ListWorkersRequest::default())
            .await,
    );
    expect_mounted(
        "WorkerRegistryService/WatchWorkers",
        workers
            .watch_workers(wire::WatchWorkersRequest::default())
            .await,
    );

    // RootRecoveryControlService (7), including the emergency transport path.
    let mut recovery =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            channel.clone(),
        );
    expect_mounted(
        "RootRecoveryControlService/ReadRootRecoveryActor",
        recovery
            .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest::default())
            .await,
    );
    expect_mounted(
        "RootRecoveryControlService/ReadRootScopeStatus",
        recovery
            .read_root_scope_status(wire::ReadRootScopeStatusRequest::default())
            .await,
    );
    expect_mounted(
        "RootRecoveryControlService/ReadRootSnapshotSlot",
        recovery
            .read_root_snapshot_slot(wire::ReadRootSnapshotSlotRequest::default())
            .await,
    );
    expect_mounted(
        "RootRecoveryControlService/MutateRootRecovery",
        recovery
            .mutate_root_recovery(wire::RootRecoveryMutationRequest::default())
            .await,
    );
    expect_mounted(
        "RootRecoveryControlService/ResolveRootRecoveryOperation",
        recovery
            .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest::default())
            .await,
    );
    expect_mounted(
        "RootRecoveryControlService/RecoverRootAdministrator",
        recovery
            .recover_root_administrator(wire::RecoverRootAdministratorRequest::default())
            .await,
    );
    expect_mounted(
        "RootRecoveryControlService/ResolveRootAdministratorRecovery",
        recovery
            .resolve_root_administrator_recovery(
                wire::ResolveRootAdministratorRecoveryRequest::default(),
            )
            .await,
    );

    // MetaBackupOperationAuthorityService (5)
    let mut backup = wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(channel.clone());
    expect_mounted(
        "MetaBackupOperationAuthorityService/ReadCurrentBackupAuthority",
        backup
            .read_current_backup_authority(wire::MetaBackupAuthorityRequest::default())
            .await,
    );
    expect_mounted(
        "MetaBackupOperationAuthorityService/ReadCurrentCapturedBackupAuthority",
        backup
            .read_current_captured_backup_authority(tokio_stream::iter(Vec::<
                wire::MetaBackupCapturedAuthorityFrame,
            >::new()))
            .await,
    );
    expect_mounted(
        "MetaBackupOperationAuthorityService/AdmitBackupPut",
        backup
            .admit_backup_put(wire::MetaBackupAdmitPutRequest::default())
            .await,
    );
    expect_mounted(
        "MetaBackupOperationAuthorityService/ReadCurrentCoverageExtension",
        backup
            .read_current_coverage_extension(wire::MetaCoverageExtensionAuthorityRequest::default())
            .await,
    );
    expect_mounted(
        "MetaBackupOperationAuthorityService/AdmitCoverageExtension",
        backup
            .admit_coverage_extension(wire::MetaCoverageExtensionAdmitRequest::default())
            .await,
    );

    // CoordinatorMembershipService (6)
    let mut coordinators =
        wire::coordinator_membership_service_client::CoordinatorMembershipServiceClient::new(
            channel.clone(),
        );
    expect_mounted(
        "CoordinatorMembershipService/ReadCoordinatorEnrollment",
        coordinators
            .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest::default())
            .await,
    );
    expect_mounted(
        "CoordinatorMembershipService/MutateCoordinatorMembership",
        coordinators
            .mutate_coordinator_membership(wire::CoordinatorMembershipMutationRequest::default())
            .await,
    );
    expect_mounted(
        "CoordinatorMembershipService/ResolveCoordinatorMembership",
        coordinators
            .resolve_coordinator_membership(wire::ResolveCoordinatorMembershipRequest::default())
            .await,
    );
    expect_mounted(
        "CoordinatorMembershipService/ReadCoordinatorCatalogBaseline",
        coordinators
            .read_coordinator_catalog_baseline(
                wire::ReadCoordinatorCatalogBaselineRequest::default(),
            )
            .await,
    );
    expect_mounted(
        "CoordinatorMembershipService/ReadCoordinatorCatalogInvalidation",
        coordinators
            .read_coordinator_catalog_invalidation(
                wire::ReadCoordinatorCatalogInvalidationRequest::default(),
            )
            .await,
    );
    expect_mounted(
        "CoordinatorMembershipService/ReadCoordinatorCatalogConfigPolicy",
        coordinators
            .read_coordinator_catalog_config_policy(
                wire::ReadCoordinatorCatalogConfigPolicyRequest::default(),
            )
            .await,
    );

    // RootDirectoryReadService (1)
    let mut directory =
        wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(
            channel.clone(),
        );
    expect_mounted(
        "RootDirectoryReadService/ResolveScopeRoute",
        directory
            .resolve_scope_route(wire::ResolveScopeRouteRequest::default())
            .await,
    );

    // SourceBootstrapService (4)
    let mut bootstrap =
        wire::source_bootstrap_service_client::SourceBootstrapServiceClient::new(channel.clone());
    expect_mounted(
        "SourceBootstrapService/InstallCatalogConfigQualification",
        bootstrap
            .install_catalog_config_qualification(
                wire::InstallCatalogConfigQualificationRequest::default(),
            )
            .await,
    );
    expect_mounted(
        "SourceBootstrapService/ResolveCatalogConfigQualification",
        bootstrap
            .resolve_catalog_config_qualification(
                wire::ResolveCatalogConfigQualificationRequest::default(),
            )
            .await,
    );
    expect_mounted(
        "SourceBootstrapService/MutateSourceBootstrap",
        bootstrap
            .mutate_source_bootstrap(wire::SourceBootstrapMutationRequest::default())
            .await,
    );
    expect_mounted(
        "SourceBootstrapService/ResolveSourceBootstrap",
        bootstrap
            .resolve_source_bootstrap(wire::ResolveSourceBootstrapRequest::default())
            .await,
    );

    // RootGroupProvisionService (3)
    let mut groups =
        wire::root_group_provision_service_client::RootGroupProvisionServiceClient::new(
            channel.clone(),
        );
    expect_mounted(
        "RootGroupProvisionService/MutateRootGroup",
        groups
            .mutate_root_group(wire::RootGroupMutationRequest::default())
            .await,
    );
    expect_mounted(
        "RootGroupProvisionService/ResolveRootGroup",
        groups
            .resolve_root_group(wire::ResolveRootGroupRequest::default())
            .await,
    );
    expect_mounted(
        "RootGroupProvisionService/ReadRootGroupStatus",
        groups
            .read_root_group_status(wire::ReadRootGroupStatusRequest::default())
            .await,
    );

    // SourceAuthorityService
    let mut source =
        wire::source_authority_service_client::SourceAuthorityServiceClient::new(channel.clone());
    expect_mounted(
        "SourceAuthorityService/MutateSourceAuthority",
        source
            .mutate_source_authority(wire::SourceAuthorityMutationRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ResolveSourceAuthority",
        source
            .resolve_source_authority(wire::ResolveSourceAuthorityRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadCatalogConfigTransfer",
        source
            .read_catalog_config_transfer(wire::ReadCatalogConfigTransferRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadSourceQueryAdmission",
        source
            .read_source_query_admission(wire::ReadSourceQueryAdmissionRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadCurrentSourceActor",
        source
            .read_current_source_actor(wire::ReadCurrentSourceActorRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadSourceSqlSession",
        source
            .read_source_sql_session(wire::ReadSourceSqlSessionRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadSourceCatalogAcl",
        source
            .read_source_catalog_acl(wire::ReadSourceCatalogAclRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/RegisterOriginalSourceTask",
        source
            .register_original_source_task(wire::RegisterOriginalSourceTaskRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadEmbeddingModels",
        source
            .read_embedding_models(wire::ReadEmbeddingModelsRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadAiModels",
        source
            .read_ai_models(wire::ReadAiModelsRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadRealtimeEventSlot",
        source
            .read_realtime_event_slot(wire::ReadRealtimeEventSlotRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadLanceOrdinarySlot",
        source
            .read_lance_ordinary_slot(wire::ReadLanceOrdinarySlotRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadGeneratedWork",
        source
            .read_generated_work(wire::ReadGeneratedWorkRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadTrainingDataset",
        source
            .read_training_dataset(wire::ReadTrainingDatasetRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadLanceMaintenanceSource",
        source
            .read_lance_maintenance_source(wire::ReadLanceMaintenanceSourceRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadLanceNamespace",
        source
            .read_lance_namespace(wire::ReadLanceNamespaceRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadLanceBlobAcceptance",
        source
            .read_lance_blob_acceptance(wire::ReadLanceBlobAcceptanceRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadLanceDeclaration",
        source
            .read_lance_declaration(wire::ReadLanceDeclarationRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadRunningStreams",
        source
            .read_running_streams(wire::ReadRunningStreamsRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadStreamDefinitions",
        source
            .read_stream_definitions(wire::ReadStreamDefinitionsRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadSecurityAudit",
        source
            .read_security_audit(wire::ReadSecurityAuditRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadFileRegistry",
        source
            .read_file_registry(wire::ReadFileRegistryRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadIcebergInput",
        source
            .read_iceberg_input(wire::ReadIcebergInputRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadManagedIcebergCatalog",
        source
            .read_managed_iceberg_catalog(wire::ReadManagedIcebergCatalogRequest::default())
            .await,
    );

    expect_mounted(
        "SourceAuthorityService/ReadScheduledQualityRules",
        source
            .read_scheduled_quality_rules(wire::ReadScheduledQualityRulesRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadQualityRules",
        source
            .read_quality_rules(wire::ReadQualityRulesRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadWriteQualityRules",
        source
            .read_write_quality_rules(wire::ReadWriteQualityRulesRequest::default())
            .await,
    );
    expect_mounted(
        "SourceAuthorityService/ReadQualityResult",
        source
            .read_quality_result(wire::ReadQualityResultRequest::default())
            .await,
    );

    expect_mounted(
        "SourceAuthorityService/ReadIndexDirectory",
        source
            .read_index_directory(wire::ReadIndexDirectoryRequest::default())
            .await,
    );

    expect_mounted(
        "SourceAuthorityService/ReadMaterializationPublications",
        source
            .read_materialization_publications(
                wire::ReadMaterializationPublicationsRequest::default(),
            )
            .await,
    );

    expect_mounted(
        "SourceAuthorityService/ReadSemanticView",
        source
            .read_semantic_view(wire::ReadSemanticViewRequest::default())
            .await,
    );

    // QueryJournalService (8)
    let mut journal =
        wire::query_journal_service_client::QueryJournalServiceClient::new(channel.clone());
    expect_mounted(
        "QueryJournalService/MutateQueryJournal",
        journal
            .mutate_query_journal(wire::QueryJournalMutationRequest::default())
            .await,
    );
    expect_mounted(
        "QueryJournalService/ResolveQueryJournal",
        journal
            .resolve_query_journal(wire::ResolveQueryJournalRequest::default())
            .await,
    );
    expect_mounted(
        "QueryJournalService/ReadLineageDelivery",
        journal
            .read_lineage_delivery(wire::ReadLineageDeliveryRequest::default())
            .await,
    );
    expect_mounted(
        "QueryJournalService/ListQueryTerminalAudits",
        journal
            .list_query_terminal_audits(wire::ListQueryTerminalAuditsRequest::default())
            .await,
    );
    expect_mounted(
        "QueryJournalService/ReadQueryJournalAcceptance",
        journal
            .read_query_journal_acceptance(wire::ReadQueryJournalAcceptanceRequest::default())
            .await,
    );
    expect_mounted(
        "QueryJournalService/ReadQueryJournalTransfer",
        journal
            .read_query_journal_transfer(wire::ReadQueryJournalTransferRequest::default())
            .await,
    );
    expect_mounted("QueryJournalService/ReadQueryJournalAcceptedFrame", journal.read_query_journal_accepted_frame(wire::ReadQueryJournalAcceptedFrameRequest::default()).await);
    expect_mounted(
        "QueryJournalService/ReadCurrentJournalProviderActor",
        journal
            .read_current_journal_provider_actor(
                wire::ReadCurrentJournalProviderActorRequest::default(),
            )
            .await,
    );

    // TaskWindowService (3)
    let mut task_windows =
        wire::task_window_service_client::TaskWindowServiceClient::new(channel.clone());
    expect_mounted(
        "TaskWindowService/MutateTaskWindow",
        task_windows
            .mutate_task_window(wire::TaskWindowMutationRequest::default())
            .await,
    );
    expect_mounted(
        "TaskWindowService/ResolveTaskWindow",
        task_windows
            .resolve_task_window(wire::ResolveTaskWindowRequest::default())
            .await,
    );
    expect_mounted(
        "TaskWindowService/ReadTaskWindow",
        task_windows
            .read_task_window(wire::ReadTaskWindowRequest::default())
            .await,
    );

    // Real positive read path on a non-provider family, then a real root actor read.
    let resolve = directory
        .resolve_scope_route(wire::ResolveScopeRouteRequest {
            root_route: Some(root_wire_route(&cluster, genesis_rev)),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            absolute_deadline: Some(deadline()),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        resolve.result,
        Some(wire::resolve_scope_route_response::Result::Route(_))
    ));
    let actor = recovery
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(root_wire_route(&cluster, genesis_rev)),
            absolute_deadline: Some(deadline()),
        })
        .await
        .unwrap()
        .into_inner();
    match actor.result {
        Some(wire::read_root_recovery_actor_response::Result::Actor(observed)) => {
            assert_eq!(observed.certificate_sha256, admin_cert.to_vec());
            assert_eq!(observed.enrollment_revision, Some(genesis_rev));
        }
        other => panic!("current root administrator read failed on mounted listener: {other:?}"),
    }

    // MetaBackupProviderService belongs to the separate provider process.
    let mut provider =
        wire::meta_backup_provider_service_client::MetaBackupProviderServiceClient::new(
            channel.clone(),
        );
    let not_on_meta = provider
        .preflight_backup_target(wire::MetaBackupPreflightRequest::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            not_on_meta.code(),
            tonic::Code::Unimplemented | tonic::Code::NotFound
        ),
        "MetaBackupProviderService unexpectedly exposed on MetaServer: {not_on_meta:?}"
    );
    drop((
        execution,
        workers,
        recovery,
        backup,
        coordinators,
        directory,
        bootstrap,
        groups,
        source,
        journal,
        task_windows,
        provider,
    ));

    // MetaPeerService is mounted on the dedicated mTLS peer listener.
    let peer_channel = connect_channel(dir, peers[0], "admin").await;
    let mut peer = wire::meta_peer_service_client::MetaPeerServiceClient::new(peer_channel);
    expect_mounted(
        "MetaPeerService/Vote",
        peer.vote(wire::PeerVoteRequest::default()).await,
    );
    expect_mounted(
        "MetaPeerService/PreVote",
        peer.pre_vote(wire::PeerVoteRequest::default()).await,
    );
    expect_mounted(
        "MetaPeerService/AppendEntries",
        peer.append_entries(wire::PeerAppendRequest::default())
            .await,
    );
    let mut snapshot = tonic::Request::new(tokio_stream::empty::<wire::PeerSnapshotFrame>());
    snapshot.set_timeout(Duration::from_secs(3));
    expect_mounted(
        "MetaPeerService/InstallSnapshot",
        peer.install_snapshot(snapshot).await,
    );
    expect_mounted(
        "MetaPeerService/ReadRootGenesisApplied",
        peer.read_root_genesis_applied(wire::PeerRootGenesisAppliedRequest::default())
            .await,
    );
    expect_mounted(
        "MetaPeerService/ReadRootRecovery",
        peer.read_root_recovery(wire::PeerRootRecoveryRequest::default())
            .await,
    );
    expect_mounted(
        "MetaPeerService/ReadScopeRecovery",
        peer.read_scope_recovery(wire::PeerRootRecoveryRequest::default())
            .await,
    );
    expect_mounted(
        "MetaPeerService/ReadBackupProviderRole",
        peer.read_backup_provider_role(wire::PeerBackupProviderRoleRequest::default())
            .await,
    );
    expect_mounted(
        "MetaPeerService/ReadDirectoryPlacement",
        peer.read_directory_placement(wire::PeerDirectoryPlacementRequest::default())
            .await,
    );
    expect_mounted(
        "MetaPeerService/ReadPendingGroupPlacement",
        peer.read_pending_group_placement(wire::PeerPendingGroupPlacementRequest::default())
            .await,
    );
    expect_mounted(
        "MetaPeerService/ReadGroupBootstrapApplied",
        peer.read_group_bootstrap_applied(wire::PeerGroupBootstrapAppliedRequest::default())
            .await,
    );
    // This method enforces the remote-only host role before decoding a
    // placement. A root process must refuse it even for an administrator.
    let refusal = peer
        .read_local_group_readiness(wire::PeerLocalGroupReadinessRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::PermissionDenied);
    assert_eq!(refusal.message(), "local target readiness denied");
    drop(peer);

    proc0.stop_gracefully(Duration::from_secs(20));
}
