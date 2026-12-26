#![cfg(unix)]
#![recursion_limit = "256"]
//! Real compiled `meta-server` OS-process storage and fault qualification.
//! Each case launches the actual production binary with pinned mTLS and
//! exercises real committed root metadata over the production RPC:
//! - ordinary commit plus abrupt SIGKILL / ordinary restart (RPO=0);
//! - corrupted WAL, truncated MANIFEST, deleted CURRENT and lost WAL before
//!   or after recovery to SST fail closed without replacement durable state;
//! - read-only storage fails safe and recovers the exact prior state;
//! - real bounded APFS volume ENOSPC on live writes and fresh-root startup
//!   (macOS `hdiutil`) plus portable OS `RLIMIT_FSIZE` EFBIG allocation limit;
//! - stalled production process (`SIGSTOP`) deadline rejection and cancelled
//!   writes resolving without false acknowledgment;
//! - real-process deadline skew and elapsed root-recovery lease expiry, plus
//!   the in-process runtime clock-uncertainty qualification module;
//! - bounded configurable mixed read/write/restart soak with RSS/disk bounds.
//!
//! The fixtures deliberately live only in per-test temporary directories.
//! Block-device latency injection is not available without host
//! instrumentation, so stalled scheduling is used for the I/O stall cases.
//! Cross-host and multi-day soak remain separate qualification gates.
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
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Child, ChildStderr, Command, ExitStatus, Stdio},
    sync::{mpsc, Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "../../testing/pki.rs"]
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

/// A real, user-space bounded filesystem created only for one qualification
/// process. APFS enforces actual block allocation, so writes to the real
/// production RocksDB store fail with the OS ENOSPC error once exhausted.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
struct BoundedVolume {
    mount: PathBuf,
    device: u64,
    attached: bool,
}
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
impl BoundedVolume {
    fn create(base: &Path, size: &str, name: &str) -> Self {
        // hdiutil also attaches while formatting. Keep both APFS tests on
        // distinct volumes and exclude Spotlight writes on the tiny images.
        let label = format!("PangrovaS12-{}-{name}", std::process::id());
        let image = base.join(format!("{label}.dmg"));
        let mount = base.join(format!("{label}-mnt"));
        fs::DirBuilder::new().mode(0o700).create(&mount).unwrap();
        let mount = fs::canonicalize(&mount).unwrap();
        let create = Command::new("hdiutil")
            .args([
                "create",
                "-size",
                size,
                "-fs",
                "APFS",
                "-volname",
                &label,
                "-nospotlight",
                "-verbose",
                &path_arg(&image),
            ])
            .output()
            .unwrap_or_else(|error| panic!("execute hdiutil create for bounded storage: {error}"));
        assert!(
            create.status.success(),
            "hdiutil create APFS {label} size={size} failed ({}): {} {}",
            create.status,
            String::from_utf8_lossy(&create.stdout),
            String::from_utf8_lossy(&create.stderr)
        );
        let mut volume = Self {
            device: fs::metadata(&mount).unwrap().dev(),
            mount,
            attached: false,
        };
        let attach = Command::new("hdiutil")
            .args([
                "attach",
                &path_arg(&image),
                "-nobrowse",
                "-noverify",
                "-mountpoint",
                &path_arg(&volume.mount),
            ])
            .output()
            .unwrap_or_else(|error| panic!("execute hdiutil attach for bounded storage: {error}"));
        assert!(
            attach.status.success(),
            "hdiutil attach {label} failed ({}): {} {}",
            attach.status,
            String::from_utf8_lossy(&attach.stdout),
            String::from_utf8_lossy(&attach.stderr)
        );
        // Own the successful attachment before any fallible inspection.
        // Never detach a path still on its original parent filesystem.
        volume.attached = true;
        let device = fs::metadata(&volume.mount)
            .expect("inspect attached APFS volume")
            .dev();
        volume.attached = device != volume.device;
        assert!(
            volume.attached,
            "bounded filesystem is not mounted on its own device"
        );
        volume.device = device;
        volume
    }
    fn mount(&self) -> &Path {
        &self.mount
    }
    fn detach(&mut self) {
        if !self.attached {
            return;
        }
        self.attached = false;
        let status = Command::new("hdiutil")
            .args(["detach", &path_arg(&self.mount)])
            .status();
        if status.is_ok_and(|status| status.success()) {
            return;
        }
        let forced = Command::new("hdiutil")
            .args(["detach", "-force", &path_arg(&self.mount)])
            .status()
            .expect("execute forced hdiutil detach");
        assert!(forced.success(), "hdiutil detach -force failed");
    }
}
impl Drop for BoundedVolume {
    fn drop(&mut self) {
        if !self.attached {
            return;
        }
        self.attached = false;
        let _ = Command::new("hdiutil")
            .args(["detach", "-force", &path_arg(&self.mount)])
            .status();
    }
}

/// Consume every allocatable block on the bounded volume through ordinary OS
/// writes to a real file. The final writes must observe ENOSPC so a following
/// production write cannot succeed because of unaccounted free space.
#[cfg(target_os = "macos")]
fn fill_until_enospc(volume: &BoundedVolume) -> (PathBuf, u64) {
    let filler = volume.mount().join("s12-allocation-filler");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&filler)
        .unwrap();
    assert_eq!(
        file.metadata().unwrap().dev(),
        volume.device,
        "filler must be on the original APFS device"
    );
    let mut written = 0u64;
    let mut chunk = 256 * 1024usize;
    let mut one_byte_failures = 0usize;
    let limit = 64 * 1024 * 1024usize;
    loop {
        assert!(
            written < limit as u64,
            "bounded volume filler exceeded expected capacity"
        );
        let buffer = vec![0x5a_u8; chunk];
        match file.write(&buffer) {
            Ok(0) => panic!("filler write returned zero bytes"),
            Ok(count) => {
                written += count as u64;
                one_byte_failures = 0;
            }
            // EFBIG and EDQUOT are separate allocation failures. Neither
            // proves exhaustion of this APFS volume.
            Err(error) if error.kind() == std::io::ErrorKind::StorageFull => {
                if chunk > 1 {
                    chunk = (chunk / 4).max(1);
                    one_byte_failures = 0;
                } else {
                    one_byte_failures += 1;
                    if one_byte_failures >= 256 {
                        break;
                    }
                }
            }
            Err(error) => panic!("filler write failed unexpectedly: {error}"),
        }
    }
    assert!(
        one_byte_failures >= 256,
        "bounded volume did not reach a stable ENOSPC condition"
    );
    (filler, written)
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
    _volume: Option<BoundedVolume>,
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
    extended_soak_limits: bool,
) {
    let value = meta_protocol::receipt::archive::backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state::max_state_value_bytes().unwrap());
    let key = meta_protocol::state::max_state_key_bytes();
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
                "max_live_index": 16384,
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
                    "max_records": if extended_soak_limits { 8192 } else { 512 },
                    "max_stream_bytes": if extended_soak_limits { 64 * 1024 * 1024 } else { 16 * 1024 * 1024 },
                    "max_key_bytes": 2048,
                    "max_value_bytes": value
                },
                "artifact": {
                    "stage_records": 16,
                    "stage_bytes": mutation.max(2 * 1024 * 1024),
                    "artifact_files": 32,
                    "artifact_bytes": if extended_soak_limits { 256 * 1024 * 1024 } else { 64 * 1024 * 1024 },
                    "max_inactive_records": if extended_soak_limits { 8192 } else { 1024 },
                    "max_inactive_bytes": if extended_soak_limits { 64 * 1024 * 1024 } else { 32 * 1024 * 1024 },
                    "gc_records": 16,
                    "gc_bytes": mutation.max(2 * 1024 * 1024),
                    "uniqueness_records": if extended_soak_limits { 8192 } else { 512 },
                    "uniqueness_bytes": if extended_soak_limits { 64 * 1024 * 1024 } else { 16 * 1024 * 1024 }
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
    setup_fixture_with_volume(name, None, false)
}

fn setup_soak_fixture(name: &str) -> Fixture {
    setup_fixture_with_volume(name, None, true)
}

#[cfg(target_os = "macos")]
fn setup_bounded_fixture(name: &str, size: &str) -> Fixture {
    setup_fixture_with_volume(name, Some(size), false)
}

fn setup_fixture_with_volume(name: &str, bounded_size: Option<&str>, soak: bool) -> Fixture {
    let base = std::env::temp_dir().join(format!(
        "pangrova-storage-fault-{name}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = private_dir(&base);
    let root = TempRoot(dir.clone());
    let volume = bounded_size.map(|size| BoundedVolume::create(&dir, size, name));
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
            max_actors: if soak { 1200 } else { 32 },
            max_bytes: if soak { 8 * 1024 * 1024 } else { 512 * 1024 },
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
            max_count: if soak { 1200 } else { 32 },
            max_bytes: if soak { 8 * 1024 * 1024 } else { 256 * 1024 },
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: if soak { 4096 } else { 512 },
        max_group_bytes: if soak {
            64 * 1024 * 1024
        } else {
            16 * 1024 * 1024
        },
        unreleased_max_log_entries: if soak { 8192 } else { 128 },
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
    let storage_root = match &volume {
        Some(volume) => private_dir(&volume.mount().join("node-0")),
        None => private_dir(&dir.join("node-0")),
    };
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
        soak,
    );
    Fixture {
        _volume: volume,
        _root: root,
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
        let child = command.spawn().unwrap_or_else(|error| {
            panic!("spawn actual meta-server process for {label}: {error}")
        });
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
    fn signal(&self, signal: &str) {
        let pid = self.pid().to_string();
        let sent = Command::new("kill")
            .args([signal, &pid])
            .status()
            .unwrap_or_else(|error| panic!("send {signal} to {}: {error}", self.label));
        assert!(sent.success(), "send {signal} to {} failed", self.label);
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
                        panic!(
                            "{} did not terminate after SIGKILL within {timeout:?}",
                            self.label
                        );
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

fn fresh_args(fixture: &Fixture) -> Vec<String> {
    vec![
        "fresh-root".into(),
        path_arg(&fixture.config),
        hex(ROOT_GROUP),
        hex(PROCESS_INCARNATION),
        path_arg(&fixture.manifest),
        path_arg(&fixture.genesis),
        path_arg(&fixture.key_path),
        hex(&fixture.key_sha),
    ]
}

fn serve_args(config: &Path) -> Vec<String> {
    vec![
        "serve".into(),
        path_arg(config),
        hex(ROOT_GROUP),
        hex(PROCESS_INCARNATION),
    ]
}

fn fresh_command(fixture: &Fixture) -> Command {
    let mut command = Command::new(BIN);
    command.args(fresh_args(fixture));
    command
}

fn serve_command(config: &Path) -> Command {
    let mut command = Command::new(BIN);
    command.args(serve_args(config));
    command
}

/// A real OS `RLIMIT_FSIZE` allocation limit applied to the actual product
/// process. Ignoring SIGXFSZ makes the kernel return EFBIG to the real
/// RocksDB/WAL write syscall instead of terminating the process by signal.
fn limited_command(args: Vec<String>, limit_blocks: u64) -> Command {
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(format!(
            "trap '' 25; ulimit -f {limit_blocks}; exec \"$0\" \"$@\""
        ))
        .arg(BIN)
        .args(args);
    command
}

fn spawn_fresh(fixture: &Fixture) -> ManagedProcess {
    ManagedProcess::spawn(fresh_command(fixture), "fresh-root".into())
}

fn spawn_serve(config: &Path, label: &str) -> ManagedProcess {
    ManagedProcess::spawn(serve_command(config), label.into())
}

fn monitor_stderr(
    process: &mut ManagedProcess,
) -> (
    Arc<Mutex<Vec<String>>>,
    mpsc::Receiver<Result<Option<u64>, String>>,
) {
    let stderr = process.take_stderr();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let collected = lines.clone();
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
                            let _ = tx.send(Err(line.clone()));
                            notified = true;
                        }
                        _ => {}
                    }
                }
            }
            collected.lock().unwrap().push(line);
        }
        if !notified {
            let _ = tx.send(Err("child stderr closed before listener_ready".to_string()));
        }
    });
    (lines, rx)
}

fn await_monitored_ready(
    rx: mpsc::Receiver<Result<Option<u64>, String>>,
    timeout: Duration,
) -> Option<u64> {
    match rx.recv_timeout(timeout) {
        Ok(Ok(index)) => index,
        Ok(Err(line)) => panic!("meta-server startup failed: {line}"),
        Err(error) => panic!("timed out awaiting listener_ready: {error}"),
    }
}

fn process_rss_kib(pid: u32) -> u64 {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .expect("measure actual process RSS");
    assert!(
        output.status.success(),
        "ps rss failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout)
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

async fn mutate_with_client(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        tonic::transport::Channel,
    >,
    request: wire::RootRecoveryMutationRequest,
) -> wire::root_recovery_mutation_response::Result {
    client
        .mutate_root_recovery(request)
        .await
        .expect("production mutation transport")
        .into_inner()
        .result
        .expect("production mutation result")
}

async fn resolve_with_client(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        tonic::transport::Channel,
    >,
    original: &wire::RootRecoveryMutationRequest,
    deadline: InstantValue,
) -> wire::resolve_root_recovery_operation_response::Result {
    let response = client
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(original.clone()),
            status_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(deadline.epoch_second),
                nano: Some(deadline.nano),
            }),
        })
        .await
        .expect("production resolve transport")
        .into_inner();
    response.result.expect("production resolve result")
}

async fn connect_channel(
    dir: &Path,
    addr: SocketAddr,
    client_name: &str,
) -> tonic::transport::Channel {
    connect_channel_with_timeout(dir, addr, client_name, Duration::from_secs(5)).await
}

async fn connect_channel_with_timeout(
    dir: &Path,
    addr: SocketAddr,
    client_name: &str,
    timeout: Duration,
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
        .timeout(timeout)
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
) -> (
    wire::RootRecoveryMutationRequest,
    wire::RootActorMutationReceipt,
) {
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
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt)) = response.result
    else {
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
    expect_startup_failure(command, label, timeout)
}

fn expect_fresh_startup_failure(fixture: &Fixture, label: &str, timeout: Duration) -> String {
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
    expect_startup_failure(command, label, timeout)
}

fn expect_startup_failure(mut command: Command, label: &str, timeout: Duration) -> String {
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
                        "{label}: meta-server did not fail closed within {timeout:?}; stderr={diagnostics}"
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
        "{label}: expected non-zero exit on storage failure, got {status:?}; stderr={diagnostics}"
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
            assert!(
                child_metadata.is_file(),
                "unexpected non-file {}",
                child.display()
            );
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
                out.insert(
                    relative,
                    (bytes.len() as u64, Sha256::digest(&bytes).into()),
                );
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
            path.extension()
                .is_some_and(|extension| extension == std::ffi::OsStr::new("log"))
                && path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(|stem| {
                        !stem.is_empty() && stem.bytes().all(|byte| byte.is_ascii_digit())
                    })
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
        false,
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
    assert!(
        genesis_rev >= 1,
        "fresh root genesis revision must be positive"
    );

    let (original_request, original_receipt) =
        commit_readonly_actor(&fixture, genesis_rev, b"storage-fault-sigkill-1").await;
    let pre_crash_receipt =
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &original_request).await;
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

    let survived_receipt =
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &original_request).await;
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
async fn missing_active_wal_after_sst_recovery_cannot_serve_a_stale_prefix() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_fixture("sst-tail");
    let group = fixture.dir.join("node-0").join(GROUP_COMPONENT);
    let mut fresh = spawn_fresh(&fixture);
    let genesis = await_listener_ready(fresh.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root committed genesis");
    let (baseline, baseline_receipt) =
        commit_readonly_actor(&fixture, genesis, b"storage-fault-before-sst").await;
    fresh.kill_abruptly(Duration::from_secs(10));
    let initial_wals = find_wal_files(&group);
    assert!(!initial_wals.is_empty());

    // Ordinary writable recovery flushes the first WAL. A later lost WAL
    // can now leave a readable identity and an apparently healthy old root.
    let mut resumed = spawn_serve(&fixture.config, "serve-before-tail-write");
    let _ = await_listener_ready(resumed.take_stderr(), Duration::from_secs(30));
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline).await,
        baseline_receipt
    );
    assert!(
        fs::read_dir(&group).unwrap().any(|entry| {
            let path = entry.unwrap().path();
            path.extension().is_some_and(|ext| ext == "sst")
                && fs::metadata(path).unwrap().len() > 0
        }),
        "ordinary recovery did not create an SST"
    );
    let cert = pki::issue_cert(&fixture.dir, "tail-probe");
    let tail = enroll_backup_provider_request(
        &fixture.cluster,
        genesis,
        fixture.admin_cert,
        b"storage-fault-after-sst",
        cert,
        "tail-probe",
        "tail-probe-inc",
        shift(now_utc(), 120),
    );
    let response = mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, tail.clone())
        .await
        .expect("post-SST enrollment RPC");
    let Some(wire::root_recovery_mutation_response::Result::Actor(receipt)) = response.result
    else {
        panic!("post-SST operation was not acknowledged: {response:?}");
    };
    assert_eq!(receipt.certificate_sha256, cert);
    assert_eq!(receipt.active, Some(true));
    let revision = receipt.applied_revision.unwrap();
    assert!(revision > baseline_receipt.applied_revision.unwrap());
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &tail).await,
        receipt
    );
    resumed.kill_abruptly(Duration::from_secs(10));

    let (storage, config, addr) = prepare_isolated_copy(&fixture, &group, "missing-active-wal");
    let copy = storage.join(GROUP_COMPONENT);
    let intact = durable_fingerprint(&copy);
    assert_eq!(intact, durable_fingerprint(&group));
    let wals = find_wal_files(&copy);
    let [active] = wals.as_slice() else {
        panic!("expected the new active WAL after SST recovery: {wals:?}");
    };
    assert!(!initial_wals.contains(&group.join(active.file_name().unwrap())));
    assert!(fs::metadata(active).unwrap().len() > 0);
    let held = fixture.dir.join("held-active-wal");
    fs::rename(active, &held).unwrap();
    let damaged = durable_fingerprint(&copy);
    let diagnostics =
        expect_serve_startup_failure(&config, "missing active WAL", Duration::from_secs(20));
    assert!(
        diagnostics.contains("existing RocksDB group is missing its active WAL"),
        "startup failed for an unrelated reason: {diagnostics}"
    );
    assert_eq!(
        durable_fingerprint(&copy),
        damaged,
        "failed serve rewrote durable state"
    );

    fs::rename(held, active).unwrap();
    assert_eq!(durable_fingerprint(&copy), intact);
    let mut restored = spawn_serve(&config, "serve-restored-active-wal");
    let _ = await_listener_ready(restored.take_stderr(), Duration::from_secs(30));
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, addr, &baseline).await,
        baseline_receipt
    );
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, addr, &tail).await,
        receipt
    );
    let probe = run_probe_ready(
        &fixture.dir,
        addr,
        fixture.user_leaf,
        "tail-probe",
        &fixture.cluster,
        genesis,
        3000,
    );
    assert!(
        probe.status.success(),
        "restored actor probe: {}",
        String::from_utf8_lossy(&probe.stderr)
    );
    let ready: serde_json::Value = serde_json::from_slice(&probe.stdout).unwrap();
    assert_eq!(ready["ready"], true);
    assert!(ready["applied_index"].as_u64().unwrap() >= revision);
    restored.stop_gracefully(Duration::from_secs(20));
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
    copy_tree(
        &fixture.dir.join("node-0").join(GROUP_COMPONENT),
        &backup_group,
    );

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
                assert!(
                    !wals.is_empty(),
                    "{mode}: fixture did not produce real WAL files"
                );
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
                assert!(
                    !wals.is_empty(),
                    "{mode}: fixture did not produce real WAL files"
                );
                for wal in wals {
                    fs::remove_file(wal).unwrap();
                }
            }
            other => unreachable!("unknown corruption mode {other}"),
        }
        let before = durable_fingerprint(&group_dir);
        let diagnostics =
            expect_serve_startup_failure(&config, description, Duration::from_secs(20));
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

async fn resolve_root_recovery_response(
    dir: &Path,
    user_addr: SocketAddr,
    original: &wire::RootRecoveryMutationRequest,
) -> wire::ResolveRootRecoveryOperationResponse {
    let channel = connect_channel(dir, user_addr, "admin").await;
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(channel);
    let deadline = shift(now_utc(), 10);
    client
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(original.clone()),
            status_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(deadline.epoch_second),
                nano: Some(deadline.nano),
            }),
        })
        .await
        .expect("execute production resolve_root_recovery_operation")
        .into_inner()
}

async fn mutate_root_recovery_raw(
    dir: &Path,
    user_addr: SocketAddr,
    request: wire::RootRecoveryMutationRequest,
) -> Result<wire::RootRecoveryMutationResponse, tonic::Status> {
    let channel = connect_channel(dir, user_addr, "admin").await;
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(channel);
    client
        .mutate_root_recovery(request)
        .await
        .map(tonic::Response::into_inner)
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_filesystem_enospc_fails_closed_without_ack_and_recovers_committed_state() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // A small real APFS volume bounds block allocation for the actual
    // production RocksDB WAL/store. This is a genuine OS ENOSPC fixture, not
    // a mocked storage error.
    let mut fixture = setup_bounded_fixture("enospc", "8m");
    let mut process = spawn_fresh(&fixture);
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root must emit committed genesis applied index");
    let (baseline_request, baseline_receipt) =
        commit_readonly_actor(&fixture, genesis_rev, b"storage-fault-enospc-baseline").await;
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline_request).await,
        baseline_receipt
    );

    let volume = fixture._volume.as_ref().expect("bounded volume");
    let (filler, filled_bytes) = fill_until_enospc(volume);
    eprintln!(
        "S12_ENOSPC_FILL filler_bytes={filled_bytes} mount={}",
        volume.mount().display()
    );

    let failed_cert = pki::issue_cert(&fixture.dir, "enospc-target");
    let failed_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"storage-fault-enospc-write",
        failed_cert,
        "enospc-target",
        "enospc-target-inc",
        shift(now_utc(), 120),
    );
    let outcome =
        mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, failed_request.clone()).await;
    let response = outcome
        .expect("ENOSPC production mutation must return a typed fail-closed response")
        .result
        .expect("ENOSPC mutation result presence");
    match response {
        wire::root_recovery_mutation_response::Result::Actor(receipt) => {
            panic!("ENOSPC write returned an acknowledged receipt: {receipt:?}");
        }
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            eprintln!(
                "S12_ENOSPC_MUTATION_RESULT unavailable_reason={}",
                unavailable.reason
            );
        }
        other => panic!("ENOSPC mutation returned an unexpected result: {other:?}"),
    }
    assert!(
        matches!(process.child.as_mut().unwrap().try_wait().unwrap(), None),
        "production process exited instead of quarantining its failed storage handle"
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
        !probe.status.success(),
        "quarantined full-disk process still advertised ready: {}",
        String::from_utf8_lossy(&probe.stdout)
    );
    // Restore filesystem space. The failed live handle must still refuse new
    // acknowledged writes; a later ordinary restart must reopen the exact
    // committed prefix.
    fs::remove_file(&filler).expect("remove ENOSPC filler");
    let rewrite_cert = pki::issue_cert(&fixture.dir, "enospc-after-restore");
    let rewrite_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"storage-fault-enospc-live-retry",
        rewrite_cert,
        "enospc-after-restore",
        "enospc-after-restore-inc",
        shift(now_utc(), 120),
    );
    let live = mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, rewrite_request.clone())
        .await
        .expect("quarantined live write must return a typed response")
        .result
        .expect("quarantined live result presence");
    match live {
        wire::root_recovery_mutation_response::Result::Actor(receipt) => panic!(
            "quarantined failed-write handle acknowledged another mutation after space restore: {receipt:?}"
        ),
        wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
            eprintln!("S12_ENOSPC_LIVE_RESTORED unavailable_reason={}", unavailable.reason);
        }
        other => panic!("live restored mutation returned an unexpected result: {other:?}"),
    }
    process.stop_gracefully(Duration::from_secs(20));

    let mut restarted = spawn_serve(&fixture.config, "serve-after-enospc-restore");
    let _ = await_listener_ready(restarted.take_stderr(), Duration::from_secs(30));
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline_request).await,
        baseline_receipt,
        "committed baseline receipt did not survive ENOSPC and restart"
    );
    for (label, original) in [
        ("failed-write", &failed_request),
        ("live-retry", &rewrite_request),
    ] {
        let resolved =
            resolve_root_recovery_response(&fixture.dir, fixture.user_addr, original).await;
        match resolved.result {
            Some(wire::resolve_root_recovery_operation_response::Result::Missing(missing)) => {
                assert_eq!(missing.operation_id, original.operation_id.clone().unwrap());
                eprintln!("S12_ENOSPC_RESOLVED label={label} outcome=missing");
            }
            Some(wire::resolve_root_recovery_operation_response::Result::Actor(receipt)) => {
                unreachable!(
                    "unacknowledged ENOSPC operation {label} unexpectedly committed: {receipt:?}"
                );
            }
            other => panic!("unexpected resolved outcome for {label}: {other:?}"),
        }
    }
    // Space restored: a fresh production write must commit and be readable.
    let recovered_cert = pki::issue_cert(&fixture.dir, "enospc-recovered");
    let recovered_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"storage-fault-enospc-recovered",
        recovered_cert,
        "enospc-recovered",
        "enospc-recovered-inc",
        shift(now_utc(), 120),
    );
    let recovered =
        mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, recovered_request.clone())
            .await
            .expect("post-recovery mutation transport");
    let Some(wire::root_recovery_mutation_response::Result::Actor(recovered_receipt)) =
        recovered.result
    else {
        panic!("post-recovery write did not commit: {recovered:?}");
    };
    assert!(
        recovered_receipt.applied_revision.unwrap() > baseline_receipt.applied_revision.unwrap()
    );
    let resolved =
        resolve_root_recovery_response(&fixture.dir, fixture.user_addr, &recovered_request).await;
    assert!(matches!(
        resolved.result,
        Some(wire::resolve_root_recovery_operation_response::Result::Actor(r)) if r == recovered_receipt
    ));
    restarted.stop_gracefully(Duration::from_secs(20));
    if let Some(volume) = fixture._volume.as_mut() {
        volume.detach();
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_root_on_full_bounded_filesystem_fails_closed_without_replacement_state() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut fixture = setup_bounded_fixture("enospc-startup", "8m");
    let volume = fixture._volume.as_ref().expect("bounded volume");
    let volume_root = volume.mount();
    let (filler, filled_bytes) = fill_until_enospc(volume);
    eprintln!("S12_ENOSPC_STARTUP_FILL filler_bytes={filled_bytes}");
    let diagnostics = expect_fresh_startup_failure(
        &fixture,
        "fresh-root-on-full-volume",
        Duration::from_secs(20),
    );
    assert!(
        diagnostics.contains("No space left on device"),
        "full-volume startup did not report ENOSPC: {diagnostics}"
    );
    assert!(
        diagnostics.contains("\"event\":\"startup_failed\"")
            && diagnostics.contains("\"error_class\":\"capacity_exhausted\""),
        "full-volume startup did not classify the failure as capacity_exhausted: {diagnostics}"
    );
    let storage_root = volume_root.join("node-0");
    let group_dir = storage_root.join(GROUP_COMPONENT);
    assert!(
        !group_dir.join("CURRENT").exists(),
        "failed fresh-root on a full volume left a reusable replacement CURRENT: {}",
        group_dir.display()
    );
    assert!(
        !diagnostics.contains("\"event\":\"listener_ready\""),
        "full-volume fresh-root advertised readiness: {diagnostics}"
    );
    fs::remove_file(&filler).expect("remove startup ENOSPC filler");
    if let Some(volume) = fixture._volume.as_mut() {
        volume.detach();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_process_deadline_rejection_and_cancelled_writes_resolve_without_false_ack() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_fixture("stalled-io");
    let mut process = spawn_fresh(&fixture);
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root must emit committed genesis applied index");
    let (baseline_request, baseline_receipt) =
        commit_readonly_actor(&fixture, genesis_rev, b"storage-fault-stall-baseline").await;
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline_request).await,
        baseline_receipt
    );

    // Stall the real production OS process. Requests arriving with a bounded
    // wall deadline must be rejected after resume, never accepted late.
    let channel = connect_channel(&fixture.dir, fixture.user_addr, "admin").await;
    let mut recovery =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            channel.clone(),
        );
    let mut directory =
        wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(
            channel.clone(),
        );
    let stalled_deadline = shift(now_utc(), 1);
    let stalled_cert = pki::issue_cert(&fixture.dir, "stalled-target");
    let stalled_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"storage-fault-stalled-mutation",
        stalled_cert,
        "stalled-target",
        "stalled-target-inc",
        stalled_deadline,
    );
    process.signal("-STOP");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mutation_future = recovery.mutate_root_recovery(stalled_request.clone());
    let read_future = directory.resolve_scope_route(wire::ResolveScopeRouteRequest {
        root_route: Some(root_wire_route(&fixture.cluster, genesis_rev)),
        scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(stalled_deadline.epoch_second),
            nano: Some(stalled_deadline.nano),
        }),
    });
    let resume = async {
        tokio::time::sleep(Duration::from_millis(1600)).await;
        process.signal("-CONT");
    };
    let (mutation_result, read_result, ()) = tokio::join!(mutation_future, read_future, resume);
    let mutation = mutation_result
        .expect("stalled mutation transport")
        .into_inner();
    match &mutation.result {
        Some(wire::root_recovery_mutation_response::Result::Unavailable(unavailable)) => {
            eprintln!(
                "S12_STALLED_MUTATION unavailable_reason={}",
                unavailable.reason
            );
            assert_eq!(
                unavailable.reason, 4,
                "stalled expired mutation must report deadline"
            );
        }
        other => panic!("stalled expired mutation was not rejected: {other:?}"),
    }
    let read = read_result.expect("stalled read transport").into_inner();
    match &read.result {
        Some(wire::resolve_scope_route_response::Result::Unavailable(unavailable)) => {
            eprintln!("S12_STALLED_READ unavailable_reason={}", unavailable.reason);
            // The directory-route codec maps DeadlineExceeded to reason 5.
            assert_eq!(
                unavailable.reason, 5,
                "stalled expired read must report deadline"
            );
        }
        other => panic!("stalled expired read was not rejected: {other:?}"),
    }
    let resolved =
        resolve_root_recovery_response(&fixture.dir, fixture.user_addr, &stalled_request).await;
    assert!(
        matches!(
            resolved.result,
            Some(wire::resolve_root_recovery_operation_response::Result::Missing(_))
        ),
        "expired stalled mutation produced durable state: {resolved:?}"
    );
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline_request).await,
        baseline_receipt
    );

    // Cancel client RPCs while the production process is stalled. The
    // clients must receive no acknowledged receipt; after resume every
    // original operation must resolve as either exact committed receipt or
    // provably missing, never partial/corrupt state.
    let mut cancelled_requests = Vec::new();
    let mut cancelled_targets = Vec::new();
    for index in 0..6u8 {
        let cert = pki::issue_cert(&fixture.dir, &format!("stalled-cancel-{index}"));
        let request = enroll_backup_provider_request(
            &fixture.cluster,
            genesis_rev,
            fixture.admin_cert,
            format!("storage-fault-stall-cancel-{index}").as_bytes(),
            cert,
            &format!("stalled-cancel-{index}"),
            &format!("stalled-cancel-inc-{index}"),
            shift(now_utc(), 120),
        );
        cancelled_targets.push(cert);
        cancelled_requests.push(request);
    }
    let mut cancelled_tasks = Vec::new();
    process.signal("-STOP");
    tokio::time::sleep(Duration::from_millis(50)).await;
    for request in &cancelled_requests {
        let mut client =
            wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
                channel.clone(),
            );
        let owned = request.clone();
        cancelled_tasks.push(tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_millis(350),
                client.mutate_root_recovery(owned),
            )
            .await
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for task in cancelled_tasks {
        let result = task.await.expect("cancelled task join");
        assert!(
            result.is_err(),
            "client acknowledged a write while the server process was stalled: {result:?}"
        );
    }
    process.signal("-CONT");

    let barrier_cert = pki::issue_cert(&fixture.dir, "stalled-barrier");
    let barrier_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"storage-fault-stall-barrier",
        barrier_cert,
        "stalled-barrier",
        "stalled-barrier-inc",
        shift(now_utc(), 120),
    );
    let barrier =
        mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, barrier_request.clone())
            .await
            .expect("post-stall barrier mutation transport")
            .result
            .expect("post-stall barrier result");
    let wire::root_recovery_mutation_response::Result::Actor(barrier_receipt) = barrier else {
        panic!("production did not recover after stall release: {barrier:?}");
    };
    assert!(barrier_receipt.applied_revision.unwrap() > baseline_receipt.applied_revision.unwrap());

    let mut cancelled_outcomes = Vec::new();
    for (request, target) in cancelled_requests.iter().zip(cancelled_targets.iter()) {
        let resolved =
            resolve_root_recovery_response(&fixture.dir, fixture.user_addr, request).await;
        match resolved.result {
            Some(wire::resolve_root_recovery_operation_response::Result::Missing(missing)) => {
                assert_eq!(missing.operation_id, request.operation_id.clone().unwrap());
                cancelled_outcomes.push(None);
            }
            Some(wire::resolve_root_recovery_operation_response::Result::Actor(receipt)) => {
                assert_eq!(receipt.operation_id, request.operation_id.clone().unwrap());
                assert_eq!(receipt.certificate_sha256, target.to_vec());
                assert_eq!(receipt.active, Some(true));
                assert_eq!(receipt.original_deadline, request.absolute_deadline);
                cancelled_outcomes.push(Some(receipt));
            }
            other => panic!("cancelled write resolved to unsafe/partial outcome: {other:?}"),
        }
    }
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline_request).await,
        baseline_receipt
    );
    process.stop_gracefully(Duration::from_secs(20));

    let mut restarted = spawn_serve(&fixture.config, "serve-after-stall");
    let _ = await_listener_ready(restarted.take_stderr(), Duration::from_secs(30));
    assert_eq!(
        resolve_actor_receipt(&fixture.dir, fixture.user_addr, &baseline_request).await,
        baseline_receipt,
        "baseline receipt changed after stalled-process recovery and restart"
    );
    for (request, expected) in cancelled_requests.iter().zip(cancelled_outcomes.iter()) {
        let resolved =
            resolve_root_recovery_response(&fixture.dir, fixture.user_addr, request).await;
        match (resolved.result, expected) {
            (
                Some(wire::resolve_root_recovery_operation_response::Result::Missing(missing)),
                None,
            ) => assert_eq!(missing.operation_id, request.operation_id.clone().unwrap()),
            (
                Some(wire::resolve_root_recovery_operation_response::Result::Actor(receipt)),
                Some(expected),
            ) => assert_eq!(&receipt, expected),
            (actual, expected) => panic!(
                "post-restart cancelled outcome changed: actual={actual:?} expected={expected:?}"
            ),
        }
    }
    restarted.stop_gracefully(Duration::from_secs(20));
}

fn env_bounded_u64(name: &str, default: u64, minimum: u64, maximum: u64) -> u64 {
    match std::env::var(name) {
        Ok(text) => {
            let value = text
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("{name} must be an unsigned integer"));
            assert!(
                (minimum..=maximum).contains(&value),
                "{name}={value} outside {minimum}..={maximum}"
            );
            value
        }
        Err(_) => default,
    }
}

fn await_shutdown_complete(lines: &Arc<Mutex<Vec<String>>>, timeout: Duration) -> Vec<String> {
    let deadline = Instant::now() + timeout;
    loop {
        let snapshot = lines.lock().unwrap().clone();
        if snapshot
            .iter()
            .any(|line| line.contains("\"event\":\"shutdown_complete\""))
        {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "timed out awaiting clean shutdown_complete event: {snapshot:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn assert_clean_process_events(lines: &[String], label: &str) {
    assert!(
        lines
            .iter()
            .any(|line| line.contains("\"event\":\"shutdown_complete\"")
                && line.contains("\"result\":\"ok\"")),
        "{label}: missing clean shutdown_complete result=ok: {lines:?}"
    );
    assert!(
        !lines
            .iter()
            .any(|line| line.contains("panicked") || line.contains("\"event\":\"startup_failed\"")),
        "{label}: production process reported panic/startup failure: {lines:?}"
    );
}

async fn read_soak_actor_applied(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        tonic::transport::Channel,
    >,
    fixture: &Fixture,
    genesis_rev: u64,
) -> u64 {
    let deadline = shift(now_utc(), 30);
    let response = client
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(root_wire_route(&fixture.cluster, genesis_rev)),
            absolute_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(deadline.epoch_second),
                nano: Some(deadline.nano),
            }),
        })
        .await
        .expect("soak actor read transport")
        .into_inner();
    match response.result.expect("soak actor read result") {
        wire::read_root_recovery_actor_response::Result::Actor(actor) => actor
            .applied
            .and_then(|applied| applied.index)
            .expect("soak actor applied index"),
        other => panic!("soak actor read failed: {other:?}"),
    }
}

async fn assert_all_soak_receipts_exact(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        tonic::transport::Channel,
    >,
    committed: &[(
        wire::RootRecoveryMutationRequest,
        wire::RootActorMutationReceipt,
    )],
    label: &str,
) -> u64 {
    let mut reads = 0u64;
    for (original, expected) in committed {
        let resolved = resolve_with_client(client, original, shift(now_utc(), 60)).await;
        match resolved {
            wire::resolve_root_recovery_operation_response::Result::Actor(receipt) => {
                assert_eq!(
                    &receipt, expected,
                    "{label}: acknowledged receipt changed for operation {:?}",
                    original.operation_id
                );
            }
            other => panic!(
                "{label}: previously acknowledged operation {:?} unavailable: {other:?}",
                original.operation_id
            ),
        }
        reads += 1;
    }
    reads
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_run_mixed_read_write_restart_soak_is_bounded_and_linearizable() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let duration_s = env_bounded_u64("PANGROVA_S12_SOAK_SECONDS", 6, 1, 600);
    let max_writes = env_bounded_u64("PANGROVA_S12_SOAK_MAX_WRITES", 300, 40, 1000);
    let fixture = setup_soak_fixture("soak");
    let storage_root = fixture.dir.join("node-0");
    let mut process = ManagedProcess::spawn(fresh_command(&fixture), "soak-fresh-root".into());
    let (mut lines, ready) = monitor_stderr(&mut process);
    let genesis_rev = await_monitored_ready(ready, Duration::from_secs(30))
        .expect("fresh-root soak must commit genesis applied index");
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect_channel(&fixture.dir, fixture.user_addr, "admin").await,
        );
    let baseline_cert = pki::issue_cert(&fixture.dir, "soak-baseline");
    let baseline_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"soak-baseline",
        baseline_cert,
        "soak-baseline",
        "soak-baseline-inc",
        shift(now_utc(), 60),
    );
    let wire::root_recovery_mutation_response::Result::Actor(baseline_receipt) =
        mutate_with_client(&mut client, baseline_request.clone()).await
    else {
        panic!("soak baseline write did not commit");
    };
    let mut last_revision = baseline_receipt.applied_revision.unwrap();
    let mut committed = vec![(baseline_request, baseline_receipt)];
    let warmup_rss = process_rss_kib(process.pid());
    let warmup_disk = directory_bytes(&storage_root);
    let mut max_rss = warmup_rss;
    let mut max_disk = warmup_disk;
    let mut writes = 0u64;
    let mut reads = 0u64;
    let mut restarts = 0u64;
    let started = Instant::now();
    let mut next_cert = 0u64;
    let restart_points = vec![12u64, 24u64];
    while (started.elapsed() < Duration::from_secs(duration_s) || writes < 40)
        && writes < max_writes
    {
        let cert = pki::issue_cert(&fixture.dir, &format!("soak-write-{next_cert}"));
        next_cert += 1;
        let operation = format!("soak-write-{writes}");
        let request = enroll_backup_provider_request(
            &fixture.cluster,
            genesis_rev,
            fixture.admin_cert,
            operation.as_bytes(),
            cert,
            &format!("soak-logical-{writes}"),
            &format!("soak-incarnation-{writes}"),
            shift(now_utc(), 60),
        );
        match mutate_with_client(&mut client, request.clone()).await {
            wire::root_recovery_mutation_response::Result::Actor(receipt) => {
                assert_eq!(receipt.operation_id, operation.as_bytes());
                assert_eq!(receipt.certificate_sha256, cert.to_vec());
                assert_eq!(receipt.active, Some(true));
                let revision = receipt.applied_revision.unwrap();
                assert!(
                    revision > last_revision,
                    "soak write revision did not advance: {revision} <= {last_revision}"
                );
                last_revision = revision;
                committed.push((request, receipt));
                writes += 1;
            }
            other => panic!("soak write {writes} was not acknowledged: {other:?}"),
        }
        let (original, expected) = &committed[(writes as usize * 7) % committed.len()];
        match resolve_with_client(&mut client, original, shift(now_utc(), 60)).await {
            wire::resolve_root_recovery_operation_response::Result::Actor(receipt) => {
                assert_eq!(&receipt, expected, "soak live read diverged");
            }
            other => panic!("soak live acknowledged receipt became unavailable: {other:?}"),
        }
        reads += 1;
        if reads % 5 == 0 {
            let absent = enroll_backup_provider_request(
                &fixture.cluster,
                genesis_rev,
                fixture.admin_cert,
                format!("soak-absent-{reads}").as_bytes(),
                [0x5a; 32],
                &format!("soak-absent-{reads}"),
                &format!("soak-absent-inc-{reads}"),
                shift(now_utc(), 60),
            );
            match resolve_with_client(&mut client, &absent, shift(now_utc(), 60)).await {
                wire::resolve_root_recovery_operation_response::Result::Missing(missing) => {
                    assert_eq!(
                        missing.operation_id,
                        format!("soak-absent-{reads}").into_bytes()
                    );
                }
                other => panic!("soak absent operation resolved unexpectedly: {other:?}"),
            }
            reads += 1;
        }
        if writes % 10 == 0 {
            max_rss = max_rss.max(process_rss_kib(process.pid()));
            max_disk = max_disk.max(directory_bytes(&storage_root));
        }
        let restart = restart_points.contains(&writes) || (writes > 24 && (writes - 24) % 75 == 0);
        if restart {
            let previous_pid = process.pid();
            drop(client);
            process.stop_gracefully(Duration::from_secs(20));
            let captured = await_shutdown_complete(&lines, Duration::from_secs(2));
            assert_clean_process_events(&captured, "soak periodic shutdown");
            let mut restarted = ManagedProcess::spawn(
                serve_command(&fixture.config),
                format!("soak-serve-{restarts}"),
            );
            assert_ne!(
                restarted.pid(),
                previous_pid,
                "soak restart must be a new OS process"
            );
            let (new_lines, ready) = monitor_stderr(&mut restarted);
            let _ = await_monitored_ready(ready, Duration::from_secs(30));
            process = restarted;
            lines = new_lines;
            client =
                wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
                    connect_channel(&fixture.dir, fixture.user_addr, "admin").await,
                );
            reads += assert_all_soak_receipts_exact(
                &mut client,
                &committed,
                &format!("soak restart {restarts}"),
            )
            .await;
            let applied = read_soak_actor_applied(&mut client, &fixture, genesis_rev).await;
            assert!(
                applied >= last_revision,
                "soak restart applied index rolled behind committed receipt: {applied} < {last_revision}"
            );
            reads += 1;
            max_rss = max_rss.max(process_rss_kib(process.pid()));
            max_disk = max_disk.max(directory_bytes(&storage_root));
            restarts += 1;
        }
    }
    let elapsed = started.elapsed();
    reads += assert_all_soak_receipts_exact(&mut client, &committed, "soak final live").await;
    let applied = read_soak_actor_applied(&mut client, &fixture, genesis_rev).await;
    assert!(applied >= last_revision);
    reads += 1;
    let final_rss = process_rss_kib(process.pid());
    let final_disk = directory_bytes(&storage_root);
    max_rss = max_rss.max(final_rss);
    max_disk = max_disk.max(final_disk);
    drop(client);
    let previous_pid = process.pid();
    process.stop_gracefully(Duration::from_secs(20));
    let captured = await_shutdown_complete(&lines, Duration::from_secs(2));
    assert_clean_process_events(&captured, "soak final shutdown");

    // One more ordinary serve proves clean restart of the complete mixed state.
    let mut restarted =
        ManagedProcess::spawn(serve_command(&fixture.config), "soak-final-serve".into());
    assert_ne!(restarted.pid(), previous_pid);
    let (final_lines, ready) = monitor_stderr(&mut restarted);
    let _ = await_monitored_ready(ready, Duration::from_secs(30));
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect_channel(&fixture.dir, fixture.user_addr, "admin").await,
        );
    reads += assert_all_soak_receipts_exact(&mut client, &committed, "soak final restart").await;
    let applied = read_soak_actor_applied(&mut client, &fixture, genesis_rev).await;
    assert!(applied >= last_revision);
    reads += 1;
    drop(client);
    restarted.stop_gracefully(Duration::from_secs(20));
    let captured_final = await_shutdown_complete(&final_lines, Duration::from_secs(2));
    assert_clean_process_events(&captured_final, "soak final serve shutdown");

    assert!(writes >= 40, "soak wrote too few operations: {writes}");
    assert!(reads >= writes * 2, "soak read too few operations: {reads}");
    assert!(restarts >= 2, "soak did too few clean restarts: {restarts}");
    assert!(
        max_rss <= warmup_rss.saturating_mul(2).saturating_add(64 * 1024),
        "soak RSS grew without bound: warmup={warmup_rss}KiB max={max_rss}KiB"
    );
    assert!(
        final_rss <= warmup_rss.saturating_add(64 * 1024),
        "soak final RSS exceeded warmup+64MiB: warmup={warmup_rss}KiB final={final_rss}KiB"
    );
    assert!(
        max_disk <= warmup_disk
            .saturating_add(writes.saturating_mul(32 * 1024))
            .saturating_add(16 * 1024 * 1024),
        "soak disk grew beyond per-write bound: warmup={warmup_disk}B max={max_disk}B writes={writes}"
    );
    assert!(
        final_disk < 64 * 1024 * 1024,
        "soak durable storage exceeded 64MiB bound: {final_disk}B"
    );
    eprintln!(
        "S12_SOAK configured_seconds={duration_s} max_writes={max_writes} elapsed_s={:.3} writes={writes} reads={reads} restarts={restarts} applied_revision={last_revision} rss_warmup_kib={warmup_rss} rss_max_kib={max_rss} rss_final_kib={final_rss} disk_warmup_bytes={warmup_disk} disk_max_bytes={max_disk} disk_final_bytes={final_disk}",
        elapsed.as_secs_f64()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_process_clock_deadline_skew_and_elapsed_lease_expiry_are_fail_closed() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_fixture("clock-boundary");
    let mut process = spawn_fresh(&fixture);
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root must emit committed genesis applied index");
    let channel = connect_channel(&fixture.dir, fixture.user_addr, "admin").await;
    let route = root_wire_route(&fixture.cluster, genesis_rev);

    // Client clock behind server by one minute: absolute deadline is already
    // past and must fail closed without creating state.
    let past_cert = pki::issue_cert(&fixture.dir, "clock-past");
    let past_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"clock-boundary-past",
        past_cert,
        "clock-past",
        "clock-past-inc",
        shift(now_utc(), -60),
    );
    match mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, past_request.clone())
        .await
        .expect("past deadline mutation transport")
        .result
    {
        Some(wire::root_recovery_mutation_response::Result::Unavailable(unavailable)) => {
            assert_eq!(unavailable.reason, 4);
        }
        other => panic!("past-deadline mutation was not rejected: {other:?}"),
    }
    assert!(matches!(
        resolve_root_recovery_response(&fixture.dir, fixture.user_addr, &past_request)
            .await
            .result,
        Some(wire::resolve_root_recovery_operation_response::Result::Missing(_))
    ));

    // Client clock ahead by one hour still uses the server's bounded local
    // deadline; the exact client deadline is retained in the receipt for
    // original-operation recovery, never used to extend authority.
    let future_deadline = shift(now_utc(), 3600);
    let future_cert = pki::issue_cert(&fixture.dir, "clock-future");
    let future_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"clock-boundary-future",
        future_cert,
        "clock-future",
        "clock-future-inc",
        future_deadline,
    );
    let Some(wire::root_recovery_mutation_response::Result::Actor(future_receipt)) =
        mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, future_request.clone())
            .await
            .expect("future deadline mutation transport")
            .result
    else {
        panic!("bounded future deadline mutation did not commit");
    };
    assert_eq!(
        future_receipt.original_deadline,
        Some(wire::AnchorInstant {
            epoch_second: Some(future_deadline.epoch_second),
            nano: Some(future_deadline.nano),
        })
    );
    assert!(matches!(
        resolve_root_recovery_response(&fixture.dir, fixture.user_addr, &future_request)
            .await
            .result,
        Some(wire::resolve_root_recovery_operation_response::Result::Actor(r))
            if r == future_receipt
    ));

    // Real elapsed wall time expires a short root-recovery lease. Renewal is
    // rejected as conflict, while exact replay of the original acquire stays
    // idempotent and unchanged.
    let acquire_deadline = shift(now_utc(), 30);
    let acquire_request = wire::RootRecoveryMutationRequest {
        route: Some(route.clone()),
        operation_id: Some(b"clock-boundary-acquire".to_vec()),
        original_admin_certificate_sha256: Some(fixture.admin_cert.to_vec()),
        original_admin_enrollment_revision: Some(genesis_rev),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(acquire_deadline.epoch_second),
            nano: Some(acquire_deadline.nano),
        }),
        action: Some(wire::root_recovery_mutation_request::Action::Acquire(
            wire::RootAcquireRecoveryAnchor {
                lease_millis: Some(300),
            },
        )),
    };
    let Some(wire::root_recovery_mutation_response::Result::Anchor(anchor_receipt)) =
        mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, acquire_request.clone())
            .await
            .expect("anchor acquire transport")
            .result
    else {
        panic!("short root recovery anchor acquire did not commit");
    };
    let token = anchor_receipt
        .anchor
        .as_ref()
        .expect("anchor presence")
        .fencing_token;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let renew_deadline = shift(now_utc(), 30);
    let renew_request = wire::RootRecoveryMutationRequest {
        route: Some(route),
        operation_id: Some(b"clock-boundary-renew".to_vec()),
        original_admin_certificate_sha256: Some(fixture.admin_cert.to_vec()),
        original_admin_enrollment_revision: Some(genesis_rev),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(renew_deadline.epoch_second),
            nano: Some(renew_deadline.nano),
        }),
        action: Some(wire::root_recovery_mutation_request::Action::Renew(
            wire::RootRenewRecoveryAnchor {
                expected_fencing_token: token,
                lease_millis: Some(300),
            },
        )),
    };
    match mutate_root_recovery_raw(&fixture.dir, fixture.user_addr, renew_request.clone())
        .await
        .expect("renew transport")
        .result
    {
        Some(wire::root_recovery_mutation_response::Result::Unavailable(unavailable)) => {
            assert_eq!(unavailable.reason, 5);
        }
        other => panic!("expired real-time anchor renewal was admitted: {other:?}"),
    }
    assert!(matches!(
        resolve_root_recovery_response(&fixture.dir, fixture.user_addr, &acquire_request)
            .await
            .result,
        Some(wire::resolve_root_recovery_operation_response::Result::Anchor(r))
            if r == anchor_receipt
    ));

    // A stale read deadline is also rejected at the real directory listener.
    let mut directory =
        wire::root_directory_read_service_client::RootDirectoryReadServiceClient::new(channel);
    let past = shift(now_utc(), -60);
    let response = directory
        .resolve_scope_route(wire::ResolveScopeRouteRequest {
            root_route: Some(root_wire_route(&fixture.cluster, genesis_rev)),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            absolute_deadline: Some(wire::AnchorInstant {
                epoch_second: Some(past.epoch_second),
                nano: Some(past.nano),
            }),
        })
        .await
        .expect("past directory read transport")
        .into_inner();
    match response.result {
        Some(wire::resolve_scope_route_response::Result::Unavailable(unavailable)) => {
            // Directory route codec maps DeadlineExceeded to reason 5.
            assert_eq!(unavailable.reason, 5);
        }
        other => panic!("past-deadline read observation was admitted: {other:?}"),
    }
    drop(directory);
    process.stop_gracefully(Duration::from_secs(20));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn os_file_size_allocation_limit_fails_closed_and_recovers_after_limit_removed() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = setup_soak_fixture("fsize");
    // Real kernel file-size allocation limit on the actual compiled product
    // process (SIGXFSZ ignored => write returns EFBIG). This portable Unix
    // qualification complements the macOS APFS ENOSPC fixture.
    let mut process = ManagedProcess::spawn(
        limited_command(fresh_args(&fixture), 2048),
        "fresh-root-fsize-limit".into(),
    );
    let genesis_rev = await_listener_ready(process.take_stderr(), Duration::from_secs(30))
        .expect("fresh-root under RLIMIT_FSIZE must commit genesis applied index");
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect_channel(&fixture.dir, fixture.user_addr, "admin").await,
        );
    let mut committed: Vec<(
        wire::RootRecoveryMutationRequest,
        wire::RootActorMutationReceipt,
    )> = Vec::new();
    let mut failure = None;
    for index in 0..400u64 {
        let cert = pki::issue_cert(&fixture.dir, &format!("fsize-target-{index}"));
        let operation = format!("fsize-write-{index}");
        let request = enroll_backup_provider_request(
            &fixture.cluster,
            genesis_rev,
            fixture.admin_cert,
            operation.as_bytes(),
            cert,
            &format!("fsize-logical-{index}"),
            &format!("fsize-incarnation-{index}"),
            shift(now_utc(), 60),
        );
        match mutate_with_client(&mut client, request.clone()).await {
            wire::root_recovery_mutation_response::Result::Actor(receipt) => {
                assert_eq!(receipt.operation_id, operation.as_bytes().to_vec());
                assert_eq!(receipt.certificate_sha256, cert.to_vec());
                committed.push((request, receipt));
            }
            wire::root_recovery_mutation_response::Result::Unavailable(unavailable) => {
                failure = Some((index, request, unavailable.reason, cert));
                break;
            }
            other => panic!("file-size limit produced unexpected result: {other:?}"),
        }
    }
    let (failed_index, failed_request, reason, failed_cert) =
        failure.expect("RLIMIT_FSIZE did not fail a production storage write");
    eprintln!(
        "S12_FSIZE_LIMIT committed_writes={failed_index} failure_reason={reason} bytes_limit_blocks=2048"
    );
    assert!(
        failed_index > 0,
        "file-size limit prevented all durable progress"
    );
    assert!(
        matches!(process.child.as_mut().unwrap().try_wait().unwrap(), None),
        "production process exited instead of quarantining EFBIG"
    );
    // The same live handle must not acknowledge further writes after the
    // OS allocation failure.
    let extra_cert = pki::issue_cert(&fixture.dir, "fsize-live-extra");
    let extra_request = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"fsize-write-live-extra",
        extra_cert,
        "fsize-live-extra",
        "fsize-live-extra-inc",
        shift(now_utc(), 60),
    );
    match mutate_with_client(&mut client, extra_request.clone()).await {
        wire::root_recovery_mutation_response::Result::Unavailable(_) => {}
        other => panic!("quarantined file-size-limited handle acknowledged: {other:?}"),
    }
    drop(client);
    process.stop_gracefully(Duration::from_secs(20));

    let mut restarted = spawn_serve(&fixture.config, "serve-after-fsize-limit");
    let _ = await_listener_ready(restarted.take_stderr(), Duration::from_secs(30));
    let mut client =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            connect_channel(&fixture.dir, fixture.user_addr, "admin").await,
        );
    let verified = assert_all_soak_receipts_exact(&mut client, &committed, "fsize restart").await;
    eprintln!("S12_FSIZE_LIMIT post_restart_verified_receipts={verified}");
    // The failed synchronous write was never acknowledged. If failure occurred
    // at log append it must be provably missing; if the appended log entry was
    // already committed and only its state-apply commit failed, restart must
    // resolve the exact original request as a complete receipt, never partial.
    match resolve_with_client(&mut client, &failed_request, shift(now_utc(), 60)).await {
        wire::resolve_root_recovery_operation_response::Result::Missing(missing) => {
            assert_eq!(
                missing.operation_id,
                failed_request.operation_id.clone().unwrap()
            );
            eprintln!("S12_FSIZE_LIMIT failed_write_outcome=missing");
        }
        wire::resolve_root_recovery_operation_response::Result::Actor(receipt) => {
            assert_eq!(
                receipt.operation_id,
                failed_request.operation_id.clone().unwrap()
            );
            assert_eq!(receipt.certificate_sha256, failed_cert.to_vec());
            assert_eq!(receipt.active, Some(true));
            assert_eq!(receipt.original_deadline, failed_request.absolute_deadline);
            eprintln!("S12_FSIZE_LIMIT failed_write_outcome=uncertain_exact_receipt");
        }
        other => panic!("file-size-limited operation resolved unsafely: {other:?}"),
    }
    // The additional write after the handle was quarantined was never
    // appended, so it must resolve as missing.
    match resolve_with_client(&mut client, &extra_request, shift(now_utc(), 60)).await {
        wire::resolve_root_recovery_operation_response::Result::Missing(missing) => {
            assert_eq!(
                missing.operation_id,
                extra_request.operation_id.clone().unwrap()
            );
        }
        other => panic!("quarantined extra write resolved unsafely: {other:?}"),
    }
    let recovered_cert = pki::issue_cert(&fixture.dir, "fsize-recovered");
    let recovered = enroll_backup_provider_request(
        &fixture.cluster,
        genesis_rev,
        fixture.admin_cert,
        b"fsize-write-recovered",
        recovered_cert,
        "fsize-recovered",
        "fsize-recovered-inc",
        shift(now_utc(), 60),
    );
    let wire::root_recovery_mutation_response::Result::Actor(recovered_receipt) =
        mutate_with_client(&mut client, recovered).await
    else {
        panic!("write after limit removal and restart did not commit");
    };
    let highest = committed
        .last()
        .map(|(_, receipt)| receipt.applied_revision.unwrap())
        .unwrap_or(0);
    assert!(recovered_receipt.applied_revision.unwrap() > highest);
    drop(client);
    restarted.stop_gracefully(Duration::from_secs(20));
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
    let diagnostics = expect_serve_startup_failure(
        &fixture.config,
        "serve-with-read-only-storage",
        Duration::from_secs(20),
    );
    assert!(
        diagnostics.contains("Permission denied") || diagnostics.contains("Read-only file system"),
        "read-only storage did not fail with an OS write-denial diagnostic: {diagnostics}"
    );
    assert!(
        diagnostics.contains("\"event\":\"startup_failed\"")
            && diagnostics.contains("\"error_class\":\"permission_denied\""),
        "read-only storage startup did not classify the failure as permission_denied: {diagnostics}"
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
