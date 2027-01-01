#![recursion_limit = "256"]
//! Real three-voter remote-only target placement qualification with three
//! separate OS processes of the compiled `meta-server` executable. The root
//! host runs the real production runtime, pinned mTLS listeners and reverse
//! provider protocol; the pending target voters are real `fresh-target` /
//! `resume-target` / `serve` processes with distinct PIDs, identities, ports
//! and RocksDB/Raft storage. The test proves production prepare-genesis,
//! root group submit, resolve and status commands, signed bootstrap, 2/3 bootstrap
//! quorum versus all-voter activation witness collection, qualified
//! activation, production remote-directory reads, live root writes, pending
//! SIGTERM plus `resume-target` durable restart, active SIGTERM plus `serve`
//! restart, and fail-closed denials.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    group::provision::{
        GroupBootstrapBody, GroupBootstrapManifest, RootGroupAction, RootGroupIntent,
        SignedGroupBootstrap,
    },
    object::ObjectProvider,
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    rpc as wire,
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::{MembershipLimits, PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use meta_server::{
    authority::LocalRootAuthority,
    clock::SystemReadClock,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use meta_service::peer::{RemoteDirectoryClient, RootDirectorySeed};
use rustls::{
    pki_types::{pem::PemObject, CertificateDer},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener as StdListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        mpsc::{self, RecvTimeoutError},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
    Request, Response, Status,
};

#[path = "../../testing/backup_observation.rs"]
mod backup_observation;
#[path = "../../testing/process_denied.rs"]
mod denied;
#[path = "../../testing/process_group.rs"]
mod group;
#[path = "../../testing/pki.rs"]
mod pki;
use denied::run_expect_denied;

const DEFAULT_BIN: &str = env!("CARGO_BIN_EXE_meta-server");

/// Qualification may extract a verified release artifact and point the
/// process tests at that exact binary. Unset means the Cargo-built executable.
fn bin_path() -> PathBuf {
    match std::env::var_os("PANGROVA_META_TEST_BINARY") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(DEFAULT_BIN),
    }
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

const CLUSTER: &[u8] = b"remote-target-os-qualification";
const ROOT_GROUP: &[u8] = b"root";
const TARGET_GROUP: &[u8] = b"data";
const FEATURES: u64 = 201;
const ROOT_PROCESS: &[u8] = b"root-proc";

struct TempRoot(PathBuf);
impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn private_dir(path: &Path) -> PathBuf {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path).unwrap();
    fs::canonicalize(path).unwrap()
}

fn private_file(path: &Path, bytes: &[u8]) {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).unwrap().write_all(bytes).unwrap();
}

/// Drive the operator binary with the public spec. Independent protocol
/// encodings below must match the files exactly before signing either cut.
fn prepare_root_bundle(
    bin: &Path,
    dir: &Path,
    body: &RootGenesisBody,
    manifest: &RootBootstrapManifest,
) -> (RootGenesisCommand, Vec<u8>) {
    let replica = &body.group.replica_nodes[0];
    let spec = serde_json::json!({
        "cluster_incarnation_hex": hex(CLUSTER),
        "group_id_hex": hex(ROOT_GROUP),
        "initializer_node_id": 0,
        "operator_signer_sha256_hex": hex(&body.operator_signer_sha256),
        "minimum_distinct_voter_domains": 1,
        "capability_set": FEATURES,
        "replicas": [{
            "node_id": 0,
            "storage_generation": 1,
            "failure_domain": "zone-root",
            "peer_endpoint": replica.peer_endpoint,
            "peer_certificate_sha256_hex": hex(&replica.peer_certificate_sha256),
            "process_incarnation_hex": hex(ROOT_PROCESS)
        }],
        "admin": {
            "certificate_sha256_hex": hex(&body.admin.certificate_sha256),
            "logical_id": "admin",
            "process_incarnation": "admin-inc"
        },
        "max_groups": 8,
        "max_scopes": 8,
        "max_transfers": 1,
        "max_actors": 32,
        "max_directory_bytes": 8 * 1024 * 1024,
        "max_receipt_count": 32,
        "max_receipt_bytes": 1024 * 1024,
        "max_group_records": 2048,
        "max_group_bytes": 64 * 1024 * 1024,
        "unreleased_max_log_entries": 512,
        "unreleased_max_log_bytes": 512 * 1024 * 1024,
        "clock_epoch_second": body.clock.epoch_second,
        "not_before_epoch_second": manifest.not_before.epoch_second,
        "expires_at_epoch_second": manifest.expires_at.epoch_second,
        "archive_provider": "s3",
        "archive_scope_sha256_hex": hex(&[7; 32]),
        "archive_key_prefix": "archive/root",
        "min_hot_replay_millis": 1000,
        "min_archive_protection_millis": 60_000,
        "max_object_bytes": 8 * 1024 * 1024,
        "max_leaf_bytes": 8192
    });
    let input = dir.join("root-spec.json");
    let genesis = dir.join("root-genesis.bin");
    let unsigned = dir.join("root-manifest.body");
    private_file(&input, &serde_json::to_vec(&spec).unwrap());
    let prepare = |output: &Path| {
        let mut cli = Command::new(bin);
        cli.arg("prepare-genesis")
            .arg(&input)
            .arg(output)
            .arg(&unsigned);
        cli
    };
    let result = prepare(&genesis).output().expect("run prepare-genesis");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        result.stdout,
        format!("{}\n", hex(&body.digest().unwrap())).as_bytes()
    );
    let command = RootGenesisCommand {
        canonical_body: fs::read(&genesis).unwrap(),
    };
    let unsigned_bytes = fs::read(&unsigned).unwrap();
    assert_eq!(command, RootGenesisCommand::from_body(body).unwrap());
    assert_eq!(unsigned_bytes, manifest.canonical_bytes().unwrap());

    let other = dir.join("other-genesis.bin");
    let denial = run_expect_denied("existing unsigned manifest", prepare(&other));
    assert!(denial.contains("genesis output already exists"), "{denial}");
    assert!(!other.exists());
    assert_eq!(fs::read(&unsigned).unwrap(), unsigned_bytes);
    (command, unsigned_bytes)
}

fn shift(time: InstantValue, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: time.epoch_second + seconds,
        nano: time.nano,
    }
}

fn wire_time(time: InstantValue) -> wire::AnchorInstant {
    wire::AnchorInstant {
        epoch_second: Some(time.epoch_second),
        nano: Some(time.nano),
    }
}

fn wire_log(id: PersistedLogId) -> wire::RaftLogId {
    wire::RaftLogId {
        term: Some(id.term),
        node_id: Some(id.node_id),
        index: Some(id.index),
    }
}

fn from_wire_log(id: &wire::RaftLogId) -> PersistedLogId {
    PersistedLogId {
        term: id.term.unwrap(),
        node_id: id.node_id.unwrap(),
        index: id.index.unwrap(),
    }
}

fn wire_route(route: &MetaScopeRoute) -> wire::ReadRoute {
    wire::ReadRoute {
        cluster_incarnation: route.cluster_incarnation.clone(),
        group_id: route.group_id.clone(),
        scope_id: route.scope_id.clone(),
        owner_epoch: Some(route.owner_epoch),
        directory_revision: Some(route.directory_revision),
        authority_epoch: Some(route.authority_epoch),
    }
}

fn reserve_addrs(count: usize) -> Vec<SocketAddr> {
    let sockets: Vec<StdListener> = (0..count)
        .map(|_| StdListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
    drop(sockets);
    addrs
}

fn storage_json() -> serde_json::Value {
    let value = meta_protocol::receipt::archive::backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state::max_state_value_bytes().unwrap())
        .max(5 * 1024 * 1024);
    let key = meta_protocol::state::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    serde_json::json!({
        "batch_entries": 4096,
        "batch_key_bytes": 32768,
        "batch_value_bytes": 16u64 * 1024 * 1024,
        "batch_total_bytes": 512u64 * 1024 * 1024,
        "log_entries": 512,
        "log_bytes": 128u64 * 1024 * 1024,
        "log_page_entries": 4,
        "log_page_bytes": 16u64 * 1024 * 1024,
        "recovery_ms": 60000,
        "max_live_index": 8192,
        "max_live_term": 1024,
        "max_entry_payload_bytes": 4_750_000u64,
        "max_command_bytes": 4_700_000u64,
        "supported_features": FEATURES,
        "membership": {
            "max_configs": 4,
            "max_voters_per_config": 16,
            "max_nodes": 32,
            "max_endpoint_bytes": 256,
            "max_payload_bytes": 4096
        },
        "apply": {
            "max_anchors": 16,
            "max_receipt_bytes": 262144,
            "scan_records": 512,
            "scan_bytes": record.max(8 * 1024 * 1024)
        },
        "snapshot": {
            "max_manifest_bytes": 131072,
            "max_records": 2048,
            "max_stream_bytes": 64u64 * 1024 * 1024,
            "max_key_bytes": 16384,
            "max_value_bytes": value
        },
        "artifact": {
            "stage_records": 64,
            "stage_bytes": mutation.max(16usize * 1024 * 1024),
            "artifact_files": 64,
            "artifact_bytes": 256u64 * 1024 * 1024,
            "max_inactive_records": 2048,
            "max_inactive_bytes": 128u64 * 1024 * 1024,
            "gc_records": 64,
            "gc_bytes": mutation.max(16usize * 1024 * 1024),
            "uniqueness_records": 2048,
            "uniqueness_bytes": 128u64 * 1024 * 1024
        }
    })
}

fn root_config_json(
    dir: &Path,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> serde_json::Value {
    serde_json::json!({
        "cluster_incarnation_hex": hex(CLUSTER),
        "storage_root": dir.join("node-root"),
        "peer_bind": peer.to_string(),
        "tls": {
            "ca_pem": dir.join("ca.pem"),
            "certificate_pem": dir.join("peer-0.pem"),
            "private_key_pem": dir.join("peer-0.key")
        },
        "authority": {
            "kind": "root",
            "user_listener": {
                "bind": user.to_string(),
                "tls": {
                    "ca_pem": dir.join("ca.pem"),
                    "certificate_pem": dir.join("user-0.pem"),
                    "private_key_pem": dir.join("user-0.key")
                },
                "requests": 32,
                "per_connection": 16,
                "admin_requests": 16,
                "provider_control_requests": 2,
                "admission": {
                    "max_connections": 16,
                    "worker_list_sessions": 4,
                    "worker_scan_bytes": 8388608,
                    "catalog_sessions": 2,
                    "catalog_capture_records": 512,
                    "catalog_capture_bytes": 8388608,
                    "catalog_total_bytes": 100663296u64,
                    "catalog_workflow_millis": 60000,
                    "source_requests": 8,
                    "source_bootstrap_requests": 2,
                    "group_provision_requests": 2,
                    "query_journal_requests": 4,
                    "task_window_requests": 4
                }
            },
            "backup_provider": {
                "https_uri": format!("https://{provider}"),
                "dns_name": "127.0.0.1",
                "certificate_sha256_hex": hex(&provider_leaf),
                "ca_pem": dir.join("ca.pem"),
                "admin_certificate_pem": dir.join("admin.pem"),
                "admin_private_key_pem": dir.join("admin.key"),
                "max_captured_witness_bytes": 269485865u64,
                "captured_witness_spool_bytes": 1094851748u64,
                "captured_witness_scope_bytes": 1094851748u64
            }
        },
        "host": {
            "max_groups": 2,
            "blocking_workers": 8,
            "peer_requests": 16,
            "max_per_connection": 8,
            "max_raft_queue_slots": 1024,
            "max_buffered_payload_bytes": 8u64 * 1024 * 1024 * 1024,
            "connect_ms": 1000,
            "peer_rpc_ms": 10000,
            "startup_ms": 60000,
            "shutdown_ms": 30000,
            "peer_recovery_requests": 2,
            "peer_role_requests": 2,
            "root_directory_requests": 4,
            "provider_io_workers": 2,
            "recovery_operation_ms": 140000,
            "ack_persistence_ms": 5000
        },
        "groups": [{
            "group_id_hex": hex(ROOT_GROUP),
            "node_id": 0,
            "storage_generation": 1,
            "directory_component": "group-root",
            "storage": storage_json(),
            "raft": {
                "election_min_ms": 150,
                "election_max_ms": 300,
                "heartbeat_ms": 5,
                "heartbeat_min_ms": 1,
                "install_snapshot_timeout_ms": 10000,
                "max_payload_entries": 1,
                "max_append_entries": 1,
                "replication_lag_threshold": 64,
                "snapshot_logs_since_last": 64,
                "snapshot_max_chunk_size": 65536,
                "max_in_snapshot_log_to_keep": 16,
                "purge_batch_size": 8,
                "api_channel_size": 16,
                "api_batch_capacity": 1,
                "api_batch_linger_ms": 0,
                "notification_channel_size": 16,
                "state_machine_channel_size": 16
            }
        }]
    })
}

#[allow(clippy::too_many_arguments)]
fn target_config_json(
    dir: &Path,
    node: u64,
    peer: SocketAddr,
    certificate_name: &str,
    storage_name: &str,
    root_peer: SocketAddr,
    root_peer_leaf: [u8; 32],
    operator_pin: [u8; 32],
) -> serde_json::Value {
    serde_json::json!({
        "cluster_incarnation_hex": hex(CLUSTER),
        "storage_root": dir.join(storage_name),
        "peer_bind": peer.to_string(),
        "tls": {
            "ca_pem": dir.join("ca.pem"),
            "certificate_pem": dir.join(format!("{certificate_name}.pem")),
            "private_key_pem": dir.join(format!("{certificate_name}.key"))
        },
        "authority": {
            "kind": "remote",
            "operator_signer_sha256_hex": hex(&operator_pin),
            "root_seeds": [{
                "group_id_hex": hex(ROOT_GROUP),
                "node_id": 0,
                "storage_generation": 1,
                "process_incarnation_hex": hex(ROOT_PROCESS),
                "certificate_sha256_hex": hex(&root_peer_leaf),
                "https_uri": format!("https://{root_peer}"),
                "dns_name": "127.0.0.1"
            }]
        },
        "host": {
            "max_groups": 2,
            "blocking_workers": 8,
            "peer_requests": 16,
            "max_per_connection": 8,
            "max_raft_queue_slots": 1024,
            "max_buffered_payload_bytes": 8u64 * 1024 * 1024 * 1024,
            "connect_ms": 1000,
            "peer_rpc_ms": 10000,
            "startup_ms": 60000,
            "shutdown_ms": 30000,
            "peer_recovery_requests": 2,
            "peer_role_requests": 2,
            "root_directory_requests": 4,
            "provider_io_workers": 2,
            "recovery_operation_ms": 140000,
            "ack_persistence_ms": 5000
        },
        "groups": [{
            "group_id_hex": hex(TARGET_GROUP),
            "node_id": node,
            "storage_generation": 1,
            "directory_component": "group-data",
            "storage": storage_json(),
            "raft": {
                "election_min_ms": 500,
                "election_max_ms": 1000,
                "heartbeat_ms": 200,
                "heartbeat_min_ms": 50,
                "install_snapshot_timeout_ms": 10000,
                "max_payload_entries": 1,
                "max_append_entries": 1,
                "replication_lag_threshold": 64,
                "snapshot_logs_since_last": 64,
                "snapshot_max_chunk_size": 65536,
                "max_in_snapshot_log_to_keep": 16,
                "purge_batch_size": 8,
                "api_channel_size": 16,
                "api_batch_capacity": 1,
                "api_batch_linger_ms": 0,
                "notification_channel_size": 16,
                "state_machine_channel_size": 16
            }
        }]
    })
}

async fn admin_channel(root: &Path, address: SocketAddr, cert_name: &str) -> Channel {
    let tls = ClientTlsConfig::new()
        .domain_name("127.0.0.1")
        .ca_certificate(Certificate::from_pem(
            fs::read(root.join("ca.pem")).unwrap(),
        ))
        .identity(Identity::from_pem(
            fs::read(root.join(format!("{cert_name}.pem"))).unwrap(),
            fs::read(root.join(format!("{cert_name}.key"))).unwrap(),
        ));
    Endpoint::from_shared(format!("https://{address}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .unwrap()
}

struct StoredObject {
    bytes: Vec<u8>,
    content_sha256: [u8; 32],
}

#[derive(Clone)]
struct ProviderStub {
    root: PathBuf,
    root_addr: SocketAddr,
    provider_leaf: [u8; 32],
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
}

impl ProviderStub {
    async fn authority(
        &self,
    ) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status>
    {
        let tls = ClientTlsConfig::new()
            .domain_name("127.0.0.1")
            .ca_certificate(Certificate::from_pem(
                fs::read(self.root.join("ca.pem")).unwrap(),
            ))
            .identity(Identity::from_pem(
                fs::read(self.root.join("provider.pem")).unwrap(),
                fs::read(self.root.join("provider.key")).unwrap(),
            ));
        let channel = Endpoint::from_shared(format!("https://{}", self.root_addr))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .map_err(|_| Status::unavailable("provider authority transport"))?;
        Ok(
            wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(
                channel,
            ),
        )
    }

    async fn read_authority(
        &self,
        operation: wire::meta_backup_authority_request::Operation,
        peer_leaf: &[u8; 32],
    ) -> Result<wire::MetaBackupAuthorityObservation, Status> {
        let mut client = self.authority().await?;
        let response = client
            .read_current_backup_authority(wire::MetaBackupAuthorityRequest {
                original_peer_certificate_sha256: peer_leaf.to_vec(),
                operation: Some(operation),
            })
            .await?;
        crate::backup_observation::require_observation(response.into_inner())
    }
}

#[tonic::async_trait]
impl wire::meta_backup_provider_service_server::MetaBackupProviderService for ProviderStub {
    async fn preflight_backup_target(
        &self,
        request: Request<wire::MetaBackupPreflightRequest>,
    ) -> Result<Response<wire::MetaBackupPreflightResponse>, Status> {
        let req = request.into_inner();
        let observation = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::Preflight(req.clone()),
                &self.admin_leaf,
            )
            .await?;
        let now = self
            .clock
            .now()
            .map_err(|_| Status::unavailable("provider clock unavailable"))?;
        let available = shift(now, 3600);
        let requested = from_wire_time(
            req.claim
                .as_ref()
                .and_then(|c| c.required_through.as_ref())
                .ok_or_else(|| Status::invalid_argument("claim horizon"))?,
        );
        if available < requested || requested <= now {
            return Err(Status::permission_denied("provider protection horizon"));
        }
        Ok(Response::new(wire::MetaBackupPreflightResponse {
            claim: req.claim,
            observed_applied: observation.observed_applied,
            observed_at: Some(wire_time(now)),
            default_compliance_through: Some(wire_time(available)),
        }))
    }

    async fn put_reserved_backup(
        &self,
        request: Request<tonic::Streaming<wire::MetaBackupPutFrame>>,
    ) -> Result<Response<wire::MetaBackupPutAck>, Status> {
        let mut stream = request.into_inner();
        let header = match stream
            .message()
            .await?
            .and_then(|f| f.value)
            .ok_or_else(|| Status::invalid_argument("missing put header"))?
        {
            wire::meta_backup_put_frame::Value::Header(h) => h
                .started
                .ok_or_else(|| Status::invalid_argument("missing started claim"))?,
            _ => return Err(Status::invalid_argument("first frame must be header")),
        };
        let target = header
            .claim
            .as_ref()
            .and_then(|c| c.target.clone())
            .ok_or_else(|| Status::invalid_argument("missing target"))?;
        let size = u64::try_from(target.size_bytes.unwrap_or(-1))
            .map_err(|_| Status::invalid_argument("target size"))?;
        let mut data = Vec::with_capacity(usize::try_from(size).unwrap_or(0));
        while let Some(frame) = stream.message().await? {
            match frame
                .value
                .ok_or_else(|| Status::invalid_argument("empty frame"))?
            {
                wire::meta_backup_put_frame::Value::Chunk(chunk) => {
                    if chunk.offset != Some(data.len() as u64)
                        || chunk.data.is_empty()
                        || chunk.data.len() > 1024 * 1024
                    {
                        return Err(Status::invalid_argument("noncontiguous put chunk"));
                    }
                    data.extend_from_slice(&chunk.data);
                }
                wire::meta_backup_put_frame::Value::Header(_) => {
                    return Err(Status::invalid_argument("duplicate header"))
                }
            }
        }
        let digest: [u8; 32] = Sha256::digest(&data).into();
        if data.len() as u64 != size || digest.as_slice() != target.content_sha256.as_slice() {
            return Err(Status::invalid_argument("staged bytes differ from claim"));
        }
        let preview = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::PreviewPut(header.clone()),
                &self.admin_leaf,
            )
            .await?;
        let preview = preview
            .preview
            .ok_or_else(|| Status::permission_denied("missing preview"))?;
        if preview.provider_certificate_sha256.as_slice() != self.provider_leaf.as_slice() {
            return Err(Status::permission_denied("provider preview identity"));
        }
        let mut client = self.authority().await?;
        let admitted = client
            .admit_backup_put(wire::MetaBackupAdmitPutRequest {
                started: Some(header.clone()),
                original_peer_certificate_sha256: self.admin_leaf.to_vec(),
                claim_id: preview.claim_id,
                provider_enrollment_revision: preview.provider_enrollment_revision,
            })
            .await
            .map_err(|e| e)?
            .into_inner();
        if admitted.admission.is_none() || admitted.started.as_ref() != Some(&header) {
            return Err(Status::internal("provider admission echo differs"));
        }
        self.objects.lock().unwrap().insert(
            target.object_key.clone(),
            StoredObject {
                bytes: data,
                content_sha256: digest,
            },
        );
        Ok(Response::new(wire::MetaBackupPutAck {
            started: Some(header),
            admission: admitted.admission,
            original: Some(wire::MetaBackupObjectRevision {
                target: Some(target),
                version_id: "qualification-v1".into(),
            }),
        }))
    }

    async fn verify_reserved_backup(
        &self,
        request: Request<wire::MetaBackupVerifyRequest>,
    ) -> Result<Response<wire::MetaBackupVerifyResponse>, Status> {
        let req = request.into_inner();
        let _ = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::Verify(req.clone()),
                &self.admin_leaf,
            )
            .await?;
        let object = req
            .original
            .as_ref()
            .and_then(|o| o.target.as_ref())
            .ok_or_else(|| Status::invalid_argument("verify target missing"))?;
        let stored = self
            .objects
            .lock()
            .unwrap()
            .get(&object.object_key)
            .map(|v| v.content_sha256)
            .ok_or_else(|| Status::not_found("provider object absent"))?;
        if stored.as_slice() != object.content_sha256.as_slice() {
            return Err(Status::data_loss("provider object digest differs"));
        }
        let now = self
            .clock
            .now()
            .map_err(|_| Status::unavailable("provider clock unavailable"))?;
        let retained = shift(now, 3600);
        Ok(Response::new(wire::MetaBackupVerifyResponse {
            request: Some(req),
            observed_content_sha256: stored.to_vec(),
            observed_at: Some(wire_time(now)),
            retained_through: Some(wire_time(retained)),
        }))
    }

    type ReadExactBackupRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_exact_backup_range(
        &self,
        request: Request<wire::MetaBackupReadClaim>,
    ) -> Result<Response<Self::ReadExactBackupRangeStream>, Status> {
        let req = request.into_inner();
        let original = req
            .original
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("read original missing"))?;
        let target = original
            .target
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("read target missing"))?;
        let offset = req.offset.unwrap_or(0);
        let length = req.length.unwrap_or(0);
        let stored_bytes = {
            let guard = self.objects.lock().unwrap();
            let obj = guard
                .get(&target.object_key)
                .ok_or_else(|| Status::not_found("provider object absent"))?;
            if obj.content_sha256.as_slice() != target.content_sha256.as_slice() {
                return Err(Status::data_loss("provider object digest differs"));
            }
            let start = usize::try_from(offset).map_err(|_| Status::invalid_argument("offset"))?;
            let end = start
                .checked_add(
                    usize::try_from(length).map_err(|_| Status::invalid_argument("length"))?,
                )
                .ok_or_else(|| Status::invalid_argument("range overflow"))?;
            obj.bytes
                .get(start..end)
                .ok_or_else(|| Status::invalid_argument("range outside object"))?
                .to_vec()
        };
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let range_sha: [u8; 32] = Sha256::digest(&stored_bytes).into();
        let now = self
            .clock
            .now()
            .map_err(|_| Status::unavailable("provider clock unavailable"))?;
        let retained = shift(now, 3600);
        let payload = stored_bytes;
        let next_offset = offset + length;
        tokio::spawn(async move {
            let mut sent = 0usize;
            while sent < payload.len() {
                let end = (sent + 1024 * 1024).min(payload.len());
                let frame = wire::MetaBackupReadFrame {
                    value: Some(wire::meta_backup_read_frame::Value::Chunk(
                        wire::MetaBackupDataChunk {
                            offset: Some(offset + sent as u64),
                            data: payload[sent..end].to_vec(),
                        },
                    )),
                };
                if tx.send(Ok(frame)).await.is_err() {
                    return;
                }
                sent = end;
            }
            let _ = tx
                .send(Ok(wire::MetaBackupReadFrame {
                    value: Some(wire::meta_backup_read_frame::Value::End(
                        wire::MetaBackupReadEnd {
                            next_offset: Some(next_offset),
                            bytes_read: Some(length),
                            range_sha256: range_sha.to_vec(),
                            observed_at: Some(wire_time(now)),
                            retained_through: Some(wire_time(retained)),
                        },
                    )),
                }))
                .await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type ReadCapturedArchiveRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_captured_archive_range(
        &self,
        _request: Request<tonic::Streaming<wire::MetaBackupCapturedReadFrame>>,
    ) -> Result<Response<Self::ReadCapturedArchiveRangeStream>, Status> {
        Err(Status::unimplemented(
            "qualification captures no archive member",
        ))
    }

    async fn extend_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionStart>,
    ) -> Result<Response<wire::MetaCoverageExtensionAck>, Status> {
        Err(Status::unimplemented(
            "qualification extends no archive retention",
        ))
    }

    async fn reconcile_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionReconcile>,
    ) -> Result<Response<wire::MetaCoverageExtensionReconciled>, Status> {
        Err(Status::unimplemented(
            "qualification reconciles no archive retention",
        ))
    }
}

fn from_wire_time(time: &wire::AnchorInstant) -> InstantValue {
    InstantValue {
        epoch_second: time.epoch_second.unwrap(),
        nano: time.nano.unwrap(),
    }
}

fn enroll_request(
    route: &MetaScopeRoute,
    admin_cert: [u8; 32],
    admin_revision: u64,
    target_cert: [u8; 32],
    logical_id: &str,
    process_incarnation: &str,
    operation_id: &[u8],
    deadline: InstantValue,
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_time(deadline)),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(
            wire::RootEnrollActor {
                certificate_sha256: target_cert.to_vec(),
                role: 5,
                logical_id: logical_id.into(),
                process_incarnation: process_incarnation.into(),
                worker_admission_domain_id: None,
                allowed_scope_ids: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
                registry_authority_epoch: Some(1),
                qualified_worker_pool_id: None,
            },
        )),
        original_admin_certificate_sha256: Some(admin_cert.to_vec()),
        original_admin_enrollment_revision: Some(admin_revision),
    }
}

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

async fn find_admin_route(
    client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<
        Channel,
    >,
    clock: &Arc<dyn TrustedReadClock>,
    admin_leaf: [u8; 32],
) -> (MetaScopeRoute, u64) {
    for revision in 1..=256u64 {
        let candidate = MetaScopeRoute {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: ROOT_GROUP.to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: revision,
            authority_epoch: 1,
        };
        let deadline = shift(clock.now().unwrap(), 20);
        let reply = client
            .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
                route: Some(wire_route(&candidate)),
                absolute_deadline: Some(wire_time(deadline)),
            })
            .await
            .unwrap()
            .into_inner();
        if let Some(wire::read_root_recovery_actor_response::Result::Actor(actor)) = reply.result {
            assert_eq!(actor.certificate_sha256, admin_leaf.to_vec());
            return (candidate, actor.enrollment_revision.unwrap());
        }
    }
    panic!("actual current root administrator route not found");
}

async fn read_group_status(
    client: &mut wire::root_group_provision_service_client::RootGroupProvisionServiceClient<
        Channel,
    >,
    route: &MetaScopeRoute,
    group: &[u8],
    clock: &Arc<dyn TrustedReadClock>,
) -> wire::RootGroupObservation {
    let deadline = shift(clock.now().unwrap(), 20);
    let reply = client
        .read_root_group_status(wire::ReadRootGroupStatusRequest {
            root_route: Some(wire_route(route)),
            group_id: group.to_vec(),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .unwrap()
        .into_inner();
    match reply.result {
        Some(wire::read_root_group_status_response::Result::Observation(observation)) => {
            observation
        }
        other => panic!("root group status unavailable: {other:?}"),
    }
}

fn assert_pending(observation: &wire::RootGroupObservation, context: &str) {
    match observation.state.as_ref() {
        Some(wire::root_group_observation::State::Pending(_)) => {}
        other => panic!("expected pending group {context}: {other:?}"),
    }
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

fn tls_roots(ca_pem: &[u8]) -> Arc<RootCertStore> {
    let mut store = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(ca_pem) {
        store.add(certificate.unwrap()).unwrap();
    }
    Arc::new(store)
}

fn remote_client(
    dir: &Path,
    root_peer: SocketAddr,
    root_peer_leaf: [u8; 32],
    certificate_name: &str,
    certificate_leaf: [u8; 32],
    process: Vec<u8>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
    clock: Arc<dyn TrustedReadClock>,
) -> RemoteDirectoryClient {
    let certificate = fs::read(dir.join(format!("{certificate_name}.pem"))).unwrap();
    let key = fs::read(dir.join(format!("{certificate_name}.key"))).unwrap();
    let ca = fs::read(dir.join("ca.pem")).unwrap();
    let seed = RootDirectorySeed {
        placement: GroupPlacementIdentity {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: ROOT_GROUP.to_vec(),
            node_id: 0,
            storage_generation: 1,
        },
        process_incarnation: ROOT_PROCESS.to_vec(),
        certificate_sha256: root_peer_leaf,
        https: format!("https://{root_peer}"),
        dns_name: "127.0.0.1".into(),
    };
    let chain = CertificateDer::pem_slice_iter(&certificate)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        <[u8; 32]>::from(Sha256::digest(chain[0].as_ref())),
        certificate_leaf
    );
    RemoteDirectoryClient::new(
        vec![seed],
        Identity::from_pem(certificate, key),
        chain.into(),
        process,
        tls_roots(&ca),
        crypto,
        clock,
        Duration::from_secs(2),
        Duration::from_secs(10),
        Arc::new(Semaphore::new(4)),
    )
    .unwrap()
}

fn cli_command(args: &[String]) -> Command {
    let mut command = Command::new(bin_path());
    command.args(args);
    command
}

fn run_probe_remote_ready(config: &Path, process: &[u8], timeout_ms: u64) -> std::process::Output {
    Command::new(bin_path())
        .args([
            "probe-remote-ready",
            &config.display().to_string(),
            &hex(TARGET_GROUP),
            &hex(process),
            &timeout_ms.to_string(),
        ])
        .output()
        .expect("execute meta-server probe-remote-ready")
}

fn check_seed_discovery(dir: &Path, config: &Path, process: &[u8]) {
    // Accept TCP in the kernel but never complete the TLS handshake. Both
    // configured per-seed timeouts exceed the probe's entire observation.
    let stalled = StdListener::bind("127.0.0.1:0").unwrap();
    stalled.set_nonblocking(true).unwrap();
    let mut json: serde_json::Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
    json["host"]["connect_ms"] = serde_json::json!(5000);
    let mut seed = json["authority"]["root_seeds"][0].clone();
    seed["node_id"] = serde_json::json!(1);
    seed["https_uri"] = serde_json::json!(format!("https://{}", stalled.local_addr().unwrap()));
    seed["certificate_sha256_hex"] = serde_json::json!(hex(&pki::issue_cert(dir, "stalled-seed")));
    seed["process_incarnation_hex"] = serde_json::json!(hex(b"stalled-root"));
    json["authority"]["root_seeds"]
        .as_array_mut()
        .unwrap()
        .insert(0, seed);
    let first = dir.join("probe-stalled-first.json");
    private_file(&first, &serde_json::to_vec(&json).unwrap());
    let probe = run_probe_remote_ready(&first, process, 3000);
    drop(stalled.accept().expect("first root seed was not contacted"));
    assert!(
        probe.status.success(),
        "second root seed was starved: {}",
        String::from_utf8_lossy(&probe.stderr)
    );
    let proof: serde_json::Value = serde_json::from_slice(&probe.stdout).unwrap();
    assert_eq!(proof["ready"], true);
    assert_eq!(proof["group_id_hex"], hex(TARGET_GROUP));

    // A current authenticated refusal is final, even with time remaining.
    json["authority"]["root_seeds"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let second = dir.join("probe-denial-first.json");
    private_file(&second, &serde_json::to_vec(&json).unwrap());
    let denied = run_probe_remote_ready(&second, b"foreign-proc", 3000);
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("placement authority denied"));
    assert_eq!(
        stalled.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

fn target_args(
    mode: &str,
    config: &Path,
    process: &[u8],
    manifest: &Path,
    root_created: PersistedLogId,
) -> Vec<String> {
    let mut args = vec![
        mode.to_string(),
        config.display().to_string(),
        hex(TARGET_GROUP),
        hex(process),
    ];
    if matches!(mode, "fresh-target" | "resume-target") {
        args.push(manifest.display().to_string());
        args.push(root_created.term.to_string());
        args.push(root_created.node_id.to_string());
        args.push(root_created.index.to_string());
    }
    args
}

struct ObservedProcess {
    child: Option<Child>,
    label: String,
    events: mpsc::Receiver<serde_json::Value>,
    transcript: Arc<Mutex<Vec<String>>>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl ObservedProcess {
    fn spawn(command: Command, label: &str) -> Self {
        Self::spawn_verified(command, label, &bin_path())
    }

    fn spawn_verified(mut command: Command, label: &str, expected: &Path) -> Self {
        command.stdout(Stdio::null()).stderr(Stdio::piped());
        let mut child = command.spawn().expect("spawn actual meta-server process");
        let stderr = child.stderr.take().expect("piped child stderr");
        let (sender, events) = mpsc::channel();
        let transcript = Arc::new(Mutex::new(Vec::new()));
        let captured = transcript.clone();
        let trace_label = label.to_string();
        let reader = std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                if std::env::var_os("PANGROVA_META_TEST_CHILD_STDERR").is_some() {
                    eprintln!("[{trace_label}] {line}");
                }
                captured.lock().unwrap().push(line.clone());
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) {
                    if value.get("component").and_then(|v| v.as_str()) == Some("meta-server") {
                        let _ = sender.send(value);
                    }
                }
            }
        });
        let process = Self {
            child: Some(child),
            label: label.into(),
            events,
            transcript,
            reader: Some(reader),
        };
        assert_eq!(
            process_executable(process.pid()),
            fs::canonicalize(expected).unwrap(),
            "{label}: running process executable differs from verified meta-server artifact"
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

    fn transcript_text(&self) -> String {
        self.transcript.lock().unwrap().join("\n")
    }

    fn wait_for_event(&mut self, event: &str, timeout: Duration) -> serde_json::Value {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|value| !value.is_zero())
                .unwrap_or_else(|| {
                    panic!(
                        "{} timed out awaiting event {event}; transcript:\n{}",
                        self.label,
                        self.transcript_text()
                    )
                });
            match self.events.recv_timeout(remaining) {
                Ok(value) if value["event"] == serde_json::json!(event) => return value,
                Ok(value) if value["event"] == serde_json::json!("startup_failed") => {
                    panic!("{} startup failed before {event}: {value}", self.label)
                }
                Ok(_) => {}
                Err(RecvTimeoutError::Timeout) => panic!(
                    "{} timed out awaiting event {event}; transcript:\n{}",
                    self.label,
                    self.transcript_text()
                ),
                Err(RecvTimeoutError::Disconnected) => panic!(
                    "{} exited before event {event}; transcript:\n{}",
                    self.label,
                    self.transcript_text()
                ),
            }
        }
    }

    fn collect_events_for(&mut self, duration: Duration) -> Vec<serde_json::Value> {
        let deadline = Instant::now() + duration;
        let mut events = Vec::new();
        loop {
            let Some(remaining) = deadline
                .checked_duration_since(Instant::now())
                .filter(|v| !v.is_zero())
            else {
                break;
            };
            match self.events.recv_timeout(remaining) {
                Ok(value) => events.push(value),
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
            }
        }
        events
    }

    fn assert_no_event(&mut self, forbidden: &[&str], duration: Duration) {
        let events = self.collect_events_for(duration);
        for value in events {
            let name = value["event"].as_str().unwrap_or("unknown");
            assert!(
                !forbidden.contains(&name),
                "{} emitted forbidden event {name}: {value}",
                self.label
            );
        }
        assert!(self.is_alive(), "{} is no longer alive", self.label);
    }

    fn await_shutdown_complete(&mut self, timeout: Duration) -> serde_json::Value {
        let deadline = Instant::now() + timeout;
        loop {
            let Some(remaining) = deadline
                .checked_duration_since(Instant::now())
                .filter(|value| !value.is_zero())
            else {
                panic!(
                    "{} timed out awaiting shutdown_complete; transcript:\n{}",
                    self.label,
                    self.transcript_text()
                );
            };
            match self.events.recv_timeout(remaining) {
                Ok(value) if value["event"] == serde_json::json!("shutdown_complete") => {
                    return value
                }
                Ok(_) => {}
                Err(RecvTimeoutError::Timeout) => panic!(
                    "{} timed out awaiting shutdown_complete; transcript:\n{}",
                    self.label,
                    self.transcript_text()
                ),
                Err(RecvTimeoutError::Disconnected) => panic!(
                    "{} stderr closed before shutdown_complete; transcript:\n{}",
                    self.label,
                    self.transcript_text()
                ),
            }
        }
    }

    fn stop_gracefully(&mut self, timeout: Duration) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pid = child.id().to_string();
        let signal = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("send SIGTERM");
        assert!(signal.success(), "SIGTERM failed for {}", self.label);
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("poll child exit") {
                assert!(
                    status.success(),
                    "{} exited non-zero on SIGTERM: {status:?}; transcript:\n{}",
                    self.label,
                    self.transcript_text()
                );
                let event = self.await_shutdown_complete(Duration::from_secs(3));
                assert_eq!(
                    event["result"],
                    serde_json::json!("ok"),
                    "{} shutdown_complete not ok: {event}",
                    self.label
                );
                return;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{} did not exit within {:?} after SIGTERM; transcript:\n{}",
                    self.label,
                    timeout,
                    self.transcript_text()
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for ObservedProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status();
            let end = Instant::now() + Duration::from_secs(5);
            while Instant::now() < end {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            if matches!(child.try_wait(), Ok(None)) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn run_qualification<F, Fut>(name: &'static str, run: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    std::thread::Builder::new()
        .name(name.into())
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .thread_stack_size(64 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap()
                .block_on(run());
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn three_voter_remote_target_os_processes_fresh_activation_resume_and_restart() {
    run_qualification("meta-remote-target-os-qualification", || {
        three_voter_remote_target_scenario()
    });
}

async fn three_voter_remote_target_scenario() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let bin = bin_path();
    let bin_bytes = fs::read(&bin).expect("read meta-server executable");
    let bin_sha = hex(&Sha256::digest(&bin_bytes));
    let ver = Command::new(&bin)
        .arg("--version")
        .output()
        .expect("run --version");
    assert!(ver.status.success());
    let ver_text = String::from_utf8(ver.stdout).unwrap();
    assert!(ver_text.starts_with("meta-server "), "{ver_text}");
    let expected_release = std::env::var("PANGROVA_META_RELEASE_BINARY_SHA256").ok();
    if let Some(expected) = &expected_release {
        assert_eq!(
            &bin_sha, expected,
            "release artifact binary digest differs from running process"
        );
    }
    eprintln!(
        "REMOTE_TARGET_OS_PROVENANCE bin={} sha256={bin_sha} version={}",
        bin.display(),
        ver_text.trim()
    );
    if let Some(expected) = &expected_release {
        eprintln!("REMOTE_TARGET_OS_RELEASE_IDENTITY verified=true sha256={expected}");
    }
    let base = std::env::temp_dir().join(format!(
        "pangrova-remote-target-os-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = private_dir(&base);
    let _fixture = TempRoot(dir.clone());
    pki::write_ca(&dir);
    let admin_leaf = pki::issue_cert(&dir, "admin");
    let root_peer_leaf = pki::issue_cert(&dir, "peer-0");
    let root_user_leaf = pki::issue_cert(&dir, "user-0");
    let provider_leaf = pki::issue_cert(&dir, "provider");
    let target_cert_names: Vec<String> = (0..3).map(|node| format!("target-peer-{node}")).collect();
    let target_leaves: Vec<[u8; 32]> = target_cert_names
        .iter()
        .map(|name| pki::issue_cert(&dir, name))
        .collect();
    let target_processes: Vec<Vec<u8>> = (0..3)
        .map(|node| format!("target-proc-{node}").into_bytes())
        .collect();
    let target_storage_names: Vec<String> =
        (0..3).map(|node| format!("node-target-{node}")).collect();
    let operator_pub = pki::operator_key(&dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    private_dir(&dir.join("node-root"));
    for name in &target_storage_names {
        private_dir(&dir.join(name));
    }
    let addrs = reserve_addrs(3 + 3);
    let (root_peer, root_user, provider_addr) = (addrs[0], addrs[1], addrs[2]);
    let target_peers: Vec<SocketAddr> = addrs[3..].to_vec();
    let system_now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let base_time = InstantValue {
        epoch_second: i64::try_from(system_now.as_secs()).unwrap(),
        nano: (system_now.subsec_nanos() / 1000) * 1000,
    };
    let clock: Arc<dyn TrustedReadClock> = Arc::new(SystemReadClock::default());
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
            process_incarnation: ROOT_PROCESS.to_vec(),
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
        // The public genesis spec encodes whole seconds. Keep all live
        // probes and target windows on their original precise clock.
        clock: InstantValue {
            epoch_second: base_time.epoch_second,
            nano: 0,
        },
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
    let root_manifest = RootBootstrapManifest {
        descriptor: root_descriptor.clone(),
        initializer_node_id: 0,
        root_genesis_sha256: body.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(body.clock, -2),
        expires_at: shift(body.clock, 300),
    };
    let (command, manifest_body) = prepare_root_bundle(&bin, &dir, &body, &root_manifest);
    let mut signed_manifest = manifest_body.clone();
    signed_manifest.extend(pki::sign_operator(&dir, &manifest_body));
    let verified = Arc::new(
        VerifiedRootBootstrap::verify(
            &signed_manifest,
            &operator_pub,
            operator_pin,
            crypto.as_ref(),
            base_time,
        )
        .unwrap(),
    );
    verified.require_current(clock.now().unwrap()).unwrap();
    verified
        .require_process(&root_placement, root_peer_leaf, ROOT_PROCESS)
        .unwrap();

    let root_json = root_config_json(&dir, root_peer, root_user, provider_addr, provider_leaf);
    let root_bytes = serde_json::to_vec(&root_json).unwrap();
    let root_validated = OperatorConfig::parse(&root_bytes)
        .unwrap()
        .validate()
        .unwrap();
    let mut boot = runtime::start_root(
        root_validated,
        RootStart::Fresh,
        verified.clone(),
        command.clone(),
        ROOT_PROCESS,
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
    let user_cfg = OperatorConfig::parse(&root_bytes)
        .unwrap()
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
        clock: clock.clone(),
        objects: Arc::new(Mutex::new(HashMap::new())),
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

    let admin_connection = admin_channel(&dir, root_user, "admin").await;
    let mut admin =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
            admin_connection.clone(),
        );
    let (root_route, admin_rev) = find_admin_route(&mut admin, &clock, admin_leaf).await;
    let enroll_provider = enroll_request(
        &root_route,
        admin_leaf,
        admin_rev,
        provider_leaf,
        "backup-provider",
        "provider-inc",
        b"enroll-provider",
        shift(clock.now().unwrap(), 30),
    );
    let provider_revision = match mutate_root(&mut admin, enroll_provider).await {
        wire::root_recovery_mutation_response::Result::Actor(receipt) => {
            assert_eq!(receipt.certificate_sha256, provider_leaf.to_vec());
            receipt.applied_revision.unwrap()
        }
        other => panic!("provider enrollment failed: {other:?}"),
    };
    let anchor_reply = match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: Some(b"acquire-root".to_vec()),
            absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 30))),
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
        wire::root_recovery_mutation_response::Result::Anchor(reply) => {
            reply.anchor.expect("anchor acquired")
        }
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
            absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 30))),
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
        wire::root_recovery_mutation_response::Result::Snapshot(snapshot) => snapshot.record_sha256,
        other => panic!("root role issue failed: {other:?}"),
    };
    match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 30))),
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
        wire::root_recovery_mutation_response::Result::Snapshot(snapshot) => {
            assert_eq!(snapshot.record_sha256.len(), 32);
        }
        other => panic!("root grant issue failed: {other:?}"),
    }
    let release_now = clock.now().unwrap();
    let recovery_deadline = ReadDeadline::start_recovery(
        release_now,
        shift(release_now, 140),
        Duration::from_secs(140),
    )
    .unwrap();
    let released = serving.run_root_recovery(recovery_deadline).await.unwrap();
    assert!(released.released_at.index > 0);
    released.floor_hydration.unwrap();

    let root_raw = root_descriptor
        .encode(root_route.directory_revision)
        .unwrap();
    let root_descriptor_sha256: [u8; 32] = Sha256::digest(&root_raw).into();
    let root_membership = root_descriptor.membership_log_id;
    let target_descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: TARGET_GROUP.to_vec(),
        replica_nodes: (0..3)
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
        voter_configs: vec![vec![0, 1, 2]],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: 3,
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
    let descriptor_sha256: [u8; 32] = Sha256::digest(target_descriptor.encode(1).unwrap()).into();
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
        not_before: shift(base_time, -2),
        // Leave room for a strictly later signed refresh within the same
        // original 300-second qualification window.
        expires_at: shift(base_time, 299),
    };
    let manifest_bytes = bootstrap_manifest.canonical_bytes().unwrap();
    let signature = pki::sign_operator(&dir, &manifest_bytes);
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

    let provision_intent = RootGroupIntent {
        operation_id: b"provision-data".to_vec(),
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: shift(clock.now().unwrap(), 30),
        action: RootGroupAction::Provision(signed_bootstrap.clone()),
    };
    let provision_digest = provision_intent.digest().unwrap();
    let mut groups_client =
        wire::root_group_provision_service_client::RootGroupProvisionServiceClient::new(
            admin_connection.clone(),
        );
    let operator =
        group::Operator::new(&dir, root_user, root_user_leaf, "admin", &provision_intent);
    // A valid, enrolled provider presents its own real credentials and
    // enrollment revision. Its role cannot provision or inspect groups.
    let provider_intent = RootGroupIntent {
        administrator_certificate: provider_leaf,
        administrator_revision: provider_revision,
        ..provision_intent.clone()
    };
    let non_admin = group::Operator::new(
        &dir,
        root_user,
        root_user_leaf,
        "provider",
        &provider_intent,
    );
    non_admin.reject("submit-root-group");
    let absent = read_group_status(&mut groups_client, &root_route, TARGET_GROUP, &clock).await;
    assert!(matches!(
        absent.state.as_ref(),
        Some(wire::root_group_observation::State::Absent(_))
    ));
    operator.check_status(&absent);

    // Exactly one successful submission. Both independent lookups must
    // return the original receipt without another mutation.
    let submitted = operator.success("submit-root-group");
    let resolved = operator.success("resolve-root-group");
    assert_eq!(submitted, resolved);
    let original = wire::RootGroupMutationRequest {
        root_route: Some(wire_route(&root_route)),
        operation_id: b"provision-data".to_vec(),
        original_admin_certificate_sha256: admin_leaf.to_vec(),
        original_admin_enrollment_revision: Some(admin_rev),
        absolute_deadline: Some(wire_time(provision_intent.absolute_deadline)),
        intent_sha256: provision_digest.to_vec(),
        action: Some(wire::root_group_mutation_request::Action::Provision(
            wire::RootGroupProvision {
                signed_canonical_manifest: signed_bytes.clone(),
            },
        )),
    };
    let reply = groups_client
        .resolve_root_group(wire::ResolveRootGroupRequest {
            original: Some(original),
            status_deadline: Some(wire_time(shift(clock.now().unwrap(), 5))),
        })
        .await
        .unwrap()
        .into_inner();
    let root_created = match reply.result {
        Some(wire::resolve_root_group_response::Result::Receipt(receipt)) => {
            assert_eq!(receipt.outcome, 1);
            group::check_receipt(&submitted, &receipt, &provision_intent);
            from_wire_log(receipt.created.as_ref().expect("created log id"))
        }
        other => panic!("root group provision failed: {other:?}"),
    };
    let pending = read_group_status(&mut groups_client, &root_route, TARGET_GROUP, &clock).await;
    assert_pending(&pending, "after provision before any target voter");
    operator.check_status(&pending);
    non_admin.reject("resolve-root-group");
    non_admin.reject("read-root-group");
    operator
        .refresh(
            &provision_intent,
            &provider_intent,
            &pending,
            &mut groups_client,
            &clock,
        )
        .await;
    assert_eq!(operator.success("resolve-root-group"), submitted);

    let target_configs: Vec<PathBuf> = (0..3)
        .map(|node| {
            let json = target_config_json(
                &dir,
                node as u64,
                target_peers[node],
                &target_cert_names[node],
                &target_storage_names[node],
                root_peer,
                root_peer_leaf,
                operator_pin,
            );
            let bytes = serde_json::to_vec(&json).unwrap();
            let validated = OperatorConfig::parse(&bytes).unwrap().validate().unwrap();
            let mut validated = validated;
            assert_eq!(validated.take_remote_authority().unwrap().seeds.len(), 1);
            let path = dir.join(format!("config-target-{node}.json"));
            private_file(&path, &bytes);
            path
        })
        .collect();
    let group_data = |node: usize| dir.join(&target_storage_names[node]).join("group-data");

    // Mixed profile and unqualified pending activation are denied before any
    // target database is created.
    run_expect_denied(
        "serve pending unqualified target",
        cli_command(&target_args(
            "serve",
            &target_configs[0],
            &target_processes[0],
            &signed_path,
            root_created,
        )),
    );
    assert!(
        !group_data(0).exists(),
        "denied active serve created target DB"
    );
    let mut wrong_root_mode = target_args(
        "fresh-target",
        &target_configs[0],
        &target_processes[0],
        &signed_path,
        root_created,
    );
    for mode in ["fresh-root", "resume-root"] {
        wrong_root_mode[0] = mode.to_owned();
        denied::reject_mixed_mode(mode, cli_command(&wrong_root_mode));
    }
    assert!(!group_data(0).exists(), "mixed profile created target DB");
    run_expect_denied(
        "fresh-target foreign process identity",
        cli_command(&target_args(
            "fresh-target",
            &target_configs[0],
            b"foreign-proc",
            &signed_path,
            root_created,
        )),
    );
    assert!(!group_data(0).exists(), "foreign process created target DB");
    run_expect_denied(
        "fresh-target tampered signed manifest",
        cli_command(&target_args(
            "fresh-target",
            &target_configs[0],
            &target_processes[0],
            &tampered_path,
            root_created,
        )),
    );
    assert!(
        !group_data(0).exists(),
        "tampered manifest created target DB"
    );

    // One target voter cannot reach the 2/3 bootstrap commit quorum and no
    // activation can occur.
    let mut voter0 = ObservedProcess::spawn(
        cli_command(&target_args(
            "fresh-target",
            &target_configs[0],
            &target_processes[0],
            &signed_path,
            root_created,
        )),
        "target-0-fresh",
    );
    voter0.wait_for_event("startup_begin", Duration::from_secs(15));
    voter0.assert_no_event(
        &["bootstrap_ready", "listener_ready"],
        Duration::from_millis(1200),
    );
    assert_pending(
        &read_group_status(&mut groups_client, &root_route, TARGET_GROUP, &clock).await,
        "with only one target voter (no bootstrap quorum)",
    );

    // Two target voters reach the 2/3 bootstrap commit quorum, but the root
    // requires every voter witness before activation.
    let mut voter1 = ObservedProcess::spawn(
        cli_command(&target_args(
            "fresh-target",
            &target_configs[1],
            &target_processes[1],
            &signed_path,
            root_created,
        )),
        "target-1-fresh",
    );
    voter0.wait_for_event("bootstrap_ready", Duration::from_secs(30));
    voter1.wait_for_event("bootstrap_ready", Duration::from_secs(30));
    voter0.assert_no_event(&["listener_ready"], Duration::from_millis(1200));
    voter1.assert_no_event(&["listener_ready"], Duration::from_millis(1200));
    // A pending target is not a Ready active placement: the authenticated
    // placement readiness probe must fail closed before root activation.
    let pending_probe = run_probe_remote_ready(&target_configs[0], &target_processes[0], 1500);
    assert!(
        !pending_probe.status.success(),
        "pending target unexpectedly passed probe-remote-ready: {} {}",
        String::from_utf8_lossy(&pending_probe.stdout),
        String::from_utf8_lossy(&pending_probe.stderr)
    );
    assert_pending(
        &read_group_status(&mut groups_client, &root_route, TARGET_GROUP, &clock).await,
        "after 2/3 bootstrap with third witness missing",
    );
    assert!(group_data(0).is_dir() && directory_bytes(&group_data(0)) > 0);
    assert!(group_data(1).is_dir() && directory_bytes(&group_data(1)) > 0);

    // Graceful pending SIGTERM drains the target peer/Raft owner; stopping
    // voter 1 leaves voter 0 untouched and preserves the durable target DB.
    let old_pid1 = voter1.pid();
    voter1.stop_gracefully(Duration::from_secs(20));
    assert!(voter0.is_alive(), "stopping pending voter 1 killed voter 0");
    assert!(group_data(1).is_dir() && directory_bytes(&group_data(1)) > 0);
    assert_pending(
        &read_group_status(&mut groups_client, &root_route, TARGET_GROUP, &clock).await,
        "after pending SIGTERM of one voter",
    );

    // `resume-target` restarts from the exact durable marker/log instead of
    // creating a fresh target or accepting changed authority.
    let mut voter1_resumed = ObservedProcess::spawn(
        cli_command(&target_args(
            "resume-target",
            &target_configs[1],
            &target_processes[1],
            &signed_path,
            root_created,
        )),
        "target-1-resume",
    );
    let resumed_pid1 = voter1_resumed.pid();
    assert_ne!(
        resumed_pid1, old_pid1,
        "resume-target reused old OS process"
    );
    voter1_resumed.wait_for_event("bootstrap_ready", Duration::from_secs(30));
    assert!(voter1_resumed.is_alive());
    assert_pending(
        &read_group_status(&mut groups_client, &root_route, TARGET_GROUP, &clock).await,
        "after resume-target with third voter absent",
    );

    // The third fresh-target process completes the all-voter witness set and
    // the root activates the qualified placement.
    let mut voter2 = ObservedProcess::spawn(
        cli_command(&target_args(
            "fresh-target",
            &target_configs[2],
            &target_processes[2],
            &signed_path,
            root_created,
        )),
        "target-2-fresh",
    );
    voter2.wait_for_event("bootstrap_ready", Duration::from_secs(30));
    let ready0 = voter0.wait_for_event("listener_ready", Duration::from_secs(45));
    let ready1 = voter1_resumed.wait_for_event("listener_ready", Duration::from_secs(45));
    let ready2 = voter2.wait_for_event("listener_ready", Duration::from_secs(45));
    assert_eq!(ready0["mode"], serde_json::json!("fresh-target"));
    assert_eq!(ready1["mode"], serde_json::json!("resume-target"));
    assert_eq!(ready2["mode"], serde_json::json!("fresh-target"));
    let pid0 = voter0.pid();
    let pid2 = voter2.pid();
    assert!(pid0 != resumed_pid1 && resumed_pid1 != pid2 && pid0 != pid2);
    for ready in [&ready0, &ready1, &ready2] {
        assert!(ready["applied_index"].as_u64().unwrap() > 0);
        assert_eq!(ready["result"], serde_json::json!("ok"));
    }

    // Activated remote voters pass the genuine pinned-mTLS readiness probe;
    // a foreign process incarnation and a root-profile config fail closed.
    for node in 0..3 {
        let probe = run_probe_remote_ready(&target_configs[node], &target_processes[node], 3000);
        assert!(
            probe.status.success(),
            "probe-remote-ready failed for active target {}: {}",
            node,
            String::from_utf8_lossy(&probe.stderr)
        );
        let proof: serde_json::Value = serde_json::from_slice(&probe.stdout).unwrap();
        assert_eq!(proof["ready"], serde_json::json!(true));
        assert_eq!(proof["group_id_hex"], serde_json::json!(hex(TARGET_GROUP)));
        assert_eq!(
            proof["group_membership"],
            serde_json::json!(target_descriptor.membership_log_id)
        );
        assert!(proof["bootstrap_committed"]["index"].as_u64().unwrap() > 0);
        assert!(
            proof["local_applied"]["index"].as_u64().unwrap()
                >= proof["bootstrap_committed"]["index"].as_u64().unwrap()
        );
        assert!(proof["applied_index"].as_u64().unwrap() > 0);
        assert!(proof["observed_epoch_second"].as_i64().unwrap() > 0);
        let expires = (
            proof["expires_epoch_second"].as_i64().unwrap(),
            proof["expires_nano"].as_u64().unwrap(),
        );
        let observed = (
            proof["observed_epoch_second"].as_i64().unwrap(),
            proof["observed_nano"].as_u64().unwrap(),
        );
        assert!(expires > observed);
    }
    check_seed_discovery(&dir, &target_configs[0], &target_processes[0]);
    let foreign_probe = run_probe_remote_ready(&target_configs[0], b"foreign-proc", 1500);
    assert!(
        !foreign_probe.status.success(),
        "foreign process passed probe-remote-ready"
    );
    let wrong_group_probe = Command::new(bin_path())
        .args([
            "probe-remote-ready",
            &target_configs[0].display().to_string(),
            &hex(b"not-the-target-group"),
            &hex(&target_processes[0]),
            "1500",
        ])
        .output()
        .expect("execute wrong group probe");
    assert!(
        !wrong_group_probe.status.success(),
        "wrong group passed probe-remote-ready"
    );

    let (active_route, _) = find_admin_route(&mut admin, &clock, admin_leaf).await;
    let qualified_observation =
        read_group_status(&mut groups_client, &active_route, TARGET_GROUP, &clock).await;
    operator.check_status(&qualified_observation);
    let wire_qualified = match qualified_observation.state.as_ref() {
        Some(wire::root_group_observation::State::Qualified(qualified)) => qualified.clone(),
        other => panic!("expected qualified target placement: {other:?}"),
    };
    assert_eq!(wire_qualified.created, Some(wire_log(root_created)));
    assert_eq!(
        wire_qualified.initial_membership,
        Some(wire_log(target_descriptor.membership_log_id))
    );
    assert_eq!(
        wire_qualified.manifest_sha256,
        bootstrap_manifest.digest().unwrap().to_vec()
    );
    assert_eq!(wire_qualified.descriptor_sha256, descriptor_sha256.to_vec());
    assert_eq!(wire_qualified.proof_sha256.len(), 32);
    let activated_id = from_wire_log(
        wire_qualified
            .activated
            .as_ref()
            .expect("activation log id"),
    );
    let bootstrap_id = from_wire_log(
        wire_qualified
            .bootstrap_committed
            .as_ref()
            .expect("bootstrap log id"),
    );
    for ready in [&ready0, &ready1, &ready2] {
        assert!(ready["applied_index"].as_u64().unwrap() >= activated_id.index);
    }
    for node in 0..3 {
        assert!(
            group_data(node).join("CURRENT").is_file(),
            "target voter {node} lacks durable RocksDB CURRENT"
        );
        assert!(directory_bytes(&group_data(node)) > 0);
    }

    // The real production remote directory client reads the qualified active
    // placement for each distinct voter identity over pinned mTLS, while
    // pending reads and foreign process identities fail closed.
    let mut production_clients = Vec::new();
    let mut first_active = None;
    for node in 0..3 {
        let client = remote_client(
            &dir,
            root_peer,
            root_peer_leaf,
            &target_cert_names[node],
            target_leaves[node],
            target_processes[node].clone(),
            crypto.clone(),
            clock.clone(),
        );
        let placement = target_descriptor.replica_nodes[node].placement.clone();
        let active = client
            .current(&placement, client.deadline().unwrap())
            .await
            .unwrap();
        assert_eq!(active.descriptor, target_descriptor);
        assert_eq!(active.qualified.group_id, TARGET_GROUP.to_vec());
        assert_eq!(active.qualified.created, root_created);
        assert_eq!(active.qualified.activated, activated_id);
        assert_eq!(
            active.qualified.initial_membership,
            target_descriptor.membership_log_id
        );
        assert_eq!(active.qualified.bootstrap_committed, bootstrap_id);
        assert_eq!(
            active.qualified.manifest_sha256,
            bootstrap_manifest.digest().unwrap()
        );
        assert_eq!(active.qualified.descriptor_sha256, descriptor_sha256);
        assert_eq!(
            active.qualified.proof_sha256.to_vec(),
            wire_qualified.proof_sha256
        );
        assert!(active.root_applied.index >= activated_id.index);
        if let Some(first) = &first_active {
            assert_eq!(&active, first);
        } else {
            first_active = Some(active);
        }
        let pending_error = match client
            .pending(
                &placement,
                root_created,
                bootstrap_manifest.digest().unwrap(),
                operator_pin,
                membership_limits,
                client.deadline().unwrap(),
            )
            .await
        {
            Ok(_) => panic!("qualified placement must not remain pending-addressable"),
            Err(error) => error,
        };
        assert_eq!(pending_error.kind(), std::io::ErrorKind::PermissionDenied);
        production_clients.push(client);
    }
    let foreign_client = remote_client(
        &dir,
        root_peer,
        root_peer_leaf,
        &target_cert_names[0],
        target_leaves[0],
        b"foreign-proc".to_vec(),
        crypto.clone(),
        clock.clone(),
    );
    let foreign_error = foreign_client
        .current(
            &target_descriptor.replica_nodes[0].placement,
            foreign_client.deadline().unwrap(),
        )
        .await
        .expect_err("foreign process remote directory read accepted");
    assert_eq!(foreign_error.kind(), std::io::ErrorKind::PermissionDenied);

    // A real live production root write + exact resolution read-back while
    // all three target processes serve, followed by another remote client
    // read observing the newer root applied cut.
    let post_probe_leaf = pki::issue_cert(&dir, "post-activation-probe");
    let (write_route, write_admin_rev) = find_admin_route(&mut admin, &clock, admin_leaf).await;
    let post_enroll = enroll_request(
        &write_route,
        admin_leaf,
        write_admin_rev,
        post_probe_leaf,
        "post-activation-probe",
        "post-activation-inc",
        b"post-activation-enroll",
        shift(clock.now().unwrap(), 30),
    );
    let post_receipt = match mutate_root(&mut admin, post_enroll.clone()).await {
        wire::root_recovery_mutation_response::Result::Actor(receipt) => receipt,
        other => panic!("post-activation root write failed: {other:?}"),
    };
    assert_eq!(post_receipt.certificate_sha256, post_probe_leaf.to_vec());
    let resolved = admin
        .resolve_root_recovery_operation(wire::ResolveRootRecoveryOperationRequest {
            original: Some(post_enroll),
            status_deadline: Some(wire_time(shift(clock.now().unwrap(), 10))),
        })
        .await
        .unwrap()
        .into_inner();
    match resolved.result {
        Some(wire::resolve_root_recovery_operation_response::Result::Actor(survived)) => {
            assert_eq!(survived, post_receipt);
        }
        other => panic!("post-activation root write resolution failed: {other:?}"),
    }
    let after_write = production_clients[0]
        .current(
            &target_descriptor.replica_nodes[0].placement,
            production_clients[0].deadline().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_write.descriptor, target_descriptor);
    assert!(after_write.root_applied.index >= activated_id.index);

    // The peer RPC must deny a different voter even on the same machine.
    // The caller sends voter 0's exact current claim using voter 1's leaf.
    let expected = &target_descriptor.replica_nodes[0].placement;
    let request = wire::PeerLocalGroupReadinessRequest {
        cluster_incarnation: expected.cluster_incarnation.clone(),
        group_id: expected.group_id.clone(),
        node_id: Some(expected.node_id),
        storage_generation: Some(expected.storage_generation),
        process_incarnation: target_processes[0].clone(),
        root_applied: Some(wire_log(after_write.root_applied)),
        qualification_sha256: after_write.qualification_sha256().unwrap().to_vec(),
        absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 5))),
    };
    let mut sibling = wire::meta_peer_service_client::MetaPeerServiceClient::new(
        admin_channel(&dir, target_peers[0], &target_cert_names[1]).await,
    );
    let denied = sibling
        .read_local_group_readiness(request.clone())
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    drop(sibling);
    let mut local = wire::meta_peer_service_client::MetaPeerServiceClient::new(
        admin_channel(&dir, target_peers[0], &target_cert_names[0]).await,
    );
    let mut incorrect = request.clone();
    incorrect.qualification_sha256[0] ^= 1;
    let denied = local
        .read_local_group_readiness(incorrect)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    let response = local
        .read_local_group_readiness(request.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.original, Some(request));
    assert_eq!(response.bootstrap_committed, Some(wire_log(bootstrap_id)));
    assert!(bootstrap_id.at_or_before(from_wire_log(response.local_applied.as_ref().unwrap())));
    drop(local);

    // Stop one active voter with SIGTERM while siblings stay alive, then
    // restart it through ordinary remote `serve` over the same durable state.
    let old_pid2 = voter2.pid();
    voter2.stop_gracefully(Duration::from_secs(20));
    // Root membership persists and is still readable, but it cannot attest
    // that this particular target process is running after shutdown.
    let still_enrolled = production_clients[2]
        .current(
            &target_descriptor.replica_nodes[2].placement,
            production_clients[2].deadline().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(still_enrolled.qualified.activated, activated_id);
    let stopped = run_probe_remote_ready(&target_configs[2], &target_processes[2], 3000);
    assert!(
        !stopped.status.success(),
        "stopped remote voter passed readiness"
    );
    assert!(stopped.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&stopped.stderr).contains("local target peer unavailable"),
        "unexpected stopped-voter denial: {}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    assert!(voter0.is_alive(), "stopping active voter 2 killed voter 0");
    assert!(
        voter1_resumed.is_alive(),
        "stopping active voter 2 killed resumed voter 1"
    );
    let mut wrong_group = target_args(
        "serve",
        &target_configs[2],
        &target_processes[2],
        &signed_path,
        root_created,
    );
    wrong_group[2] = hex(b"unconfigured-group");
    let denial = run_expect_denied("serve unconfigured group", cli_command(&wrong_group));
    assert!(
        denial.contains("requested group is absent from the local placement roster"),
        "{denial}"
    );
    assert!(
        denial.contains("startup_failed") && denial.contains("invalid_input"),
        "{denial}"
    );
    assert!(!denial.contains("listener_ready"), "{denial}");

    // An optional, separately pinned pre-readiness executable can serve the
    // same activated replica. It cannot prove local readiness to a new probe.
    // Never include a mixed-version restart in single-artifact evidence.
    let previous_bin = std::env::var_os("PANGROVA_META_PRE_READINESS_BINARY");
    let previous_sha = std::env::var_os("PANGROVA_META_PRE_READINESS_SHA256");
    assert_eq!(
        previous_bin.is_some(),
        previous_sha.is_some(),
        "incomplete mixed-version inputs"
    );
    if let (Some(path), Some(digest)) = (previous_bin, previous_sha) {
        assert!(
            expected_release.is_none(),
            "mixed version test requires a separate run"
        );
        let previous = fs::canonicalize(path).unwrap();
        let digest = digest.into_string().unwrap();
        assert_ne!(digest, bin_sha);
        assert_eq!(hex(&Sha256::digest(fs::read(&previous).unwrap())), digest);
        let mut command = Command::new(&previous);
        command.args(target_args(
            "serve",
            &target_configs[2],
            &target_processes[2],
            &signed_path,
            root_created,
        ));
        let mut older =
            ObservedProcess::spawn_verified(command, "target-2-pre-readiness", &previous);
        let event = older.wait_for_event("listener_ready", Duration::from_secs(30));
        assert_eq!(event["result"], serde_json::json!("ok"));
        let result = run_probe_remote_ready(&target_configs[2], &target_processes[2], 3000);
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("peer lacks local readiness RPC"), "{error}");
        assert!(older.is_alive());
        older.stop_gracefully(Duration::from_secs(20));
        eprintln!(
            "REMOTE_TARGET_MIXED_VERSION previous={digest} probe={bin_sha} rejected=unimplemented"
        );
    }

    let mut voter2_serving = ObservedProcess::spawn(
        cli_command(&target_args(
            "serve",
            &target_configs[2],
            &target_processes[2],
            &signed_path,
            root_created,
        )),
        "target-2-serve",
    );
    let serving_pid2 = voter2_serving.pid();
    assert_ne!(serving_pid2, old_pid2, "serve reused stopped target PID");
    let served = voter2_serving.wait_for_event("listener_ready", Duration::from_secs(30));
    assert_eq!(served["mode"], serde_json::json!("serve"));
    assert_eq!(served["result"], serde_json::json!("ok"));
    let reopened = production_clients[2]
        .current(
            &target_descriptor.replica_nodes[2].placement,
            production_clients[2].deadline().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reopened.descriptor, target_descriptor);
    assert_eq!(reopened.qualified.activated, activated_id);
    let restarted = run_probe_remote_ready(&target_configs[2], &target_processes[2], 3000);
    assert!(
        restarted.status.success(),
        "reopened voter readiness failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    let proof: serde_json::Value = serde_json::from_slice(&restarted.stdout).unwrap();
    assert_eq!(
        proof["bootstrap_committed"],
        serde_json::json!(bootstrap_id)
    );
    assert!(proof["local_applied"]["index"].as_u64().unwrap() >= bootstrap_id.index);

    // All three active OS processes drain cleanly on SIGTERM.
    voter0.stop_gracefully(Duration::from_secs(20));
    assert!(voter1_resumed.is_alive());
    assert!(voter2_serving.is_alive());
    voter1_resumed.stop_gracefully(Duration::from_secs(20));
    assert!(voter2_serving.is_alive());
    voter2_serving.stop_gracefully(Duration::from_secs(20));

    // Post-activation exact-state denials: a foreign process cannot `serve`
    // the qualified target, and `resume-target` cannot revive the original
    // pending flow after the root atomically replaced it with Qualified.
    run_expect_denied(
        "serve foreign process after activation",
        cli_command(&target_args(
            "serve",
            &target_configs[0],
            b"foreign-proc",
            &signed_path,
            root_created,
        )),
    );
    run_expect_denied(
        "resume-target after qualified activation",
        cli_command(&target_args(
            "resume-target",
            &target_configs[0],
            &target_processes[0],
            &signed_path,
            root_created,
        )),
    );
    for node in 0..3 {
        assert!(group_data(node).join("CURRENT").is_file());
    }
    eprintln!(
        "REMOTE_TARGET_OS_QUALIFICATION pids={pid0},{resumed_pid1},{pid2},{serving_pid2} old_pid1={old_pid1} old_pid2={old_pid2} root_created={root_created:?} activated={activated_id:?} bootstrap_committed={bootstrap_id:?} storage_bytes={}",
        (0..3).map(|node| directory_bytes(&group_data(node))).sum::<u64>()
    );

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
    serving.shutdown().await.unwrap();
}
