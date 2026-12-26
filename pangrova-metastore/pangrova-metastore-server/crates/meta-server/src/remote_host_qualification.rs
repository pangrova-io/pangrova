//! Real production remote-only nonroot host and pending target activation
//! qualification. Starts a real signed root, releases root retention through
//! the production provider reverse protocol, provisions one pending group,
//! boots the real target Raft owner over pinned mTLS, activates it through
//! the production all-voter collector, then proves active remote serve and
//! negative denied paths.
use super::{
    config::OperatorConfig,
    current_root_authority::CurrentRootAuthority,
    runtime::{self, RootStart, TargetStart},
};
use meta_protocol::{
    bootstrap_model::{RootBootstrapManifest, VerifiedRootBootstrap},
    command_model::{InstantValue, MetaScopeRoute},
    group_provision_model::{
        GroupBootstrapBody, GroupBootstrapManifest, RootGroupAction, RootGroupIntent,
        SignedGroupBootstrap,
    },
    immutable_root_ref::ObjectProvider,
    receipt_archive_model::transfer::ArchiveNamespace,
    root_directory_model::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    root_genesis::{RootGenesisBody, RootGenesisCommand},
    rpc as wire,
    state_model::{GroupPlacementIdentity, ReceiptBudget},
    storage_model::{MembershipLimits, PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_raft::state_machine::{read_deadline::ReadDeadline, TrustedReadClock};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::{SocketAddr, TcpListener as StdListener},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig},
    Request, Response, Status,
};

#[path = "../tests/support/pki.rs"]
mod pki;

static NEXT_QUALIFICATION_PATH: AtomicI64 = AtomicI64::new(0);
const CLUSTER: &[u8] = b"remote-host-qualification";
const ROOT_GROUP: &[u8] = b"root";
const TARGET_GROUP: &[u8] = b"data";
const FEATURES: u64 = 201;

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn private(path: &Path) {
    let mut b = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(path).unwrap();
}

fn private_file(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).unwrap().write_all(bytes).unwrap();
}

fn pem_leaf(path: &Path) -> [u8; 32] {
    let raw = fs::read(path).unwrap();
    let leaf = CertificateDer::pem_slice_iter(&raw).next().unwrap().unwrap();
    Sha256::digest(leaf.as_ref()).into()
}

fn hex(values: &[u8]) -> String {
    values.iter().map(|b| format!("{b:02x}")).collect()
}

fn shift(t: InstantValue, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second + seconds,
        nano: t.nano,
    }
}

fn wire_time(t: InstantValue) -> wire::AnchorInstant {
    wire::AnchorInstant {
        epoch_second: Some(t.epoch_second),
        nano: Some(t.nano),
    }
}

fn from_wire_time(t: &wire::AnchorInstant) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second.unwrap(),
        nano: t.nano.unwrap(),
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

fn wire_route(r: &MetaScopeRoute) -> wire::ReadRoute {
    wire::ReadRoute {
        cluster_incarnation: r.cluster_incarnation.clone(),
        group_id: r.group_id.clone(),
        scope_id: r.scope_id.clone(),
        owner_epoch: Some(r.owner_epoch),
        directory_revision: Some(r.directory_revision),
        authority_epoch: Some(r.authority_epoch),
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

struct AdvancingClock {
    base: InstantValue,
    offset: AtomicI64,
}
impl AdvancingClock {
    fn new(base: InstantValue) -> Self {
        Self {
            base,
            offset: AtomicI64::new(0),
        }
    }
    fn current(&self) -> InstantValue {
        InstantValue {
            epoch_second: self.base.epoch_second + self.offset.load(Ordering::Acquire),
            nano: self.base.nano,
        }
    }
}
impl TrustedReadClock for AdvancingClock {
    fn now(&self) -> std::io::Result<InstantValue> {
        Ok(self.current())
    }
}

fn storage_limits(st: &mut serde_json::Value) {
    let value = meta_protocol::receipt_archive_model::root_backup::max_encoded_bytes()
        .unwrap()
        .max(meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().unwrap())
        .max(meta_protocol::state_model::max_state_value_bytes().unwrap())
        .max(5 * 1024 * 1024);
    let key = meta_protocol::state_model::max_state_key_bytes();
    let record = key.checked_add(value).unwrap();
    let mutation = key.checked_mul(2).unwrap().checked_add(value).unwrap();
    st["supported_features"] = serde_json::json!(FEATURES);
    st["batch_entries"] = serde_json::json!(4096);
    st["batch_key_bytes"] = serde_json::json!(32768);
    st["batch_value_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["batch_total_bytes"] = serde_json::json!(512u64 * 1024 * 1024);
    st["log_entries"] = serde_json::json!(512);
    st["log_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    st["log_page_entries"] = serde_json::json!(4);
    st["log_page_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["recovery_ms"] = serde_json::json!(60000);
    st["max_live_index"] = serde_json::json!(8192);
    st["max_live_term"] = serde_json::json!(1024);
    st["max_entry_payload_bytes"] = serde_json::json!(4_750_000u64);
    st["max_command_bytes"] = serde_json::json!(4_700_000u64);
    st["membership"] = serde_json::json!({
        "max_configs": 4, "max_voters_per_config": 16, "max_nodes": 32,
        "max_endpoint_bytes": 256, "max_payload_bytes": 4096
    });
    st["apply"] = serde_json::json!({
        "max_anchors": 16, "max_receipt_bytes": 262144,
        "scan_records": 512, "scan_bytes": record.max(8 * 1024 * 1024)
    });
    st["snapshot"] = serde_json::json!({
        "max_manifest_bytes": 131072, "max_records": 2048,
        "max_stream_bytes": 64u64 * 1024 * 1024,
        "max_key_bytes": 16384, "max_value_bytes": value
    });
    st["artifact"] = serde_json::json!({
        "stage_records": 64, "stage_bytes": mutation.max(16usize * 1024 * 1024),
        "artifact_files": 64, "artifact_bytes": 256u64 * 1024 * 1024,
        "max_inactive_records": 2048, "max_inactive_bytes": 128u64 * 1024 * 1024,
        "gc_records": 64, "gc_bytes": mutation.max(16usize * 1024 * 1024),
        "uniqueness_records": 2048, "uniqueness_bytes": 128u64 * 1024 * 1024
    });
}

fn root_config(
    dir: &Path,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> OperatorConfig {
    let mut j = super::config_model::tests::fixture();
    j["storage_root"] = serde_json::json!(dir.join("node-root"));
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join("peer-0.pem"),
        "private_key_pem": dir.join("peer-0.key")
    });
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join("user-0.pem"),
        "private_key_pem": dir.join("user-0.key")
    });
    j["authority"]["user_listener"]["requests"] = serde_json::json!(32);
    j["authority"]["user_listener"]["per_connection"] = serde_json::json!(16);
    j["authority"]["user_listener"]["admin_requests"] = serde_json::json!(16);
    j["authority"]["user_listener"]["provider_control_requests"] = serde_json::json!(2);
    j["authority"]["user_listener"]["admission"] = serde_json::json!({
        "max_connections": 16,
        "worker_list_sessions": 4,
        "worker_scan_bytes": 8 * 1024 * 1024,
        "catalog_sessions": 2,
        "catalog_capture_records": 512,
        "catalog_capture_bytes": 8 * 1024 * 1024,
        "catalog_total_bytes": 100663296u64,
        "catalog_workflow_millis": 60000,
        "source_requests": 8,
        "source_bootstrap_requests": 2,
        "group_provision_requests": 2,
        "query_journal_requests": 4,
                    "task_window_requests": 4
    });
    j["authority"]["backup_provider"] = serde_json::json!({
        "https_uri": format!("https://{provider}"),
        "dns_name": "127.0.0.1",
        "certificate_sha256_hex": hex(&provider_leaf),
        "ca_pem": dir.join("ca.pem"),
        "admin_certificate_pem": dir.join("admin.pem"),
        "admin_private_key_pem": dir.join("admin.key"),
        "max_captured_witness_bytes": 269485865u64,
        "captured_witness_spool_bytes": 1094851748u64,
        "captured_witness_scope_bytes": 1094851748u64
    });
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(ROOT_GROUP));
    j["groups"][0]["node_id"] = serde_json::json!(0);
    j["host"]["max_groups"] = serde_json::json!(2);
    j["host"]["blocking_workers"] = serde_json::json!(8);
    j["host"]["peer_requests"] = serde_json::json!(16);
    j["host"]["max_per_connection"] = serde_json::json!(8);
    j["host"]["max_raft_queue_slots"] = serde_json::json!(1024);
    j["host"]["max_buffered_payload_bytes"] = serde_json::json!(8u64 * 1024 * 1024 * 1024);
    j["host"]["connect_ms"] = serde_json::json!(5000);
    j["host"]["peer_rpc_ms"] = serde_json::json!(10000);
    j["host"]["startup_ms"] = serde_json::json!(240000);
    j["host"]["shutdown_ms"] = serde_json::json!(240000);
    j["host"]["recovery_operation_ms"] = serde_json::json!(140000);
    j["host"]["ack_persistence_ms"] = serde_json::json!(5000);
    storage_limits(&mut j["groups"][0]["storage"]);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(5);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(1);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

fn target_config(
    dir: &Path,
    node_id: u64,
    peer: SocketAddr,
    certificate_name: &str,
    storage_name: &str,
    root_peer: SocketAddr,
    root_peer_leaf: [u8; 32],
    operator_pin: [u8; 32],
) -> OperatorConfig {
    let mut j = super::config_model::tests::fixture();
    j["storage_root"] = serde_json::json!(dir.join(storage_name));
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join(format!("{certificate_name}.pem")),
        "private_key_pem": dir.join(format!("{certificate_name}.key"))
    });
    j["authority"] = serde_json::json!({
        "kind": "remote",
        "operator_signer_sha256_hex": hex(&operator_pin),
        "root_seeds": [{
            "group_id_hex": hex(ROOT_GROUP),
            "node_id": 0,
            "storage_generation": 1,
            "process_incarnation_hex": hex(b"root-proc"),
            "certificate_sha256_hex": hex(&root_peer_leaf),
            "https_uri": format!("https://{root_peer}"),
            "dns_name": "127.0.0.1"
        }]
    });
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(TARGET_GROUP));
    j["groups"][0]["node_id"] = serde_json::json!(node_id);
    j["groups"][0]["storage_generation"] = serde_json::json!(1);
    j["groups"][0]["directory_component"] = serde_json::json!("group-data");
    j["host"]["max_groups"] = serde_json::json!(2);
    j["host"]["blocking_workers"] = serde_json::json!(8);
    j["host"]["peer_requests"] = serde_json::json!(16);
    j["host"]["max_per_connection"] = serde_json::json!(8);
    j["host"]["max_raft_queue_slots"] = serde_json::json!(1024);
    j["host"]["max_buffered_payload_bytes"] = serde_json::json!(8u64 * 1024 * 1024 * 1024);
    j["host"]["connect_ms"] = serde_json::json!(5000);
    j["host"]["peer_rpc_ms"] = serde_json::json!(10000);
    j["host"]["startup_ms"] = serde_json::json!(240000);
    j["host"]["shutdown_ms"] = serde_json::json!(240000);
    j["host"]["recovery_operation_ms"] = serde_json::json!(140000);
    j["host"]["ack_persistence_ms"] = serde_json::json!(5000);
    storage_limits(&mut j["groups"][0]["storage"]);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["election_min_ms"] = serde_json::json!(500);
    j["groups"][0]["raft"]["election_max_ms"] = serde_json::json!(1000);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(200);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(50);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

#[allow(clippy::too_many_arguments)]
async fn start_pending_voter(
    dir: PathBuf,
    node: usize,
    peers: Vec<SocketAddr>,
    certificate_names: Vec<String>,
    storage_names: Vec<String>,
    processes: Vec<Vec<u8>>,
    root_peer: SocketAddr,
    root_peer_leaf: [u8; 32],
    operator_pin: [u8; 32],
    signed_path: PathBuf,
    root_created: PersistedLogId,
    clock: Arc<dyn TrustedReadClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> std::io::Result<runtime::PendingTargetHost> {
    let config = target_config(
        &dir,
        node as u64,
        peers[node],
        &certificate_names[node],
        &storage_names[node],
        root_peer,
        root_peer_leaf,
        operator_pin,
    )
    .validate()
    .unwrap();
    runtime::start_pending_target(
        config,
        TARGET_GROUP,
        &processes[node],
        &signed_path,
        root_created,
        TargetStart::Fresh,
        clock,
        crypto,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_active_voter(
    dir: PathBuf,
    node: usize,
    peers: Vec<SocketAddr>,
    certificate_names: Vec<String>,
    storage_names: Vec<String>,
    processes: Vec<Vec<u8>>,
    root_peer: SocketAddr,
    root_peer_leaf: [u8; 32],
    operator_pin: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> std::io::Result<runtime::RemoteRunningHost> {
    let config = target_config(
        &dir,
        node as u64,
        peers[node],
        &certificate_names[node],
        &storage_names[node],
        root_peer,
        root_peer_leaf,
        operator_pin,
    )
    .validate()
    .unwrap();
    runtime::start_remote_host(config, &processes[node], clock, crypto).await
}

async fn admin_channel(root: &Path, address: SocketAddr, cert_name: &str) -> Channel {
    let tls = ClientTlsConfig::new()
        .domain_name("127.0.0.1")
        .ca_certificate(Certificate::from_pem(fs::read(root.join("ca.pem")).unwrap()))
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
    clock: Arc<AdvancingClock>,
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    authority_channel: Arc<tokio::sync::OnceCell<Channel>>,
}

impl ProviderStub {
    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status> {
        let tls = ClientTlsConfig::new()
            .domain_name("127.0.0.1")
            .ca_certificate(Certificate::from_pem(
                fs::read(self.root.join("ca.pem")).unwrap(),
            ))
            .identity(Identity::from_pem(
                fs::read(self.root.join("provider.pem")).unwrap(),
                fs::read(self.root.join("provider.key")).unwrap(),
            ));
        let channel = self
            .authority_channel
            .get_or_try_init(|| async {
                Endpoint::from_shared(format!("https://{}", self.root_addr))
                    .unwrap()
                    .tls_config(tls)
                    .unwrap()
                    .connect()
                    .await
                    .map_err(|_| Status::unavailable("provider authority transport"))
            })
            .await?
            .clone();
        Ok(wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(channel))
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
            .await
            .map_err(|e| e)?;
        response.into_inner().checks().map_err(|e| e)
    }
}

trait ObservationChecks {
    fn checks(self) -> Result<Self, Status>
    where
        Self: Sized;
}
impl ObservationChecks for wire::MetaBackupAuthorityObservation {
    fn checks(self) -> Result<Self, Status> {
        if self.observed_applied.is_none() || self.expires_at.is_none() {
            return Err(Status::internal("authority observation missing fields"));
        }
        Ok(self)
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
        let now = self.clock.now().unwrap();
        let available = shift(now, 3600);
        let requested = from_wire_time(req.claim.as_ref().and_then(|c| c.required_through.as_ref()).ok_or_else(|| Status::invalid_argument("claim horizon"))?);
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
            match frame.value.ok_or_else(|| Status::invalid_argument("empty frame"))? {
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
        let now = self.clock.now().unwrap();
        let retained = shift(now, 3600);
        Ok(Response::new(wire::MetaBackupVerifyResponse {
            request: Some(req),
            observed_content_sha256: stored.to_vec(),
            observed_at: Some(wire_time(now)),
            retained_through: Some(wire_time(retained)),
        }))
    }

    type ReadExactBackupRangeStream =
        ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_exact_backup_range(
        &self,
        request: Request<wire::MetaBackupReadClaim>,
    ) -> Result<Response<Self::ReadExactBackupRangeStream>, Status> {
        let req = request.into_inner();
        if req.offset.unwrap_or(0) == 0 {
        }
        // The root session independently reauthorizes the provider role and
        // current grants before and after every range; the provider stub
        // keeps the production reverse protocol on Preflight/Admit/Verify.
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
                .checked_add(usize::try_from(length).map_err(|_| Status::invalid_argument("length"))?)
                .ok_or_else(|| Status::invalid_argument("range overflow"))?;
            obj.bytes
                .get(start..end)
                .ok_or_else(|| Status::invalid_argument("range outside object"))?
                .to_vec()
        };
        let (tx, rx) = mpsc::channel(4);
        let range_sha: [u8; 32] = Sha256::digest(&stored_bytes).into();
        let now = self.clock.now().unwrap();
        let retained = shift(now, 3600);
        let payload = stored_bytes.clone();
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

    type ReadCapturedArchiveRangeStream =
        ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_captured_archive_range(
        &self,
        _request: Request<tonic::Streaming<wire::MetaBackupCapturedReadFrame>>,
    ) -> Result<Response<Self::ReadCapturedArchiveRangeStream>, Status> {
        Err(Status::unimplemented("qualification captures no archive member"))
    }

    async fn extend_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionStart>,
    ) -> Result<Response<wire::MetaCoverageExtensionAck>, Status> {
        Err(Status::unimplemented("qualification extends no archive retention"))
    }

    async fn reconcile_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionReconcile>,
    ) -> Result<Response<wire::MetaCoverageExtensionReconciled>, Status> {
        Err(Status::unimplemented("qualification reconciles no archive retention"))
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
fn actual_remote_host_startup_pending_activation_and_denials() {
    run_qualification("meta-remote-host-qualification-1v", || {
        actual_remote_host_scenario_inner(1)
    });
}

#[test]
fn actual_three_voter_pending_target_activation_restart_and_denials() {
    run_qualification("meta-remote-host-qualification-3v", || {
        actual_remote_host_scenario_inner(3)
    });
}

async fn actual_remote_host_scenario_inner(voter_count: usize) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-remote-host-qual-{}-{}-{}-{}",
        std::process::id(),
        voter_count,
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos(),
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
    let target_cert_names: Vec<String> =
        (0..voter_count).map(|node| format!("target-peer-{node}")).collect();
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
        membership_log_id: PersistedLogId { term: 0, node_id: 0, index: 0 },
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
    verified.require_process(&root_placement, root_peer_leaf, b"root-proc").unwrap();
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
        Arc::new(CurrentRootAuthority::new(clock.clone())),
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    boot.await_initial_ready(Duration::from_secs(30)).await.unwrap();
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
                .client_ca_root(Certificate::from_pem(fs::read(provider_dir.join("ca.pem")).unwrap()))
                .client_auth_optional(false);
            Server::builder()
                .tls_config(tls)
                .unwrap()
                .add_service(wire::meta_backup_provider_service_server::MetaBackupProviderServiceServer::new(service))
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(provider_listener),
                    async move { let _ = provider_stopped.await; },
                )
                .await
                .unwrap();
        })
    };

    let admin_channel = admin_channel(dir, root_user, "admin").await;
    let mut admin =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(admin_channel.clone());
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
        client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>,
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
                wire::RootAcquireRecoveryAnchor { lease_millis: Some(300_000) },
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
                    action: Some(wire::root_snapshot_role_change::Action::Issue(wire::RootSnapshotRoleIssue {
                        anchor: Some(anchor.clone()),
                        capabilities: Some(3),
                        expires_at: Some(wire_time(authority_expiry)),
                    })),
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
                    action: Some(wire::root_snapshot_grant_change::Action::Issue(wire::RootSnapshotGrantIssue {
                        maximum_target: Some(wire_log(PersistedLogId { term: 1, node_id: 0, index: 1_000_000 })),
                        expires_at: Some(wire_time(authority_expiry)),
                    })),
                    target_route: Some(wire_route(&root_route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => assert_eq!(r.record_sha256.len(), 32),
        other => panic!("root grant issue failed: {other:?}"),
    };
    let now = clock.now().unwrap();
    let recovery_deadline = ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
    let released = serving.run_root_recovery(recovery_deadline).await.unwrap();
    assert!(released.released_at.index > 0);
    released.floor_hydration.unwrap();

    // Build and sign the exact original nonroot group bootstrap against this
    // running root's committed descriptor/route cut.
    let root_raw = root_descriptor.encode(root_route.directory_revision).unwrap();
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
        membership_log_id: PersistedLogId { term: 0, node_id: 0, index: 0 },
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
    let initial_membership_sha256: [u8; 32] = Sha256::digest(
        target_membership.encode(membership_limits).unwrap(),
    )
    .into();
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

    // Negative: ordinary active remote serve cannot treat a pending witness
    // as an active placement, and a tampered signed manifest is rejected
    // before any target DB creation.
    for storage_name in &target_storage_names {
        private(&dir.join(storage_name));
    }
    for node in 0..voter_count {
        let denied = runtime::start_remote_host(
            target_config(
                dir,
                node as u64,
                target_peers[node],
                &target_cert_names[node],
                &target_storage_names[node],
                root_peer,
                root_peer_leaf,
                operator_pin,
            )
            .validate()
            .unwrap(),
            &target_processes[node],
            clock.clone(),
            crypto.clone(),
        )
        .await;
        assert!(denied.is_err(), "pending placement {node} was served as active");
        assert!(!dir.join(&target_storage_names[node]).join("group-data").exists());
    }
    let tampered_result = runtime::start_pending_target(
        target_config(
            dir,
            0,
            target_peers[0],
            &target_cert_names[0],
            &target_storage_names[0],
            root_peer,
            root_peer_leaf,
            operator_pin,
        )
        .validate()
        .unwrap(),
        TARGET_GROUP,
        &target_processes[0],
        &tampered_path,
        PersistedLogId { term: 1, node_id: 0, index: 999_999 },
        TargetStart::Fresh,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    assert!(tampered_result.is_err(), "tampered target manifest accepted");
    assert!(!dir.join(&target_storage_names[0]).join("group-data").exists());

    // Provision the pending group through the real public root service.
    let provision_intent = RootGroupIntent {
        operation_id: b"provision-data".to_vec(),
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: shift(clock.now().unwrap(), 30),
        action: RootGroupAction::Provision(signed_bootstrap.clone()),
    };
    let provision_digest = provision_intent.digest().unwrap();
    let mut groups_client =
        wire::root_group_provision_service_client::RootGroupProvisionServiceClient::new(admin_channel.clone());
    let reply = groups_client
        .mutate_root_group(wire::RootGroupMutationRequest {
            root_route: Some(wire_route(&root_route)),
            operation_id: b"provision-data".to_vec(),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(provision_intent.absolute_deadline)),
            intent_sha256: provision_digest.to_vec(),
            action: Some(wire::root_group_mutation_request::Action::Provision(
                wire::RootGroupProvision { signed_canonical_manifest: signed_bytes.clone() },
            )),
        })
        .await
        .unwrap()
        .into_inner();
    let root_created = match reply.result {
        Some(wire::root_group_mutation_response::Result::Receipt(r)) => {
            assert_eq!(r.outcome, 1);
            from_wire_log(r.created.as_ref().expect("created log id"))
        }
        other => panic!("root group provision failed: {other:?}"),
    };
    // Fail-closed: before any target voter bootstraps, status stays Pending
    // and no qualified directory descriptor exists.
    let status_reply = groups_client
        .read_root_group_status(wire::ReadRootGroupStatusRequest {
            root_route: Some(wire_route(&root_route)),
            group_id: TARGET_GROUP.to_vec(),
            absolute_deadline: Some(deadline(20)),
        })
        .await
        .unwrap()
        .into_inner();
    match status_reply.result {
        Some(wire::read_root_group_status_response::Result::Observation(obs)) => match obs.state {
            Some(wire::root_group_observation::State::Pending(_)) => {}
            other => panic!("expected pending group status: {other:?}"),
        },
        other => panic!("root group status unavailable: {other:?}"),
    }

    // A foreign local process identity is denied against the current pending
    // root witness before the target creates any physical DB.
    let pending_foreign = runtime::start_pending_target(
        target_config(
            dir,
            0,
            target_peers[0],
            &target_cert_names[0],
            &target_storage_names[0],
            root_peer,
            root_peer_leaf,
            operator_pin,
        )
        .validate()
        .unwrap(),
        TARGET_GROUP,
        b"foreign-proc",
        &signed_path,
        root_created,
        TargetStart::Fresh,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    assert!(pending_foreign.is_err(), "foreign pending target process accepted");
    assert!(!dir.join(&target_storage_names[0]).join("group-data").exists());

    let spawn_pending = |node: usize| {
        tokio::spawn(start_pending_voter(
            dir.to_path_buf(),
            node,
            target_peers.clone(),
            target_cert_names.clone(),
            target_storage_names.clone(),
            target_processes.clone(),
            root_peer,
            root_peer_leaf,
            operator_pin,
            signed_path.clone(),
            root_created,
            clock.clone(),
            crypto.clone(),
        ))
    };
    let await_started = |handles: Vec<tokio::task::JoinHandle<std::io::Result<runtime::PendingTargetHost>>>| async move {
        let mut started = Vec::with_capacity(handles.len());
        for handle in handles {
            started.push(handle.await.unwrap().unwrap());
        }
        started
    };

    // Boot the real target Raft owners concurrently. A three-voter target
    // commits its original bootstrap only with a quorum of target voters, but
    // the root collector must still observe every voter before activation.
    let initial_handles = if voter_count == 3 {
        vec![spawn_pending(0), spawn_pending(1)]
    } else {
        vec![spawn_pending(0)]
    };
    let mut targets = await_started(initial_handles).await;
    for (node, target) in targets.iter().enumerate() {
        assert!(target.peer_running(), "target voter {node} peer listener inactive");
    }
    if voter_count == 3 {
        let held = targets[0]
            .await_activated(Duration::from_millis(1_100))
            .await
            .expect_err("root activated target before all three voter witnesses existed");
        assert!(
            held.to_string().contains("pending target activation deadline"),
            "unexpected premature activation error: {held}"
        );
        let status_reply = groups_client
            .read_root_group_status(wire::ReadRootGroupStatusRequest {
                root_route: Some(wire_route(&root_route)),
                group_id: TARGET_GROUP.to_vec(),
                absolute_deadline: Some(deadline(20)),
            })
            .await
            .unwrap()
            .into_inner();
        match status_reply.result {
            Some(wire::read_root_group_status_response::Result::Observation(obs)) => match obs.state {
                Some(wire::root_group_observation::State::Pending(_)) => {}
                other => panic!("expected pending status without third voter witness: {other:?}"),
            },
            other => panic!("root group status unavailable: {other:?}"),
        }
        targets.extend(await_started(vec![spawn_pending(2)]).await);
    }
    let mut activations = Vec::with_capacity(voter_count);
    for (node, target) in targets.iter().enumerate() {
        assert!(target.peer_running(), "target voter {node} peer listener inactive before activation");
        // Wall expiry has already arrived, although the monotonic budget
        // remains positive. No late result may arm the local readiness RPC.
        let now = clock.now().unwrap();
        let expired = ReadDeadline::start(shift(now, -1), now).unwrap();
        let error = target.await_activated_until(expired).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(!target.ready_for_test());
        let active = target.await_activated(Duration::from_secs(30)).await.unwrap();
        assert!(target.ready_for_test());
        assert_eq!(active.descriptor, target_descriptor);
        assert_eq!(active.descriptor.replica_nodes.len(), voter_count);
        assert_eq!(active.descriptor.replica_nodes[node].placement.node_id, node as u64);
        assert_eq!(active.descriptor.replica_nodes[node].peer_certificate_sha256, target_leaves[node]);
        assert_eq!(active.descriptor.replica_nodes[node].process_incarnation, target_processes[node]);
        assert_eq!(active.qualified.initial_membership, target_descriptor.membership_log_id);
        activations.push(active);
    }
    let qualified = activations
        .first()
        .expect("at least one target activation")
        .qualified
        .clone();
    assert!(activations.iter().all(|active| active.qualified == qualified));
    let status_reply = groups_client
        .read_root_group_status(wire::ReadRootGroupStatusRequest {
            root_route: Some(wire_route(&root_route)),
            group_id: TARGET_GROUP.to_vec(),
            absolute_deadline: Some(deadline(20)),
        })
        .await
        .unwrap()
        .into_inner();
    match status_reply.result {
        Some(wire::read_root_group_status_response::Result::Observation(obs)) => match obs.state {
            Some(wire::root_group_observation::State::Qualified(q)) => {
                assert_eq!(q.created, Some(wire_log(root_created)));
                assert_eq!(q.bootstrap_committed, Some(wire_log(qualified.bootstrap_committed)));
                assert_eq!(
                    q.initial_membership.map(|id| from_wire_log(&id)),
                    Some(target_descriptor.membership_log_id)
                );
                assert_eq!(q.activated.map(|id| from_wire_log(&id)), Some(qualified.activated));
                assert_eq!(q.manifest_sha256, bootstrap_manifest.digest().unwrap().to_vec());
                assert_eq!(q.descriptor_sha256, descriptor_sha256.to_vec());
                assert_eq!(q.proof_sha256, qualified.proof_sha256.to_vec());
            }
            other => panic!("expected qualified group status: {other:?}"),
        },
        other => panic!("root group status unavailable: {other:?}"),
    }
    let owners: Vec<_> = targets
        .iter()
        .map(|target| target.weak_owner_for_test().unwrap())
        .collect();
    for target in targets {
        target.shutdown().await.unwrap();
    }
    for (node, owner) in owners.iter().enumerate() {
        assert!(owner.upgrade().is_none(), "stopped pending target {node} retained physical owner");
    }

    // Active serve startup reopens every target through the same Qualified
    // root authority and serves the peer listener without signed pending input.
    let spawn_active = |node: usize| {
        tokio::spawn(start_active_voter(
            dir.to_path_buf(),
            node,
            target_peers.clone(),
            target_cert_names.clone(),
            target_storage_names.clone(),
            target_processes.clone(),
            root_peer,
            root_peer_leaf,
            operator_pin,
            clock.clone(),
            crypto.clone(),
        ))
    };
    let await_active = |handles: Vec<tokio::task::JoinHandle<std::io::Result<runtime::RemoteRunningHost>>>| async move {
        let mut started = Vec::with_capacity(handles.len());
        for handle in handles {
            started.push(handle.await.unwrap().unwrap());
        }
        started
    };
    let handles = (0..voter_count).map(|node| spawn_active(node)).collect();
    let mut active_hosts = await_active(handles).await;
    for (node, active_host) in active_hosts.iter().enumerate() {
        assert!(active_host.peer_running(), "active target voter {node} peer inactive");
        assert_eq!(active_host.group_count(), 1);
        let group = active_host.group(TARGET_GROUP).expect("active target group");
        assert_eq!(group.placement().node_id, node as u64);
    }
    let owners: Vec<_> = active_hosts
        .iter()
        .map(|host| Arc::downgrade(&host.group(TARGET_GROUP).unwrap()))
        .collect();
    // Restart one active voter through ordinary serve while the remaining
    // target quorum stays live, then prove the restarted owner converges.
    let restarted_node = voter_count - 1;
    let restarted_owner = owners[restarted_node].clone();
    active_hosts.pop().unwrap().shutdown().await.unwrap();
    assert!(restarted_owner.upgrade().is_none(), "stopped active target retained physical owner");
    // This is a real late bind failure after durable authorization. A
    // failed process must release its group before the same-disk restart.
    let occupied = TcpListener::bind(target_peers[restarted_node]).await.unwrap();
    let denied = tokio::time::timeout(Duration::from_secs(20), spawn_active(restarted_node))
        .await.expect("remote startup did not drain its earlier owner").unwrap();
    match denied {
        Err(error) => {
            assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
            assert!(!error.to_string().contains("shutdown not confirmed"), "{error}");
        }
        Ok(_) => panic!("remote listener unexpectedly bound an occupied address"),
    }
    drop(occupied);
    let restarted = await_active(vec![spawn_active(restarted_node)]).await.pop().unwrap();
    assert!(restarted.peer_running(), "restarted active target peer inactive");
    assert_eq!(restarted.group_count(), 1);
    assert_eq!(restarted.group(TARGET_GROUP).unwrap().placement().node_id, restarted_node as u64);
    let restarted_owner = Arc::downgrade(&restarted.group(TARGET_GROUP).unwrap());
    restarted.shutdown().await.unwrap();
    assert!(restarted_owner.upgrade().is_none(), "restarted active target retained physical owner");
    for host in active_hosts {
        host.shutdown().await.unwrap();
    }
    for (node, owner) in owners.iter().enumerate() {
        if node != restarted_node {
            assert!(owner.upgrade().is_none(), "stopped active target {node} retained physical owner");
        }
    }

    // Wrong local process identity is denied by active remote startup.
    for node in 0..voter_count {
        let wrong_process = runtime::start_remote_host(
            target_config(
                dir,
                node as u64,
                target_peers[node],
                &target_cert_names[node],
                &target_storage_names[node],
                root_peer,
                root_peer_leaf,
                operator_pin,
            )
            .validate()
            .unwrap(),
            b"foreign-proc",
            clock.clone(),
            crypto.clone(),
        )
        .await;
        assert!(wrong_process.is_err(), "foreign remote process {node} accepted");
    }

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
    serving.shutdown().await.unwrap();
}
