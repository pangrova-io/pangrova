//! Real production root backup-provider qualification. Starts real signed
//! root runtimes over pinned mTLS, drives the actual reverse backup-authority
//! Admit/PUT/Verify/Read protocol from a pinned provider role, interrupts the
//! capture after durable provider ACK, restarts or fails over the root through
//! ordinary `serve` authority, proves exact resume without a repeated PUT,
//! verifies Completed-state restart before retention release, and qualifies
//! 3-voter quorum bootstrap, leader failover, release idempotence and
//! insufficient-quorum denial.
use super::{
    config::OperatorConfig,
    current_root_authority::CurrentRootAuthority,
    runtime::{self, RootStart},
};
use meta_protocol::{
    bootstrap_model::{RootBootstrapManifest, VerifiedRootBootstrap},
    command_model::{InstantValue, MetaScopeRoute},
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
use meta_raft::{
    node::RunningGroup,
    state_machine::{RootBackupRecoveryStatus, TrustedReadClock, read_deadline::ReadDeadline},
};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::{SocketAddr, TcpListener as StdListener},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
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

#[path = "../../testing/pki.rs"]
mod pki;
mod provider_budget;
mod status_reads;

const CLUSTER: &[u8] = b"root-backup-recovery-qualification";
const ROOT_GROUP: &[u8] = b"root";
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

fn root_config_node(
    dir: &Path,
    node: u64,
    storage_name: &str,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> OperatorConfig {
    let mut j = super::config_model::tests::fixture();
    j["storage_root"] = serde_json::json!(dir.join(storage_name));
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join(format!("peer-{node}.pem")),
        "private_key_pem": dir.join(format!("peer-{node}.key"))
    });
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({
        "ca_pem": dir.join("ca.pem"),
        "certificate_pem": dir.join(format!("user-{node}.pem")),
        "private_key_pem": dir.join(format!("user-{node}.key"))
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
    j["groups"][0]["node_id"] = serde_json::json!(node);
    j["host"]["max_groups"] = serde_json::json!(2);
    j["host"]["blocking_workers"] = serde_json::json!(8);
    j["host"]["peer_requests"] = serde_json::json!(16);
    j["host"]["max_per_connection"] = serde_json::json!(8);
    j["host"]["max_raft_queue_slots"] = serde_json::json!(1024);
    j["host"]["max_buffered_payload_bytes"] = serde_json::json!(8u64 * 1024 * 1024 * 1024);
    j["host"]["recovery_operation_ms"] = serde_json::json!(140000);
    j["host"]["ack_persistence_ms"] = serde_json::json!(5000);
    storage_limits(&mut j["groups"][0]["storage"]);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(50);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(10);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

fn root_config(
    dir: &Path,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> OperatorConfig {
    root_config_node(dir, 0, "node-root", peer, user, provider, provider_leaf)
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
    root_addr: Arc<Mutex<SocketAddr>>,
    provider_leaf: [u8; 32],
    admin_leaf: [u8; 32],
    clock: Arc<AdvancingClock>,
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    fail_next_verify: Arc<AtomicBool>,
    fail_next_content_verify: Arc<AtomicBool>,
    fail_next_retention_read: Arc<AtomicBool>,
    fail_next_content_put_ack: Arc<AtomicBool>,
    fail_preflight_at: Arc<AtomicUsize>,
    preflight_gate: provider_budget::PreflightGate,
    preflight_calls: Arc<AtomicUsize>,
    put_calls: Arc<AtomicUsize>,
    verify_calls: Arc<AtomicUsize>,
    read_calls: Arc<AtomicUsize>,
    authorized_read_calls: Arc<AtomicUsize>,
    reverse_reads: Arc<AtomicUsize>,
    admits: Arc<AtomicUsize>,
}

impl ProviderStub {
    fn set_root_addr(&self, address: SocketAddr) {
        *self.root_addr.lock().unwrap() = address;
    }

    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status> {
        let address = *self.root_addr.lock().unwrap();
        let tls = ClientTlsConfig::new()
            .domain_name("127.0.0.1")
            .ca_certificate(Certificate::from_pem(
                fs::read(self.root.join("ca.pem")).unwrap(),
            ))
            .identity(Identity::from_pem(
                fs::read(self.root.join("provider.pem")).unwrap(),
                fs::read(self.root.join("provider.key")).unwrap(),
            ));
        // A provider reconnects to the restarted root instead of reusing an
        // old physical transport; no authority is cached from the old host.
        let channel = Endpoint::from_shared(format!("https://{address}"))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .map_err(|_| Status::unavailable("provider authority transport"))?;
        Ok(wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(channel))
    }

    async fn read_authority(
        &self,
        operation: wire::meta_backup_authority_request::Operation,
        peer_leaf: &[u8; 32],
    ) -> Result<wire::MetaBackupAuthorityObservation, Status> {
        self.reverse_reads.fetch_add(1, Ordering::AcqRel);
        let mut client = self.authority().await?;
        let response = client
            .read_current_backup_authority(wire::MetaBackupAuthorityRequest {
                original_peer_certificate_sha256: peer_leaf.to_vec(),
                operation: Some(operation),
            })
            .await?;
        crate::backup_test::require_observation(response.into_inner())
    }
}


#[derive(Clone, Default)]
struct ProviderCounters {
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    fail_next_verify: Arc<AtomicBool>,
    fail_next_content_verify: Arc<AtomicBool>,
    fail_next_retention_read: Arc<AtomicBool>,
    fail_next_content_put_ack: Arc<AtomicBool>,
    fail_preflight_at: Arc<AtomicUsize>,
    preflight_gate: provider_budget::PreflightGate,
    preflight_calls: Arc<AtomicUsize>,
    put_calls: Arc<AtomicUsize>,
    verify_calls: Arc<AtomicUsize>,
    read_calls: Arc<AtomicUsize>,
    authorized_read_calls: Arc<AtomicUsize>,
    reverse_reads: Arc<AtomicUsize>,
    admits: Arc<AtomicUsize>,
}

async fn start_provider(
    dir: PathBuf,
    root_addr: SocketAddr,
    provider_addr: SocketAddr,
    provider_leaf: [u8; 32],
    admin_leaf: [u8; 32],
    clock: Arc<AdvancingClock>,
    counters: ProviderCounters,
) -> (
    ProviderStub,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let provider = ProviderStub {
        root: dir.clone(),
        root_addr: Arc::new(Mutex::new(root_addr)),
        provider_leaf,
        admin_leaf,
        clock,
        objects: counters.objects,
        fail_next_verify: counters.fail_next_verify,
        fail_next_content_verify: counters.fail_next_content_verify,
        fail_next_retention_read: counters.fail_next_retention_read,
        fail_next_content_put_ack: counters.fail_next_content_put_ack,
        fail_preflight_at: counters.fail_preflight_at,
        preflight_gate: counters.preflight_gate,
        preflight_calls: counters.preflight_calls,
        put_calls: counters.put_calls,
        verify_calls: counters.verify_calls,
        read_calls: counters.read_calls,
        authorized_read_calls: counters.authorized_read_calls,
        reverse_reads: counters.reverse_reads,
        admits: counters.admits,
    };
    let provider_listener = TcpListener::bind(provider_addr).await.unwrap();
    let provider_dir = dir;
    let (provider_stop, provider_stopped) = tokio::sync::oneshot::channel::<()>();
    let service = provider.clone();
    let provider_task = tokio::spawn(async move {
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
    });
    (provider, provider_stop, provider_task)
}

#[tonic::async_trait]
impl wire::meta_backup_provider_service_server::MetaBackupProviderService for ProviderStub {
    async fn preflight_backup_target(
        &self,
        request: Request<wire::MetaBackupPreflightRequest>,
    ) -> Result<Response<wire::MetaBackupPreflightResponse>, Status> {
        let req = request.into_inner();
        let call = self.preflight_calls.fetch_add(1, Ordering::AcqRel) + 1;
        let fail_at = self.fail_preflight_at.load(Ordering::Acquire);
        if fail_at != 0 && call == fail_at {
            return Err(Status::unavailable(
                "simulated provider preflight outage after Begin",
            ));
        }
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
        self.preflight_gate.after_authorization().await?;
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
        self.put_calls.fetch_add(1, Ordering::AcqRel);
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
        self.admits.fetch_add(1, Ordering::AcqRel);
        let slot = header.claim.as_ref().map(|c| c.slot).unwrap_or(0);
        self.objects.lock().unwrap().insert(
            target.object_key.clone(),
            StoredObject {
                bytes: data,
                content_sha256: digest,
            },
        );
        if slot == 2 && self.fail_next_content_put_ack.swap(false, Ordering::AcqRel) {
            // The provider admitted and durably wrote the content object but
            // the original leader never receives the ACK response.
            return Err(Status::unavailable("simulated lost provider PUT ACK"));
        }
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
        self.verify_calls.fetch_add(1, Ordering::AcqRel);
        let slot = req
            .started
            .as_ref()
            .and_then(|s| s.claim.as_ref())
            .map(|c| c.slot)
            .unwrap_or(0);
        let injected = if slot == 2 {
            self.fail_next_content_verify.swap(false, Ordering::AcqRel)
        } else {
            self.fail_next_verify.swap(false, Ordering::AcqRel)
        };
        if injected {
            return Err(Status::unavailable("simulated provider verification outage"));
        }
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
        self.read_calls.fetch_add(1, Ordering::AcqRel);
        let caller_leaf: [u8; 32] = {
            let certs = request
                .peer_certs()
                .ok_or_else(|| Status::unauthenticated("mutual TLS required"))?;
            let leaf = certs
                .first()
                .ok_or_else(|| Status::unauthenticated("missing peer leaf"))?;
            Sha256::digest(leaf.as_ref()).into()
        };
        let req = request.into_inner();
        // The provider authorizes every read against the current root backup
        // authority exactly like the write path: the actual calling root
        // voter leaf and the exact range are rechecked before serving bytes.
        self.read_authority(
            wire::meta_backup_authority_request::Operation::Read(req.clone()),
            &caller_leaf,
        )
        .await?;
        self.authorized_read_calls.fetch_add(1, Ordering::AcqRel);
        if req.offset.unwrap_or(0) == 0
            && req.length == Some(1)
            && self
                .fail_next_retention_read
                .swap(false, Ordering::AcqRel)
        {
            return Err(Status::unavailable(
                "simulated provider retention read outage",
            ));
        }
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

type RecoveryControl = wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>;

fn wire_deadline(clock: &AdvancingClock, seconds: i64) -> wire::AnchorInstant {
    wire_time(shift(clock.now().unwrap(), seconds))
}

async fn mutate_root(
    client: &mut RecoveryControl,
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

async fn find_root_route_and_admin(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    admin_leaf: [u8; 32],
) -> (MetaScopeRoute, u64) {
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

fn enroll_request(
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    cert: [u8; 32],
    role: i32,
    logical_id: &str,
    process_incarnation: &str,
    scopes: Vec<Vec<u8>>,
    operation_id: &[u8],
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_deadline(clock, 30)),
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
    }
}

async fn enroll_provider(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    provider_leaf: [u8; 32],
) {
    let request = enroll_request(
        clock,
        route,
        admin_leaf,
        admin_rev,
        provider_leaf,
        5,
        "backup-provider",
        "provider-inc",
        vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        b"enroll-provider",
    );
    match mutate_root(admin, request).await {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, provider_leaf.to_vec());
        }
        other => panic!("provider enrollment failed: {other:?}"),
    }
}

async fn acquire_root_anchor(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
) -> wire::RootRecoveryActorFence {
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: Some(b"acquire-root".to_vec()),
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Acquire(
                wire::RootAcquireRecoveryAnchor { lease_millis: Some(300_000) },
            )),
            original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
            original_admin_enrollment_revision: Some(admin_rev),
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Anchor(r) => {
            let anchor = r.anchor.unwrap();
            wire::RootRecoveryActorFence {
                execution_id: anchor.execution_id,
                owner_id: anchor.owner_id,
                owner_incarnation: anchor.owner_incarnation,
                fencing_token: anchor.fencing_token,
            }
        }
        other => panic!("anchor acquire failed: {other:?}"),
    }
}

async fn issue_root_role(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    expires_at: InstantValue,
) -> [u8; 32] {
    let result = mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Role(
                wire::RootSnapshotRoleChange {
                    expected_role_sha256: None,
                    action: Some(wire::root_snapshot_role_change::Action::Issue(
                        wire::RootSnapshotRoleIssue {
                            anchor: Some(anchor.clone()),
                            capabilities: Some(3),
                            expires_at: Some(wire_time(expires_at)),
                        },
                    )),
                    target_route: Some(wire_route(route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await;
    match result {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r
            .record_sha256
            .try_into()
            .expect("exact role SHA-256 record"),
        other => panic!("root role issue failed: {other:?}"),
    }
}

async fn issue_root_grant(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    role_sha: [u8; 32],
    node_id: u64,
    expires_at: InstantValue,
) -> [u8; 32] {
    let result = mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Grant(
                wire::RootSnapshotGrantChange {
                    target: Some(wire::RootSnapshotTarget {
                        cluster_incarnation: CLUSTER.to_vec(),
                        group_id: ROOT_GROUP.to_vec(),
                        node_id: Some(node_id),
                        storage_generation: Some(1),
                    }),
                    anchor: Some(anchor.clone()),
                    expected_role_sha256: role_sha.to_vec(),
                    expected_grant_sha256: None,
                    action: Some(wire::root_snapshot_grant_change::Action::Issue(
                        wire::RootSnapshotGrantIssue {
                            maximum_target: Some(wire_log(PersistedLogId {
                                term: 1_000_000,
                                node_id: 0,
                                index: 1_000_000,
                            })),
                            expires_at: Some(wire_time(expires_at)),
                        },
                    )),
                    target_route: Some(wire_route(route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await;
    match result {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r
            .record_sha256
            .try_into()
            .expect("exact grant SHA-256 record"),
        other => panic!("root grant issue for node {node_id} failed: {other:?}"),
    }
}

fn root_genesis_body(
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
    }
}

fn build_root_genesis(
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
        VerifiedRootBootstrap::verify(
            &signed_manifest,
            &operator_pub,
            operator_pin,
            crypto,
            base,
        )
        .unwrap(),
    );
    (command, verified)
}

#[allow(clippy::too_many_arguments)]
async fn start_bootstrap_root_node(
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
    let validated = root_config_node(dir.as_path(), node, storage_name, peer, user, provider, provider_leaf)
        .validate()?;
    runtime::start_root(
        validated,
        mode,
        verified,
        command,
        process,
        Arc::new(CurrentRootAuthority::new(clock.clone())),
        clock,
        crypto,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_existing_serving_node(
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
) -> std::io::Result<(runtime::RunningUserHost, Arc<RunningGroup>)> {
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
        Arc::new(CurrentRootAuthority::new(clock.clone())),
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

async fn start_existing_serving_root(
    dir: &Path,
    root_peer: SocketAddr,
    root_user: SocketAddr,
    provider_addr: SocketAddr,
    provider_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> runtime::RunningUserHost {
    start_existing_serving_node(
        dir,
        0,
        "node-root",
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        b"root-proc",
        clock,
        crypto,
    )
    .await
    .unwrap()
    .0
}

async fn wait_root_leader(
    groups: &[Option<Arc<RunningGroup>>],
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
) -> usize {
    let end = tokio::time::Instant::now() + Duration::from_secs(20);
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

async fn wait_group_status<F>(
    group: &RunningGroup,
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    matches: F,
    label: &str,
) -> RootBackupRecoveryStatus
where
    F: Fn(&RootBackupRecoveryStatus) -> bool,
{
    let end = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let now = clock.now().unwrap();
        let deadline = ReadDeadline::start(now, shift(now, 2)).unwrap();
        if let Ok(status) = group
            .root_backup_recovery_status(admin_leaf, clock.clone(), deadline)
            .await
        {
            if matches(&status) {
                return status;
            }
        }
        assert!(
            tokio::time::Instant::now() < end,
            "root backup durable status transition deadline: {label}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn recovery_deadline(clock: &dyn TrustedReadClock) -> ReadDeadline {
    let now = clock.now().unwrap();
    ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap()
}

#[test]
fn actual_root_backup_provider_reverse_authority_and_restart_recovery() {
    run_qualification(
        "meta-root-backup-recovery-qualification",
        actual_root_backup_provider_reverse_authority_and_restart_recovery_inner,
    );
}

async fn actual_root_backup_provider_reverse_authority_and_restart_recovery_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-root-backup-recovery-qual-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let root_peer_leaf = pki::issue_cert(dir, "peer-0");
    let _root_user_leaf = pki::issue_cert(dir, "user-0");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    assert_eq!(pem_leaf(&dir.join("admin.pem")), admin_leaf);
    assert_eq!(pem_leaf(&dir.join("provider.pem")), provider_leaf);

    let addrs = reserve_addrs(3);
    let (root_peer, root_user, provider_addr) = (addrs[0], addrs[1], addrs[2]);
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

    let counters = ProviderCounters::default();
    let (_provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        root_user,
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;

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

    // First capture reaches durable provider ACK for the manifest, then the
    // provider fails its Verify RPC. The root must keep the exact original
    // Acknowledged slot and expose no release.
    counters.fail_next_verify.store(true, Ordering::Release);
    let failed = status_reads::recover(&serving, clock.as_ref(), &["Idle", "Idle"]).await;
    assert!(failed.is_err(), "simulated provider Verify outage was ignored");
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        1,
        "only manifest was PUT before outage"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        1,
        "only manifest was admitted before outage"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        1,
        "failed verify was attempted once"
    );
    let reverse_before_restart = counters.reverse_reads.load(Ordering::Acquire);
    assert!(reverse_before_restart >= 4, "actual reverse authority protocol was not exercised");
    assert_eq!(counters.objects.lock().unwrap().len(), 1);
    let stored_before_restart: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    drop(admin);
    serving.shutdown().await.unwrap();

    // Restart the root through ordinary `serve` authority. The provider keeps
    // custody of the exact original object across the root process loss.
    let resumed_serving = start_existing_serving_root(
        dir,
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    status_reads::reject_provider(&resumed_serving, clock.as_ref(), provider_leaf, &counters).await;
    // Dispatch once, refresh after manifest and content, and observe durable Finish.
    let resumed = status_reads::recover(
        &resumed_serving,
        clock.as_ref(),
        &["Active", "Active", "Active", "Completed"],
    )
    .await
    .unwrap();
    assert!(resumed.released_at.index > 0, "restart did not complete root recovery release");
    resumed.floor_hydration.unwrap();
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "resumed capture re-PUT an already acknowledged object"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "resumed capture repeated provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        3,
        "resumed capture did not verify acknowledged and new slots exactly once"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) >= 2,
        "completed backup was not read back from provider"
    );
    assert!(
        counters.authorized_read_calls.load(Ordering::Acquire) >= 2,
        "provider reads bypassed reverse root authority"
    );
    assert!(counters.reverse_reads.load(Ordering::Acquire) > reverse_before_restart);
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(stored.len(), 2, "resumed capture did not retain manifest plus content");
        for (key, sha, bytes) in &stored_before_restart {
            let original = stored.get(key).expect("original manifest object lost across restart");
            assert_eq!(original.content_sha256, *sha);
            assert_eq!(original.bytes, *bytes);
        }
    }
    resumed_serving.shutdown().await.unwrap();

    // A second ordinary-serve restart consumes the durable released state
    // idempotently and accepts real floor maintenance without new provider PUT/Verify.
    let mut final_serving = start_existing_serving_root(
        dir,
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    let repeated = status_reads::recover(&final_serving, clock.as_ref(), &["Released", "Released"])
        .await
        .unwrap();
    assert_eq!(repeated.released_at, resumed.released_at);
    repeated.floor_hydration.unwrap();
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "released restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "released restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        3,
        "released restart replayed provider verification"
    );
    final_serving.start_floor_maintenance().unwrap();
    assert!(final_serving.user_running(), "maintenance host is not serving");
    final_serving.shutdown().await.unwrap();

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
}

#[test]
fn actual_root_backup_completed_state_restart_before_release() {
    run_qualification(
        "meta-root-backup-completed-restart-qualification",
        actual_root_backup_completed_state_restart_before_release_inner,
    );
}

async fn actual_root_backup_completed_state_restart_before_release_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-root-backup-completed-qual-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let root_peer_leaf = pki::issue_cert(dir, "peer-0");
    let _root_user_leaf = pki::issue_cert(dir, "user-0");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();

    let addrs = reserve_addrs(3);
    let (root_peer, root_user, provider_addr) = (addrs[0], addrs[1], addrs[2]);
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
    let (command, verified) = build_root_genesis(
        dir,
        root_descriptor.clone(),
        admin_leaf,
        operator_pub,
        operator_pin,
        base,
        crypto.as_ref(),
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
    let group = host.group(ROOT_GROUP).unwrap();
    let user_cfg = root_config(dir, root_peer, root_user, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(ROOT_GROUP, user_cfg, clock.clone(), crypto.clone())
        .await
        .unwrap();

    let counters = ProviderCounters::default();
    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        root_user,
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;

    let mut admin = RecoveryControl::new(admin_channel(dir, root_user, "admin").await);
    let (root_route, admin_rev) =
        find_root_route_and_admin(&mut admin, &advancing, admin_leaf).await;
    enroll_provider(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        provider_leaf,
    )
    .await;
    let anchor = acquire_root_anchor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
    )
    .await;
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let root_role_sha =
        issue_root_role(&mut admin, &advancing, &root_route, &anchor, authority_expiry).await;
    let grant_sha =
        issue_root_grant(&mut admin, &advancing, &root_route, &anchor, root_role_sha, 0, authority_expiry)
            .await;
    assert_ne!(grant_sha, [0; 32]);
    drop(admin);

    // Fail the immutable provider retention read during post-Finish release
    // qualification so the durable backup stops in Completed state.
    counters
        .fail_next_retention_read
        .store(true, Ordering::Release);
    let failed = status_reads::recover(&serving, clock.as_ref(), &["Idle", "Idle", "Completed"]).await;
    assert!(
        failed.is_err(),
        "simulated post-Finish retention read outage was ignored"
    );
    assert!(
        !counters.fail_next_retention_read.load(Ordering::Acquire),
        "retention read failure injection was not exercised"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "capture did not PUT exactly the manifest and content slots"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "capture did not admit exactly the manifest and content slots"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "capture did not verify both slots once before release"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) >= 4,
        "provider was not read for Finish proof and release qualification"
    );
    let read_before_restart = counters.read_calls.load(Ordering::Acquire);
    let authorized_before_restart = counters.authorized_read_calls.load(Ordering::Acquire);
    assert!(
        authorized_before_restart >= 4,
        "provider reads were not authorized through the root backup authority"
    );
    let stored_before_restart: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    assert_eq!(stored_before_restart.len(), 2);
    let now = clock.now().unwrap();
    let status = group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 5)).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(status, RootBackupRecoveryStatus::Completed { .. }),
        "capture did not stop in durable Completed state"
    );
    let now = clock.now().unwrap();
    assert!(
        !group
            .hydrate_current_recovery_floor(ReadDeadline::start(now, shift(now, 5)).unwrap())
            .await
            .unwrap(),
        "Completed backup advanced a floor before retention release"
    );
    drop(group);
    serving.shutdown().await.unwrap();
    drop(provider);

    // Restart the same root process on its permanent durable store while the
    // completed backup has not yet released retention.
    let (resumed_serving, resumed_group) = start_existing_serving_node(
        dir,
        0,
        "node-root",
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        b"root-proc",
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    let now = clock.now().unwrap();
    let status = resumed_group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 5)).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(status, RootBackupRecoveryStatus::Completed { .. }),
        "ordinary restart lost the durable Completed backup state"
    );
    assert!(
        !resumed_group
            .hydrate_current_recovery_floor(ReadDeadline::start(now, shift(now, 5)).unwrap())
            .await
            .unwrap(),
        "Completed restart hydrated an unsafe floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "Completed restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "Completed restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "Completed restart replayed provider verification"
    );
    assert_eq!(
        counters.read_calls.load(Ordering::Acquire),
        read_before_restart,
        "Completed restart performed provider read before recovery dispatch"
    );

    status_reads::reject_provider(&resumed_serving, clock.as_ref(), provider_leaf, &counters).await;
    let resumed = status_reads::recover(&resumed_serving, clock.as_ref(), &["Completed"])
        .await
        .unwrap();
    assert!(resumed.released_at.index > 0, "Completed restart did not release retention");
    assert!(
        resumed.floor_hydration.unwrap(),
        "Completed resume did not hydrate the released floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "Completed resume re-PUT a known provider object"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "Completed resume repeated provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "Completed resume repeated provider verification"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) > read_before_restart,
        "Completed resume did not re-read the provider manifest for release"
    );
    assert!(
        counters.authorized_read_calls.load(Ordering::Acquire) > authorized_before_restart,
        "Completed resume provider reads were not reauthorized"
    );
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(stored.len(), 2, "Completed resume changed provider object count");
        for (key, sha, bytes) in &stored_before_restart {
            let original = stored.get(key).expect("original provider object lost across restart");
            assert_eq!(original.content_sha256, *sha);
            assert_eq!(original.bytes, *bytes);
        }
    }
    let released_at = resumed.released_at;
    wait_group_status(
        &resumed_group,
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released after completed restart",
    )
    .await;
    drop(resumed_group);
    resumed_serving.shutdown().await.unwrap();

    // A further restart consumes the released state idempotently with no new
    // provider PUT/admission/verification and rehydrates the proven floor.
    let (mut final_serving, final_group) = start_existing_serving_node(
        dir,
        0,
        "node-root",
        root_peer,
        root_user,
        provider_addr,
        provider_leaf,
        b"root-proc",
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    let repeated = status_reads::recover(&final_serving, clock.as_ref(), &["Released", "Released"])
        .await
        .unwrap();
    assert_eq!(repeated.released_at, released_at);
    let now = clock.now().unwrap();
    wait_group_status(
        &final_group,
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released idempotence across restart",
    )
    .await;
    assert!(
        !final_group
            .hydrate_current_recovery_floor(ReadDeadline::start(now, shift(now, 5)).unwrap())
            .await
            .is_err(),
        "released restart floor hydration failed"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "released restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "released restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "released restart replayed provider verification"
    );
    final_serving.start_floor_maintenance().unwrap();
    assert!(final_serving.user_running(), "maintenance host is not serving");
    drop(final_group);
    final_serving.shutdown().await.unwrap();

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
}

#[test]
fn actual_three_voter_root_backup_recovery_failover_and_quorum_denial() {
    run_qualification(
        "meta-three-voter-root-backup-recovery-qualification",
        actual_three_voter_root_backup_recovery_failover_and_quorum_denial_inner,
    );
}

async fn actual_three_voter_root_backup_recovery_failover_and_quorum_denial_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-three-voter-root-backup-qual-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    let storage_names = vec!["node-0", "node-1", "node-2"];
    let processes = vec![b"root-proc-0".to_vec(), b"root-proc-1".to_vec(), b"root-proc-2".to_vec()];
    let mut peer_leaves = Vec::with_capacity(3);
    for node in 0..3u64 {
        private(&dir.join(storage_names[node as usize]));
        peer_leaves.push(pki::issue_cert(dir, &format!("peer-{node}")));
        let _ = pki::issue_cert(dir, &format!("user-{node}"));
    }
    let peer_leaves: Vec<[u8; 32]> = peer_leaves;

    let addrs = reserve_addrs(7);
    let peer_addrs: Vec<SocketAddr> = addrs[0..3].to_vec();
    let user_addrs: Vec<SocketAddr> = addrs[3..6].to_vec();
    let provider_addr = addrs[6];
    let system_now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let base = InstantValue {
        epoch_second: i64::try_from(system_now.as_secs()).unwrap(),
        nano: (system_now.subsec_nanos() / 1000) * 1000,
    };
    let advancing = Arc::new(AdvancingClock::new(base));
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let replica_nodes: Vec<ReplicaNode> = (0..3u64)
        .map(|node| ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: ROOT_GROUP.to_vec(),
                node_id: node,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: format!("zone-root-{node}"),
            peer_endpoint: format!("https://{}", peer_addrs[node as usize]),
            peer_certificate_sha256: peer_leaves[node as usize],
            process_incarnation: processes[node as usize].clone(),
        })
        .collect();
    let root_descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: ROOT_GROUP.to_vec(),
        replica_nodes,
        voter_configs: vec![vec![0, 1, 2]],
        membership_log_id: PersistedLogId { term: 0, node_id: 0, index: 0 },
        minimum_distinct_voter_domains: 3,
        capability_set: FEATURES,
    };
    let (command, verified) = build_root_genesis(
        dir,
        root_descriptor.clone(),
        admin_leaf,
        operator_pub,
        operator_pin,
        base,
        crypto.as_ref(),
    );
    verified.require_current(clock.now().unwrap()).unwrap();
    for node in 0..3usize {
        verified
            .require_process(
                &root_descriptor.replica_nodes[node].placement,
                peer_leaves[node],
                &processes[node],
            )
            .unwrap();
    }

    // Three real signed 3-voter root hosts, each with its own durable
    // RocksDB store, TLS leaf and process incarnation.
    let mut starts = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let verified = verified.clone();
        let command = command.clone();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        starts.spawn(async move {
            let boot = start_bootstrap_root_node(
                dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                RootStart::Fresh,
                verified,
                command,
                clock,
                crypto,
            )
            .await
            .unwrap_or_else(|error| panic!("start root voter {node} failed: {error}"));
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = starts.join_next().await {
        boots.push(result.unwrap());
    }

    let genesis_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut genesis_committed = false;
    while !genesis_committed {
        for (_, boot) in boots.iter_mut() {
            match boot.propose_genesis().await {
                Ok(meta_protocol::command_model::TypedResponse::ControlApplied { .. }) => {
                    genesis_committed = true;
                    break;
                }
                Ok(other) => panic!("unexpected signed root Genesis result: {other:?}"),
                Err(error)
                    if error.to_string()
                        == "root peer listener inactive or not current local leader" => {}
                Err(error) => panic!("signed root Genesis outcome unavailable: {error}"),
            }
        }
        if !genesis_committed {
            assert!(
                tokio::time::Instant::now() < genesis_deadline,
                "signed 3-voter root Genesis proposal deadline"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let committed_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let mut all_committed = true;
        for (_, boot) in &boots {
            match boot.status().await.unwrap() {
                meta_raft::node::RootBootstrapStatus::Committed(_) => {}
                meta_raft::node::RootBootstrapStatus::Pending => all_committed = false,
            }
            assert!(
                !boot.is_ready().await.unwrap(),
                "root Ready committed before all committed Genesis was observed"
            );
        }
        if all_committed {
            break;
        }
        assert!(
            tokio::time::Instant::now() < committed_deadline,
            "all three root voters did not commit Genesis"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Signed pending recovery of the same three durable stores: stop every
    // Fresh owner, then reopen explicitly with the original signed enrollment.
    let mut closing = tokio::task::JoinSet::new();
    for (_, boot) in boots {
        closing.spawn(boot.shutdown());
    }
    while let Some(result) = closing.join_next().await {
        result.unwrap().unwrap();
    }
    let mut resumes = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let verified = verified.clone();
        let command = command.clone();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        resumes.spawn(async move {
            let boot = start_bootstrap_root_node(
                dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                RootStart::ResumePending,
                verified,
                command,
                clock,
                crypto,
            )
            .await
            .unwrap();
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = resumes.join_next().await {
        boots.push(result.unwrap());
    }

    let mut ready_tasks = tokio::task::JoinSet::new();
    for (node, mut boot) in boots {
        ready_tasks.spawn(async move {
            boot.await_initial_ready(Duration::from_secs(45)).await.unwrap();
            let host = boot.into_committed().await.unwrap();
            (node, host)
        });
    }
    let mut hosts: Vec<Option<runtime::RunningHost>> = (0..3).map(|_| None).collect();
    while let Some(result) = ready_tasks.join_next().await {
        let (node, host) = result.unwrap();
        hosts[node] = Some(host);
    }
    let mut groups: Vec<Option<Arc<RunningGroup>>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        groups[node] = hosts[node].as_ref().unwrap().group(ROOT_GROUP);
        assert!(groups[node].is_some(), "signed root voter {node} owner absent");
    }
    let first_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;

    let mut servings: Vec<Option<runtime::RunningUserHost>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        let host = hosts[node].take().unwrap();
        let cfg = root_config_node(
            dir,
            node as u64,
            &storage_names[node],
            peer_addrs[node],
            user_addrs[node],
            provider_addr,
            provider_leaf,
        )
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
        servings[node] = Some(
            host.start_user_listener(ROOT_GROUP, cfg, clock.clone(), crypto.clone())
                .await
                .unwrap(),
        );
    }

    let counters = ProviderCounters::default();
    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        user_addrs[first_leader],
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;

    let mut admin =
        RecoveryControl::new(admin_channel(dir, user_addrs[first_leader], "admin").await);
    let (root_route, admin_rev) =
        find_root_route_and_admin(&mut admin, &advancing, admin_leaf).await;
    enroll_provider(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
        provider_leaf,
    )
    .await;
    let anchor = acquire_root_anchor(
        &mut admin,
        &advancing,
        &root_route,
        admin_leaf,
        admin_rev,
    )
    .await;
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let root_role_sha =
        issue_root_role(&mut admin, &advancing, &root_route, &anchor, authority_expiry).await;
    for node in 0..3u64 {
        let grant_sha = issue_root_grant(
            &mut admin,
            &advancing,
            &root_route,
            &anchor,
            root_role_sha,
            node,
            authority_expiry,
        )
        .await;
        assert_ne!(grant_sha, [0; 32], "empty voter {node} grant record");
    }
    drop(admin);

    // First capture reaches durable provider ACKs for both exact slots, then
    // the provider rejects content Verify. State remains the exact
    // Acknowledged content attempt with both immutable objects in custody.
    counters
        .fail_next_content_verify
        .store(true, Ordering::Release);
    let failed = servings[first_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await;
    assert!(failed.is_err(), "simulated provider Verify outage was ignored");
    assert!(
        !counters
            .fail_next_content_verify
            .load(Ordering::Acquire),
        "content verify failure injection was not exercised"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "manifest and content were not both PUT before outage"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "manifest and content were not both admitted before outage"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        2,
        "manifest verify and failed content verify were not each attempted once"
    );
    assert_eq!(counters.objects.lock().unwrap().len(), 2);
    let reverse_before_failover = counters.reverse_reads.load(Ordering::Acquire);
    assert!(
        reverse_before_failover >= 4,
        "actual reverse authority protocol was not exercised"
    );
    let stored_before_failover: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    assert_eq!(stored_before_failover.len(), 2);

    // Leader outage: quorum 2/3 elects a new leader and must expose the
    // durable active capture; the provider reconnects to the new leader.
    let old_leader = first_leader;
    let old_serving = servings[old_leader].take().unwrap();
    groups[old_leader] = None;
    old_serving.shutdown().await.unwrap();
    let new_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(new_leader, old_leader, "stopped leader was not replaced");
    provider.set_root_addr(user_addrs[new_leader]);
    let failed_actor = RecoveryControl::new(admin_channel(dir, user_addrs[new_leader], "admin").await)
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(wire_route(&root_route)),
            absolute_deadline: Some(wire_deadline(&advancing, 10)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(
            failed_actor.result,
            Some(wire::read_root_recovery_actor_response::Result::Actor(_))
        ),
        "quorum 2/3 could not serve root authority after leader failover"
    );

    // Rejoin the stopped voter through ordinary `serve` authority, then wait
    // until the current leader observes the durable active capture.
    let (rejoined_serving, rejoined_group) = start_existing_serving_node(
        dir,
        old_leader as u64,
        &storage_names[old_leader],
        peer_addrs[old_leader],
        user_addrs[old_leader],
        provider_addr,
        provider_leaf,
        &processes[old_leader],
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    servings[old_leader] = Some(rejoined_serving);
    groups[old_leader] = Some(rejoined_group);
    let current_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[current_leader]);
    wait_group_status(
        groups[current_leader].as_ref().expect("live root leader"),
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Active(_)),
        "active capture visible on root leader",
    )
    .await;

    // Resume capture on the current leader: the verified manifest is reused
    // and both provider objects are read again, never PUT/admitted again; the
    // acknowledged content slot is verified once; release collects all three
    // voter proofs.
    let resumed = servings[current_leader]
        .as_ref()
        .expect("current leader serving")
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert!(
        resumed.released_at.index > 0,
        "3-voter resume did not complete root recovery release"
    );
    assert!(
        resumed.floor_hydration.unwrap(),
        "3-voter release did not hydrate the released floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "resumed capture re-PUT an already acknowledged object"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "resumed capture repeated provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        3,
        "resumed capture did not verify acknowledged and new slots exactly once"
    );
    assert!(
        counters.read_calls.load(Ordering::Acquire) >= 5,
        "all-voter release did not read back provider objects"
    );
    assert!(
        counters.authorized_read_calls.load(Ordering::Acquire) >= 5,
        "all-voter provider reads bypassed reverse root authority"
    );
    assert!(
        counters.reverse_reads.load(Ordering::Acquire) > reverse_before_failover,
        "provider reverse authority was not exercised after failover"
    );
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(stored.len(), 2, "resumed capture did not retain manifest plus content");
        for (key, sha, bytes) in &stored_before_failover {
            let original = stored.get(key).expect("original manifest object lost across failover");
            assert_eq!(original.content_sha256, *sha);
            assert_eq!(original.bytes, *bytes);
        }
    }
    let released_at = resumed.released_at;
    let released_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    wait_group_status(
        groups[released_leader].as_ref().expect("live root leader"),
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released state visible on root leader",
    )
    .await;

    // Full three-voter process restart through ordinary serve authority must
    // consume the released state idempotently with no provider PUT/admit/verify.
    for node in 0..3usize {
        groups[node] = None;
    }
    for node in 0..3usize {
        if let Some(serving) = servings[node].take() {
            serving.shutdown().await.unwrap();
        }
    }
    let mut restarts = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        let clock = clock.clone();
        let crypto = crypto.clone();
        restarts.spawn(async move {
            let (serving, group) = start_existing_serving_node(
                &dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                clock,
                crypto,
            )
            .await
            .unwrap();
            (node, serving, group)
        });
    }
    while let Some(result) = restarts.join_next().await {
        let (node, serving, group) = result.unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let restarted_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[restarted_leader]);
    let repeated = servings[restarted_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert_eq!(repeated.released_at, released_at);
    repeated.floor_hydration.unwrap();
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "released 3-voter restart replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        2,
        "released 3-voter restart replayed provider admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        3,
        "released 3-voter restart replayed provider verification"
    );

    // Insufficient quorum: only one voter remains. Backup status reads and
    // recovery advancement must fail closed without a current root quorum.
    let keep = restarted_leader;
    for node in 0..3usize {
        if node != keep {
            groups[node] = None;
            if let Some(serving) = servings[node].take() {
                serving.shutdown().await.unwrap();
            }
        }
    }
    let lone_group = groups[keep].clone().unwrap();
    let now = clock.now().unwrap();
    let denied_status = lone_group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await;
    assert!(
        denied_status.is_err(),
        "root backup status was served without an actual root quorum"
    );
    let mut lone_admin =
        RecoveryControl::new(admin_channel(dir, user_addrs[keep], "admin").await);
    let actor_reply = lone_admin
        .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(wire_route(&root_route)),
            absolute_deadline: Some(wire_deadline(&advancing, 2)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(
            actor_reply.result,
            Some(wire::read_root_recovery_actor_response::Result::Unavailable(_))
        ),
        "root authority read succeeded without quorum"
    );
    drop(lone_admin);
    let lone_serving = servings[keep].as_ref().unwrap();
    let now = clock.now().unwrap();
    let denied_recovery = lone_serving
        .run_root_recovery(ReadDeadline::start_recovery(
            now,
            shift(now, 3),
            Duration::from_secs(3),
        )
        .unwrap())
        .await;
    assert!(
        denied_recovery.is_err(),
        "root recovery proceeded without an actual root quorum"
    );
    drop(lone_group);
    groups[keep] = None;
    servings[keep].take().unwrap().shutdown().await.unwrap();

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}

fn snapshot_artifact_path(dir: &Path, storage_name: &str, manifest_sha: &[u8; 32]) -> PathBuf {
    dir.join(storage_name)
        .join("group-zero")
        .join("meta-snapshots")
        .join(format!("snapshot-{}.bin", hex(manifest_sha)))
}

#[test]
fn actual_three_voter_root_backup_failover_before_ack_abandons_and_recaptures() {
    run_qualification(
        "meta-three-voter-root-backup-before-ack-qualification",
        actual_three_voter_root_backup_failover_before_ack_abandons_and_recaptures_inner,
    );
}

async fn actual_three_voter_root_backup_failover_before_ack_abandons_and_recaptures_inner() {
    use meta_protocol::receipt_archive_model::transfer::{ProviderDispatch, SlotPhase};
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-three-voter-root-before-ack-qual-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    let storage_names = vec!["node-0", "node-1", "node-2"];
    let processes = vec![b"root-proc-0".to_vec(), b"root-proc-1".to_vec(), b"root-proc-2".to_vec()];
    let mut peer_leaves = Vec::with_capacity(3);
    for node in 0..3u64 {
        private(&dir.join(storage_names[node as usize]));
        peer_leaves.push(pki::issue_cert(dir, &format!("peer-{node}")));
        let _ = pki::issue_cert(dir, &format!("user-{node}"));
    }
    let peer_leaves: Vec<[u8; 32]> = peer_leaves;

    let addrs = reserve_addrs(7);
    let peer_addrs: Vec<SocketAddr> = addrs[0..3].to_vec();
    let user_addrs: Vec<SocketAddr> = addrs[3..6].to_vec();
    let provider_addr = addrs[6];
    let system_now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let base = InstantValue {
        epoch_second: i64::try_from(system_now.as_secs()).unwrap(),
        nano: (system_now.subsec_nanos() / 1000) * 1000,
    };
    let advancing = Arc::new(AdvancingClock::new(base));
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let replica_nodes: Vec<ReplicaNode> = (0..3u64)
        .map(|node| ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: ROOT_GROUP.to_vec(),
                node_id: node,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: format!("zone-root-{node}"),
            peer_endpoint: format!("https://{}", peer_addrs[node as usize]),
            peer_certificate_sha256: peer_leaves[node as usize],
            process_incarnation: processes[node as usize].clone(),
        })
        .collect();
    let root_descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: ROOT_GROUP.to_vec(),
        replica_nodes,
        voter_configs: vec![vec![0, 1, 2]],
        membership_log_id: PersistedLogId { term: 0, node_id: 0, index: 0 },
        minimum_distinct_voter_domains: 3,
        capability_set: FEATURES,
    };
    let (command, verified) = build_root_genesis(
        dir,
        root_descriptor.clone(),
        admin_leaf,
        operator_pub,
        operator_pin,
        base,
        crypto.as_ref(),
    );
    verified.require_current(clock.now().unwrap()).unwrap();
    for node in 0..3usize {
        verified
            .require_process(
                &root_descriptor.replica_nodes[node].placement,
                peer_leaves[node],
                &processes[node],
            )
            .unwrap();
    }

    // Three real signed 3-voter root hosts over distinct durable RocksDB
    // stores, TLS leaves and process incarnations.
    let mut starts = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let verified = verified.clone();
        let command = command.clone();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        starts.spawn(async move {
            let boot = start_bootstrap_root_node(
                dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                RootStart::Fresh,
                verified,
                command,
                clock,
                crypto,
            )
            .await
            .unwrap_or_else(|error| panic!("start root voter {node} failed: {error}"));
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = starts.join_next().await {
        boots.push(result.unwrap());
    }
    let genesis_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut genesis_committed = false;
    while !genesis_committed {
        for (_, boot) in boots.iter_mut() {
            match boot.propose_genesis().await {
                Ok(meta_protocol::command_model::TypedResponse::ControlApplied { .. }) => {
                    genesis_committed = true;
                    break;
                }
                Ok(other) => panic!("unexpected signed root Genesis result: {other:?}"),
                Err(error) if error.to_string() == "root peer listener inactive or not current local leader" => {}
                Err(error) => panic!("signed root Genesis outcome unavailable: {error}"),
            }
        }
        if !genesis_committed {
            assert!(tokio::time::Instant::now() < genesis_deadline, "signed 3-voter root Genesis proposal deadline");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let committed_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let mut all_committed = true;
        for (_, boot) in &boots {
            match boot.status().await.unwrap() {
                meta_raft::node::RootBootstrapStatus::Committed(_) => {}
                meta_raft::node::RootBootstrapStatus::Pending => all_committed = false,
            }
            assert!(!boot.is_ready().await.unwrap(), "root Ready committed before all committed Genesis was observed");
        }
        if all_committed {
            break;
        }
        assert!(tokio::time::Instant::now() < committed_deadline, "all three root voters did not commit Genesis");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Signed pending recovery of the same three durable stores.
    let mut closing = tokio::task::JoinSet::new();
    for (_, boot) in boots {
        closing.spawn(boot.shutdown());
    }
    while let Some(result) = closing.join_next().await {
        result.unwrap().unwrap();
    }
    let mut resumes = tokio::task::JoinSet::new();
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let verified = verified.clone();
        let command = command.clone();
        let clock = clock.clone();
        let crypto = crypto.clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        resumes.spawn(async move {
            let boot = start_bootstrap_root_node(
                dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                RootStart::ResumePending,
                verified,
                command,
                clock,
                crypto,
            )
            .await
            .unwrap();
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = resumes.join_next().await {
        boots.push(result.unwrap());
    }
    let mut ready_tasks = tokio::task::JoinSet::new();
    for (node, mut boot) in boots {
        ready_tasks.spawn(async move {
            boot.await_initial_ready(Duration::from_secs(45)).await.unwrap();
            let host = boot.into_committed().await.unwrap();
            (node, host)
        });
    }
    let mut hosts: Vec<Option<runtime::RunningHost>> = (0..3).map(|_| None).collect();
    while let Some(result) = ready_tasks.join_next().await {
        let (node, host) = result.unwrap();
        hosts[node] = Some(host);
    }
    let mut groups: Vec<Option<Arc<RunningGroup>>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        groups[node] = hosts[node].as_ref().unwrap().group(ROOT_GROUP);
        assert!(groups[node].is_some(), "signed root voter {node} owner absent");
    }
    let first_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    let mut servings: Vec<Option<runtime::RunningUserHost>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        let host = hosts[node].take().unwrap();
        let cfg = root_config_node(
            dir,
            node as u64,
            &storage_names[node],
            peer_addrs[node],
            user_addrs[node],
            provider_addr,
            provider_leaf,
        )
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
        servings[node] = Some(
            host.start_user_listener(ROOT_GROUP, cfg, clock.clone(), crypto.clone())
                .await
                .unwrap(),
        );
    }
    let counters = ProviderCounters::default();
    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(),
        user_addrs[first_leader],
        provider_addr,
        provider_leaf,
        admin_leaf,
        advancing.clone(),
        counters.clone(),
    )
    .await;
    let mut admin = RecoveryControl::new(admin_channel(dir, user_addrs[first_leader], "admin").await);
    let (root_route, admin_rev) = find_root_route_and_admin(&mut admin, &advancing, admin_leaf).await;
    enroll_provider(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, provider_leaf).await;
    let anchor = acquire_root_anchor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev).await;
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let root_role_sha = issue_root_role(&mut admin, &advancing, &root_route, &anchor, authority_expiry).await;
    for node in 0..3u64 {
        let grant_sha = issue_root_grant(
            &mut admin,
            &advancing,
            &root_route,
            &anchor,
            root_role_sha,
            node,
            authority_expiry,
        )
        .await;
        assert_ne!(grant_sha, [0; 32], "empty voter {node} grant record");
    }
    drop(admin);

    // Phase 1: capture completes and Begin commits, then provider preflight
    // fails before any START/PUT/ACK. The immutable artifact is node-local to
    // the old leader only.
    assert_eq!(counters.preflight_calls.load(Ordering::Acquire), 0);
    counters.fail_preflight_at.store(3, Ordering::Release);
    let old_leader = first_leader;
    let failed = servings[old_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await;
    assert!(failed.is_err(), "simulated post-Begin preflight outage was ignored");
    assert_eq!(counters.preflight_calls.load(Ordering::Acquire), 3);
    assert_eq!(counters.put_calls.load(Ordering::Acquire), 0);
    assert_eq!(counters.admits.load(Ordering::Acquire), 0);
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), 0);
    let now = clock.now().unwrap();
    let active = groups[old_leader]
        .as_ref()
        .unwrap()
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await
        .unwrap();
    let plan = match active {
        RootBackupRecoveryStatus::Active(plan) => plan,
        _ => panic!("post-Begin preflight failure did not leave an active durable capture"),
    };
    assert_eq!(plan.sequence(), 1, "initial capture did not reserve its first sequence");
    assert!(matches!(
        plan.active().unwrap().manifest.phase,
        SlotPhase::Reserved
    ));
    assert!(matches!(
        plan.active().unwrap().content.phase,
        SlotPhase::Reserved
    ));
    let first_artifact = snapshot_artifact_path(dir, &storage_names[old_leader], &plan.capture().manifest_sha256);
    assert!(first_artifact.is_file(), "old leader did not retain the exact captured artifact");
    let original_artifact = fs::read(&first_artifact).unwrap();
    assert!(!original_artifact.is_empty());

    // Corrupt and partial node-local artifacts must fail closed: neither
    // abandon nor a new provider dispatch may occur.
    counters.fail_preflight_at.store(0, Ordering::Release);
    let mut corrupted = original_artifact.clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0x5a;
    for bad in [corrupted, original_artifact[..original_artifact.len() / 2].to_vec()] {
        fs::write(&first_artifact, &bad).unwrap();
        let denied = servings[old_leader]
            .as_ref()
            .unwrap()
            .run_root_recovery(recovery_deadline(clock.as_ref()))
            .await;
        assert!(denied.is_err(), "corrupt or partial local capture artifact was accepted");
        assert_eq!(counters.preflight_calls.load(Ordering::Acquire), 3, "corrupt capture dispatched new provider work");
        assert_eq!(counters.put_calls.load(Ordering::Acquire), 0);
        assert_eq!(counters.admits.load(Ordering::Acquire), 0);
        assert_eq!(counters.verify_calls.load(Ordering::Acquire), 0);
        let status = groups[old_leader]
            .as_ref()
            .unwrap()
            .root_backup_recovery_status(
                admin_leaf,
                clock.clone(),
                ReadDeadline::start(clock.now().unwrap(), shift(clock.now().unwrap(), 2)).unwrap(),
            )
            .await
            .unwrap();
        match status {
            RootBackupRecoveryStatus::Active(actual) => {
                assert_eq!(actual.sequence(), 1, "corrupt artifact abandoned the active attempt");
                assert_eq!(actual.capture().manifest_sha256, plan.capture().manifest_sha256);
            }
            _ => panic!("corrupt artifact changed the selected active attempt"),
        }
    }
    fs::write(&first_artifact, &original_artifact).unwrap();

    provider_budget::saturate_before_start(
        servings[old_leader].as_ref().unwrap(),
        groups[old_leader].as_ref().unwrap(),
        clock.clone(),
        admin_leaf,
        &plan,
        &counters,
    )
    .await;

    // Leader failover: quorum 2/3 rejects the old leader and elects a node
    // that never held the node-local artifact.
    groups[old_leader] = None;
    servings[old_leader].take().unwrap().shutdown().await.unwrap();
    let second_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(second_leader, old_leader, "stopped root leader was not replaced");
    assert!(
        !snapshot_artifact_path(dir, &storage_names[second_leader], &plan.capture().manifest_sha256).exists(),
        "new leader unexpectedly already held the old node-local capture artifact"
    );
    provider.set_root_addr(user_addrs[second_leader]);

    // Phase 2: the new leader commits an explicit abandon for sequence 1
    // (missing node-local artifact), recaptures sequence 2, and the provider
    // admits plus writes content but loses the ACK response.
    counters.fail_next_content_put_ack.store(true, Ordering::Release);
    let failed = servings[second_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await;
    assert!(failed.is_err(), "simulated lost content ACK was ignored");
    assert!(!counters.fail_next_content_put_ack.load(Ordering::Acquire));
    assert_eq!(counters.put_calls.load(Ordering::Acquire), 2, "new capture did not PUT manifest and content once");
    assert_eq!(counters.admits.load(Ordering::Acquire), 2);
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), 1, "only the manifest verify preceded lost content ACK");
    assert_eq!(counters.objects.lock().unwrap().len(), 2);
    let now = clock.now().unwrap();
    let active = groups[second_leader]
        .as_ref()
        .unwrap()
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await
        .unwrap();
    let plan2 = match active {
        RootBackupRecoveryStatus::Active(plan) => plan,
        _ => panic!("lost content ACK did not leave an active durable capture"),
    };
    assert_eq!(plan2.sequence(), 2, "first abandoned sequence was reused or not consumed");
    let attempt2 = plan2.active().unwrap();
    assert!(matches!(attempt2.manifest.phase, SlotPhase::Verified(..)));
    assert!(matches!(attempt2.content.phase, SlotPhase::Started(_)));
    assert!(matches!(attempt2.content.dispatch, ProviderDispatch::ProviderAdmitted(_)));
    let second_artifact = snapshot_artifact_path(dir, &storage_names[second_leader], &plan2.capture().manifest_sha256);
    assert!(second_artifact.is_file(), "second leader did not retain its node-local capture artifact");
    let old_objects: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    assert_eq!(old_objects.len(), 2);

    // Rejoin the first voter so all three voters are running for the
    // all-voter release proof; the selected attempt remains Started with
    // unknown ACK, so the current leader must abandon sequence 2, recapture
    // sequence 3 under fresh immutable object keys and complete release.
    let (rejoined_serving, rejoined_group) = start_existing_serving_node(
        dir,
        old_leader as u64,
        &storage_names[old_leader],
        peer_addrs[old_leader],
        user_addrs[old_leader],
        provider_addr,
        provider_leaf,
        &processes[old_leader],
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    servings[old_leader] = Some(rejoined_serving);
    groups[old_leader] = Some(rejoined_group);
    let release_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[release_leader]);
    let resumed = servings[release_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert!(resumed.released_at.index > 0, "abandon and recapture did not release root recovery");
    assert!(resumed.floor_hydration.unwrap(), "release did not hydrate the proven floor");
    assert_eq!(counters.put_calls.load(Ordering::Acquire), 4, "old acknowledged attempt was re-PUT or recapture skipped slots");
    assert_eq!(counters.admits.load(Ordering::Acquire), 4);
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), 3);
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(stored.len(), 4, "abandoned objects were overwritten instead of retained under their old keys");
        for (key, sha, bytes) in &old_objects {
            let preserved = stored.get(key).expect("abandoned acknowledged/unknown object was lost");
            assert_eq!(preserved.content_sha256, *sha);
            assert_eq!(preserved.bytes, *bytes);
        }
        let new_keys = stored
            .keys()
            .filter(|key| !old_objects.iter().any(|(old, _, _)| old == *key))
            .count();
        assert_eq!(new_keys, 2, "recapture did not use two fresh immutable object keys");
    }
    assert!(counters.authorized_read_calls.load(Ordering::Acquire) > 0);
    assert!(counters.reverse_reads.load(Ordering::Acquire) > 0);
    let released_at = resumed.released_at;
    wait_group_status(
        groups[release_leader].as_ref().unwrap(),
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released state visible on root leader after abandon and recapture",
    )
    .await;

    // Failover and restart after release consume the released state
    // idempotently with no provider PUT/admission/verification.
    let put_after_release = counters.put_calls.load(Ordering::Acquire);
    let admits_after_release = counters.admits.load(Ordering::Acquire);
    let verifies_after_release = counters.verify_calls.load(Ordering::Acquire);
    groups[release_leader] = None;
    servings[release_leader].take().unwrap().shutdown().await.unwrap();
    let failover_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(failover_leader, release_leader, "stopped released leader was not replaced");
    provider.set_root_addr(user_addrs[failover_leader]);
    let (restarted_serving, restarted_group) = start_existing_serving_node(
        dir,
        release_leader as u64,
        &storage_names[release_leader],
        peer_addrs[release_leader],
        user_addrs[release_leader],
        provider_addr,
        provider_leaf,
        &processes[release_leader],
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    servings[release_leader] = Some(restarted_serving);
    groups[release_leader] = Some(restarted_group);
    let restarted_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[restarted_leader]);
    let repeated = servings[restarted_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert_eq!(repeated.released_at, released_at);
    repeated.floor_hydration.unwrap();
    assert_eq!(counters.put_calls.load(Ordering::Acquire), put_after_release, "released failover replayed provider PUT");
    assert_eq!(counters.admits.load(Ordering::Acquire), admits_after_release, "released failover replayed admission");
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), verifies_after_release, "released failover replayed verification");

    // Insufficient quorum still fails closed for status and recovery.
    let keep = restarted_leader;
    for node in 0..3usize {
        if node != keep {
            groups[node] = None;
            if let Some(serving) = servings[node].take() {
                serving.shutdown().await.unwrap();
            }
        }
    }
    let lone_group = groups[keep].clone().unwrap();
    let now = clock.now().unwrap();
    let denied_status = lone_group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await;
    assert!(denied_status.is_err(), "root backup status was served without an actual root quorum");
    let lone_serving = servings[keep].as_ref().unwrap();
    let now = clock.now().unwrap();
    let denied_recovery = lone_serving
        .run_root_recovery(ReadDeadline::start_recovery(
            now,
            shift(now, 3),
            Duration::from_secs(3),
        ).unwrap())
        .await;
    assert!(denied_recovery.is_err(), "root recovery proceeded without an actual root quorum");
    drop(lone_group);
    groups[keep] = None;
    servings[keep].take().unwrap().shutdown().await.unwrap();

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}
