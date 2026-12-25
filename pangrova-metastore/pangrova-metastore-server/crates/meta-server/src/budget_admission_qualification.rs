//! Real multi-voter production scope-budget and runtime-admission
//! qualification. Runs the actual signed root and production mTLS user
//! listeners on three independent stores/certificates/process incarnations
//! (in-process hosts; each host owns a distinct RocksDB directory and real
//! production transport), then exercises scope budget creation, immutable
//! replay/conflict, concurrent TaskWindow reservations with out-of-quota
//! rejection, execution-anchor quota, cross-scope isolation, stale
//! fence/authorization denial, bounded/impossible request rejection, leader
//! failover with quorum and linear reads, minority denial and full restart
//! durability of accounting and reservations.
//! The environment is a single host with three real production runtime
//! instances (distinct stores and TLS leaves, not OS processes).
use super::{
    config::OperatorConfig,
    current_root_authority::CurrentRootAuthority,
    runtime::{self, RootStart},
};
use meta_protocol::{
    bootstrap_model::{RootBootstrapManifest, VerifiedRootBootstrap},
    command_model::{InstantValue, MetaScopeRoute},
    coordinator_cache_baseline::CoordinatorCacheBaseline,
    coordinator_model::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipAction,
        CoordinatorMembershipIntent, CoordinatorRegistration, COORDINATOR_REGISTRY_SCOPE,
    },
    execution_owner_model::{ExecutionAction, ExecutionOwnerIntent},
    immutable_root_ref::{ImmutableObjectRef, ObjectProvider},
    query_journal_command::{QueryJournalCommand, QueryJournalIntent},
    query_journal_provider::QueryJournalProviderPolicy,
    receipt_archive_model::transfer::ArchiveNamespace,
    root_directory_model::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        EXECUTION_OWNER_SCOPE, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    root_genesis::{RootGenesisBody, RootGenesisCommand},
    root_scope_model::{RegistryProvisionPolicy, RootScopeSpec, ScopeRecoveryPending},
    rpc as wire,
    source_acl_model::{AclCell, TenantAuthority},
    source_bootstrap_import::{
        SourceBootstrapAction, SourceBootstrapCell, SourceBootstrapImportPage,
    },
    source_bootstrap_receipt::SourceBootstrapEvidence,
    source_input_frame::FrameProviderPolicy,
    source_qualification_model::{InstallCatalogConfigQualification, SignedOriginalReleaseRole},
    source_scope_policy::{
        CatalogConfigProviderPolicy, InitialSourceAuthority, InitialSourceRoster, SourceScopePolicy,
    },
    source_sql_session_model::{SqlSessionCell, SqlTenantRoster},
    state_model::{GroupPlacementIdentity, ReceiptBudget},
    storage_model::PersistedLogId,
    task_window_model::{
        completion_report_digest, manifest_ref_canonical_bytes, TaskWindowAction,
        TaskWindowAttemptTerminal, TaskWindowCoverage, TaskWindowDrainState, TaskWindowIdentity,
        TaskWindowIntent, TaskWindowOutcome, TaskWindowOwnerFence,
        TaskWindowScopeFence, TaskWindowSinkContract,
    },
    watch_model::WatchPosition,
    worker_model::{
        RegisterMode, WorkerAction, WorkerFence, WorkerIdentity, WorkerIntent, WorkerRegistration,
        WORKER_REGISTRY_SCOPE,
    },
};
use meta_raft::state_machine::{read_deadline::ReadDeadline, TrustedReadClock};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::{SocketAddr, TcpListener as StdListener},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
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

const CLUSTER: &[u8] = b"budget-admission-qualification";
const ROOT_GROUP: &[u8] = b"root";
const FEATURES: u64 = 1 | 2 | 4 | 8 | 32 | 64 | 128 | 256 | 512 | 1024 | 2048;
const DOMAIN: &str = "11111111-1111-1111-1111-111111111111";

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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn shift(t: InstantValue, seconds: i64) -> InstantValue {
    InstantValue { epoch_second: t.epoch_second + seconds, nano: t.nano }
}

fn wire_time(t: InstantValue) -> wire::AnchorInstant {
    wire::AnchorInstant { epoch_second: Some(t.epoch_second), nano: Some(t.nano) }
}

fn from_wire_time(t: &wire::AnchorInstant) -> InstantValue {
    InstantValue { epoch_second: t.epoch_second.unwrap(), nano: t.nano.unwrap() }
}

fn wire_log(id: PersistedLogId) -> wire::RaftLogId {
    wire::RaftLogId { term: Some(id.term), node_id: Some(id.node_id), index: Some(id.index) }
}

fn from_wire_log(id: &wire::RaftLogId) -> PersistedLogId {
    PersistedLogId { term: id.term.unwrap(), node_id: id.node_id.unwrap(), index: id.index.unwrap() }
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

fn from_wire_route(r: &wire::ReadRoute) -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: r.cluster_incarnation.clone(),
        group_id: r.group_id.clone(),
        scope_id: r.scope_id.clone(),
        owner_epoch: r.owner_epoch.unwrap(),
        directory_revision: r.directory_revision.unwrap(),
        authority_epoch: r.authority_epoch.unwrap(),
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
        Self { base, offset: AtomicI64::new(0) }
    }
    fn current(&self) -> InstantValue {
        InstantValue { epoch_second: self.base.epoch_second + self.offset.load(Ordering::Acquire), nano: self.base.nano }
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
        "task_window_requests": 16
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

async fn channel(root: &Path, address: SocketAddr, cert_name: &str) -> Channel {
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
    authority_channels: Arc<Mutex<HashMap<SocketAddr, Channel>>>,
    provider_leaf: [u8; 32],
    admin_leaf: [u8; 32],
    clock: Arc<AdvancingClock>,
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    put_calls: Arc<AtomicU64>,
    verify_calls: Arc<AtomicU64>,
    read_calls: Arc<AtomicU64>,
    reverse_reads: Arc<AtomicU64>,
}

impl ProviderStub {
    fn set_root_addr(&self, address: SocketAddr) {
        let mut root_addr = self.root_addr.lock().unwrap();
        if *root_addr != address {
            *root_addr = address;
            self.authority_channels.lock().unwrap().clear();
        }
    }

    fn clear_authority_channels(&self) {
        self.authority_channels.lock().unwrap().clear();
    }

    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status> {
        let address = *self.root_addr.lock().unwrap();
        if let Some(channel) = self.authority_channels.lock().unwrap().get(&address).cloned() {
            return Ok(wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(channel));
        }
        let tls = ClientTlsConfig::new()
            .domain_name("127.0.0.1")
            .ca_certificate(Certificate::from_pem(fs::read(self.root.join("ca.pem")).unwrap()))
            .identity(Identity::from_pem(
                fs::read(self.root.join("provider.pem")).unwrap(),
                fs::read(self.root.join("provider.key")).unwrap(),
            ));
        let channel = Endpoint::from_shared(format!("https://{address}"))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .map_err(|_| Status::unavailable("provider authority transport"))?;
        self.authority_channels.lock().unwrap().insert(address, channel.clone());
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
        let observation = response.into_inner();
        if observation.observed_applied.is_none() || observation.expires_at.is_none() {
            return Err(Status::internal("authority observation missing fields"));
        }
        Ok(observation)
    }
}

async fn start_provider(
    dir: PathBuf,
    root_addr: SocketAddr,
    provider_addr: SocketAddr,
    provider_leaf: [u8; 32],
    admin_leaf: [u8; 32],
    clock: Arc<AdvancingClock>,
) -> (ProviderStub, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let provider = ProviderStub {
        root: dir.clone(),
        root_addr: Arc::new(Mutex::new(root_addr)),
        authority_channels: Arc::new(Mutex::new(HashMap::new())),
        provider_leaf,
        admin_leaf,
        clock,
        objects: Arc::new(Mutex::new(HashMap::new())),
        put_calls: Arc::new(AtomicU64::new(0)),
        verify_calls: Arc::new(AtomicU64::new(0)),
        read_calls: Arc::new(AtomicU64::new(0)),
        reverse_reads: Arc::new(AtomicU64::new(0)),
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
        let observation = self.read_authority(
            wire::meta_backup_authority_request::Operation::Preflight(req.clone()),
            &self.admin_leaf,
        ).await?;
        let now = self.clock.now().unwrap();
        let available = shift(now, 3600);
        let requested = from_wire_time(
            req.claim.as_ref().and_then(|c| c.required_through.as_ref())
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
        self.put_calls.fetch_add(1, Ordering::AcqRel);
        let mut stream = request.into_inner();
        let header = match stream.message().await?.and_then(|f| f.value)
            .ok_or_else(|| Status::invalid_argument("missing put header"))?
        {
            wire::meta_backup_put_frame::Value::Header(h) => h
                .started.ok_or_else(|| Status::invalid_argument("missing started claim"))?,
            _ => return Err(Status::invalid_argument("first frame must be header")),
        };
        let target = header.claim.as_ref().and_then(|c| c.target.clone())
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
        let preview = self.read_authority(
            wire::meta_backup_authority_request::Operation::PreviewPut(header.clone()),
            &self.admin_leaf,
        ).await?;
        let preview = preview.preview.ok_or_else(|| Status::permission_denied("missing preview"))?;
        if preview.provider_certificate_sha256.as_slice() != self.provider_leaf.as_slice() {
            return Err(Status::permission_denied("provider preview identity"));
        }
        let mut client = self.authority().await?;
        let admitted = client.admit_backup_put(wire::MetaBackupAdmitPutRequest {
            started: Some(header.clone()),
            original_peer_certificate_sha256: self.admin_leaf.to_vec(),
            claim_id: preview.claim_id,
            provider_enrollment_revision: preview.provider_enrollment_revision,
        }).await.map_err(|e| e)?.into_inner();
        if admitted.admission.is_none() || admitted.started.as_ref() != Some(&header) {
            return Err(Status::internal("provider admission echo differs"));
        }
        self.objects.lock().unwrap().insert(
            target.object_key.clone(),
            StoredObject { bytes: data, content_sha256: digest },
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
        let _ = self.read_authority(
            wire::meta_backup_authority_request::Operation::Verify(req.clone()),
            &self.admin_leaf,
        ).await?;
        self.verify_calls.fetch_add(1, Ordering::AcqRel);
        let object = req.original.as_ref().and_then(|o| o.target.as_ref())
            .ok_or_else(|| Status::invalid_argument("verify target missing"))?;
        let stored = self.objects.lock().unwrap().get(&object.object_key).map(|v| v.content_sha256)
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

    type ReadExactBackupRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_exact_backup_range(
        &self,
        request: Request<wire::MetaBackupReadClaim>,
    ) -> Result<Response<Self::ReadExactBackupRangeStream>, Status> {
        self.read_calls.fetch_add(1, Ordering::AcqRel);
        let caller_leaf: [u8; 32] = {
            let certs = request.peer_certs().ok_or_else(|| Status::unauthenticated("mutual TLS required"))?;
            let leaf = certs.first().ok_or_else(|| Status::unauthenticated("missing peer leaf"))?;
            Sha256::digest(leaf.as_ref()).into()
        };
        let req = request.into_inner();
        self.read_authority(
            wire::meta_backup_authority_request::Operation::Read(req.clone()),
            &caller_leaf,
        ).await?;
        let original = req.original.as_ref().ok_or_else(|| Status::invalid_argument("read original missing"))?;
        let target = original.target.as_ref().ok_or_else(|| Status::invalid_argument("read target missing"))?;
        let offset = req.offset.unwrap_or(0);
        let length = req.length.unwrap_or(0);
        let stored_bytes = {
            let guard = self.objects.lock().unwrap();
            let obj = guard.get(&target.object_key).ok_or_else(|| Status::not_found("provider object absent"))?;
            if obj.content_sha256.as_slice() != target.content_sha256.as_slice() {
                return Err(Status::data_loss("provider object digest differs"));
            }
            let start = usize::try_from(offset).map_err(|_| Status::invalid_argument("offset"))?;
            let end = start.checked_add(usize::try_from(length).map_err(|_| Status::invalid_argument("length"))?)
                .ok_or_else(|| Status::invalid_argument("range overflow"))?;
            obj.bytes.get(start..end).ok_or_else(|| Status::invalid_argument("range outside object"))?.to_vec()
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
                    value: Some(wire::meta_backup_read_frame::Value::Chunk(wire::MetaBackupDataChunk {
                        offset: Some(offset + sent as u64),
                        data: payload[sent..end].to_vec(),
                    })),
                };
                if tx.send(Ok(frame)).await.is_err() { return; }
                sent = end;
            }
            let _ = tx.send(Ok(wire::MetaBackupReadFrame {
                value: Some(wire::meta_backup_read_frame::Value::End(wire::MetaBackupReadEnd {
                    next_offset: Some(next_offset),
                    bytes_read: Some(length),
                    range_sha256: range_sha.to_vec(),
                    observed_at: Some(wire_time(now)),
                    retained_through: Some(wire_time(retained)),
                })),
            })).await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type ReadCapturedArchiveRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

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
        VerifiedRootBootstrap::verify(&signed_manifest, &operator_pub, operator_pin, crypto, base).unwrap(),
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
) -> std::io::Result<runtime::BootstrappingHost<CurrentRootAuthority>> {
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
    ).await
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
) -> std::io::Result<(runtime::RunningUserHost, Arc<meta_raft::node::RunningGroup>)> {
    let validated = root_config_node(dir, node, storage_name, root_peer, root_user, provider_addr, provider_leaf)
        .validate()?;
    let host = runtime::start_existing_root(
        validated,
        ROOT_GROUP,
        process,
        Arc::new(CurrentRootAuthority::new(clock.clone())),
        crypto.clone(),
        clock.clone(),
    ).await?;
    let group = host.group(ROOT_GROUP).ok_or_else(|| std::io::Error::other("actual root group missing"))?;
    let user_cfg = root_config_node(dir, node, storage_name, root_peer, root_user, provider_addr, provider_leaf)
        .validate()?.take_user_listener()?;
    let serving = host.start_user_listener(ROOT_GROUP, user_cfg, clock, crypto).await?;
    Ok((serving, group))
}

async fn wait_root_leader(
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
                if group.root_backup_recovery_status(admin_leaf, clock.clone(), deadline).await.is_ok() {
                    return node;
                }
            }
        }
        assert!(tokio::time::Instant::now() < end, "actual signed root leader election deadline");
        tokio::time::sleep(Duration::from_millis(50)).await;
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
type CoordClient = wire::coordinator_membership_service_client::CoordinatorMembershipServiceClient<Channel>;
type WorkerClient = wire::worker_registry_service_client::WorkerRegistryServiceClient<Channel>;
type TaskWindowClient = wire::task_window_service_client::TaskWindowServiceClient<Channel>;
type ExecutionClient = wire::execution_owner_service_client::ExecutionOwnerServiceClient<Channel>;

fn wire_deadline(clock: &AdvancingClock, seconds: i64) -> wire::AnchorInstant {
    wire_time(shift(clock.now().unwrap(), seconds))
}

async fn mutate_root(
    client: &mut RecoveryControl,
    request: wire::RootRecoveryMutationRequest,
) -> wire::root_recovery_mutation_response::Result {
    client.mutate_root_recovery(request).await.unwrap().into_inner().result.expect("root recovery response result")
}

async fn find_root_route_and_admin(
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
        let reply = admin.read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
            route: Some(wire_route(&candidate)),
            absolute_deadline: Some(wire_deadline(clock, 20)),
        }).await.unwrap().into_inner();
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
    worker_domain: Option<String>,
    scopes: Vec<Vec<u8>>,
    operation_id: &[u8],
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(wire::RootEnrollActor {
            certificate_sha256: cert.to_vec(),
            role,
            logical_id: logical_id.into(),
            process_incarnation: process_incarnation.into(),
            worker_admission_domain_id: worker_domain,
            qualified_worker_pool_id: None,
            allowed_scope_ids: scopes,
            registry_authority_epoch: Some(1),
        })),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    }
}

async fn enroll_actor(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    certificate: [u8; 32],
    role: i32,
    logical_id: &str,
    process_incarnation: &str,
    worker_domain: Option<String>,
    scopes: Vec<Vec<u8>>,
    operation_id: &[u8],
) {
    match mutate_root(admin, enroll_request(clock, route, admin_leaf, admin_rev, certificate, role,
        logical_id, process_incarnation, worker_domain, scopes, operation_id)).await {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, certificate.to_vec());
            assert_eq!(r.active, Some(true));
        }
        other => panic!("actor enrollment {logical_id} failed: {other:?}"),
    }
}

async fn acquire_root_anchor(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
) -> wire::RootRecoveryActorFence {
    match mutate_root(admin, wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: Some(b"acquire-root-anchor".to_vec()),
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Acquire(
            wire::RootAcquireRecoveryAnchor { lease_millis: Some(300_000) },
        )),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    }).await {
        wire::root_recovery_mutation_response::Result::Anchor(r) => {
            let anchor = r.anchor.unwrap();
            wire::RootRecoveryActorFence {
                execution_id: anchor.execution_id,
                owner_id: anchor.owner_id,
                owner_incarnation: anchor.owner_incarnation,
                fencing_token: anchor.fencing_token,
            }
        }
        other => panic!("root recovery anchor acquire failed: {other:?}"),
    }
}

async fn issue_root_role(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(admin, wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: None,
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Role(wire::RootSnapshotRoleChange {
            expected_role_sha256: None,
            action: Some(wire::root_snapshot_role_change::Action::Issue(wire::RootSnapshotRoleIssue {
                anchor: Some(anchor.clone()),
                capabilities: Some(3),
                expires_at: Some(wire_time(expires_at)),
            })),
            target_route: Some(wire_route(route)),
        })),
        original_admin_certificate_sha256: None,
        original_admin_enrollment_revision: None,
    }).await {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r.record_sha256.try_into().unwrap(),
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
    match mutate_root(admin, wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: None,
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Grant(wire::RootSnapshotGrantChange {
            target: Some(wire::RootSnapshotTarget {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: ROOT_GROUP.to_vec(),
                node_id: Some(node_id),
                storage_generation: Some(1),
            }),
            anchor: Some(anchor.clone()),
            expected_role_sha256: role_sha.to_vec(),
            expected_grant_sha256: None,
            action: Some(wire::root_snapshot_grant_change::Action::Issue(wire::RootSnapshotGrantIssue {
                maximum_target: Some(wire_log(PersistedLogId { term: 1_000_000, node_id: 0, index: 1_000_000 })),
                expires_at: Some(wire_time(expires_at)),
            })),
            target_route: Some(wire_route(route)),
        })),
        original_admin_certificate_sha256: None,
        original_admin_enrollment_revision: None,
    }).await {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r.record_sha256.try_into().unwrap(),
        other => panic!("root grant issue for node {node_id} failed: {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn issue_recovery_role(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    root_route: &MetaScopeRoute,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    attempt: &wire::RootScopeRecoveryAttempt,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(admin, wire::RootRecoveryMutationRequest {
        route: Some(wire_route(root_route)),
        operation_id: None,
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Role(wire::RootSnapshotRoleChange {
            expected_role_sha256: None,
            action: Some(wire::root_snapshot_role_change::Action::IssueRecovery(
                wire::RootSnapshotRecoveryRoleIssue {
                    attempt: Some(attempt.clone()),
                    anchor: Some(anchor.clone()),
                    expires_at: Some(wire_time(expires_at)),
                },
            )),
            target_route: Some(wire_route(route)),
        })),
        original_admin_certificate_sha256: None,
        original_admin_enrollment_revision: None,
    }).await {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r.record_sha256.try_into().unwrap(),
        other => panic!("scope recovery role issue failed: {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn issue_recovery_grant(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    root_route: &MetaScopeRoute,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    role_sha: [u8; 32],
    node_id: u64,
    attempt: &wire::RootScopeRecoveryAttempt,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(admin, wire::RootRecoveryMutationRequest {
        route: Some(wire_route(root_route)),
        operation_id: None,
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Grant(wire::RootSnapshotGrantChange {
            target: Some(wire::RootSnapshotTarget {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: ROOT_GROUP.to_vec(),
                node_id: Some(node_id),
                storage_generation: Some(1),
            }),
            anchor: Some(anchor.clone()),
            expected_role_sha256: role_sha.to_vec(),
            expected_grant_sha256: None,
            action: Some(wire::root_snapshot_grant_change::Action::IssueRecovery(
                wire::RootSnapshotRecoveryGrantIssue {
                    attempt: Some(attempt.clone()),
                    maximum_target: Some(wire_log(PersistedLogId { term: 1_000_000, node_id: 0, index: 1_000_000 })),
                    expires_at: Some(wire_time(expires_at)),
                },
            )),
            target_route: Some(wire_route(route)),
        })),
        original_admin_certificate_sha256: None,
        original_admin_enrollment_revision: None,
    }).await {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => r.record_sha256.try_into().unwrap(),
        other => panic!("scope recovery grant for node {node_id} failed: {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn stage_scope_recovery(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    root_route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    routes: &[MetaScopeRoute],
    pending: &ScopeRecoveryPending,
    expiry: InstantValue,
    voters: u64,
) {
    let attempt = wire::RootScopeRecoveryAttempt {
        pending_scope_id: pending.route.scope_id.clone(),
        created: Some(wire_log(pending.created)),
    };
    let mut role_shas = Vec::new();
    for route in routes {
        let sha = issue_recovery_role(admin, clock, root_route, route, anchor, &attempt, expiry).await;
        role_shas.push((route.clone(), sha));
    }
    for (route, sha) in role_shas {
        for node in 0..voters {
            let _ = issue_recovery_grant(admin, clock, root_route, &route, anchor, sha, node, &attempt, expiry).await;
        }
    }
}

async fn provision_scope_request(
    admin: &mut RecoveryControl,
    root_route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    clock: &AdvancingClock,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
) -> Result<wire::RootScopeProvisionReceipt, i32> {
    let now = clock.now().unwrap();
    let request = wire::RootRecoveryMutationRequest {
        route: Some(wire_route(root_route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_time(shift(now, 30))),
        action: Some(wire::root_recovery_mutation_request::Action::ProvisionScope(
            wire::ProvisionRootScope {
                receipt: Some(wire::RootScopeReceiptPolicy {
                    max_roster_anchors: Some(8),
                    max_receipt_payload: Some(32768),
                    max_count: Some(64),
                    max_bytes: Some(4 * 1024 * 1024),
                }),
                archive: Some(wire::RootScopeArchivePolicy {
                    provider: 1,
                    provider_scope_sha256: archive_scope.to_vec(),
                    exact_key_prefix: archive_prefix.into(),
                    min_hot_replay_millis: Some(1000),
                    min_archive_protection_millis: Some(60_000),
                    max_object_bytes: Some(8 * 1024 * 1024),
                    max_leaf_bytes: Some(8192),
                }),
                policy: Some(policy),
            },
        )),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };
    let result = admin.mutate_root_recovery(request).await.unwrap().into_inner().result
        .expect("provision result");
    match result {
        wire::root_recovery_mutation_response::Result::Scope(receipt) => {
            assert_eq!(receipt.operation_id, operation_id.to_vec());
            Ok(receipt)
        }
        wire::root_recovery_mutation_response::Result::Unavailable(u) => Err(u.reason),
        other => panic!("scope provisioning failed: {other:?}"),
    }
}

async fn provision_scope(
    admin: &mut RecoveryControl,
    root_route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    clock: &AdvancingClock,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
) -> Result<(MetaScopeRoute, ScopeRecoveryPending), i32> {
    let receipt = provision_scope_request(admin, root_route, admin_leaf, admin_rev, clock, policy,
        archive_prefix, archive_scope, operation_id).await?;
    let route = from_wire_route(receipt.provisioned_route.as_ref().expect("route"));
    let status = admin.read_root_scope_status(wire::ReadRootScopeStatusRequest {
        root_route: Some(wire_route(root_route)),
        scope_id: route.scope_id.clone(),
        absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 30))),
    }).await.unwrap().into_inner();
    let status = match status.result {
        Some(wire::read_root_scope_status_response::Result::Status(s)) => s,
        other => panic!("root scope status failed: {other:?}"),
    };
    match status.state {
        Some(wire::root_scope_status::State::Pending(pending)) => {
            let pending_route = from_wire_route(pending.route.as_ref().expect("pending route"));
            assert_eq!(pending_route, route);
            let created = from_wire_log(pending.created.as_ref().expect("created"));
            let membership = from_wire_log(pending.membership.as_ref().expect("membership"));
            let descriptor: [u8; 32] = pending.group_descriptor_sha256.clone().try_into().expect("descriptor sha");
            Ok((route.clone(), ScopeRecoveryPending { route, created, membership, group_descriptor_sha256: descriptor }))
        }
        other => panic!("scope is not pending: {other:?}"),
    }
}

fn transient_root_read_failure(error: &std::io::Error) -> bool {
    let message = error.to_string();
    message == "NoQuorum" || message == "Unavailable" || message == "DeadlineExceeded"
}

// A recovery dispatch is resumable by design: the durable attempt remains the
// sole selected state, and a retry reuses its already-acknowledged/verified
// slots. Under contention a saturated local ReadIndex barrier can time out
// with NoQuorum/Unavailable before any authority changes; retry the same
// production dispatch with a fresh bounded operation deadline instead of
// masking the failure or fabricating a new attempt. Any non-transient error
// fails immediately.
async fn run_root_recovery_resumable(
    serving: &runtime::RunningUserHost,
    clock: Arc<dyn TrustedReadClock>,
    label: &str,
) {
    for attempt in 0..3 {
        let now = clock.now().unwrap();
        let deadline = ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
        match serving.run_root_recovery(deadline).await {
            Ok(result) => {
                assert!(result.released_at.index > 0, "root recovery {label} did not release");
                assert!(result.floor_hydration.unwrap(), "root recovery {label} lacked floor hydration");
                return;
            }
            Err(error) if attempt < 2 && transient_root_read_failure(&error) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(error) => panic!("root recovery {label} failed: {error}"),
        }
    }
    unreachable!("bounded recovery resume loop returned");
}

async fn recover_once(serving: &runtime::RunningUserHost, clock: Arc<dyn TrustedReadClock>, label: &str) {
    run_root_recovery_resumable(serving, clock, label).await;
}

async fn recover_on_current_leader(
    groups: &[Option<Arc<meta_raft::node::RunningGroup>>],
    servings: &[Option<runtime::RunningUserHost>],
    user_addrs: &[SocketAddr],
    provider: &ProviderStub,
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    label: &str,
) -> usize {
    for attempt in 0..3 {
        let leader = wait_root_leader(groups, admin_leaf, clock.clone()).await;
        provider.set_root_addr(user_addrs[leader]);
        let now = clock.now().unwrap();
        let deadline = ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
        let recovery_outcome = servings[leader].as_ref().unwrap().run_root_recovery(deadline).await;
        match recovery_outcome {
            Ok(result) => {
                assert!(result.released_at.index > 0, "root recovery {label} did not release");
                assert!(result.floor_hydration.unwrap(), "root recovery {label} lacked floor hydration");
                return leader;
            }
            Err(error) if attempt < 2 && transient_root_read_failure(&error) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(error) => panic!("root recovery {label} failed: {error}"),
        }
    }
    unreachable!("bounded recovery resume loop returned");
}

fn frame_u16(out: &mut Vec<u8>, value: &[u8]) {
    out.extend(u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend(value);
}

fn wire_object_revision(value: &ImmutableObjectRef) -> wire::MetaBackupObjectRevision {
    wire::MetaBackupObjectRevision {
        target: Some(wire::MetaBackupObjectTarget {
            provider: value.provider as i32,
            provider_scope_sha256: value.scope_sha256.to_vec(),
            object_key: value.object_key.clone(),
            size_bytes: Some(value.size_bytes),
            content_sha256: value.content_sha256.to_vec(),
        }),
        version_id: value.version_id.clone(),
    }
}

fn wire_source_policy(policy: &SourceScopePolicy) -> wire::RootSecuritySourceScopePolicy {
    let authority = &policy.initial_authority;
    wire::RootSecuritySourceScopePolicy {
        max_records: Some(policy.maximum_records),
        max_bytes: Some(policy.maximum_bytes),
        max_watch_events: Some(policy.watch_events),
        catalog_baseline_max_records: Some(policy.catalog_baseline_max_records),
        catalog_baseline_max_bytes: Some(policy.catalog_baseline_max_bytes),
        frame_provider: Some(wire::RootSourceFramePolicy {
            provider: policy.frame_provider.provider as i32,
            provider_scope_sha256: policy.frame_provider.scope_sha256.to_vec(),
            exact_key_prefix: policy.frame_provider.key_prefix.clone(),
            purpose_mask: Some(u32::from(policy.frame_provider.purpose_mask)),
        }),
        native_release_signer_sha256: policy.native_release_signer_sha256.to_vec(),
        frame_provider_signer_sha256: policy.frame_provider_signer_sha256.to_vec(),
        bootstrap_authority_signer_sha256: policy.bootstrap_authority_signer_sha256.to_vec(),
        initial_authority: Some(wire::RootSourceAuthorityCheckpoint {
            exact_manifest: Some(wire_object_revision(&authority.exact_manifest)),
            semantic_roster_sha256: authority.semantic_roster_sha256.to_vec(),
            origin_authority_sha256: authority.origin_authority_sha256.to_vec(),
            records: Some(authority.records),
            bytes: Some(authority.bytes),
            authorization_revision: Some(authority.authorization_revision),
            max_key_bytes: Some(authority.max_key_bytes),
            max_value_bytes: Some(authority.max_value_bytes),
            reference_records: Some(authority.reference_records),
            reference_bytes: Some(authority.reference_bytes),
            pages: Some(authority.pages),
        }),
        catalog_config_provider: Some(wire::RootCatalogConfigProviderPolicy {
            provider: policy.catalog_config_provider.provider as i32,
            provider_scope_sha256: policy.catalog_config_provider.scope_sha256.to_vec(),
            exact_key_prefix: policy.catalog_config_provider.key_prefix.clone(),
        }),
        catalog_config_signer_sha256: policy.catalog_config_signer_sha256.to_vec(),
    }
}

fn role_acceptance_body(role: &str, cohort: &str) -> Vec<u8> {
    let source_commit = "e".repeat(40);
    let hashes = [[1u8; 32], [2; 32], [3; 32], [4; 32]];
    let acceptance = [9u8; 32];
    let mut p = Vec::new();
    for value in [
        "pangrova-independent-role-acceptance-v1",
        role,
        source_commit.as_str(),
        "fixture",
        "linux-x86_64",
        "49",
        "1",
    ] {
        frame_u16(&mut p, value.as_bytes());
    }
    for h in hashes {
        frame_u16(&mut p, hex(&h).as_bytes());
    }
    frame_u16(&mut p, b"fixture-role");
    frame_u16(&mut p, hex(&acceptance).as_bytes());
    p.extend(1u32.to_be_bytes());
    frame_u16(&mut p, cohort.as_bytes());
    p
}

fn source_policy_fixture(operator_pin: [u8; 32]) -> (SourceScopePolicy, Vec<SourceBootstrapCell>) {
    let mut source_rows = vec![
        SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(1)),
        SourceBootstrapCell::Acl(AclCell::Tenant(TenantAuthority {
            tenant: "tenant-a".into(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
        })),
        SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-a").unwrap(),
        )),
    ];
    source_rows.sort_by_key(|row| row.encode_selected(1, 1).unwrap().0);
    let mut source_roster = InitialSourceRoster::new();
    let (mut max_key, mut max_value) = (0usize, 0usize);
    for row in &source_rows {
        let (key, raw) = row.encode_selected(1, 1).unwrap();
        source_roster.observe(&key[9..], &raw).unwrap();
        max_key = max_key.max(key.len());
        max_value = max_value.max(raw.len());
    }
    let (roster_hash, roster_records, roster_bytes) = source_roster.finish();
    let policy = SourceScopePolicy {
        maximum_records: 64,
        maximum_bytes: 1024 * 1024,
        watch_events: 128,
        catalog_baseline_max_records: 64,
        catalog_baseline_max_bytes: 262144,
        frame_provider: FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [11; 32],
            key_prefix: "private/source-frame".into(),
            purpose_mask: 15,
        },
        catalog_config_provider: CatalogConfigProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [12; 32],
            key_prefix: "private/catalog-config".into(),
        },
        native_release_signer_sha256: operator_pin,
        frame_provider_signer_sha256: operator_pin,
        bootstrap_authority_signer_sha256: operator_pin,
        catalog_config_signer_sha256: operator_pin,
        initial_authority: InitialSourceAuthority {
            exact_manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [14; 32],
                object_key: "private/import/fixture/source.pb".into(),
                version_id: "fixture-v1".into(),
                size_bytes: 1,
                content_sha256: roster_hash,
            },
            semantic_roster_sha256: roster_hash,
            origin_authority_sha256: [15; 32],
            records: roster_records,
            bytes: roster_bytes,
            authorization_revision: 1,
            max_key_bytes: max_key as u64,
            max_value_bytes: max_value as u64,
            reference_records: 16,
            reference_bytes: 65536,
            pages: 1,
        },
    };
    (policy, source_rows)
}

fn catalog_intent_digest(
    root_route: &MetaScopeRoute,
    target_route: &MetaScopeRoute,
    operation_id: &[u8],
    deadline: InstantValue,
    qualification: &InstallCatalogConfigQualification,
    now: InstantValue,
) -> [u8; 32] {
    let transport = meta_protocol::source_transport_model::SourceTransportActor {
        certificate_sha256: [1; 32],
        enrollment_revision: 1,
        enrollment_sha256: [2; 32],
        permanent_process_sha256: [3; 32],
        root_route: root_route.clone(),
        registry_route: root_route.clone(),
    };
    let command = meta_protocol::source_publication_model::SourceAuthorityCommand {
        transport_actor: transport,
        route: target_route.clone(),
        operation_id: operation_id.to_vec(),
        absolute_deadline: deadline,
        intent: meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(qualification.clone()),
        intent_sha256: [0; 32],
        observed_at: now,
        activation_version: 1,
        archive_evidence: None,
    };
    command.digest().unwrap()
}

fn inventory() -> Vec<u8> {
    let hex = include_str!("../../meta-raft/src/state_machine/worker_state_native_qualification/fixture_inventory.hex").trim();
    hex.as_bytes().chunks_exact(2).map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()).collect()
}

fn worker_registration(identity: &WorkerIdentity) -> WorkerRegistration {
    WorkerRegistration {
        identity: identity.clone(),
        host: "worker.example".into(),
        http_port: 8090,
        transport_port: 8091,
        protocol_version: 2,
        rack_id: None,
        data_locality: vec![],
        result_port: 0,
        capability_inventory: inventory(),
        copy_tls_port: 0,
        shuffle: None,
        cdc_ingest_supported: false,
        stage: None,
    }
}

fn wire_registration(identity: &WorkerIdentity) -> wire::WorkerRegistration {
    wire::WorkerRegistration {
        identity: Some(wire::WorkerProcessIdentity {
            worker_id: identity.worker_id.clone(),
            admission_domain_id: identity.admission_domain_id.clone(),
            incarnation_id: identity.incarnation_id.clone(),
        }),
        host: "worker.example".into(),
        http_port: Some(8090),
        transport_port: Some(8091),
        result_port: Some(0),
        copy_tls_port: Some(0),
        protocol_version: Some(2),
        rack_id: None,
        data_locality: vec![],
        capability_inventory: inventory(),
        shuffle: None,
        cdc_ingest_supported: Some(false),
        stage: None,
    }
}

fn wire_worker_fence(f: &WorkerFence) -> wire::WorkerProcessFence {
    wire::WorkerProcessFence {
        identity: Some(wire::WorkerProcessIdentity {
            worker_id: f.identity.worker_id.clone(),
            admission_domain_id: f.identity.admission_domain_id.clone(),
            incarnation_id: f.identity.incarnation_id.clone(),
        }),
        generation: Some(f.generation),
        fencing_token: Some(f.token),
    }
}

fn member_fence(member: &wire::WorkerMemberApplied) -> WorkerFence {
    let fence = member.lease.as_ref().expect("lease").fence.as_ref().expect("fence");
    let identity = fence.identity.as_ref().expect("identity");
    WorkerFence {
        identity: WorkerIdentity {
            worker_id: identity.worker_id.clone(),
            admission_domain_id: identity.admission_domain_id.clone(),
            incarnation_id: identity.incarnation_id.clone(),
        },
        generation: fence.generation.unwrap(),
        token: fence.fencing_token.unwrap(),
    }
}

fn worker_member(receipt: &wire::WorkerMutationReceipt) -> &wire::WorkerMemberApplied {
    match &receipt.outcome {
        Some(wire::worker_mutation_receipt::Outcome::Member(m)) => m,
        other => panic!("expected worker member receipt, got {other:?}"),
    }
}

fn worker_rejected(receipt: &wire::WorkerMutationReceipt) -> i32 {
    match &receipt.outcome {
        Some(wire::worker_mutation_receipt::Outcome::Rejected(r)) => r.reason,
        other => panic!("expected worker rejection receipt, got {other:?}"),
    }
}

async fn worker_mutate(
    client: &mut WorkerClient,
    registration_method: bool,
    route: &MetaScopeRoute,
    operation_id: &[u8],
    identity: &WorkerIdentity,
    action: WorkerAction,
    absolute_deadline: InstantValue,
) -> wire::WorkerMutationReceipt {
    let intent = WorkerIntent {
        scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
        operation_id: operation_id.to_vec(),
        identity: identity.clone(),
        action: action.clone(),
        absolute_deadline,
    };
    let digest = intent.digest().unwrap();
    use wire::worker_mutation_request::Action as A;
    let wire_action = match action {
        WorkerAction::Register { mode, expected, registration, lease_millis } => match mode {
            RegisterMode::Initial => A::Register(wire::RegisterWorker {
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
            RegisterMode::Refresh => A::Refresh(wire::RefreshWorker {
                expected: expected.as_ref().map(wire_worker_fence),
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
            RegisterMode::Replace => A::Replace(wire::ReplaceWorker {
                expected_predecessor: expected.as_ref().map(wire_worker_fence),
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
        },
        WorkerAction::Renew { expected, lease_millis } => A::Renew(wire::RenewWorker {
            expected: Some(wire_worker_fence(&expected)),
            lease_millis: Some(lease_millis),
        }),
        WorkerAction::MarkReady { expected, registration_revision, registration_record_sha256 } => {
            A::MarkReady(wire::MarkWorkerReady {
                expected: Some(wire_worker_fence(&expected)),
                registration_revision: Some(registration_revision),
                registration_record_sha256: registration_record_sha256.to_vec(),
            })
        }
        WorkerAction::BeginDrain { expected } => A::BeginDrain(wire::BeginWorkerDrain {
            expected: Some(wire_worker_fence(&expected)),
        }),
        WorkerAction::Unregister { expected } => A::Unregister(wire::UnregisterWorker {
            expected: Some(wire_worker_fence(&expected)),
        }),
    };
    let request = wire::WorkerMutationRequest {
        route: Some(wire_route(route)),
        operation_id: operation_id.to_vec(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(absolute_deadline)),
        action: Some(wire_action),
    };
    let response = if registration_method {
        client.mutate_worker_registration(request).await
    } else {
        client.mutate_worker(request).await
    }.unwrap().into_inner();
    match response.result {
        Some(wire::worker_mutation_response::Result::Receipt(receipt)) => receipt,
        Some(wire::worker_mutation_response::Result::Unavailable(u)) => panic!("worker mutation unavailable: {u:?}"),
        None => panic!("worker mutation response missing"),
    }
}

fn wire_fence(f: &CoordinatorFence) -> wire::CoordinatorProcessFence {
    wire::CoordinatorProcessFence {
        identity: Some(wire::CoordinatorProcessIdentity {
            coordinator_id: f.identity.coordinator_id.clone(),
            incarnation: f.identity.incarnation.clone(),
        }),
        generation: Some(f.generation),
        token: Some(f.token),
    }
}

fn fence_from_wire(f: &wire::CoordinatorProcessFence) -> CoordinatorFence {
    let identity = f.identity.as_ref().unwrap();
    CoordinatorFence {
        identity: CoordinatorIdentity {
            coordinator_id: identity.coordinator_id.clone(),
            incarnation: identity.incarnation.clone(),
        },
        generation: f.generation.unwrap(),
        token: f.token.unwrap(),
    }
}

fn coord_request(
    route: &MetaScopeRoute,
    certificate_sha256: [u8; 32],
    enrollment_revision: u64,
    operation_id: &[u8],
    deadline: InstantValue,
    action: CoordinatorMembershipAction,
    wire_action: wire::coordinator_membership_mutation_request::Action,
) -> wire::CoordinatorMembershipMutationRequest {
    let intent = CoordinatorMembershipIntent {
        operation_id: operation_id.to_vec(),
        certificate_sha256,
        enrollment_revision,
        absolute_deadline: deadline,
        action,
    };
    let digest = intent.digest().unwrap();
    wire::CoordinatorMembershipMutationRequest {
        route: Some(wire_route(route)),
        operation_id: operation_id.to_vec(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(deadline)),
        original_certificate_sha256: certificate_sha256.to_vec(),
        original_enrollment_revision: Some(enrollment_revision),
        action: Some(wire_action),
    }
}

async fn coord_mutate(
    client: &mut CoordClient,
    route: &MetaScopeRoute,
    certificate_sha256: [u8; 32],
    enrollment_revision: u64,
    operation_id: &[u8],
    deadline: InstantValue,
    action: CoordinatorMembershipAction,
    wire_action: wire::coordinator_membership_mutation_request::Action,
) -> wire::CoordinatorMembershipMutationResponse {
    let request = coord_request(route, certificate_sha256, enrollment_revision, operation_id, deadline, action, wire_action);
    client.mutate_coordinator_membership(request).await.unwrap().into_inner()
}

fn coord_receipt(response: wire::CoordinatorMembershipMutationResponse) -> wire::CoordinatorMembershipReceipt {
    match response.result {
        Some(wire::coordinator_membership_mutation_response::Result::Receipt(r)) => r,
        other => panic!("expected coordinator membership receipt, got {other:?}"),
    }
}

fn coord_rejected(response: wire::CoordinatorMembershipMutationResponse) -> i32 {
    match response.result {
        Some(wire::coordinator_membership_mutation_response::Result::Rejected(o)) => o.reason,
        other => panic!("expected coordinator membership rejection, got {other:?}"),
    }
}

fn coord_register(
    registration: CoordinatorRegistration,
    expected: Option<CoordinatorFence>,
    lease_millis: i64,
) -> (CoordinatorMembershipAction, wire::coordinator_membership_mutation_request::Action) {
    let wire_registration = wire::CoordinatorRegistration {
        identity: Some(wire::CoordinatorProcessIdentity {
            coordinator_id: registration.identity.coordinator_id.clone(),
            incarnation: registration.identity.incarnation.clone(),
        }),
        host: registration.host.clone(),
        http_port: Some(u32::from(registration.http_port)),
        capabilities: registration.capabilities.clone(),
    };
    (
        CoordinatorMembershipAction::Register {
            registration,
            expected: expected.clone(),
            lease_millis,
        },
        wire::coordinator_membership_mutation_request::Action::Register(wire::CoordinatorRegister {
            registration: Some(wire_registration),
            expected: expected.as_ref().map(wire_fence),
            lease_millis: Some(lease_millis),
        }),
    )
}

fn coord_renew(
    expected: CoordinatorFence,
    lease_millis: i64,
) -> (CoordinatorMembershipAction, wire::coordinator_membership_mutation_request::Action) {
    (
        CoordinatorMembershipAction::Renew { expected: expected.clone(), lease_millis },
        wire::coordinator_membership_mutation_request::Action::Renew(wire::CoordinatorRenew {
            expected: Some(wire_fence(&expected)),
            lease_millis: Some(lease_millis),
        }),
    )
}

fn coord_mark_ready(
    expected: CoordinatorFence,
    baseline: CoordinatorCacheBaseline,
    baseline_wire: wire::CoordinatorCatalogBaseline,
    completed_seal: Vec<u8>,
) -> (CoordinatorMembershipAction, wire::coordinator_membership_mutation_request::Action) {
    (
        CoordinatorMembershipAction::MarkReady { expected: expected.clone(), baseline },
        wire::coordinator_membership_mutation_request::Action::MarkReady(wire::CoordinatorMarkReady {
            expected: Some(wire_fence(&expected)),
            baseline: Some(baseline_wire),
            completed_seal,
        }),
    )
}

fn baseline_from_wire(baseline: &wire::CoordinatorCatalogBaseline) -> CoordinatorCacheBaseline {
    CoordinatorCacheBaseline {
        catalog_route: from_wire_route(baseline.catalog_route.as_ref().expect("catalog route")),
        applied: from_wire_log(baseline.applied.as_ref().expect("applied")),
        generation: baseline.generation.unwrap(),
        activation_version: baseline.activation_version.unwrap(),
        newest: baseline.newest.as_ref().map(|p| WatchPosition {
            sequence: p.sequence.unwrap(),
            log: from_wire_log(p.producing_log.as_ref().expect("watch log")),
        }),
        registration_revision: baseline.registration_revision.unwrap(),
        registration_sha256: baseline.registration_sha256.clone().try_into().expect("registration sha"),
        catalog_count: baseline.catalog_count.unwrap(),
        catalog_roster_sha256: baseline.catalog_roster_sha256.clone().try_into().expect("catalog roster sha"),
    }
}

fn live_window_manifest(key: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [0x41; 32],
        object_key: key.into(),
        version_id: "live-v1".into(),
        size_bytes: 64,
        content_sha256: [0x42; 32],
    }
}

fn live_owner_fence(anchor: &wire::CurrentExecutionAnchor) -> TaskWindowOwnerFence {
    TaskWindowOwnerFence {
        execution_id: anchor.execution_id.clone(),
        owner_id: anchor.owner_id.clone(),
        owner_incarnation: anchor.owner_incarnation.clone(),
        fencing_token: anchor.fencing_token.expect("live anchor fencing token"),
    }
}

fn wire_window_owner_fence(value: &TaskWindowOwnerFence) -> wire::TaskWindowOwnerFence {
    wire::TaskWindowOwnerFence {
        execution_id: value.execution_id.clone(),
        owner_id: value.owner_id.clone(),
        owner_incarnation: value.owner_incarnation.clone(),
        fencing_token: Some(value.fencing_token),
    }
}

fn wire_window_scope_fence(value: &TaskWindowScopeFence) -> wire::TaskWindowScopeFence {
    wire::TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation.clone(),
        group_id: value.group_id.clone(),
        scope_id: value.scope_id.clone(),
        owner_epoch: Some(value.owner_epoch),
        authority_epoch: Some(value.authority_epoch),
    }
}

fn wire_interval(start: u32, end: u32) -> wire::TaskWindowInterval {
    wire::TaskWindowInterval { start: Some(start), end: Some(end) }
}

fn live_request(slot: u32) -> [u8; 32] { [0x20 + slot as u8; 32] }
fn live_attempt_id(slot: u32) -> [u8; 16] { [0x40 + slot as u8; 16] }

fn live_open_action(
    route: &MetaScopeRoute,
    owner_fence: &TaskWindowOwnerFence,
    expected_slots: u32,
    slot_count: u32,
    reserved_credits: u64,
    expires_at: InstantValue,
) -> TaskWindowAction {
    TaskWindowAction::Open {
        owner_fence: owner_fence.clone(),
        scope_fence: TaskWindowScopeFence::from_route(route).unwrap(),
        reserved_credits,
        slot_count,
        plan_roster_sha256: [1; 32],
        participant_set_sha256: [2; 32],
        roster_manifest: live_window_manifest("task-window/live-roster"),
        expected_slots,
        expires_at,
    }
}

fn live_reserve_action(
    owner_fence: &TaskWindowOwnerFence,
    slot: u32,
    sink: TaskWindowSinkContract,
    attempt_id: [u8; 16],
    credit_cost: u64,
) -> TaskWindowAction {
    TaskWindowAction::Reserve {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        task_id: format!("task-{slot}"),
        sink,
        roster_entry_sha256: [3 + slot as u8; 32],
        credit_cost,
        attempt_id,
    }
}

fn live_dispatch_action(
    owner_fence: &TaskWindowOwnerFence,
    slot: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
) -> TaskWindowAction {
    TaskWindowAction::Dispatch {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        worker_incarnation_sha256: [0x30 + slot as u8; 32],
        task_id: format!("task-{slot}"),
        plan_roster_sha256: [1; 32],
        request_checksum: live_request(slot),
    }
}

#[allow(clippy::too_many_arguments)]
fn live_complete_action(
    identity: &TaskWindowIdentity,
    owner_fence: &TaskWindowOwnerFence,
    slot: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
    outcome: TaskWindowOutcome,
    coverage: Vec<wire::TaskWindowInterval>,
    drain: TaskWindowDrainState,
    winning: Option<u32>,
    output: Option<ImmutableObjectRef>,
) -> TaskWindowAction {
    let intervals: Vec<meta_protocol::task_window_model::TaskWindowInterval> = coverage
        .iter()
        .map(|value| meta_protocol::task_window_model::TaskWindowInterval {
            start: value.start.unwrap(),
            end: value.end.unwrap(),
        })
        .collect();
    let bits = TaskWindowCoverage::from_intervals(&intervals).unwrap();
    let terminal = TaskWindowAttemptTerminal {
        outcome,
        drain_state: drain,
        winning_attempt_number: winning,
        coverage: bits,
        output_manifest: output.clone(),
        report_sha256: [0x55; 32],
    };
    let report = completion_report_digest(
        identity, slot, attempt_number, attempt_id, live_request(slot), &format!("task-{slot}"), &terminal,
    ).unwrap();
    TaskWindowAction::Complete {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        request_checksum: live_request(slot),
        outcome,
        coverage: intervals,
        drain_state: drain,
        winning_attempt_number: winning,
        output_manifest: output,
        report_sha256: report,
    }
}

fn live_window_action(action: &TaskWindowAction) -> wire::task_window_mutation_request::Action {
    use wire::task_window_mutation_request::Action as A;
    match action {
        TaskWindowAction::Open {
            owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
            participant_set_sha256, roster_manifest, expected_slots, expires_at,
        } => A::Open(wire::TaskWindowOpenAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            scope_fence: Some(wire_window_scope_fence(scope_fence)),
            reserved_credits: Some(*reserved_credits),
            slot_count: Some(*slot_count),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            participant_set_sha256: participant_set_sha256.to_vec(),
            canonical_roster_manifest_ref: manifest_ref_canonical_bytes(roster_manifest).unwrap(),
            expected_slots: Some(*expected_slots),
            expires_at: Some(wire_time(*expires_at)),
        }),
        TaskWindowAction::Reserve {
            owner_fence, slot_index, task_id, sink, roster_entry_sha256, credit_cost, attempt_id,
        } => A::Reserve(wire::TaskWindowReserveAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            task_id: task_id.clone(),
            sink: *sink as i32,
            roster_entry_sha256: roster_entry_sha256.to_vec(),
            credit_cost: Some(*credit_cost),
            attempt_id: attempt_id.to_vec(),
        }),
        TaskWindowAction::Dispatch {
            owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
            task_id, plan_roster_sha256, request_checksum,
        } => A::Dispatch(wire::TaskWindowDispatchAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            worker_incarnation_sha256: worker_incarnation_sha256.to_vec(),
            task_id: task_id.clone(),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            request_checksum: request_checksum.to_vec(),
        }),
        TaskWindowAction::Complete {
            owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
            coverage, drain_state, winning_attempt_number, output_manifest, report_sha256,
        } => A::Complete(wire::TaskWindowCompleteAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            outcome: *outcome as i32,
            coverage: coverage.iter().map(|interval| wire_interval(interval.start, interval.end)).collect(),
            drain_state: *drain_state as i32,
            winning_attempt_number: *winning_attempt_number,
            canonical_output_manifest_ref: output_manifest
                .as_ref()
                .map(|manifest| manifest_ref_canonical_bytes(manifest).unwrap())
                .unwrap_or_default(),
            report_sha256: report_sha256.to_vec(),
        }),
        TaskWindowAction::Cancel {
            owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
            cancel_window, proven_drain, drain_proof_sha256,
        } => A::Cancel(wire::TaskWindowCancelAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            cancel_window: Some(*cancel_window),
            proven_drain: Some(*proven_drain),
            drain_proof_sha256: drain_proof_sha256.map(|value| value.to_vec()).unwrap_or_default(),
        }),
        TaskWindowAction::Replace {
            owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
            new_attempt_number, new_attempt_id, credit_cost,
        } => A::Replace(wire::TaskWindowReplaceAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            superseded_attempt_number: Some(*superseded_attempt_number),
            superseded_attempt_id: superseded_attempt_id.to_vec(),
            new_attempt_number: Some(*new_attempt_number),
            new_attempt_id: new_attempt_id.to_vec(),
            credit_cost: Some(*credit_cost),
        }),
    }
}

fn live_window_request_with_digest(
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
    intent_sha256: Vec<u8>,
) -> wire::TaskWindowMutationRequest {
    wire::TaskWindowMutationRequest {
        route: Some(wire_route(route)),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.identity.execution_id.clone(),
        window_id: intent.identity.window_id.clone(),
        window_attempt_number: Some(intent.identity.attempt_number),
        owner: Some(wire_fence(&intent.owner)),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256,
        action: Some(live_window_action(&intent.action)),
    }
}

fn live_window_request(route: &MetaScopeRoute, intent: &TaskWindowIntent) -> wire::TaskWindowMutationRequest {
    live_window_request_with_digest(route, intent, intent.digest().unwrap().to_vec())
}

async fn live_window_mutate(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
) -> Result<wire::TaskWindowMutationReceipt, i32> {
    let reply = client.mutate_task_window(live_window_request(route, intent)).await.expect("live TaskWindow RPC").into_inner();
    match reply.result {
        Some(wire::task_window_mutation_response::Result::Receipt(receipt)) => Ok(receipt),
        Some(wire::task_window_mutation_response::Result::Unavailable(unavailable)) => Err(unavailable.reason),
        other => panic!("live TaskWindow mutation result differs: {other:?}"),
    }
}

async fn live_window_read(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    identity: &TaskWindowIdentity,
    deadline: InstantValue,
) -> Result<wire::TaskWindowObservation, i32> {
    let reply = client.read_task_window(wire::ReadTaskWindowRequest {
        route: Some(wire_route(route)),
        execution_id: identity.execution_id.clone(),
        window_id: identity.window_id.clone(),
        window_attempt_number: Some(identity.attempt_number),
        absolute_deadline: Some(wire_time(deadline)),
    }).await.expect("live TaskWindow read RPC").into_inner();
    match reply.result {
        Some(wire::read_task_window_response::Result::Observation(observation)) => Ok(observation),
        Some(wire::read_task_window_response::Result::Unavailable(unavailable)) => Err(unavailable.reason),
        other => panic!("live TaskWindow read result differs: {other:?}"),
    }
}

fn execution_owner_request(route: &MetaScopeRoute, intent: &ExecutionOwnerIntent) -> wire::ExecutionOwnerMutationRequest {
    use wire::execution_owner_mutation_request::Action as A;
    let action = match &intent.action {
        ExecutionAction::AcquireFresh { lease_millis } => A::AcquireFresh(wire::ExecutionAcquireFresh { lease_millis: Some(*lease_millis) }),
        ExecutionAction::YieldOwned => A::YieldOwned(wire::ExecutionYieldOwned {}),
        ExecutionAction::ReplaceExpired { old, lease_millis } => A::ReplaceExpired(wire::ExecutionReplaceExpired {
            expected: Some(wire::ExecutionExpectedOwner {
                owner_id: old.owner_id.clone(),
                owner_incarnation: old.owner_incarnation.clone(),
                fencing_token: Some(old.token),
                version: Some(old.version),
            }),
            lease_millis: Some(*lease_millis),
        }),
        _ => panic!("unsupported execution owner action in budget qualification"),
    };
    wire::ExecutionOwnerMutationRequest {
        route: Some(wire_route(route)),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.execution_id.clone(),
        owner: Some(wire_fence(&intent.owner)),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256: intent.digest().unwrap().to_vec(),
        action: Some(action),
    }
}

async fn execution_mutate(
    client: &mut ExecutionClient,
    route: &MetaScopeRoute,
    intent: &ExecutionOwnerIntent,
) -> Result<wire::ExecutionOwnerMutationReceipt, i32> {
    let reply = client.mutate_execution_owner(execution_owner_request(route, intent)).await
        .expect("live ExecutionOwner RPC").into_inner();
    match reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => Ok(receipt),
        Some(wire::execution_owner_mutation_response::Result::Rejected(rejected)) => Err(rejected.reason),
        Some(wire::execution_owner_mutation_response::Result::Unavailable(unavailable)) => Err(100 + unavailable.reason),
        None => panic!("ExecutionOwner response missing"),
    }
}

async fn execution_read_ownership(
    client: &mut ExecutionClient,
    route: &MetaScopeRoute,
    execution_id: &str,
    deadline: InstantValue,
) -> Result<Option<(wire::CurrentExecutionAnchor, i64)>, i32> {
    let reply = client.read_execution_ownership(wire::ReadExecutionOwnershipRequest {
        route: Some(wire_route(route)),
        execution_id: execution_id.into(),
        absolute_deadline: Some(wire_time(deadline)),
    }).await.expect("live ExecutionOwner read RPC").into_inner();
    match reply.result {
        Some(wire::read_execution_ownership_response::Result::Observation(observation)) => match observation.value {
            Some(wire::execution_ownership_observation::Value::Owner(owner)) => Ok(Some((
                owner.anchor.expect("current execution anchor"),
                owner.version.expect("current execution anchor version"),
            ))),
            Some(wire::execution_ownership_observation::Value::Missing(_)) => Ok(None),
            None => panic!("ExecutionOwner observation value missing"),
        },
        Some(wire::read_execution_ownership_response::Result::Unavailable(unavailable)) => Err(100 + unavailable.reason),
        None => panic!("ExecutionOwner read response missing"),
    }
}

async fn live_window_read_optional(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    identity: &TaskWindowIdentity,
    deadline: InstantValue,
) -> Result<Option<wire::TaskWindowObservation>, i32> {
    let reply = client.read_task_window(wire::ReadTaskWindowRequest {
        route: Some(wire_route(route)),
        execution_id: identity.execution_id.clone(),
        window_id: identity.window_id.clone(),
        window_attempt_number: Some(identity.attempt_number),
        absolute_deadline: Some(wire_time(deadline)),
    }).await.expect("live TaskWindow read RPC").into_inner();
    match reply.result {
        Some(wire::read_task_window_response::Result::Observation(observation)) => Ok(Some(observation)),
        Some(wire::read_task_window_response::Result::Absent(_)) => Ok(None),
        Some(wire::read_task_window_response::Result::Unavailable(unavailable)) => Err(unavailable.reason),
        None => panic!("TaskWindow read response missing"),
    }
}

async fn live_window_mutate_status(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
) -> Result<wire::TaskWindowMutationResponse, Status> {
    // Deliberately malformed intents cannot produce a canonical digest; the
    // server still decodes and rejects them through the same wire boundary.
    let digest = intent.digest().map(|value| value.to_vec()).unwrap_or_else(|_| vec![0; 32]);
    client.mutate_task_window(live_window_request_with_digest(route, intent, digest))
        .await.map(|response| response.into_inner())
}

#[test]
fn actual_three_voter_scope_budgets_and_runtime_admissions() {
    run_qualification(
        "meta-budget-admission-qualification",
        actual_three_voter_scope_budgets_and_runtime_admissions_inner,
    );
}

async fn actual_three_voter_scope_budgets_and_runtime_admissions_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-budget-admission-qual-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = pki::issue_cert(dir, "admin");
    let provider_leaf = pki::issue_cert(dir, "provider");
    let coord_a_leaf = pki::issue_cert(dir, "coord-a");
    let coord_b_leaf = pki::issue_cert(dir, "coord-b");
    let worker_a_leaf = pki::issue_cert(dir, "worker-a");
    let worker_b_leaf = pki::issue_cert(dir, "worker-b");
    let worker_c_leaf = pki::issue_cert(dir, "worker-c");
    let unlisted_leaf = pki::issue_cert(dir, "unlisted");
    let _ = unlisted_leaf;
    let operator_pub = pki::operator_key(dir);
    let operator_pin: [u8; 32] = Sha256::digest(operator_pub).into();
    let storage_names = ["node-0", "node-1", "node-2"];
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
            failure_domain: format!("zone-{node}"),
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
        verified.require_process(&root_descriptor.replica_nodes[node].placement, peer_leaves[node], &processes[node]).unwrap();
    }

    // Three real signed root runtimes with distinct durable RocksDB stores,
    // peer/user TLS leaves and process incarnations.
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
            let boot = start_bootstrap_root_node(dir_owned, node as u64, &storage_name, peer, user,
                provider_addr, provider_leaf, &process, RootStart::Fresh, verified, command, clock, crypto)
                .await.unwrap_or_else(|error| panic!("start root voter {node} failed: {error}"));
            (node, boot)
        });
    }
    let mut boots = Vec::with_capacity(3);
    while let Some(result) = starts.join_next().await {
        boots.push(result.unwrap());
    }
    let genesis_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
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
    let committed_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut all_committed = true;
        for (_, boot) in &boots {
            match boot.status().await.unwrap() {
                meta_raft::node::RootBootstrapStatus::Committed(_) => {}
                meta_raft::node::RootBootstrapStatus::Pending => all_committed = false,
            }
        }
        if all_committed { break; }
        assert!(tokio::time::Instant::now() < committed_deadline, "all three root voters did not commit Genesis");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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
            let boot = start_bootstrap_root_node(dir_owned, node as u64, &storage_name, peer, user,
                provider_addr, provider_leaf, &process, RootStart::ResumePending, verified, command, clock, crypto)
                .await.unwrap();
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
            boot.await_initial_ready(Duration::from_secs(60)).await.unwrap();
            let host = boot.into_committed().await.unwrap();
            (node, host)
        });
    }
    let mut hosts: Vec<Option<runtime::RunningHost>> = (0..3).map(|_| None).collect();
    while let Some(result) = ready_tasks.join_next().await {
        let (node, host) = result.unwrap();
        hosts[node] = Some(host);
    }
    let mut groups: Vec<Option<Arc<meta_raft::node::RunningGroup>>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        groups[node] = hosts[node].as_ref().unwrap().group(ROOT_GROUP);
        assert!(groups[node].is_some(), "signed root voter {node} owner absent");
    }
    let first_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    let mut servings: Vec<Option<runtime::RunningUserHost>> = (0..3).map(|_| None).collect();
    for node in 0..3usize {
        let host = hosts[node].take().unwrap();
        let cfg = root_config_node(dir, node as u64, &storage_names[node], peer_addrs[node],
            user_addrs[node], provider_addr, provider_leaf).validate().unwrap().take_user_listener().unwrap();
        servings[node] = Some(host.start_user_listener(ROOT_GROUP, cfg, clock.clone(), crypto.clone()).await.unwrap());
    }

    let (provider, provider_stop, provider_task) = start_provider(
        dir.clone(), user_addrs[first_leader], provider_addr, provider_leaf, admin_leaf, advancing.clone(),
    ).await;
    // Election may settle on a different voter once all three user listeners
    // are live; bind the provider reverse authority and admin channel to the
    // actual current leader rather than the pre-listener election sample.
    let current_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[current_leader]);
    let admin_channel = channel(dir, user_addrs[current_leader], "admin").await;
    let mut admin = RecoveryControl::new(admin_channel.clone());
    let (root_route, admin_rev) = find_root_route_and_admin(&mut admin, &advancing, admin_leaf).await;
    enroll_actor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, provider_leaf, 5,
        "backup-provider", "provider-inc", None, vec![ROOT_DIRECTORY_SCOPE.to_vec()], b"enroll-provider").await;
    let anchor = acquire_root_anchor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev).await;
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let root_role_sha = issue_root_role(&mut admin, &advancing, &root_route, &anchor, authority_expiry).await;
    for node in 0..3u64 {
        let grant = issue_root_grant(&mut admin, &advancing, &root_route, &anchor, root_role_sha, node, authority_expiry).await;
        assert_ne!(grant, [0; 32], "empty root voter {node} grant");
    }
    recover_once(servings[current_leader].as_ref().unwrap(), clock.clone(), "initial-root").await;
    assert!(provider.put_calls.load(Ordering::Acquire) >= 2, "root backup provider PUT protocol was not exercised");
    assert!(provider.reverse_reads.load(Ordering::Acquire) > 0, "root backup reverse authority was not exercised");

    // ---- Create source publication scope and seed the exact empty catalog
    // baseline required for Coordinator MarkReady. ----
    let (source_policy, source_rows) = source_policy_fixture(operator_pin);
    let source_policy_sha = source_policy.commitment().unwrap();
    let (source_route, source_pending) = provision_scope(
        &mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(&source_policy)),
        "archive/source", [21; 32], b"provision-source",
    ).await.expect("provision source scope");
    let mut source_admin = wire::source_bootstrap_service_client::SourceBootstrapServiceClient::new(admin_channel.clone());
    let catalog_body = role_acceptance_body(
        "META_CATALOG_CONFIG_PROVIDER",
        &format!("META_CATALOG_CONFIG_V17:{}", hex(&source_policy.catalog_config_provider.commitment().unwrap())),
    );
    let catalog_sig = pki::sign_operator(dir, &catalog_body);
    let qualification = InstallCatalogConfigQualification {
        scope_policy_sha256: source_policy_sha,
        administrator_certificate_sha256: admin_leaf,
        administrator_enrollment_revision: admin_rev,
        evidence: SignedOriginalReleaseRole {
            signer_key: operator_pub,
            body: catalog_body.clone(),
            signature: catalog_sig.clone().try_into().unwrap(),
        },
    };
    let cat_op = b"catalog-config-qualification".to_vec();
    let cat_deadline = shift(clock.now().unwrap(), 30);
    let cat_digest = catalog_intent_digest(&root_route, &source_pending.route, &cat_op, cat_deadline, &qualification, clock.now().unwrap());
    let cat_reply = source_admin.install_catalog_config_qualification(wire::InstallCatalogConfigQualificationRequest {
        root_route: Some(wire_route(&root_route)),
        target_route: Some(wire_route(&source_pending.route)),
        operation_id: cat_op,
        original_admin_certificate_sha256: admin_leaf.to_vec(),
        original_admin_enrollment_revision: Some(admin_rev),
        absolute_deadline: Some(wire_time(cat_deadline)),
        intent_sha256: cat_digest.to_vec(),
        scope_policy_sha256: source_policy_sha.to_vec(),
        signer_public_key: operator_pub.to_vec(),
        canonical_original_acceptance: catalog_body,
        detached_signature: catalog_sig.to_vec(),
    }).await.unwrap().into_inner();
    match cat_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::CatalogQualification(q)) => {
                assert_eq!(q.policy_sha256, source_policy_sha.to_vec());
            }
            other => panic!("catalog qualification outcome differs: {other:?}"),
        },
        other => panic!("catalog qualification failed: {other:?}"),
    }
    let mut page = SourceBootstrapImportPage {
        pending: source_pending.clone(),
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        ordinal: 0,
        rows: source_rows,
        signer_key: operator_pub,
        signature: [0; 64],
    };
    let page_body = page.canonical_signed_body().unwrap();
    page.signature = pki::sign_operator(dir, &page_body).try_into().unwrap();
    let page_bytes = page.encode().unwrap();
    let page_deadline = shift(clock.now().unwrap(), 30);
    let page_intent = meta_protocol::source_bootstrap_command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: page_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::ImportPage(page.clone()),
    };
    let page_digest = page_intent.digest().unwrap();
    let page_reply = source_admin.mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
        root_route: Some(wire_route(&root_route)),
        target_route: Some(wire_route(&source_pending.route)),
        original_admin_certificate_sha256: admin_leaf.to_vec(),
        original_admin_enrollment_revision: Some(admin_rev),
        absolute_deadline: Some(wire_time(page_deadline)),
        intent_sha256: page_digest.to_vec(),
        action: Some(wire::source_bootstrap_mutation_request::Action::ImportPage(
            wire::SourceBootstrapImport { signed_canonical_page: page_bytes },
        )),
    }).await.unwrap().into_inner();
    match page_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Page(_)) => {}
            other => panic!("source page outcome differs: {other:?}"),
        },
        other => panic!("source page import failed: {other:?}"),
    }
    let mut evidence = SourceBootstrapEvidence {
        pending: source_pending.clone(),
        observed_cut: source_pending.created,
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        signer_key: operator_pub,
        signature: [0; 64],
    };
    let evidence_body = evidence.canonical_signed_body().unwrap();
    evidence.signature = pki::sign_operator(dir, &evidence_body).try_into().unwrap();
    let evidence_bytes = evidence.encode().unwrap();
    let complete_deadline = shift(clock.now().unwrap(), 30);
    let complete_intent = meta_protocol::source_bootstrap_command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: complete_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::VerifyComplete(evidence),
    };
    let complete_digest = complete_intent.digest().unwrap();
    let complete_reply = source_admin.mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
        root_route: Some(wire_route(&root_route)),
        target_route: Some(wire_route(&source_pending.route)),
        original_admin_certificate_sha256: admin_leaf.to_vec(),
        original_admin_enrollment_revision: Some(admin_rev),
        absolute_deadline: Some(wire_time(complete_deadline)),
        intent_sha256: complete_digest.to_vec(),
        action: Some(wire::source_bootstrap_mutation_request::Action::VerifyComplete(
            wire::SourceBootstrapComplete { signed_canonical_evidence: evidence_bytes },
        )),
    }).await.unwrap().into_inner();
    match complete_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Complete(_)) => {}
            other => panic!("source complete outcome differs: {other:?}"),
        },
        other => panic!("source completion failed: {other:?}"),
    }
    let mut active_nonroot = Vec::new();
    stage_scope_recovery(&mut admin, &advancing, &root_route, &anchor, &[source_pending.route.clone()], &source_pending, authority_expiry, 3).await;
    let recover_leader = recover_on_current_leader(&groups, &servings, &user_addrs, &provider, admin_leaf, clock.clone(), "source-scope").await;
    assert_eq!(recover_leader, first_leader, "root leader changed during source-scope setup");
    active_nonroot.push(source_route.clone());

    // Immutable budget creation semantics: exact replay returns the original
    // receipt; a different operation id for an existing scope conflicts.
    let replay = provision_scope_request(&mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(&source_policy)),
        "archive/source", [21; 32], b"provision-source").await.expect("exact scope replay");
    assert_eq!(from_wire_route(replay.provisioned_route.as_ref().unwrap()), source_route);
    let conflict = provision_scope_request(&mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(&source_policy)),
        "archive/source", [21; 32], b"provision-source-conflict").await;
    assert_eq!(conflict.expect_err("duplicate scope budget provision must conflict"), 5);

    // Bounded invalid scope budget is rejected before proposal; cluster health
    // is proven by the subsequent valid provisions below.
    let invalid_coordinator = provision_scope_request(&mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::Coordinator(wire::RootCoordinatorScopePolicy {
            max_lease_millis: Some(60_000), max_members: Some(0), max_retired: Some(1),
            max_credentials: Some(1), max_bytes: Some(1024 * 1024),
        }), "archive/coordinator-invalid", [29; 32], b"provision-coordinator-invalid").await;
    assert_eq!(invalid_coordinator.expect_err("invalid zero-member budget must be rejected"), 3);
    let impossible_execution = provision_scope_request(&mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::ExecutionOwner(wire::RootExecutionOwnerScopePolicy {
            max_anchors: Some(8), max_protections: Some(8), max_windows: Some(8),
            max_windows_per_execution: Some(2), max_bytes: Some(u64::MAX), max_lease_millis: Some(60_000),
            max_journal_records: Some(16), max_journal_bytes: Some(512 * 1024),
            journal_provider: Some(wire::RootQueryJournalProviderPolicy {
                provider: 1, provider_scope_sha256: vec![41; 32],
                exact_key_prefix: "fixture/query-journal".into(),
                signer_sha256: operator_pin.to_vec(), maximum_event_bytes: Some(65536),
            }),
            max_task_windows: Some(2), max_task_window_slots: Some(5), max_task_window_credits: Some(4),
        }), "archive/execution-impossible", [30; 32], b"provision-execution-impossible").await;
    assert_eq!(impossible_execution.expect_err("overflowing execution budget must reject capacity"), 6);
    // Root authority remains live and readable after the rejected requests.
    let health = admin.read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
        route: Some(wire_route(&root_route)),
        absolute_deadline: Some(wire_deadline(&advancing, 20)),
    }).await.unwrap().into_inner();
    assert!(matches!(health.result, Some(wire::read_root_recovery_actor_response::Result::Actor(_))));

    // ---- Worker scope budget: max two live member rows and one retired
    // tombstone, independent of Coordinator and ExecutionOwner budgets. ----
    let (worker_route, worker_pending) = provision_scope(
        &mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::Worker(wire::RootWorkerScopePolicy {
            max_lease_millis: Some(60_000), max_members: Some(2), max_retired_identities: Some(1),
            max_bytes: Some(4 * 1024 * 1024), max_watch_events: Some(128),
        }), "archive/worker", [22; 32], b"provision-worker",
    ).await.expect("provision worker scope");
    let mut routes = active_nonroot.clone();
    routes.push(worker_pending.route.clone());
    stage_scope_recovery(&mut admin, &advancing, &root_route, &anchor, &routes, &worker_pending, authority_expiry, 3).await;
    let recover_leader = recover_on_current_leader(&groups, &servings, &user_addrs, &provider, admin_leaf, clock.clone(), "worker-scope").await;
    assert_eq!(recover_leader, first_leader, "root leader changed during worker-scope setup");
    active_nonroot.push(worker_route.clone());

    // ---- Coordinator scope budget: one coordinator member row. ----
    let (coord_route, coord_pending) = provision_scope(
        &mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::Coordinator(wire::RootCoordinatorScopePolicy {
            max_lease_millis: Some(60_000), max_members: Some(1), max_retired: Some(1),
            max_credentials: Some(2), max_bytes: Some(4 * 1024 * 1024),
        }), "archive/coordinator", [23; 32], b"provision-coordinator",
    ).await.expect("provision coordinator scope");
    let mut routes = active_nonroot.clone();
    routes.push(coord_pending.route.clone());
    stage_scope_recovery(&mut admin, &advancing, &root_route, &anchor, &routes, &coord_pending, authority_expiry, 3).await;
    let recover_leader = recover_on_current_leader(&groups, &servings, &user_addrs, &provider, admin_leaf, clock.clone(), "coordinator-scope").await;
    assert_eq!(recover_leader, first_leader, "root leader changed during coordinator-scope setup");
    active_nonroot.push(coord_route.clone());

    // ---- Execution owner scope budget with all bounded runtime admission
    // dimensions. ----
    let execution_budget = meta_protocol::execution_owner_model::ExecutionOwnerBudget {
        max_anchors: 3,
        max_protections: 3,
        max_windows: 8,
        max_windows_per_execution: 2,
        max_bytes: 4 * 1024 * 1024,
        max_lease_millis: 60_000,
        anchors: 0,
        protections: 0,
        windows: 0,
        bytes: 0,
        max_journal_records: 16,
        max_journal_bytes: 512 * 1024,
        max_journal_event_bytes: 65536,
        journal_records: 0,
        journal_bytes: 0,
        journal_reserved_bytes: 0,
        max_task_windows: 2,
        max_task_window_slots: 5,
        max_task_window_credits: 4,
        task_windows: 0,
        task_window_slots: 0,
        task_window_credits: 0,
    };
    let journal_policy = QueryJournalProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [41; 32],
        key_prefix: "fixture/query-journal".into(),
        signer_sha256: operator_pin,
        maximum_event_bytes: 65536,
    };
    let execution_spec = RootScopeSpec {
        policy: RegistryProvisionPolicy::ExecutionOwner {
            budget: execution_budget,
            journal_provider: journal_policy.clone(),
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
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [24; 32],
            key_prefix: "archive/execution".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60_000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let execution_policy_sha = execution_spec.commitment().unwrap();
    let (execution_route, execution_pending) = provision_scope(
        &mut admin, &root_route, admin_leaf, admin_rev, &advancing,
        wire::provision_root_scope::Policy::ExecutionOwner(wire::RootExecutionOwnerScopePolicy {
            max_anchors: Some(3),
            max_protections: Some(3),
            max_windows: Some(8),
            max_windows_per_execution: Some(2),
            max_bytes: Some(4 * 1024 * 1024),
            max_lease_millis: Some(60_000),
            max_journal_records: Some(16),
            max_journal_bytes: Some(512 * 1024),
            journal_provider: Some(wire::RootQueryJournalProviderPolicy {
                provider: 1,
                provider_scope_sha256: vec![41; 32],
                exact_key_prefix: "fixture/query-journal".into(),
                signer_sha256: operator_pin.to_vec(),
                maximum_event_bytes: Some(65536),
            }),
            max_task_windows: Some(2),
            max_task_window_slots: Some(5),
            max_task_window_credits: Some(4),
        }), "archive/execution", [24; 32], b"provision-execution",
    ).await.expect("provision execution scope");
    let journal_commitment = hex(&journal_policy.commitment().unwrap());
    let journal_body = role_acceptance_body(
        "META_QUERY_JOURNAL_PROVIDER",
        &format!("META_QUERY_JOURNAL_V17:{journal_commitment}"),
    );
    let journal_evidence = SignedOriginalReleaseRole {
        signer_key: operator_pub,
        signature: pki::sign_operator(dir, &journal_body).try_into().unwrap(),
        body: journal_body,
    };
    let qualify_deadline = shift(clock.now().unwrap(), 30);
    let qualify_intent = QueryJournalIntent::QualifyProvider {
        scope_policy_sha256: execution_policy_sha,
        created: execution_pending.created,
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        evidence: journal_evidence,
    };
    let qualify_digest = QueryJournalCommand::intent_digest(&qualify_intent, qualify_deadline).unwrap();
    let qualify_body = qualify_intent.encode_body().unwrap();
    let mut journal_admin = wire::query_journal_service_client::QueryJournalServiceClient::new(admin_channel.clone());
    let qualify_reply = journal_admin.mutate_query_journal(wire::QueryJournalMutationRequest {
        route: Some(wire_route(&execution_pending.route)),
        operation_id: qualify_intent.operation_id().unwrap(),
        absolute_deadline: Some(wire_time(qualify_deadline)),
        intent_sha256: qualify_digest.to_vec(),
        action: Some(wire::query_journal_mutation_request::Action::QualifyProvider(
            wire::JournalQualifyProviderIntent { canonical_original_body: qualify_body },
        )),
    }).await.unwrap().into_inner();
    match qualify_reply.result {
        Some(wire::query_journal_mutation_response::Result::Receipt(receipt)) => match receipt.outcome {
            Some(wire::query_journal_mutation_receipt::Outcome::Qualified(outcome)) => {
                assert_eq!(outcome.scope_policy_sha256, execution_policy_sha.to_vec());
            }
            other => panic!("journal provider qualification outcome differs: {other:?}"),
        },
        other => panic!("journal provider qualification failed: {other:?}"),
    }
    let mut routes = active_nonroot.clone();
    routes.push(execution_pending.route.clone());
    stage_scope_recovery(&mut admin, &advancing, &root_route, &anchor, &routes, &execution_pending, authority_expiry, 3).await;
    let recover_leader = recover_on_current_leader(&groups, &servings, &user_addrs, &provider, admin_leaf, clock.clone(), "execution-scope").await;
    assert_eq!(recover_leader, first_leader, "root leader changed during execution-scope setup");
    active_nonroot.push(execution_route.clone());
    assert_eq!(active_nonroot.len(), 4);

    // ---- Enroll root actors for two Coordinators and three Workers. ----
    let coord_scopes = vec![
        COORDINATOR_REGISTRY_SCOPE.to_vec(),
        EXECUTION_OWNER_SCOPE.to_vec(),
        SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        WORKER_REGISTRY_SCOPE.to_vec(),
    ];
    enroll_actor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, coord_a_leaf, 1,
        "coordinator-a", "inc-one", None, coord_scopes.clone(), b"enroll-coord-a").await;
    enroll_actor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, coord_b_leaf, 1,
        "coordinator-b", "inc-two", None, coord_scopes.clone(), b"enroll-coord-b").await;
    let domain = DOMAIN.to_string();
    let w_a = WorkerIdentity { worker_id: "worker-a".into(), admission_domain_id: domain.clone(), incarnation_id: "00000000-0000-0000-0000-000000000011".into() };
    let w_b = WorkerIdentity { worker_id: "worker-b".into(), admission_domain_id: domain.clone(), incarnation_id: "00000000-0000-0000-0000-000000000012".into() };
    let w_c = WorkerIdentity { worker_id: "worker-c".into(), admission_domain_id: domain.clone(), incarnation_id: "00000000-0000-0000-0000-000000000013".into() };
    enroll_actor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, worker_a_leaf, 2,
        "worker-a", &w_a.incarnation_id, Some(domain.clone()), vec![WORKER_REGISTRY_SCOPE.to_vec()], b"enroll-worker-a").await;
    enroll_actor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, worker_b_leaf, 2,
        "worker-b", &w_b.incarnation_id, Some(domain.clone()), vec![WORKER_REGISTRY_SCOPE.to_vec()], b"enroll-worker-b").await;
    enroll_actor(&mut admin, &advancing, &root_route, admin_leaf, admin_rev, worker_c_leaf, 2,
        "worker-c", &w_c.incarnation_id, Some(domain.clone()), vec![WORKER_REGISTRY_SCOPE.to_vec()], b"enroll-worker-c").await;

    let coord_a_channel = channel(dir, user_addrs[first_leader], "coord-a").await;
    let mut coord_a = CoordClient::new(coord_a_channel.clone());
    let mut coord_b = CoordClient::new(channel(dir, user_addrs[first_leader], "coord-b").await);
    let mut exec_client = ExecutionClient::new(coord_a_channel.clone());
    let mut task_client = TaskWindowClient::new(coord_a_channel.clone());
    let mut worker_a = WorkerClient::new(channel(dir, user_addrs[first_leader], "worker-a").await);
    let mut worker_b = WorkerClient::new(channel(dir, user_addrs[first_leader], "worker-b").await);
    let mut worker_c = WorkerClient::new(channel(dir, user_addrs[first_leader], "worker-c").await);
    let d30 = || shift(clock.now().unwrap(), 30);

    // Unenrolled certificate authorization denial on a live user listener.
    let mut unlisted_client = CoordClient::new(channel(dir, user_addrs[first_leader], "unlisted").await);
    let denied_enrollment = unlisted_client.read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
        route: Some(wire_route(&coord_route)),
        absolute_deadline: Some(wire_time(d30())),
    }).await.unwrap().into_inner();
    match denied_enrollment.result {
        Some(wire::read_coordinator_enrollment_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("unlisted TLS identity coordinator enrollment must be denied: {other:?}"),
    }

    async fn read_enrollment(client: &mut CoordClient, route: &MetaScopeRoute, deadline: InstantValue) -> wire::CurrentCoordinatorEnrollment {
        let reply = client.read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
            route: Some(wire_route(route)),
            absolute_deadline: Some(wire_time(deadline)),
        }).await.unwrap().into_inner();
        match reply.result {
            Some(wire::read_coordinator_enrollment_response::Result::Enrollment(e)) => e,
            other => panic!("coordinator enrollment read failed: {other:?}"),
        }
    }
    let coord_a_enrollment = read_enrollment(&mut coord_a, &coord_route, d30()).await;
    let coord_a_rev = coord_a_enrollment.enrollment_revision.unwrap();
    assert_eq!(coord_a_enrollment.certificate_sha256, coord_a_leaf.to_vec());
    let coord_b_enrollment = read_enrollment(&mut coord_b, &coord_route, d30()).await;
    let coord_b_rev = coord_b_enrollment.enrollment_revision.unwrap();
    let coord_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity { coordinator_id: "coordinator-a".into(), incarnation: "inc-one".into() },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord_reg.clone(), None, 60_000);
    let register_req = coord_request(&coord_route, coord_a_leaf, coord_a_rev, b"coord-register-a", d30(), action, wire_action);
    let register_reply = coord_a.mutate_coordinator_membership(register_req).await.unwrap().into_inner();
    let register_receipt = coord_receipt(register_reply);
    assert_eq!(register_receipt.lifecycle, 1);
    let fence1 = fence_from_wire(register_receipt.fence.as_ref().unwrap());
    let baseline_reply = coord_a.read_coordinator_catalog_baseline(wire::ReadCoordinatorCatalogBaselineRequest {
        registry_route: Some(wire_route(&coord_route)),
        expected: Some(wire_fence(&fence1)),
        absolute_deadline: Some(wire_time(d30())),
        max_page_records: Some(16),
        max_response_bytes: Some(1024 * 1024),
        start: Some(wire::read_coordinator_catalog_baseline_request::Start::Fresh(wire::StartWorkerList {})),
    }).await.unwrap().into_inner();
    let complete = match baseline_reply.result {
        Some(wire::read_coordinator_catalog_baseline_response::Result::Page(page)) => match page.continuation {
            Some(wire::coordinator_catalog_baseline_page::Continuation::Complete(c)) => c,
            other => panic!("catalog baseline did not complete: {other:?}"),
        },
        other => panic!("catalog baseline failed: {other:?}"),
    };
    let baseline_wire = complete.baseline.clone().expect("baseline");
    let baseline_rust = baseline_from_wire(&baseline_wire);
    let (action, wire_action) = coord_mark_ready(fence1.clone(), baseline_rust, baseline_wire, complete.completed_seal.clone());
    let ready_coord = coord_receipt(coord_mutate(&mut coord_a, &coord_route, coord_a_leaf, coord_a_rev,
        b"coord-ready-a", d30(), action, wire_action).await);
    assert_eq!(ready_coord.lifecycle, 2);

    // Stale coordinator fence renewal denial does not advance membership.
    let mut wrong_fence = fence1.clone();
    wrong_fence.token += 1;
    let (action, wire_action) = coord_renew(wrong_fence, 60_000);
    assert_eq!(coord_rejected(coord_mutate(&mut coord_a, &coord_route, coord_a_leaf, coord_a_rev,
        b"coord-renew-stale", d30(), action, wire_action).await), 6);

    // Worker scope budget: two successful member rows, third rejected by quota.
    let receipt_a = worker_mutate(&mut worker_a, true, &worker_route, b"worker-a-register", &w_a,
        WorkerAction::Register {
            mode: RegisterMode::Initial, expected: None, registration: worker_registration(&w_a), lease_millis: 60_000,
        }, d30()).await;
    let registered_a = worker_member(&receipt_a);
    assert_eq!(registered_a.lease.as_ref().unwrap().lifecycle, 1);
    let fence_a = member_fence(registered_a);
    let receipt_b = worker_mutate(&mut worker_b, true, &worker_route, b"worker-b-register", &w_b,
        WorkerAction::Register {
            mode: RegisterMode::Initial, expected: None, registration: worker_registration(&w_b), lease_millis: 60_000,
        }, d30()).await;
    let registered_b = worker_member(&receipt_b);
    assert_eq!(registered_b.lease.as_ref().unwrap().lifecycle, 1);
    let fence_b = member_fence(registered_b);
    let over_worker = worker_mutate(&mut worker_c, true, &worker_route, b"worker-c-register", &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial, expected: None, registration: worker_registration(&w_c), lease_millis: 60_000,
        }, d30()).await;
    assert_eq!(worker_rejected(&over_worker), wire::worker_mutation_rejected::Reason::Capacity as i32);

    // Stale Worker fence denial.
    let mut stale_worker_fence = fence_a.clone();
    stale_worker_fence.token += 1;
    let stale_renew = worker_mutate(&mut worker_a, false, &worker_route, b"worker-a-stale-renew", &w_a,
        WorkerAction::Renew { expected: stale_worker_fence, lease_millis: 60_000 }, d30()).await;
    assert_eq!(worker_rejected(&stale_renew), wire::worker_mutation_rejected::Reason::Fenced as i32);

    // Coordinator registration quota independent of the already-full Worker budget.
    let coord_b_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity { coordinator_id: "coordinator-b".into(), incarnation: "inc-two".into() },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord_b_reg, None, 60_000);
    let over_coordinator = coord_mutate(&mut coord_b, &coord_route, coord_b_leaf, coord_b_rev,
        b"coord-register-b", d30(), action, wire_action).await;
    assert_eq!(coord_rejected(over_coordinator), wire::coordinator_membership_outcome::Rejection::Capacity as i32);
    // Stale/invalid post-retire transitions remain typed rejections; valid
    // renew proves the exhausted Coordinator budget did not poison state.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_coord = coord_receipt(coord_mutate(&mut coord_a, &coord_route, coord_a_leaf, coord_a_rev,
        b"coord-renew-a", d30(), action, wire_action).await);
    assert_eq!(renewed_coord.lifecycle, 2);

    // Worker retirement tombstone quota: first unregister succeeds, second
    // exceeds max_retired_identities=1 and is rejected without mutation.
    let retired_a = worker_mutate(&mut worker_a, false, &worker_route, b"worker-a-unregister", &w_a,
        WorkerAction::Unregister { expected: fence_a.clone() }, d30()).await;
    assert_eq!(worker_member(&retired_a).lease.as_ref().unwrap().lifecycle, 4);
    let over_retired = worker_mutate(&mut worker_b, false, &worker_route, b"worker-b-unregister", &w_b,
        WorkerAction::Unregister { expected: fence_b.clone() }, d30()).await;
    assert_eq!(worker_rejected(&over_retired), wire::worker_mutation_rejected::Reason::Capacity as i32);

    // Cross-scope isolation: Worker exhaustion does not reduce Coordinator
    // receipt/member accounting; Coordinator exhaustion did not block Workers.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_again = coord_receipt(coord_mutate(&mut coord_a, &coord_route, coord_a_leaf, coord_a_rev,
        b"coord-renew-after-worker", d30(), action, wire_action).await);
    assert_eq!(renewed_again.lifecycle, 2);

    // ---- ExecutionOwner budget: anchors, exact replay/conflict, stale
    // authorization, bounded lease and out-of-quota rejection. ----
    let main_execution = "budget-exec-main";
    let acquire_main = ExecutionOwnerIntent {
        operation_id: b"anchor-main".to_vec(),
        execution_id: main_execution.into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh { lease_millis: 60_000 },
    };
    let main_receipt = execution_mutate(&mut exec_client, &execution_route, &acquire_main).await
        .expect("acquire main execution anchor");
    let main_anchor = match &main_receipt.outcome {
        Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
            ownership.anchor.clone().expect("main execution anchor")
        }
        other => panic!("main anchor outcome differs: {other:?}"),
    };
    let owner_fence = live_owner_fence(&main_anchor);
    assert_eq!(owner_fence.owner_id, "coordinator-a");
    let replay_receipt = execution_mutate(&mut exec_client, &execution_route, &acquire_main).await
        .expect("exact acquire replay");
    assert_eq!(replay_receipt, main_receipt);
    let mut conflicting = acquire_main.clone();
    conflicting.action = ExecutionAction::AcquireFresh { lease_millis: 30_000 };
    assert_eq!(execution_mutate(&mut exec_client, &execution_route, &conflicting).await.expect_err("conflicting anchor intent"), 4);
    let mut stale_owner = fence1.clone();
    stale_owner.generation += 1;
    let stale_yield = ExecutionOwnerIntent {
        operation_id: b"anchor-stale-yield".to_vec(),
        execution_id: String::new(),
        owner: stale_owner,
        absolute_deadline: d30(),
        action: ExecutionAction::YieldOwned,
    };
    assert_eq!(execution_mutate(&mut exec_client, &execution_route, &stale_yield).await.expect_err("stale coordinator fence"), 104, "stale coordinator fence must fail closed with unavailable PermissionDenied");
    let impossible_lease = ExecutionOwnerIntent {
        operation_id: b"anchor-impossible-lease".to_vec(),
        execution_id: "budget-exec-impossible".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh { lease_millis: 60_001 },
    };
    assert_eq!(execution_mutate(&mut exec_client, &execution_route, &impossible_lease).await.expect_err("lease beyond budget"), 6);
    for index in 2..=3u8 {
        let intent = ExecutionOwnerIntent {
            operation_id: format!("anchor-{index}").into_bytes(),
            execution_id: format!("budget-exec-{index}"),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: ExecutionAction::AcquireFresh { lease_millis: 60_000 },
        };
        let _ = execution_mutate(&mut exec_client, &execution_route, &intent).await
            .unwrap_or_else(|error| panic!("anchor {index} failed: {error}"));
    }
    let over_anchor = ExecutionOwnerIntent {
        operation_id: b"anchor-over-quota".to_vec(),
        execution_id: "budget-exec-over".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh { lease_millis: 60_000 },
    };
    assert_eq!(execution_mutate(&mut exec_client, &execution_route, &over_anchor).await.expect_err("anchor max_anchors quota"), 6);
    let current_main = execution_read_ownership(&mut exec_client, &execution_route, main_execution, d30()).await
        .expect("read main ownership").expect("main ownership present");
    assert_eq!(current_main.0.fencing_token, main_anchor.fencing_token);
    // Coordination remains usable after execution budget exhaustion.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_after_exec = coord_receipt(coord_mutate(&mut coord_a, &coord_route, coord_a_leaf, coord_a_rev,
        b"coord-renew-after-exec", d30(), action, wire_action).await);
    assert_eq!(renewed_after_exec.lifecycle, 2);

    // ---- TaskWindow quota/admission semantics. ----
    let scope_fence = TaskWindowScopeFence::from_route(&execution_route).unwrap();
    let stale_identity = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"stale-owner-fence".to_vec(), attempt_number: 1 };
    let mut bad_owner = owner_fence.clone();
    bad_owner.fencing_token += 1;
    let stale_owner_intent = TaskWindowIntent {
        operation_id: b"tw-stale-owner".to_vec(),
        identity: stale_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Open {
            owner_fence: bad_owner,
            scope_fence: scope_fence.clone(),
            reserved_credits: 1,
            slot_count: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: live_window_manifest("task-window/stale"),
            expected_slots: 1,
            expires_at: shift(clock.now().unwrap(), 60),
        },
    };
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &stale_owner_intent).await.err(), Some(5));
    let stale_scope_intent = TaskWindowIntent {
        operation_id: b"tw-stale-scope".to_vec(),
        identity: stale_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Open {
            owner_fence: owner_fence.clone(),
            scope_fence: {
                let mut wrong = scope_fence.clone();
                wrong.authority_epoch += 1;
                wrong
            },
            reserved_credits: 1,
            slot_count: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: live_window_manifest("task-window/stale"),
            expected_slots: 1,
            expires_at: shift(clock.now().unwrap(), 60),
        },
    };
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &stale_scope_intent).await.err(), Some(6));
    assert!(live_window_read_optional(&mut task_client, &execution_route, &stale_identity, d30()).await.unwrap().is_none());

    // Impossible TaskWindow action rejected by strict wire validation before
    // proposal; valid action exceeding execution budget rejects Capacity.
    let impossible_identity = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"impossible-credits".to_vec(), attempt_number: 1 };
    let impossible_action = live_open_action(&execution_route, &owner_fence, 1, 1, 1_000_001, shift(clock.now().unwrap(), 60));
    let impossible_intent = TaskWindowIntent {
        operation_id: b"tw-impossible-credits".to_vec(),
        identity: impossible_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: impossible_action,
    };
    let status = live_window_mutate_status(&mut task_client, &execution_route, &impossible_intent).await;
    assert_eq!(status.expect_err("invalid task window credits must fail request validation").code(), tonic::Code::InvalidArgument);
    let over_quota_identity = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"over-budget-credits".to_vec(), attempt_number: 1 };
    let over_quota_intent = TaskWindowIntent {
        operation_id: b"tw-over-budget-credits".to_vec(),
        identity: over_quota_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, 1, 1, 5, shift(clock.now().unwrap(), 60)),
    };
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &over_quota_intent).await.err(), Some(4));
    assert!(live_window_read_optional(&mut task_client, &execution_route, &over_quota_identity, d30()).await.unwrap().is_none());

    // Window A: bounded concurrent reservations against reserved_credits=2.
    let window_a = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"budget-window-a".to_vec(), attempt_number: 1 };
    let open_a = TaskWindowIntent {
        operation_id: b"tw-open-a".to_vec(),
        identity: window_a.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, 4, 4, 2, shift(clock.now().unwrap(), 120)),
    };
    let opened_a = live_window_mutate(&mut task_client, &execution_route, &open_a).await.expect("open window a");
    assert_eq!(opened_a.state, 1);
    assert_eq!(opened_a.released, Some(false));
    let reserve_intents: Vec<TaskWindowIntent> = (0..4u32).map(|slot| TaskWindowIntent {
        operation_id: format!("tw-reserve-a-{slot}").into_bytes(),
        identity: window_a.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(&owner_fence, slot, TaskWindowSinkContract::ExternalWrites, live_attempt_id(slot), 1),
    }).collect();
    let mut concurrent_clients = Vec::new();
    for _ in 0..4 {
        concurrent_clients.push(TaskWindowClient::new(channel(dir, user_addrs[first_leader], "coord-a").await));
    }
    let mut reserve_tasks = tokio::task::JoinSet::new();
    for (client, intent) in concurrent_clients.into_iter().zip(reserve_intents.iter()) {
        let route = execution_route.clone();
        let intent = intent.clone();
        reserve_tasks.spawn(async move {
            let mut client = client;
            let result = live_window_mutate(&mut client, &route, &intent).await;
            (intent.operation_id.clone(), result)
        });
    }
    let mut reserved_results = Vec::new();
    while let Some(result) = reserve_tasks.join_next().await {
        reserved_results.push(result.unwrap());
    }
    assert_eq!(reserved_results.len(), 4);
    let mut successful = Vec::new();
    let mut rejected = 0usize;
    for (op, result) in &reserved_results {
        match result {
            Ok(receipt) => {
                assert!(matches!(receipt.outcome, Some(wire::task_window_mutation_receipt::Outcome::Reserved(_))));
                successful.push((op.clone(), receipt.clone()));
            }
            Err(4) => rejected += 1,
            Err(other) => panic!("unexpected concurrent reservation rejection {other} for {op:?}"),
        }
    }
    assert_eq!(successful.len(), 2, "exactly reserved_credits=2 concurrent reservations may succeed");
    assert_eq!(rejected, 2, "remaining concurrent reservations must fail Capacity");
    let observation_a = live_window_read(&mut task_client, &execution_route, &window_a, d30()).await.expect("read window a");
    assert_eq!(observation_a.slots_reserved, Some(2));
    assert_eq!(observation_a.credits_used, Some(2));
    assert_eq!(observation_a.state, 1);
    let (winning_op, winning_receipt) = &successful[0];
    let winning_intent = reserve_intents.iter().find(|intent| &intent.operation_id == winning_op).unwrap();
    let replay_reserve = live_window_mutate(&mut task_client, &execution_route, winning_intent).await.expect("exact reserve replay");
    assert_eq!(&replay_reserve, winning_receipt);
    let mut conflict_intent = winning_intent.clone();
    conflict_intent.operation_id = winning_op.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut conflict_intent.action {
        *attempt_id = [0x9a; 16];
    }
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &conflict_intent).await.err(), Some(3));
    let after_replay = live_window_read(&mut task_client, &execution_route, &window_a, d30()).await.expect("read after replay");
    assert_eq!(after_replay.slots_reserved, Some(2));
    assert_eq!(after_replay.credits_used, Some(2));
    // Release both reserved attempts; the final cancel closes the window and
    // returns its full task-window quota to the execution budget.
    let reserved_slots: Vec<u32> = successful.iter().map(|(_, receipt)| match receipt.outcome.as_ref().unwrap() {
        wire::task_window_mutation_receipt::Outcome::Reserved(r) => r.slot_index.unwrap(),
        _ => unreachable!(),
    }).collect();
    for (index, slot) in reserved_slots.iter().enumerate() {
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-a-{slot}").into_bytes(),
            identity: window_a.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: *slot,
                attempt_number: 1,
                attempt_id: live_attempt_id(*slot),
                request_checksum: [0; 32],
                cancel_window: index + 1 == reserved_slots.len(),
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route, &cancel).await.expect("cancel reserved window a slot");
        if index + 1 == reserved_slots.len() {
            assert_eq!(receipt.state, 3);
            assert_eq!(receipt.released, Some(true));
            assert_eq!(receipt.credits_used, Some(0));
        }
    }

    // Window B: dispatched PureIdempotent replacement holds superseded credit
    // until exact proven drain settles it (the S27 quota-release bug fix).
    let window_b = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"budget-window-b".to_vec(), attempt_number: 1 };
    let open_b = TaskWindowIntent {
        operation_id: b"tw-open-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, 1, 1, 2, shift(clock.now().unwrap(), 120)),
    };
    live_window_mutate(&mut task_client, &execution_route, &open_b).await.expect("open window b");
    let reserve_b = TaskWindowIntent {
        operation_id: b"tw-reserve-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::PureIdempotent, [0x71; 16], 1),
    };
    live_window_mutate(&mut task_client, &execution_route, &reserve_b).await.expect("reserve b");
    let dispatch_b1 = TaskWindowIntent {
        operation_id: b"tw-dispatch-b1".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 1, [0x71; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route, &dispatch_b1).await.expect("dispatch b1");
    let replace_b = TaskWindowIntent {
        operation_id: b"tw-replace-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(), slot_index: 0, superseded_attempt_number: 1,
            superseded_attempt_id: [0x71; 16], new_attempt_number: 2, new_attempt_id: [0x72; 16], credit_cost: 1,
        },
    };
    live_window_mutate(&mut task_client, &execution_route, &replace_b).await.expect("replace b");
    let after_replace_b = live_window_read(&mut task_client, &execution_route, &window_b, d30()).await.expect("read b after replace");
    assert_eq!(after_replace_b.credits_used, Some(2));
    let drain_b1 = TaskWindowIntent {
        operation_id: b"tw-cancel-b1-proven".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1, attempt_id: [0x71; 16],
            request_checksum: live_request(0), cancel_window: false, proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    let drained_b1 = live_window_mutate(&mut task_client, &execution_route, &drain_b1).await.expect("proven drain superseded dispatched attempt");
    assert_eq!(drained_b1.state, 1);
    assert_eq!(drained_b1.credits_used, Some(1));
    assert!(matches!(drained_b1.outcome, Some(wire::task_window_mutation_receipt::Outcome::Cancelled(_))));
    let after_drain_b = live_window_read(&mut task_client, &execution_route, &window_b, d30()).await.expect("read b after drain");
    assert_eq!(after_drain_b.credits_used, Some(1));
    assert_eq!(after_drain_b.slots_reserved, Some(1));
    let dispatch_b2 = TaskWindowIntent {
        operation_id: b"tw-dispatch-b2".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x72; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route, &dispatch_b2).await.expect("dispatch b2");
    let complete_b2 = TaskWindowIntent {
        operation_id: b"tw-complete-b2".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_complete_action(&window_b, &owner_fence, 0, 2, [0x72; 16], TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)], TaskWindowDrainState::Drained, Some(2),
            Some(live_window_manifest("task-window/b-output"))),
    };
    let completed_b = live_window_mutate(&mut task_client, &execution_route, &complete_b2).await.expect("complete b2");
    assert_eq!(completed_b.state, 2);
    assert_eq!(completed_b.released, Some(true));
    assert_eq!(completed_b.credits_used, Some(0));

    // Window/slot/credit max quota rejection matrix.
    let open_window = |id: &str, slots: u32, slot_count: u32, credits: u64| TaskWindowIntent {
        operation_id: format!("tw-open-{id}").into_bytes(),
        identity: TaskWindowIdentity { execution_id: main_execution.into(), window_id: id.as_bytes().to_vec(), attempt_number: 1 },
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, slots, slot_count, credits, shift(clock.now().unwrap(), 120)),
    };
    let window_c = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"budget-window-c".to_vec(), attempt_number: 1 };
    let window_d = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"budget-window-d".to_vec(), attempt_number: 1 };
    live_window_mutate(&mut task_client, &execution_route, &open_window("budget-window-c", 1, 1, 1)).await.expect("open c");
    live_window_mutate(&mut task_client, &execution_route, &open_window("budget-window-d", 1, 1, 1)).await.expect("open d");
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &open_window("budget-window-e", 1, 1, 1)).await.err(), Some(4));
    // Cancel c and d (one reserved attempt each) to release quota.
    for (identity, op) in [(&window_c, "c"), (&window_d, "d")] {
        let reserve = TaskWindowIntent {
            operation_id: format!("tw-reserve-{op}").into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::ExternalWrites, if op == "c" { [0x61; 16] } else { [0x62; 16] }, 1),
        };
        live_window_mutate(&mut task_client, &execution_route, &reserve).await.expect("reserve c or d");
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-window-{op}").into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1,
                attempt_id: if op == "c" { [0x61; 16] } else { [0x62; 16] },
                request_checksum: [0; 32], cancel_window: true, proven_drain: false, drain_proof_sha256: None,
            },
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route, &cancel).await.expect("cancel window c or d");
        assert_eq!(receipt.state, 3);
        assert_eq!(receipt.released, Some(true));
    }
    let window_f = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"budget-window-f".to_vec(), attempt_number: 1 };
    live_window_mutate(&mut task_client, &execution_route, &open_window("budget-window-f", 4, 4, 2)).await.expect("open f");
    // Two more attempts would exceed max_task_window_slots=5 (windows=2 fits).
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &open_window("budget-window-slots", 2, 2, 1)).await.err(), Some(4));
    // One more slot fits but credits 2+3=5 exceed max_task_window_credits=4.
    assert_eq!(live_window_mutate(&mut task_client, &execution_route, &open_window("budget-window-credits", 1, 1, 3)).await.err(), Some(4));
    let reserve_f = TaskWindowIntent {
        operation_id: b"tw-reserve-f".to_vec(),
        identity: window_f.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::ExternalWrites, [0x63; 16], 1),
    };
    live_window_mutate(&mut task_client, &execution_route, &reserve_f).await.expect("reserve f");
    let cancel_f = TaskWindowIntent {
        operation_id: b"tw-cancel-window-f".to_vec(),
        identity: window_f.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1, attempt_id: [0x63; 16],
            request_checksum: [0; 32], cancel_window: true, proven_drain: false, drain_proof_sha256: None,
        },
    };
    let cancelled_f = live_window_mutate(&mut task_client, &execution_route, &cancel_f).await.expect("cancel window f");
    assert_eq!(cancelled_f.state, 3);
    assert_eq!(cancelled_f.released, Some(true));

    // ---- Leader failover with quorum and linear reads. ----
    let failover_window = TaskWindowIdentity {
        execution_id: main_execution.into(), window_id: b"failover-window".to_vec(), attempt_number: 1,
    };
    let failover_open = TaskWindowIntent {
        operation_id: b"tw-open-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, 1, 1, 1, shift(clock.now().unwrap(), 120)),
    };
    live_window_mutate(&mut task_client, &execution_route, &failover_open).await.expect("open failover window");
    let failover_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::ExternalWrites, [0x51; 16], 1),
    };
    let failover_reserve_receipt = live_window_mutate(&mut task_client, &execution_route, &failover_reserve)
        .await.expect("reserve failover window");
    let old_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    groups[old_leader] = None;
    servings[old_leader].take().unwrap().shutdown().await.unwrap();
    let new_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(new_leader, old_leader, "stopped root leader was not replaced under quorum");
    provider.set_root_addr(user_addrs[new_leader]);
    let failover_channel = channel(dir, user_addrs[new_leader], "coord-a").await;
    let mut task_fail = TaskWindowClient::new(failover_channel.clone());
    let mut exec_fail = ExecutionClient::new(failover_channel.clone());
    let mut coord_fail = CoordClient::new(failover_channel.clone());
    let failover_observed = live_window_read(&mut task_fail, &execution_route, &failover_window, d30())
        .await.expect("linear TaskWindow read on new leader");
    assert_eq!(failover_observed.state, 1);
    assert_eq!(failover_observed.slots_reserved, Some(1));
    assert_eq!(failover_observed.credits_used, Some(1));
    assert_eq!(failover_observed.released, Some(false));
    let failover_anchor = execution_read_ownership(&mut exec_fail, &execution_route, main_execution, d30())
        .await.expect("linear execution ownership read on new leader").expect("main anchor after failover");
    assert_eq!(failover_anchor.0.fencing_token, main_anchor.fencing_token);
    let failover_enrollment = read_enrollment(&mut coord_fail, &coord_route, d30()).await;
    assert_eq!(failover_enrollment.certificate_sha256, coord_a_leaf.to_vec());
    // Exact replay/conflict survive the new leader and never double charge.
    let replay_failover = live_window_mutate(&mut task_fail, &execution_route, &failover_reserve)
        .await.expect("exact failover reservation replay");
    assert_eq!(replay_failover, failover_reserve_receipt);
    let mut failover_conflict = failover_reserve.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut failover_conflict.action {
        *attempt_id = [0x9b; 16];
    }
    assert_eq!(live_window_mutate(&mut task_fail, &execution_route, &failover_conflict).await.err(), Some(3));
    let cancel_failover = TaskWindowIntent {
        operation_id: b"tw-cancel-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1, attempt_id: [0x51; 16],
            request_checksum: [0; 32], cancel_window: true, proven_drain: false, drain_proof_sha256: None,
        },
    };
    let cancelled_failover = live_window_mutate(&mut task_fail, &execution_route, &cancel_failover)
        .await.expect("cancel failover window on new leader");
    assert_eq!(cancelled_failover.state, 3);
    assert_eq!(cancelled_failover.released, Some(true));
    // Quota release on the new leader allows opening a replacement window.
    let post_failover_window = TaskWindowIdentity {
        execution_id: main_execution.into(), window_id: b"post-failover-window".to_vec(), attempt_number: 1,
    };
    let post_failover_open = TaskWindowIntent {
        operation_id: b"tw-open-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, 1, 1, 1, shift(clock.now().unwrap(), 120)),
    };
    live_window_mutate(&mut task_fail, &execution_route, &post_failover_open).await
        .expect("open post-failover window with released quota");
    let post_failover_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::ExternalWrites, [0x52; 16], 1),
    };
    live_window_mutate(&mut task_fail, &execution_route, &post_failover_reserve).await
        .expect("reserve post-failover window");
    let post_failover_cancel = TaskWindowIntent {
        operation_id: b"tw-cancel-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1, attempt_id: [0x52; 16],
            request_checksum: [0; 32], cancel_window: true, proven_drain: false, drain_proof_sha256: None,
        },
    };
    let cancelled_post = live_window_mutate(&mut task_fail, &execution_route, &post_failover_cancel).await
        .expect("cancel post-failover window");
    assert_eq!(cancelled_post.released, Some(true));

    // Minority denial: stop a second voter, leaving 1/3 alive; linear reads
    // and writes must fail closed without serving stale authority.
    let second_stopped = (0..3usize).find(|node| *node != new_leader && groups[*node].is_some()).unwrap();
    groups[second_stopped] = None;
    servings[second_stopped].take().unwrap().shutdown().await.unwrap();
    let minority_read = live_window_read(&mut task_fail, &execution_route, &post_failover_window, d30()).await;
    assert!(minority_read.is_err(), "TaskWindow linear read served without root quorum: {minority_read:?}");
    let minority_exec = execution_read_ownership(&mut exec_fail, &execution_route, main_execution, d30()).await;
    assert!(minority_exec.is_err(), "execution ownership read served without root quorum: {minority_exec:?}");
    let minority_open = live_window_mutate(&mut task_fail, &execution_route, &open_window("minority-window", 1, 1, 1)).await;
    assert!(minority_open.is_err(), "TaskWindow mutation admitted without root quorum: {minority_open:?}");

    // Rejoin both stopped voters through ordinary `serve` authority.
    for node in [old_leader, second_stopped] {
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let (serving, group) = start_existing_serving_node(dir, node as u64, &storage_name,
            peer_addrs[node], user_addrs[node], provider_addr, provider_leaf, &process,
            clock.clone(), crypto.clone()).await.unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let leader_after_rejoin = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.clear_authority_channels();
    provider.set_root_addr(user_addrs[leader_after_rejoin]);
    let rejoin_channel = channel(dir, user_addrs[leader_after_rejoin], "coord-a").await;
    let mut task_restart = TaskWindowClient::new(rejoin_channel.clone());
    let mut exec_restart = ExecutionClient::new(rejoin_channel.clone());
    let mut coord_restart = CoordClient::new(rejoin_channel.clone());
    let post_rejoin_read = live_window_read(&mut task_restart, &execution_route, &post_failover_window, d30())
        .await.expect("linear read after quorum rejoin");
    assert_eq!(post_rejoin_read.state, 3);
    assert_eq!(post_rejoin_read.released, Some(true));
    assert!(execution_read_ownership(&mut exec_restart, &execution_route, main_execution, d30())
        .await.expect("ownership read after rejoin").is_some());
    let _ = read_enrollment(&mut coord_restart, &coord_route, d30()).await;

    // ---- Restart durability of budget accounting, reservations and the
    // drained superseded-attempt state. ----
    let restart_window = TaskWindowIdentity {
        execution_id: main_execution.into(), window_id: b"restart-window".to_vec(), attempt_number: 1,
    };
    let restart_open = TaskWindowIntent {
        operation_id: b"tw-open-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(&execution_route, &owner_fence, 1, 1, 2, shift(clock.now().unwrap(), 120)),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_open).await.expect("open restart window");
    let restart_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::PureIdempotent, [0x81; 16], 1),
    };
    let restart_reserve_receipt = live_window_mutate(&mut task_restart, &execution_route, &restart_reserve)
        .await.expect("reserve restart window");
    let restart_dispatch_1 = TaskWindowIntent {
        operation_id: b"tw-dispatch-restart-1".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 1, [0x81; 16]),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_dispatch_1).await.expect("dispatch restart attempt 1");
    let restart_replace = TaskWindowIntent {
        operation_id: b"tw-replace-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(), slot_index: 0, superseded_attempt_number: 1,
            superseded_attempt_id: [0x81; 16], new_attempt_number: 2, new_attempt_id: [0x82; 16], credit_cost: 1,
        },
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_replace).await.expect("replace restart attempt");
    let restart_drain_1 = TaskWindowIntent {
        operation_id: b"tw-drain-restart-1".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1, attempt_id: [0x81; 16],
            request_checksum: live_request(0), cancel_window: false, proven_drain: true,
            drain_proof_sha256: Some([0x88; 32]),
        },
    };
    let drained_restart = live_window_mutate(&mut task_restart, &execution_route, &restart_drain_1).await
        .expect("drain superseded restart attempt");
    assert_eq!(drained_restart.credits_used, Some(1));
    let restart_dispatch_2 = TaskWindowIntent {
        operation_id: b"tw-dispatch-restart-2".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x82; 16]),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_dispatch_2).await.expect("dispatch restart attempt 2");
    let before_restart = live_window_read(&mut task_restart, &execution_route, &restart_window, d30()).await
        .expect("read restart window before restart");
    assert_eq!(before_restart.state, 1);
    assert_eq!(before_restart.slots_reserved, Some(1));
    assert_eq!(before_restart.credits_used, Some(1));
    assert_eq!(before_restart.released, Some(false));
    assert_eq!(before_restart.slots.len(), 1);
    assert_eq!(before_restart.slots[0].attempt_number, Some(2));
    assert_eq!(before_restart.slots[0].state, 2);
    assert_eq!(before_restart.slots[0].credit_released, Some(false));

    for node in 0..3usize {
        groups[node] = None;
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
            let (serving, group) = start_existing_serving_node(&dir_owned, node as u64, &storage_name,
                peer, user, provider_addr, provider_leaf, &process, clock, crypto).await.unwrap();
            (node, serving, group)
        });
    }
    while let Some(result) = restarts.join_next().await {
        let (node, serving, group) = result.unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let restarted_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.clear_authority_channels();
    provider.set_root_addr(user_addrs[restarted_leader]);
    let restart_channel = channel(dir, user_addrs[restarted_leader], "coord-a").await;
    let mut task_after = TaskWindowClient::new(restart_channel.clone());
    let mut exec_after = ExecutionClient::new(restart_channel.clone());
    let mut coord_after = CoordClient::new(restart_channel.clone());
    let after_restart = live_window_read(&mut task_after, &execution_route, &restart_window, d30()).await
        .expect("read restart window after full restart");
    assert_eq!(after_restart.state, 1);
    assert_eq!(after_restart.slots_reserved, Some(1));
    assert_eq!(after_restart.credits_used, Some(1));
    assert_eq!(after_restart.released, Some(false));
    assert_eq!(after_restart.slots.len(), 1);
    assert_eq!(after_restart.slots[0].attempt_number, Some(2));
    assert_eq!(after_restart.slots[0].state, 2);
    assert_eq!(after_restart.slots[0].credit_released, Some(false));
    let after_main = execution_read_ownership(&mut exec_after, &execution_route, main_execution, d30()).await
        .expect("read execution ownership after restart").expect("anchor survives restart");
    assert_eq!(after_main.0.fencing_token, main_anchor.fencing_token);
    let after_enrollment = read_enrollment(&mut coord_after, &coord_route, d30()).await;
    assert_eq!(after_enrollment.certificate_sha256, coord_a_leaf.to_vec());
    // Exact original receipt replay and conflict survive full restart.
    let replay_after_restart = live_window_mutate(&mut task_after, &execution_route, &restart_reserve)
        .await.expect("exact reserve replay after restart");
    assert_eq!(replay_after_restart, restart_reserve_receipt);
    let mut conflict_after_restart = restart_reserve.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut conflict_after_restart.action {
        *attempt_id = [0x9c; 16];
    }
    assert_eq!(live_window_mutate(&mut task_after, &execution_route, &conflict_after_restart).await.err(), Some(3));
    // Persisted scope quotas remain exhausted after restart (no reset of
    // Coordinator member, Worker member/retired or ExecutionOwner anchor
    // occupancy).
    let mut coord_b_after = CoordClient::new(channel(dir, user_addrs[restarted_leader], "coord-b").await);
    let (action, wire_action) = coord_register(CoordinatorRegistration {
        identity: CoordinatorIdentity { coordinator_id: "coordinator-b".into(), incarnation: "inc-two".into() },
        host: "coordinator.example".into(), http_port: 8080, capabilities: None,
    }, None, 60_000);
    let over_coord_after = coord_mutate(&mut coord_b_after, &coord_route, coord_b_leaf, coord_b_rev,
        b"coord-register-b-after-restart", d30(), action, wire_action).await;
    assert_eq!(coord_rejected(over_coord_after), wire::coordinator_membership_outcome::Rejection::Capacity as i32);
    let mut worker_c_after = WorkerClient::new(channel(dir, user_addrs[restarted_leader], "worker-c").await);
    let over_worker_after = worker_mutate(&mut worker_c_after, true, &worker_route, b"worker-c-register-after-restart", &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial, expected: None, registration: worker_registration(&w_c), lease_millis: 60_000,
        }, d30()).await;
    assert_eq!(worker_rejected(&over_worker_after), wire::worker_mutation_rejected::Reason::Capacity as i32);
    let over_anchor_after = ExecutionOwnerIntent {
        operation_id: b"anchor-after-restart-over".to_vec(),
        execution_id: "budget-exec-after-restart-over".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh { lease_millis: 60_000 },
    };
    assert_eq!(execution_mutate(&mut exec_after, &execution_route, &over_anchor_after).await.expect_err("persisted anchor quota"), 6);
    // Complete the replacement attempt after restart: persisted superseded
    // custody and window quota accounting release exactly.
    let restart_complete = TaskWindowIntent {
        operation_id: b"tw-complete-restart-2".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_complete_action(&restart_window, &owner_fence, 0, 2, [0x82; 16], TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)], TaskWindowDrainState::Drained, Some(2),
            Some(live_window_manifest("task-window/restart-output"))),
    };
    let completed_restart = live_window_mutate(&mut task_after, &execution_route, &restart_complete).await
        .expect("complete restart replacement after restart");
    assert_eq!(completed_restart.state, 2);
    assert_eq!(completed_restart.released, Some(true));
    assert_eq!(completed_restart.credits_used, Some(0));
    let after_complete = live_window_read(&mut task_after, &execution_route, &restart_window, d30()).await
        .expect("read completed restart window");
    assert_eq!(after_complete.released, Some(true));
    // Full quota is free: two fresh windows both fit within max_task_windows=2.
    let post_one = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"post-restart-one".to_vec(), attempt_number: 1 };
    let post_two = TaskWindowIdentity { execution_id: main_execution.into(), window_id: b"post-restart-two".to_vec(), attempt_number: 1 };
    for identity in [&post_one, &post_two] {
        let open = TaskWindowIntent {
            operation_id: format!("tw-open-{}", String::from_utf8_lossy(&identity.window_id)).into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_open_action(&execution_route, &owner_fence, 1, 1, 1, shift(clock.now().unwrap(), 120)),
        };
        live_window_mutate(&mut task_after, &execution_route, &open).await.expect("open post-restart window within released quota");
    }
    for (identity, attempt) in [(&post_one, [0x91; 16]), (&post_two, [0x92; 16])] {
        let reserve = TaskWindowIntent {
            operation_id: format!("tw-reserve-{}", String::from_utf8_lossy(&identity.window_id)).into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::ExternalWrites, attempt, 1),
        };
        live_window_mutate(&mut task_after, &execution_route, &reserve).await.expect("reserve post-restart window");
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-{}", String::from_utf8_lossy(&identity.window_id)).into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(), slot_index: 0, attempt_number: 1, attempt_id: attempt,
                request_checksum: [0; 32], cancel_window: true, proven_drain: false, drain_proof_sha256: None,
            },
        };
        let cancelled = live_window_mutate(&mut task_after, &execution_route, &cancel).await.expect("cancel post-restart window");
        assert_eq!(cancelled.released, Some(true));
    }

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}
