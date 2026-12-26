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
use crate::{
    authority::LocalRootAuthority,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::{CoordinatorIdentity, CoordinatorRegistration, COORDINATOR_REGISTRY_SCOPE},
    execution::owner::{ExecutionAction, ExecutionOwnerIntent},
    journal::command::{QueryJournalCommand, QueryJournalIntent},
    journal::provider::QueryJournalProviderPolicy,
    object::{ImmutableObjectRef, ObjectProvider},
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        EXECUTION_OWNER_SCOPE, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    root::scope::{RegistryProvisionPolicy, RootScopeSpec, ScopeRecoveryPending},
    rpc as wire,
    source::acl::{AclCell, TenantAuthority},
    source::bootstrap::import::{
        SourceBootstrapAction, SourceBootstrapCell, SourceBootstrapImportPage,
    },
    source::bootstrap::receipt::SourceBootstrapEvidence,
    source::input::FrameProviderPolicy,
    source::policy::{
        CatalogConfigProviderPolicy, InitialSourceAuthority, InitialSourceRoster, SourceScopePolicy,
    },
    source::qualification::{InstallCatalogConfigQualification, SignedOriginalReleaseRole},
    source::session::{SqlSessionCell, SqlTenantRoster},
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
    task::window::{
        TaskWindowAction, TaskWindowDrainState, TaskWindowIdentity, TaskWindowIntent,
        TaskWindowOutcome, TaskWindowScopeFence, TaskWindowSinkContract,
    },
    worker::{RegisterMode, WorkerAction, WorkerIdentity, WORKER_REGISTRY_SCOPE},
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
    Request, Response, Status,
};

use super::{
    coordinator::{
        baseline_from_wire, coord_mark_ready, coord_mutate, coord_receipt, coord_register,
        coord_rejected, coord_renew, coord_request, fence_from_wire, wire_fence, CoordClient,
    },
    hex, mtls_channel, private,
    recovery::{issue_root_role, mutate_root, RecoveryControl},
    reserve_addrs, run_qualification, shift,
    source::{catalog_intent_digest, frame_u16, wire_source_policy},
    storage_limits,
    window::{
        live_attempt_id, live_complete_action, live_dispatch_action, live_open_action,
        live_owner_fence, live_request, live_reserve_action, live_window_manifest,
        live_window_mutate, live_window_read, live_window_request_with_digest, wire_interval,
        TaskWindowClient,
    },
    wire::{
        from_wire_log, from_wire_route, from_wire_time, wire_deadline, wire_log, wire_route,
        wire_time, ExecutionClient,
    },
    worker::{
        member_fence, worker_member, worker_mutate, worker_registration, worker_rejected,
        WorkerClient,
    },
    AdvancingClock, Fixture,
};
use crate::pki;

mod limits;

const CLUSTER: &[u8] = b"budget-admission-qualification";
const ROOT_GROUP: &[u8] = b"root";
const FEATURES: u64 = 1 | 2 | 4 | 8 | 32 | 64 | 128 | 256 | 512 | 1024 | 2048;
const DOMAIN: &str = "11111111-1111-1111-1111-111111111111";

fn root_config_node(
    dir: &Path,
    node: u64,
    storage_name: &str,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_leaf: [u8; 32],
) -> OperatorConfig {
    let mut j = crate::config::input::tests::fixture();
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
    storage_limits(&mut j["groups"][0]["storage"], FEATURES);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(50);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(10);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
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

    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status>{
        let address = *self.root_addr.lock().unwrap();
        if let Some(channel) = self
            .authority_channels
            .lock()
            .unwrap()
            .get(&address)
            .cloned()
        {
            return Ok(wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(channel));
        }
        let tls = ClientTlsConfig::new()
            .domain_name("127.0.0.1")
            .ca_certificate(Certificate::from_pem(
                fs::read(self.root.join("ca.pem")).unwrap(),
            ))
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
        self.authority_channels
            .lock()
            .unwrap()
            .insert(address, channel.clone());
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
) -> (
    ProviderStub,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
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
            .serve_with_incoming_shutdown(TcpListenerStream::new(provider_listener), async move {
                let _ = provider_stopped.await;
            })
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
        let observation = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::Preflight(req.clone()),
                &self.admin_leaf,
            )
            .await?;
        let now = self.clock.now().unwrap();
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
        self.verify_calls.fetch_add(1, Ordering::AcqRel);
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

    type ReadExactBackupRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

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
        self.read_authority(
            wire::meta_backup_authority_request::Operation::Read(req.clone()),
            &caller_leaf,
        )
        .await?;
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
        VerifiedRootBootstrap::verify(&signed_manifest, &operator_pub, operator_pin, crypto, base)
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
    worker_domain: Option<String>,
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
                worker_admission_domain_id: worker_domain,
                qualified_worker_pool_id: None,
                allowed_scope_ids: scopes,
                registry_authority_epoch: Some(1),
            },
        )),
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
    match mutate_root(
        admin,
        enroll_request(
            clock,
            route,
            admin_leaf,
            admin_rev,
            certificate,
            role,
            logical_id,
            process_incarnation,
            worker_domain,
            scopes,
            operation_id,
        ),
    )
    .await
    {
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
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: Some(b"acquire-root-anchor".to_vec()),
            absolute_deadline: Some(wire_deadline(clock, 30)),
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

async fn issue_root_grant(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    role_sha: [u8; 32],
    node_id: u64,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(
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
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            r.record_sha256.try_into().unwrap()
        }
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
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Role(
                wire::RootSnapshotRoleChange {
                    expected_role_sha256: None,
                    action: Some(wire::root_snapshot_role_change::Action::IssueRecovery(
                        wire::RootSnapshotRecoveryRoleIssue {
                            attempt: Some(attempt.clone()),
                            anchor: Some(anchor.clone()),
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
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            r.record_sha256.try_into().unwrap()
        }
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
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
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
                    action: Some(wire::root_snapshot_grant_change::Action::IssueRecovery(
                        wire::RootSnapshotRecoveryGrantIssue {
                            attempt: Some(attempt.clone()),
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
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            r.record_sha256.try_into().unwrap()
        }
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
        let sha =
            issue_recovery_role(admin, clock, root_route, route, anchor, &attempt, expiry).await;
        role_shas.push((route.clone(), sha));
    }
    for (route, sha) in role_shas {
        for node in 0..voters {
            let _ = issue_recovery_grant(
                admin, clock, root_route, &route, anchor, sha, node, &attempt, expiry,
            )
            .await;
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
        action: Some(
            wire::root_recovery_mutation_request::Action::ProvisionScope(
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
            ),
        ),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };
    let result = admin
        .mutate_root_recovery(request)
        .await
        .unwrap()
        .into_inner()
        .result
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
    let receipt = provision_scope_request(
        admin,
        root_route,
        admin_leaf,
        admin_rev,
        clock,
        policy,
        archive_prefix,
        archive_scope,
        operation_id,
    )
    .await?;
    let route = from_wire_route(receipt.provisioned_route.as_ref().expect("route"));
    let status = admin
        .read_root_scope_status(wire::ReadRootScopeStatusRequest {
            root_route: Some(wire_route(root_route)),
            scope_id: route.scope_id.clone(),
            absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 30))),
        })
        .await
        .unwrap()
        .into_inner();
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
            let descriptor: [u8; 32] = pending
                .group_descriptor_sha256
                .clone()
                .try_into()
                .expect("descriptor sha");
            Ok((
                route.clone(),
                ScopeRecoveryPending {
                    route,
                    created,
                    membership,
                    group_descriptor_sha256: descriptor,
                },
            ))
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
        let deadline =
            ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
        let recovery_outcome = servings[leader]
            .as_ref()
            .unwrap()
            .run_root_recovery(deadline)
            .await;
        match recovery_outcome {
            Ok(result) => {
                assert!(
                    result.released_at.index > 0,
                    "root recovery {label} did not release"
                );
                assert!(
                    result.floor_hydration.unwrap(),
                    "root recovery {label} lacked floor hydration"
                );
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

fn execution_owner_request(
    route: &MetaScopeRoute,
    intent: &ExecutionOwnerIntent,
) -> wire::ExecutionOwnerMutationRequest {
    use wire::execution_owner_mutation_request::Action as A;
    let action = match &intent.action {
        ExecutionAction::AcquireFresh { lease_millis } => {
            A::AcquireFresh(wire::ExecutionAcquireFresh {
                lease_millis: Some(*lease_millis),
            })
        }
        ExecutionAction::YieldOwned => A::YieldOwned(wire::ExecutionYieldOwned {}),
        ExecutionAction::ReplaceExpired { old, lease_millis } => {
            A::ReplaceExpired(wire::ExecutionReplaceExpired {
                expected: Some(wire::ExecutionExpectedOwner {
                    owner_id: old.owner_id.clone(),
                    owner_incarnation: old.owner_incarnation.clone(),
                    fencing_token: Some(old.token),
                    version: Some(old.version),
                }),
                lease_millis: Some(*lease_millis),
            })
        }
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
    let reply = client
        .mutate_execution_owner(execution_owner_request(route, intent))
        .await
        .expect("live ExecutionOwner RPC")
        .into_inner();
    match reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => Ok(receipt),
        Some(wire::execution_owner_mutation_response::Result::Rejected(rejected)) => {
            Err(rejected.reason)
        }
        Some(wire::execution_owner_mutation_response::Result::Unavailable(unavailable)) => {
            Err(100 + unavailable.reason)
        }
        None => panic!("ExecutionOwner response missing"),
    }
}

async fn execution_read_ownership(
    client: &mut ExecutionClient,
    route: &MetaScopeRoute,
    execution_id: &str,
    deadline: InstantValue,
) -> Result<Option<(wire::CurrentExecutionAnchor, i64)>, i32> {
    let reply = client
        .read_execution_ownership(wire::ReadExecutionOwnershipRequest {
            route: Some(wire_route(route)),
            execution_id: execution_id.into(),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("live ExecutionOwner read RPC")
        .into_inner();
    match reply.result {
        Some(wire::read_execution_ownership_response::Result::Observation(observation)) => {
            match observation.value {
                Some(wire::execution_ownership_observation::Value::Owner(owner)) => Ok(Some((
                    owner.anchor.expect("current execution anchor"),
                    owner.version.expect("current execution anchor version"),
                ))),
                Some(wire::execution_ownership_observation::Value::Missing(_)) => Ok(None),
                None => panic!("ExecutionOwner observation value missing"),
            }
        }
        Some(wire::read_execution_ownership_response::Result::Unavailable(unavailable)) => {
            Err(100 + unavailable.reason)
        }
        None => panic!("ExecutionOwner read response missing"),
    }
}

async fn live_window_read_optional(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    identity: &TaskWindowIdentity,
    deadline: InstantValue,
) -> Result<Option<wire::TaskWindowObservation>, i32> {
    let reply = client
        .read_task_window(wire::ReadTaskWindowRequest {
            route: Some(wire_route(route)),
            execution_id: identity.execution_id.clone(),
            window_id: identity.window_id.clone(),
            window_attempt_number: Some(identity.attempt_number),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("live TaskWindow read RPC")
        .into_inner();
    match reply.result {
        Some(wire::read_task_window_response::Result::Observation(observation)) => {
            Ok(Some(observation))
        }
        Some(wire::read_task_window_response::Result::Absent(_)) => Ok(None),
        Some(wire::read_task_window_response::Result::Unavailable(unavailable)) => {
            Err(unavailable.reason)
        }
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
    let digest = intent
        .digest()
        .map(|value| value.to_vec())
        .unwrap_or_else(|_| vec![0; 32]);
    client
        .mutate_task_window(live_window_request_with_digest(route, intent, digest))
        .await
        .map(|response| response.into_inner())
}
