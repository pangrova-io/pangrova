//! Real production root backup-provider qualification. Starts real signed
//! root runtimes over pinned mTLS, drives the actual reverse backup-authority
//! Admit/PUT/Verify/Read protocol from a pinned provider role, interrupts the
//! capture after durable provider ACK, restarts or fails over the root through
//! ordinary `serve` authority, proves exact resume without a repeated PUT,
//! verifies Completed-state restart before retention release, and qualifies
//! 3-voter quorum bootstrap, leader failover, release idempotence and
//! insufficient-quorum denial.
use crate::{
    authority::LocalRootAuthority,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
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
    storage::PersistedLogId,
};
use meta_raft::{
    node::RunningGroup,
    replica::{ReadDeadline, RootBackupRecoveryStatus, TrustedReadClock},
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    hex, mtls_channel, pem_leaf, private,
    recovery::{issue_root_role, mutate_root, RecoveryControl},
    reserve_addrs, run_qualification, shift, storage_limits,
    wire::{from_wire_time, wire_deadline, wire_log, wire_route, wire_time},
    AdvancingClock, Fixture,
};
use crate::pki;
mod budget;
mod failover;
mod recovery;
mod status;

const CLUSTER: &[u8] = b"root-backup-recovery-qualification";
const ROOT_GROUP: &[u8] = b"root";
const FEATURES: u64 = 201;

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
    storage_limits(&mut j["groups"][0]["storage"], FEATURES);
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
    preflight_gate: budget::PreflightGate,
    preflight_calls: Arc<AtomicUsize>,
    put_calls: Arc<AtomicUsize>,
    verify_calls: Arc<AtomicUsize>,
    read_calls: Arc<AtomicUsize>,
    authorized_read_calls: Arc<AtomicUsize>,
    check_admission: bool,
    reverse_reads: Arc<AtomicUsize>,
    admits: Arc<AtomicUsize>,
}

impl ProviderStub {
    fn set_root_addr(&self, address: SocketAddr) {
        *self.root_addr.lock().unwrap() = address;
    }

    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status>{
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
        crate::backup_observation::require_observation(response.into_inner())
    }
}

#[derive(Clone, Default)]
struct ProviderCounters {
    connections: Arc<AtomicUsize>,
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    fail_next_verify: Arc<AtomicBool>,
    fail_next_content_verify: Arc<AtomicBool>,
    fail_next_retention_read: Arc<AtomicBool>,
    fail_next_content_put_ack: Arc<AtomicBool>,
    fail_preflight_at: Arc<AtomicUsize>,
    preflight_gate: budget::PreflightGate,
    preflight_calls: Arc<AtomicUsize>,
    put_calls: Arc<AtomicUsize>,
    verify_calls: Arc<AtomicUsize>,
    read_calls: Arc<AtomicUsize>,
    authorized_read_calls: Arc<AtomicUsize>,
    check_admission: bool,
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
        check_admission: counters.check_admission,
        reverse_reads: counters.reverse_reads,
        admits: counters.admits,
    };
    let provider_listener = TcpListener::bind(provider_addr).await.unwrap();
    let connections = counters.connections;
    let incoming =
        tokio_stream::StreamExt::map(TcpListenerStream::new(provider_listener), move |stream| {
            if stream.is_ok() {
                connections.fetch_add(1, Ordering::AcqRel);
            }
            stream
        });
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
            .serve_with_incoming_shutdown(incoming, async move {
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
        let requested = from_wire_time(
            req.claim
                .as_ref()
                .and_then(|c| c.required_through.as_ref())
                .ok_or_else(|| Status::invalid_argument("claim horizon"))?,
        );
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
        let request = wire::MetaBackupAdmitPutRequest {
            started: Some(header.clone()),
            original_peer_certificate_sha256: self.admin_leaf.to_vec(),
            claim_id: preview.claim_id,
            provider_enrollment_revision: preview.provider_enrollment_revision,
        };
        if self.check_admission {
            // A real provider leaf cannot claim its own identity as the
            // original administrator. Keep all other signed facts intact.
            let invalid = wire::MetaBackupAuthorityRequest {
                original_peer_certificate_sha256: self.provider_leaf.to_vec(),
                operation: Some(wire::meta_backup_authority_request::Operation::PreviewPut(
                    header.clone(),
                )),
            };
            assert_eq!(
                client
                    .read_current_backup_authority(invalid)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
            let mut changed = request.clone();
            changed.claim_id[0] ^= 1;
            assert_eq!(
                client.admit_backup_put(changed).await.unwrap_err().code(),
                tonic::Code::PermissionDenied
            );
        }
        let admitted = client.admit_backup_put(request.clone()).await?.into_inner();
        if admitted.admission.is_none() || admitted.started.as_ref() != Some(&header) {
            return Err(Status::internal("provider admission echo differs"));
        }
        if self.check_admission {
            let receipt = admitted.admission.as_ref().unwrap();
            assert_eq!(receipt.claim_id, request.claim_id);
            assert_eq!(receipt.provider_certificate_sha256, self.provider_leaf);
            assert_eq!(
                receipt.provider_enrollment_revision,
                request.provider_enrollment_revision
            );
            assert_eq!(receipt.started_at, header.started_at);
            assert!(
                receipt.admitted_at.as_ref().unwrap().index.unwrap()
                    > receipt.started_at.as_ref().unwrap().index.unwrap()
            );
            // The same exact bytes cannot grant a second physical PUT.
            assert_eq!(
                client.admit_backup_put(request).await.unwrap_err().code(),
                tonic::Code::PermissionDenied
            );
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
            return Err(Status::unavailable(
                "simulated provider verification outage",
            ));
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
            && self.fail_next_retention_read.swap(false, Ordering::AcqRel)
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
        other => panic!("anchor acquire failed: {other:?}"),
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
