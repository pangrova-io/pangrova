use super::*;

pub(super) struct StoredObject {
    pub(super) bytes: Vec<u8>,
    pub(super) content_sha256: [u8; 32],
}

#[derive(Clone)]
pub(super) struct ProviderStub {
    pub(super) root: PathBuf,
    pub(super) root_addr: Arc<Mutex<SocketAddr>>,
    pub(super) provider_leaf: [u8; 32],
    pub(super) admin_leaf: [u8; 32],
    pub(super) clock: Arc<AdvancingClock>,
    pub(super) objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    pub(super) fail_next_verify: Arc<AtomicBool>,
    pub(super) fail_next_content_verify: Arc<AtomicBool>,
    pub(super) fail_next_retention_read: Arc<AtomicBool>,
    pub(super) fail_next_content_put_ack: Arc<AtomicBool>,
    pub(super) fail_preflight_at: Arc<AtomicUsize>,
    pub(super) preflight_gate: budget::PreflightGate,
    pub(super) preflight_calls: Arc<AtomicUsize>,
    pub(super) put_calls: Arc<AtomicUsize>,
    pub(super) verify_calls: Arc<AtomicUsize>,
    pub(super) read_calls: Arc<AtomicUsize>,
    pub(super) authorized_read_calls: Arc<AtomicUsize>,
    pub(super) check_admission: bool,
    pub(super) reverse_reads: Arc<AtomicUsize>,
    pub(super) admits: Arc<AtomicUsize>,
}

impl ProviderStub {
    pub(super) fn set_root_addr(&self, address: SocketAddr) {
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

    pub(super) async fn read_authority(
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
pub(super) struct ProviderCounters {
    pub(super) connections: Arc<AtomicUsize>,
    pub(super) objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    pub(super) fail_next_verify: Arc<AtomicBool>,
    pub(super) fail_next_content_verify: Arc<AtomicBool>,
    pub(super) fail_next_retention_read: Arc<AtomicBool>,
    pub(super) fail_next_content_put_ack: Arc<AtomicBool>,
    pub(super) fail_preflight_at: Arc<AtomicUsize>,
    pub(super) preflight_gate: budget::PreflightGate,
    pub(super) preflight_calls: Arc<AtomicUsize>,
    pub(super) put_calls: Arc<AtomicUsize>,
    pub(super) verify_calls: Arc<AtomicUsize>,
    pub(super) read_calls: Arc<AtomicUsize>,
    pub(super) authorized_read_calls: Arc<AtomicUsize>,
    pub(super) check_admission: bool,
    pub(super) reverse_reads: Arc<AtomicUsize>,
    pub(super) admits: Arc<AtomicUsize>,
}

pub(super) async fn start_provider(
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
