use super::*;

pub(super) struct StoredObject {
    pub(super) bytes: Vec<u8>,
    pub(super) content_sha256: [u8; 32],
}

#[derive(Clone)]
pub(super) struct ProviderStub {
    pub(super) root: PathBuf,
    pub(super) root_addr: SocketAddr,
    pub(super) provider_leaf: [u8; 32],
    pub(super) admin_leaf: [u8; 32],
    pub(super) clock: Arc<AdvancingClock>,
    pub(super) objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    pub(super) authority_channel: Arc<tokio::sync::OnceCell<Channel>>,
}

impl ProviderStub {
    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status>{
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
        let req = request.into_inner();
        if req.offset.unwrap_or(0) == 0 {}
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

pub(super) type SourceClient =
    wire::source_bootstrap_service_client::SourceBootstrapServiceClient<Channel>;
