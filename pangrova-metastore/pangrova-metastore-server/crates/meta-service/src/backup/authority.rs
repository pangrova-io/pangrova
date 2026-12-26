//! Dedicated reverse root authorization for the original Java backup
//! provider. Strict canonical generated codec, authenticated actual TLS leaf,
//! exact typed current root read/one-use durable admission; no generic KV.
use super::codec::{hash, invalid, read_claim, started, wire_admission};
use super::spool::{WitnessSpoolPool, CAPTURED_CONTROL};
use crate::{
    codec::{required, wire_log, wire_time},
    transport::tls::certificate,
};
use meta_protocol::{
    command_model::InstantValue, receipt::archive::transfer::ProviderIdentity, rpc as wire,
};
use meta_raft::{
    node::{BackupAuthorityClaim, BackupAuthorityObservation, BackupRangeSelection, RunningGroup},
    state_machine::{read_deadline::ReadDeadline, ReadFailure, ReadPublication, TrustedReadClock},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
const LIMIT: usize = 16 * 1024;
fn status(f: ReadFailure) -> Status {
    match f {
        ReadFailure::PermissionDenied => {
            Status::permission_denied("current original root backup authority denied")
        }
        ReadFailure::DeadlineExceeded => {
            Status::deadline_exceeded("original backup authority deadline")
        }
        _ => Status::unavailable(
            "original root backup authority unavailable or admission outcome unknown",
        ),
    }
}
pub struct BackupAuthorityService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
    spool: Arc<WitnessSpoolPool>,
    recovery_cap: Duration,
}
impl BackupAuthorityService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
        spool: Arc<WitnessSpoolPool>,
        recovery_cap: Duration,
    ) -> std::io::Result<Self> {
        if recovery_cap.is_zero() {
            return Err(std::io::Error::other("invalid captured recovery deadline"));
        }
        Ok(Self {
            root,
            clock,
            admission,
            spool,
            recovery_cap,
        })
    }
    pub fn into_server(self) -> BackupAuthorityTransport {
        BackupAuthorityTransport::new(self)
    }
    fn operation(
        &self,
        absolute: InstantValue,
    ) -> Result<(ReadDeadline, Arc<meta_raft::state_machine::OperationClock>), Status> {
        let deadline = ReadDeadline::for_request(self.clock.as_ref(), absolute).map_err(status)?;
        let clock =
            meta_raft::state_machine::OperationClock::tracking(self.clock.clone(), deadline);
        Ok((deadline, clock))
    }
}
mod captured;
mod coverage;
#[tonic::async_trait]
impl wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityService
    for BackupAuthorityService
{
    async fn read_current_coverage_extension(
        &self,
        request: Request<wire::MetaCoverageExtensionAuthorityRequest>,
    ) -> Result<Response<wire::MetaCoverageExtensionAuthorityObservation>, Status> {
        self.observe_coverage_extension(request).await
    }
    async fn admit_coverage_extension(
        &self,
        request: Request<wire::MetaCoverageExtensionAdmitRequest>,
    ) -> Result<Response<wire::MetaCoverageExtensionAdmitResponse>, Status> {
        self.admit_current_coverage_extension(request).await
    }

    async fn read_current_backup_authority(
        &self,
        request: Request<wire::MetaBackupAuthorityRequest>,
    ) -> Result<Response<wire::MetaBackupAuthorityObservation>, Status> {
        let cert = certificate(&request)?;
        let raw = request.into_inner();
        let caller = hash(raw.original_peer_certificate_sha256.clone())?;
        let claim = read_claim(raw.clone(), None)?;
        if matches!(&claim,BackupAuthorityClaim::Read(v) if !matches!(v.selection,BackupRangeSelection::BackupObject))
        {
            return Err(invalid());
        }
        let (deadline, clock) = self.operation(claim.absolute_deadline())?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root provider admission bound"))?;
        let observed = self
            .root
            .read_backup_authority(claim, cert, caller, deadline, clock.clone())
            .await
            .map_err(status)?;
        let (response, publication) = wire_observation(raw, observed);
        publication.check(clock.as_ref()).map_err(status)?;
        Ok(Response::new(response))
    }
    async fn read_current_captured_backup_authority(
        &self,
        request: Request<tonic::Streaming<wire::MetaBackupCapturedAuthorityFrame>>,
    ) -> Result<Response<wire::MetaBackupCapturedAuthorityObservation>, Status> {
        self.captured(request).await
    }
    async fn admit_backup_put(
        &self,
        request: Request<wire::MetaBackupAdmitPutRequest>,
    ) -> Result<Response<wire::MetaBackupAdmitPutResponse>, Status> {
        let cert = certificate(&request)?;
        let raw = request.into_inner();
        let caller = hash(raw.original_peer_certificate_sha256)?;
        let original = raw.started.clone();
        let claim = started(raw.started)?;
        let claim_id = hash(raw.claim_id)?;
        let revision = required(
            raw.provider_enrollment_revision,
            "provider enrollment revision",
        )?;
        let (deadline, clock) = self.operation(claim.slot.absolute_deadline)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root provider admission bound"))?;
        let admitted = self
            .root
            .admit_backup_put(
                claim,
                cert,
                caller,
                claim_id,
                revision,
                deadline,
                clock.clone(),
            )
            .await
            .map_err(status)?;
        let response = wire::MetaBackupAdmitPutResponse {
            started: original,
            admission: Some(wire_admission(admitted.admission)),
            expires_at: Some(wire_time(admitted.expires_at)),
            provider_logical_id: admitted.provider_logical_id,
            provider_process_incarnation: admitted.provider_process_incarnation,
        };
        check_admitted(admitted.publication, clock.as_ref())?;
        Ok(Response::new(response))
    }
}

// The admission may already be durable. A lost final grant must never look
// like a pre-write refusal or authorize another PUT or extension.
fn check_admitted(
    publication: ReadPublication,
    clock: &dyn TrustedReadClock,
) -> Result<(), Status> {
    publication
        .check(clock)
        .map_err(|_| status(ReadFailure::Unavailable))
}

fn wire_observation(
    raw: wire::MetaBackupAuthorityRequest,
    observed: BackupAuthorityObservation,
) -> (wire::MetaBackupAuthorityObservation, ReadPublication) {
    let preview = observed
        .preview_claim_id
        .map(|claim_id| wire::MetaBackupProviderPreview {
            claim_id: claim_id.to_vec(),
            provider_certificate_sha256: observed.provider.certificate_sha256.to_vec(),
            provider_enrollment_revision: Some(observed.provider.enrollment_revision),
            provider_enrollment_sha256: observed.provider.enrollment_sha256.to_vec(),
            permanent_process_sha256: observed.provider.process_sha256.to_vec(),
        });
    (
        wire::MetaBackupAuthorityObservation {
            request: Some(raw),
            observed_applied: Some(wire_log(observed.applied)),
            expires_at: Some(wire_time(observed.expires_at)),
            preview,
            provider_logical_id: observed.provider_logical_id,
            provider_process_incarnation: observed.provider_process_incarnation,
        },
        observed.publication,
    )
}

// Same service owner and exact method discriminator before protobuf decoding.
use std::{
    convert::Infallible,
    task::{Context, Poll},
};
use tonic::{
    body::Body as TonicBody,
    codegen::{http, Body, BoxFuture, Service, StdError},
    server::NamedService,
};
type Server =
    wire::meta_backup_operation_authority_service_server::MetaBackupOperationAuthorityServiceServer<
        BackupAuthorityService,
    >;
#[derive(Clone)]
pub struct BackupAuthorityTransport {
    ordinary: Server,
    captured: Server,
}
impl BackupAuthorityTransport {
    fn new(service: BackupAuthorityService) -> Self {
        let owner = Arc::new(service);
        Self {
            ordinary: Server::from_arc(owner.clone())
                .max_decoding_message_size(LIMIT)
                .max_encoding_message_size(LIMIT),
            captured: Server::from_arc(owner)
                .max_decoding_message_size(CAPTURED_CONTROL)
                .max_encoding_message_size(CAPTURED_CONTROL),
        }
    }
}
impl NamedService for BackupAuthorityTransport {
    const NAME: &'static str = <Server as NamedService>::NAME;
}
impl<B: Body + Send + 'static> Service<http::Request<B>> for BackupAuthorityTransport
where
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        if req.uri().path()=="/pangrova.protocol.meta.v1.MetaBackupOperationAuthorityService/ReadCurrentCapturedBackupAuthority"{self.captured.call(req)}else{self.ordinary.call(req)}
    }
}
