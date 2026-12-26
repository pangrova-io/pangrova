//! Authorize before touching local telemetry, then check publication again.
use super::{WorkerRegistryService, c, watch};
use crate::codec::{invalid, required, route, time};
use meta_protocol::{
    rpc as wire, worker_model::WORKER_REGISTRY_SCOPE,
    worker_telemetry_model::WorkerSoftTelemetryStamp,
};
use meta_raft::state_machine::{ReadFailure, check_publication, read_deadline::ReadDeadline};
use tonic::{Request, Response, Status};
impl WorkerRegistryService {
    pub(super) async fn report_telemetry(
        &self,
        request: Request<wire::ReportWorkerSoftTelemetryRequest>,
    ) -> Result<Response<wire::ReportWorkerSoftTelemetryResponse>, Status> {
        use wire::report_worker_soft_telemetry_response::Result as R;
        let cert = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let expected = c::fence(required(w.expected, "expected Worker fence")?)?;
        let sample = c::decode_soft_telemetry(required(w.sample, "worker soft telemetry")?)?;
        let worker_id = expected.identity.worker_id.clone();
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            let binding = target
                .report_worker_soft_telemetry(
                    &self.root,
                    r,
                    worker_id,
                    expected,
                    cert,
                    d,
                    self.clock.clone(),
                )
                .await?;
            let accepted = {
                let mut store = self
                    .telemetry
                    .lock()
                    .map_err(|_| ReadFailure::Unavailable)?;
                check_publication(
                    d,
                    self.clock.as_ref(),
                    binding.observed_at,
                    binding.expires_at,
                )?;
                store.accept(&binding, &sample)
            };
            if !accepted {
                return Err(ReadFailure::Unavailable);
            }
            Ok(R::Accepted(wire::WorkerSoftTelemetryAccepted {}))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ReportWorkerSoftTelemetryResponse {
            result: Some(result),
        }))
    }
    pub(super) async fn read_telemetry(
        &self,
        request: Request<wire::ReadWorkerSoftTelemetryRequest>,
    ) -> Result<Response<wire::ReadWorkerSoftTelemetryResponse>, Status> {
        use wire::read_worker_soft_telemetry_response::Result as R;
        let cert = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let worker_id = w.worker_id;
        if worker_id.is_empty()
            || meta_protocol::worker_model::registration_key_by_id(
                1,
                WORKER_REGISTRY_SCOPE,
                &worker_id,
            )
            .is_err()
        {
            return Err(invalid("invalid Worker identity"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            let coordinator = self.coordinator(d).await?;
            let auth = target
                .read_worker_soft_telemetry(
                    &self.root,
                    &coordinator,
                    r,
                    worker_id.clone(),
                    cert,
                    d,
                    self.clock.clone(),
                )
                .await?;
            let mut revision = auth.revision;
            let mut store = self
                .telemetry
                .lock()
                .map_err(|_| ReadFailure::Unavailable)?;
            check_publication(
                d,
                self.clock.as_ref(),
                auth.reauthorized_at,
                revision.expires_at,
            )?;
            match auth.member {
                None => {
                    store.remove(&worker_id);
                    Ok(R::Absent(wire::WorkerSoftTelemetryAbsent {
                        cut: Some(watch::cut(revision)),
                        worker_id,
                    }))
                }
                Some(member) => {
                    let binding = WorkerSoftTelemetryStamp {
                        route: revision.route.clone(),
                        generation: revision.generation,
                        activation_version: revision.activation_version,
                        applied: revision.applied,
                        observed_at: revision.observed_at,
                        expires_at: revision.expires_at,
                        worker_id: worker_id.clone(),
                        fence: member.lease.fence.clone(),
                        static_revision: member.lease.registration_revision,
                        static_record_sha256: member.lease.registration_record_sha256,
                        lease_revision: member.lease.revision,
                        lease_expires_at: member.lease.expires_at,
                    };
                    binding.validate().map_err(|_| ReadFailure::Unavailable)?;
                    let sample = store.current(&binding);
                    drop(store);
                    match sample {
                        Some((sample, original_expiry)) => {
                            revision.expires_at = revision.expires_at.min(original_expiry);
                            let sample = c::encode_soft_telemetry(&sample)
                                .map_err(|_| ReadFailure::Unavailable)?;
                            check_publication(
                                d,
                                self.clock.as_ref(),
                                auth.reauthorized_at,
                                revision.expires_at,
                            )?;
                            Ok(R::Observation(wire::WorkerSoftTelemetryObservation {
                                cut: Some(watch::cut(revision)),
                                lease: Some(c::lease(member.lease)),
                                worker_id,
                                sample: Some(sample),
                            }))
                        }
                        None => Ok(R::Absent(wire::WorkerSoftTelemetryAbsent {
                            cut: Some(watch::cut(revision)),
                            worker_id,
                        })),
                    }
                }
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ReadWorkerSoftTelemetryResponse {
            result: Some(result),
        }))
    }
}
