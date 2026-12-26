//! Authorize before touching local telemetry, then check publication again.
use super::{WorkerRegistryService, WorkerSoftTelemetryStore, c, watch};
use crate::codec::{invalid, required, route, time};
use meta_protocol::{
    rpc as wire, worker_model::WORKER_REGISTRY_SCOPE,
    worker_telemetry_model::WorkerSoftTelemetryStamp,
};
use meta_raft::state_machine::{
    ReadFailure, TrustedReadClock, WorkerTelemetryReadAuthorization, check_publication,
    read_deadline::ReadDeadline,
};
use std::sync::Mutex;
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
            publish_read(&self.telemetry, worker_id, auth, d, self.clock.as_ref())
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ReadWorkerSoftTelemetryResponse {
            result: Some(result),
        }))
    }
}

// Absence discloses the same selected cut as an observation. Neither may
// escape the original authorization while consulting the store or encoding.
fn publish_read(
    telemetry: &Mutex<WorkerSoftTelemetryStore>,
    worker_id: String,
    auth: WorkerTelemetryReadAuthorization,
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
) -> Result<wire::read_worker_soft_telemetry_response::Result, ReadFailure> {
    use wire::read_worker_soft_telemetry_response::Result as R;
    let mut revision = auth.revision;
    let selected = {
        let mut store = telemetry.lock().map_err(|_| ReadFailure::Unavailable)?;
        check_publication(deadline, clock, auth.reauthorized_at, revision.expires_at)?;
        match auth.member {
            None => {
                store.remove(&worker_id);
                None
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
                store.current(&binding).map(|(sample, original_expiry)| {
                    revision.expires_at = revision.expires_at.min(original_expiry);
                    (member.lease, sample)
                })
            }
        }
    };
    let expires_at = revision.expires_at;
    let cut = Some(watch::cut(revision));
    let value = match selected {
        Some((lease, sample)) => R::Observation(wire::WorkerSoftTelemetryObservation {
            cut,
            lease: Some(c::lease(lease)),
            worker_id,
            sample: Some(c::encode_soft_telemetry(&sample).map_err(|_| ReadFailure::Unavailable)?),
        }),
        None => R::Absent(wire::WorkerSoftTelemetryAbsent { cut, worker_id }),
    };
    check_publication(deadline, clock, auth.reauthorized_at, expires_at)?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command_model::{InstantValue, MetaScopeRoute},
        storage_model::PersistedLogId,
    };
    use meta_raft::state_machine::WorkerReadRevision;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn at(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }

    struct DeliveryClock {
        entered: AtomicBool,
        delivery: InstantValue,
    }
    impl TrustedReadClock for DeliveryClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            Ok(if self.entered.swap(true, Ordering::SeqCst) {
                self.delivery
            } else {
                at(3)
            })
        }
    }

    #[test]
    fn absent_cut_requires_live_authorization_after_store_access() {
        let auth = WorkerTelemetryReadAuthorization {
            revision: WorkerReadRevision {
                route: MetaScopeRoute {
                    cluster_incarnation: b"cluster".to_vec(),
                    group_id: b"group".to_vec(),
                    scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
                    owner_epoch: 1,
                    directory_revision: 1,
                    authority_epoch: 1,
                },
                activation_version: 1,
                generation: 1,
                applied: PersistedLogId {
                    term: 1,
                    node_id: 0,
                    index: 10,
                },
                observed_at: at(2),
                expires_at: at(5),
            },
            member: None,
            reauthorized_at: at(3),
        };
        let telemetry = Mutex::new(WorkerSoftTelemetryStore::new());
        let read = |delivery| {
            let clock = DeliveryClock {
                entered: AtomicBool::new(false),
                delivery,
            };
            publish_read(
                &telemetry,
                "worker-a".into(),
                auth.clone(),
                ReadDeadline::start(at(1), at(6)).unwrap(),
                &clock,
            )
        };
        assert!(matches!(
            read(at(4)),
            Ok(wire::read_worker_soft_telemetry_response::Result::Absent(_))
        ));
        assert_eq!(read(at(2)).unwrap_err(), ReadFailure::Unavailable);
        assert_eq!(read(at(5)).unwrap_err(), ReadFailure::PermissionDenied);
        assert_eq!(read(at(6)).unwrap_err(), ReadFailure::DeadlineExceeded);
    }
}
