//! Exact Worker role2 task proof on the existing ExecutionOwnerService.
use super::*;
use meta_raft::state_machine::WorkerExecutionProofIntent;
use prost::Message;
fn digest(v: Vec<u8>) -> Result<[u8; 32], Status> {
    let parsed: [u8; 32] = v
        .try_into()
        .map_err(|_| invalid("original Worker task digest length"))?;
    if parsed == [0; 32] {
        return Err(invalid("original Worker task digest zero"));
    }
    Ok(parsed)
}
impl ExecutionOwnerService {
    pub(super) async fn original_worker_execution_authority(
        &self,
        request: Request<wire::ReadWorkerExecutionAuthorityRequest>,
    ) -> Result<Response<wire::ReadWorkerExecutionAuthorityResponse>, Status> {
        use wire::read_worker_execution_authority_response::Result as W;
        let certificate = super::super::peer_tls::certificate(&request)?;
        let w = request.into_inner();
        if w.encoded_len() > 4096 {
            return Err(invalid("original Worker task proof request bound"));
        }
        let root = route(required(w.root_route, "original Worker root route")?)?;
        let registry = route(required(
            w.worker_registry_route,
            "original Worker registry route",
        )?)?;
        let absolute = time(required(
            w.status_deadline,
            "original Worker task read deadline",
        )?)?;
        let intent = WorkerExecutionProofIntent {
            execution: w.execution_id,
            task_id: w.task_id,
            owner_id: w.owner_id,
            owner_incarnation: w.owner_incarnation,
            canonical_attempt_body: w.canonical_attempt_body,
            fencing_token: required(w.fencing_token, "original execution fencing token")?,
            attempt_sha256: digest(w.attempt_sha256)?,
            request_sha256: digest(w.original_request_sha256)?,
            seal_sha256: digest(w.admission_seal_sha256)?,
            original_control_epoch: required(w.original_control_epoch, "original control epoch")?,
        };
        if !intent.validate() {
            return Err(invalid("original Worker task proof selector"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let deadline = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let exact = intent.clone();
            let v = self
                .root
                .read_worker_execution_authority(
                    root,
                    registry,
                    intent,
                    certificate,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            let f = v.selected.worker_fence;
            let identity = wire::WorkerProcessIdentity {
                worker_id: f.identity.worker_id,
                admission_domain_id: f.identity.admission_domain_id,
                incarnation_id: f.identity.incarnation_id,
            };
            let observation = wire::WorkerExecutionAuthorityObservation {
                root_route: Some(wire_route(v.root)),
                worker_registry_route: Some(wire_route(v.worker_registry)),
                selected_source_route: Some(wire_route(v.source)),
                selected_execution_route: Some(wire_route(v.selected.execution_route)),
                applied: Some(crate::codec::wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                expires_at: Some(wire_time(v.expires_at)),
                task_revision: Some(v.selected.task_revision),
                selected_worker: Some(wire::WorkerProcessFence {
                    identity: Some(identity),
                    generation: Some(f.generation),
                    fencing_token: Some(f.token),
                }),
                worker_enrollment_revision: Some(v.selected.worker_enrollment_revision),
                worker_registration_revision: Some(v.selected.worker_registration_revision),
                attempt_sha256: exact.attempt_sha256.to_vec(),
                original_request_sha256: exact.request_sha256.to_vec(),
                admission_seal_sha256: exact.seal_sha256.to_vec(),
                original_control_epoch: Some(exact.original_control_epoch),
            };
            if observation.encoded_len() > 4096 {
                return Err(ReadFailure::Unavailable);
            }
            Ok(W::Observation(observation))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(owner::unavailable(e)));
        Ok(Response::new(wire::ReadWorkerExecutionAuthorityResponse {
            result: Some(result),
        }))
    }
}
