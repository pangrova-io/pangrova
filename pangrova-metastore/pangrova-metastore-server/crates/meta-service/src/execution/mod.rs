//! The actual canonical internal ExecutionAnchor RPC. It has no generic KV
//! or caller actor, and uses the same selected live Raft owners.
mod owner;
mod task_window;
mod worker;
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::rpc as wire;
use meta_raft::{
    node::RunningGroup,
    state_machine::{read_deadline::ReadDeadline, AnchorRequest, ReadFailure, TrustedReadClock},
};
use std::{collections::BTreeMap, io, sync::Arc};
pub use task_window::TaskWindowService;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

// The proposal already committed. Losing authorization while encoding
// its receipt cannot turn an unknown outcome into a definite rejection.
fn post_commit_failure(error: ReadFailure) -> ReadFailure {
    match error {
        ReadFailure::PermissionDenied => ReadFailure::Unavailable,
        other => other,
    }
}

pub struct ExecutionOwnerService {
    root: Arc<RunningGroup>,
    groups: BTreeMap<Vec<u8>, Arc<RunningGroup>>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl ExecutionOwnerService {
    pub fn into_server(self) -> ExecutionOwnerTransport<Self> {
        ExecutionOwnerTransport::new(self)
    }
    /// The supervisor supplies only its authenticated, already recovered
    /// actual group handles. A stale/missing local group is unavailable; never
    /// redirect to an arbitrary requester-provided endpoint. Fresh root
    /// routing is rechecked by the actual read, including the registry group.
    pub fn new(
        root: Arc<RunningGroup>,
        groups: Vec<Arc<RunningGroup>>,
        max_groups: usize,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
    ) -> io::Result<Self> {
        let cluster = &root.placement().cluster_incarnation;
        if max_groups == 0
            || groups.is_empty()
            || groups.len() > max_groups
            || admission.is_closed()
        {
            return Err(io::Error::other("invalid exact anchor host authority"));
        }
        let mut map = BTreeMap::new();
        for group in groups {
            if group.placement().cluster_incarnation != *cluster
                || map
                    .insert(group.placement().group_id.clone(), group)
                    .is_some()
            {
                return Err(io::Error::other("duplicate or foreign actual group"));
            }
        }
        // Prevent supplying two actual local owners for the same placement.
        for group in [&root] {
            if map
                .get(&group.placement().group_id)
                .is_none_or(|owned| !Arc::ptr_eq(owned, group))
            {
                return Err(io::Error::other(
                    "authority group not the exact owned host group",
                ));
            }
        }
        Ok(Self {
            root,
            groups: map,
            clock,
            admission,
        })
    }
}
#[tonic::async_trait]
impl wire::execution_owner_service_server::ExecutionOwnerService for ExecutionOwnerService {
    async fn read_worker_execution_authority(
        &self,
        request: Request<wire::ReadWorkerExecutionAuthorityRequest>,
    ) -> Result<Response<wire::ReadWorkerExecutionAuthorityResponse>, Status> {
        self.original_worker_execution_authority(request).await
    }
    async fn read_current_execution_anchor(
        &self,
        request: Request<wire::ReadCurrentExecutionAnchorRequest>,
    ) -> Result<Response<wire::ReadCurrentExecutionAnchorResponse>, Status> {
        let cert = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let route = route(required(w.route, "route presence")?)?;
        let request = AnchorRequest {
            route: route.clone(),
            execution_id: w.execution_id,
            absolute_deadline: time(required(w.absolute_deadline, "absolute deadline presence")?)?,
            minimum_applied_revision: w.minimum_applied_revision,
        };
        if request.minimum_applied_revision == Some(0)
            || meta_protocol::state_model::anchor_key(1, &route.scope_id, &request.execution_id)
                .is_err()
        {
            return Err(invalid("invalid exact anchor identity or revision"));
        }
        use wire::{
            current_anchor_observation::Value, read_current_execution_anchor_response::Result as W,
        };
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let deadline =
                ReadDeadline::for_request(self.clock.as_ref(), request.absolute_deadline)?;
            let current_registry = self
                .root
                .read_directory_scope(
                    meta_protocol::coordinator_model::COORDINATOR_REGISTRY_SCOPE.to_vec(),
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            let registry = self
                .groups
                .get(&current_registry.home_group_id)
                .ok_or(ReadFailure::Unavailable)?;
            let target = self
                .groups
                .get(&route.group_id)
                .ok_or(ReadFailure::StaleRoute)?;
            let (observation, publication) = target
                .read_current_execution_anchor(
                    &self.root,
                    registry,
                    request,
                    cert,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            let response = wire::CurrentAnchorObservation {
                route: Some(wire_route(observation.route)),
                execution_id: observation.execution_id,
                applied_revision: Some(observation.applied_revision),
                observed_at: Some(wire_time(observation.observed_at)),
                value: Some(match observation.live {
                    None => Value::Absent(wire::CurrentAnchorAbsent {}),
                    Some(a) => Value::Live(owner::anchor(a)),
                }),
            };
            publication.check(self.clock.as_ref())?;
            Ok(W::Observation(response))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(owner::unavailable(e)));
        Ok(Response::new(wire::ReadCurrentExecutionAnchorResponse {
            result: Some(result),
        }))
    }
    async fn mutate_execution_owner(
        &self,
        request: Request<wire::ExecutionOwnerMutationRequest>,
    ) -> Result<Response<wire::ExecutionOwnerMutationResponse>, Status> {
        use meta_protocol::{
            command_model::TypedResponse, execution_owner_model::ExecutionOwnerRejection,
        };

        use wire::execution_owner_mutation_response::Result as W;
        let certificate = crate::transport::tls::certificate(&request)?;
        let (route, intent, digest) = owner::mutation(request.into_inner())?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;
            let (result, publication, clock) = self
                .root
                .mutate_execution_owner(route, intent, digest, certificate, d, self.clock.clone())
                .await?;
            match result {
                TypedResponse::ExecutionOwner(r) => {
                    let receipt = owner::receipt(r, || publication.check(clock.as_ref()))
                        .map_err(post_commit_failure)?;
                    Ok(W::Receipt(receipt))
                }
                TypedResponse::ExecutionOwnerRejected { reason, .. } => {
                    Ok(W::Rejected(owner::rejection(reason)))
                }
                TypedResponse::NotAdmitted { .. } => Ok(W::Rejected(owner::rejection(
                    ExecutionOwnerRejection::Capacity,
                ))),
                _ => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(owner::unavailable(e)));
        Ok(Response::new(wire::ExecutionOwnerMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_execution_owner(
        &self,
        request: Request<wire::ResolveExecutionOwnerRequest>,
    ) -> Result<Response<wire::ResolveExecutionOwnerResponse>, Status> {
        use meta_raft::state_machine::ExecutionOperationStatus;

        use wire::resolve_execution_owner_response::Result as W;
        let certificate = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let absolute = time(required(w.status_deadline, "status deadline")?)?;
        let (route, intent, digest) =
            owner::mutation(required(w.original, "original execution mutation")?)?;
        let operation_id = intent.operation_id.clone();
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let (result, publication, clock) = self
                .root
                .resolve_execution_owner(route, intent, digest, certificate, d, self.clock.clone())
                .await?;
            match result {
                ExecutionOperationStatus::Receipt(r) => Ok(W::Receipt(owner::receipt(r, || {
                    publication.check(clock.as_ref())
                })?)),
                ExecutionOperationStatus::KnownMissing {
                    applied: log,
                    observed,
                } => {
                    let proof = wire::ExecutionOwnerMissing {
                        operation_id,
                        intent_sha256: digest.to_vec(),
                        applied: Some(wire_log(log)),
                        observed_at: Some(wire_time(observed)),
                    };
                    publication.check(clock.as_ref())?;
                    Ok(W::Missing(proof))
                }
                ExecutionOperationStatus::Unavailable => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(owner::unavailable(e)));
        Ok(Response::new(wire::ResolveExecutionOwnerResponse {
            result: Some(result),
        }))
    }
    async fn read_execution_ownership(
        &self,
        request: Request<wire::ReadExecutionOwnershipRequest>,
    ) -> Result<Response<wire::ReadExecutionOwnershipResponse>, Status> {
        use wire::{
            execution_ownership_observation::Value, read_execution_ownership_response::Result as W,
        };
        let certificate = crate::transport::tls::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "execution owner route")?)?;
        let execution_id = w.execution_id;
        let absolute = time(required(w.absolute_deadline, "execution deadline")?)?;
        if r.scope_id != meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE
            || meta_protocol::state_model::execution_owner_scope(&execution_id)
                .map_err(|_| invalid("execution identity"))?
                != r.scope_id
        {
            return Err(invalid("exact execution scope"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let (v, publication) = self
                .root
                .read_execution_ownership(
                    r.clone(),
                    execution_id.clone(),
                    certificate,
                    d,
                    self.clock.clone(),
                )
                .await?;
            let value = match v.anchor {
                None => Value::Missing(wire::CurrentAnchorAbsent {}),
                Some(a) => Value::Owner(wire::PersistedExecutionOwnership {
                    anchor: Some(owner::anchor(a.anchor)),
                    version: Some(a.version),
                    recovery_drain_state: Some(a.recovery_drain_state.into()),
                }),
            };
            let observation = wire::ExecutionOwnershipObservation {
                route: Some(wire_route(r)),
                execution_id,
                applied: Some(wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                value: Some(value),
            };
            publication.check(self.clock.as_ref())?;
            Ok(W::Observation(observation))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(owner::unavailable(e)));
        Ok(Response::new(wire::ReadExecutionOwnershipResponse {
            result: Some(result),
        }))
    }
}

// The existing original ExecutionOwner service, with a narrow predecode bound for the exact Worker selected proof.
use std::{
    convert::Infallible,
    task::{Context, Poll},
};
use tonic::{
    body::Body as TonicBody,
    codegen::{http, Body, BoxFuture, Service, StdError},
    server::NamedService,
};
use wire::execution_owner_service_server::{
    ExecutionOwnerService as ExecutionRpc, ExecutionOwnerServiceServer,
};
const WORKER_PROOF_PATH: &str =
    "/pangrova.protocol.meta.v1.ExecutionOwnerService/ReadWorkerExecutionAuthority";
const WORKER_PROOF_BYTES: usize = 4096;
pub struct ExecutionOwnerTransport<T: ExecutionRpc> {
    original: ExecutionOwnerServiceServer<T>,
    worker: ExecutionOwnerServiceServer<T>,
}
impl<T: ExecutionRpc> Clone for ExecutionOwnerTransport<T> {
    fn clone(&self) -> Self {
        Self {
            original: self.original.clone(),
            worker: self.worker.clone(),
        }
    }
}
impl<T: ExecutionRpc> ExecutionOwnerTransport<T> {
    pub fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            original: ExecutionOwnerServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(16 * 1024)
                .max_encoding_message_size(owner::BULK_REPLY_BYTES),
            worker: ExecutionOwnerServiceServer::from_arc(inner)
                .max_decoding_message_size(WORKER_PROOF_BYTES)
                .max_encoding_message_size(WORKER_PROOF_BYTES),
        }
    }
}
impl<T: ExecutionRpc> NamedService for ExecutionOwnerTransport<T> {
    const NAME: &'static str = <ExecutionOwnerServiceServer<T> as NamedService>::NAME;
}
impl<T: ExecutionRpc, B> Service<http::Request<B>> for ExecutionOwnerTransport<T>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        if req.uri().path() == WORKER_PROOF_PATH {
            self.worker.call(req)
        } else {
            self.original.call(req)
        }
    }
}
