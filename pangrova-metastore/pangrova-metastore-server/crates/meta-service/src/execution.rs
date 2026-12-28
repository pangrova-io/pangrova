//! The actual canonical internal ExecutionAnchor RPC. It has no generic KV
//! or caller actor, and uses the same selected live Raft owners.
mod codec;
mod task {
    pub(super) mod window;
}
mod transport;
mod worker;
use crate::codec::{
    invalid, post_commit_failure, required, route, time, wire_log, wire_route, wire_time,
};
use meta_protocol::rpc as wire;
use meta_raft::{
    node::RunningGroup,
    replica::{AnchorRequest, ReadDeadline, ReadFailure, TrustedReadClock},
};
use std::{collections::BTreeMap, io, sync::Arc};
pub use task::window::TaskWindowService;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
use transport::ExecutionOwnerTransport;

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
        let cert = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let route = route(required(w.route, "route presence")?)?;
        let request = AnchorRequest {
            route: route.clone(),
            execution_id: w.execution_id,
            absolute_deadline: time(required(w.absolute_deadline, "absolute deadline presence")?)?,
            minimum_applied_revision: w.minimum_applied_revision,
        };
        if request.minimum_applied_revision == Some(0)
            || meta_protocol::state::anchor_key(1, &route.scope_id, &request.execution_id).is_err()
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
                    meta_protocol::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec(),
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
                    Some(a) => Value::Live(codec::anchor(a)),
                }),
            };
            publication.check(self.clock.as_ref())?;
            Ok(W::Observation(response))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(codec::unavailable(e)));
        Ok(Response::new(wire::ReadCurrentExecutionAnchorResponse {
            result: Some(result),
        }))
    }
    async fn mutate_execution_owner(
        &self,
        request: Request<wire::ExecutionOwnerMutationRequest>,
    ) -> Result<Response<wire::ExecutionOwnerMutationResponse>, Status> {
        use meta_protocol::{command::TypedResponse, execution::owner::ExecutionOwnerRejection};

        use wire::execution_owner_mutation_response::Result as W;
        let certificate = crate::transport::certificate(&request)?;
        let (route, intent, digest) = codec::mutation(request.into_inner())?;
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
                    let receipt = codec::receipt(r, || publication.check(clock.as_ref()))
                        .map_err(post_commit_failure)?;
                    Ok(W::Receipt(receipt))
                }
                TypedResponse::ScheduledQualityScan {
                    operation_id,
                    intent_sha256,
                    applied_revision,
                    next,
                } => {
                    let scan = wire::ScheduledQualityScan {
                        operation_id,
                        intent_sha256: intent_sha256.to_vec(),
                        applied_revision: Some(applied_revision),
                        next: next.map(codec::quality_cursor),
                    };
                    publication.check(clock.as_ref())?;
                    Ok(W::ScheduledQualityScan(scan))
                }
                TypedResponse::ExecutionOwnerRejected { reason, .. } => {
                    Ok(W::Rejected(codec::rejection(reason)))
                }
                TypedResponse::NotAdmitted { .. } => Ok(W::Rejected(codec::rejection(
                    ExecutionOwnerRejection::Capacity,
                ))),
                _ => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(codec::unavailable(e)));
        Ok(Response::new(wire::ExecutionOwnerMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_execution_owner(
        &self,
        request: Request<wire::ResolveExecutionOwnerRequest>,
    ) -> Result<Response<wire::ResolveExecutionOwnerResponse>, Status> {
        use meta_raft::replica::ExecutionOperationStatus;

        use wire::resolve_execution_owner_response::Result as W;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let absolute = time(required(w.status_deadline, "status deadline")?)?;
        let (route, intent, digest) =
            codec::mutation(required(w.original, "original execution mutation")?)?;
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
                ExecutionOperationStatus::Receipt(r) => Ok(W::Receipt(codec::receipt(r, || {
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
        .unwrap_or_else(|e| W::Unavailable(codec::unavailable(e)));
        Ok(Response::new(wire::ResolveExecutionOwnerResponse {
            result: Some(result),
        }))
    }
    async fn read_maintenance_term(
        &self,
        request: Request<wire::ReadMaintenanceTermRequest>,
    ) -> Result<Response<wire::ReadMaintenanceTermResponse>, Status> {
        use wire::{
            maintenance_term_observation::Value, read_maintenance_term_response::Result as W,
        };
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "maintenance route")?)?;
        let absolute = time(required(w.absolute_deadline, "maintenance deadline")?)?;
        if r.scope_id != meta_protocol::root::directory::EXECUTION_OWNER_SCOPE {
            return Err(invalid("exact maintenance execution scope"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let (v, publication) = self
                .root
                .read_maintenance_term(r.clone(), certificate, d, self.clock.clone())
                .await?;
            let value = match v.term {
                None => Value::Missing(wire::CurrentAnchorAbsent {}),
                Some(term) => Value::Term(codec::maintenance_term(term)),
            };
            let observation = wire::MaintenanceTermObservation {
                route: Some(wire_route(r)),
                applied: Some(wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                value: Some(value),
            };
            publication.check(self.clock.as_ref())?;
            Ok(W::Observation(observation))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(codec::unavailable(e)));
        Ok(Response::new(wire::ReadMaintenanceTermResponse {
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
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "execution owner route")?)?;
        let execution_id = w.execution_id;
        let absolute = time(required(w.absolute_deadline, "execution deadline")?)?;
        if r.scope_id != meta_protocol::root::directory::EXECUTION_OWNER_SCOPE
            || meta_protocol::state::execution_owner_scope(&execution_id)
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
                    coordinator_work: a.coordinator_work.map(codec::coordinator_work),
                    anchor: Some(codec::anchor(a.anchor)),
                    version: Some(a.version),
                    recovery_drain_state: Some(a.recovery_drain_state.into()),
                    retired: Some(a.retired),
                }),
            };
            let observation = wire::ExecutionOwnershipObservation {
                route: Some(wire_route(r)),
                execution_id,
                applied: Some(wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                retirement_ready: Some(v.retirement_ready),
                value: Some(value),
            };
            publication.check(self.clock.as_ref())?;
            Ok(W::Observation(observation))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(codec::unavailable(e)));
        Ok(Response::new(wire::ReadExecutionOwnershipResponse {
            result: Some(result),
        }))
    }
}
