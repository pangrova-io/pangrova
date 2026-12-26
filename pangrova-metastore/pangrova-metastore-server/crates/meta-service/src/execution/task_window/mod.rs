//! Authenticated task windows share the already selected execution root and
//! trusted clock. Their request budget is independent of ordinary reads.
mod reply;
mod request;
#[cfg(test)]
mod tests;
mod transport;

use super::ExecutionOwnerService;
use crate::{
    codec::{required, time, wire_log, wire_time},
    transport::tls::certificate,
};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute, TypedResponse},
    root_directory_model::EXECUTION_OWNER_SCOPE,
    rpc as wire,
    state_model::GroupPlacementIdentity,
};
use meta_raft::{
    node::RunningGroup,
    state_machine::{
        read_deadline::ReadDeadline, ReadFailure, TaskWindowOperationStatus, TrustedReadClock,
    },
};
use std::{io, sync::Arc};
use tokio::sync::{Semaphore, SemaphorePermit};
use tonic::{Request, Response, Status};
use transport::TaskWindowTransport;

pub struct TaskWindowService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Semaphore,
}

fn admission(maximum_concurrent: usize) -> io::Result<Semaphore> {
    if !(1..=64).contains(&maximum_concurrent) {
        return Err(io::Error::other("invalid exact task window host authority"));
    }
    Ok(Semaphore::new(maximum_concurrent))
}

fn admit<'a, T>(
    slots: &'a Semaphore,
    request: &Request<T>,
) -> Result<([u8; 32], SemaphorePermit<'a>), Status> {
    let caller = certificate(request)?;
    let permit = slots
        .try_acquire()
        .map_err(|_| Status::resource_exhausted("task window admission"))?;
    Ok((caller, permit))
}

fn start(
    clock: &dyn TrustedReadClock,
    root: &GroupPlacementIdentity,
    route: &MetaScopeRoute,
    absolute: InstantValue,
) -> Result<ReadDeadline, ReadFailure> {
    let deadline = ReadDeadline::for_request(clock, absolute)?;
    // Only this local root owns the task authority. Never route a user
    // operation to another hosted group or to an address from the request.
    if route.scope_id != EXECUTION_OWNER_SCOPE
        || route.cluster_incarnation != root.cluster_incarnation
        || route.group_id != root.group_id
    {
        return Err(ReadFailure::StaleRoute);
    }
    Ok(deadline)
}

impl TaskWindowService {
    pub fn new(execution: &ExecutionOwnerService, maximum_concurrent: usize) -> io::Result<Self> {
        // ExecutionOwnerService::new has checked the exact Arc identity
        // against all of the host's recovered placements.
        Ok(Self {
            root: execution.root.clone(),
            clock: execution.clock.clone(),
            admission: admission(maximum_concurrent)?,
        })
    }

    pub fn into_server(self) -> TaskWindowTransport<Self> {
        TaskWindowTransport::new(self)
    }
}

#[tonic::async_trait]
impl wire::task_window_service_server::TaskWindowService for TaskWindowService {
    async fn mutate_task_window(
        &self,
        request: Request<wire::TaskWindowMutationRequest>,
    ) -> Result<Response<wire::TaskWindowMutationResponse>, Status> {
        use wire::task_window_mutation_response::Result as R;
        let (certificate, _permit) = admit(&self.admission, &request)?;
        let (route, intent, digest) = request::mutation(request.into_inner())?;
        let result = async {
            let clock = self.clock.as_ref();
            let deadline = start(
                clock,
                self.root.placement(),
                &route,
                intent.absolute_deadline,
            )?;
            let (result, publication, clock) = self
                .root
                .mutate_task_window(
                    route,
                    intent,
                    digest,
                    certificate,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            match result {
                TypedResponse::TaskWindow(receipt) => {
                    // Losing authorization after commit leaves the outcome unknown to
                    // the caller. It cannot turn a committed command into a rejection.
                    let receipt = reply::receipt(receipt, || publication.check(clock.as_ref()))
                        .map_err(|error| match error {
                            ReadFailure::PermissionDenied => ReadFailure::Unavailable,
                            other => other,
                        })?;
                    Ok(R::Receipt(receipt))
                }
                TypedResponse::TaskWindowRejected { reason, .. } => {
                    Ok(R::Unavailable(reply::rejection(reason)))
                }
                TypedResponse::NotAdmitted { .. } => Ok(R::Unavailable(reply::unavailable(4))),
                TypedResponse::ArchiveUnavailable { .. } => {
                    Ok(R::Unavailable(reply::unavailable(14)))
                }
                _ => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|error| R::Unavailable(reply::failure(error)));
        Ok(Response::new(wire::TaskWindowMutationResponse {
            result: Some(result),
        }))
    }

    async fn resolve_task_window(
        &self,
        request: Request<wire::ResolveTaskWindowRequest>,
    ) -> Result<Response<wire::ResolveTaskWindowResponse>, Status> {
        use wire::resolve_task_window_response::Result as R;
        let (certificate, _permit) = admit(&self.admission, &request)?;
        let value = request.into_inner();
        let absolute = time(required(
            value.status_deadline,
            "task window status deadline",
        )?)?;
        let (route, intent, digest) =
            request::mutation(required(value.original, "original task window mutation")?)?;
        let operation_id = intent.operation_id.clone();
        let result = async {
            let clock = self.clock.as_ref();
            // Keep the original intent intact, even past its submission deadline.
            let deadline = start(clock, self.root.placement(), &route, absolute)?;
            let (result, publication, clock) = self
                .root
                .resolve_task_window(
                    route,
                    intent,
                    digest,
                    certificate,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            match result {
                TaskWindowOperationStatus::Receipt(receipt) => {
                    Ok(R::Receipt(reply::receipt(receipt, || {
                        publication.check(clock.as_ref())
                    })?))
                }
                TaskWindowOperationStatus::KnownMissing { applied, observed } => {
                    let proof = wire::TaskWindowMissing {
                        operation_id,
                        intent_sha256: digest.to_vec(),
                        applied: Some(wire_log(applied)),
                        observed_at: Some(wire_time(observed)),
                    };
                    publication.check(clock.as_ref())?;
                    Ok(R::Missing(proof))
                }
                TaskWindowOperationStatus::Unavailable => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|error| R::Unavailable(reply::failure(error)));
        Ok(Response::new(wire::ResolveTaskWindowResponse {
            result: Some(result),
        }))
    }

    async fn read_task_window(
        &self,
        request: Request<wire::ReadTaskWindowRequest>,
    ) -> Result<Response<wire::ReadTaskWindowResponse>, Status> {
        use wire::read_task_window_response::Result as R;
        let (certificate, _permit) = admit(&self.admission, &request)?;
        let (route, identity, absolute) = request::read(request.into_inner())?;
        let result = async {
            let clock = self.clock.as_ref();
            let deadline = start(clock, self.root.placement(), &route, absolute)?;
            let (result, publication) = self
                .root
                .read_task_window(
                    route.clone(),
                    identity,
                    certificate,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            let value = match result {
                Some((snapshot, applied, observed)) => {
                    R::Observation(reply::observation(route, applied, observed, snapshot)?)
                }
                None => R::Absent(wire::TaskWindowKnownAbsent {}),
            };
            publication.check(clock)?;
            Ok(value)
        }
        .await
        .unwrap_or_else(|error| R::Unavailable(reply::failure(error)));
        Ok(Response::new(wire::ReadTaskWindowResponse {
            result: Some(result),
        }))
    }
}
