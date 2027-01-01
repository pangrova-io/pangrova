//! Sole generated Worker Registry service over actual selected owners. List
//! continuations are one-use; watches never retain a Raft writer or a cache.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedResponse},
    rpc as wire,
    worker::WORKER_REGISTRY_SCOPE,
};
use meta_raft::{
    node::RunningGroup,
    replica::{
        ReadDeadline, ReadFailure, TrustedReadClock, WorkerListSession, WorkerOperationStatus,
        WorkerPoint, WorkerPointRequest, WorkerPrivatePeerRequest, WorkerTelemetryRequest,
    },
};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
};

use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
mod codec;
mod pages;
mod samples;
mod telemetry;
mod transport;

use self::{codec as c, samples::WorkerSoftTelemetryStore};
use super::watch;
use crate::{
    codec::{invalid, required, route, time},
    transport::{ReadCursorSeal, LARGE_WIRE_BYTES as WIRE_MAX},
};
pub(crate) use codec::wire_fence as wire_worker_fence;
use transport::WorkerRegistryTransport;
const WIRE_OVERHEAD: usize = 16 * 1024;
struct SavedList {
    session: WorkerListSession,
    certificate: [u8; 32],
    requested_deadline: InstantValue,
    max_members: usize,
    max_bytes: usize,
}
pub struct WorkerRegistryService {
    root: Arc<RunningGroup>,
    groups: Arc<BTreeMap<Vec<u8>, Arc<RunningGroup>>>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
    list_slots: Arc<Semaphore>,
    lists: Arc<Mutex<BTreeMap<[u8; 32], SavedList>>>,
    telemetry: Mutex<WorkerSoftTelemetryStore>,
    list_max: usize,
    scan_bytes: usize,
    seal: Arc<ReadCursorSeal>,
}
impl WorkerRegistryService {
    pub fn into_server(self) -> WorkerRegistryTransport<Self> {
        WorkerRegistryTransport::new(self)
    }

    pub fn new(
        root: Arc<RunningGroup>,
        groups: Vec<Arc<RunningGroup>>,
        max_groups: usize,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
        list_max: usize,
        scan_bytes: usize,
        seal: Arc<ReadCursorSeal>,
        tasks: crate::task::TaskGroup,
    ) -> io::Result<Self> {
        if groups.is_empty()
            || groups.len() > max_groups
            || list_max == 0
            || list_max > 1024
            || scan_bytes == 0
            || admission.is_closed()
        {
            return Err(io::Error::other("invalid Worker service capacity"));
        }
        let mut group_map = BTreeMap::new();
        for group in groups {
            if group.placement().cluster_incarnation != root.placement().cluster_incarnation
                || group_map
                    .insert(group.placement().group_id.clone(), group)
                    .is_some()
            {
                return Err(io::Error::other("invalid actual Worker group roster"));
            }
        }
        if group_map
            .get(&root.placement().group_id)
            .is_none_or(|g| !Arc::ptr_eq(g, &root))
        {
            return Err(io::Error::other(
                "Worker root is not exact actual host owner",
            ));
        }
        let lists = Arc::new(Mutex::new(BTreeMap::<[u8; 32], SavedList>::new()));
        let weak = Arc::downgrade(&lists);
        let trusted = clock.clone();
        tasks.spawn(
            "worker_session_reaper",
            move |mut cancellation| async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
                loop {
                    tokio::select! {
                        biased;
                        _ = cancellation.stopped() => break,
                        _ = interval.tick() => {}
                    }
                    let Some(active) = weak.upgrade() else { break };
                    if let Ok(mut m) = active.lock() {
                        // A clock fault clears all sessions before returning the error.
                        let _ = watch::clean_sessions(trusted.as_ref(), &mut m, |entry| {
                            entry.session.cursor_deadline()
                        });
                    };
                }
            },
        )?;
        Ok(Self {
            root,
            groups: Arc::new(group_map),
            clock,
            admission,
            list_slots: Arc::new(Semaphore::new(list_max)),
            lists,
            telemetry: Mutex::new(WorkerSoftTelemetryStore::new()),
            list_max,
            scan_bytes,
            seal,
        })
    }
    fn target(&self, r: &MetaScopeRoute) -> Result<Arc<RunningGroup>, ReadFailure> {
        if r.scope_id != WORKER_REGISTRY_SCOPE
            || r.cluster_incarnation != self.root.placement().cluster_incarnation
        {
            return Err(ReadFailure::StaleRoute);
        }
        self.groups
            .get(&r.group_id)
            .cloned()
            .ok_or(ReadFailure::StaleRoute)
    }
    async fn coordinator(&self, d: ReadDeadline) -> Result<Arc<RunningGroup>, ReadFailure> {
        let r = self
            .root
            .read_directory_scope(
                meta_protocol::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec(),
                d,
                self.clock.clone(),
            )
            .await?;
        self.groups
            .get(&r.home_group_id)
            .cloned()
            .ok_or(ReadFailure::Unavailable)
    }
    fn seal_cursor(
        &self,
        mut cursor: wire::WorkerWatchCursor,
        actor: &meta_raft::replica::WorkerReadActorIdentity,
        observed: InstantValue,
        expiry: InstantValue,
        deadline: ReadDeadline,
    ) -> Result<wire::WorkerWatchCursor, ReadFailure> {
        cursor.sealed_token = self
            .seal
            .issue(
                &cursor,
                actor,
                observed,
                expiry,
                self.clock.now().map_err(|_| ReadFailure::Unavailable)?,
                deadline,
            )
            .map_err(|_| ReadFailure::DeadlineExceeded)?;
        Ok(cursor)
    }
    fn clean_lists(&self, lists: &mut BTreeMap<[u8; 32], SavedList>) -> Result<(), ReadFailure> {
        watch::clean_sessions(self.clock.as_ref(), lists, |entry| {
            entry.session.cursor_deadline()
        })
    }
}
impl WorkerRegistryService {
    async fn mutate_exact(
        &self,
        request: Request<wire::WorkerMutationRequest>,
        registration: bool,
    ) -> Result<Response<wire::WorkerMutationResponse>, Status> {
        use wire::worker_mutation_response::Result as R;
        let cert = crate::transport::certificate(&request)?;
        let (r, intent, digest) = c::mutation(request.into_inner())?;
        if matches!(
            &intent.action,
            meta_protocol::worker::WorkerAction::Register { .. }
        ) != registration
        {
            return Err(invalid("wrong exact Worker mutation transport action"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;
            let target = self.target(&r)?;
            if !Arc::ptr_eq(&target, &self.root) {
                return Err(ReadFailure::StaleRoute);
            }
            let (reply, publication, clock) = target
                .mutate_worker(r, intent, digest, cert, d, self.clock.clone())
                .await?;
            let TypedResponse::Worker(receipt) = reply else {
                return Err(ReadFailure::Unavailable);
            };
            let result = R::Receipt(c::receipt(receipt));
            publication
                .check(clock.as_ref())
                .map_err(crate::codec::post_commit_failure)?;
            Ok(result)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::WorkerMutationResponse {
            result: Some(result),
        }))
    }
}
#[tonic::async_trait]
impl wire::worker_registry_service_server::WorkerRegistryService for WorkerRegistryService {
    async fn mutate_worker(
        &self,
        request: Request<wire::WorkerMutationRequest>,
    ) -> Result<Response<wire::WorkerMutationResponse>, Status> {
        self.mutate_exact(request, false).await
    }
    async fn mutate_worker_registration(
        &self,
        request: Request<wire::WorkerMutationRequest>,
    ) -> Result<Response<wire::WorkerMutationResponse>, Status> {
        self.mutate_exact(request, true).await
    }
    async fn resolve_worker_operation(
        &self,
        request: Request<wire::ResolveWorkerOperationRequest>,
    ) -> Result<Response<wire::ResolveWorkerOperationResponse>, Status> {
        use wire::resolve_worker_operation_response::Result as R;
        let cert = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let digest = crate::codec::require_sha256_bytes(w.intent_sha256)?;
        let op = w.operation_id;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            if !Arc::ptr_eq(&target, &self.root) {
                return Err(ReadFailure::StaleRoute);
            }
            let (status, publication, clock) = target
                .resolve_worker_operation(r, op.clone(), digest, cert, d, self.clock.clone())
                .await?;
            let result = match status {
                WorkerOperationStatus::Receipt(receipt) => R::Receipt(c::receipt(receipt)),
                WorkerOperationStatus::KnownMissing { revision } => {
                    R::Absent(wire::WorkerReceiptAbsent {
                        cut: Some(watch::cut(revision)),
                        operation_id: op,
                        intent_sha256: digest.to_vec(),
                    })
                }
                WorkerOperationStatus::Unavailable => return Err(ReadFailure::Unavailable),
            };
            publication.check(clock.as_ref())?;
            Ok(result)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ResolveWorkerOperationResponse {
            result: Some(result),
        }))
    }
    async fn get_worker(
        &self,
        request: Request<wire::GetWorkerRequest>,
    ) -> Result<Response<wire::GetWorkerResponse>, Status> {
        use wire::{get_worker_response::Result as R, worker_point_observation::Value as V};
        let cert = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let worker_id = w.worker_id;
        let expected = w.expected.map(c::fence).transpose()?;
        let minimum = w.minimum_applied.map(crate::codec::log).transpose()?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            let coordinator = self.coordinator(d).await?;
            let request = WorkerPointRequest {
                route: r,
                worker_id: worker_id.clone(),
                expected,
                minimum,
            };
            let v = target
                .read_worker_point(
                    &self.root,
                    &coordinator,
                    request,
                    cert,
                    d,
                    self.clock.clone(),
                )
                .await?;
            let value = match v.point {
                WorkerPoint::KnownAbsent => V::Absent(wire::WorkerKnownAbsent {}),
                WorkerPoint::Fenced { expected } => V::Fenced(c::fenced(expected)),
                WorkerPoint::Member(o) => V::Member(
                    c::member(o.member, o.transport_fenced)
                        .map_err(|_| ReadFailure::Unavailable)?,
                ),
            };
            let point = wire::WorkerPointObservation {
                cut: Some(watch::cut(v.revision)),
                worker_id,
                value: Some(value),
            };
            v.publication.check(self.clock.as_ref())?;
            Ok(R::Observation(point))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::GetWorkerResponse {
            result: Some(result),
        }))
    }
    async fn report_worker_soft_telemetry(
        &self,
        request: Request<wire::ReportWorkerSoftTelemetryRequest>,
    ) -> Result<Response<wire::ReportWorkerSoftTelemetryResponse>, Status> {
        self.report_telemetry(request).await
    }
    async fn read_worker_soft_telemetry(
        &self,
        request: Request<wire::ReadWorkerSoftTelemetryRequest>,
    ) -> Result<Response<wire::ReadWorkerSoftTelemetryResponse>, Status> {
        self.read_telemetry(request).await
    }
    async fn verify_worker_telemetry_peer(
        &self,
        request: Request<wire::VerifyWorkerTelemetryPeerRequest>,
    ) -> Result<Response<wire::VerifyWorkerTelemetryPeerResponse>, Status> {
        use wire::verify_worker_telemetry_peer_response::Result as R;
        let cert = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "route")?)?;
        let absolute = time(required(w.absolute_deadline, "deadline")?)?;
        let original_leaf_sha256 = crate::codec::require_sha256_bytes(w.original_leaf_sha256)?;
        let expected = c::identity(required(w.expected, "expected original worker")?);
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            let coordinator = self.coordinator(d).await?;
            let v = target
                .verify_worker_telemetry(
                    &self.root,
                    &coordinator,
                    WorkerTelemetryRequest {
                        route: r,
                        original_leaf_sha256,
                        expected,
                        absolute_deadline: absolute,
                    },
                    cert,
                    d,
                    self.clock.clone(),
                )
                .await?;
            let cut = c::peer_identity_cut(&v);
            Ok(R::Grant(wire::WorkerTelemetryPeerGrant {
                cut: Some(cut),
                lease: Some(c::lease(v.lease)),
                original_leaf_sha256: v.original_leaf_sha256.to_vec(),
                root_authority_epoch: Some(v.root_authority_epoch),
                root_applied: Some(crate::codec::wire_log(v.root_applied)),
                root_enrollment_revision: Some(v.root_enrollment_revision),
            }))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::VerifyWorkerTelemetryPeerResponse {
            result: Some(result),
        }))
    }
    async fn verify_worker_private_peer(
        &self,
        request: Request<wire::VerifyWorkerPrivatePeerRequest>,
    ) -> Result<Response<wire::VerifyWorkerPrivatePeerResponse>, Status> {
        use wire::verify_worker_private_peer_response::Result as R;
        let cert = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.route, "private Worker registry route")?)?;
        let absolute = time(required(w.absolute_deadline, "private peer deadline")?)?;
        let original_leaf_sha256 = crate::codec::require_sha256_bytes(w.original_leaf_sha256)?;
        let expected = w.expected.map(c::identity);
        if !matches!(w.purpose, 1 | 2) {
            return Err(invalid("explicit private existing operation purpose"));
        }
        let purpose = w.purpose;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let target = self.target(&r)?;
            let coordinator = self.coordinator(d).await?;
            let v = target
                .verify_worker_private(
                    &self.root,
                    &coordinator,
                    WorkerPrivatePeerRequest {
                        route: r,
                        original_leaf_sha256,
                        expected,
                        absolute_deadline: absolute,
                    },
                    cert,
                    d,
                    self.clock.clone(),
                )
                .await?;
            let cut = c::peer_identity_cut(&v);
            Ok(R::Observation(wire::WorkerPrivatePeerObservation {
                cut: Some(cut),
                lease: Some(c::lease(v.lease)),
                original_leaf_sha256: v.original_leaf_sha256.to_vec(),
                root_authority_epoch: Some(v.root_authority_epoch),
                root_applied: Some(crate::codec::wire_log(v.root_applied)),
                root_enrollment_revision: Some(v.root_enrollment_revision),
                capability_inventory_sha256: v.inventory_sha256.to_vec(),
                coordinator: Some(super::wire_coordinator_fence(v.coordinator_fence)),
                purpose,
            }))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::VerifyWorkerPrivatePeerResponse {
            result: Some(result),
        }))
    }
    async fn list_workers(
        &self,
        request: Request<wire::ListWorkersRequest>,
    ) -> Result<Response<wire::ListWorkersResponse>, Status> {
        self.list_page(request).await
    }
    type WatchWorkersStream =
        tokio_stream::wrappers::ReceiverStream<Result<wire::WatchWorkersResponse, Status>>;
    async fn watch_workers(
        &self,
        request: Request<wire::WatchWorkersRequest>,
    ) -> Result<Response<Self::WatchWorkersStream>, Status> {
        self.watch_pages(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::{wire::worker_unavailable::Reason, ReadFailure};
    use crate::codec::{post_commit_failure, worker_unavailable};

    #[test]
    fn worker_receipt_expiry_cannot_report_a_definitive_denial_after_commit() {
        let expired = ReadFailure::PermissionDenied;
        assert_eq!(
            worker_unavailable(expired).reason,
            Reason::PermissionDenied as i32
        );
        assert_eq!(
            worker_unavailable(post_commit_failure(expired)).reason,
            Reason::Unavailable as i32
        );
        assert_eq!(
            worker_unavailable(post_commit_failure(ReadFailure::DeadlineExceeded)).reason,
            Reason::DeadlineExceeded as i32
        );
    }
}
