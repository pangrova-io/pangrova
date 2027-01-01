//! Single actual authenticated root scope resolution. Returned routes are
//! observations only; every consumer operation independently reauthorizes.
use crate::codec::{required, route, time, wire_route, wire_time};
use crate::transport::ORDINARY_WIRE_BYTES;
use meta_protocol::rpc::{
    self as wire, root_directory_read_service_server::RootDirectoryReadServiceServer,
};
use meta_raft::{
    node::RunningGroup,
    replica::{ReadDeadline, ReadFailure, TrustedReadClock},
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

pub struct RootDirectoryReadService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}

impl RootDirectoryReadService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
    ) -> Self {
        Self {
            root,
            clock,
            admission,
        }
    }

    pub fn into_server(self) -> RootDirectoryReadServiceServer<Self> {
        RootDirectoryReadServiceServer::new(self)
            .max_decoding_message_size(ORDINARY_WIRE_BYTES)
            .max_encoding_message_size(ORDINARY_WIRE_BYTES)
    }
}

#[tonic::async_trait]
impl wire::root_directory_read_service_server::RootDirectoryReadService
    for RootDirectoryReadService
{
    async fn resolve_scope_route(
        &self,
        request: Request<wire::ResolveScopeRouteRequest>,
    ) -> Result<Response<wire::ResolveScopeRouteResponse>, Status> {
        use wire::resolve_scope_route_response::Result as W;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let r = route(required(w.root_route, "root route required")?)?;
        let absolute = time(required(w.absolute_deadline, "route deadline required")?)?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let v = self
                .root
                .resolve_directory_route(r, w.scope_id, certificate, d, self.clock.clone())
                .await?;
            Ok(W::Route(wire::ResolvedScopeRoute {
                route: Some(wire_route(v.route)),
                root_applied: Some(crate::codec::wire_log(v.root_applied)),
                group_membership: Some(crate::codec::wire_log(v.group_membership)),
                observed_at: Some(wire_time(v.observed_at)),
                expires_at: Some(wire_time(v.expires_at)),
            }))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ResolveScopeRouteResponse {
            result: Some(result),
        }))
    }
}
