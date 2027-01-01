//! Apply a smaller limit to Worker execution proofs before decoding.
use crate::transport::{LARGE_WIRE_BYTES, ORDINARY_WIRE_BYTES};
use meta_protocol::rpc::execution_owner_service_server::{
    ExecutionOwnerService as ExecutionRpc, ExecutionOwnerServiceServer,
};
use std::{
    convert::Infallible,
    sync::Arc,
    task::{Context, Poll},
};
use tonic::{
    body::Body as TonicBody,
    codegen::{http, Body, BoxFuture, Service, StdError},
    server::NamedService,
};

const WORKER_PROOF_PATH: &str =
    "/pangrova.protocol.meta.v1.ExecutionOwnerService/ReadWorkerExecutionAuthority";
pub(super) const WORKER_PROOF_BYTES: usize = 4096;
pub(super) const WORKER_MRD_REQUEST_BYTES: usize = 24 * 1024;
pub(super) const WORKER_MRD_PROOF_BYTES: usize = 128 * 1024;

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
    pub(super) fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            original: ExecutionOwnerServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_WIRE_BYTES)
                .max_encoding_message_size(LARGE_WIRE_BYTES),
            worker: ExecutionOwnerServiceServer::from_arc(inner)
                .max_decoding_message_size(WORKER_MRD_REQUEST_BYTES)
                .max_encoding_message_size(WORKER_MRD_PROOF_BYTES),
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
