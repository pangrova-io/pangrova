//! Enforce separate request limits before tonic allocates decoded messages.
use meta_protocol::{
    rpc::task_window_service_server::{TaskWindowService as Rpc, TaskWindowServiceServer},
    task_window_model::MAX_TASK_WINDOW_INTENT_BYTES,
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

const MUTATE_PATH: &str = "/pangrova.protocol.meta.v1.TaskWindowService/MutateTaskWindow";
const RESOLVE_PATH: &str = "/pangrova.protocol.meta.v1.TaskWindowService/ResolveTaskWindow";
const READ_PATH: &str = "/pangrova.protocol.meta.v1.TaskWindowService/ReadTaskWindow";
pub(super) const TASK_WINDOW_MUTATE_REQUEST_BYTES: usize = MAX_TASK_WINDOW_INTENT_BYTES + 8 * 1024;
pub(super) const TASK_WINDOW_RESOLVE_REQUEST_BYTES: usize =
    TASK_WINDOW_MUTATE_REQUEST_BYTES + 4 * 1024;
pub(super) const TASK_WINDOW_READ_REQUEST_BYTES: usize = 16 * 1024;
pub(super) const TASK_WINDOW_REPLY_BYTES: usize = 64 * 1024;

pub struct TaskWindowTransport<T: Rpc> {
    mutate: TaskWindowServiceServer<T>,
    resolve: TaskWindowServiceServer<T>,
    read: TaskWindowServiceServer<T>,
}
impl<T: Rpc> Clone for TaskWindowTransport<T> {
    fn clone(&self) -> Self {
        Self {
            mutate: self.mutate.clone(),
            resolve: self.resolve.clone(),
            read: self.read.clone(),
        }
    }
}
impl<T: Rpc> TaskWindowTransport<T> {
    pub(super) fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            mutate: TaskWindowServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(TASK_WINDOW_MUTATE_REQUEST_BYTES)
                .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES),
            resolve: TaskWindowServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(TASK_WINDOW_RESOLVE_REQUEST_BYTES)
                .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES),
            read: TaskWindowServiceServer::from_arc(inner)
                .max_decoding_message_size(TASK_WINDOW_READ_REQUEST_BYTES)
                .max_encoding_message_size(TASK_WINDOW_REPLY_BYTES),
        }
    }
}
impl<T: Rpc> NamedService for TaskWindowTransport<T> {
    const NAME: &'static str = <TaskWindowServiceServer<T> as NamedService>::NAME;
}
impl<T: Rpc, B> Service<http::Request<B>> for TaskWindowTransport<T>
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
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        match request.uri().path() {
            MUTATE_PATH => self.mutate.call(request),
            RESOLVE_PATH => self.resolve.call(request),
            READ_PATH => self.read.call(request),
            _ => self.mutate.call(request),
        }
    }
}
