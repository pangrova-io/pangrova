//! Only mutation and resolution accept command-sized requests. All
//! decoder variants share the same service, admission and claim key.
use crate::transport::ORDINARY_WIRE_BYTES as ORDINARY_BYTES;
use meta_protocol::rpc::query_journal_service_server::{
    QueryJournalService as JournalRpc, QueryJournalServiceServer,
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

const MUTATE_PATH: &str = "/pangrova.protocol.meta.v1.QueryJournalService/MutateQueryJournal";
const RESOLVE_PATH: &str = "/pangrova.protocol.meta.v1.QueryJournalService/ResolveQueryJournal";
const FRAME_PATH: &str =
    "/pangrova.protocol.meta.v1.QueryJournalService/ReadQueryJournalAcceptedFrame";
pub(super) const COMMAND_BYTES: usize =
    meta_protocol::journal::command::MAX_JOURNAL_COMMAND_BYTES + 4096;
// Bounded sealed canonical body plus its wrapper and token.
pub(super) const FRAME_BYTES: usize = ORDINARY_BYTES + 1024;

pub struct QueryJournalTransport<T: JournalRpc> {
    ordinary: QueryJournalServiceServer<T>,
    frame: QueryJournalServiceServer<T>,
    command: QueryJournalServiceServer<T>,
}

impl<T: JournalRpc> Clone for QueryJournalTransport<T> {
    fn clone(&self) -> Self {
        Self {
            ordinary: self.ordinary.clone(),
            frame: self.frame.clone(),
            command: self.command.clone(),
        }
    }
}

impl<T: JournalRpc> QueryJournalTransport<T> {
    pub(super) fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            ordinary: QueryJournalServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(COMMAND_BYTES),
            frame: QueryJournalServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(FRAME_BYTES)
                .max_encoding_message_size(COMMAND_BYTES),
            command: QueryJournalServiceServer::from_arc(inner)
                .max_decoding_message_size(COMMAND_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
        }
    }
}

impl<T: JournalRpc> NamedService for QueryJournalTransport<T> {
    const NAME: &'static str = <QueryJournalServiceServer<T> as NamedService>::NAME;
}

impl<T: JournalRpc, B> Service<http::Request<B>> for QueryJournalTransport<T>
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
        match req.uri().path() {
            MUTATE_PATH | RESOLVE_PATH => self.command.call(req),
            FRAME_PATH => self.frame.call(req),
            _ => self.ordinary.call(req),
        }
    }
}
