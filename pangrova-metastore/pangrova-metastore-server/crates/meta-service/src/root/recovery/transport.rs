//! Emergency requests allow larger signed bodies. Both generated
//! decoders share the same service instance and admission.
use super::RootRecoveryService;
use crate::transport::ORDINARY_WIRE_BYTES;
use meta_protocol::rpc::root_recovery_control_service_server::RootRecoveryControlServiceServer;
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

const RECOVER_PATH: &str =
    "/pangrova.protocol.meta.v1.RootRecoveryControlService/RecoverRootAdministrator";
const RESOLVE_PATH: &str =
    "/pangrova.protocol.meta.v1.RootRecoveryControlService/ResolveRootAdministratorRecovery";

type RootControlServer = RootRecoveryControlServiceServer<RootRecoveryService>;

#[derive(Clone)]
pub struct RootRecoveryTransport {
    ordinary: RootControlServer,
    emergency: RootControlServer,
}

impl RootRecoveryTransport {
    pub(super) fn new(service: RootRecoveryService) -> Self {
        let owner = Arc::new(service);
        Self {
            ordinary: RootControlServer::from_arc(owner.clone())
                .max_decoding_message_size(ORDINARY_WIRE_BYTES)
                .max_encoding_message_size(ORDINARY_WIRE_BYTES),
            emergency: RootControlServer::from_arc(owner)
                .max_decoding_message_size(
                    meta_protocol::root::emergency::MAX_EMERGENCY_BODY_BYTES + 4096,
                )
                .max_encoding_message_size(ORDINARY_WIRE_BYTES),
        }
    }
}

impl NamedService for RootRecoveryTransport {
    const NAME: &'static str = <RootControlServer as NamedService>::NAME;
}

impl<B: Body + Send + 'static> Service<http::Request<B>> for RootRecoveryTransport
where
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
            RECOVER_PATH | RESOLVE_PATH => self.emergency.call(req),
            _ => self.ordinary.call(req),
        }
    }
}
