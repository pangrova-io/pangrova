//! Per-method original Worker wire limit before generated protobuf decoding.
//! All decoder variants share the exact same service Arc and receipt owner.
use crate::transport::{LARGE_WIRE_BYTES as LARGE_BYTES, ORDINARY_WIRE_BYTES as ORDINARY_BYTES};
use meta_protocol::rpc::worker_registry_service_server::{
    WorkerRegistryService, WorkerRegistryServiceServer,
};
use std::{
    convert::Infallible,
    sync::Arc,
    task::{Context, Poll},
};
use tonic::{
    body::Body as TonicBody,
    codegen::{Body, BoxFuture, Service, StdError, http},
    server::NamedService,
};
pub const SOFT_TELEMETRY_BYTES: usize = 128 * 1024;
const REGISTRATION: &str =
    "/pangrova.protocol.meta.v1.WorkerRegistryService/MutateWorkerRegistration";
const GET: &str = "/pangrova.protocol.meta.v1.WorkerRegistryService/GetWorker";
const LIST: &str = "/pangrova.protocol.meta.v1.WorkerRegistryService/ListWorkers";
const WATCH: &str = "/pangrova.protocol.meta.v1.WorkerRegistryService/WatchWorkers";
const REPORT_TELEMETRY: &str =
    "/pangrova.protocol.meta.v1.WorkerRegistryService/ReportWorkerSoftTelemetry";
const READ_TELEMETRY: &str =
    "/pangrova.protocol.meta.v1.WorkerRegistryService/ReadWorkerSoftTelemetry";
pub struct WorkerRegistryTransport<T: WorkerRegistryService> {
    ordinary: WorkerRegistryServiceServer<T>,
    registration: WorkerRegistryServiceServer<T>,
    roster_read: WorkerRegistryServiceServer<T>,
    telemetry_report: WorkerRegistryServiceServer<T>,
    telemetry_read: WorkerRegistryServiceServer<T>,
}
impl<T: WorkerRegistryService> Clone for WorkerRegistryTransport<T> {
    fn clone(&self) -> Self {
        Self {
            ordinary: self.ordinary.clone(),
            registration: self.registration.clone(),
            roster_read: self.roster_read.clone(),
            telemetry_report: self.telemetry_report.clone(),
            telemetry_read: self.telemetry_read.clone(),
        }
    }
}
impl<T: WorkerRegistryService> WorkerRegistryTransport<T> {
    pub(super) fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            ordinary: WorkerRegistryServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
            registration: WorkerRegistryServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(LARGE_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
            roster_read: WorkerRegistryServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(LARGE_BYTES),
            telemetry_report: WorkerRegistryServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(SOFT_TELEMETRY_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
            telemetry_read: WorkerRegistryServiceServer::from_arc(inner)
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(SOFT_TELEMETRY_BYTES),
        }
    }
}
impl<T: WorkerRegistryService> NamedService for WorkerRegistryTransport<T> {
    const NAME: &'static str = <WorkerRegistryServiceServer<T> as NamedService>::NAME;
}
impl<T: WorkerRegistryService, B> Service<http::Request<B>> for WorkerRegistryTransport<T>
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
            REGISTRATION => self.registration.call(req),
            GET | LIST | WATCH => self.roster_read.call(req),
            REPORT_TELEMETRY => self.telemetry_report.call(req),
            READ_TELEMETRY => self.telemetry_read.call(req),
            _ => self.ordinary.call(req),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::rpc as wire;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{net::TcpListener, sync::oneshot};
    use tonic::{Request, Response, Status};
    struct TransportProbe {
        ordinary: Arc<AtomicUsize>,
        registration: Arc<AtomicUsize>,
    }
    #[tonic::async_trait]
    impl WorkerRegistryService for TransportProbe {
        async fn mutate_worker(
            &self,
            _: Request<wire::WorkerMutationRequest>,
        ) -> Result<Response<wire::WorkerMutationResponse>, Status> {
            self.ordinary.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(wire::WorkerMutationResponse { result: None }))
        }
        async fn mutate_worker_registration(
            &self,
            _: Request<wire::WorkerMutationRequest>,
        ) -> Result<Response<wire::WorkerMutationResponse>, Status> {
            self.registration.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(wire::WorkerMutationResponse { result: None }))
        }
        async fn resolve_worker_operation(
            &self,
            _: Request<wire::ResolveWorkerOperationRequest>,
        ) -> Result<Response<wire::ResolveWorkerOperationResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        async fn get_worker(
            &self,
            _: Request<wire::GetWorkerRequest>,
        ) -> Result<Response<wire::GetWorkerResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        async fn report_worker_soft_telemetry(
            &self,
            _: Request<wire::ReportWorkerSoftTelemetryRequest>,
        ) -> Result<Response<wire::ReportWorkerSoftTelemetryResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        async fn read_worker_soft_telemetry(
            &self,
            _: Request<wire::ReadWorkerSoftTelemetryRequest>,
        ) -> Result<Response<wire::ReadWorkerSoftTelemetryResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        async fn verify_worker_telemetry_peer(
            &self,
            _: Request<wire::VerifyWorkerTelemetryPeerRequest>,
        ) -> Result<Response<wire::VerifyWorkerTelemetryPeerResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        async fn verify_worker_private_peer(
            &self,
            _: Request<wire::VerifyWorkerPrivatePeerRequest>,
        ) -> Result<Response<wire::VerifyWorkerPrivatePeerResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        async fn list_workers(
            &self,
            _: Request<wire::ListWorkersRequest>,
        ) -> Result<Response<wire::ListWorkersResponse>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
        type WatchWorkersStream =
            tokio_stream::wrappers::ReceiverStream<Result<wire::WatchWorkersResponse, Status>>;
        async fn watch_workers(
            &self,
            _: Request<wire::WatchWorkersRequest>,
        ) -> Result<Response<Self::WatchWorkersStream>, Status> {
            Err(Status::unimplemented("transport probe only"))
        }
    }
    #[tokio::test]
    async fn original_generated_server_rejects_large_ordinary_before_handler() {
        let ordinary = Arc::new(AtomicUsize::new(0));
        let registration = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(WorkerRegistryTransport::new(TransportProbe {
                    ordinary: ordinary.clone(),
                    registration: registration.clone(),
                }))
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    async {
                        let _ = stopped.await;
                    },
                ),
        );
        let mut client =
            wire::worker_registry_service_client::WorkerRegistryServiceClient::connect(format!(
                "http://{address}"
            ))
            .await
            .unwrap()
            .max_encoding_message_size(LARGE_BYTES);
        let large = wire::WorkerMutationRequest {
            operation_id: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        };
        let rejected = client.mutate_worker(large.clone()).await.unwrap_err();
        assert!(matches!(
            rejected.code(),
            tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
        ));
        assert_eq!(ordinary.load(Ordering::SeqCst), 0);
        client.mutate_worker_registration(large).await.unwrap();
        assert_eq!(registration.load(Ordering::SeqCst), 1);
        client
            .mutate_worker(wire::WorkerMutationRequest::default())
            .await
            .unwrap();
        assert_eq!(ordinary.load(Ordering::SeqCst), 1);
        drop(client);
        let _ = stop.send(());
        task.await.unwrap().unwrap();
    }
}
