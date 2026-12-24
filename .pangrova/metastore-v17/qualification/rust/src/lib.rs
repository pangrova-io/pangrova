//! Qualification-only: test generated gRPC and TLS transport, not a production Meta RPC.
#[cfg(test)]
mod tests {
    use std::time::Duration;
    use prost::Message;
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig};
    use tonic::{Request, Response, Status};
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    tonic::include_proto!("pangrova.r0probe");

    #[derive(Default)]
    struct EchoImpl;

    #[tonic::async_trait]
    impl echo_server::Echo for EchoImpl {
        async fn round_trip(&self, request: Request<Envelope>) -> Result<Response<Envelope>, Status> {
            if request.get_ref().digest.len() != 32 {
                return Err(Status::invalid_argument("digest length"));
            }
            Ok(Response::new(request.into_inner()))
        }
    }

    #[test]
    fn upstream_dependencies_link_and_exact_wire() {
        let config = openraft::Config::default();
        assert!(config.heartbeat_interval > 0);
        let expected = Envelope { exact_id: (1_u64 << 53) + 1, digest: vec![42; 32] };
        assert_eq!(Envelope::decode(expected.encode_to_vec().as_slice()).unwrap(), expected);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn generated_grpc_mutual_tls_and_rejections() {
        let cert_root = std::path::PathBuf::from(std::env::var_os("PANGROVA_R0_CERT_DIR").expect("explicit test certificate directory"));
        let read = |name| std::fs::read(cert_root.join(name)).unwrap();
        let ca_cert = Certificate::from_pem(read("ca.pem"));
        let client_identity = Identity::from_pem(read("client.pem"), read("client.key"));
        let server_identity = Identity::from_pem(read("server.pem"), read("server.key"));
        let tls = ServerTlsConfig::new().identity(server_identity).client_ca_root(ca_cert.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            Server::builder()
                .tls_config(tls).unwrap()
                .add_service(echo_server::EchoServer::new(EchoImpl))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async { let _ = shutdown_rx.await; })
                .await
        });
        let endpoint = Endpoint::from_shared(format!("https://{addr}")).unwrap()
            .connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(5));
        let correct_tls = ClientTlsConfig::new().domain_name("localhost").ca_certificate(ca_cert.clone()).identity(client_identity.clone());
        let channel = endpoint.clone().tls_config(correct_tls).unwrap().connect().await.unwrap();
        let mut client = echo_client::EchoClient::new(channel);
        let expected = Envelope { exact_id: u64::MAX - 1, digest: vec![0xA5; 32] };
        assert_eq!(client.round_trip(expected.clone()).await.unwrap().into_inner(), expected);
        let err = client.round_trip(Envelope { exact_id: 0, digest: vec![1] }).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        drop(client);

        for denied in [
            ClientTlsConfig::new().domain_name("localhost").ca_certificate(ca_cert.clone()),
            ClientTlsConfig::new().domain_name("wrong.invalid").ca_certificate(ca_cert).identity(client_identity),
        ] {
            let endpoint = endpoint.clone().tls_config(denied).unwrap();
            if let Ok(channel) = endpoint.connect().await {
                let mut unauthenticated = echo_client::EchoClient::new(channel);
                assert!(unauthenticated.round_trip(expected.clone()).await.is_err());
            }
        }
        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
    }
}
