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
        let json = serde_json::from_str::<u64>("18446744073709551615").unwrap();
        assert_eq!(json,u64::MAX); // local operator config dependency only
        assert!(config.heartbeat_interval > 0);
        let expected = Envelope { exact_id: (1_u64 << 53) + 1, digest: vec![42; 32] };
        assert_eq!(Envelope::decode(expected.encode_to_vec().as_slice()).unwrap(), expected);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn generated_grpc_mutual_tls_and_rejections() {
        // The one new actual qualified TLS provider, no ring fallback.
        rustls::crypto::aws_lc_rs::default_provider().install_default().expect("exclusive AWS-LC provider");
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

#[cfg(all(test, feature = "rocksdb-probe"))]
mod native {
    //! Native library smoke, not the product adapter or Raft state machine.
    use rocksdb::{Options, WriteBatch, WriteOptions, DB};
    use std::path::Path;

    const FAMILIES: [&str; 4] = ["hard_state", "raft_log", "state", "auxiliary"];

    fn open(path: &Path, create: bool) -> DB {
        let mut opts = Options::default();
        opts.create_if_missing(create);
        opts.create_missing_column_families(create);
        DB::open_cf(&opts, path, FAMILIES).unwrap()
    }

    fn synchronous_options() -> WriteOptions {
        let mut opts = WriteOptions::default();
        opts.set_sync(true);
        opts.disable_wal(false);
        opts
    }

    #[test]
    fn native_cross_cf_sync_snapshot_reopen_and_group_isolation() {
        let root = std::path::PathBuf::from(std::env::var_os("PANGROVA_R0_CERT_DIR").expect("explicit private qualification directory"));
        let a = root.join("rocks-a");
        let b = root.join("rocks-b");
        assert!(!a.exists() && !b.exists());
        let db_a = open(&a, true);
        let db_b = open(&b, true);
        let actual = DB::list_cf(&Options::default(), &a).unwrap();
        let mut expected = Vec::from(FAMILIES.map(str::to_owned));
        expected.push("default".into());
        let mut actual = actual;
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);

        for (db, group, content, next) in [(&db_a, b"group-a", b"alpha", b"new-a"), (&db_b, b"group-b", b"bravo", b"new-b")] {
            let hard = db.cf_handle("hard_state").unwrap();
            let log = db.cf_handle("raft_log").unwrap();
            let state = db.cf_handle("state").unwrap();
            let aux = db.cf_handle("auxiliary").unwrap();
            let mut batch = WriteBatch::default();
            batch.put_cf(hard, b"identity", group);
            batch.put_cf(log, 1_u64.to_be_bytes(), b"entry");
            batch.put_cf(state, b"current", content);
            batch.put_cf(aux, b"receipt", content);
            batch.put_cf(aux, b"applied", 1_u64.to_be_bytes());
            db.write_opt(batch, &synchronous_options()).unwrap();
            let snapshot = db.snapshot();
            let mut batch = WriteBatch::default();
            batch.put_cf(state, b"current", next);
            batch.put_cf(aux, b"receipt", next);
            batch.put_cf(aux, b"applied", 2_u64.to_be_bytes());
            db.write_opt(batch, &synchronous_options()).unwrap();
            assert_eq!(snapshot.get_cf(state, b"current").unwrap().unwrap().as_slice(), content.as_slice());
            assert_eq!(snapshot.get_cf(aux, b"receipt").unwrap().unwrap().as_slice(), content.as_slice());
            assert_eq!(snapshot.get_cf(aux, b"applied").unwrap().unwrap(), 1_u64.to_be_bytes());
            assert_eq!(db.get_cf(state, b"current").unwrap().unwrap().as_slice(), next.as_slice());
            assert_eq!(db.get_cf(aux, b"receipt").unwrap().unwrap().as_slice(), next.as_slice());
            assert_eq!(db.get_cf(aux, b"applied").unwrap().unwrap(), 2_u64.to_be_bytes());
        }
        drop(db_a);
        drop(db_b);
        let db_a = open(&a, false);
        let db_b = open(&b, false);
        for (db, group, next) in [(&db_a, b"group-a", b"new-a"), (&db_b, b"group-b", b"new-b")] {
            assert_eq!(db.get_cf(db.cf_handle("hard_state").unwrap(), b"identity").unwrap().unwrap().as_slice(), group.as_slice());
            assert_eq!(db.get_cf(db.cf_handle("raft_log").unwrap(), 1_u64.to_be_bytes()).unwrap().unwrap().as_slice(), b"entry");
            assert_eq!(db.get_cf(db.cf_handle("state").unwrap(), b"current").unwrap().unwrap().as_slice(), next.as_slice());
            assert_eq!(db.get_cf(db.cf_handle("auxiliary").unwrap(), b"receipt").unwrap().unwrap().as_slice(), next.as_slice());
            assert_eq!(db.get_cf(db.cf_handle("auxiliary").unwrap(), b"applied").unwrap().unwrap(), 2_u64.to_be_bytes());
        }

        let absent = root.join("not-created");
        let mut strict = Options::default();
        strict.create_if_missing(false);
        strict.create_missing_column_families(false);
        assert!(DB::open_cf(&strict, &absent, FAMILIES).is_err());
        assert!(!absent.join("CURRENT").exists());
    }
}
