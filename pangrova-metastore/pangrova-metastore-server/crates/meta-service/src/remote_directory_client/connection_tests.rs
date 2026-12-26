//! The generated service runs over actual pinned mTLS. Accepted sockets and
//! delivered RPCs are counted separately; no directory result is cached.
use super::{
    tests::{descriptor, log, node, place},
    *,
};
use crate::peer_tls::certificate;
use meta_protocol::{
    group_provision_model::{GroupProvisionWitness, QualifiedGroupProvision},
    storage_model::MembershipLimits,
};
use rustls::pki_types::pem::PemObject;
use std::{
    fs,
    net::{Shutdown, TcpStream},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Semaphore},
    time::timeout,
};
use tokio_stream::{wrappers::TcpListenerStream, StreamExt};
use tonic::{
    transport::{Certificate, Server, ServerTlsConfig},
    Response, Status,
};
use wire::meta_peer_service_server::{MetaPeerService, MetaPeerServiceServer};

#[path = "../../../meta-server/tests/support/pki.rs"]
mod pki;

struct Clock;
impl TrustedReadClock for Clock {
    fn now(&self) -> io::Result<InstantValue> {
        Ok(InstantValue {
            epoch_second: 100,
            nano: 0,
        })
    }
}

#[derive(Default)]
struct Calls {
    connections: AtomicUsize,
    active: AtomicUsize,
    pending: AtomicUsize,
    disconnect: AtomicBool,
    deny: AtomicBool,
    socket: Mutex<Option<TcpStream>>,
}

struct Directory {
    calls: Arc<Calls>,
    seed: RootDirectorySeed,
    requester: [u8; 32],
}

#[tonic::async_trait]
impl MetaPeerService for Directory {
    async fn read_directory_placement(
        &self,
        request: Request<wire::PeerDirectoryPlacementRequest>,
    ) -> Result<Response<wire::PeerDirectoryPlacementResponse>, Status> {
        assert_eq!(certificate(&request)?, self.requester);
        self.calls.active.fetch_add(1, SeqCst);
        if self.calls.disconnect.swap(false, SeqCst) {
            // The peer has already received this RPC. Break the real TCP
            // connection before sending a response and detect any replay.
            self.calls
                .socket
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .shutdown(Shutdown::Both)
                .unwrap();
            return Err(Status::unavailable("disconnected"));
        }
        if self.calls.deny.load(SeqCst) {
            return Err(Status::unauthenticated("revoked"));
        }
        let mut root_node = node(b"root", 1, 1, b"root-process");
        root_node.peer_endpoint = self.seed.https.clone();
        root_node.peer_certificate_sha256 = self.seed.certificate_sha256;
        let root = descriptor(b"root", root_node, log(1, 1, 3));
        let mut remote_node = node(b"group", 2, 2, b"group-process");
        remote_node.peer_certificate_sha256 = self.requester;
        let target = descriptor(b"group", remote_node, log(0, 0, 0));
        let qualified = QualifiedGroupProvision {
            group_id: b"group".to_vec(),
            created: log(1, 1, 2),
            activated: log(1, 1, 4),
            initial_membership: target.membership_log_id,
            bootstrap_committed: log(9, 2, 40),
            manifest_sha256: [3; 32],
            body_sha256: [4; 32],
            descriptor_sha256: Sha256::digest(target.encode(1).unwrap()).into(),
            proof_sha256: [5; 32],
        };
        Ok(Response::new(wire::PeerDirectoryPlacementResponse {
            original: Some(request.into_inner()),
            canonical_root_descriptor: root.encode(3).unwrap(),
            canonical_requester_group_descriptor: target.encode(4).unwrap(),
            canonical_qualified_group_witness: GroupProvisionWitness::Qualified(qualified)
                .encode()
                .unwrap(),
            root_applied: Some(wire::RaftLogId {
                term: Some(1),
                node_id: Some(1),
                index: Some(5),
            }),
            responder_process_incarnation: self.seed.process_incarnation.clone(),
            responder_certificate_sha256: self.seed.certificate_sha256.to_vec(),
        }))
    }
    async fn read_pending_group_placement(
        &self,
        request: Request<wire::PeerPendingGroupPlacementRequest>,
    ) -> Result<Response<wire::PeerPendingGroupPlacementResponse>, Status> {
        assert_eq!(certificate(&request)?, self.requester);
        self.calls.pending.fetch_add(1, SeqCst);
        Err(Status::permission_denied("no pending grant"))
    }
    async fn vote(
        &self,
        _: Request<wire::PeerVoteRequest>,
    ) -> Result<Response<wire::PeerVoteResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn pre_vote(
        &self,
        _: Request<wire::PeerVoteRequest>,
    ) -> Result<Response<wire::PeerVoteResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn append_entries(
        &self,
        _: Request<wire::PeerAppendRequest>,
    ) -> Result<Response<wire::PeerAppendResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn install_snapshot(
        &self,
        _: Request<tonic::Streaming<wire::PeerSnapshotFrame>>,
    ) -> Result<Response<wire::PeerSnapshotResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn read_root_genesis_applied(
        &self,
        _: Request<wire::PeerRootGenesisAppliedRequest>,
    ) -> Result<Response<wire::PeerRootGenesisAppliedAck>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn read_root_recovery(
        &self,
        _: Request<wire::PeerRootRecoveryRequest>,
    ) -> Result<Response<wire::PeerRootRecoveryAck>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn read_scope_recovery(
        &self,
        _: Request<wire::PeerRootRecoveryRequest>,
    ) -> Result<Response<wire::PeerScopeRecoveryAck>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn read_backup_provider_role(
        &self,
        _: Request<wire::PeerBackupProviderRoleRequest>,
    ) -> Result<Response<wire::PeerBackupProviderRoleResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn read_group_bootstrap_applied(
        &self,
        _: Request<wire::PeerGroupBootstrapAppliedRequest>,
    ) -> Result<Response<wire::PeerGroupBootstrapAppliedResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
    async fn read_local_group_readiness(
        &self,
        _: Request<wire::PeerLocalGroupReadinessRequest>,
    ) -> Result<Response<wire::PeerLocalGroupReadinessResponse>, Status> {
        Err(Status::unimplemented("directory only"))
    }
}

struct Host {
    client: RemoteDirectoryClient,
    calls: Arc<Calls>,
    stop: oneshot::Sender<()>,
    join: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Host {
    async fn start(timeout: Duration) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "directory-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, SeqCst)
        ));
        let mut build = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            build.mode(0o700);
        }
        build.create(&dir).unwrap();
        pki::write_ca(&dir);
        let root = pki::issue_cert(&dir, "root");
        let requester = pki::issue_cert(&dir, "target");
        let read = |file: &str| fs::read(dir.join(file)).unwrap();
        let ca = read("ca.pem");
        let root_identity = Identity::from_pem(read("root.pem"), read("root.key"));
        let cert = read("target.pem");
        let chain = CertificateDer::pem_slice_iter(&cert)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let identity = Identity::from_pem(cert, read("target.key"));
        fs::remove_dir_all(&dir).unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let seed = RootDirectorySeed {
            placement: place(b"root", 1),
            process_incarnation: b"root-process".to_vec(),
            certificate_sha256: root,
            https: format!("https://{}", listener.local_addr().unwrap()),
            dns_name: "127.0.0.1".into(),
        };
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(&ca).unwrap())
            .unwrap();
        let client = RemoteDirectoryClient::new(
            vec![seed.clone()],
            identity,
            chain.into(),
            b"group-process".to_vec(),
            Arc::new(roots),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            Arc::new(Clock),
            timeout,
            timeout,
            Arc::new(Semaphore::new(4)),
        )
        .unwrap();
        assert_eq!(client.certificate(), requester);
        let calls = Arc::<Calls>::default();
        let observer = calls.clone();
        let incoming = TcpListenerStream::new(listener).map(move |stream| {
            let socket = stream?.into_std()?;
            *observer.socket.lock().unwrap() = Some(socket.try_clone()?);
            observer.connections.fetch_add(1, SeqCst);
            tokio::net::TcpStream::from_std(socket)
        });
        let tls = ServerTlsConfig::new()
            .identity(root_identity)
            .client_ca_root(Certificate::from_pem(ca))
            .client_auth_optional(false);
        let (stop, shutdown) = oneshot::channel();
        let service = Directory {
            calls: calls.clone(),
            seed,
            requester,
        };
        let router = Server::builder()
            .tls_config(tls)
            .unwrap()
            .add_service(MetaPeerServiceServer::new(service));
        let join = tokio::spawn(router.serve_with_incoming_shutdown(incoming, async move {
            let _ = shutdown.await;
        }));
        Self {
            client,
            calls,
            stop,
            join,
        }
    }
    async fn read(&self) -> io::Result<VerifiedActivePlacement> {
        self.client
            .current(&place(b"group", 2), self.client.deadline()?)
            .await
    }
    fn counts(&self) -> (usize, usize, usize) {
        (
            self.calls.connections.load(SeqCst),
            self.calls.active.load(SeqCst),
            self.calls.pending.load(SeqCst),
        )
    }
    async fn shutdown(self) {
        drop(self.client);
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(5), self.join)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn multiplexes_reads_but_never_reuses_grants_or_replays_dispatched_calls() {
    let host = Host::start(Duration::from_secs(5)).await;
    let (a, b) = tokio::join!(host.read(), host.read());
    assert_eq!(a.unwrap().root_applied, log(1, 1, 5));
    assert_eq!(b.unwrap().root_applied, log(1, 1, 5));
    assert_eq!(host.counts(), (1, 2, 0));
    host.calls.disconnect.store(true, SeqCst);
    assert!(host.read().await.is_err());
    assert_eq!(host.counts(), (1, 3, 0));
    assert!(!host.client.seeds[0].cached());
    host.read().await.unwrap();
    assert_eq!(host.counts(), (2, 4, 0));
    let limits = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 16,
        max_nodes: 32,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    let pending = host
        .client
        .pending(
            &place(b"group", 2),
            log(1, 1, 2),
            [3; 32],
            [4; 32],
            limits,
            host.client.deadline().unwrap(),
        )
        .await;
    assert_eq!(
        pending.err().unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(host.counts(), (2, 4, 1));
    assert!(!host.client.seeds[0].cached());
    host.read().await.unwrap();
    host.calls.deny.store(true, SeqCst);
    assert_eq!(
        host.read().await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(host.counts(), (3, 6, 1));
    assert!(!host.client.seeds[0].cached());
    host.shutdown().await;
}

#[tokio::test]
async fn retires_idle_channels_without_new_requests_and_rejects_bad_pins() {
    let mut host = Host::start(Duration::from_secs(1)).await;
    host.read().await.unwrap();
    assert!(host.client.seeds[0].cached());
    timeout(Duration::from_secs(5), async {
        while host.client.seeds[0].cached() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(host.counts(), (1, 1, 0));
    host.read().await.unwrap();
    assert_eq!(host.counts(), (2, 2, 0));
    // Independent configuration, same endpoint. A failed handshake must
    // terminate discovery before contacting any other configured voter.
    let alternate = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    alternate.set_nonblocking(true).unwrap();
    let mut next = host.client.seeds[0].pin.clone();
    next.https = format!("https://{}", alternate.local_addr().unwrap());
    next.placement.node_id = 3;
    next.certificate_sha256 = [8; 32];
    let mut changed = host.client.seeds[0].pin.clone();
    changed.certificate_sha256 = [9; 32];
    host.client.seeds = vec![Seed::new(changed), Seed::new(next)];
    assert_eq!(
        host.read().await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(host.counts(), (3, 2, 0));
    assert_eq!(
        alternate.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    host.shutdown().await;
}

#[tokio::test]
async fn expired_identity_retires_only_its_own_inflight_generation() {
    let host = Host::start(Duration::from_secs(5)).await;
    let client = &host.client;
    let seed = &client.seeds[0];
    host.read().await.unwrap();
    let inflight = client
        .checkout(seed, client.deadline().unwrap())
        .await
        .unwrap();
    let expired = client
        .checkout(seed, client.deadline().unwrap())
        .await
        .unwrap();
    expired.check_identity(client, UnixTime::now()).unwrap();
    // Both fixture leaves expire at 2049-12-31T23:59:59Z. Revalidate
    // the retained chain at 2050-01-01 without moving the system clock.
    let future = UnixTime::since_unix_epoch(Duration::from_secs(2_524_608_000));
    assert_eq!(
        expired.check_identity(client, future).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    drop(expired);
    assert!(!seed.cached());
    assert!(inflight.check_identity(client, UnixTime::now()).is_err());
    host.read().await.unwrap();
    assert!(inflight.confirm(client.idle_limit()).is_err());
    assert!(seed.cached());
    host.read().await.unwrap();
    assert_eq!(host.counts(), (2, 3, 0));
    host.shutdown().await;
}
