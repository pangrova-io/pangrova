//! Shared test-only generated peer service. Each RPC authenticates the
//! actual incoming peer certificate and records an independent call count.
use super::{RemoteDirectoryClient, RootDirectorySeed};
use meta_protocol::{
    command_model::InstantValue,
    group_provision_model::{GroupProvisionWitness, QualifiedGroupProvision},
    root_directory_model::{GroupDescriptor, ReplicaNode},
    rpc as wire,
    state_model::GroupPlacementIdentity,
    storage_model::{MembershipLimits, PersistedLogId},
};
use meta_raft::state_machine::TrustedReadClock;
use rustls::{
    pki_types::{pem::PemObject, CertificateDer},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    net::{Shutdown, SocketAddr, TcpStream},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Semaphore},
    time::timeout,
};
use tokio_stream::{wrappers::TcpListenerStream, StreamExt};
use tonic::{
    transport::{Certificate, Identity, Server, ServerTlsConfig},
    Request, Response, Status,
};
use wire::meta_peer_service_server::{MetaPeerService, MetaPeerServiceServer};
#[path = "pki.rs"]
mod pki;

pub(super) fn place(group: &[u8], node: u64) -> GroupPlacementIdentity {
    GroupPlacementIdentity {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: group.to_vec(),
        node_id: node,
        storage_generation: 1,
    }
}
pub(super) fn log(term: u64, node_id: u64, index: u64) -> PersistedLogId {
    PersistedLogId {
        term,
        node_id,
        index,
    }
}
pub(super) fn node(group: &[u8], id: u64, cert: u8, process: &[u8]) -> ReplicaNode {
    ReplicaNode {
        placement: place(group, id),
        voter: true,
        failure_domain: format!("zone-{id}"),
        peer_endpoint: format!("https://localhost:{}", 9000 + id),
        peer_certificate_sha256: [cert; 32],
        process_incarnation: process.to_vec(),
    }
}
pub(super) fn descriptor(group: &[u8], n: ReplicaNode, member: PersistedLogId) -> GroupDescriptor {
    GroupDescriptor {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: group.to_vec(),
        voter_configs: vec![vec![n.placement.node_id]],
        replica_nodes: vec![n],
        membership_log_id: member,
        minimum_distinct_voter_domains: 1,
        capability_set: 201,
    }
}

pub(super) fn limits() -> MembershipLimits {
    MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 16,
        max_nodes: 32,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    }
}
fn certificate<T>(request: &Request<T>) -> Result<[u8; 32], Status> {
    let certs = request
        .peer_certs()
        .ok_or_else(|| Status::unauthenticated("mTLS required"))?;
    let leaf = certs
        .first()
        .ok_or_else(|| Status::unauthenticated("client certificate absent"))?;
    Ok(Sha256::digest(leaf.as_ref()).into())
}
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
pub(super) struct Calls {
    connections: AtomicUsize,
    active: AtomicUsize,
    pending: AtomicUsize,
    pub(super) disconnect: AtomicBool,
    pub(super) deny: AtomicBool,
    pub(super) malformed: AtomicBool,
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
        let mut target = descriptor(b"group", remote_node, log(0, 0, 0));
        let mut other = node(b"group", 3, 3, b"other-process");
        other.voter = false;
        target.replica_nodes.push(other);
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
            original: (!self.calls.malformed.load(SeqCst)).then(|| request.into_inner()),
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

pub(super) struct Host {
    pub(super) client: Arc<RemoteDirectoryClient>,
    pub(super) calls: Arc<Calls>,
    stop: oneshot::Sender<()>,
    join: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Host {
    pub(super) async fn start(timeout: Duration, alternate: Option<SocketAddr>) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        Self::start_on(listener, timeout, alternate).await
    }

    pub(super) async fn start_on(
        listener: TcpListener,
        timeout: Duration,
        alternate: Option<SocketAddr>,
    ) -> Self {
        Self::start_with_transport(listener, timeout, alternate)
            .await
            .0
    }

    pub(super) async fn start_with_transport(
        listener: TcpListener,
        timeout: Duration,
        alternate: Option<SocketAddr>,
    ) -> (
        Self,
        RootDirectorySeed,
        Arc<RootCertStore>,
        Identity,
        Arc<[CertificateDer<'static>]>,
    ) {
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
        let mut seeds = vec![seed.clone()];
        if let Some(addr) = alternate {
            let mut next = seed.clone();
            next.https = format!("https://{addr}");
            next.placement.node_id = 3;
            next.certificate_sha256 = [8; 32];
            seeds.push(next);
        }
        let roots = Arc::new(roots);
        let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let chain: Arc<[CertificateDer<'static>]> = chain.into();
        let client = RemoteDirectoryClient::new(
            seeds,
            identity.clone(),
            chain.clone(),
            b"group-process".to_vec(),
            roots.clone(),
            crypto,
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
            seed: seed.clone(),
            requester,
        };
        let router = Server::builder()
            .tls_config(tls)
            .unwrap()
            .add_service(MetaPeerServiceServer::new(service));
        let join = tokio::spawn(router.serve_with_incoming_shutdown(incoming, async move {
            let _ = shutdown.await;
        }));
        let host = Self {
            client: Arc::new(client),
            calls,
            stop,
            join,
        };
        (host, seed, roots, identity, chain)
    }
    pub(super) fn counts(&self) -> (usize, usize, usize) {
        (
            self.calls.connections.load(SeqCst),
            self.calls.active.load(SeqCst),
            self.calls.pending.load(SeqCst),
        )
    }
    pub(super) async fn shutdown(self) {
        drop(self.client);
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(5), self.join)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
