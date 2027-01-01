//! Real Tonic mTLS calls through the generated peer client. The shared host
//! authenticates the client leaf and counts accepted connections and RPCs.
use super::*;
use crate::peer::{
    network::snapshot::Frames,
    transport_fixture::{log, place, Host},
};
use meta_raft::peer::PeerRole;
use tokio::time::{timeout, Instant};
use tokio_stream::StreamExt;

const LIMIT: Duration = Duration::from_secs(5);

struct PeerHost {
    server: Host,
    seed: crate::peer::directory::RootDirectorySeed,
    roots: Arc<rustls::RootCertStore>,
    identity: ClientIdentity,
}

impl PeerHost {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let (server, seed, roots, credentials, chain) =
            Host::start_with_transport(listener, LIMIT, None).await;
        let identity = ClientIdentity::new(
            credentials,
            chain,
            roots.clone(),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .unwrap();
        Self {
            server,
            seed,
            roots,
            identity,
        }
    }
}

fn endpoint(host: &PeerHost) -> PeerEndpoint {
    PeerEndpoint {
        local: place(b"root", 2),
        remote: host.seed.placement.clone(),
        membership_log_id: log(1, 1, 3),
        remote_role: PeerRole::Voter,
        https_uri: host.seed.https.clone(),
        dns_name: host.seed.dns_name.clone(),
        server_leaf_sha256: host.seed.certificate_sha256,
    }
}

async fn connect(host: &PeerHost, endpoint: &PeerEndpoint) -> io::Result<Transport> {
    timeout(
        LIMIT,
        Transport::connect(
            endpoint,
            host.roots.clone(),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            host.identity.clone(),
            LIMIT,
            1 << 20,
        ),
    )
    .await
    .unwrap()
}

async fn invoke(transport: &Transport) -> Result<(), Status> {
    let original = wire::PeerDirectoryPlacementRequest {
        cluster_incarnation: b"cluster".to_vec(),
        root_group_id: b"root".to_vec(),
        root_node_id: Some(1),
        root_storage_generation: Some(1),
        requester_group_id: b"group".to_vec(),
        requester_node_id: Some(2),
        requester_storage_generation: Some(1),
        requester_process_incarnation: b"group-process".to_vec(),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(104),
            nano: Some(0),
        }),
    };
    let response = timeout(
        LIMIT,
        transport
            .client
            .clone()
            .read_directory_placement(original.clone()),
    )
    .await
    .unwrap()?
    .into_inner();
    assert_eq!(response.original, Some(original));
    Ok(())
}

fn expired() -> UnixTime {
    // Test certificates expire at the end of 2049. No system clock mutation.
    UnixTime::since_unix_epoch(Duration::from_secs(2_524_608_000))
}

#[tokio::test]
async fn dispatched_and_queued_calls_use_only_their_own_verified_session() {
    let host = PeerHost::start().await;
    let target = endpoint(&host);
    let first = connect(&host, &target).await.unwrap();
    invoke(&first).await.unwrap();
    invoke(&first).await.unwrap();
    assert_eq!(host.server.counts(), (1, 2, 0));
    let fresh = connect(&host, &target).await.unwrap();
    let queued = first.clone();
    assert!(!first.session.0.local.current_at(expired()));
    assert!(!first.session.0.remote.current_at(expired()));
    assert!(!first.session.current_at(expired()));
    assert_eq!(
        invoke(&queued).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    assert!(!first.session.current());
    invoke(&fresh).await.unwrap();
    assert_eq!(host.server.counts(), (2, 3, 0));
    drop((first, queued, fresh));
    let mut wrong = target;
    wrong.server_leaf_sha256 = [11; 32];
    assert!(connect(&host, &wrong).await.is_err());
    assert_eq!(host.server.counts(), (3, 3, 0));
    host.server.shutdown().await;
}

#[tokio::test]
async fn queued_snapshot_chunk_is_not_released_after_expiry() {
    use wire::peer_snapshot_frame::Value;
    let host = PeerHost::start().await;
    let transport = connect(&host, &endpoint(&host)).await.unwrap();
    let (tx, receiver) = tokio::sync::mpsc::channel(1);
    let mut frames = Frames {
        receiver,
        session: transport.session.clone(),
        end: Instant::now() + LIMIT,
    };
    tx.send(wire::PeerSnapshotFrame {
        value: Some(Value::Header(wire::PeerSnapshotHeader::default())),
    })
    .await
    .unwrap();
    assert!(matches!(
        frames.next().await.unwrap().value,
        Some(Value::Header(_))
    ));
    tx.send(wire::PeerSnapshotFrame {
        value: Some(Value::Chunk(wire::PeerSnapshotChunk {
            offset: Some(0),
            data: vec![8],
        })),
    })
    .await
    .unwrap();
    assert!(!transport.session.current_at(expired()));
    assert!(frames.next().await.is_none());
    assert!(tx.is_closed());
    assert!(!transport.session.current());
    assert_eq!(host.server.counts(), (1, 0, 0));
    drop((transport, frames));
    host.server.shutdown().await;
}

// Present a fresh chain through the same verifier, just as a reconnect
// does. A bad DNS name must suppress the old success in this same second.
async fn present_again(host: &PeerHost, session: &Session, name: &str) -> bool {
    let tls = ClientTlsConfig::new()
        .domain_name(name.to_owned())
        .identity(host.identity.credentials());
    timeout(
        LIMIT,
        Endpoint::from_shared(host.seed.https.clone())
            .unwrap()
            .tls_config_with_verifier(tls, session.0.remote.clone())
            .unwrap()
            .connect(),
    )
    .await
    .unwrap()
    .is_ok()
}

#[tokio::test]
async fn checks_one_chain_pair_per_exact_tls_second_and_handshake() {
    use std::sync::atomic::Ordering::Relaxed;

    let host = PeerHost::start().await;
    let transport = connect(&host, &endpoint(&host)).await.unwrap();
    let session = &transport.session;
    let checks = || session.0.checks.load(Relaxed);
    let at = UnixTime::now();
    for _ in 0..4096 {
        assert!(session.current_at(at));
    }
    assert_eq!(checks(), 1);
    let next = UnixTime::since_unix_epoch(Duration::from_secs(at.as_secs() + 1));
    assert!(session.current_at(next));
    assert_eq!(checks(), 2);
    assert!(session.current_at(at));
    assert_eq!(checks(), 3);
    assert!(present_again(&host, session, &host.seed.dns_name).await);
    assert!(session.current_at(at));
    assert_eq!(checks(), 4);
    assert!(!present_again(&host, session, "not-the-seed.invalid").await);
    assert!(!session.current_at(at));
    assert!(!session.current_at(next));
    assert!(invoke(&transport).await.is_err());
    assert_eq!(host.server.counts(), (3, 0, 0));
    drop(transport);
    host.server.shutdown().await;
}
