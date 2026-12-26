//! One request may consult exactly one authority role. Stopping a target
//! cannot make its old signed bootstrap permissions current again.
use super::{HostMonitor, RemoteHostAuthority, RemotePendingRootAuthority, RemoteRootAuthority};
use crate::runtime::monitor::HostState;
use meta_service::peer::{
    authority::{CommittedPeerResolver, PeerEndpointResolver},
    directory::{RemoteDirectoryClient, RootDirectorySeed},
};
use std::{
    io,
    sync::{atomic::Ordering::SeqCst, Arc},
    time::Duration,
};
use tokio::time::Instant;

#[path = "../../../testing/peer_transport.rs"]
mod transport;
use transport::{limits, log, place, Host};

#[tokio::test]
async fn role_selection_precedes_io_and_denials_never_try_another_role_or_seed() {
    let alternate = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    alternate.set_nonblocking(true).unwrap();
    let host = Host::start(
        Duration::from_secs(5),
        Some(alternate.local_addr().unwrap()),
    )
    .await;
    let local = place(b"group", 2);
    let authority = RemoteHostAuthority {
        active: Arc::new(
            RemoteRootAuthority::new(host.client.clone(), vec![local.clone()], 1).unwrap(),
        ),
        pending: Arc::new(
            RemotePendingRootAuthority::new(
                host.client.clone(),
                local.clone(),
                [4; 32],
                limits(),
                log(1, 1, 2),
                [3; 32],
            )
            .unwrap(),
        ),
        monitor: HostMonitor::new(),
    };
    // The fixture actively denies pending enrollment. Consulting its
    // qualified endpoint would grant a different role.
    assert!(PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
        .await
        .is_err());
    assert!(CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
        .await
        .is_err());
    assert_eq!(host.counts(), (2, 0, 2));

    authority
        .monitor
        .activate_remote(Instant::now() + Duration::from_secs(5))
        .unwrap();
    let outbound = PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
        .await
        .unwrap();
    let inbound = CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
        .await
        .unwrap();
    assert_eq!(outbound.remote, place(b"group", 3));
    assert_eq!(inbound.peer.placement, outbound.remote);
    assert_eq!(host.counts(), (3, 2, 2));

    host.calls.deny.store(true, SeqCst);
    assert!(PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
        .await
        .is_err());
    assert_eq!(host.counts(), (3, 3, 2));
    host.calls.deny.store(false, SeqCst);
    host.calls.malformed.store(true, SeqCst);
    assert!(CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
        .await
        .is_err());
    assert_eq!(host.counts(), (4, 4, 2));
    host.calls.malformed.store(false, SeqCst);
    host.calls.disconnect.store(true, SeqCst);
    // Do not trigger a discovery failover in the stopped phase.
    authority.monitor.stop(HostState::Draining);
    assert!(PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
        .await
        .is_err());
    assert!(CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
        .await
        .is_err());
    assert_eq!(host.counts(), (4, 4, 2));
    assert_eq!(
        alternate.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(authority);
    host.shutdown().await;
}
