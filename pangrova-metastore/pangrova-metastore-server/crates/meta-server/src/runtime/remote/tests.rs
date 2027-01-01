//! One request may consult exactly one authority role. Stopping a target
//! cannot make its old signed bootstrap permissions current again.
use super::{HostMonitor, RemoteHostAuthority, RemotePendingRootAuthority, RemoteRootAuthority};
use crate::runtime::monitor::HostState;
use meta_service::peer::{
    CommittedPeerResolver, PeerEndpointResolver, RemoteDirectoryClient, RootDirectorySeed,
};
use std::{
    io,
    sync::{atomic::Ordering::SeqCst, Arc},
    time::Duration,
};
use tokio::time::Instant;

#[path = "../../../../testing/peer_transport.rs"]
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
    assert!(
        PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
            .await
            .is_err()
    );
    assert!(
        CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
            .await
            .is_err()
    );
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
    assert!(
        PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
            .await
            .is_err()
    );
    assert_eq!(host.counts(), (3, 3, 2));
    host.calls.deny.store(false, SeqCst);
    host.calls.malformed.store(true, SeqCst);
    assert!(
        CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
            .await
            .is_err()
    );
    assert_eq!(host.counts(), (4, 4, 2));
    host.calls.malformed.store(false, SeqCst);
    host.calls.disconnect.store(true, SeqCst);
    // Do not trigger a discovery failover in the stopped phase.
    authority.monitor.stop(HostState::Draining);
    assert!(
        PeerEndpointResolver::resolve_endpoint(&authority, &local, 3)
            .await
            .is_err()
    );
    assert!(
        CommittedPeerResolver::resolve_peer(&authority, [3; 32], &local)
            .await
            .is_err()
    );
    assert_eq!(host.counts(), (4, 4, 2));
    assert_eq!(
        alternate.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(authority);
    host.shutdown().await;
}

#[tokio::test]
async fn local_startup_rechecks_the_active_enrollment_on_each_observation() {
    use crate::authority::{expected_membership, require_placement};

    let host = Host::start(Duration::from_secs(5), None).await;
    let local = place(b"group", 2);
    let active = RemoteRootAuthority::new(host.client.clone(), vec![local.clone()], 1).unwrap();
    let leaf = host.client.certificate();
    let process = host.client.process();
    let mismatch = "local enrollment changed";
    let mut wrong_leaf = leaf;
    wrong_leaf[0] ^= 1;
    let mut replaced = local.clone();
    replaced.storage_generation += 1;
    for (placement, certificate) in [(&local, wrong_leaf), (&replaced, leaf)] {
        let error = require_placement(&active, placement, certificate, process, None, mismatch)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }
    assert_eq!(host.counts(), (0, 0, 0));

    let first = require_placement(&active, &local, leaf, process, None, mismatch)
        .await
        .unwrap();
    let fresh = require_placement(&active, &local, leaf, process, Some(&first), mismatch)
        .await
        .unwrap();
    assert_eq!(fresh, first);
    assert_eq!(host.counts(), (1, 2, 0));
    let membership = expected_membership(&fresh.descriptor);
    assert_eq!(membership.log_id, Some(log(0, 0, 0)));
    assert_eq!(membership.membership.configs, vec![vec![2]]);
    assert_eq!(
        membership.membership.nodes,
        vec![
            (2, "https://localhost:9002".to_owned()),
            (3, "https://localhost:9003".to_owned())
        ]
    );

    let mut earlier = first.clone();
    earlier.root_applied = log(1, 1, 4);
    let advanced_cut = require_placement(&active, &local, leaf, process, Some(&earlier), mismatch)
        .await
        .unwrap();
    assert_eq!(advanced_cut, fresh);

    let mut changed = first.clone();
    changed.qualified.proof_sha256[0] ^= 1;
    let mut advanced = first.clone();
    advanced.root_applied.index += 1;
    let mut aliased = first.clone();
    aliased.root_applied.node_id += 1;
    let mut moved = first.clone();
    moved.descriptor.replica_nodes[1].peer_endpoint = "https://localhost:9999".into();
    for prior in [&changed, &advanced, &aliased, &moved] {
        let error = require_placement(&active, &local, leaf, process, Some(prior), mismatch)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), mismatch);
    }
    let error = require_placement(&active, &local, leaf, b"old-process", None, mismatch)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), mismatch);
    assert_eq!(host.counts(), (1, 8, 0));
    host.calls.deny.store(true, SeqCst);
    assert!(
        require_placement(&active, &local, leaf, process, Some(&fresh), mismatch)
            .await
            .is_err()
    );
    assert_eq!(host.counts(), (1, 9, 0));
    drop(active);
    host.shutdown().await;
}

#[tokio::test]
async fn unbound_colocated_root_cannot_authorize_a_local_open() {
    use crate::{
        authority::require_placement, authority::LocalRootAuthority, clock::SystemReadClock,
    };

    let root = LocalRootAuthority::new(Arc::new(SystemReadClock::default()));
    let error = require_placement(
        &root,
        &place(b"group", 2),
        [2; 32],
        b"group-process",
        None,
        "local enrollment changed",
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "current root directory authority unavailable"
    );
}
