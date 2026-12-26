//! Actual pinned directory reads over the common generated peer service.
use crate::peer::directory::{
    transport_fixture::{limits, log, place, Host},
    *,
};
use std::sync::atomic::Ordering::SeqCst;
use tokio::time::timeout;

impl Host {
    async fn read(&self) -> io::Result<VerifiedActivePlacement> {
        self.client
            .current(&place(b"group", 2), self.client.deadline()?)
            .await
    }
}

#[tokio::test]
async fn multiplexes_reads_but_never_reuses_grants_or_replays_dispatched_calls() {
    let host = Host::start(Duration::from_secs(5), None).await;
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
    let pending = host
        .client
        .pending(
            &place(b"group", 2),
            log(1, 1, 2),
            [3; 32],
            [4; 32],
            limits(),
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
    let mut host = Host::start(Duration::from_secs(1), None).await;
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
    Arc::get_mut(&mut host.client).unwrap().seeds = vec![
        Seed::new(changed, crate::task::TaskGroup::new()),
        Seed::new(next, crate::task::TaskGroup::new()),
    ];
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
    let host = Host::start(Duration::from_secs(5), None).await;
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
    // Even if another RPC removes this generation first, explicit TLS
    // expiry remains terminal. A valid but retired generation is unavailable.
    assert_eq!(
        inflight.check_identity(client, future).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        inflight
            .check_identity(client, UnixTime::now())
            .unwrap_err()
            .kind(),
        io::ErrorKind::Other
    );
    host.read().await.unwrap();
    assert!(inflight.confirm(client.idle_limit()).is_err());
    assert!(seed.cached());
    host.read().await.unwrap();
    assert_eq!(host.counts(), (2, 3, 0));
    host.shutdown().await;
}

#[tokio::test]
async fn overlapping_outage_dials_once_and_restored_first_pin_cannot_be_skipped() {
    use tokio::{io::AsyncReadExt, net::TcpListener};

    let first = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let mut host = Host::start(Duration::from_secs(5), Some(first.local_addr().unwrap())).await;
    Arc::get_mut(&mut host.client).unwrap().seeds.swap(0, 1);

    // Both reads enter the first seed while its TLS handshake is pending.
    // Drop it after receiving a ClientHello. Each caller still needs a
    // fresh directory observation from the second, healthy voter.
    let interrupt = async {
        let (mut socket, _) = first.accept().await.unwrap();
        let mut header = [0u8; 6];
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!((header[0], header[5]), (22, 1));
    };
    let (a, b, ()) = tokio::join!(biased; host.read(), host.read(), interrupt);
    assert_eq!(a.unwrap().root_applied, log(1, 1, 5));
    assert_eq!(b.unwrap().root_applied, log(1, 1, 5));
    assert_eq!(host.counts(), (1, 2, 0));
    assert!(host.client.seeds[1].cached());
    // Restore the same first address under a different real mTLS identity.
    // A warm channel to voter two must not bypass the rejection. The listener
    // is never rebound, so any duplicate queued dial is counted as well.
    let restored = Host::start_on(first, Duration::from_secs(5), None).await;
    let (a, b) = tokio::join!(biased; host.read(), host.read());
    for result in [a, b] {
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    }
    assert_eq!(restored.counts(), (1, 0, 0));
    assert_eq!(host.counts(), (1, 2, 0));
    restored.shutdown().await;
    host.shutdown().await;
}

#[tokio::test]
async fn waiter_deadline_and_dialler_cancellation_are_independent() {
    use tokio::net::TcpListener;

    let stalled = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let host = Host::start(Duration::from_secs(5), Some(stalled.local_addr().unwrap())).await;
    let client = &host.client;
    let seed = &client.seeds[1];
    let original = client.deadline().unwrap();
    let mut dialler = Box::pin(client.checkout(seed, original));
    let mut survivor = Box::pin(client.checkout(seed, original));
    let initial = tokio::select! {
        biased;
        _ = &mut dialler => panic!("stalled handshake returned early"),
        _ = &mut survivor => panic!("waiter returned before handshake"),
        incoming = stalled.accept() => incoming.unwrap().0,
    };

    // Waiting for the same dial does not confer its longer deadline.
    let short = seed_deadline(
        original,
        client.clock.now().unwrap(),
        Duration::from_millis(100),
        1,
    )
    .unwrap();
    let expired = timeout(Duration::from_secs(1), client.checkout(seed, short))
        .await
        .unwrap();
    assert!(expired.is_err());
    assert!(short.remaining_monotonic().is_zero());
    assert!(!original.remaining_monotonic().is_zero());
    drop(expired);

    // Dropping the dialler releases the outstanding attempt. A live waiter
    // may now start a new handshake under its own unchanged deadline.
    drop(dialler);
    let replacement = tokio::select! {
        biased;
        _ = &mut survivor => panic!("dialler cancellation leaked into another lookup"),
        incoming = stalled.accept() => incoming.unwrap().0,
    };
    drop(replacement);
    drop(initial);
    assert!(survivor.await.is_err());
    assert!(!seed.cached());
    let stalled = stalled.into_std().unwrap();
    assert_eq!(
        stalled.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(host.counts(), (0, 0, 0));
    host.shutdown().await;
}

#[tokio::test]
async fn concurrent_denial_invalidates_unconfirmed_response_but_not_replacement() {
    let host = Host::start(Duration::from_secs(5), None).await;
    let client = &*host.client;
    let seed = &client.seeds[0];
    let requester = &place(b"group", 2);
    let gate = &tokio::sync::Barrier::new(2);

    // Stop a real active response between verifying its witness and
    // confirming the channel. The pending request uses that same socket.
    let active = client.discover(
        requester,
        client.deadline().unwrap(),
        |pin, mut peer, deadline| async move {
            let original = client.claim(pin, requester, deadline);
            let mut request = Request::new(original.clone());
            request.set_timeout(deadline.remaining_monotonic());
            let response = peer
                .read_directory_placement(request)
                .await
                .map_err(rpc_failure)?;
            let placement = validate_response(
                pin,
                requester,
                &client.process,
                client.certificate,
                &original,
                response.into_inner(),
            )?;
            gate.wait().await;
            gate.wait().await;
            Ok((placement.root_applied, None, placement))
        },
    );
    let invalidate = async {
        gate.wait().await;
        let checked = client
            .checkout(seed, client.deadline().unwrap())
            .await
            .unwrap();
        checked.check_identity(client, UnixTime::now()).unwrap();
        let denied = client
            .pending(
                requester,
                log(1, 1, 2),
                [3; 32],
                [4; 32],
                limits(),
                client.deadline().unwrap(),
            )
            .await;
        assert_eq!(
            denied.err().unwrap().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(host.counts(), (1, 1, 1));
        assert!(!seed.cached());
        assert!(client.observed.lock().unwrap().is_none());
        assert!(checked.check_identity(client, UnixTime::now()).is_err());

        assert_eq!(host.read().await.unwrap().root_applied, log(1, 1, 5));
        assert!(checked.confirm(client.idle_limit()).is_err());
        assert!(seed.cached());
        gate.wait().await;
    };
    let (stale, ()) = timeout(Duration::from_secs(6), async {
        tokio::join!(active, invalidate)
    })
    .await
    .unwrap();
    assert_eq!(stale.unwrap_err().kind(), io::ErrorKind::Other);
    assert!(seed.cached());
    host.read().await.unwrap();
    assert_eq!(host.counts(), (2, 3, 1));
    host.shutdown().await;
}
