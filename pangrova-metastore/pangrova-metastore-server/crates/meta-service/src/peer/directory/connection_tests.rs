//! Actual pinned directory reads over the common generated peer service.
use super::{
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
    Arc::get_mut(&mut host.client).unwrap().seeds = vec![Seed::new(changed), Seed::new(next)];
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
    assert!(inflight.check_identity(client, UnixTime::now()).is_err());
    host.read().await.unwrap();
    assert!(inflight.confirm(client.idle_limit()).is_err());
    assert!(seed.cached());
    host.read().await.unwrap();
    assert_eq!(host.counts(), (2, 3, 0));
    host.shutdown().await;
}
