//! Real mTLS handshakes. Server-side application dispatch and reverse
//! authorization are exercised by the root recovery process tests.
use super::*;
use meta_protocol::command_model::InstantValue;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use std::{
    fs,
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
};
use tokio::net::TcpListener;
use tokio_stream::{wrappers::TcpListenerStream, StreamExt};
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};

#[path = "../../../../../testing/pki.rs"]
mod pki;

fn deadline() -> ReadDeadline {
    let start = InstantValue {
        epoch_second: 1,
        nano: 0,
    };
    ReadDeadline::start(
        start,
        InstantValue {
            epoch_second: 6,
            nano: 0,
        },
    )
    .unwrap()
}

struct Clock(i64);

impl TrustedReadClock for Clock {
    fn now(&self) -> io::Result<InstantValue> {
        Ok(InstantValue {
            epoch_second: self.0,
            nano: 0,
        })
    }
}

async fn checkout(
    client: &ProviderTransport,
    provider: &ProviderIdentity,
) -> io::Result<Connection> {
    client
        .checkout(&client.generation()?, provider, deadline())
        .await
}

#[test]
fn delayed_first_lookup_cannot_replace_a_newer_selection_or_cross_retirement() {
    let a = ProviderIdentity {
        certificate_sha256: [1; 32],
        enrollment_revision: 4,
        enrollment_sha256: [2; 32],
        process_sha256: [3; 32],
    };
    let mut b = a.clone();
    b.enrollment_revision += 1;
    let mut state = State::default();
    let initial = state.generation.clone();
    let (first, _) = state.select(&initial, &a).unwrap();
    // Concurrent first calls that resolved the same enrollment can proceed.
    assert!(Arc::ptr_eq(&first, &state.select(&initial, &a).unwrap().0));
    let (second, _) = state.select(&first, &b).unwrap();
    assert!(state.select(&first, &a).is_err());
    assert!(state.select(&initial, &b).is_err());
    assert!(Arc::ptr_eq(&state.generation, &second));
    // A -> B -> A does not restore either old observer.
    let (third, _) = state.select(&second, &a).unwrap();
    assert!(state.select(&first, &a).is_err());
    assert!(state.select(&initial, &a).is_err());
    assert!(Arc::ptr_eq(&state.generation, &third));
}

#[tokio::test]
async fn exact_provider_channel_is_role_bound_and_retired_on_error_change_or_idle() {
    let dir = std::env::temp_dir().join(format!("provider-channel-{}", std::process::id()));
    let mut build = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        build.mode(0o700);
    }
    build.create(&dir).unwrap();
    pki::write_ca(&dir);
    let provider = ProviderIdentity {
        certificate_sha256: pki::issue_cert(&dir, "provider"),
        enrollment_revision: 4,
        enrollment_sha256: [2; 32],
        process_sha256: [3; 32],
    };
    let read = |name: &str| fs::read(dir.join(name)).unwrap();
    let ca = read("ca.pem");
    let server = Identity::from_pem(read("provider.pem"), read("provider.key"));
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(&ca).unwrap())
        .unwrap();
    let roots = Arc::new(roots);
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let issue = |role: &str| {
        let expected = pki::issue_cert(&dir, role);
        let pem = read(&format!("{role}.pem"));
        let chain = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let identity = Identity::from_pem(pem, read(&format!("{role}.key")));
        let credentials =
            ClientIdentity::new(identity, chain.into(), roots.clone(), crypto.clone()).unwrap();
        assert_eq!(credentials.leaf(), expected);
        ProviderTransport::new(
            url.clone(),
            "127.0.0.1".into(),
            credentials,
            roots.clone(),
            crypto.clone(),
            Duration::from_secs(1),
        )
        .unwrap()
    };
    let admin = issue("admin");
    let voter = issue("peer");
    fs::remove_dir_all(&dir).unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let incoming = TcpListenerStream::new(listener).map(move |stream| {
        if stream.is_ok() {
            accepted.fetch_add(1, SeqCst);
        }
        stream
    });
    let (shutdown, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .tls_config(
                ServerTlsConfig::new()
                    .identity(server)
                    .client_ca_root(Certificate::from_pem(ca)),
            )
            .unwrap()
            .add_routes(tonic::service::Routes::default())
            .serve_with_incoming_shutdown(incoming, async { stopped.await.unwrap() })
            .await
            .unwrap();
    });

    let first = checkout(&admin, &provider).await.unwrap();
    admin.client(&first).unwrap();
    assert!(voter.client(&first).is_err());
    admin
        .return_read(first, deadline(), &Clock(2), None)
        .unwrap();
    let reused = checkout(&admin, &provider).await.unwrap();
    admin.client(&reused).unwrap();
    assert_eq!(connections.load(SeqCst), 1);
    let independent = checkout(&voter, &provider).await.unwrap();
    voter.client(&independent).unwrap();
    assert!(admin.client(&independent).is_err());
    assert_eq!(connections.load(SeqCst), 2);
    drop(independent);
    // No return on cancellation, transport failure or uncertain mutation.
    let future = UnixTime::since_unix_epoch(Duration::from_secs(2_524_608_000));
    assert!(!reused.verifier.current_at(future));
    assert!(!admin.local.current_at(future));
    assert!(admin.check_identity(&reused, future).is_err());
    drop(reused);
    let next = checkout(&admin, &provider).await.unwrap();
    assert_eq!(connections.load(SeqCst), 3);

    // A later process with the same leaf must not inherit the old connection,
    // even if an old checkout or resolver completes after its replacement.
    let stale = admin.generation().unwrap();
    let mut changed = provider.clone();
    changed.process_sha256 = [5; 32];
    let new = checkout(&admin, &changed).await.unwrap();
    admin.return_read(new, deadline(), &Clock(2), None).unwrap();
    let replacement = admin.generation().unwrap();
    // The first role query, in-flight revalidation error, and changed role
    // result all belong to A. None can roll back, consume or retire B.
    assert!(admin.checkout(&stale, &provider, deadline()).await.is_err());
    admin.retire(&stale);
    assert!(admin.confirm(&next, Err(invalid())).is_err());
    assert!(admin.confirm(&next, Ok(changed.clone())).is_err());
    assert!(admin.confirm(&next, Ok(provider.clone())).is_err());
    assert!(admin
        .return_read(next, deadline(), &Clock(2), None)
        .is_err());
    assert!(Arc::ptr_eq(&admin.generation().unwrap(), &replacement));
    let current = checkout(&admin, &changed).await.unwrap();
    admin
        .return_read(current, deadline(), &Clock(2), None)
        .unwrap();
    assert_eq!(connections.load(SeqCst), 4);
    changed.enrollment_revision += 1;
    let replaced = checkout(&admin, &changed).await.unwrap();
    admin
        .return_read(replaced, deadline(), &Clock(2), None)
        .unwrap();
    assert_eq!(connections.load(SeqCst), 5);

    let mut wrong = changed.clone();
    wrong.certificate_sha256 = [7; 32];
    assert!(checkout(&admin, &wrong).await.is_err());
    assert_eq!(connections.load(SeqCst), 6);
    assert!(admin.state.lock().unwrap().idle.is_none());
    // A successful lookup that changes the identity must revoke the
    // actual socket generation even when nobody has selected a successor.
    let replaced = checkout(&admin, &changed).await.unwrap();
    let active = admin.generation().unwrap();
    assert!(admin.confirm(&replaced, Ok(provider.clone())).is_err());
    assert!(!Arc::ptr_eq(&active, &admin.generation().unwrap()));
    assert!(admin.client(&replaced).is_err());
    assert!(admin.checkout(&active, &changed, deadline()).await.is_err());
    drop(replaced);

    for (wall, cold) in [(Clock(6), Clock(2)), (Clock(2), Clock(6))] {
        let expired = checkout(&admin, &changed).await.unwrap();
        admin.confirm(&expired, Ok(changed.clone())).unwrap();
        assert!(admin
            .return_read(expired, deadline(), &wall, Some(&cold))
            .is_err());
        assert!(admin.state.lock().unwrap().idle.is_none());
    }
    let last = checkout(&admin, &changed).await.unwrap();
    admin
        .return_read(last, deadline(), &Clock(2), None)
        .unwrap();
    assert_eq!(connections.load(SeqCst), 10);
    tokio::time::timeout(Duration::from_secs(4), async {
        while admin.state.lock().unwrap().idle.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    shutdown.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}
