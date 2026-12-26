use super::*;
use meta_protocol::storage_model::MembershipLimits;
use meta_raft::state_machine::{GroupArchiveAuthority, PeerArchiveAuthority};
use tokio::time::{timeout, Duration};

struct NoClock;
impl TrustedReadClock for NoClock {
    fn now(&self) -> io::Result<InstantValue> {
        panic!("permit accounting must not read the clock")
    }
}

#[tokio::test]
async fn receipt_snapshot_and_recovery_share_one_bounded_provider() {
    let root = crate::witness_spool::tests::test_dir("pangrova-role-pool");
    let spool = crate::witness_spool::WitnessSpoolPool::new(&root, 8, 16, 8).unwrap();
    let limits = SnapshotLimits {
        membership: MembershipLimits {
            max_configs: 2,
            max_voters_per_config: 3,
            max_nodes: 3,
            max_endpoint_bytes: 256,
            max_payload_bytes: 4096,
        },
        supported_features: 0,
        max_manifest_bytes: 4096,
        max_records: 32,
        max_stream_bytes: 8192,
        max_key_bytes: 128,
        max_value_bytes: 512,
    };
    let budget = Arc::new(Semaphore::new(2));
    let authority = Arc::new(
        RootArchiveAuthority::new(
            LocalRootRecoveryIdentity {
                process_incarnation: vec![7],
                certificate_sha256: [1; 32],
            },
            limits,
            Arc::new(NoClock),
            budget.clone(),
            Handle::current(),
            spool,
        )
        .unwrap(),
    );
    let peer: Arc<dyn PeerArchiveAuthority> = authority.clone();
    let group: Arc<dyn GroupArchiveAuthority> = authority;
    let install: Arc<dyn SnapshotInstallAuthority> = peer.clone();
    let receipt: Arc<dyn ReceiptAdmissionAuthority> = group.clone();
    let recovery: Arc<dyn RootRecoveryAuthority> = peer;
    for permits in [
        install.provider_io_permits(),
        receipt.provider_io_permits(),
        recovery.provider_io_permits(),
        group.provider_io_permits(),
    ] {
        assert!(Arc::ptr_eq(&budget, &permits));
    }
    let first = install.provider_io_permits().try_acquire_owned().unwrap();
    let second = receipt.provider_io_permits().try_acquire_owned().unwrap();
    assert!(timeout(
        Duration::from_millis(10),
        recovery.provider_io_permits().acquire_owned()
    )
    .await
    .is_err());
    drop(first);
    let admitted = recovery.provider_io_permits().try_acquire_owned().unwrap();
    assert_eq!(budget.available_permits(), 0);
    drop((second, admitted));
    assert_eq!(budget.available_permits(), 2);
    let (ready, held) = tokio::sync::oneshot::channel();
    let permits = receipt.provider_io_permits();
    let running = tokio::spawn(async move {
        let _held = permits.acquire_owned().await.unwrap();
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    held.await.unwrap();
    assert_eq!(budget.available_permits(), 1);
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    assert_eq!(budget.available_permits(), 2);
    budget.close();
    assert!(group.provider_io_permits().acquire_owned().await.is_err());
    assert!(install.provider_io_permits().acquire_owned().await.is_err());
    std::fs::remove_dir(root).unwrap();
}
