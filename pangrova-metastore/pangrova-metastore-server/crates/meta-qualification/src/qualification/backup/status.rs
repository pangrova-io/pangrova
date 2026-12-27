//! Count one actual supervisor turn, including mandatory refreshes after a
//! durable transition. Provider RPC counters live at the mTLS server, outside
//! this task. Election polling and independent clients are not status reads.
use super::{
    recovery_deadline, runtime::RunningUserHost, Ordering, ProviderCounters, TrustedReadClock,
};
use meta_service::backup::RootBackupRunResult;
use std::{future::Future, io};

async fn checked(
    work: impl Future<Output = io::Result<RootBackupRunResult>>,
    expected: &[&str],
) -> io::Result<RootBackupRunResult> {
    #[cfg(feature = "recovery-test-ledger")]
    {
        let (result, reads) = meta_raft::node::recovery_observation::observe(work).await;
        assert_eq!(
            reads, expected,
            "unexpected recovery status reads: {result:?}"
        );
        result
    }
    #[cfg(not(feature = "recovery-test-ledger"))]
    {
        let _ = expected;
        work.await
    }
}

pub(super) async fn recover(
    host: &RunningUserHost,
    clock: &dyn TrustedReadClock,
    expected: &[&str],
) -> io::Result<RootBackupRunResult> {
    checked(host.run_root_recovery(recovery_deadline(clock)), expected).await
}

pub(super) async fn reject_provider(
    host: &RunningUserHost,
    clock: &dyn TrustedReadClock,
    provider: [u8; 32],
    counters: &ProviderCounters,
) {
    let activity = || {
        [
            &counters.preflight_calls,
            &counters.admits,
            &counters.put_calls,
            &counters.verify_calls,
            &counters.read_calls,
            &counters.reverse_reads,
        ]
        .map(|count| count.load(Ordering::Acquire))
    };
    let before = activity();
    let result = checked(
        meta_server::qualification_support::qualify_recovery_credential(
            host,
            provider,
            recovery_deadline(clock),
        ),
        &["Failed"],
    )
    .await;
    assert!(result.is_err(), "provider acted as recovery administrator");
    assert_eq!(activity(), before, "rejected role performed provider I/O");
}
