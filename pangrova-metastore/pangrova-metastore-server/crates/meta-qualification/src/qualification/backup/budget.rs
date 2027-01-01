//! Admit a real provider preflight, then queue a competing owner for the
//! whole shared budget. Once preflight returns, the next START must wait
//! without changing either durable slot, even though the node is leader.
use super::{
    runtime::RunningUserHost, shift, Ordering, ProviderCounters, ReadDeadline,
    RootBackupRecoveryStatus, RunningGroup, TrustedReadClock,
};
use meta_raft::replica::RootBackupPlan;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use tonic::Status;

type Resume = oneshot::Sender<()>;

#[derive(Clone, Default)]
pub(super) struct PreflightGate(Arc<Mutex<Option<oneshot::Sender<Resume>>>>);

impl PreflightGate {
    fn arm(&self) -> oneshot::Receiver<Resume> {
        let (arrived, waiting) = oneshot::channel();
        assert!(self.0.lock().unwrap().replace(arrived).is_none());
        waiting
    }

    pub(super) async fn after_authorization(&self) -> Result<(), Status> {
        let arrival = self.0.lock().unwrap().take();
        if let Some(arrived) = arrival {
            let (resume, paused) = oneshot::channel();
            arrived
                .send(resume)
                .map_err(|_| Status::cancelled("preflight observer gone"))?;
            paused
                .await
                .map_err(|_| Status::cancelled("preflight interrupted"))?;
        }
        Ok(())
    }
}

pub(super) async fn saturate_before_start(
    host: &RunningUserHost,
    group: &RunningGroup,
    clock: Arc<dyn TrustedReadClock>,
    admin: [u8; 32],
    original: &RootBackupPlan,
    counters: &ProviderCounters,
) {
    let pool = meta_server::qualification_support::provider_budget(host);
    let total = pool.available_permits();
    assert!(total > 0);
    let preflight = counters.preflight_gate.arm();
    let before = counters.preflight_calls.load(Ordering::Acquire);
    let now = clock.now().unwrap();
    // Keep the original signed wall horizon. Bound only the local queue wait.
    let deadline =
        ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(5)).unwrap();
    let dispatch = host.run_root_recovery(deadline);
    tokio::pin!(dispatch);
    let resume = tokio::select! {
        ready = preflight => ready.unwrap(),
        result = &mut dispatch => panic!("expected authorized preflight, got {result:?}"),
    };
    assert_eq!(pool.available_permits(), total - 1);
    let competitor = pool.clone().acquire_many_owned(total.try_into().unwrap());
    tokio::pin!(competitor);
    // Poll first to enter the FIFO before allowing the provider to respond.
    tokio::select! {
        biased;
        _ = &mut competitor => panic!("preflight lost its provider permit"),
        _ = std::future::ready(()) => resume.send(()).unwrap(),
    }
    let held = tokio::select! {
        acquired = &mut competitor => acquired.unwrap(),
        result = &mut dispatch => panic!("dispatch skipped provider queue: {result:?}"),
    };
    assert_eq!(pool.available_permits(), 0);
    assert!(dispatch.await.is_err());
    assert!(
        deadline.remaining_monotonic().is_zero(),
        "dispatch failed before the queue expired"
    );
    assert_eq!(counters.preflight_calls.load(Ordering::Acquire), before + 1);
    assert_eq!(counters.put_calls.load(Ordering::Acquire), 0);
    assert_eq!(counters.admits.load(Ordering::Acquire), 0);
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), 0);

    // Keep provider I/O saturated while the independent ReadIndex checks
    // the real durable attempt, including its sequence and both reservations.
    let now = clock.now().unwrap();
    let status = group
        .root_backup_recovery_status(
            admin,
            clock,
            ReadDeadline::start(now, shift(now, 5)).unwrap(),
        )
        .await
        .unwrap();
    let RootBackupRecoveryStatus::Active(actual) = status else {
        panic!("provider queue changed the active backup");
    };
    assert_eq!(
        actual.active(),
        original.active(),
        "START committed without capacity"
    );
    drop(held);
    assert_eq!(pool.available_permits(), total);
}
