use super::*;
use tonic::service::Interceptor;

const LIMIT: Duration = Duration::from_secs(5);

#[test]
fn target_readiness_requires_activation_and_stays_closed_after_stop() {
    for terminal in [
        HostState::Draining,
        HostState::Failed("peer_listener_exited"),
    ] {
        let monitor = HostMonitor::new();
        let ready = monitor.remote_ready();
        assert!(!ready());
        let expired = monitor.activate_remote(Instant::now()).unwrap_err();
        assert_eq!(expired.kind(), io::ErrorKind::TimedOut);
        assert!(!ready());
        monitor.activate_remote(Instant::now() + LIMIT).unwrap();
        assert!(ready() && monitor.running());
        monitor.stop(terminal);
        assert!(!ready());
        assert!(monitor.activate_remote(Instant::now() + LIMIT).is_err());
        assert!(!ready());
    }
}

#[test]
fn requested_group_can_be_any_exact_local_placement() {
    let mut raw = crate::config::input::tests::fixture();
    let mut second = raw["groups"][0].clone();
    second["group_id_hex"] = "6768".into();
    second["directory_component"] = "group-one".into();
    raw["groups"].as_array_mut().unwrap().push(second);
    let config = crate::config::OperatorConfig::parse(&serde_json::to_vec(&raw).unwrap()).unwrap();
    require_local_group(&config, "67").unwrap();
    require_local_group(&config, "6768").unwrap();
    for other in ["68", "0067", "676800"] {
        let error = require_local_group(&config, other).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
    assert_eq!(config.groups.len(), 2);
}

#[tokio::test]
async fn early_clean_listener_exit_is_sticky_and_closes_new_requests() {
    let mut monitor = HostMonitor::new();
    monitor.call(tonic::Request::new(())).unwrap();
    let task = monitor.spawn("user_listener_exited", async { Ok::<_, io::Error>(()) });
    task.await.unwrap().unwrap();
    let error = monitor.call(tonic::Request::new(())).unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    // The supervisor can subscribe after the listener has already stopped.
    assert_eq!(
        tokio::time::timeout(LIMIT, monitor.failure())
            .await
            .unwrap(),
        "user_listener_exited"
    );
}

#[tokio::test]
async fn task_panic_is_reported_and_the_original_handle_is_still_joinable() {
    let monitor = HostMonitor::new();
    let task = monitor.spawn("floor_maintenance_exited", async {
        panic!("injected maintenance task failure");
    });
    assert_eq!(
        tokio::time::timeout(LIMIT, monitor.failure())
            .await
            .unwrap(),
        "floor_maintenance_exited"
    );
    assert!(task.await.unwrap_err().is_panic());
}

#[tokio::test]
async fn cancellation_before_first_poll_preserves_the_first_failure() {
    let monitor = HostMonitor::new();
    let task = monitor.spawn("group_activation_exited", std::future::pending::<()>());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let listener = monitor.spawn("peer_listener_exited", async {
        Err::<(), _>(fail("transport failed"))
    });
    assert!(listener.await.unwrap().is_err());
    assert_eq!(
        tokio::time::timeout(LIMIT, monitor.failure())
            .await
            .unwrap(),
        "group_activation_exited"
    );
}

// Unit fixture for shutdown sequencing. No synthetic success is returned for
// physical group shutdown; those owners are covered by the process tests.
fn peer_host() -> RunningHost {
    let monitor = HostMonitor::new();
    let (stop, stopped) = oneshot::channel();
    let task = monitor.spawn("peer_listener_exited", async move {
        stopped.await.map_err(io::Error::other)
    });
    RunningHost {
        monitor,
        groups: BTreeMap::new(),
        peer_stop: Some(stop),
        peer_task: Some(task),
        shutdown: LIMIT,
        recovery: None,
        witness_spool: None,
        recovery_operation: LIMIT,
        provider_budget: None,
        activation_config: None,
        activation_task: None,
        tasks: meta_service::task::TaskGroup::new(),
    }
}

#[tokio::test]
async fn remote_peer_failure_is_terminal_without_a_signal() {
    let host = RemoteRunningHost { host: peer_host() };
    host.host.peer_task.as_ref().unwrap().abort();
    assert_eq!(
        tokio::time::timeout(LIMIT, host.monitor().failure())
            .await
            .unwrap(),
        "peer_listener_exited"
    );
    assert!(!host.peer_running());
    assert!(host.shutdown_at(Instant::now() + LIMIT).await.is_err());
}

#[tokio::test]
async fn planned_shutdown_closes_admission_before_draining_the_original_maintenance_owner() {
    let host = peer_host();
    let mut monitor = host.monitor.clone();
    let (stop, stopped) = oneshot::channel();
    let (user_exit, mut user_exited) = oneshot::channel();
    let task = monitor.spawn("user_listener_exited", async move {
        stopped.await.map_err(io::Error::other)?;
        user_exit
            .send(())
            .map_err(|_| fail("user exit observer lost"))
    });
    let (maintenance_stop, maintenance_stopped) = oneshot::channel();
    let (draining, drain_started) = oneshot::channel();
    let (ack, acknowledged) = oneshot::channel();
    let maintenance = monitor.spawn("floor_maintenance_exited", async move {
        maintenance_stopped.await.unwrap();
        draining.send(()).unwrap();
        acknowledged.await.unwrap();
    });
    let serving = RunningUserHost {
        host,
        stop: Some(stop),
        task,
        manual_recovery: None,
        maintenance: Some((maintenance_stop, maintenance)),
    };
    assert!(serving.user_running());
    let shutdown = tokio::spawn(serving.shutdown());
    tokio::time::timeout(LIMIT, drain_started)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        monitor.call(tonic::Request::new(())).unwrap_err().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        user_exited.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    assert!(!shutdown.is_finished());
    ack.send(()).unwrap();
    tokio::time::timeout(LIMIT, shutdown)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    user_exited.await.unwrap();
    assert!(matches!(*monitor.state.borrow(), HostState::Draining));
}

#[tokio::test]
async fn late_remote_shutdown_cannot_report_clean_completion() {
    let host = RemoteRunningHost { host: peer_host() };
    let expired = Instant::now() - Duration::from_secs(1);
    let error = host.shutdown_at(expired).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn interrupted_manual_recovery_keeps_its_owner_until_ack_and_drain() {
    let host = peer_host();
    let monitor = host.monitor.clone();
    let (stop, stopped) = oneshot::channel();
    let (exited, mut user_exit) = oneshot::channel();
    let task = monitor.spawn("user_listener_exited", async move {
        stopped.await.map_err(io::Error::other)?;
        exited.send(()).map_err(|_| fail("user exit observer lost"))
    });
    let (ack, acknowledged) = oneshot::channel();
    let recovery = tokio::spawn(async move {
        acknowledged.await.map_err(io::Error::other)?;
        Ok(RootBackupRunResult {
            released_at: PersistedLogId {
                term: 1,
                node_id: 0,
                index: 11,
            },
            floor_hydration: Ok(true),
        })
    });
    let serving = RunningUserHost {
        host,
        stop: Some(stop),
        task,
        manual_recovery: Some(recovery),
        maintenance: None,
    };
    let mut changes = monitor.state.subscribe();
    let shutdown = tokio::spawn(serving.shutdown());
    tokio::time::timeout(LIMIT, changes.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!monitor.running());
    assert_eq!(
        user_exit.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    assert!(!shutdown.is_finished());
    ack.send(()).unwrap();
    tokio::time::timeout(LIMIT, shutdown)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    user_exit.await.unwrap();
}

#[tokio::test]
async fn unconfirmed_manual_recovery_never_reports_clean_shutdown() {
    let host = peer_host();
    let (stop, stopped) = oneshot::channel();
    let task = host.monitor.spawn("user_listener_exited", async move {
        stopped.await.map_err(io::Error::other)
    });
    let recovery = tokio::spawn(async { Err(fail("original acknowledgment unavailable")) });
    let serving = RunningUserHost {
        host,
        stop: Some(stop),
        task,
        manual_recovery: Some(recovery),
        maintenance: None,
    };
    let error = serving.shutdown().await.unwrap_err();
    assert!(error.to_string().contains("shutdown not confirmed"));
}

impl RunningUserHost {
    pub(crate) fn provider_budget(&self) -> Arc<Semaphore> {
        self.host.provider_budget.clone().unwrap()
    }

    // Use the same owner without replacing the configured administrator.
    pub(crate) async fn qualify_recovery_credential(
        &self,
        credential: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        let (supervisor, admin) = self.host.recovery.as_ref().unwrap();
        assert_ne!(*admin, credential);
        supervisor.run(credential, deadline).await
    }
}

#[tokio::test]
async fn host_shutdown_cancels_and_joins_owned_tasks() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let host = RunningHost::new(LIMIT, LIMIT);
    let stopped = Arc::new(AtomicBool::new(false));
    let observed = stopped.clone();
    host.tasks
        .spawn("runtime_test_task", move |mut cancellation| async move {
            cancellation.stopped().await;
            observed.store(true, Ordering::SeqCst);
        })
        .unwrap();
    host.shutdown().await.unwrap();
    assert!(stopped.load(Ordering::SeqCst));
}
