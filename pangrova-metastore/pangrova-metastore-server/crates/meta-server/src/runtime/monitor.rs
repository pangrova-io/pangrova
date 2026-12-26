//! Listener admission, readiness and first-failure notification for one host.
use super::fail;
use meta_raft::node::RunningGroup;
use std::{future::Future, io, sync::Arc};
use tokio::{sync::watch, task::JoinHandle, time::Instant};

/// A long-lived task ending before the host requests shutdown is fatal, even
/// if a transport returns Ok after its incoming stream ends. Keep the first
/// failure for late subscribers and leave the JoinHandle with the drain owner.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum HostState {
    Running,
    RemoteReady,
    Draining,
    Failed(&'static str),
}

#[derive(Clone)]
pub struct HostMonitor {
    pub(super) state: watch::Sender<HostState>,
    pub(super) peer: Arc<meta_service::transport::listener::ListenerMetrics>,
    pub(super) user: Arc<meta_service::transport::listener::ListenerMetrics>,
    pub(super) groups: Arc<[std::sync::Weak<RunningGroup>]>,
}

struct TaskGuard {
    monitor: HostMonitor,
    failure: &'static str,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.monitor.stop(HostState::Failed(self.failure));
    }
}

impl HostMonitor {
    pub(super) fn new() -> Self {
        Self {
            state: watch::Sender::new(HostState::Running),
            peer: Arc::default(),
            user: Arc::default(),
            groups: Arc::default(),
        }
    }

    pub fn report_metrics(&self, mode: &str, group: &str) {
        crate::observability::report_metrics(mode, group, &self.peer, &self.user, &self.groups);
    }

    pub(super) fn stop(&self, next: HostState) {
        self.state.send_if_modified(|current| {
            if !matches!(*current, HostState::Running | HostState::RemoteReady) {
                return false;
            }
            *current = next;
            true
        });
    }

    pub(super) fn on_accept_failure(
        &self,
        failure: &'static str,
    ) -> impl FnOnce() + Send + 'static {
        let monitor = self.clone();
        move || monitor.stop(HostState::Failed(failure))
    }

    pub(super) fn spawn<F>(&self, failure: &'static str, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // Capture before spawning so cancellation before the first poll and
        // unwinding both close admission without waiting on a second task.
        let guard = TaskGuard {
            monitor: self.clone(),
            failure,
        };
        tokio::spawn(async move {
            let _guard = guard;
            future.await
        })
    }

    pub(super) fn running(&self) -> bool {
        matches!(
            *self.state.borrow(),
            HostState::Running | HostState::RemoteReady
        )
    }

    pub(super) fn activate_remote(&self, end: Instant) -> io::Result<()> {
        let mut expired = false;
        self.state.send_if_modified(|state| {
            if Instant::now() >= end {
                expired = true;
                return false;
            }
            if *state != HostState::Running {
                return false;
            }
            *state = HostState::RemoteReady;
            true
        });
        if expired {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "remote activation deadline",
            ));
        }
        if *self.state.borrow() != HostState::RemoteReady {
            return Err(fail("remote host stopped before activation"));
        }
        Ok(())
    }

    /// An explicit bootstrap and ordinary serving are disjoint phases.
    /// Draining must never restore the authority of a pending target.
    pub(crate) fn target_activated(&self) -> io::Result<bool> {
        match *self.state.borrow() {
            HostState::Running => Ok(false),
            HostState::RemoteReady => Ok(true),
            HostState::Draining | HostState::Failed(_) => Err(fail("remote target stopped")),
        }
    }

    pub(super) fn remote_ready(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let monitor = self.clone();
        move || *monitor.state.borrow() == HostState::RemoteReady
    }

    pub async fn failure(&self) -> &'static str {
        let mut events = self.state.subscribe();
        let event = events
            .wait_for(|state| matches!(state, HostState::Failed(_)))
            .await;
        match event.as_deref() {
            Ok(HostState::Failed(reason)) => reason,
            _ => "host_monitor_unavailable",
        }
    }

    pub(super) fn guard<S>(
        &self,
        service: S,
    ) -> tonic::service::interceptor::InterceptedService<S, Self> {
        tonic::service::interceptor::InterceptedService::new(service, self.clone())
    }
}

impl tonic::service::Interceptor for HostMonitor {
    fn call(&mut self, request: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        if !self.running() {
            return Err(tonic::Status::unavailable("Meta host is draining"));
        }
        Ok(request)
    }
}
