//! User, admin and reverse provider services share the original group owners.
//! Maintenance drains before the reverse authority and peer listener stop.
use super::{
    confirm_listener, end_after, fail, report_held, startup_error, trust, HostMonitor, HostState,
    RunningHost,
};
use crate::{
    config::PeerTlsMaterial,
    user_admission::{LARGE_WIRE_BYTES, ORDINARY_WIRE_BYTES},
};
use meta_protocol::rpc::{
    coordinator_membership_service_server::CoordinatorMembershipServiceServer,
    root_directory_read_service_server::RootDirectoryReadServiceServer,
};
use meta_raft::state_machine::read_deadline::ReadDeadline;
use meta_service::root_backup_supervisor::RootBackupRunResult;
use meta_service::{
    transport::listener::bounded_incoming, worker_registry_transport::WorkerRegistryTransport,
};
use rustls::crypto::CryptoProvider;
use std::{future::Future, io, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Semaphore},
    task::JoinHandle,
    time::{timeout_at, Instant},
};
use tonic::transport::{Server, ServerTlsConfig};

pub struct RunningUserHost {
    pub(super) host: RunningHost,
    pub(super) stop: Option<oneshot::Sender<()>>,
    pub(super) task: JoinHandle<io::Result<()>>,
    pub(super) manual_recovery: Option<JoinHandle<io::Result<RootBackupRunResult>>>,
    pub(super) maintenance: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}
impl RunningUserHost {
    pub fn monitor(&self) -> &HostMonitor {
        &self.host.monitor
    }
    pub async fn run_root_recovery(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        self.host.run_root_recovery(deadline).await
    }

    /// The process can stop waiting on a signal or a failed listener. Keep
    /// custody of this one-shot workflow in the host so an original provider
    /// ACK can still be persisted before the reverse authority shuts down.
    pub async fn supervised_root_recovery(
        &mut self,
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        if self.manual_recovery.is_some() || self.maintenance.is_some() {
            return Err(fail("actual root recovery already supervised"));
        }
        let work = self.host.root_recovery_work(deadline)?;
        let task = self.manual_recovery.insert(tokio::spawn(work));
        let result = task.await;
        self.manual_recovery.take();
        result.map_err(|_| fail("manual root recovery task failed"))?
    }

    /// Run one bounded maintenance loop on the existing owner. A stop
    /// request prevents new ticks; in-flight original provider/ACK work
    /// drains before the user reverse authority or actual Raft is stopped.
    pub fn start_floor_maintenance(&mut self) -> io::Result<()> {
        if self.maintenance.is_some() || self.manual_recovery.is_some() {
            return Err(fail("invalid duplicate root maintenance task"));
        }
        let (supervisor, credential) = self
            .host
            .recovery
            .as_ref()
            .ok_or_else(|| fail("actual root recovery owner not bound"))?;
        let supervisor = supervisor.clone();
        let credential = *credential;
        let (stop, mut stopped) = oneshot::channel();
        let task = self
            .host
            .monitor
            .spawn("floor_maintenance_exited", async move {
                use meta_raft::state_machine::read_deadline::RECOVERY_MAINTENANCE_POLL_MILLIS;
                let interval = Duration::from_millis(RECOVERY_MAINTENANCE_POLL_MILLIS);
                let mut previous = None;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stopped => break,
                        _ = tokio::time::sleep(interval) => {}
                    }
                    match supervisor.maintenance_tick(credential).await {
                        Ok(()) => previous = None,
                        Err(error) => report_held("root maintenance", &error, &mut previous),
                    }
                }
            });
        self.maintenance = Some((stop, task));
        Ok(())
    }

    async fn finish_start(self, started: oneshot::Receiver<()>, end: Instant) -> io::Result<Self> {
        let ready = confirm_listener(
            started,
            end,
            || self.user_running(),
            "actual user listener startup not confirmed",
        )
        .await;
        if let Err(cause) = ready {
            // Transfer the original user task to the normal bounded drain.
            // The startup window may already be exhausted here.
            return Err(startup_error(cause, self.shutdown().await));
        }
        Ok(self)
    }

    pub fn user_running(&self) -> bool {
        self.monitor().running() && !self.task.is_finished() && self.host.peer_running()
    }
    pub async fn shutdown(self) -> io::Result<()> {
        let end = end_after(self.host.shutdown)?;
        self.shutdown_at(end).await
    }
    pub async fn shutdown_at(mut self, end: Instant) -> io::Result<()> {
        self.monitor().stop(HostState::Draining);
        let mut failed = false;
        if let Some(mut task) = self.manual_recovery.take() {
            match timeout_at(end, &mut task).await {
                Ok(Ok(Ok(out))) if out.floor_hydration.is_ok() => {}
                Ok(_) => failed = true,
                Err(_) => {
                    task.abort();
                    failed = true;
                }
            }
        }
        if let Some((stop, mut task)) = self.maintenance.take() {
            let _ = stop.send(());
            if !matches!(timeout_at(end, &mut task).await, Ok(Ok(()))) {
                task.abort();
                failed = true;
            }
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        // Stop new user calls before shutting down any Raft owner. The same
        // deadline governs both stages, no second time window on cancellation.
        match timeout_at(end, &mut self.task).await {
            Ok(Ok(Ok(()))) => {}
            _ => {
                self.task.abort();
                failed = true;
            }
        }
        let result = self.host.shutdown_at(end).await;
        if Instant::now() >= end {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "actual user/peer/Raft host shutdown exceeded absolute deadline",
            ));
        }
        if failed {
            return Err(fail("actual user/peer/Raft host shutdown not confirmed"));
        }
        result
    }
}
pub struct UserListenerConfig {
    pub(crate) bind: std::net::SocketAddr,
    pub(crate) tls: PeerTlsMaterial,
    pub(crate) max_groups: usize,
    pub(crate) requests: usize,
    pub(crate) admin_requests: usize,
    pub(crate) provider_control_requests: usize,
    pub(crate) per_connection: usize,
    pub(crate) max_message_bytes_total: usize,
    pub(crate) startup: Duration,
    pub(crate) admission: crate::user_admission::UserAdmissionLimits,
}
impl RunningHost {
    pub async fn start_user_listener(
        self,
        root_group_id: &[u8],
        cfg: UserListenerConfig,
        clock: Arc<dyn meta_raft::state_machine::TrustedReadClock>,
        crypto: Arc<CryptoProvider>,
    ) -> io::Result<RunningUserHost> {
        let (stop, stopped) = oneshot::channel();
        let (end, listener) = match self
            .prepare_user_listener(root_group_id, cfg, clock, crypto, stopped)
            .await
        {
            Ok(listener) => listener,
            Err(cause) => return Err(startup_error(cause, self.shutdown().await)),
        };
        let (ready, started) = oneshot::channel();
        let task = self.monitor.spawn("user_listener_exited", async move {
            if Instant::now() >= end {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "user listener startup deadline",
                ));
            }
            ready
                .send(())
                .map_err(|_| fail("user startup no longer waiting"))?;
            listener.await
        });
        RunningUserHost {
            host: self,
            stop: Some(stop),
            task,
            manual_recovery: None,
            maintenance: None,
        }
        .finish_start(started, end)
        .await
    }

    /// Finish all fallible setup before spawning. Binding and TLS errors
    /// must reach the launcher with their original cause. Every service
    /// shares the same host-owned group instances and admission limits.
    async fn prepare_user_listener(
        &self,
        root_group_id: &[u8],
        cfg: UserListenerConfig,
        clock: Arc<dyn meta_raft::state_machine::TrustedReadClock>,
        crypto: Arc<CryptoProvider>,
        stopped: oneshot::Receiver<()>,
    ) -> io::Result<(
        Instant,
        impl Future<Output = io::Result<()>> + Send + 'static,
    )> {
        let end = end_after(cfg.startup)?;
        if cfg.bind.port() == 0
            || cfg.max_groups == 0
            || self.groups.len() > cfg.max_groups
            || cfg.requests == 0
            || cfg.requests > Semaphore::MAX_PERMITS
            || cfg.admin_requests == 0
            || cfg.provider_control_requests == 0
            || cfg.per_connection == 0
            || cfg.per_connection > cfg.requests
            || cfg.admission.charged_bytes(
                cfg.requests,
                cfg.admin_requests,
                cfg.provider_control_requests,
                cfg.per_connection,
            )? != cfg.max_message_bytes_total
        {
            return Err(fail("invalid finite user listener admission"));
        }
        let root = self
            .group(root_group_id)
            .ok_or_else(|| fail("exact local root owner missing"))?;
        let tls = trust(cfg.tls)?;
        let ordinary = Arc::new(Semaphore::new(cfg.requests));
        let seal = Arc::new(meta_service::read_cursor_seal::ReadCursorSeal::new(crypto)?);
        let service = meta_service::execution::ExecutionOwnerService::new(
            root.clone(),
            self.groups.values().cloned().collect(),
            cfg.max_groups,
            clock.clone(),
            ordinary.clone(),
        )?;
        let directory = meta_service::directory_route_service::RootDirectoryReadService::new(
            root.clone(),
            clock.clone(),
            ordinary.clone(),
        );
        let workers = meta_service::worker_registry_service::WorkerRegistryService::new(
            root.clone(),
            self.groups.values().cloned().collect(),
            cfg.max_groups,
            clock.clone(),
            ordinary.clone(),
            cfg.admission.worker_list_sessions,
            cfg.admission.worker_scan_bytes,
            seal.clone(),
        )?;
        let coordinators =
            meta_service::coordinator_membership_service::CoordinatorMembershipService::new(
                root.clone(),
                clock.clone(),
                ordinary,
                seal.clone(),
                cfg.admission.catalog_sessions,
                cfg.admission.catalog_capture_records,
                cfg.admission.catalog_capture_bytes,
                cfg.admission.catalog_total_bytes,
                cfg.admission.catalog_workflow_millis,
            )?;
        let journal = meta_service::query_journal_service::QueryJournalService::new(
            root.clone(),
            clock.clone(),
            seal,
            Arc::new(Semaphore::new(cfg.admission.query_journal_requests)),
        );
        let task_windows = meta_service::task_window_service::TaskWindowService::new(
            root.clone(),
            self.groups.values().cloned().collect(),
            cfg.max_groups,
            clock.clone(),
            cfg.admission.task_window_requests,
        )?;
        let admin = meta_service::root_recovery_service::RootRecoveryService::new(
            root.clone(),
            clock.clone(),
            Arc::new(Semaphore::new(cfg.admin_requests)),
        );
        let provider = meta_service::backup_authority_service::BackupAuthorityService::new(
            root.clone(),
            clock.clone(),
            Arc::new(Semaphore::new(cfg.provider_control_requests)),
            self.witness_spool
                .as_ref()
                .ok_or_else(|| fail("actual captured witness spool absent"))?
                .clone(),
            self.recovery_operation,
        )?;
        let source = meta_service::source_authority_service::SourceAuthorityService::new(
            root.clone(),
            clock.clone(),
            cfg.admission.source_requests,
        )?;
        let bootstrap = meta_service::source_bootstrap_service::SourceBootstrapService::new(
            root.clone(),
            clock.clone(),
            cfg.admission.source_bootstrap_requests,
        )?;
        let groups = meta_service::root_group_service::RootGroupProvisionService::new(
            root,
            clock,
            cfg.admission.group_provision_requests,
        )?;
        let listener = timeout_at(end, TcpListener::bind(cfg.bind))
            .await
            .map_err(|_| fail("user listener bind deadline"))??;

        let admission = self.monitor.clone();
        let tls = ServerTlsConfig::new()
            .identity(tls.identity)
            .client_ca_root(tls.ca)
            .client_auth_optional(false);
        let incoming = bounded_incoming(
            listener,
            cfg.admission.max_connections,
            admission.user.clone(),
            admission.on_accept_failure("user_listener_exited"),
        )?;
        let router = Server::builder()
            .concurrency_limit_per_connection(cfg.per_connection)
            .max_concurrent_streams(Some(cfg.per_connection as u32))
            .tls_config(tls)
            .map_err(|_| fail("user TLS config rejected"))?
            .add_service(admission.guard(service.into_server()))
            .add_service(
                admission.guard(
                    RootDirectoryReadServiceServer::new(directory)
                        .max_decoding_message_size(ORDINARY_WIRE_BYTES)
                        .max_encoding_message_size(ORDINARY_WIRE_BYTES),
                ),
            )
            .add_service(admission.guard(admin.into_server()))
            // In-flight maintenance still needs its original reverse
            // authority until it has handed off physical custody.
            .add_service(provider.into_server())
            .add_service(admission.guard(WorkerRegistryTransport::new(workers)))
            .add_service(
                admission.guard(
                    CoordinatorMembershipServiceServer::new(coordinators)
                        .max_decoding_message_size(ORDINARY_WIRE_BYTES)
                        .max_encoding_message_size(LARGE_WIRE_BYTES),
                ),
            )
            .add_service(admission.guard(journal.into_server()))
            .add_service(admission.guard(task_windows.into_server()))
            .add_service(admission.guard(source.into_server()))
            .add_service(admission.guard(bootstrap.into_server()))
            .add_service(admission.guard(groups.into_server()));
        let serve = async move {
            router
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = stopped.await;
                })
                .await
                .map_err(|_| fail("actual user/admin/provider TLS listener stopped"))
        };
        Ok((end, serve))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: Duration = Duration::from_secs(5);

    // Observe actual task drains. The user listener deliberately acknowledges
    // its stop on a later poll to distinguish an orderly join from an abort.
    fn listeners() -> (RunningUserHost, tokio::sync::mpsc::Receiver<&'static str>) {
        let mut host = RunningHost::new(LIMIT, LIMIT);
        let (events, observed) = tokio::sync::mpsc::channel(2);
        let peers = events.clone();
        let (peer_stop, peer_stopped) = oneshot::channel();
        host.peer_stop = Some(peer_stop);
        host.peer_task = Some(host.monitor.spawn("peer_listener_exited", async move {
            peer_stopped.await.map_err(io::Error::other)?;
            peers.send("peer").await.map_err(io::Error::other)
        }));
        let (stop, stopped) = oneshot::channel();
        let task = host.monitor.spawn("user_listener_exited", async move {
            stopped.await.map_err(io::Error::other)?;
            tokio::task::yield_now().await;
            events.send("user").await.map_err(io::Error::other)
        });
        (
            RunningUserHost {
                host,
                stop: Some(stop),
                task,
                manual_recovery: None,
                maintenance: None,
            },
            observed,
        )
    }

    #[tokio::test]
    async fn queued_ready_after_deadline_or_lost_ready_drains_both_original_listeners() {
        for late in [true, false] {
            let (serving, mut observed) = listeners();
            let monitor = serving.monitor().clone();
            let (ready, started) = oneshot::channel();
            let end = if late {
                ready.send(()).unwrap();
                Instant::now() - Duration::from_secs(1)
            } else {
                drop(ready);
                Instant::now() + LIMIT
            };
            let Err(error) = serving.finish_start(started, end).await else {
                panic!("listener exposed without an on-time readiness signal")
            };
            assert_eq!(
                error.kind(),
                if late {
                    io::ErrorKind::TimedOut
                } else {
                    io::ErrorKind::Other
                }
            );
            assert_eq!(
                error.to_string(),
                "actual user listener startup not confirmed"
            );
            assert_eq!(observed.try_recv(), Ok("user"));
            assert_eq!(observed.try_recv(), Ok("peer"));
            assert!(matches!(*monitor.state.borrow(), HostState::Draining));
        }
    }

    #[tokio::test]
    async fn on_time_ready_requires_a_live_peer_and_user_listener() {
        for peer_failed in [false, true] {
            let (serving, mut observed) = listeners();
            if peer_failed {
                serving.host.peer_task.as_ref().unwrap().abort();
                tokio::time::timeout(LIMIT, serving.monitor().failure())
                    .await
                    .unwrap();
            }
            let (ready, started) = oneshot::channel();
            ready.send(()).unwrap();
            let result = serving.finish_start(started, Instant::now() + LIMIT).await;
            if peer_failed {
                let Err(error) = result else {
                    panic!("failed peer accepted")
                };
                assert!(error.to_string().contains("startup shutdown not confirmed"));
                assert_eq!(observed.try_recv(), Ok("user"));
            } else {
                let running = result.unwrap();
                assert!(running.user_running());
                assert_eq!(
                    observed.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                );
                running.shutdown().await.unwrap();
                assert_eq!(observed.try_recv(), Ok("user"));
                assert_eq!(observed.try_recv(), Ok("peer"));
            }
        }
    }
}
