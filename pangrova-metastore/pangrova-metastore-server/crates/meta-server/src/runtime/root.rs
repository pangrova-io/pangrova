//! Root genesis, committed restart and activation of verified target groups.
use super::{end_after, fail, remaining, startup_error, trust, HostMonitor, RunningHost};
use crate::{
    authority::{expected_membership, require_placement},
    authority::{LocalRootAuthority, RootPeerTransition},
    config::ValidatedHost,
};
use meta_raft::node::{PreparedGroup, RunningGroup};
use meta_service::peer::{PeerNetworkFactory, PeerService};
use openraft::async_runtime::WatchReceiver;
use rustls::crypto::CryptoProvider;
use std::{
    io,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{timeout_at, Instant},
};

#[derive(Clone, Copy)]
pub enum RootStart {
    Fresh,
    ResumePending,
}

/// The root-only peer host is not exposed to client/admin listeners while the
/// original signed genesis commitment remains Pending.
pub struct BootstrappingHost {
    running: RunningHost,
    root: Arc<RunningGroup>,
    verified: Arc<meta_protocol::root::bootstrap::VerifiedRootBootstrap>,
    proposer: Option<meta_raft::node::RootGenesisProposer>,
    ready: Option<meta_raft::node::RootReadyProposer>,
    genesis_command: meta_protocol::root::genesis::RootGenesisCommand,
    collector: PeerNetworkFactory<Arc<RootPeerTransition>>,
    operation_timeout: Duration,
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
}
impl BootstrappingHost {
    pub fn monitor(&self) -> &HostMonitor {
        &self.running.monitor
    }
    /// Actual membership and exact committed genesis marker remain queryable
    /// even when a prior write reply was unknown; the consumed handle is
    /// never implicitly replaced or replayed.
    #[cfg(test)]
    pub(crate) fn weak_owner_for_test(&self) -> std::sync::Weak<RunningGroup> {
        Arc::downgrade(&self.root)
    }
    pub async fn status(&self) -> io::Result<meta_raft::node::RootBootstrapStatus> {
        self.root.bootstrap_marker_status(&self.verified).await
    }
    pub async fn is_ready(&self) -> io::Result<bool> {
        if !self.running.peer_running() {
            return Err(fail("actual root peer listener inactive"));
        }
        self.root.root_genesis_ready(&self.verified).await
    }
    /// Bounded explicit bootstrap supervisor. It retries only peer witness
    /// reads while the original write handle remains unused. A submitted
    /// Genesis/Ready handle is one-use; any unknown is resolved solely by
    /// polling actual durable markers, never by blind duplicate proposal.
    pub async fn await_initial_ready(&mut self, timeout: Duration) -> io::Result<()> {
        use meta_raft::node::RootBootstrapStatus;
        let end = end_after(timeout)?;
        let mut last_error: Option<String> = None;
        let mut metrics = self.root.metrics();
        loop {
            if timeout_at(end, self.is_ready())
                .await
                .map_err(|_| fail("initial Ready deadline"))??
            {
                // A ready future can win timeout_at even after the timer elapsed.
                remaining(end)?;
                return Ok(());
            }
            if timeout_at(end, self.root.is_local_leader())
                .await
                .map_err(|_| fail("initial leadership observation deadline"))?
            {
                match timeout_at(end, self.status())
                    .await
                    .map_err(|_| fail("initial root durable marker deadline"))??
                {
                    RootBootstrapStatus::Pending if self.proposer.is_some() => {
                        // The one-use handle remains available only before
                        // actual proposal submission. Unknown is not retried.
                        if let Ok(Err(error)) =
                            timeout_at(end, self.propose_genesis_until(end)).await
                        {
                            last_error = Some(error.to_string())
                        }
                    }
                    RootBootstrapStatus::Committed(_) if self.ready.is_some() => {
                        // Missing voter ACK is read-only. It may become
                        // available; the actual Ready proposal consumes the
                        // handle only after a complete verified roster.
                        if let Ok(Err(error)) =
                            timeout_at(end, self.collect_and_declare_ready(end)).await
                        {
                            last_error = Some(error.to_string())
                        }
                    }
                    _ => {}
                }
            }
            let delay = remaining(end)
                .map_err(|_| {
                    io::Error::other(last_error.clone().unwrap_or_else(|| {
                        "initial Ready deadline expired while observing durable state".into()
                    }))
                })?
                .min(Duration::from_millis(50));
            tokio::select! {
                _ = metrics.changed() => {}
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }
    #[cfg(test)]
    pub(crate) async fn propose_genesis(
        &mut self,
    ) -> io::Result<meta_protocol::command::TypedResponse> {
        self.propose_genesis_until(end_after(self.operation_timeout)?)
            .await
    }

    async fn propose_genesis_until(
        &mut self,
        startup_deadline: Instant,
    ) -> io::Result<meta_protocol::command::TypedResponse> {
        if !self.running.peer_running() || !self.root.is_local_leader().await {
            return Err(fail(
                "root peer listener inactive or not current local leader",
            ));
        }
        let now = self.clock.now()?;
        let end = end_after(self.operation_timeout)?.min(startup_deadline);
        remaining(end)?;
        let proposer = self.proposer.take().ok_or_else(|| {
            fail("original genesis proposal already consumed; inspect durable marker")
        })?;
        timeout_at(end, proposer.commit(self.genesis_command.clone(), now))
            .await
            .map_err(|_| fail("root genesis proposal outcome unknown at deadline"))?
    }
    /// Observe each exact original initial voter over the same pinned mTLS
    /// transport. Missing, stale, changed or unknown voter cannot establish Ready.
    /// Retention release is the separate exact recovery-qualified command.
    /// Reads may safely repeat before any release proposal; the actual write
    /// handle is one-use and an uncertain outcome is resolved via marker.
    async fn collect_and_declare_ready(
        &mut self,
        startup_deadline: Instant,
    ) -> io::Result<meta_protocol::command::TypedResponse> {
        use meta_raft::node::RootBootstrapStatus;
        if !self.running.peer_running() || !self.root.is_local_leader().await {
            return Err(fail(
                "root peer listener inactive or not current local leader",
            ));
        }
        let RootBootstrapStatus::Committed(genesis_id) = self.status().await? else {
            return Err(fail("root genesis not yet committed"));
        };
        if self.root.root_genesis_ready(&self.verified).await? {
            return Err(fail(
                "root readiness already committed; inspect actual marker",
            ));
        }
        let end = end_after(self.operation_timeout)?.min(startup_deadline);
        remaining(end)?;
        let descriptor = &self.verified.manifest().descriptor;
        let signed = self.verified.body_sha256();
        let genesis = self.verified.manifest().root_genesis_sha256;
        // The marker exposes actual membership SHA only through the actual
        // selected local root acknowledgment, not a caller-provided digest.
        let membership = self
            .root
            .root_genesis_initial_membership_hash(&self.verified)
            .await?;
        let mut acks = Vec::with_capacity(descriptor.replica_nodes.len());
        for peer in &descriptor.replica_nodes {
            if peer.placement == *self.root.placement() {
                continue;
            }
            acks.push(
                self.collector
                    .collect_root_genesis_applied(
                        peer,
                        descriptor.membership_log_id,
                        signed,
                        genesis,
                        membership,
                        genesis_id,
                        end,
                    )
                    .await?,
            );
        }
        let local = timeout_at(
            end,
            self.root
                .root_genesis_local_ack(signed, genesis, membership, genesis_id),
        )
        .await
        .map_err(|_| fail("actual local applied ack deadline"))??;
        acks.push(local);
        acks.sort_by_key(|a| a.node_id);
        let proof = meta_protocol::root::genesis::RootGenesisReadyProof { acks };
        proof
            .canonical_bytes()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let _ = remaining(end)?;
        let owner = self.ready.take().ok_or_else(|| {
            fail("original Ready proposal already consumed; inspect durable marker")
        })?;
        timeout_at(end, owner.declare_ready(proof))
            .await
            .map_err(|_| fail("root Ready proposal outcome unknown at deadline"))?
    }
    /// Consumed commitment is necessary but not alone sufficient for client
    /// readiness. Verify the actual local committed directory descriptor and
    /// apply-time membership before exposing the same host to service assembly.
    pub async fn into_committed(mut self) -> io::Result<RunningHost> {
        let result = async {
            use meta_raft::node::RootBootstrapStatus;
            if !self.running.peer_running()
                || !matches!(self.status().await?, RootBootstrapStatus::Committed(_))
                || !self.root.root_genesis_ready(&self.verified).await?
            {
                return Err(fail(
                    "actual signed root genesis/all-voter Ready not committed",
                ));
            }
            let descriptor = self.root.local_root_peer_descriptor().await?;
            if descriptor != self.verified.manifest().descriptor {
                return Err(fail("actual root descriptor differs from signed genesis"));
            }
            Ok::<_, io::Error>(())
        }
        .await;
        if let Err(error) = result.and_then(|()| self.running.start_group_activation()) {
            return Err(startup_error(error, self.shutdown().await));
        }
        Ok(self.running)
    }
    pub async fn shutdown(self) -> io::Result<()> {
        let end = end_after(self.running.shutdown)?;
        self.shutdown_at(end).await
    }
    pub async fn shutdown_at(self, end: Instant) -> io::Result<()> {
        let Self {
            running,
            root,
            verified,
            proposer,
            ready,
            genesis_command,
            collector,
            clock,
            ..
        } = self;
        drop((
            root,
            verified,
            proposer,
            ready,
            genesis_command,
            collector,
            clock,
        ));
        running.shutdown_at(end).await
    }
}

/// Starts the same actual Raft/physical owner and the same original bounded
/// peer listener. Only an independently verified signed enrollment and
/// exact launcher process identity may enter this explicit root path.
pub async fn start_root(
    mut validated: ValidatedHost,
    mode: RootStart,
    verified: Arc<meta_protocol::root::bootstrap::VerifiedRootBootstrap>,
    genesis_command: meta_protocol::root::genesis::RootGenesisCommand,
    actual_process_incarnation: &[u8],
    current: Arc<LocalRootAuthority>,
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
    provider: Arc<CryptoProvider>,
) -> io::Result<BootstrappingHost> {
    use meta_raft::node::{PreparedRootBootstrap, RunningRootBootstrap};
    let end = end_after(validated.startup)?;
    if validated.groups.len() != 1 {
        return Err(fail(
            "explicit initial root host requires exactly one local group",
        ));
    }
    let backup_provider = validated.take_root_provider()?;
    let spec = validated
        .groups
        .into_iter()
        .next()
        .ok_or_else(|| fail("missing local root"))?;
    let tls = trust(validated.tls)?;
    let tasks = meta_service::task::TaskGroup::new();
    let assembly = super::provider::RootProviderAssembly::new(
        backup_provider,
        &tls,
        actual_process_incarnation,
        spec.storage.snapshot,
        clock.clone(),
        provider.clone(),
        validated.connect,
        validated.recovery_operation,
        validated.ack_persistence,
        validated.provider_io_workers,
        tasks,
    )?;
    let recovery = assembly.context(spec.placement.clone());
    let mut running = RunningHost::for_root(
        &assembly,
        &recovery,
        &tls,
        validated.connect,
        validated.peer_rpc,
        validated.shutdown,
    );
    let now = clock.now()?;
    if genesis_command
        .digest()
        .map_err(|e| io::Error::other(e.to_string()))?
        != verified.manifest().root_genesis_sha256
        || {
            let body = genesis_command
                .body()
                .map_err(|e| io::Error::other(e.to_string()))?;
            body.group != verified.manifest().descriptor
                || body.unreleased_max_log_entries != verified.manifest().unreleased_max_log_entries
                || body.unreleased_max_log_bytes != verified.manifest().unreleased_max_log_bytes
        }
    {
        return Err(fail("exact original signed root genesis body required"));
    }
    verified
        .require_current(now)
        .map_err(|e| io::Error::other(e.to_string()))?;
    verified
        .require_process(&spec.placement, tls.leaf, actual_process_incarnation)
        .map_err(|e| io::Error::other(e.to_string()))?;
    let resolver = Arc::new(RootPeerTransition::new(
        verified.clone(),
        spec.placement.clone(),
        tls.leaf,
        actual_process_incarnation,
        current,
        clock.clone(),
    )?);
    let permits = Arc::new(Semaphore::new(validated.blocking_workers));
    let listener = timeout_at(end, TcpListener::bind(validated.peer_bind))
        .await
        .map_err(|_| fail("root peer listener bind deadline"))??;
    let collector = OnceLock::new();
    let network = tls.peer_network(
        &spec.placement,
        resolver.clone(),
        provider.clone(),
        validated.connect,
        permits.clone(),
        Some(&collector),
    );
    let prepared: PreparedRootBootstrap = timeout_at(end, async {
        match mode {
            RootStart::Fresh => {
                PreparedGroup::prepare_new_root(
                    &spec.directory,
                    &spec.placement,
                    spec.storage,
                    spec.raft,
                    network,
                    permits,
                    verified.clone(),
                    &genesis_command,
                    tls.leaf,
                    actual_process_incarnation,
                    now,
                    recovery,
                )
                .await
            }
            RootStart::ResumePending => {
                PreparedGroup::resume_pending_root(
                    &spec.directory,
                    &spec.placement,
                    spec.storage,
                    spec.raft,
                    network,
                    permits,
                    verified.clone(),
                    &genesis_command,
                    tls.leaf,
                    actual_process_incarnation,
                    now,
                    recovery,
                )
                .await
            }
        }
    })
    .await
    .map_err(|_| fail("actual signed root preparation deadline"))??;
    let collector = collector
        .into_inner()
        .ok_or_else(|| fail("actual root peer factory absent"))?;
    let RunningRootBootstrap {
        group,
        initializer,
        genesis,
        ready,
    } = prepared.run();
    running
        .groups
        .insert(group.placement().group_id.clone(), group.clone());
    let startup = async {
        resolver.bind(&group).await?;
        running.recovery = Some((
            Arc::new(assembly.bind(group.clone(), Arc::new(collector.clone()))?),
            assembly.admin_certificate(),
        ));
        let (service, _) = PeerService::new(
            vec![group.clone()],
            resolver,
            assembly.peer_authority(),
            validated.max_groups,
            validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),
            validated.max_per_connection,
            assembly.local(),
            clock.clone(),
            validated.recovery_operation,
            Arc::new(Semaphore::new(validated.peer_recovery_requests)),
            Arc::new(Semaphore::new(validated.peer_role_requests)),
            Arc::new(Semaphore::new(validated.root_directory_requests)),
            None,
        )?;
        running
            .start_peer(
                end,
                service,
                listener,
                tls.identity,
                tls.ca,
                "actual root peer TLS listener not confirmed",
            )
            .await?;
        if let Some(initializer) = initializer {
            // Exactly one actual invocation. Timeout/unknown remains unknown:
            // explicit recovery checks durable local state, never blindly retries.
            initializer.initialize(clock.now()?).await?;
        }
        let mut metrics = group.metrics();
        loop {
            if !running.peer_running() {
                return Err(fail("root peer listener exited before initialization"));
            }
            if group.initial_membership_applied().await? {
                break;
            }
            tokio::select! {
                _ = metrics.changed() => {}
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
        Ok::<_, io::Error>(())
    };
    let result = timeout_at(end, startup)
        .await
        .map_err(|_| fail("actual signed root initialization deadline"))
        .and_then(|v| v);
    let status = match result {
        Ok(()) => timeout_at(end, group.bootstrap_marker_status(&verified))
            .await
            .map_err(|_| fail("actual root marker read deadline"))
            .and_then(|v| v),
        Err(error) => Err(error),
    };
    let status = match status.and_then(|status| {
        if !running.peer_running() {
            return Err(fail(
                "actual root peer listener exited before bootstrap status",
            ));
        }
        remaining(end)?;
        Ok(status)
    }) {
        Ok(status) => status,
        Err(error) => {
            // The unused proposal handles also own the physical group.
            drop((group, genesis, ready, collector));
            return Err(startup_error(error, running.shutdown().await));
        }
    };
    let proposer = if status == meta_raft::node::RootBootstrapStatus::Pending {
        Some(genesis)
    } else {
        None
    };
    Ok(BootstrappingHost {
        running,
        root: group,
        verified,
        proposer,
        ready: Some(ready),
        genesis_command,
        collector,
        operation_timeout: validated.peer_rpc,
        clock,
    })
}

/// Explicit ordinary restart of a Ready committed root on its current
/// durable enrolled process. A root cannot need its own quorum before its
/// authenticated Raft peer listener starts. This is not an unsigned
/// bootstrap, not a stale static roster, and never a fallback from failure.
pub async fn start_existing_root(
    mut validated: ValidatedHost,
    root_group_id: &[u8],
    actual_process_incarnation: &[u8],
    current: Arc<LocalRootAuthority>,
    provider: Arc<CryptoProvider>,
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
) -> io::Result<RunningHost> {
    let end = end_after(validated.startup)?;
    let root_index = validated
        .groups
        .iter()
        .position(|v| v.placement.group_id == root_group_id)
        .ok_or_else(|| fail("explicit current local root placement absent"))?;
    let backup_provider = validated.take_root_provider()?;
    let spec = validated.groups.remove(root_index);
    let tls = trust(validated.tls)?;
    let tasks = meta_service::task::TaskGroup::new();
    let assembly = super::provider::RootProviderAssembly::new(
        backup_provider,
        &tls,
        actual_process_incarnation,
        spec.storage.snapshot,
        clock.clone(),
        provider.clone(),
        validated.connect,
        validated.recovery_operation,
        validated.ack_persistence,
        validated.provider_io_workers,
        tasks,
    )?;
    let recovery = assembly.context(spec.placement.clone());
    let mut running = RunningHost::for_root(
        &assembly,
        &recovery,
        &tls,
        validated.connect,
        validated.peer_rpc,
        validated.shutdown,
    );
    let permits = Arc::new(Semaphore::new(validated.blocking_workers));
    let listener = timeout_at(end, TcpListener::bind(validated.peer_bind))
        .await
        .map_err(|_| fail("root peer listener bind deadline"))??;
    let collector = OnceLock::new();
    let network = tls.peer_network(
        &spec.placement,
        current.clone(),
        provider.clone(),
        validated.connect,
        permits.clone(),
        Some(&collector),
    );
    let prepared = timeout_at(
        end,
        PreparedGroup::open_existing(
            &spec.directory,
            &spec.placement,
            spec.storage,
            spec.raft,
            network,
            permits.clone(),
            recovery,
        ),
    )
    .await
    .map_err(|_| fail("actual existing root recovery deadline"))??;
    let authorized = timeout_at(
        end,
        prepared.authorize_existing_root(tls.leaf, actual_process_incarnation),
    )
    .await
    .map_err(|_| fail("actual local root enrolled process authorization deadline"))??;
    let group = authorized.run();
    running
        .groups
        .insert(group.placement().group_id.clone(), group.clone());
    let startup = async {
        current.bind_local_root(&group)?;
        let factory = collector
            .into_inner()
            .ok_or_else(|| fail("actual root peer factory absent"))?;
        running.recovery = Some((
            Arc::new(assembly.bind(group.clone(), Arc::new(factory))?),
            assembly.admin_certificate(),
        ));
        let (service, registration) = PeerService::new(
            vec![group.clone()],
            current.clone(),
            assembly.peer_authority(),
            validated.max_groups,
            validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),
            validated.max_per_connection,
            assembly.local(),
            clock.clone(),
            validated.recovery_operation,
            Arc::new(Semaphore::new(validated.peer_recovery_requests)),
            Arc::new(Semaphore::new(validated.peer_role_requests)),
            Arc::new(Semaphore::new(validated.root_directory_requests)),
            None,
        )?;
        running
            .start_peer(
                end,
                service,
                listener,
                tls.identity.clone(),
                tls.ca.clone(),
                "actual existing root peer TLS listener not confirmed",
            )
            .await?;
        group.wait_for_recovery(remaining(end)?).await?;
        let descriptor = group.local_root_peer_descriptor().await?;
        let own = descriptor
            .require_peer(
                group.placement().node_id,
                group.placement().storage_generation,
                tls.leaf,
            )
            .map_err(|e| io::Error::other(e.to_string()))?;
        if &own.placement != group.placement()
            || own.process_incarnation != actual_process_incarnation
        {
            return Err(fail(
                "current committed root local enrollment changed during restart",
            ));
        }
        // Only after the actual root peer listener is live can current
        // root quorum authorize other colocated placements. Same global
        // host permit/liveness and listener registration, no second server.
        for spec in validated.groups {
            let grant = require_placement(
                current.as_ref(),
                &spec.placement,
                tls.leaf,
                actual_process_incarnation,
                None,
                "current colocated group placement/process denied",
            )
            .await?;
            let network = tls.peer_network(
                &spec.placement,
                current.clone(),
                provider.clone(),
                validated.connect,
                permits.clone(),
                None,
            );
            let prepared = PreparedGroup::open_existing(
                &spec.directory,
                &spec.placement,
                spec.storage,
                spec.raft,
                network,
                permits.clone(),
                assembly.context(spec.placement.clone()),
            )
            .await?;
            let fresh = require_placement(
                current.as_ref(),
                &spec.placement,
                tls.leaf,
                actual_process_incarnation,
                Some(&grant),
                "colocated group enrollment changed during durable open",
            )
            .await?;
            let node = prepared
                .authorize_existing_target(
                    &fresh.descriptor,
                    &fresh.qualified,
                    fresh.root_applied,
                    tls.leaf,
                    actual_process_incarnation,
                )?
                .run();
            // Put the running owner under host shutdown custody *before*
            // registering it, so registration/recovery error never leaks it.
            running
                .groups
                .insert(node.placement().group_id.clone(), node.clone());
            registration.register(node.clone())?;
            node.wait_for_recovery(remaining(end)?).await?;
            let now = require_placement(
                current.as_ref(),
                node.placement(),
                tls.leaf,
                actual_process_incarnation,
                Some(&fresh),
                "colocated group enrollment changed during recovery",
            )
            .await?;
            node.require_current_membership(&expected_membership(&now.descriptor))
                .await?;
        }
        // Existing roots authorize and reopen colocated groups only after
        // their peer listener starts. Observe the completed local roster.
        running.monitor.groups = running.groups.values().map(Arc::downgrade).collect();
        if !running.peer_running() {
            return Err(fail("actual existing root peer listener exited"));
        }
        remaining(end)?;
        Ok::<_, io::Error>(())
    };
    let result = timeout_at(end, startup)
        .await
        .map_err(|_| fail("actual existing root listener/recovery deadline"))
        .and_then(|v| v);
    drop(group);
    if let Err(error) = result.and_then(|()| running.start_group_activation()) {
        return Err(startup_error(error, running.shutdown().await));
    }
    Ok(running)
}
