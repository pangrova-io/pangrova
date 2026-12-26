//! Remote-only target placements and explicit signed target bootstrap.
//! Readiness requires a fresh qualified root cut and local durable evidence.
use super::{
    absolute_after, end_after, fail, remaining, startup_error, trust, HostMonitor, RunningHost, Tls,
};
use crate::{
    authority::{expected_membership, require_placement},
    authority::{RemoteHostAuthority, RemotePendingRootAuthority, RemoteRootAuthority},
    bootstrap::PendingTargetBootstrapInput,
    config::{ValidatedGroup, ValidatedHost},
};
use meta_protocol::{
    command::TypedResponse, state::GroupPlacementIdentity, storage::PersistedLogId,
};
use meta_raft::{
    node::{GroupRecoveryRuntime, PreparedGroup, RunningGroup},
    replica::{LocalRootRecoveryIdentity, ReadDeadline},
};
use meta_service::peer::{PeerService, RemoteDirectoryClient};
use openraft::async_runtime::WatchReceiver;
use rustls::crypto::CryptoProvider;
use std::{io, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{timeout_at, Instant},
};

struct RemoteNoArchiveAuthority {
    permits: Arc<Semaphore>,
}
fn remote_no_archive() -> io::Error {
    fail("remote-only host has no configured original snapshot archive authority")
}
impl meta_raft::replica::ProviderIoBudget for RemoteNoArchiveAuthority {
    fn provider_io_permits(&self) -> Arc<Semaphore> {
        self.permits.clone()
    }
}
impl meta_raft::replica::ReceiptAdmissionAuthority for RemoteNoArchiveAuthority {
    fn open_receipt_admission(
        &self,
        _: &GroupPlacementIdentity,
        _: meta_raft::replica::ReceiptAdmissionSelection,
        _: ReadDeadline,
        _: Arc<meta_raft::replica::OperationClock>,
    ) -> io::Result<Box<dyn meta_protocol::receipt::archive::index::WitnessedArchiveReader + Send>>
    {
        Err(remote_no_archive())
    }
}
impl meta_raft::replica::SnapshotInstallAuthority for RemoteNoArchiveAuthority {
    fn open_snapshot_install(
        &self,
        _: &GroupPlacementIdentity,
        _: &meta_raft::peer::VerifiedPeer,
        _: &meta_protocol::snapshot::SnapshotManifest,
        _: ReadDeadline,
    ) -> io::Result<Box<dyn meta_raft::replica::SnapshotArchiveSession>> {
        Err(remote_no_archive())
    }
}
impl meta_raft::replica::RootRecoveryAuthority for RemoteNoArchiveAuthority {
    fn open_root_recovery(
        &self,
        _: &GroupPlacementIdentity,
        _: &meta_raft::peer::VerifiedPeer,
        _: &meta_protocol::snapshot::SnapshotManifest,
        _: ReadDeadline,
    ) -> io::Result<Box<dyn meta_raft::replica::RootRecoveryArchiveSession>> {
        Err(remote_no_archive())
    }
    fn open_floor_recovery(
        &self,
        _: &GroupPlacementIdentity,
        _: &meta_raft::replica::LocalRootRecoveryIdentity,
        _: &meta_protocol::group::floor::GroupRecoveryFloor,
        _: ReadDeadline,
    ) -> io::Result<Box<dyn meta_raft::replica::RootRecoveryArchiveSession>> {
        Err(remote_no_archive())
    }
}
fn remote_directory_client(
    remote: &crate::config::ValidatedRemoteAuthority,
    tls: &Tls,
    process: &[u8],
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
    crypto: Arc<CryptoProvider>,
    connect: Duration,
    seed_timeout: Duration,
    requests: usize,
    tasks: meta_service::task::TaskGroup,
) -> io::Result<Arc<RemoteDirectoryClient>> {
    let admission = Arc::new(Semaphore::new(requests));
    Ok(Arc::new(RemoteDirectoryClient::new_with_tasks(
        remote.seeds.clone(),
        tls.identity.clone(),
        tls.chain.clone(),
        process.to_vec(),
        tls.roots.clone(),
        crypto,
        clock,
        connect,
        seed_timeout,
        admission,
        tasks,
    )?))
}
fn remote_recovery(
    placement: &GroupPlacementIdentity,
    process: &[u8],
    leaf: [u8; 32],
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
    crypto: Arc<CryptoProvider>,
    authority: Arc<dyn meta_raft::replica::GroupArchiveAuthority>,
    timeout: Duration,
) -> GroupRecoveryRuntime {
    GroupRecoveryRuntime {
        placement: placement.clone(),
        clock,
        crypto,
        authority,
        local: LocalRootRecoveryIdentity {
            process_incarnation: process.to_vec(),
            certificate_sha256: leaf,
        },
        recovery_timeout: timeout,
    }
}

pub struct RemoteRunningHost {
    pub(super) host: RunningHost,
}
impl RemoteRunningHost {
    pub fn monitor(&self) -> &HostMonitor {
        &self.host.monitor
    }
    pub async fn shutdown_at(self, end: Instant) -> io::Result<()> {
        self.host.shutdown_at(end).await
    }
    pub fn group(&self, group_id: &[u8]) -> Option<Arc<RunningGroup>> {
        self.host.group(group_id)
    }
    pub fn group_count(&self) -> usize {
        self.host.group_count()
    }
    pub fn peer_running(&self) -> bool {
        self.host.peer_running()
    }
    pub async fn shutdown(self) -> io::Result<()> {
        self.host.shutdown().await
    }
}
/// Actual remote-only nonroot placement host on an already active qualified
/// directory cut. Missing or denied placements fail; no local fallback creates
/// a group or decodes a static roster.
pub async fn start_remote_host(
    mut validated: ValidatedHost,
    actual_process_incarnation: &[u8],
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
    provider: Arc<CryptoProvider>,
) -> io::Result<RemoteRunningHost> {
    let end = end_after(validated.startup)?;
    let remote = validated.take_remote_authority()?;
    let groups = std::mem::take(&mut validated.groups);
    let tls = trust(validated.tls)?;
    let tasks = meta_service::task::TaskGroup::new();
    let client = remote_directory_client(
        &remote,
        &tls,
        actual_process_incarnation,
        clock.clone(),
        provider.clone(),
        validated.connect,
        validated.peer_rpc,
        validated.root_directory_requests,
        tasks.clone(),
    )?;
    let placements = groups.iter().map(|spec| spec.placement.clone()).collect();
    let active = Arc::new(RemoteRootAuthority::new(
        client.clone(),
        placements,
        validated.max_groups,
    )?);
    let permits = Arc::new(Semaphore::new(validated.blocking_workers));
    let archive = Arc::new(RemoteNoArchiveAuthority {
        permits: Arc::new(Semaphore::new(validated.provider_io_workers)),
    });
    // Each running owner is registered immediately. Later group admission,
    // binding or transport setup can still fail and must drain earlier owners.
    let mut running = RunningHost::new_with_tasks(
        validated.shutdown,
        validated.recovery_operation,
        tasks.clone(),
    );
    let startup_result = async {
        for spec in groups {
            let ValidatedGroup {
                placement,
                directory,
                storage,
                raft,
            } = spec;
            let grant = timeout_at(
                end,
                require_placement(
                    active.as_ref(),
                    &placement,
                    tls.leaf,
                    actual_process_incarnation,
                    None,
                    "current remote placement enrollment differs",
                ),
            )
            .await
            .map_err(|_| fail("remote placement authorization deadline"))??;
            let network = tls.peer_network(
                &placement,
                active.clone(),
                provider.clone(),
                validated.connect,
                permits.clone(),
                None,
            );
            let recovery = remote_recovery(
                &placement,
                actual_process_incarnation,
                tls.leaf,
                clock.clone(),
                provider.clone(),
                archive.clone(),
                validated.recovery_operation,
            );
            let prepared = timeout_at(
                end,
                PreparedGroup::open_existing(
                    &directory,
                    &placement,
                    storage,
                    raft,
                    network,
                    permits.clone(),
                    recovery,
                ),
            )
            .await
            .map_err(|_| fail("remote existing group recovery deadline"))??;
            let fresh = timeout_at(
                end,
                require_placement(
                    active.as_ref(),
                    &placement,
                    tls.leaf,
                    actual_process_incarnation,
                    Some(&grant),
                    "remote group enrollment changed during durable open",
                ),
            )
            .await
            .map_err(|_| fail("remote placement reauthorization deadline"))??;
            let node = prepared
                .authorize_existing_target(
                    &fresh.descriptor,
                    &fresh.qualified,
                    fresh.root_applied,
                    tls.leaf,
                    actual_process_incarnation,
                )?
                .run();
            running
                .groups
                .insert(node.placement().group_id.clone(), node);
        }
        let local_recovery = LocalRootRecoveryIdentity {
            process_incarnation: actual_process_incarnation.to_vec(),
            certificate_sha256: tls.leaf,
        };
        let listener = timeout_at(end, TcpListener::bind(validated.peer_bind))
            .await
            .map_err(|_| fail("remote peer listener bind deadline"))??;
        let (service, _) = PeerService::new(
            running.groups.values().cloned().collect(),
            active.clone(),
            archive.clone(),
            validated.max_groups,
            validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),
            validated.max_per_connection,
            local_recovery,
            clock.clone(),
            validated.recovery_operation,
            Arc::new(Semaphore::new(validated.peer_recovery_requests)),
            Arc::new(Semaphore::new(validated.peer_role_requests)),
            Arc::new(Semaphore::new(validated.root_directory_requests)),
            None,
        )?;
        let service = service.with_target_readiness(client.clone(), running.monitor.remote_ready());
        running
            .start_peer(
                end,
                service,
                listener,
                tls.identity.clone(),
                tls.ca.clone(),
                "actual remote peer TLS listener not confirmed",
            )
            .await?;
        for node in running.groups.values() {
            node.wait_for_recovery(remaining(end)?).await?;
            let now = require_placement(
                active.as_ref(),
                node.placement(),
                tls.leaf,
                actual_process_incarnation,
                None,
                "remote group enrollment changed during recovery",
            )
            .await?;
            node.require_current_membership(&expected_membership(&now.descriptor))
                .await?;
            node.require_qualified_target(&now.qualified).await?;
        }
        if !running.peer_running() {
            return Err(fail("actual remote peer listener exited"));
        }
        running.monitor.activate_remote(end)
    };
    let result = timeout_at(end, startup_result)
        .await
        .map_err(|_| fail("actual remote host startup deadline"))
        .and_then(|value| value);
    if let Err(error) = result {
        return Err(startup_error(error, running.shutdown().await));
    }
    Ok(RemoteRunningHost { host: running })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TargetStart {
    Fresh,
    ResumePending,
}
pub struct PendingTargetHost {
    running: RunningHost,
    active: Arc<RemoteRootAuthority>,
    placement: GroupPlacementIdentity,
    leaf: [u8; 32],
    process: Vec<u8>,
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
}
fn activation_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "pending target activation deadline",
    )
}
impl PendingTargetHost {
    pub fn monitor(&self) -> &HostMonitor {
        &self.running.monitor
    }
    pub async fn shutdown_at(self, end: Instant) -> io::Result<()> {
        self.running.shutdown_at(end).await
    }
    pub fn group(&self) -> Option<Arc<RunningGroup>> {
        self.running.group(&self.placement.group_id)
    }
    pub fn peer_running(&self) -> bool {
        self.running.peer_running()
    }
    #[cfg(test)]
    pub(crate) fn ready_for_test(&self) -> bool {
        self.running.monitor.remote_ready()()
    }
    #[cfg(test)]
    pub(crate) fn weak_owner_for_test(&self) -> Option<std::sync::Weak<RunningGroup>> {
        self.group().map(|group| Arc::downgrade(&group))
    }
    /// Wait for the actual root directory to atomically replace the pending
    /// witness with a qualified descriptor, then verify the local committed
    /// membership and immutable target bootstrap marker match that cut.
    pub async fn await_activated(
        &self,
        timeout: Duration,
    ) -> io::Result<meta_service::peer::VerifiedActivePlacement> {
        let now = self.clock.now()?;
        let deadline = ReadDeadline::start_recovery(now, absolute_after(now, timeout)?, timeout)
            .map_err(|_| activation_timeout())?;
        self.await_activated_until(deadline).await
    }
    pub(crate) async fn await_activated_until(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<meta_service::peer::VerifiedActivePlacement> {
        let end = deadline.monotonic_end();
        let placement = timeout_at(end, self.observe_activation(deadline))
            .await
            .map_err(|_| activation_timeout())??;
        deadline
            .check(self.clock.now()?, None)
            .map_err(|_| activation_timeout())?;
        self.running.monitor.activate_remote(end)?;
        Ok(placement)
    }
    async fn observe_activation(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<meta_service::peer::VerifiedActivePlacement> {
        let mut metrics = self.group().map(|group| group.metrics());
        loop {
            if !self.running.peer_running() {
                return Err(fail(
                    "actual pending target peer listener exited before activation",
                ));
            }
            // Every root read stays within both the original activation
            // window and the ordinary five-second observation limit.
            let now = self.clock.now()?;
            let millis = deadline.remaining_monotonic().as_millis().min(5000);
            let bounded =
                Duration::from_millis(u64::try_from(millis).map_err(|_| activation_timeout())?);
            let cap = crate::clock::add_duration(now, bounded).ok_or_else(activation_timeout)?;
            let read = deadline
                .shorten_recovery_to(now, cap)
                .map_err(|_| activation_timeout())?;
            let error = match self
                .active
                .current_qualified_until(&self.placement, read)
                .await
            {
                Ok(placement) => {
                    if placement.descriptor.cluster_incarnation
                        != self.placement.cluster_incarnation
                        || placement.descriptor.group_id != self.placement.group_id
                    {
                        return Err(fail(
                            "qualified target descriptor differs from local placement",
                        ));
                    }
                    placement
                        .qualified
                        .require_descriptor(&placement.descriptor, placement.root_applied)
                        .map_err(|_| fail("qualified target descriptor witness differs"))?;
                    let own = placement
                        .descriptor
                        .require_peer(
                            self.placement.node_id,
                            self.placement.storage_generation,
                            self.leaf,
                        )
                        .map_err(|_| fail("qualified target local certificate differs"))?;
                    if own.placement != self.placement || own.process_incarnation != self.process {
                        return Err(fail("qualified target local process differs"));
                    }
                    let group = self
                        .group()
                        .ok_or_else(|| fail("exact local target owner absent"))?;
                    group
                        .require_current_membership(&expected_membership(&placement.descriptor))
                        .await?;
                    group.require_qualified_target(&placement.qualified).await?;
                    return Ok(placement);
                }
                Err(error) => error,
            };
            let remaining = deadline.remaining_monotonic();
            if remaining.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("pending target activation deadline: {error}"),
                ));
            }
            let delay = remaining.min(Duration::from_millis(50));
            match metrics.as_mut() {
                Some(changes) => {
                    tokio::select! {
                        _ = changes.changed() => {}
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
                None => tokio::time::sleep(delay).await,
            }
        }
    }
    pub async fn shutdown(self) -> io::Result<()> {
        self.running.shutdown().await
    }
}
/// Explicit signed fresh/resume bootstrap of one nonroot target group. The
/// target owns a real Raft/physical group and peer listener, commits only its
/// original signed TargetBootstrap command, then remains serving while the
/// root host's authenticated collector verifies all voter markers.
#[allow(clippy::too_many_arguments)]
pub async fn start_pending_target(
    mut validated: ValidatedHost,
    group_id: &[u8],
    actual_process_incarnation: &[u8],
    manifest_path: &std::path::Path,
    root_created: PersistedLogId,
    mode: TargetStart,
    clock: Arc<dyn meta_raft::replica::TrustedReadClock>,
    provider: Arc<CryptoProvider>,
) -> io::Result<PendingTargetHost> {
    let end = end_after(validated.startup)?;
    let remote = validated.take_remote_authority()?;
    let mut groups = std::mem::take(&mut validated.groups);
    if groups.len() != 1 {
        return Err(fail(
            "explicit pending target host requires exactly one local group",
        ));
    }
    let spec = groups
        .pop()
        .ok_or_else(|| fail("missing local target group"))?;
    if spec.placement.group_id != group_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "payload group differs from configured target group",
        ));
    }
    let tls = trust(validated.tls)?;
    let input = PendingTargetBootstrapInput::load(
        manifest_path,
        group_id,
        remote.operator_signer_sha256,
        root_created,
        provider.as_ref(),
    )?;
    if input.signed.manifest.descriptor.cluster_incarnation != spec.placement.cluster_incarnation
        || input.signed.manifest.descriptor.group_id != spec.placement.group_id
    {
        return Err(fail(
            "signed target manifest differs from configured placement",
        ));
    }
    let tasks = meta_service::task::TaskGroup::new();
    // A verified denial can retire the generation that saw it. Keep the
    // active-placement poll on its own pooled channel so its expected
    // permission denials before activation never invalidate an in-flight
    // pending witness or Raft endpoint resolution on the pending channel.
    let active_client = remote_directory_client(
        &remote,
        &tls,
        actual_process_incarnation,
        clock.clone(),
        provider.clone(),
        validated.connect,
        validated.peer_rpc,
        validated.root_directory_requests,
        tasks.clone(),
    )?;
    let pending_client = remote_directory_client(
        &remote,
        &tls,
        actual_process_incarnation,
        clock.clone(),
        provider.clone(),
        validated.connect,
        validated.peer_rpc,
        validated.root_directory_requests,
        tasks.clone(),
    )?;
    let active = Arc::new(RemoteRootAuthority::new(
        active_client.clone(),
        vec![spec.placement.clone()],
        validated.max_groups,
    )?);
    let pending = Arc::new(RemotePendingRootAuthority::new(
        pending_client.clone(),
        spec.placement.clone(),
        remote.operator_signer_sha256,
        spec.storage.entry.membership,
        root_created,
        input.manifest_sha256,
    )?);
    let initial = timeout_at(end, pending.current_pending(pending_client.deadline()?))
        .await
        .map_err(|_| fail("pending target directory startup deadline"))??;
    let verified = Arc::new(initial.verified);
    let mut running = RunningHost::new_with_tasks(
        validated.shutdown,
        validated.recovery_operation,
        tasks.clone(),
    );
    let authority = Arc::new(RemoteHostAuthority {
        active: active.clone(),
        pending,
        monitor: running.monitor.clone(),
    });
    let permits = Arc::new(Semaphore::new(validated.blocking_workers));
    let archive = Arc::new(RemoteNoArchiveAuthority {
        permits: Arc::new(Semaphore::new(validated.provider_io_workers)),
    });
    let recovery = remote_recovery(
        &spec.placement,
        actual_process_incarnation,
        tls.leaf,
        clock.clone(),
        provider.clone(),
        archive.clone(),
        validated.recovery_operation,
    );
    let listener = timeout_at(end, TcpListener::bind(validated.peer_bind))
        .await
        .map_err(|_| fail("target peer listener bind deadline"))??;
    let ValidatedGroup {
        placement,
        directory,
        storage,
        raft,
    } = spec;
    let network = tls.peer_network(
        &placement,
        authority.clone(),
        provider.clone(),
        validated.connect,
        permits.clone(),
        None,
    );
    let now = clock.now()?;
    let prepared = timeout_at(end, async {
        match mode {
            TargetStart::Fresh => {
                PreparedGroup::prepare_new_target(
                    &directory,
                    &placement,
                    storage,
                    raft,
                    network,
                    permits.clone(),
                    verified.clone(),
                    tls.leaf,
                    actual_process_incarnation,
                    now,
                    recovery,
                )
                .await
            }
            TargetStart::ResumePending => {
                PreparedGroup::resume_pending_target(
                    &directory,
                    &placement,
                    storage,
                    raft,
                    network,
                    permits.clone(),
                    verified.clone(),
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
    .map_err(|_| fail("actual signed target preparation deadline"))??;
    let meta_raft::node::RunningTargetBootstrap {
        group,
        initializer,
        bootstrap,
    } = prepared.run(&verified, clock.now()?)?;
    running
        .groups
        .insert(group.placement().group_id.clone(), group.clone());
    let startup = async {
        let mut bootstrap = Some(bootstrap);
        let local_recovery = LocalRootRecoveryIdentity {
            process_incarnation: actual_process_incarnation.to_vec(),
            certificate_sha256: tls.leaf,
        };
        let bootstrap_authority: Option<
            Arc<dyn meta_service::peer::PendingGroupBootstrapAuthority>,
        > = Some(authority.clone());
        let (service, _) = PeerService::new(
            vec![group.clone()],
            authority.clone(),
            archive.clone(),
            validated.max_groups,
            validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),
            validated.max_per_connection,
            local_recovery,
            clock.clone(),
            validated.recovery_operation,
            Arc::new(Semaphore::new(validated.peer_recovery_requests)),
            Arc::new(Semaphore::new(validated.peer_role_requests)),
            Arc::new(Semaphore::new(validated.root_directory_requests)),
            bootstrap_authority,
        )?;
        let service =
            service.with_target_readiness(active_client.clone(), running.monitor.remote_ready());
        running
            .start_peer(
                end,
                service,
                listener,
                tls.identity.clone(),
                tls.ca.clone(),
                "actual target peer TLS listener not confirmed",
            )
            .await?;
        if let Some(initializer) = initializer {
            timeout_at(end, initializer.initialize(&verified, clock.now()?))
                .await
                .map_err(|_| fail("target initializer deadline"))??;
        }
        let mut membership_metrics = group.metrics();
        loop {
            if !running.peer_running() {
                return Err(fail(
                    "target peer listener exited before initial membership",
                ));
            }
            if group.initial_target_membership_applied().await? {
                break;
            }
            let delay = remaining(end)?.min(Duration::from_millis(10));
            tokio::select! {
                _ = membership_metrics.changed() => {}
                _ = tokio::time::sleep(delay) => {}
            }
        }
        let mut bootstrap_metrics = group.metrics();
        loop {
            let current = clock.now()?;
            let status = group
                .target_bootstrap_status(&verified, tls.leaf, actual_process_incarnation, current)
                .await?;
            if status.is_some() {
                break;
            }
            if group.is_local_leader().await {
                let proposer = bootstrap.take().ok_or_else(|| {
                    fail("target bootstrap proposal already consumed without durable marker")
                })?;
                let now = clock.now()?;
                let absolute =
                    absolute_after(now, validated.peer_rpc)?.min(verified.pending().expires_at());
                if absolute <= now {
                    return Err(fail(
                        "target bootstrap authorization expired before proposal",
                    ));
                }
                let deadline = ReadDeadline::start_recovery(now, absolute, validated.peer_rpc)
                    .map_err(|_| fail("target bootstrap proposal deadline"))?;
                match proposer
                    .commit(&verified, now, deadline, clock.clone())
                    .await
                {
                    Ok(TypedResponse::ControlApplied { .. }) => {}
                    Ok(_) => {
                        return Err(fail(
                            "target bootstrap proposal returned unexpected response",
                        ))
                    }
                    Err(error) => {
                        let after = clock.now()?;
                        if group
                            .target_bootstrap_status(
                                &verified,
                                tls.leaf,
                                actual_process_incarnation,
                                after,
                            )
                            .await?
                            .is_none()
                        {
                            return Err(io::Error::other(format!(
                                "original target bootstrap proposal failed: {error}"
                            )));
                        }
                    }
                }
            }
            if !running.peer_running() {
                return Err(fail("target peer listener exited before bootstrap commit"));
            }
            let delay = remaining(end)?.min(Duration::from_millis(20));
            tokio::select! {
                _ = bootstrap_metrics.changed() => {}
                _ = tokio::time::sleep(delay) => {}
            }
        }
        if !running.peer_running() {
            return Err(fail("target peer listener exited after bootstrap commit"));
        }
        remaining(end)?;
        Ok::<_, io::Error>(())
    };
    let result = timeout_at(end, startup)
        .await
        .map_err(|_| fail("actual signed target bootstrap deadline"))
        .and_then(|value| value);
    drop(group);
    if let Err(error) = result {
        return Err(startup_error(error, running.shutdown().await));
    }
    Ok(PendingTargetHost {
        running,
        active,
        placement,
        leaf: tls.leaf,
        process: actual_process_incarnation.to_vec(),
        clock,
    })
}

#[cfg(test)]
mod tests;
