//! Supervisor of the actual local groups, their pinned peer listener and shutdown.
//! Only the explicit root and target bootstrap paths may create physical groups.
mod activation;
mod monitor;
mod remote;
mod root;
mod user;

pub use monitor::HostMonitor;
pub use remote::{
    start_pending_target, start_remote_host, PendingTargetHost, RemoteRunningHost, TargetStart,
};
pub use root::{start_existing_root, start_root, BootstrappingHost, RootStart};
pub use user::{RunningUserHost, UserListenerConfig};

use crate::config::PeerTlsMaterial;
use activation::GroupActivationConfig;
#[cfg(test)]
use meta_protocol::storage_model::PersistedLogId;
use meta_protocol::{
    command_model::InstantValue, state_model::GroupPlacementIdentity,
    storage_model::PersistedStoredMembership,
};
use meta_raft::{
    node::{PeerTransportLimits, RunningGroup},
    peer::PeerFrameGuard,
    state_machine::read_deadline::ReadDeadline,
};
use meta_service::{
    peer::{
        authority::{CommittedPeerResolver, PeerEndpointResolver},
        network::PeerNetworkFactory,
        service::PeerService,
    },
    root_backup_supervisor::RootBackupRunResult,
};
use monitor::HostState;
use rustls::{
    crypto::CryptoProvider,
    pki_types::{pem::PemObject, CertificateDer},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    future::Future,
    io,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Semaphore},
    task::JoinHandle,
    time::{timeout_at, Instant},
};
use tonic::transport::{Certificate, Identity};

fn fail(message: &'static str) -> io::Error {
    io::Error::other(message)
}
/// Keep the original startup failure (including its OS error kind) and
/// report a failed drain as a separate problem on the same invocation.
fn startup_error(cause: io::Error, cleanup: io::Result<()>) -> io::Error {
    match cleanup {
        Ok(()) => cause,
        Err(error) => io::Error::new(
            cause.kind(),
            format!("{cause}; startup shutdown not confirmed: {error}"),
        ),
    }
}

fn remaining(end: Instant) -> io::Result<Duration> {
    end.checked_duration_since(Instant::now())
        .filter(|v| !v.is_zero())
        .ok_or_else(|| fail("absolute host startup/shutdown deadline expired"))
}
fn end_after(duration: Duration) -> io::Result<Instant> {
    Instant::now()
        .checked_add(duration)
        .filter(|v| *v > Instant::now())
        .ok_or_else(|| fail("invalid configured host deadline"))
}

/// An already queued readiness signal can win timeout_at even after its deadline.
/// Check liveness and the same absolute clock before exposing either listener.
async fn confirm_listener(
    started: oneshot::Receiver<()>,
    end: Instant,
    live: impl FnOnce() -> bool,
    unconfirmed: &'static str,
) -> io::Result<()> {
    let ready = matches!(timeout_at(end, started).await, Ok(Ok(()))) && live();
    if Instant::now() >= end {
        return Err(io::Error::new(io::ErrorKind::TimedOut, unconfirmed));
    }
    if !ready {
        return Err(fail(unconfirmed));
    }
    Ok(())
}

/// Internal verified result only from the actual trusted startup authority.
/// A local JSON config cannot mint this grant or bypass current assignment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalPlacementGrant {
    pub placement: GroupPlacementIdentity,
    pub process_incarnation: Vec<u8>,
    pub membership: PersistedStoredMembership,
    pub peer_leaf_sha256: [u8; 32],
    pub descriptor: meta_protocol::root_directory_model::GroupDescriptor,
    pub qualified: meta_protocol::group_provision_model::QualifiedGroupProvision,
    pub root_applied: meta_protocol::storage_model::PersistedLogId,
}
impl LocalPlacementGrant {
    fn same_enrollment(&self, newer: &Self) -> bool {
        self.placement == newer.placement
            && self.process_incarnation == newer.process_incarnation
            && self.membership == newer.membership
            && self.peer_leaf_sha256 == newer.peer_leaf_sha256
            && self.descriptor == newer.descriptor
            && self.qualified == newer.qualified
            && self.root_applied.at_or_before(newer.root_applied)
    }
}
pub trait HostAuthority: CommittedPeerResolver + PeerEndpointResolver {
    fn authorize_local<'a>(
        &'a self,
        placement: &'a GroupPlacementIdentity,
        actual_peer_leaf_sha256: [u8; 32],
    ) -> impl Future<Output = io::Result<LocalPlacementGrant>> + Send + 'a;
}
pub(crate) struct Tls {
    pub(crate) roots: Arc<RootCertStore>,
    pub(crate) ca: Certificate,
    pub(crate) identity: Identity,
    pub(crate) leaf: [u8; 32],
    pub(crate) chain: Arc<[CertificateDer<'static>]>,
}
impl Tls {
    /// Bootstrap and backup must observe the factory actually bound to Raft.
    /// The optional collector is local to preparation and holds no group owner.
    fn peer_network<'a, R: PeerEndpointResolver>(
        &self,
        placement: &GroupPlacementIdentity,
        resolver: R,
        crypto: Arc<CryptoProvider>,
        connect: Duration,
        permits: Arc<Semaphore>,
        collector: Option<&'a OnceLock<PeerNetworkFactory<R>>>,
    ) -> impl FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<PeerNetworkFactory<R>> + 'a
    {
        let local = placement.clone();
        let roots = self.roots.clone();
        let identity = self.identity.clone();
        move |guard, limits| {
            let network = PeerNetworkFactory::new(
                local, resolver, roots, crypto, identity, guard, limits, connect, permits,
            )?;
            if let Some(slot) = collector {
                slot.set(network.clone())
                    .map_err(|_| fail("actual root peer factory already constructed"))?;
            }
            Ok(network)
        }
    }
}

fn parse_certs(bytes: &[u8]) -> io::Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| fail("invalid PEM certificate chain"))?;
    if certs.is_empty() || certs.len() > 8 || certs.iter().any(|c| c.is_empty() || c.len() > 65536)
    {
        return Err(fail(
            "certificate chain outside exact configured host bounds",
        ));
    }
    Ok(certs)
}
pub(crate) fn trust(material: PeerTlsMaterial) -> io::Result<Tls> {
    let roots = parse_certs(&material.ca)?;
    let mut store = RootCertStore::empty();
    for cert in roots {
        store
            .add(cert)
            .map_err(|_| fail("invalid trusted peer CA certificate"))?;
    }
    let chain = parse_certs(&material.certificate)?;
    let leaf = Sha256::digest(chain[0].as_ref()).into();
    let identity = Identity::from_pem(material.certificate, material.key);
    Ok(Tls {
        roots: Arc::new(store),
        ca: Certificate::from_pem(material.ca),
        identity,
        leaf,
        chain: chain.into(),
    })
}

/// The CLI identifies one local placement, including on a multi-group remote
/// host. This check precedes credential, network and physical storage setup.
/// Every configured group still needs its own current authority grant.
pub fn require_local_group(
    config: &crate::config::OperatorConfig,
    group_hex: &str,
) -> io::Result<()> {
    if !config
        .groups
        .iter()
        .any(|group| group.group_id_hex == group_hex)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "requested group is absent from the local placement roster",
        ));
    }
    Ok(())
}

/// Shares the same exact actual group objects with user/admin listeners.
/// Lookup alone is not user authorization; those listeners must resolve and
/// verify original committed route/actor and actual leader ReadIndex.
pub struct RunningHost {
    monitor: HostMonitor,
    groups: BTreeMap<Vec<u8>, Arc<RunningGroup>>,
    peer_stop: Option<oneshot::Sender<()>>,
    peer_task: Option<JoinHandle<io::Result<()>>>,
    shutdown: Duration,
    recovery: Option<(
        Arc<
            meta_service::root_backup_supervisor::RootBackupSupervisor<
                meta_service::backup_provider_client::RootProviderResolver,
            >,
        >,
        [u8; 32],
    )>,
    witness_spool: Option<Arc<meta_service::witness_spool::WitnessSpoolPool>>,
    recovery_operation: Duration,
    activation_config: Option<GroupActivationConfig>,
    activation_task: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}
impl RunningHost {
    fn new(shutdown: Duration, recovery_operation: Duration) -> Self {
        Self {
            monitor: HostMonitor::new(),
            groups: BTreeMap::new(),
            peer_stop: None,
            peer_task: None,
            shutdown,
            recovery: None,
            witness_spool: None,
            recovery_operation,
            activation_config: None,
            activation_task: None,
        }
    }

    async fn start_peer<R: CommittedPeerResolver>(
        &mut self,
        end: Instant,
        service: PeerService<R>,
        listener: TcpListener,
        identity: Identity,
        ca: Certificate,
        unconfirmed: &'static str,
    ) -> io::Result<()> {
        let (stop, stopped) = oneshot::channel();
        self.peer_stop = Some(stop);
        let (ready, started) = oneshot::channel();
        let failure = "peer_listener_exited";
        self.monitor.groups = self.groups.values().map(Arc::downgrade).collect();
        let accept_failed = self.monitor.on_accept_failure(failure);
        self.peer_task = Some(self.monitor.spawn(
            failure,
            service.serve(
                listener,
                identity,
                ca,
                ready,
                self.monitor.peer.clone(),
                accept_failed,
                async move {
                    let _ = stopped.await;
                },
            ),
        ));
        confirm_listener(started, end, || self.peer_running(), unconfirmed).await
    }

    pub fn group(&self, group_id: &[u8]) -> Option<Arc<RunningGroup>> {
        self.groups.get(group_id).cloned()
    }
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }
    fn root_recovery_work(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<impl Future<Output = io::Result<RootBackupRunResult>> + Send + 'static> {
        let (supervisor, credential) = self
            .recovery
            .clone()
            .ok_or_else(|| fail("actual root recovery owner not bound"))?;
        Ok(async move { supervisor.run(credential, deadline).await })
    }

    pub async fn run_root_recovery(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        self.root_recovery_work(deadline)?.await
    }
    /// Actual peer listener liveness; not a fabricated quorum/readiness flag.
    pub fn peer_running(&self) -> bool {
        self.monitor.running()
            && self
                .peer_task
                .as_ref()
                .is_some_and(|task| !task.is_finished())
    }

    /// No new writes/requests after user/admin listener owners stop admitting;
    /// actual Raft owners shut down, then private peer listener is drained.
    /// An uncertain timeout is an error, not a clean-shutdown claim.
    pub async fn shutdown(self) -> io::Result<()> {
        let end = end_after(self.shutdown)?;
        self.shutdown_at(end).await
    }
    async fn shutdown_at(mut self, end: Instant) -> io::Result<()> {
        self.monitor.stop(HostState::Draining);
        let mut problem = match *self.monitor.state.borrow() {
            HostState::Failed(reason) => Some(fail(reason)),
            _ => None,
        };
        if let Some((stop, mut task)) = self.activation_task.take() {
            let _ = stop.send(());
            if !matches!(timeout_at(end, &mut task).await, Ok(Ok(()))) {
                task.abort();
                problem = Some(fail("pending group activation task shutdown not confirmed"));
            }
        }
        self.activation_config = None;
        let tracked: Vec<std::sync::Weak<RunningGroup>> =
            self.groups.values().map(Arc::downgrade).collect();
        let mut tasks = tokio::task::JoinSet::new();
        for group in self.groups.values().cloned() {
            tasks.spawn(async move { group.shutdown().await });
        }
        while !tasks.is_empty() {
            match timeout_at(end, tasks.join_next()).await {
                Ok(Some(Ok(Ok(())))) => {}
                Ok(Some(_)) => {
                    problem = Some(fail("actual Raft group shutdown not confirmed"));
                }
                Ok(None) => break,
                Err(_) => {
                    tasks.abort_all();
                    problem = Some(fail("actual Raft group shutdown deadline expired"));
                    break;
                }
            }
        }
        if let Some(stop) = self.peer_stop.take() {
            let _ = stop.send(());
        }
        if let Some(mut task) = self.peer_task.take() {
            match timeout_at(end, &mut task).await {
                Ok(Ok(Ok(()))) => {}
                _ => {
                    task.abort();
                    problem = Some(fail("actual peer listener shutdown not confirmed"));
                }
            }
        }
        // Release host-owned references and confirm detached HTTP/2 stream tasks
        // finish dropping RunningGroup (and RocksDB LOCK) within the same deadline.
        self.recovery.take();
        self.witness_spool.take();
        self.groups.clear();
        while tracked.iter().any(|owner| owner.strong_count() > 0) {
            let Ok(delay) = remaining(end) else {
                problem = Some(fail(
                    "actual physical group owner still retained at shutdown deadline",
                ));
                break;
            };
            tokio::time::sleep(delay.min(Duration::from_millis(5))).await;
        }
        if Instant::now() >= end {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "actual host shutdown exceeded absolute deadline",
            ));
        }
        problem.map_or(Ok(()), Err)
    }
}

fn report_held(operation: &str, error: &io::Error, previous: &mut Option<&'static str>) {
    let class = crate::observability::error_class(error);
    if *previous != Some(class) {
        crate::observability::diagnostic(format!("{operation} held: {class}"));
        *previous = Some(class);
    }
}

fn absolute_after(now: InstantValue, cap: Duration) -> io::Result<InstantValue> {
    let n = u64::from(now.nano) + u64::from(cap.subsec_nanos());
    let seconds = cap
        .as_secs()
        .checked_add(n / 1_000_000_000)
        .and_then(|v| i64::try_from(v).ok())
        .ok_or_else(|| fail("absolute deadline overflow"))?;
    Ok(InstantValue {
        epoch_second: now
            .epoch_second
            .checked_add(seconds)
            .ok_or_else(|| fail("absolute deadline overflow"))?,
        nano: (n % 1_000_000_000) as u32,
    })
}

#[cfg(test)]
mod tests;
