//! Actual private Tonic/mTLS peer listener over the one canonical meta/v1 IDL.
//! No caller-provided actor, plaintext fallback, generic KV or JSON encoding.

mod directory;
mod raft;
mod recovery;
mod snapshot;
mod target_readiness;
use super::{
    authority::CommittedPeerResolver,
    bootstrap::{GroupBootstrapCollectorClaim, PendingGroupBootstrapAuthority},
    codec::{encode_vote, optional_id, reverse_route, vote},
};
use meta_protocol::{rpc as wire, state_model::GroupPlacementIdentity};
use meta_raft::{
    codec::{decode_stored_membership, MetaConfig},
    node::{PeerIngress, PeerTransportLimits, RunningGroup},
    peer::{PeerAuthorizer, VerifiedPeer},
    state_machine::SnapshotArchiveAuthority,
};

use crate::{
    codec::{invalid, required},
    transport::{
        listener::{bounded_incoming, payload_charge, ListenerMetrics},
        tls::certificate,
    },
};
use openraft::{raft::SnapshotResponse, type_config::alias::SnapshotMetaOf};
use std::{
    collections::BTreeMap,
    future::Future,
    io,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tonic::{
    transport::{Certificate, Identity, Server, ServerTlsConfig},
    Request, Response, Status, Streaming,
};

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "current exact peer authority denied",
    )
}
fn peer_error(e: io::Error) -> Status {
    match e.kind() {
        io::ErrorKind::PermissionDenied => Status::permission_denied("peer authority denied"),
        io::ErrorKind::InvalidData => Status::invalid_argument("invalid peer frame"),
        _ => Status::unavailable("peer operation unavailable"),
    }
}
#[derive(Clone)]
struct ClaimedRoute {
    sender: GroupPlacementIdentity,
    target: GroupPlacementIdentity,
    membership_revision: u64,
}
impl ClaimedRoute {
    fn decode(route: wire::PeerRoute) -> Result<Self, Status> {
        let sender = GroupPlacementIdentity {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            node_id: required(route.sender_node_id, "sender_node_id presence")?,
            storage_generation: required(
                route.sender_storage_generation,
                "sender storage generation presence",
            )?,
        };
        let target = GroupPlacementIdentity {
            cluster_incarnation: route.cluster_incarnation,
            group_id: route.group_id,
            node_id: required(route.target_node_id, "target_node_id presence")?,
            storage_generation: required(
                route.target_storage_generation,
                "target storage generation presence",
            )?,
        };
        sender
            .encode()
            .map_err(|_| invalid("invalid sender placement"))?;
        target
            .encode()
            .map_err(|_| invalid("invalid target placement"))?;
        if sender.node_id == target.node_id {
            return Err(invalid("peer sender equals target"));
        }
        Ok(Self {
            sender,
            target,
            membership_revision: required(
                route.membership_revision,
                "membership revision presence",
            )?,
        })
    }
}
/// A TLS-only context. The certificate identity is derived from the actual
/// Tonic TLS transport extension, not metadata or the request payload.
struct TlsPeerContext {
    leaf: [u8; 32],
    claim: ClaimedRoute,
}
struct TlsPeerAuthority<R> {
    resolver: Arc<R>,
}
impl<R: CommittedPeerResolver> PeerAuthorizer for TlsPeerAuthority<R> {
    type Context = TlsPeerContext;
    fn authorize<'a>(
        &'a self,
        context: &'a TlsPeerContext,
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<VerifiedPeer>> + Send + 'a {
        async move {
            if &context.claim.target != target {
                return Err(denied());
            }
            let assignment = self.resolver.resolve_peer(context.leaf, target).await?;
            if assignment.target != *target
                || assignment.peer.placement != context.claim.sender
                || assignment.peer.membership_log_id.index != context.claim.membership_revision
            {
                return Err(denied());
            }
            Ok(assignment.peer)
        }
    }
}
struct GroupPeer<R> {
    placement: GroupPlacementIdentity,
    ingress: PeerIngress<TlsPeerAuthority<R>>,
    limits: PeerTransportLimits,
}
/// A single dedicated listener hosts the exact one/many local Raft owners.
/// The route is selected only from pre-enrolled actual local placement; every
/// RPC still resolves authenticated current committed peer authority.
pub struct PeerService<R> {
    readiness: Option<target_readiness::LocalReadiness>,
    bootstrap_authority: Option<Arc<dyn PendingGroupBootstrapAuthority>>,
    local_recovery: meta_raft::state_machine::LocalRootRecoveryIdentity,
    clock: Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    groups: Arc<RwLock<BTreeMap<Vec<u8>, Arc<GroupPeer<R>>>>>,
    wire_max: usize,
    timeout: Duration,
    recovery_timeout: Duration,
    admission: Arc<Semaphore>,
    recovery_admission: Arc<Semaphore>,
    role_admission: Arc<Semaphore>,
    directory_admission: Arc<Semaphore>,
    max_per_connection: usize,
    max_connections: usize,
}
/// Bounded process-local routing index only. Registration does NOT grant
/// peer authority: every method still checks the independently committed
/// resolver and the actual group-owned limits. Same actual Arc is retained.
pub struct PeerGroupRegistration<R> {
    groups: Arc<RwLock<BTreeMap<Vec<u8>, Arc<GroupPeer<R>>>>>,
    cluster: Vec<u8>,
    resolver: Arc<R>,
    archive_authority: Arc<dyn SnapshotArchiveAuthority>,
    max_groups: usize,
}
impl<R: CommittedPeerResolver> PeerGroupRegistration<R> {
    pub fn register(&self, group: Arc<RunningGroup>) -> io::Result<()> {
        let placement = group.placement().clone();
        placement
            .encode()
            .map_err(|e| io::Error::other(e.to_string()))?;
        if placement.cluster_incarnation != self.cluster {
            return Err(io::Error::other(
                "peer listener cannot mix cluster incarnations",
            ));
        }
        let ingress = group.bind_peer_authority(
            TlsPeerAuthority {
                resolver: self.resolver.clone(),
            },
            self.archive_authority.clone(),
        );
        let limits = ingress.transport_limits()?;
        if limits.grpc_message_bytes > wire::canonical_codec::MAX_WIRE_BYTES {
            return Err(io::Error::other(
                "peer configured message bound exceeds canonical wire hard cap",
            ));
        }
        let mut map = self
            .groups
            .write()
            .map_err(|_| io::Error::other("peer routing index poisoned"))?;
        if map.len() >= self.max_groups || map.contains_key(&placement.group_id) {
            return Err(io::Error::other(
                "duplicate actual local group or host group capacity",
            ));
        }
        map.insert(
            placement.group_id.clone(),
            Arc::new(GroupPeer {
                placement,
                ingress,
                limits,
            }),
        );
        Ok(())
    }
}
impl<R: CommittedPeerResolver> PeerService<R> {
    pub fn new(
        groups: Vec<Arc<RunningGroup>>,
        resolver: Arc<R>,
        archive_authority: Arc<dyn SnapshotArchiveAuthority>,
        max_groups: usize,
        timeout: Duration,
        admission: Arc<Semaphore>,
        max_per_connection: usize,
        local_recovery: meta_raft::state_machine::LocalRootRecoveryIdentity,
        clock: Arc<dyn meta_raft::state_machine::TrustedReadClock>,
        recovery_timeout: Duration,
        recovery_admission: Arc<Semaphore>,
        role_admission: Arc<Semaphore>,
        directory_admission: Arc<Semaphore>,
        bootstrap_authority: Option<Arc<dyn PendingGroupBootstrapAuthority>>,
    ) -> io::Result<(Self, PeerGroupRegistration<R>)> {
        if groups.is_empty()
            || groups.len() > max_groups
            || timeout.is_zero()
            || recovery_timeout.is_zero()
            || max_per_connection == 0
            || admission.is_closed()
            || recovery_admission.is_closed()
            || role_admission.is_closed()
            || directory_admission.is_closed()
            || [&admission, &recovery_admission, &role_admission]
                .into_iter()
                .any(|p| Arc::ptr_eq(p, &directory_admission))
            || Arc::ptr_eq(&admission, &recovery_admission)
            || Arc::ptr_eq(&admission, &role_admission)
            || Arc::ptr_eq(&recovery_admission, &role_admission)
            || local_recovery.process_incarnation.is_empty()
            || local_recovery.process_incarnation.len() > 128
            || local_recovery.certificate_sha256 == [0; 32]
        {
            return Err(io::Error::other(
                "positive bounded peer host/group admission required",
            ));
        }
        let max_connections = [
            &admission,
            &recovery_admission,
            &role_admission,
            &directory_admission,
        ]
        .into_iter()
        .try_fold(0usize, |n, p| {
            n.checked_add(p.available_permits())
                .ok_or_else(|| io::Error::other("peer admission count overflow"))
        })?;
        payload_charge(
            max_connections,
            max_per_connection,
            wire::canonical_codec::MAX_WIRE_BYTES,
        )?;
        let cluster = groups[0].placement().cluster_incarnation.clone();
        let index = Arc::new(RwLock::new(BTreeMap::new()));
        let registration = PeerGroupRegistration {
            groups: index.clone(),
            cluster,
            resolver,
            archive_authority,
            max_groups,
        };
        for group in groups {
            registration.register(group)?
        }
        // Fixed canonical cap is already included in actual host-wide
        // reservation. Every group-specific smaller limit is still checked.
        Ok((
            Self {
                readiness: None,
                bootstrap_authority,
                local_recovery,
                clock,
                groups: index,
                wire_max: wire::canonical_codec::MAX_WIRE_BYTES,
                timeout,
                recovery_timeout,
                admission,
                recovery_admission,
                role_admission,
                directory_admission,
                max_per_connection,
                max_connections,
            },
            registration,
        ))
    }
    fn group(&self, claim: &ClaimedRoute) -> Result<Arc<GroupPeer<R>>, Status> {
        let map = self
            .groups
            .read()
            .map_err(|_| Status::unavailable("peer routing index unavailable"))?;
        let Some(slot) = map.get(&claim.target.group_id) else {
            return Err(Status::permission_denied("peer authority denied"));
        };
        if slot.placement != claim.target {
            return Err(Status::permission_denied("peer authority denied"));
        }
        Ok(slot.clone())
    }
    fn acquire(&self) -> Result<OwnedSemaphorePermit, Status> {
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("peer admission capacity"))
    }
    /// Dedicated private peer-only listener, actual TLS with required client
    /// certificate. No client/admin service or insecure option on this port.
    pub async fn serve(
        self,
        listener: TcpListener,
        identity: Identity,
        trusted_clients: Certificate,
        ready: tokio::sync::oneshot::Sender<()>,
        metrics: Arc<ListenerMetrics>,
        on_failure: impl FnOnce() + Send + 'static,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> io::Result<()> {
        let max = self.wire_max;
        let incoming = bounded_incoming(listener, self.max_connections, metrics, on_failure)?;
        let tls = ServerTlsConfig::new()
            .identity(identity)
            .client_ca_root(trusted_clients)
            .client_auth_optional(false);
        let router = Server::builder()
            .concurrency_limit_per_connection(self.max_per_connection)
            .max_concurrent_streams(Some(self.max_per_connection as u32))
            .tls_config(tls)
            .map_err(|_| io::Error::other("peer TLS configuration rejected"))?
            .add_service(
                wire::meta_peer_service_server::MetaPeerServiceServer::new(self)
                    .max_decoding_message_size(max)
                    .max_encoding_message_size(max),
            );
        ready
            .send(())
            .map_err(|_| io::Error::other("peer host startup no longer awaiting listener"))?;
        router
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
            .map_err(|_| io::Error::other("actual peer TLS listener stopped"))
    }
}
#[tonic::async_trait]
impl<R: CommittedPeerResolver> wire::meta_peer_service_server::MetaPeerService for PeerService<R> {
    async fn vote(
        &self,
        req: Request<wire::PeerVoteRequest>,
    ) -> Result<Response<wire::PeerVoteResponse>, Status> {
        let _permit = self.acquire()?;
        tokio::time::timeout(self.timeout, self.vote_request(req, false))
            .await
            .map_err(|_| Status::deadline_exceeded("peer deadline"))?
            .map(Response::new)
    }
    async fn pre_vote(
        &self,
        req: Request<wire::PeerVoteRequest>,
    ) -> Result<Response<wire::PeerVoteResponse>, Status> {
        let _permit = self.acquire()?;
        tokio::time::timeout(self.timeout, self.vote_request(req, true))
            .await
            .map_err(|_| Status::deadline_exceeded("peer deadline"))?
            .map(Response::new)
    }
    async fn append_entries(
        &self,
        req: Request<wire::PeerAppendRequest>,
    ) -> Result<Response<wire::PeerAppendResponse>, Status> {
        let _permit = self.acquire()?;
        tokio::time::timeout(self.timeout, self.append_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("peer deadline"))?
            .map(Response::new)
    }
    async fn read_root_genesis_applied(
        &self,
        req: Request<wire::PeerRootGenesisAppliedRequest>,
    ) -> Result<Response<wire::PeerRootGenesisAppliedAck>, Status> {
        let _permit = self.acquire()?;
        tokio::time::timeout(self.timeout, self.genesis_applied_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("peer root genesis deadline"))?
            .map(Response::new)
    }
    async fn read_root_recovery(
        &self,
        req: Request<wire::PeerRootRecoveryRequest>,
    ) -> Result<Response<wire::PeerRootRecoveryAck>, Status> {
        let _permit = self
            .recovery_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded recovery admission"))?;
        tokio::time::timeout(self.recovery_timeout, self.root_recovery_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("peer root recovery deadline"))?
            .map(Response::new)
    }
    async fn read_scope_recovery(
        &self,
        req: Request<wire::PeerRootRecoveryRequest>,
    ) -> Result<Response<wire::PeerScopeRecoveryAck>, Status> {
        let _permit = self
            .recovery_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded recovery admission"))?;
        tokio::time::timeout(self.recovery_timeout, self.scope_recovery_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("peer scope recovery deadline"))?
            .map(Response::new)
    }
    async fn read_backup_provider_role(
        &self,
        req: Request<wire::PeerBackupProviderRoleRequest>,
    ) -> Result<Response<wire::PeerBackupProviderRoleResponse>, Status> {
        let _permit = self
            .role_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded provider role admission"))?;
        tokio::time::timeout(self.timeout, self.backup_provider_role_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("provider role deadline"))?
            .map(Response::new)
    }
    async fn read_directory_placement(
        &self,
        req: Request<wire::PeerDirectoryPlacementRequest>,
    ) -> Result<Response<wire::PeerDirectoryPlacementResponse>, Status> {
        let _permit = self
            .directory_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded remote directory admission"))?;
        tokio::time::timeout(self.timeout, self.directory_placement_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("root directory placement deadline"))?
            .map(Response::new)
    }
    async fn read_pending_group_placement(
        &self,
        req: Request<wire::PeerPendingGroupPlacementRequest>,
    ) -> Result<Response<wire::PeerPendingGroupPlacementResponse>, Status> {
        let _permit = self
            .directory_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded pending directory admission"))?;
        tokio::time::timeout(self.timeout, self.pending_placement_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("pending root directory deadline"))?
            .map(Response::new)
    }
    async fn read_group_bootstrap_applied(
        &self,
        req: Request<wire::PeerGroupBootstrapAppliedRequest>,
    ) -> Result<Response<wire::PeerGroupBootstrapAppliedResponse>, Status> {
        let _permit = self
            .directory_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded bootstrap witness admission"))?;
        tokio::time::timeout(self.timeout, self.group_bootstrap_applied_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("target bootstrap witness deadline"))?
            .map(Response::new)
    }
    async fn read_local_group_readiness(
        &self,
        req: Request<wire::PeerLocalGroupReadinessRequest>,
    ) -> Result<Response<wire::PeerLocalGroupReadinessResponse>, Status> {
        let _permit = self
            .directory_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded target readiness admission"))?;
        tokio::time::timeout(self.timeout, self.local_readiness_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("local target readiness deadline"))?
            .map(Response::new)
    }
    async fn install_snapshot(
        &self,
        req: Request<Streaming<wire::PeerSnapshotFrame>>,
    ) -> Result<Response<wire::PeerSnapshotResponse>, Status> {
        let _permit = self
            .recovery_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded recovery admission"))?;
        tokio::time::timeout(self.recovery_timeout, self.snapshot_request(req))
            .await
            .map_err(|_| Status::deadline_exceeded("peer deadline"))?
            .map(Response::new)
    }
}
