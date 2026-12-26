//! Actual selected OpenRaft peer network factory over generated Tonic mTLS.
//! A current committed directory resolver binds source and target placement,
//! stable endpoint and certificate; every call rechecks exact route identity.
//! No arbitrary endpoint from a caller, no default network/permission fallback.

mod channel;
mod recovery;
mod snapshot;
use super::{
    authority::{PeerEndpoint, PeerEndpointResolver},
    codec::{encode_id, encode_vote, id, optional_id, reverse_route, vote, wire_route},
    remaining, required, unavailable,
};
use crate::transport::tls::ClientIdentity;
use channel::{Client, Transport};
use meta_protocol::{
    receipt::archive::{backup_proof::VerifiedBackupCoverage, transfer::ProviderIdentity},
    root_directory_model::ReplicaNode,
    root_genesis::RootGenesisRecoveryAck,
    scope_recovery_release::ScopeRecoveryVoterAck,
};
use meta_protocol::{
    rpc as wire, state_model::GroupPlacementIdentity, storage_model::PersistedLogId,
};
use meta_raft::state_machine::read_deadline::ReadDeadline;
use meta_raft::{
    codec::{encode_entry, stored_from_library, MetaConfig},
    node::PeerTransportLimits,
    peer::{PeerFrameGuard, PeerRole},
    state_machine::SnapshotData,
};
use openraft::{
    entry::RaftEntry,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    impls::BasicNode,
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
        VoteRequest, VoteResponse,
    },
    type_config::alias::{SnapshotOf, VoteOf},
    OptionalSend, RaftNetworkFactory, RaftNetworkV2,
};
use rustls::{crypto::CryptoProvider, RootCertStore};
use std::{future::Future, io, sync::Arc, time::Duration};
use tokio::{sync::Semaphore, time::Instant};
use tonic::Request;

/// Narrow object-safe host port for the SAME already-constructed actual
/// peer factory. Root bootstrap and committed restart use their existing
/// verifier/resolver; the host never constructs a parallel network owner.
#[tonic::async_trait]
pub trait RootRecoveryPeerClient: Send + Sync {
    async fn recover_scope(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
        completed: PersistedLogId,
        backup: &VerifiedBackupCoverage,
        manifest: &[u8],
        deadline: ReadDeadline,
    ) -> io::Result<ScopeRecoveryVoterAck>;
    async fn provider_role(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
        certificate: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<ProviderIdentity>;
    async fn recover(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
        ready: PersistedLogId,
        completed: PersistedLogId,
        backup: &VerifiedBackupCoverage,
        manifest: &[u8],
        deadline: ReadDeadline,
    ) -> io::Result<RootGenesisRecoveryAck>;
}
struct Settings<R> {
    local: GroupPlacementIdentity,
    resolver: R,
    roots: Arc<RootCertStore>,
    provider: Arc<CryptoProvider>,
    identity: ClientIdentity,
    guard: PeerFrameGuard,
    limits: PeerTransportLimits,
    connect_timeout: Duration,
    permits: Arc<Semaphore>,
}
pub struct PeerNetworkFactory<R> {
    settings: Arc<Settings<R>>,
}
pub struct PeerConnection<R> {
    settings: Arc<Settings<R>>,
    target: u64,
    membership_address: String,
    channel: Option<(PeerEndpoint, Transport)>,
}
fn deadline(ttl: Duration) -> io::Result<Instant> {
    Instant::now()
        .checked_add(ttl)
        .filter(|end| *end > Instant::now())
        .ok_or_else(|| io::Error::other("invalid peer RPC deadline"))
}
fn rpc_error(e: impl std::fmt::Display) -> RPCError<MetaConfig> {
    RPCError::Unreachable(Unreachable::new(&io::Error::other(e.to_string())))
}
fn stream_error(e: impl std::fmt::Display) -> StreamingError<MetaConfig> {
    StreamingError::Unreachable(Unreachable::new(&io::Error::other(e.to_string())))
}
impl<R> Clone for PeerNetworkFactory<R> {
    fn clone(&self) -> Self {
        Self {
            settings: self.settings.clone(),
        }
    }
}
impl<R: PeerEndpointResolver> PeerNetworkFactory<R> {
    pub fn new(
        local: GroupPlacementIdentity,
        resolver: R,
        roots: Arc<RootCertStore>,
        provider: Arc<CryptoProvider>,
        identity: ClientIdentity,
        guard: PeerFrameGuard,
        limits: PeerTransportLimits,
        connect_timeout: Duration,
        permits: Arc<Semaphore>,
    ) -> io::Result<Self> {
        local.encode().map_err(|_| unavailable())?;
        if roots.is_empty()
            || connect_timeout.is_zero()
            || permits.is_closed()
            || limits.grpc_message_bytes > wire::canonical_codec::MAX_WIRE_BYTES
        {
            return Err(unavailable());
        }
        Ok(Self {
            settings: Arc::new(Settings {
                local,
                resolver,
                roots,
                provider,
                identity,
                guard,
                limits,
                connect_timeout,
                permits,
            }),
        })
    }
}
impl<R: PeerEndpointResolver> RaftNetworkFactory<MetaConfig> for PeerNetworkFactory<R> {
    type Network = PeerConnection<R>;
    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        PeerConnection {
            settings: self.settings.clone(),
            target,
            membership_address: node.addr.clone(),
            channel: None,
        }
    }
}
impl<R: PeerEndpointResolver> PeerConnection<R> {
    async fn client(&mut self) -> io::Result<(PeerEndpoint, Transport)> {
        let e = match self
            .settings
            .resolver
            .resolve_endpoint(&self.settings.local, self.target)
            .await
        {
            Ok(e) => e,
            Err(error) => {
                self.channel = None;
                return Err(error);
            }
        };
        if e.local != self.settings.local
            || e.remote.cluster_incarnation != e.local.cluster_incarnation
            || e.remote.group_id != e.local.group_id
            || e.remote.node_id != self.target
            || e.remote.node_id == e.local.node_id
            || e.https_uri != self.membership_address
        {
            self.channel = None;
            return Err(unavailable());
        }
        if e.remote.encode().is_err() {
            self.channel = None;
            return Err(unavailable());
        }
        if let Some((cached, transport)) = &self.channel {
            if *cached == e {
                if !transport.session.current() {
                    self.channel = None;
                    return Err(unavailable());
                }
                return Ok((e, transport.clone()));
            }
        }
        // Different current identity/cert/revision => discard the whole TLS
        // connection/config (including any old resumption state).
        self.channel = None;
        let transport = Transport::connect(
            &e,
            self.settings.roots.clone(),
            self.settings.provider.clone(),
            self.settings.identity.clone(),
            self.settings.connect_timeout,
            self.settings.limits.grpc_message_bytes,
        )
        .await?;
        // Never publish a socket before the post-handshake route check.
        self.confirm(&e, &transport).await?;
        self.channel = Some((e.clone(), transport.clone()));
        Ok((e, transport))
    }
    async fn confirm(&self, expected: &PeerEndpoint, transport: &Transport) -> io::Result<()> {
        let actual = self
            .settings
            .resolver
            .resolve_endpoint(&self.settings.local, self.target)
            .await
            .map_err(|_| unavailable())?;
        if actual != *expected || !transport.session.current() {
            return Err(unavailable());
        }
        Ok(())
    }
    async fn require_current(&mut self, expected: &PeerEndpoint) -> io::Result<()> {
        // A cancelled confirmation drops this connection. No other session
        // can be installed while this RPC holds the exclusive Raft handle.
        let (endpoint, transport) = self.channel.take().ok_or_else(unavailable)?;
        if endpoint != *expected {
            return Err(unavailable());
        }
        self.confirm(expected, &transport).await?;
        self.channel = Some((endpoint, transport));
        Ok(())
    }
    async fn vote_rpc(
        &mut self,
        req: VoteRequest<MetaConfig>,
        end: Instant,
        pre: bool,
    ) -> Result<VoteResponse<MetaConfig>, RPCError<MetaConfig>> {
        let (endpoint, transport) = self.client().await.map_err(rpc_error)?;
        let mut client = transport.client;
        if endpoint.remote_role != PeerRole::Voter {
            return Err(rpc_error("vote target is not an exact current voter"));
        }
        let mut request = Request::new(wire::PeerVoteRequest {
            route: Some(wire_route(&endpoint)),
            vote: Some(encode_vote(req.vote)),
            last_log_id: req.last_log_id.map(encode_id),
            leadership_transfer_from: req.leadership_transfer_from.map(encode_vote),
        });
        request.set_timeout(remaining(end).map_err(rpc_error)?);
        let wire = if pre {
            client.pre_vote(request).await
        } else {
            client.vote(request).await
        }
        .map_err(rpc_error)?
        .into_inner();
        let response = VoteResponse {
            vote: vote(required(wire.vote).map_err(rpc_error)?).map_err(rpc_error)?,
            vote_granted: required(wire.vote_granted).map_err(rpc_error)?,
            last_log_id: optional_id(wire.last_log_id).map_err(rpc_error)?,
        };
        self.settings
            .guard
            .validate_vote_response(&response)
            .map_err(rpc_error)?;
        self.require_current(&endpoint).await.map_err(rpc_error)?;
        remaining(end).map_err(rpc_error)?;
        Ok(response)
    }
    async fn append_rpc(
        &mut self,
        rpc: AppendEntriesRequest<MetaConfig>,
        end: Instant,
    ) -> Result<AppendResult<MetaConfig>, RPCError<MetaConfig>> {
        let (endpoint, transport) = self.client().await.map_err(rpc_error)?;
        let mut client = transport.client;
        let limits = self.settings.limits;
        if rpc.entries.len() > limits.max_append_entries {
            return Err(rpc_error("peer append count"));
        }
        let mut entries = Vec::with_capacity(rpc.entries.len());
        let mut total = 0usize;
        for entry in &rpc.entries {
            let bytes = encode_entry(entry, limits.entry).map_err(rpc_error)?;
            total = total
                .checked_add(bytes.len())
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| rpc_error("peer append overflow"))?;
            if total > limits.max_append_bytes {
                return Err(rpc_error("peer append bytes"));
            }
            entries.push(wire::EncodedEntry {
                index: Some(entry.index()),
                canonical_entry: bytes,
            });
        }
        let mut request = Request::new(wire::PeerAppendRequest {
            route: Some(wire_route(&endpoint)),
            vote: Some(encode_vote(rpc.vote)),
            previous_log_id: rpc.prev_log_id.map(encode_id),
            entries,
            leader_commit: rpc.leader_commit.map(encode_id),
        });
        request.set_timeout(remaining(end).map_err(rpc_error)?);
        let wire = client
            .append_entries(request)
            .await
            .map_err(rpc_error)?
            .into_inner();
        use wire::peer_append_response::Result as W;
        let response = match required(wire.result).map_err(rpc_error)? {
            W::Accepted(a) => Ok(optional_id(a.last_accepted).map_err(rpc_error)?),
            W::HigherVote(v) => Err(AppendError::HigherVote(vote(v).map_err(rpc_error)?)),
            W::Conflict(c) => {
                let log_id = id(required(c.log_id).map_err(rpc_error)?).map_err(rpc_error)?;
                let hint = if let Some(h) = c.hint {
                    if h.log_ids.len() > 8 {
                        return Err(rpc_error("peer conflict hint bound"));
                    }
                    Some(ConflictHint::new(
                        h.log_ids
                            .into_iter()
                            .map(id)
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(rpc_error)?,
                    ))
                } else {
                    None
                };
                Err(AppendError::Conflict { log_id, hint })
            }
        };
        self.settings
            .guard
            .validate_append_response(&rpc, &response)
            .map_err(rpc_error)?;
        self.require_current(&endpoint).await.map_err(rpc_error)?;
        remaining(end).map_err(rpc_error)?;
        Ok(response)
    }
}
impl<R: PeerEndpointResolver> RaftNetworkV2<MetaConfig> for PeerConnection<R> {
    type SnapshotData = SnapshotData;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<MetaConfig>, RPCError<MetaConfig>> {
        let end = deadline(option.hard_ttl()).map_err(rpc_error)?;
        tokio::time::timeout_at(end, self.append_rpc(rpc, end))
            .await
            .map_err(rpc_error)?
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<MetaConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaConfig>, RPCError<MetaConfig>> {
        let end = deadline(option.hard_ttl()).map_err(rpc_error)?;
        tokio::time::timeout_at(end, self.vote_rpc(rpc, end, false))
            .await
            .map_err(rpc_error)?
    }
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<MetaConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaConfig>, RPCError<MetaConfig>> {
        let end = deadline(option.hard_ttl()).map_err(rpc_error)?;
        tokio::time::timeout_at(end, self.vote_rpc(rpc, end, true))
            .await
            .map_err(rpc_error)?
    }
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<MetaConfig>,
        snapshot: SnapshotOf<MetaConfig, SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<MetaConfig>, StreamingError<MetaConfig>> {
        let end = deadline(option.hard_ttl()).map_err(stream_error)?;
        tokio::select! {
            closed=cancel=>Err(StreamingError::Closed(closed)),
            result=tokio::time::timeout_at(end,self.snapshot_rpc(vote,snapshot,end))=>result.map_err(stream_error)?,
        }
    }
}
