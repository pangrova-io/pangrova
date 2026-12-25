//! Actual selected OpenRaft peer network factory over generated Tonic mTLS.
//! A current committed directory resolver binds source and target placement,
//! stable endpoint and certificate; every call rechecks exact route identity.
//! No arbitrary endpoint from a caller, no default network/permission fallback.
use crate::{peer_service::{id,optional_id,vote,encode_id,encode_vote},peer_tls::PinnedPeerVerifier};
use meta_protocol::{rpc as wire,state_model::GroupPlacementIdentity,storage_model::PersistedLogId};
use meta_raft::{codec::{MetaConfig,encode_entry,stored_from_library},peer::{PeerFrameGuard,PeerRole},
    node::PeerTransportLimits,state_machine::SnapshotData};
use openraft::{RaftNetworkFactory,RaftNetworkV2,OptionalSend,entry::RaftEntry,
    impls::BasicNode,network::RPCOption,
    raft::{AppendEntriesRequest,AppendResult,AppendError,ConflictHint,VoteRequest,VoteResponse,SnapshotResponse},
    errors::{RPCError,Unreachable,StreamingError,ReplicationClosed},
    type_config::alias::{VoteOf,SnapshotOf}};
use rustls::{RootCertStore,crypto::CryptoProvider};
use std::{future::Future,io,sync::Arc,time::Duration};
use tonic::{Request,transport::{Channel,ClientTlsConfig,Endpoint,Identity}};
use tokio::{sync::Semaphore,time::Instant};
use tokio_stream::wrappers::ReceiverStream;

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PeerEndpoint{
    pub local:GroupPlacementIdentity,pub remote:GroupPlacementIdentity,pub membership_log_id:PersistedLogId,pub remote_role:PeerRole,
    pub https_uri:String,pub dns_name:String,pub server_leaf_sha256:[u8;32],
}
/// One exact transport endpoint conversion for both the signed initial
/// roster and actual current committed group descriptor. The caller holds
/// original placement/process authority; this helper never mints it.
pub fn descriptor_endpoint(descriptor:&meta_protocol::root_directory_model::GroupDescriptor,local:&GroupPlacementIdentity,target:u64)->io::Result<PeerEndpoint>{
    descriptor.validate().map_err(|_|unavailable())?;
    if target==local.node_id||descriptor.cluster_incarnation!=local.cluster_incarnation||descriptor.group_id!=local.group_id||
        !descriptor.replica_nodes.iter().any(|n|&n.placement==local){return Err(unavailable())}
    let peer=descriptor.replica_nodes.iter().find(|n|n.placement.node_id==target).ok_or_else(unavailable)?;
    let endpoint=Endpoint::from_shared(peer.peer_endpoint.clone()).map_err(|_|unavailable())?;
    let uri=endpoint.uri();
    if uri.scheme_str()!=Some("https")||uri.path()!="/"||uri.query().is_some()||
        uri.authority().is_none_or(|a|a.as_str().contains('@')){return Err(unavailable())}
    let dns_name=uri.host().filter(|v|!v.is_empty()).ok_or_else(unavailable)?.to_owned();
    Ok(PeerEndpoint{local:local.clone(),remote:peer.placement.clone(),membership_log_id:descriptor.membership_log_id,
        remote_role:if peer.voter{PeerRole::Voter}else{PeerRole::Learner},https_uri:peer.peer_endpoint.clone(),dns_name,server_leaf_sha256:peer.peer_certificate_sha256})
}
/// Return only current trusted committed directory assignment, never an
/// unverified redirect. Availability of local exact revision is required.
pub trait PeerEndpointResolver:Send+Sync+'static{
    fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)
        ->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a;
}
impl<R:PeerEndpointResolver> PeerEndpointResolver for Arc<R>{
    fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a{
        self.as_ref().resolve(local,target)
    }
}
/// Narrow object-safe host port for the SAME already-constructed actual
/// peer factory. Root bootstrap and committed restart use their existing
/// verifier/resolver; the host never constructs a parallel network owner.
pub trait RootRecoveryPeerClient:Send+Sync{
 fn recover_scope<'a>(&'a self,peer:&'a meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,completed:PersistedLogId,backup:&'a meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage,manifest:&'a [u8],deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck>>+Send+'a>>;
 fn provider_role<'a>(&'a self,peer:&'a meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,certificate:[u8;32],
 deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::receipt_archive_model::transfer::ProviderIdentity>>+Send+'a>>;
 fn recover<'a>(&'a self,peer:&'a meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,ready:PersistedLogId,completed:PersistedLogId,
 backup:&'a meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage,manifest:&'a [u8],
 deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::root_genesis::RootGenesisRecoveryAck>>+Send+'a>>;
}
impl<R:PeerEndpointResolver> RootRecoveryPeerClient for PeerNetworkFactory<R>{
 fn recover_scope<'a>(&'a self,peer:&'a meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,completed:PersistedLogId,backup:&'a meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage,manifest:&'a [u8],deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck>>+Send+'a>>{Box::pin(self.collect_scope_recovery(peer,membership,completed,backup,manifest,deadline))}
 fn provider_role<'a>(&'a self,peer:&'a meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,certificate:[u8;32],
 deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::receipt_archive_model::transfer::ProviderIdentity>>+Send+'a>>{
  Box::pin(self.read_backup_provider_role(peer,membership,certificate,deadline))
 }
 fn recover<'a>(&'a self,peer:&'a meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,ready:PersistedLogId,completed:PersistedLogId,
 backup:&'a meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage,manifest:&'a [u8],
 deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::root_genesis::RootGenesisRecoveryAck>>+Send+'a>>{
  Box::pin(self.collect_root_recovery(peer,membership,ready,completed,backup,manifest,deadline.absolute_deadline(),deadline.monotonic_end()))
 }
}
type Client=wire::meta_peer_service_client::MetaPeerServiceClient<Channel>;
struct Settings<R>{
    local:GroupPlacementIdentity,resolver:R,roots:Arc<RootCertStore>,provider:Arc<CryptoProvider>,
    identity:Identity,guard:PeerFrameGuard,limits:PeerTransportLimits,connect_timeout:Duration,permits:Arc<Semaphore>,
}
pub struct PeerNetworkFactory<R>{settings:Arc<Settings<R>>}
pub struct PeerConnection<R>{
    settings:Arc<Settings<R>>,target:u64,membership_address:String,
    channel:Option<(PeerEndpoint,Client)>,
}
// A canceled/timed-out RPC drops this guard, aborting the async producer.
// An already submitted blocking chunk read may finish under its owned permit;
// no further chunks can start, and no successful response is fabricated.
struct AbortProducer(tokio::task::AbortHandle);
impl Drop for AbortProducer{fn drop(&mut self){self.0.abort();}}
fn deadline(ttl:Duration)->io::Result<Instant>{
    Instant::now().checked_add(ttl).filter(|end|*end>Instant::now()).ok_or_else(||io::Error::other("invalid peer RPC deadline"))
}
fn remaining(end:Instant)->io::Result<Duration>{
    end.checked_duration_since(Instant::now()).filter(|left|!left.is_zero())
        .ok_or_else(||io::Error::other("peer RPC absolute deadline expired"))
}
fn unavailable()->io::Error{io::Error::other("current authenticated peer route unavailable")}
fn rpc_error(e:impl std::fmt::Display)->RPCError<MetaConfig>{RPCError::Unreachable(Unreachable::new(&io::Error::other(e.to_string())))}
fn stream_error(e:impl std::fmt::Display)->StreamingError<MetaConfig>{StreamingError::Unreachable(Unreachable::new(&io::Error::other(e.to_string())))}
fn required<T>(v:Option<T>)->io::Result<T>{v.ok_or_else(||io::Error::other("incomplete canonical peer response"))}
fn wire_route(e:&PeerEndpoint)->wire::PeerRoute{
    wire::PeerRoute{cluster_incarnation:e.local.cluster_incarnation.clone(),group_id:e.local.group_id.clone(),
        sender_node_id:Some(e.local.node_id),target_node_id:Some(e.remote.node_id),
        sender_storage_generation:Some(e.local.storage_generation),target_storage_generation:Some(e.remote.storage_generation),
        membership_revision:Some(e.membership_log_id.index)}
}
impl<R> Clone for PeerNetworkFactory<R>{
    fn clone(&self)->Self{Self{settings:self.settings.clone()}}
}
impl<R:PeerEndpointResolver> PeerNetworkFactory<R>{
    /// Exact same trusted directory/connection verifier as Raft transport.
    /// A root bootstrap collector does not construct a second TLS policy.
    pub async fn collect_root_genesis_applied(&self,remote:&meta_protocol::root_directory_model::ReplicaNode,
        expected_membership:meta_protocol::storage_model::PersistedLogId,signed:[u8;32],genesis:[u8;32],membership:[u8;32],
        genesis_id:meta_protocol::storage_model::PersistedLogId,end:Instant)
        ->io::Result<meta_protocol::root_genesis::RootGenesisAppliedAck>{
        if !remote.voter||remote.placement.node_id==self.settings.local.node_id{return Err(unavailable())}
        let mut connection=PeerConnection{settings:self.settings.clone(),target:remote.placement.node_id,membership_address:remote.peer_endpoint.clone(),channel:None};
        tokio::time::timeout_at(end,async{
            let (endpoint,mut client)=connection.client().await?;
            if endpoint.remote!=remote.placement||endpoint.remote_role!=PeerRole::Voter||endpoint.membership_log_id!=expected_membership||
                endpoint.server_leaf_sha256!=remote.peer_certificate_sha256{return Err(unavailable())}
            let route=wire_route(&endpoint);
            let mut req=tonic::Request::new(wire::PeerRootGenesisAppliedRequest{route:Some(route.clone()),
                signed_manifest_sha256:signed.to_vec(),root_genesis_sha256:genesis.to_vec(),initial_membership_sha256:membership.to_vec(),
                genesis_committed_at:Some(crate::peer_service::encode_id(meta_raft::codec::log_to_library(genesis_id)))});
            req.set_timeout(remaining(end)?);
            let ack=client.read_root_genesis_applied(req).await.map_err(|_|unavailable())?.into_inner();
            connection.require_current(&endpoint).await?;remaining(end)?;
            let reverse=wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
                sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,
                target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision};
            let decode_id=|v:Option<wire::RaftLogId>|->io::Result<meta_protocol::storage_model::PersistedLogId>{
                Ok(meta_raft::codec::log_from_library(&crate::peer_service::id(required(v)?).map_err(|_|unavailable())?))
            };
            if ack.reversed_route!=Some(reverse)||ack.process_incarnation!=remote.process_incarnation||ack.peer_certificate_sha256!=remote.peer_certificate_sha256||
                ack.signed_manifest_sha256!=signed||ack.root_genesis_sha256!=genesis||ack.initial_membership_sha256!=membership||
                decode_id(ack.initial_membership_log_id)?!=expected_membership||decode_id(ack.genesis_committed_at)?!=genesis_id{return Err(unavailable())}
            let applied=decode_id(ack.applied)?;
            if !genesis_id.at_or_before(applied){return Err(unavailable())}
            Ok(meta_protocol::root_genesis::RootGenesisAppliedAck{node_id:remote.placement.node_id,storage_generation:remote.placement.storage_generation,
                process_incarnation:remote.process_incarnation.clone(),peer_certificate_sha256:remote.peer_certificate_sha256,
                signed_manifest_sha256:signed,root_genesis_sha256:genesis,initial_membership_sha256:membership,genesis_applied:genesis_id,local_applied:applied})
        }).await.map_err(|_|unavailable())?
    }
    /// Actual current root leader role read; local leader observation only
    /// names one authenticated peer endpoint. A stale leader returns failure.
    pub async fn read_backup_provider_role(&self,remote:&meta_protocol::root_directory_model::ReplicaNode,
        membership:PersistedLogId,certificate:[u8;32],deadline:meta_raft::state_machine::read_deadline::ReadDeadline)
        ->io::Result<meta_protocol::receipt_archive_model::transfer::ProviderIdentity>{
        if !remote.voter||remote.placement.node_id==self.settings.local.node_id||certificate==[0;32]{return Err(unavailable())}
        let mut connection=PeerConnection{settings:self.settings.clone(),target:remote.placement.node_id,membership_address:remote.peer_endpoint.clone(),channel:None};
        let end=deadline.monotonic_end();
        tokio::time::timeout_at(end,async{
            let(endpoint,mut client)=connection.client().await?;
            if endpoint.remote!=remote.placement||endpoint.remote_role!=PeerRole::Voter||endpoint.membership_log_id!=membership||
                endpoint.server_leaf_sha256!=remote.peer_certificate_sha256{return Err(unavailable())}
            let route=wire_route(&endpoint);
            let mut req=Request::new(wire::PeerBackupProviderRoleRequest{route:Some(route.clone()),provider_certificate_sha256:certificate.to_vec(),
                absolute_deadline:Some(super::anchor_service::wire_time(deadline.absolute_deadline()))});
            req.set_timeout(remaining(end)?);
            let ack=client.read_backup_provider_role(req).await.map_err(|_|unavailable())?.into_inner();
            connection.require_current(&endpoint).await?;remaining(end)?;
            let reverse=wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
                sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,
                target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision};
            let applied=meta_raft::codec::log_from_library(&id(required(ack.applied)?).map_err(|_|unavailable())?);
            if ack.reversed_route!=Some(reverse)||ack.process_incarnation!=remote.process_incarnation||
                ack.peer_certificate_sha256!=remote.peer_certificate_sha256||ack.provider_certificate_sha256!=certificate||
                !membership.at_or_before(applied){return Err(unavailable())}
            let hash=|v:Vec<u8>|->io::Result<[u8;32]>{let v:[u8;32]=v.try_into().map_err(|_|unavailable())?;if v==[0;32]{return Err(unavailable())}Ok(v)};
            let rev=required(ack.provider_enrollment_revision)?;
            if rev==0||rev>applied.index{return Err(unavailable())}
            Ok(meta_protocol::receipt_archive_model::transfer::ProviderIdentity{certificate_sha256:certificate,enrollment_revision:rev,
                enrollment_sha256:hash(ack.provider_enrollment_sha256)?,process_sha256:hash(ack.permanent_process_sha256)?})
        }).await.map_err(|_|unavailable())?
    }
    /// Same exact committed peer resolver/pinned TLS connection for the
    /// current original all-voter recovery backup qualification. No bearer
    /// proof or generic caller authority; each voter checks own provider bytes.
    pub async fn collect_root_recovery(&self,remote:&meta_protocol::root_directory_model::ReplicaNode,
        membership:PersistedLogId,ready:PersistedLogId,completed:PersistedLogId,
        backup:&meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage,manifest:&[u8],
        absolute:meta_protocol::command_model::InstantValue,end:Instant)
        ->io::Result<meta_protocol::root_genesis::RootGenesisRecoveryAck>{
        use sha2::{Digest,Sha256};
        if !remote.voter||remote.placement.node_id==self.settings.local.node_id{return Err(unavailable())}
        backup.require_selected_manifest(manifest,self.settings.limits.snapshot).map_err(|_|unavailable())?;
        let commitment=backup.commitment().map_err(|_|unavailable())?;
        let manifest_sha:[u8;32]=Sha256::digest(manifest).into();
        let mut connection=PeerConnection{settings:self.settings.clone(),target:remote.placement.node_id,membership_address:remote.peer_endpoint.clone(),channel:None};
        tokio::time::timeout_at(end,async{
            let(endpoint,mut client)=connection.client().await?;
            if endpoint.remote!=remote.placement||endpoint.remote_role!=PeerRole::Voter||endpoint.membership_log_id!=membership||
                endpoint.server_leaf_sha256!=remote.peer_certificate_sha256{return Err(unavailable())}
            let route=wire_route(&endpoint);
            let mut req=Request::new(wire::PeerRootRecoveryRequest{route:Some(route.clone()),completed_at:Some(encode_id(meta_raft::codec::log_to_library(completed))),
                backup_proof_sha256:commitment.to_vec(),canonical_snapshot_manifest:manifest.to_vec(),absolute_deadline:Some(super::anchor_service::wire_time(absolute))});
            req.set_timeout(remaining(end)?);
            let ack=client.read_root_recovery(req).await.map_err(|_|unavailable())?.into_inner();
            connection.require_current(&endpoint).await?;remaining(end)?;
            let reverse=wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
                sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,
                target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision};
            let decode_id=|v:Option<wire::RaftLogId>|->io::Result<PersistedLogId>{Ok(meta_raft::codec::log_from_library(&crate::peer_service::id(required(v)?).map_err(|_|unavailable())?))};
            let hash=|v:Vec<u8>|->io::Result<[u8;32]>{let v:[u8;32]=v.try_into().map_err(|_|unavailable())?;if v==[0;32]{return Err(unavailable())}Ok(v)};
            let local_applied=decode_id(ack.local_applied)?;
            let grant_issued_at=decode_id(ack.grant_issued_at)?;
            let retained_through=super::anchor_service::time(required(ack.retained_through)?).map_err(|_|unavailable())?;
            if ack.reversed_route!=Some(reverse)||ack.process_incarnation!=remote.process_incarnation||
                ack.peer_certificate_sha256!=remote.peer_certificate_sha256||decode_id(ack.ready_at)?!=ready||
                decode_id(ack.recoverable_snapshot_applied)?!=backup.applied()||ack.snapshot_manifest_sha256!=manifest_sha||
                ack.immutable_archive_proof_sha256!=commitment||!completed.at_or_before(local_applied)||
                !ready.at_or_before(grant_issued_at)||ready.index>=grant_issued_at.index||!grant_issued_at.at_or_before(backup.applied())||
                retained_through<backup.required_horizon(){return Err(unavailable())}
            Ok(meta_protocol::root_genesis::RootGenesisRecoveryAck{node_id:remote.placement.node_id,storage_generation:remote.placement.storage_generation,
                process_incarnation:remote.process_incarnation.clone(),peer_certificate_sha256:remote.peer_certificate_sha256,ready_at:ready,local_applied,grant_issued_at,
                grant_sha256:hash(ack.grant_sha256)?,role_sha256:hash(ack.role_sha256)?,recoverable_snapshot_applied:backup.applied(),
                snapshot_manifest_sha256:manifest_sha,immutable_archive_proof_sha256:commitment,retained_through})
        }).await.map_err(|_|unavailable())?
    }
    pub async fn collect_scope_recovery(&self,remote:&meta_protocol::root_directory_model::ReplicaNode,membership:PersistedLogId,
        completed:PersistedLogId,backup:&meta_protocol::receipt_archive_model::backup_proof::VerifiedBackupCoverage,manifest:&[u8],
        deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->io::Result<meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck>{
        if !remote.voter||remote.placement.node_id==self.settings.local.node_id{return Err(unavailable())}
        backup.require_selected_manifest(manifest,self.settings.limits.snapshot).map_err(|_|unavailable())?;
        let commitment=backup.commitment().map_err(|_|unavailable())?;
        let end=deadline.monotonic_end();
        let mut connection=PeerConnection{settings:self.settings.clone(),target:remote.placement.node_id,membership_address:remote.peer_endpoint.clone(),channel:None};
        tokio::time::timeout_at(end,async{
            let(endpoint,mut client)=connection.client().await?;
            if endpoint.remote!=remote.placement||endpoint.remote_role!=PeerRole::Voter||endpoint.membership_log_id!=membership||endpoint.server_leaf_sha256!=remote.peer_certificate_sha256{return Err(unavailable())}
            let route=wire_route(&endpoint);
            let mut req=Request::new(wire::PeerRootRecoveryRequest{route:Some(route.clone()),completed_at:Some(encode_id(meta_raft::codec::log_to_library(completed))),backup_proof_sha256:commitment.to_vec(),canonical_snapshot_manifest:manifest.to_vec(),absolute_deadline:Some(super::anchor_service::wire_time(deadline.absolute_deadline()))});
            req.set_timeout(remaining(end)?);
            let ack=client.read_scope_recovery(req).await.map_err(|_|unavailable())?.into_inner();
            connection.require_current(&endpoint).await?;remaining(end)?;
            let reverse=wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision};
            let local_applied=meta_raft::codec::log_from_library(&crate::peer_service::id(required(ack.local_applied)?).map_err(|_|unavailable())?);
            let retained_through=super::anchor_service::time(required(ack.retained_through)?).map_err(|_|unavailable())?;
            let roster:[u8;32]=ack.complete_grant_roster_sha256.try_into().map_err(|_|unavailable())?;let count=u16::try_from(required(ack.complete_grant_roster_count)?).map_err(|_|unavailable())?;
            if ack.reversed_route!=Some(reverse)||ack.process_incarnation!=remote.process_incarnation||ack.peer_certificate_sha256!=remote.peer_certificate_sha256||ack.immutable_backup_sha256!=commitment||!completed.at_or_before(local_applied)||retained_through<backup.required_horizon()||roster==[0;32]||!(2..=64).contains(&count){return Err(unavailable())}
            Ok(meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck{node_id:remote.placement.node_id,storage_generation:remote.placement.storage_generation,process_incarnation:remote.process_incarnation.clone(),peer_certificate_sha256:remote.peer_certificate_sha256,local_applied,complete_grant_roster_sha256:roster,complete_grant_roster_count:count,immutable_backup_sha256:commitment,retained_through})
        }).await.map_err(|_|unavailable())?
    }
    pub fn new(local:GroupPlacementIdentity,resolver:R,roots:Arc<RootCertStore>,provider:Arc<CryptoProvider>,
        identity:Identity,guard:PeerFrameGuard,limits:PeerTransportLimits,connect_timeout:Duration,permits:Arc<Semaphore>)->io::Result<Self>{
        local.encode().map_err(|_|unavailable())?;
        if roots.is_empty()||connect_timeout.is_zero()||permits.is_closed()||
            limits.grpc_message_bytes>wire::canonical_codec::MAX_WIRE_BYTES{return Err(unavailable())}
        Ok(Self{settings:Arc::new(Settings{local,resolver,roots,provider,identity,guard,limits,connect_timeout,permits})})
    }
}
impl<R:PeerEndpointResolver> RaftNetworkFactory<MetaConfig> for PeerNetworkFactory<R>{
    type Network=PeerConnection<R>;
    async fn new_client(&mut self,target:u64,node:&BasicNode)->Self::Network{
        PeerConnection{settings:self.settings.clone(),target,membership_address:node.addr.clone(),channel:None}
    }
}
impl<R:PeerEndpointResolver> PeerConnection<R>{
    async fn client(&mut self)->io::Result<(PeerEndpoint,Client)>{
        let e=match self.settings.resolver.resolve(&self.settings.local,self.target).await{
            Ok(e)=>e,Err(error)=>{self.channel=None;return Err(error)}
        };
        if e.local!=self.settings.local||e.remote.cluster_incarnation!=e.local.cluster_incarnation||
            e.remote.group_id!=e.local.group_id||e.remote.node_id!=self.target||
            e.remote.node_id==e.local.node_id||e.https_uri!=self.membership_address{
            self.channel=None;return Err(unavailable())
        }
        if e.remote.encode().is_err(){self.channel=None;return Err(unavailable())}
        if let Some((cached,client))=&self.channel{
            if *cached==e{return Ok((e,client.clone()))}
        }
        // Different current identity/cert/revision => discard the whole TLS
        // connection/config (including any old resumption state).
        self.channel=None;
        let ep=Endpoint::from_shared(e.https_uri.clone()).map_err(|_|unavailable())?;
        if ep.uri().scheme_str()!=Some("https")||ep.uri().host()!=Some(e.dns_name.as_str())||
            ep.uri().path()!="/"||ep.uri().query().is_some(){return Err(unavailable())}
        let pin=PinnedPeerVerifier::new(self.settings.roots.clone(),e.server_leaf_sha256,self.settings.provider.clone())?;
        let tls=ClientTlsConfig::new().domain_name(e.dns_name.clone()).identity(self.settings.identity.clone());
        let channel=ep.connect_timeout(self.settings.connect_timeout).tls_config_with_verifier(tls,pin)
            .map_err(|_|unavailable())?.connect().await.map_err(|_|unavailable())?;
        let size=self.settings.limits.grpc_message_bytes;
        let client=Client::new(channel).max_encoding_message_size(size).max_decoding_message_size(size);
        // Enrollment may change during the TLS handshake.
        self.require_current(&e).await?;
        self.channel=Some((e.clone(),client.clone()));Ok((e,client))
    }
    async fn require_current(&mut self,expected:&PeerEndpoint)->io::Result<()>{
        if matches!(self.settings.resolver.resolve(&self.settings.local,self.target).await,Ok(ref actual) if actual==expected){return Ok(())}
        self.channel=None;Err(unavailable())
    }
    async fn vote_rpc(&mut self,req:VoteRequest<MetaConfig>,end:Instant,pre:bool)->Result<VoteResponse<MetaConfig>,RPCError<MetaConfig>>{
        let (endpoint,mut client)=self.client().await.map_err(rpc_error)?;
        if endpoint.remote_role!=PeerRole::Voter{return Err(rpc_error("vote target is not an exact current voter"))}
        let mut request=Request::new(wire::PeerVoteRequest{route:Some(wire_route(&endpoint)),vote:Some(encode_vote(req.vote)),
            last_log_id:req.last_log_id.map(encode_id),leadership_transfer_from:req.leadership_transfer_from.map(encode_vote)});
        request.set_timeout(remaining(end).map_err(rpc_error)?);
        let wire=if pre{client.pre_vote(request).await}else{client.vote(request).await}.map_err(rpc_error)?.into_inner();
        let response=VoteResponse{vote:vote(required(wire.vote).map_err(rpc_error)?).map_err(rpc_error)?,
            vote_granted:required(wire.vote_granted).map_err(rpc_error)?,last_log_id:optional_id(wire.last_log_id).map_err(rpc_error)?};
        self.settings.guard.validate_vote_response(&response).map_err(rpc_error)?;
        self.require_current(&endpoint).await.map_err(rpc_error)?;remaining(end).map_err(rpc_error)?;Ok(response)
    }
    async fn append_rpc(&mut self,rpc:AppendEntriesRequest<MetaConfig>,end:Instant)->Result<AppendResult<MetaConfig>,RPCError<MetaConfig>>{
        let (endpoint,mut client)=self.client().await.map_err(rpc_error)?;
        let limits=self.settings.limits;
        if rpc.entries.len()>limits.max_append_entries{return Err(rpc_error("peer append count"))}
        let mut entries=Vec::with_capacity(rpc.entries.len());let mut total=0usize;
        for entry in &rpc.entries{
            let bytes=encode_entry(entry,limits.entry).map_err(rpc_error)?;
            total=total.checked_add(bytes.len()).and_then(|v|v.checked_add(8)).ok_or_else(||rpc_error("peer append overflow"))?;
            if total>limits.max_append_bytes{return Err(rpc_error("peer append bytes"))}
            entries.push(wire::EncodedEntry{index:Some(entry.index()),canonical_entry:bytes});
        }
        let mut request=Request::new(wire::PeerAppendRequest{route:Some(wire_route(&endpoint)),vote:Some(encode_vote(rpc.vote)),
            previous_log_id:rpc.prev_log_id.map(encode_id),entries,leader_commit:rpc.leader_commit.map(encode_id)});
        request.set_timeout(remaining(end).map_err(rpc_error)?);let wire=client.append_entries(request).await.map_err(rpc_error)?.into_inner();
        use wire::peer_append_response::Result as W;
        let response=match required(wire.result).map_err(rpc_error)?{
            W::Accepted(a)=>Ok(optional_id(a.last_accepted).map_err(rpc_error)?),
            W::HigherVote(v)=>Err(AppendError::HigherVote(vote(v).map_err(rpc_error)?)),
            W::Conflict(c)=>{
                let log_id=id(required(c.log_id).map_err(rpc_error)?).map_err(rpc_error)?;
                let hint=if let Some(h)=c.hint{
                    if h.log_ids.len()>8{return Err(rpc_error("peer conflict hint bound"))}
                    Some(ConflictHint::new(h.log_ids.into_iter().map(id).collect::<Result<Vec<_>,_>>().map_err(rpc_error)?))
                }else{None};
                Err(AppendError::Conflict{log_id,hint})
            }
        };
        self.settings.guard.validate_append_response(&rpc,&response).map_err(rpc_error)?;
        self.require_current(&endpoint).await.map_err(rpc_error)?;remaining(end).map_err(rpc_error)?;Ok(response)
    }
    async fn snapshot_rpc(&mut self,leader:VoteOf<MetaConfig>,snapshot:SnapshotOf<MetaConfig,SnapshotData>,end:Instant)
        ->Result<SnapshotResponse<MetaConfig>,StreamingError<MetaConfig>>{
        let (endpoint,mut client)=self.client().await.map_err(stream_error)?;
        let limits=self.settings.limits;
        let permit=self.settings.permits.clone().acquire_owned().await.map_err(stream_error)?;
        let meta=snapshot.meta;
        let mut source=tokio::task::spawn_blocking(move||{let _permit=permit;
            snapshot.snapshot.prepare_transfer(limits.snapshot.max_stream_bytes,limits.max_chunk_bytes)
        }).await.map_err(stream_error)?.map_err(stream_error)?;
        let header=wire::PeerSnapshotHeader{route:Some(wire_route(&endpoint)),vote:Some(encode_vote(leader)),last_log_id:meta.last_log_id.map(encode_id),
            canonical_stored_membership:stored_from_library(&meta.last_membership).encode(limits.snapshot.membership).map_err(stream_error)?,
            canonical_snapshot_manifest:source.manifest().to_vec(),artifact_bytes:Some(source.artifact_bytes()),artifact_sha256:source.artifact_sha256().to_vec()};
        let(tx,rx)=tokio::sync::mpsc::channel(1);
        let permits=self.settings.permits.clone();
        let producer=tokio::spawn(async move{
            use wire::peer_snapshot_frame::Value;
            // Recheck the exact physical floor immediately before the
            // header leaves the original owner, not only before hashing.
            let permit=permits.clone().acquire_owned().await.map_err(|_|unavailable())?;
            source=tokio::task::spawn_blocking(move||{let _permit=permit;source.require_current()?;Ok::<_,io::Error>(source)}).await.map_err(|_|unavailable())??;
            tx.send(wire::PeerSnapshotFrame{value:Some(Value::Header(header))}).await.map_err(|_|unavailable())?;
            loop{
                let permit=permits.clone().acquire_owned().await.map_err(|_|unavailable())?;
                let (returned,chunk)=tokio::task::spawn_blocking(move||{let _permit=permit;let chunk=source.next_chunk()?;Ok::<_,io::Error>((source,chunk))})
                    .await.map_err(|_|unavailable())??;
                source=returned;
                let Some((offset,data))=chunk else{return Ok::<_,io::Error>(())};
                tx.send(wire::PeerSnapshotFrame{value:Some(Value::Chunk(wire::PeerSnapshotChunk{offset:Some(offset),data}))}).await.map_err(|_|unavailable())?;
            }
        });
        let _abort=AbortProducer(producer.abort_handle());
        let mut req=Request::new(ReceiverStream::new(rx));req.set_timeout(remaining(end).map_err(stream_error)?);
        let reply=client.install_snapshot(req).await.map_err(stream_error)?.into_inner();
        // ReceiverStream is dropped on completion/error; producer cannot
        // continue reading indefinitely, and join preserves actual outcome.
        let sent=producer.await.map_err(stream_error)?;
        sent.map_err(stream_error)?;
        let response=SnapshotResponse{vote:vote(required(reply.vote).map_err(stream_error)?).map_err(stream_error)?};
        self.settings.guard.validate_snapshot_response(&response).map_err(stream_error)?;
        self.require_current(&endpoint).await.map_err(stream_error)?;remaining(end).map_err(stream_error)?;Ok(response)
    }
}
impl<R:PeerEndpointResolver> RaftNetworkV2<MetaConfig> for PeerConnection<R>{
    type SnapshotData=SnapshotData;
    async fn append_entries(&mut self,rpc:AppendEntriesRequest<MetaConfig>,option:RPCOption)->Result<AppendResult<MetaConfig>,RPCError<MetaConfig>>{
        let end=deadline(option.hard_ttl()).map_err(rpc_error)?;tokio::time::timeout_at(end,self.append_rpc(rpc,end)).await.map_err(rpc_error)?
    }
    async fn vote(&mut self,rpc:VoteRequest<MetaConfig>,option:RPCOption)->Result<VoteResponse<MetaConfig>,RPCError<MetaConfig>>{
        let end=deadline(option.hard_ttl()).map_err(rpc_error)?;tokio::time::timeout_at(end,self.vote_rpc(rpc,end,false)).await.map_err(rpc_error)?
    }
    async fn pre_vote(&mut self,rpc:VoteRequest<MetaConfig>,option:RPCOption)->Result<VoteResponse<MetaConfig>,RPCError<MetaConfig>>{
        let end=deadline(option.hard_ttl()).map_err(rpc_error)?;tokio::time::timeout_at(end,self.vote_rpc(rpc,end,true)).await.map_err(rpc_error)?
    }
    async fn full_snapshot(&mut self,vote:VoteOf<MetaConfig>,snapshot:SnapshotOf<MetaConfig,SnapshotData>,
        cancel:impl Future<Output=ReplicationClosed>+OptionalSend+'static,option:RPCOption)->Result<SnapshotResponse<MetaConfig>,StreamingError<MetaConfig>>{
        let end=deadline(option.hard_ttl()).map_err(stream_error)?;tokio::select!{
            closed=cancel=>Err(StreamingError::Closed(closed)),
            result=tokio::time::timeout_at(end,self.snapshot_rpc(vote,snapshot,end))=>result.map_err(stream_error)?,
        }
    }
}


/// Actual root-host collector for the exact target bootstrap witness over
/// the same pinned mTLS peer service. Every response is independently
/// authenticated against the original target voter certificate/process and
/// the current pending authorization bytes, never a caller-supplied ack.
pub struct GroupBootstrapClient{identity:Identity,roots:Arc<RootCertStore>,crypto:Arc<CryptoProvider>,connect_timeout:Duration,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>}
impl GroupBootstrapClient{
 fn err(msg:&str)->io::Error{io::Error::other(msg.to_owned())}
 pub fn new(identity:Identity,roots:Arc<RootCertStore>,crypto:Arc<CryptoProvider>,connect_timeout:Duration,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>)->io::Result<Self>{
  if roots.is_empty()||connect_timeout.is_zero(){return Err(Self::err("invalid group bootstrap collector TLS admission"))}
  Ok(Self{identity,roots,crypto,connect_timeout,clock})
 }
 pub async fn collect(&self,root:&GroupPlacementIdentity,root_process:&[u8],root_membership:PersistedLogId,
  pending:&meta_protocol::group_provision_model::PendingGroupProvision,target:&meta_protocol::root_directory_model::ReplicaNode,
  deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->io::Result<meta_protocol::group_provision_model::GroupBootstrapAck>{
  use meta_protocol::group_provision_model::GroupBootstrapAck;
  let manifest=&pending.original.manifest;let descriptor=&manifest.descriptor;
  if pending.created.index==0||root_process.is_empty()||root_process.len()>128||root.cluster_incarnation!=descriptor.cluster_incarnation||
   root.group_id==descriptor.group_id||!descriptor.replica_nodes.iter().any(|n|n==target)||
   target.placement.cluster_incarnation!=descriptor.cluster_incarnation||target.placement.group_id!=descriptor.group_id||!target.voter{return Err(Self::err("pending group bootstrap collector exact target/root placement denied"))}
  let manifest_sha256=manifest.digest().map_err(|_|Self::err("pending group bootstrap manifest digest invalid"))?;
  let body_sha256=manifest.body.digest().map_err(|_|Self::err("pending group bootstrap body digest invalid"))?;
  let initial_membership_sha256=manifest.body.initial_membership_sha256;
  let authorization_sha256=pending.authorization_sha256().map_err(|_|Self::err("pending group bootstrap authorization digest invalid"))?;
  let request=wire::PeerGroupBootstrapAppliedRequest{
   cluster_incarnation:descriptor.cluster_incarnation.clone(),root_group_id:root.group_id.clone(),root_node_id:Some(root.node_id),
   root_storage_generation:Some(root.storage_generation),root_process_incarnation:root_process.to_vec(),
   target_group_id:descriptor.group_id.clone(),target_node_id:Some(target.placement.node_id),target_storage_generation:Some(target.placement.storage_generation),
   root_created:Some(encode_id(meta_raft::codec::log_to_library(pending.created))),original_manifest_sha256:manifest_sha256.to_vec(),
   bootstrap_body_sha256:body_sha256.to_vec(),initial_membership_sha256:initial_membership_sha256.to_vec(),
   absolute_deadline:Some(super::anchor_service::wire_time(deadline.absolute_deadline())),
   authorization_sha256:authorization_sha256.to_vec(),root_membership:Some(encode_id(meta_raft::codec::log_to_library(root_membership)))};
  let endpoint=Endpoint::from_shared(target.peer_endpoint.clone()).map_err(|_|Self::err("pending group bootstrap target endpoint invalid"))?;
  let uri=endpoint.uri();
  if uri.scheme_str()!=Some("https")||uri.path()!="/"||uri.query().is_some()||uri.authority().is_none_or(|a|a.as_str().contains('@')){return Err(Self::err("pending group bootstrap target endpoint must be exact HTTPS authority"))}
  let dns_name=uri.host().filter(|v|!v.is_empty()).ok_or_else(||Self::err("pending group bootstrap target host absent"))?.to_owned();
  let pin=PinnedPeerVerifier::new(self.roots.clone(),target.peer_certificate_sha256,self.crypto.clone()).map_err(|_|Self::err("pending group bootstrap target pin invalid"))?;
  let tls=ClientTlsConfig::new().domain_name(dns_name).identity(self.identity.clone());
  let end=deadline.monotonic_end();
  tokio::time::timeout_at(end,async{
   let channel=endpoint.connect_timeout(self.connect_timeout.min(deadline.remaining_monotonic())).tls_config_with_verifier(tls,pin).map_err(|_|Self::err("pending group bootstrap TLS configuration rejected"))?.connect().await.map_err(|_|Self::err("pending group bootstrap target TLS connect unavailable"))?;
   let mut client=Client::new(channel).max_encoding_message_size(4096).max_decoding_message_size(4096);
   let mut req=Request::new(request.clone());req.set_timeout(remaining(end)?);
   let out=client.read_group_bootstrap_applied(req).await.map_err(|status|Self::err(&format!("pending group bootstrap witness RPC rejected: {:?} {}",status.code(),status.message())))?.into_inner();
   if out.original.as_ref()!=Some(&request){return Err(Self::err("pending group bootstrap witness original echo differs"))}
   let decode_id=|v:Option<wire::RaftLogId>|->io::Result<PersistedLogId>{Ok(meta_raft::codec::log_from_library(&id(required(v).map_err(|_|Self::err("pending group bootstrap witness missing LogId"))?).map_err(|_|Self::err("pending group bootstrap witness invalid LogId"))?))};
   let hash=|v:Vec<u8>|->io::Result<[u8;32]>{let h:[u8;32]=v.try_into().map_err(|_|Self::err("pending group bootstrap witness hash length"))?;if h==[0;32]{return Err(Self::err("pending group bootstrap witness zero hash"))}Ok(h)};
   let initial_membership=decode_id(out.initial_membership)?;
   let committed_at=decode_id(out.bootstrap_committed)?;
   let applied=decode_id(out.local_applied)?;
   let authorization=hash(out.authorization_sha256)?;
   if out.responder_process_incarnation!=target.process_incarnation||out.responder_certificate_sha256!=target.peer_certificate_sha256||
    initial_membership!=descriptor.membership_log_id||committed_at.index==0||!initial_membership.at_or_before(committed_at)||!committed_at.at_or_before(applied)||
    authorization!=authorization_sha256{return Err(Self::err("pending group bootstrap witness responder identity, membership or authorization differs"))}
   let now=self.clock.now().map_err(|_|Self::err("pending group bootstrap witness clock invalid"))?;deadline.check(now,None).map_err(|_|Self::err("pending group bootstrap witness deadline exceeded"))?;
   Ok(GroupBootstrapAck{placement:target.placement.clone(),process_incarnation:target.process_incarnation.clone(),
    certificate_sha256:target.peer_certificate_sha256,root_created:pending.created,authorization_sha256,manifest_sha256,
    body_sha256,initial_membership,initial_membership_sha256,committed_at,applied})
  }).await.map_err(|_|Self::err("pending group bootstrap witness RPC deadline expired"))?
 }
}