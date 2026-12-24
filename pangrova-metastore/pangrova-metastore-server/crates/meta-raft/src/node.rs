//! Sole actual Raft construction/recovery owner. Transport is supplied by the
//! authenticated peer service; this module does not construct a fake network,
//! initialize membership, or infer group authority from a storage path.
use crate::{peer::{PeerFrameGuard,PeerAuthorizer},codec::MetaConfig,live_horizon::LiveHorizon,
    state_machine::{ApplyLimits,SnapshotData,SnapshotRuntimeLimits,StateMachine,SnapshotReceiver,SnapshotReceive},
    store_adapter::{CanonicalLogCodec,StartupRelation,StoreAdapter,StoreLimits}};
use meta_protocol::{entry_model::EntryLimits,snapshot_model::SnapshotLimits,state_model::GroupPlacementIdentity};
use meta_storage::{GroupDb,GroupDirectory};
use openraft::{Config,Raft,RaftNetworkFactory,network::NetSnapshot};
use std::{io,sync::Arc,time::Duration};
use tokio::sync::Semaphore;

type ActualRaft=Raft<MetaConfig,StateMachine>;
type ActualLog=StoreAdapter<MetaConfig,CanonicalLogCodec>;
#[derive(Clone,Copy)]
pub struct GroupStorageConfig{
    pub entry:EntryLimits,pub apply:ApplyLimits,pub snapshot:SnapshotLimits,pub runtime:SnapshotRuntimeLimits,
    pub log:StoreLimits,pub horizon:LiveHorizon,
}
pub struct PreparedGroup{raft:ActualRaft,placement:GroupPlacementIdentity,guard:PeerFrameGuard,receiver:SnapshotReceiver,limits:PeerTransportLimits,membership:meta_protocol::storage_model::PersistedStoredMembership,state:crate::state_machine::StartupStateReader}
pub struct RunningGroup{raft:ActualRaft,placement:GroupPlacementIdentity,guard:PeerFrameGuard,receiver:SnapshotReceiver,limits:PeerTransportLimits,state:crate::state_machine::StartupStateReader}
pub struct PeerIngress<A>{group:Arc<RunningGroup>,authority:A}
#[derive(Clone,Copy)]
pub struct PeerTransportLimits{
    pub entry:EntryLimits,pub snapshot:SnapshotLimits,pub max_append_entries:usize,
    pub max_append_bytes:usize,pub max_chunk_bytes:usize,pub grpc_message_bytes:usize,
}

/// One validated, bounded private snapshot stream for the exact receiver.
pub struct PeerSnapshotReceive{
    inner:SnapshotReceive,vote:openraft::type_config::alias::VoteOf<MetaConfig>,
    meta:openraft::type_config::alias::SnapshotMetaOf<MetaConfig>,peer:crate::peer::VerifiedPeer,
}
impl PeerSnapshotReceive{
    pub async fn write_chunk(mut self,offset:u64,bytes:Vec<u8>)->io::Result<Self>{
        self.inner=self.inner.chunk(offset,bytes).await?;Ok(self)
    }
}
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

impl PreparedGroup{
    /// Open only the trusted persisted placement; never create missing/empty
    /// DB as repair. The caller supplies the authoritative operator placement.
    pub async fn open_existing<N,F>(directory:&GroupDirectory,placement:&GroupPlacementIdentity,settings:GroupStorageConfig,
        raft_config:Arc<Config>,network:F,permits:Arc<Semaphore>)->io::Result<Self>
    where N:RaftNetworkFactory<MetaConfig>,N::Network:NetSnapshot<MetaConfig,SnapshotData=SnapshotData>,
        F:FnOnce(PeerFrameGuard,PeerTransportLimits)->io::Result<N>{
        let id=crate::state_machine::physical_identity(placement)?;
        // Physical reopen/recovery may block; charge the actual shared host
        // permit until completion even if the async startup caller cancels.
        let owned_dir=directory.clone();let batch=settings.log.batch;
        let permit=permits.clone().acquire_owned().await.map_err(err)?;
        let db=tokio::task::spawn_blocking(move||{let _permit=permit;GroupDb::open_existing(&owned_dir,&id,batch).map_err(err)})
            .await.map_err(err)??;
        let state=StateMachine::claim(db.clone(),settings.log.batch,settings.entry,settings.apply,settings.snapshot,
            settings.runtime,permits.clone(),placement).await?;
        let log=ActualLog::open(db,CanonicalLogCodec::new(settings.entry),settings.log,permits).await?;
        Self::prepare_owned(placement,raft_config,network,log,state,settings.horizon).await
    }
    // Both unshared sole owners are consumed. Explicit creation/bootstrap
    // by the trusted directory owner must not be confused with existing open.
    pub(crate) async fn prepare_owned<N,F>(placement:&GroupPlacementIdentity,config:Arc<Config>,network:F,
        mut log:ActualLog,state:StateMachine,horizon:LiveHorizon)->io::Result<Self>
    where N:RaftNetworkFactory<MetaConfig>,N::Network:NetSnapshot<MetaConfig,SnapshotData=SnapshotData>,
        F:FnOnce(PeerFrameGuard,PeerTransportLimits)->io::Result<N>{
        let guard=log.peer_guard(horizon,&config)?;
        let receiver=state.snapshot_receiver(config.snapshot_max_chunk_size).await?;
        let limits=PeerTransportLimits::from_owners(guard,&receiver)?;
        // Exactly the same validated physical constraints drive the outbound
        // factory and inbound service. No second independently supplied spec.
        let network=network(guard,limits)?;
        log.verify_placement(placement).await?;
        log.verify_startup_state(&state).await?;
        log.arm_live(&state,horizon).await?;
        let log_read=log.startup_reader();let state_read=state.startup_reader();
        // Actual upstream recovers once here but starts no election/task.
        let raft=Raft::build(placement.node_id,config,network,log,state).await.map_err(err)?;
        match log_read.verify_startup_state(&state_read).await?{
            StartupRelation::Empty|StartupRelation::LocalConsistent=>{},
            _=>return Err(io::Error::other("Raft initial recovery did not converge exact durable boundary")),
        }
        let membership=state_read.membership_for(receiver.db_for_startup()).await?;
        Ok(Self{raft,placement:placement.clone(),guard,receiver,limits,membership,state:state_read})
    }
    /// Before any existing local group can run, trusted placement authority
    /// must match exact recovered committed full membership and node roster.
    pub fn require_membership(&self,expected:&meta_protocol::storage_model::PersistedStoredMembership)->io::Result<()>{
        if expected.log_id.is_none()||&self.membership!=expected{return Err(io::Error::other("recovered membership differs from authorized exact placement"))}
        Ok(())
    }
    /// Start the recovered group. This is not serving readiness or authority.
    pub fn run(self)->Arc<RunningGroup>{self.raft.run();Arc::new(RunningGroup{raft:self.raft,placement:self.placement,guard:self.guard,receiver:self.receiver,limits:self.limits,state:self.state})}
}
impl RunningGroup{
    pub fn placement(&self)->&GroupPlacementIdentity{&self.placement}
    /// Exact actual applied committed membership at the same local state
    /// owner. Caller must first obtain the current authorized directory
    /// membership; an ordinary startup/readiness flag is not that authority.
    pub async fn require_current_membership(&self,expected:&meta_protocol::storage_model::PersistedStoredMembership)->io::Result<()>{
        let actual=self.state.membership_for(self.receiver.db_for_startup()).await?;
        if expected.log_id.is_none()||&actual!=expected{return Err(io::Error::other("actual current committed membership differs from authority"))}
        Ok(())
    }
    /// Actual service binds the one authenticated peer authority at assembly,
    /// not on each RPC, and receives only the peer methods, not raw Raft.
    pub fn bind_peer_authority<A:PeerAuthorizer>(self:&Arc<Self>,authority:A)->PeerIngress<A>{
        PeerIngress{group:self.clone(),authority}
    }
    /// Actual cluster recovery, bounded; callers must still establish
    /// request-time authorized leader ReadIndex before returning data.
    pub async fn wait_for_recovery(&self,timeout:Duration)->io::Result<()>{
        if timeout.is_zero(){return Err(io::Error::other("finite positive recovery timeout required"))}
        self.raft.wait_for_recovery(Some(timeout)).await.map_err(err)?;
        Ok(())
    }
    pub async fn shutdown(&self)->io::Result<()>{self.raft.shutdown().await.map_err(err)}
    // Tests exercise actual same factory using the existing three-replica
    // in-process peer fixture. No production peer/client raw-handle exposure.
    #[cfg(test)] pub(crate) fn qualification_raft(&self)->ActualRaft{self.raft.clone()}
}

impl PeerTransportLimits{
    fn from_owners(guard:PeerFrameGuard,receiver:&SnapshotReceiver)->io::Result<Self>{
        let(entry,max_append_entries,max_append_bytes)=guard.transport_bounds();
        let(snapshot,max_chunk)=receiver.transport_bounds();
        let max_chunk_bytes=usize::try_from(max_chunk).map_err(err)?;
        // Canonical entry payload budget plus bounded protobuf framing/route.
        let append_wire=max_append_entries.checked_mul(32).and_then(|n|n.checked_add(max_append_bytes))
            .and_then(|n|n.checked_add(1024)).ok_or_else(||io::Error::other("peer append message bound overflow"))?;
        let manifest_bytes=meta_protocol::storage_model::max_encoded_envelope_bytes(snapshot.max_manifest_bytes).map_err(err)?;
        let member_bytes=meta_protocol::storage_model::max_encoded_envelope_bytes(snapshot.membership.max_payload_bytes).map_err(err)?;
        let snapshot_wire=manifest_bytes.checked_add(member_bytes)
            .and_then(|n|n.checked_add(1024)).ok_or_else(||io::Error::other("peer snapshot header bound overflow"))?;
        let chunk_wire=max_chunk_bytes.checked_add(32).ok_or_else(||io::Error::other("peer chunk wire bound overflow"))?;
        Ok(PeerTransportLimits{entry,snapshot,max_append_entries,max_append_bytes,max_chunk_bytes,
            grpc_message_bytes:append_wire.max(snapshot_wire).max(chunk_wire)})
    }
}

impl<A:PeerAuthorizer> PeerIngress<A>{
    pub fn transport_limits(&self)->io::Result<PeerTransportLimits>{Ok(self.group.limits)}
    pub async fn append(&self,context:&A::Context,request:openraft::raft::AppendEntriesRequest<MetaConfig>)
        ->io::Result<openraft::raft::AppendResult<MetaConfig>>{
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        self.group.guard.append(&self.group.placement,&peer,&request)?;
        self.group.raft.append_entries(request).await.map_err(err)
    }
    pub async fn vote(&self,context:&A::Context,request:openraft::raft::VoteRequest<MetaConfig>)
        ->io::Result<openraft::raft::VoteResponse<MetaConfig>>{
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        self.group.guard.vote(&self.group.placement,&peer,&request)?;
        self.group.raft.vote(request).await.map_err(err)
    }
    pub async fn pre_vote(&self,context:&A::Context,request:openraft::raft::VoteRequest<MetaConfig>)
        ->io::Result<openraft::raft::VoteResponse<MetaConfig>>{
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        self.group.guard.vote(&self.group.placement,&peer,&request)?;
        self.group.raft.pre_vote(request).await.map_err(err)
    }
    /// Authorize exact header before any network staging allocation. The
    /// service must bound gRPC message sizes and absolute stream deadline.
    pub async fn begin_snapshot(&self,context:&A::Context,vote:openraft::type_config::alias::VoteOf<MetaConfig>,
        meta:openraft::type_config::alias::SnapshotMetaOf<MetaConfig>,manifest:Vec<u8>,bytes:u64,sha:[u8;32])
        ->io::Result<PeerSnapshotReceive>{
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        self.group.guard.snapshot(&self.group.placement,&peer,&vote,&meta)?;
        let inner=self.group.receiver.begin(&meta,manifest,bytes,sha).await?;
        Ok(PeerSnapshotReceive{inner,vote,meta,peer})
    }
    pub async fn finish_snapshot(&self,context:&A::Context,receive:PeerSnapshotReceive)
        ->io::Result<openraft::raft::SnapshotResponse<MetaConfig>>{
        if !self.group.receiver.same_owner(receive.inner.receiver()){return Err(io::Error::other("snapshot stream belongs to another physical receiver"))}
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        if peer!=receive.peer{return Err(io::Error::other("snapshot source authority changed during transfer"))}
        self.group.guard.snapshot(&self.group.placement,&peer,&receive.vote,&receive.meta)?;
        let data=receive.inner.finish().await?;
        // Revalidate actual current authority after disk verification as well.
        if self.authority.authorize(context,&self.group.placement).await?!=peer{return Err(io::Error::other("snapshot source authority changed after verification"))}
        self.group.raft.install_full_snapshot(receive.vote,openraft::type_config::alias::SnapshotOf::<MetaConfig,SnapshotData>{meta:receive.meta,snapshot:data}).await.map_err(err)
    }
    pub async fn wait_for_recovery(&self,timeout:Duration)->io::Result<()>{self.group.wait_for_recovery(timeout).await}
    pub async fn shutdown(&self)->io::Result<()>{self.group.shutdown().await}
    #[cfg(test)] pub(crate) fn qualification_raft(&self)->ActualRaft{self.group.qualification_raft()}
}
