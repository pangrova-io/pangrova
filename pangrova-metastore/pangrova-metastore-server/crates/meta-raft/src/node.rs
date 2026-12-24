//! Sole actual Raft construction/recovery owner. Transport is supplied by the
//! authenticated peer service; this module does not construct a fake network,
//! initialize membership, or infer group authority from a storage path.
use crate::{peer::{PeerFrameGuard,PeerAuthorizer},codec::MetaConfig,live_horizon::LiveHorizon,
    state_machine::{ApplyLimits,SnapshotData,SnapshotRuntimeLimits,StateMachine,SnapshotReceiver,SnapshotReceive,SnapshotArchiveAuthority},
    store_adapter::{CanonicalLogCodec,StartupRelation,StoreAdapter,StoreReader,StoreLimits}};
use meta_protocol::{bootstrap_model::VerifiedRootBootstrap,command_model::InstantValue,storage_model::PersistedStoredMembership,entry_model::EntryLimits,snapshot_model::SnapshotLimits,state_model::GroupPlacementIdentity};
use meta_storage::{GroupDb,GroupDirectory};
use openraft::{Config,Raft,RaftNetworkFactory,network::NetSnapshot};
use std::{io,sync::Arc,time::Duration};
use tokio::sync::Semaphore;

type ActualRaft=Raft<MetaConfig,StateMachine>;
type ActualLog=StoreAdapter<MetaConfig,CanonicalLogCodec>;
type ActualLogReader=StoreReader<MetaConfig,CanonicalLogCodec>;
#[derive(Clone,Copy)]
pub struct GroupStorageConfig{
    pub entry:EntryLimits,pub apply:ApplyLimits,pub snapshot:SnapshotLimits,pub runtime:SnapshotRuntimeLimits,
    pub log:StoreLimits,pub horizon:LiveHorizon,
}
pub struct PreparedGroup{log_read:ActualLogReader,root_readiness_pending:bool,startup:StartupRelation,raft:ActualRaft,placement:GroupPlacementIdentity,guard:PeerFrameGuard,receiver:SnapshotReceiver,limits:PeerTransportLimits,membership:meta_protocol::storage_model::PersistedStoredMembership,state:crate::state_machine::StartupStateReader}
pub struct RunningGroup{log_read:ActualLogReader,proposal_gate:Arc<tokio::sync::Mutex<()>>,initial_root:Option<PersistedStoredMembership>,raft:ActualRaft,placement:GroupPlacementIdentity,guard:PeerFrameGuard,receiver:SnapshotReceiver,limits:PeerTransportLimits,state:crate::state_machine::StartupStateReader}
/// Only exact authorized existing membership can produce a running owner.
pub struct AuthorizedExistingGroup(PreparedGroup);
pub struct PreparedRootBootstrap{prepared:PreparedGroup,verified:Arc<VerifiedRootBootstrap>,expected:PersistedStoredMembership,local_leaf:[u8;32],allow_initialize:bool}
pub struct RunningRootBootstrap{pub group:Arc<RunningGroup>,pub initializer:Option<RootInitializer>,pub genesis:RootGenesisProposer,pub ready:RootReadyProposer}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum RootBootstrapStatus{Pending,Committed(meta_protocol::storage_model::PersistedLogId)}
pub struct RootReadyProposer{group:Arc<RunningGroup>,verified:Arc<VerifiedRootBootstrap>}
pub struct RootGenesisProposer{group:Arc<RunningGroup>,verified:Arc<VerifiedRootBootstrap>,local_leaf:[u8;32]}
/// One use; only the designated exact signed node receives this handle.
pub struct RootInitializer{group:Arc<RunningGroup>,verified:Arc<VerifiedRootBootstrap>,local_leaf:[u8;32]}
pub struct PeerIngress<A>{group:Arc<RunningGroup>,authority:A,archive_authority:Arc<dyn SnapshotArchiveAuthority>}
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
        // Physical reopen/recovery uses the actual shared host permit until drain.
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
        let startup=log_read.verify_startup_state(&state_read).await?;
        match startup{
            StartupRelation::Empty|StartupRelation::LocalConsistent=>{},
            _=>return Err(io::Error::other("Raft initial recovery did not converge exact durable boundary")),
        }
        let membership=state_read.membership_for(receiver.db_for_startup()).await?;
        let root_readiness_pending=state_read.root_readiness_pending(receiver.db_for_startup()).await?;
        Ok(Self{log_read,root_readiness_pending,startup,raft,placement:placement.clone(),guard,receiver,limits,membership,state:state_read})
    }
    /// Before any existing local group can run, trusted placement authority
    /// must match exact recovered committed full membership and node roster.
    pub fn authorize_existing(self,expected:&PersistedStoredMembership)->io::Result<AuthorizedExistingGroup>{
        if self.root_readiness_pending{return Err(io::Error::other("root initial all-voter readiness pending; explicit signed recovery required"))}
        if expected.log_id.is_none()||&self.membership!=expected{return Err(io::Error::other("recovered membership differs from authorized exact placement"))}
        Ok(AuthorizedExistingGroup(self))
    }
    /// Existing root transport cannot depend on its own fresh quorum at
    /// startup. Use the same actual recovered local selected descriptor and
    /// durable full membership, actual local TLS certificate and enrollment.
    /// This is not a user/admin permission or fallback if another open fails.
    pub async fn authorize_existing_root(self,actual_leaf:[u8;32],actual_process_incarnation:&[u8])->io::Result<AuthorizedExistingGroup>{
        if self.root_readiness_pending{return Err(err("initial root all-voter readiness pending"))}
        let descriptor=self.state.current_root_descriptor(self.receiver.db_for_startup(),self.placement.clone()).await?;
        let own=descriptor.require_peer(self.placement.node_id,self.placement.storage_generation,actual_leaf).map_err(err)?;
        if own.placement!=self.placement||own.process_incarnation!=actual_process_incarnation{return Err(err("current durable root process/certificate enrollment mismatch"))}
        // Current root authority and exact local applied membership come
        // from the same actual selected state, independently of peers.
        let expected=PersistedStoredMembership{log_id:Some(descriptor.membership_log_id),
            membership:meta_protocol::storage_model::PersistedMembership{configs:descriptor.voter_configs,
                nodes:descriptor.replica_nodes.into_iter().map(|n|(n.placement.node_id,n.peer_endpoint)).collect()}};
        self.authorize_existing(&expected)
    }
    // Only sealed existing or explicit signed root bootstrap owners can run.
    fn run_owned(self,initial_root:Option<PersistedStoredMembership>)->Arc<RunningGroup>{
        self.raft.run();
        Arc::new(RunningGroup{log_read:self.log_read,proposal_gate:Arc::new(tokio::sync::Mutex::new(())),initial_root,raft:self.raft,placement:self.placement,guard:self.guard,receiver:self.receiver,limits:self.limits,state:self.state})
    }

    /// Explicit fresh root only. No existing directory is recreated; no
    /// unsigned local config roster can enter the first membership operation.
    pub async fn prepare_new_root<N,F>(directory:&GroupDirectory,placement:&GroupPlacementIdentity,settings:GroupStorageConfig,
        raft_config:Arc<Config>,network:F,permits:Arc<Semaphore>,verified:Arc<VerifiedRootBootstrap>,genesis_command:&meta_protocol::root_genesis::RootGenesisCommand,actual_leaf:[u8;32],actual_process_incarnation:&[u8],now:InstantValue)
        ->io::Result<PreparedRootBootstrap>
    where N:RaftNetworkFactory<MetaConfig>,N::Network:NetSnapshot<MetaConfig,SnapshotData=SnapshotData>,
        F:FnOnce(PeerFrameGuard,PeerTransportLimits)->io::Result<N>{
        verified.require_current(now).map_err(err)?;verified.require_process(placement,actual_leaf,actual_process_incarnation).map_err(err)?;
        if genesis_command.digest().map_err(err)?!=verified.manifest().root_genesis_sha256||
            {let body=genesis_command.body().map_err(err)?;body.group!=verified.manifest().descriptor||
                body.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||
                body.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes}{return Err(err("actual signed canonical genesis body differs"))}
        meta_state_machine::root_genesis_apply::preflight(genesis_command,settings.apply,settings.snapshot,settings.log.batch)?;
        settings.horizon.check(verified.manifest().unreleased_max_log_entries.checked_sub(1).ok_or_else(||err("zero signed root log limit"))?,0)?;
        let max=u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?).map_err(err)?.checked_add(8).ok_or_else(||err("signed root log entry bound overflow"))?;
        let known_control=4u64;
        if verified.manifest().unreleased_max_log_entries/2<known_control||
            verified.manifest().unreleased_max_log_bytes/2<max.checked_mul(known_control).ok_or_else(||err("root control reserve overflow"))?{
            return Err(err("signed root log cap cannot reserve initial membership/election/Genesis/Ready"))
        }
        let expected=verified.manifest().expected_membership(settings.entry.membership).map_err(err)?;
        let (db,state)=StateMachine::create_new_root(directory,placement,settings.log.batch,settings.entry,settings.apply,
            settings.snapshot,settings.runtime,permits.clone(),&verified,actual_leaf,actual_process_incarnation,now).await?;
        let log=ActualLog::open(db,CanonicalLogCodec::new(settings.entry),settings.log,permits).await?;
        let prepared=Self::prepare_owned(placement,raft_config,network,log,state,settings.horizon).await?;
        if prepared.startup!=StartupRelation::Empty||prepared.membership.log_id.is_some(){
            return Err(io::Error::other("fresh signed root unexpectedly initialized"))
        }
        Ok(PreparedRootBootstrap{prepared,verified,expected,local_leaf:actual_leaf,allow_initialize:true})
    }

    /// Explicit signed recovery of an originally provisioned pending root.
    /// Existing physical identity/marker and exact genesis membership must
    /// match. An unknown initializer ACK never triggers re-initialization:
    /// only a provably empty local Raft log/vote/applied owner permits it.
    pub async fn resume_pending_root<N,F>(directory:&GroupDirectory,placement:&GroupPlacementIdentity,settings:GroupStorageConfig,
        raft_config:Arc<Config>,network:F,permits:Arc<Semaphore>,verified:Arc<VerifiedRootBootstrap>,genesis_command:&meta_protocol::root_genesis::RootGenesisCommand,actual_leaf:[u8;32],actual_process_incarnation:&[u8],now:InstantValue)
        ->io::Result<PreparedRootBootstrap>
    where N:RaftNetworkFactory<MetaConfig>,N::Network:NetSnapshot<MetaConfig,SnapshotData=SnapshotData>,
        F:FnOnce(PeerFrameGuard,PeerTransportLimits)->io::Result<N>{
        use meta_protocol::root_genesis::{ROOT_GENESIS_KEY,RootGenesisCommitment};
        use meta_storage::Family;
        use sha2::{Digest,Sha256};
        use openraft::{storage::RaftLogReaderExt,entry::{RaftEntry,EntryPayload}};
        verified.require_current(now).map_err(err)?;verified.require_process(placement,actual_leaf,actual_process_incarnation).map_err(err)?;
        if genesis_command.digest().map_err(err)?!=verified.manifest().root_genesis_sha256||
            {let body=genesis_command.body().map_err(err)?;body.group!=verified.manifest().descriptor||
                body.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||
                body.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes}{return Err(err("actual signed canonical genesis body differs"))}
        meta_state_machine::root_genesis_apply::preflight(genesis_command,settings.apply,settings.snapshot,settings.log.batch)?;
        settings.horizon.check(verified.manifest().unreleased_max_log_entries.checked_sub(1).ok_or_else(||err("zero signed root log limit"))?,0)?;
        let max=u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?).map_err(err)?.checked_add(8).ok_or_else(||err("signed root log entry bound overflow"))?;
        let known_control=4u64;
        if verified.manifest().unreleased_max_log_entries/2<known_control||
            verified.manifest().unreleased_max_log_bytes/2<max.checked_mul(known_control).ok_or_else(||err("root control reserve overflow"))?{
            return Err(err("signed root log cap cannot reserve initial membership/election/Genesis/Ready"))
        }
        let expected=verified.manifest().expected_membership(settings.entry.membership).map_err(err)?;
        let membership_sha256:[u8;32]=Sha256::digest(expected.encode(settings.entry.membership).map_err(err)?).into();
        let id=crate::state_machine::physical_identity(placement)?;let owned=directory.clone();let batch=settings.log.batch;
        let permit=permits.clone().acquire_owned().await.map_err(err)?;
        let db=tokio::task::spawn_blocking(move||{
            let _permit=permit;
            let db=GroupDb::open_existing(&owned,&id,batch).map_err(err)?;
            let raw=db.read(Family::HardState,ROOT_GENESIS_KEY).map_err(err)?
                .ok_or_else(||io::Error::other("original pending root marker absent"))?;
            let marker=RootGenesisCommitment::decode(&raw).map_err(err)?;
            Ok::<_,io::Error>((db,marker))
        }).await.map_err(err)??;
        let (db,marker)=db;
        if marker.ready.is_some()||marker.signed_manifest_sha256!=verified.body_sha256()||
            marker.root_genesis_sha256!=verified.manifest().root_genesis_sha256||marker.initial_membership_sha256!=membership_sha256||marker.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||marker.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes{
            return Err(io::Error::other("existing root is not exact original unreleased genesis"))
        }
        let state=StateMachine::claim(db.clone(),batch,settings.entry,settings.apply,settings.snapshot,
            settings.runtime,permits.clone(),placement).await?;
        let mut log=ActualLog::open(db,CanonicalLogCodec::new(settings.entry),settings.log,permits).await?;
        // If a pending root already has an un-applied retained genesis entry,
        // it must be the exact signed first membership, not another roster.
        if let Some(first)=log.try_get_log_entry(0).await.map_err(err)?{
            let EntryPayload::Membership(m)=&first.payload else{return Err(io::Error::other("pending root retained genesis is not membership"))};
            let actual=crate::codec::stored_from_library(&openraft::type_config::alias::StoredMembershipOf::<MetaConfig>::new(Some(first.log_id()),m.clone()));
            if actual!=expected{return Err(io::Error::other("pending root retained genesis membership differs"))}
        }
        let prepared=Self::prepare_owned(placement,raft_config,network,log,state,settings.horizon).await?;
        if prepared.membership.log_id.is_some()&&prepared.membership!=expected{
            return Err(io::Error::other("pending root recovered membership differs"))
        }
        let allow_initialize=prepared.startup==StartupRelation::Empty&&prepared.membership.log_id.is_none();
        Ok(PreparedRootBootstrap{prepared,verified,expected,local_leaf:actual_leaf,allow_initialize})
    }

}
impl AuthorizedExistingGroup{
    pub fn run(self)->Arc<RunningGroup>{self.0.run_owned(None)}
}
impl PreparedRootBootstrap{
    /// Starts the same exact peer-only group. Only the designated initializer
    /// receives the one-use command handle; other voters wait for replication.
    pub fn run(self)->RunningRootBootstrap{
        let designated=self.allow_initialize&&self.prepared.placement.node_id==self.verified.manifest().initializer_node_id;
        let group=self.prepared.run_owned(Some(self.expected));
        let initializer=designated.then(||RootInitializer{group:group.clone(),verified:self.verified.clone(),local_leaf:self.local_leaf});
        let genesis=RootGenesisProposer{group:group.clone(),verified:self.verified.clone(),local_leaf:self.local_leaf};
        let ready=RootReadyProposer{group:group.clone(),verified:self.verified};
        RunningRootBootstrap{group,initializer,genesis,ready}
    }
}
impl RootInitializer{
    /// Actual OpenRaft initializer. Unknown completion is never retried by
    /// this consuming handle, and ordinary reopen never calls initialize.
    pub async fn initialize(self,now:InstantValue)->io::Result<()>{
        self.verified.require_current(now).map_err(err)?;
        self.verified.require_local(self.group.placement(),self.local_leaf).map_err(err)?;
        if self.group.bootstrap_marker_status(&self.verified).await?!=RootBootstrapStatus::Pending{return Err(io::Error::other("root genesis is no longer pending"))}
        if self.group.placement.node_id!=self.verified.manifest().initializer_node_id{return Err(io::Error::other("not exact signed designated root initializer"))}
        let members=self.verified.manifest().descriptor.replica_nodes.iter().map(|node|
            (node.placement.node_id,openraft::impls::BasicNode{addr:node.peer_endpoint.clone()})).collect::<std::collections::BTreeMap<_,_>>();
        self.group.raft.initialize(members).await.map_err(err)
    }
}
impl RootGenesisProposer{
    /// Actual committed RootGenesis proposal, not an out-of-band seed.
    /// The same signed canonical digest and exact original initial membership
    /// are checked before proposal and independently by deterministic apply.
    /// This handle is consumed even on an unknown reply; resolve via marker.
    pub async fn commit(self,command:meta_protocol::root_genesis::RootGenesisCommand,now:InstantValue)
        ->io::Result<meta_protocol::command_model::TypedResponse>{
        self.verified.require_current(now).map_err(err)?;
        self.verified.require_local(self.group.placement(),self.local_leaf).map_err(err)?;
        if command.digest().map_err(err)?!=self.verified.manifest().root_genesis_sha256||
            command.body().map_err(err)?.group!=self.verified.manifest().descriptor{
            return Err(io::Error::other("canonical root genesis differs from signed enrollment"))
        }
        if self.group.bootstrap_marker_status(&self.verified).await?!=RootBootstrapStatus::Pending{
            return Err(io::Error::other("root genesis already consumed; inspect original durable marker"))
        }
        let expected=self.group.initial_root.as_ref().ok_or_else(||io::Error::other("missing initial root membership witness"))?;
        self.group.require_current_membership(expected).await?;
        self.group.submit_root_command(meta_protocol::command_model::TypedCommand::RootGenesis(command)).await
    }
}
impl RootReadyProposer{
    /// Only the trusted initial root host can submit the internal all-voter
    /// Ready proof. The exact original marker, current full descriptor,
    /// actual local applied frontier and all expected voter identities are
    /// compared again before the independent deterministic commit.
    pub async fn declare_ready(self,proof:meta_protocol::root_genesis::RootGenesisReadyProof)->io::Result<meta_protocol::command_model::TypedResponse>{
        let marker=self.group.state.root_genesis_marker(self.group.receiver.db_for_startup()).await?;
        if marker.ready.is_some()||marker.signed_manifest_sha256!=self.verified.body_sha256()||
            marker.root_genesis_sha256!=self.verified.manifest().root_genesis_sha256{return Err(err("original root readiness commitment changed or consumed"))}
        let id=marker.committed_at.ok_or_else(||err("root genesis not committed"))?;
        let ack=self.group.root_genesis_local_ack(marker.signed_manifest_sha256,marker.root_genesis_sha256,marker.initial_membership_sha256,id).await?;
        proof.require(&marker,&self.verified.manifest().descriptor,ack.local_applied).map_err(err)?;
        let command=meta_protocol::root_genesis::RootGenesisReadyCommand::from_proof(&proof).map_err(err)?;
        self.group.submit_root_command(meta_protocol::command_model::TypedCommand::RootGenesisReady(command)).await
    }
}
impl RunningGroup{
    /// Actual single root leader proposal owner. No caller can select a
    /// reserved admission flag: only exact internal typed bootstrap
    /// commands qualify here. Future real recovery role/grant proposals
    /// must use this same port with their independently verified scope.
    pub(crate) async fn submit_root_command(&self,command:meta_protocol::command_model::TypedCommand)
        ->io::Result<meta_protocol::command_model::TypedResponse>{
        use meta_protocol::command_model::TypedCommand;
        let reserved=matches!(&command,TypedCommand::RootGenesis(_)|TypedCommand::RootGenesisReady(_));
        let gate=self.proposal_gate.clone().lock_owned().await;
        let reader=self.log_read.clone();let raft=self.raft.clone();let max=self.limits.entry.max_encoded_entry_bytes().map_err(err)?;
        // A canceled RPC cannot drop the reservation while a submitted
        // Raft command is still in flight. Actual unknown outcome is
        // resolved only from the original committed marker/receipt.
        tokio::spawn(async move{
            let _gate=gate;
            reader.require_no_unresolved_root_control(&command).await?;
            if let Some(used)=reader.unreleased_root_capacity().await?{
                crate::store_adapter::retention::require_proposal(used,max,reserved)?;
            }
            let reply=raft.client_write(command).await.map_err(err)?;
            Ok(reply.data)
        }).await.map_err(err)?
    }
    /// Current locally durable root membership for consensus transport only.
    pub async fn local_root_peer_descriptor(&self)->io::Result<meta_protocol::root_directory_model::GroupDescriptor>{
        crate::state_machine::local_root_peer_descriptor(&self.raft).await
    }
    /// Actual fresh root directory barrier for non-root consensus routing.
    pub async fn read_directory_group(&self,group:Vec<u8>,deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<meta_protocol::root_directory_model::GroupDescriptor,crate::state_machine::ReadFailure>{
        crate::state_machine::read_directory_group(&self.raft,group,deadline,clock).await
    }

    pub fn placement(&self)->&GroupPlacementIdentity{&self.placement}
    pub async fn root_genesis_local_ack(&self,signed:[u8;32],genesis:[u8;32],membership:[u8;32],id:meta_protocol::storage_model::PersistedLogId)
        ->io::Result<meta_protocol::root_genesis::RootGenesisAppliedAck>{
        crate::state_machine::local_root_genesis_ack(&self.raft,&self.placement,signed,genesis,membership,id).await
    }

    /// Exact same local durable cell determines the one-way transition
    /// from signed initial peer enrollment to committed directory authority.
    /// No signed fallback is permitted after consumption or on corruption.
    pub async fn bootstrap_marker_status(&self,verified:&VerifiedRootBootstrap)->io::Result<RootBootstrapStatus>{
        use sha2::{Digest,Sha256};
        let expected=self.initial_root.as_ref().ok_or_else(||io::Error::other("not an explicit signed root startup owner"))?;
        let membership_sha256:[u8;32]=Sha256::digest(expected.encode(self.limits.entry.membership).map_err(err)?).into();
        let marker=self.state.root_genesis_marker(self.receiver.db_for_startup()).await?;
        if marker.signed_manifest_sha256!=verified.body_sha256()||marker.root_genesis_sha256!=verified.manifest().root_genesis_sha256||
            marker.initial_membership_sha256!=membership_sha256||marker.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||marker.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes{return Err(io::Error::other("actual root genesis marker differs from exact original signed enrollment"))}
        Ok(match marker.committed_at{None=>RootBootstrapStatus::Pending,Some(id)=>RootBootstrapStatus::Committed(id)})
    }
    fn require_initial_append(&self,request:&openraft::raft::AppendEntriesRequest<MetaConfig>)->io::Result<()>{
        use openraft::entry::{RaftEntry,EntryPayload};
        let Some(expected)=&self.initial_root else{return Ok(())};
        if request.prev_log_id.is_some(){return Ok(())}
        let Some(first)=request.entries.first() else{return Ok(())};
        let EntryPayload::Membership(membership)=&first.payload else{return Err(io::Error::other("signed root first entry must be exact initial membership"))};
        let actual=crate::codec::stored_from_library(&openraft::type_config::alias::StoredMembershipOf::<MetaConfig>::new(Some(first.log_id()),membership.clone()));
        if &actual!=expected{return Err(io::Error::other("signed root initial membership differs"))}
        Ok(())
    }
    /// Pending initial membership is observed from the actual selected state,
    /// not the proposed initial roster. Any other applied membership denies.
    /// A local leadership observation is admission guidance only; the
    /// actual client_write still decides and no stale leader grants success.
    pub async fn is_local_leader(&self)->bool{self.raft.current_leader().await==Some(self.placement.node_id)}
    pub async fn root_genesis_initial_membership_hash(&self,verified:&VerifiedRootBootstrap)->io::Result<[u8;32]>{
        self.bootstrap_marker_status(verified).await?;
        Ok(self.state.root_genesis_marker(self.receiver.db_for_startup()).await?.initial_membership_sha256)
    }
    pub async fn root_genesis_ready(&self,verified:&VerifiedRootBootstrap)->io::Result<bool>{
        self.bootstrap_marker_status(verified).await?;
        Ok(!self.state.root_readiness_pending(self.receiver.db_for_startup()).await?)
    }
    pub async fn initial_membership_applied(&self)->io::Result<bool>{
        let expected=self.initial_root.as_ref().ok_or_else(||io::Error::other("not signed initial root owner"))?;
        let current=self.state.membership_for(self.receiver.db_for_startup()).await?;
        if current.log_id.is_none(){return Ok(false)}
        if &current!=expected{return Err(io::Error::other("actual initial root membership differs from signature"))}
        Ok(true)
    }
    /// Exact actual applied committed membership at the same local state
    /// owner. Caller must first obtain the current authorized directory
    /// membership; an ordinary startup/readiness flag is not that authority.
    pub async fn require_current_membership(&self,expected:&meta_protocol::storage_model::PersistedStoredMembership)->io::Result<()>{
        let actual=self.state.membership_for(self.receiver.db_for_startup()).await?;
        if expected.log_id.is_none()||&actual!=expected{return Err(io::Error::other("actual current committed membership differs from authority"))}
        Ok(())
    }
    /// Exact internal actor read, not a detached grant; service uses actual TLS.
    pub async fn read_current_execution_anchor(&self,root:&RunningGroup,registry:&RunningGroup,request:crate::state_machine::ReadRequest,certificate_sha256:[u8;32],clock:Arc<dyn crate::state_machine::TrustedReadClock>)->crate::state_machine::ReadOutcome{
        crate::state_machine::read_authorized_current_anchor(&root.raft,&registry.raft,&self.raft,request,certificate_sha256,clock).await
    }

    /// Actual service binds the one authenticated peer authority at assembly,
    /// not on each RPC, and receives only the peer methods, not raw Raft.
    pub fn bind_peer_authority<A:PeerAuthorizer>(self:&Arc<Self>,authority:A,archive_authority:Arc<dyn SnapshotArchiveAuthority>)->PeerIngress<A>{
        PeerIngress{group:self.clone(),authority,archive_authority}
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
    /// The peer transport may request only the original root applied
    /// witness. Actual caller authority must be current before and after
    /// selected durable read; this cannot grant user permissions.
    pub async fn root_genesis_applied(&self,context:&A::Context,
        signed:[u8;32],genesis:[u8;32],membership:[u8;32],id:meta_protocol::storage_model::PersistedLogId)
        ->io::Result<(meta_protocol::root_genesis::RootGenesisAppliedAck,meta_protocol::storage_model::PersistedLogId)>{
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        if peer.role!=crate::peer::PeerRole::Voter||peer.membership_log_id.index!=0{return Err(io::Error::other("original root voter authority required"))}
        let ack=crate::state_machine::local_root_genesis_ack(&self.group.raft,&self.group.placement,signed,genesis,membership,id).await?;
        if self.authority.authorize(context,&self.group.placement).await?!=peer{return Err(io::Error::other("root voter authority changed during applied witness"))}
        Ok((ack,peer.membership_log_id))
    }
    pub async fn append(&self,context:&A::Context,request:openraft::raft::AppendEntriesRequest<MetaConfig>)
        ->io::Result<openraft::raft::AppendResult<MetaConfig>>{
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        self.group.guard.append(&self.group.placement,&peer,&request)?;
        self.group.require_initial_append(&request)?;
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
        self.group.state.require_snapshot_ingress(self.group.receiver.db_for_startup()).await?;
        let inner=self.group.receiver.begin(&meta,manifest,bytes,sha).await?;
        Ok(PeerSnapshotReceive{inner,vote,meta,peer})
    }
    pub async fn finish_snapshot(&self,context:&A::Context,receive:PeerSnapshotReceive)
        ->io::Result<openraft::raft::SnapshotResponse<MetaConfig>>{
        if !self.group.receiver.same_owner(receive.inner.receiver()){return Err(io::Error::other("snapshot stream belongs to another physical receiver"))}
        let peer=self.authority.authorize(context,&self.group.placement).await?;
        if peer!=receive.peer{return Err(io::Error::other("snapshot source authority changed during transfer"))}
        self.group.guard.snapshot(&self.group.placement,&peer,&receive.vote,&receive.meta)?;
        let data=receive.inner.finish(self.group.placement.clone(),peer.clone(),self.archive_authority.clone()).await?;
        // Revalidate actual current authority after disk verification as well.
        if self.authority.authorize(context,&self.group.placement).await?!=peer{return Err(io::Error::other("snapshot source authority changed after verification"))}
        self.group.raft.install_full_snapshot(receive.vote,openraft::type_config::alias::SnapshotOf::<MetaConfig,SnapshotData>{meta:receive.meta,snapshot:data}).await.map_err(err)
    }
    pub async fn wait_for_recovery(&self,timeout:Duration)->io::Result<()>{self.group.wait_for_recovery(timeout).await}
    pub async fn shutdown(&self)->io::Result<()>{self.group.shutdown().await}
    #[cfg(test)] pub(crate) fn qualification_raft(&self)->ActualRaft{self.group.qualification_raft()}
}
