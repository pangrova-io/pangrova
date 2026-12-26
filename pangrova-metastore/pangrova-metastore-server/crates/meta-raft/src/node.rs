//! Sole actual Raft construction/recovery owner. Transport is supplied by the
//! authenticated peer service; this module does not construct a fake network,
//! initialize membership, or infer group authority from a storage path.
pub use crate::recovery_floor_guard::GroupRecoveryRuntime;
#[cfg(feature = "recovery-test-ledger")]
#[doc(hidden)]
pub mod recovery_observation;
mod metrics;
mod target_bootstrap;
pub use target_bootstrap::{PreparedTargetBootstrap,RunningTargetBootstrap,TargetInitializer,TargetBootstrapProposer};
use crate::{ActualRaft,peer::{PeerFrameGuard,PeerAuthorizer},codec::MetaConfig,live_horizon::LiveHorizon,
    state_machine::{ApplyLimits,SnapshotData,SnapshotRuntimeLimits,StateMachine,SnapshotReceiver,SnapshotReceive,PeerArchiveAuthority},
    store_adapter::{CanonicalLogCodec,StartupRelation,StoreAdapter,StoreReader,StoreLimits}};
use meta_protocol::{bootstrap_model::VerifiedRootBootstrap,command_model::InstantValue,storage_model::PersistedStoredMembership,entry_model::EntryLimits,snapshot_model::SnapshotLimits,state_model::GroupPlacementIdentity};
use meta_storage::{GroupDb,GroupDirectory};
use openraft::{Config,Raft,RaftNetworkFactory,network::NetSnapshot};
use std::{io,sync::Arc,time::Duration};
use tokio::sync::Semaphore;

type ActualLog=StoreAdapter<MetaConfig,CanonicalLogCodec>;
type ActualLogReader=StoreReader<MetaConfig,CanonicalLogCodec>;
#[derive(Clone,Copy)]
pub struct GroupStorageConfig{
    pub entry:EntryLimits,pub apply:ApplyLimits,pub snapshot:SnapshotLimits,pub runtime:SnapshotRuntimeLimits,
    pub log:StoreLimits,pub horizon:LiveHorizon,
}
pub struct PreparedGroup {
    activity: Arc<metrics::Activity>,
    target_marker: Option<meta_protocol::group_provision_model::GroupBootstrapMarker>,
    log_read: ActualLogReader,
    root_readiness_pending: bool,
    startup: StartupRelation,
    raft: ActualRaft,
    placement: GroupPlacementIdentity,
    guard: PeerFrameGuard,
    receiver: SnapshotReceiver,
    limits: PeerTransportLimits,
    membership: meta_protocol::storage_model::PersistedStoredMembership,
    state: crate::state_machine::StartupStateReader,
}
pub struct RunningGroup {
    activity: Arc<metrics::Activity>,
    log_read: ActualLogReader,
    proposal_gate: Arc<tokio::sync::Mutex<()>>,
    initial_root: Option<PersistedStoredMembership>,
    initial_target: Option<PersistedStoredMembership>,
    raft: ActualRaft,
    placement: GroupPlacementIdentity,
    guard: PeerFrameGuard,
    receiver: SnapshotReceiver,
    limits: PeerTransportLimits,
    state: crate::state_machine::StartupStateReader,
}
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
pub struct PeerIngress<A>{group:Arc<RunningGroup>,authority:A,archive_authority:Arc<dyn PeerArchiveAuthority>}
#[derive(Clone,Copy)]
pub struct PeerTransportLimits{
    pub entry:EntryLimits,pub snapshot:SnapshotLimits,pub max_append_entries:usize,
    pub max_append_bytes:usize,pub max_chunk_bytes:usize,pub grpc_message_bytes:usize,
}

/// One validated, bounded private snapshot stream for the exact receiver.
pub struct PeerSnapshotReceive{
    inner:SnapshotReceive,vote:openraft::type_config::alias::VoteOf<MetaConfig>,
    meta:openraft::type_config::alias::SnapshotMetaOf<MetaConfig>,peer:crate::peer::VerifiedPeer,
    deadline:crate::state_machine::read_deadline::SnapshotStreamDeadline,
}
impl PeerSnapshotReceive{
    pub async fn write_chunk(mut self,offset:u64,bytes:Vec<u8>)->io::Result<Self>{
        self.inner=self.inner.chunk(offset,bytes,&mut self.deadline).await?;
        self.deadline.check()?;Ok(self)
    }
}
fn err(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

impl PreparedGroup{
    /// Open only the trusted persisted placement; never create missing/empty
    /// DB as repair. The caller supplies the authoritative operator placement.
    pub async fn open_existing<N,F>(directory:&GroupDirectory,placement:&GroupPlacementIdentity,settings:GroupStorageConfig,
        raft_config:Arc<Config>,network:F,permits:Arc<Semaphore>,recovery:GroupRecoveryRuntime)->io::Result<Self>
    where N:RaftNetworkFactory<MetaConfig>,N::Network:NetSnapshot<MetaConfig,SnapshotData=SnapshotData>,
        F:FnOnce(PeerFrameGuard,PeerTransportLimits)->io::Result<N>{
        let id=crate::state_machine::physical_identity(placement)?;
        // Physical reopen/recovery uses the actual shared host permit until drain.
        let owned_dir=directory.clone();let batch=settings.log.batch;
        let permit=permits.clone().acquire_owned().await.map_err(err)?;
        let db=tokio::task::spawn_blocking(move||{let _permit=permit;GroupDb::open_existing(&owned_dir,&id,batch).map_err(err)})
            .await.map_err(err)??;
        let state=StateMachine::claim(db.clone(),settings.log.batch,settings.entry,settings.apply,settings.snapshot,
            settings.runtime,permits.clone(),placement,recovery.crypto.clone()).await?;
        let log=ActualLog::open(db,CanonicalLogCodec::new(settings.entry),settings.log,permits).await?;
        Self::prepare_owned(placement,raft_config,network,log,state,settings.horizon,recovery).await
    }
    // Both unshared sole owners are consumed. Explicit creation/bootstrap
    // by the trusted directory owner must not be confused with existing open.
    pub(crate) async fn prepare_owned<N,F>(placement:&GroupPlacementIdentity,config:Arc<Config>,network:F,
        mut log:ActualLog,state:StateMachine,horizon:LiveHorizon,recovery:GroupRecoveryRuntime)->io::Result<Self>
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
        log.arm_live(&state,horizon,recovery).await?;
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
        let target_marker=state_read.target_bootstrap_marker(receiver.db_for_startup()).await?;
        // The API channel from Raft::build is empty and has at least one slot.
        // Queue its first command before any client can access the group.
        // This setter does not wait for RaftCore or start it before authorization.
        let activity = Arc::new(metrics::Activity::default());
        raft.set_metrics_recorder(Some(activity.clone()))
            .await
            .map_err(err)?;
        Ok(Self {
            activity,
            target_marker,
            log_read,
            root_readiness_pending,
            startup,
            raft,
            placement: placement.clone(),
            guard,
            receiver,
            limits,
            membership,
            state: state_read,
        })
    }
    /// Before any existing local group can run, trusted placement authority
    /// must match exact recovered committed full membership and node roster.
    pub fn authorize_existing(self,expected:&PersistedStoredMembership)->io::Result<AuthorizedExistingGroup>{
        if self.target_marker.is_some(){return Err(err("target group requires exact current qualified root witness"))}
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
    fn run_owned(self,initial_root:Option<PersistedStoredMembership>,initial_target:Option<PersistedStoredMembership>)->Arc<RunningGroup>{
        self.raft.run();
        Arc::new(RunningGroup {
            activity: self.activity,
            log_read: self.log_read,
            proposal_gate: Arc::new(tokio::sync::Mutex::new(())),
            initial_root,
            initial_target,
            raft: self.raft,
            placement: self.placement,
            guard: self.guard,
            receiver: self.receiver,
            limits: self.limits,
            state: self.state,
        })
    }

    /// Explicit fresh root only. No existing directory is recreated; no
    /// unsigned local config roster can enter the first membership operation.
    pub async fn prepare_new_root<N,F>(directory:&GroupDirectory,placement:&GroupPlacementIdentity,settings:GroupStorageConfig,
        raft_config:Arc<Config>,network:F,permits:Arc<Semaphore>,verified:Arc<VerifiedRootBootstrap>,genesis_command:&meta_protocol::root_genesis::RootGenesisCommand,actual_leaf:[u8;32],actual_process_incarnation:&[u8],now:InstantValue,recovery:GroupRecoveryRuntime)
        ->io::Result<PreparedRootBootstrap>
    where N:RaftNetworkFactory<MetaConfig>,N::Network:NetSnapshot<MetaConfig,SnapshotData=SnapshotData>,
        F:FnOnce(PeerFrameGuard,PeerTransportLimits)->io::Result<N>{
        verified.require_current(now).map_err(err)?;verified.require_process(placement,actual_leaf,actual_process_incarnation).map_err(err)?;
        if genesis_command.digest().map_err(err)?!=verified.manifest().root_genesis_sha256||
            {let body=genesis_command.body().map_err(err)?;body.group!=verified.manifest().descriptor||
                body.operator_signer_sha256!=verified.signer_sha256()||body.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||
                body.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes}{return Err(err("actual signed canonical genesis body differs"))}
        meta_state_machine::root_genesis_apply::preflight(genesis_command,settings.apply,settings.snapshot,settings.log.batch)?;
        settings.horizon.check(verified.manifest().unreleased_max_log_entries.checked_sub(1).ok_or_else(||err("zero signed root log limit"))?,0)?;
        let max=u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?).map_err(err)?.checked_add(8).ok_or_else(||err("signed root log entry bound overflow"))?;
        let voters=u64::try_from(verified.manifest().descriptor.replica_nodes.len()).map_err(err)?;
        let known_control=18u64.checked_add(voters).ok_or_else(||err("root required control roster overflow"))?
            .max(crate::store_adapter::retention::repair_control_entries(1,voters,0)?);
        if verified.manifest().unreleased_max_log_entries/2<known_control||
            verified.manifest().unreleased_max_log_bytes/2<max.checked_mul(known_control).ok_or_else(||err("root control reserve overflow"))?{
            return Err(err("signed root log cap cannot reserve actual complete initial and continual recovery control chain"))
        }
        let expected=verified.manifest().expected_membership(settings.entry.membership).map_err(err)?;
        let (db,state)=StateMachine::create_new_root(directory,placement,settings.log.batch,settings.entry,settings.apply,
            settings.snapshot,settings.runtime,permits.clone(),&verified,actual_leaf,actual_process_incarnation,now,recovery.crypto.clone()).await?;
        let log=ActualLog::open(db,CanonicalLogCodec::new(settings.entry),settings.log,permits).await?;
        let prepared=Self::prepare_owned(placement,raft_config,network,log,state,settings.horizon,recovery).await?;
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
        raft_config:Arc<Config>,network:F,permits:Arc<Semaphore>,verified:Arc<VerifiedRootBootstrap>,genesis_command:&meta_protocol::root_genesis::RootGenesisCommand,actual_leaf:[u8;32],actual_process_incarnation:&[u8],now:InstantValue,recovery:GroupRecoveryRuntime)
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
                body.operator_signer_sha256!=verified.signer_sha256()||body.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||
                body.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes}{return Err(err("actual signed canonical genesis body differs"))}
        meta_state_machine::root_genesis_apply::preflight(genesis_command,settings.apply,settings.snapshot,settings.log.batch)?;
        settings.horizon.check(verified.manifest().unreleased_max_log_entries.checked_sub(1).ok_or_else(||err("zero signed root log limit"))?,0)?;
        let max=u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?).map_err(err)?.checked_add(8).ok_or_else(||err("signed root log entry bound overflow"))?;
        let voters=u64::try_from(verified.manifest().descriptor.replica_nodes.len()).map_err(err)?;
        let known_control=18u64.checked_add(voters).ok_or_else(||err("root required control roster overflow"))?
            .max(crate::store_adapter::retention::repair_control_entries(1,voters,0)?);
        if verified.manifest().unreleased_max_log_entries/2<known_control||
            verified.manifest().unreleased_max_log_bytes/2<max.checked_mul(known_control).ok_or_else(||err("root control reserve overflow"))?{
            return Err(err("signed root log cap cannot reserve actual complete initial and continual recovery control chain"))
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
            marker.operator_signer_sha256!=verified.signer_sha256()||marker.root_genesis_sha256!=verified.manifest().root_genesis_sha256||marker.initial_membership_sha256!=membership_sha256||marker.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||marker.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes{
            return Err(io::Error::other("existing root is not exact original unreleased genesis"))
        }
        let state=StateMachine::claim(db.clone(),batch,settings.entry,settings.apply,settings.snapshot,
            settings.runtime,permits.clone(),placement,recovery.crypto.clone()).await?;
        let mut log=ActualLog::open(db,CanonicalLogCodec::new(settings.entry),settings.log,permits).await?;
        // If a pending root already has an un-applied retained genesis entry,
        // it must be the exact signed first membership, not another roster.
        if let Some(first)=log.try_get_log_entry(0).await.map_err(err)?{
            let EntryPayload::Membership(m)=&first.payload else{return Err(io::Error::other("pending root retained genesis is not membership"))};
            let actual=crate::codec::stored_from_library(&openraft::type_config::alias::StoredMembershipOf::<MetaConfig>::new(Some(first.log_id()),m.clone()));
            if actual!=expected{return Err(io::Error::other("pending root retained genesis membership differs"))}
        }
        let prepared=Self::prepare_owned(placement,raft_config,network,log,state,settings.horizon,recovery).await?;
        if prepared.membership.log_id.is_some()&&prepared.membership!=expected{
            return Err(io::Error::other("pending root recovered membership differs"))
        }
        let allow_initialize=prepared.startup==StartupRelation::Empty&&prepared.membership.log_id.is_none();
        Ok(PreparedRootBootstrap{prepared,verified,expected,local_leaf:actual_leaf,allow_initialize})
    }

}
impl AuthorizedExistingGroup{
    pub fn run(self)->Arc<RunningGroup>{self.0.run_owned(None,None)}
}
impl PreparedRootBootstrap{
    /// Starts the same exact peer-only group. Only the designated initializer
    /// receives the one-use command handle; other voters wait for replication.
    pub fn run(self)->RunningRootBootstrap{
        let designated=self.allow_initialize&&self.prepared.placement.node_id==self.verified.manifest().initializer_node_id;
        let expected=self.expected.clone();
        let group=self.prepared.run_owned(Some(expected),None);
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
#[cfg(test)]
tokio::task_local! {
    pub(crate) static PROPOSAL_GATE_WAIT: Arc<tokio::sync::Notify>;
}
impl RunningGroup{
    /// Actual single root leader proposal owner. No caller can select a
    /// reserved admission flag: only exact internal typed bootstrap
    /// commands qualify here. Future real recovery role/grant proposals
    /// must use this same port with their independently verified scope.
    pub(crate) async fn submit_root_command(&self,command:meta_protocol::command_model::TypedCommand)
        ->io::Result<meta_protocol::command_model::TypedResponse>{
        self.submit_root_inner(command,None).await.map(|(_,reply)|reply)
    }
    pub(crate) async fn submit_root_control_command(&self,command:meta_protocol::command_model::TypedCommand,
        deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)
        ->Result<meta_protocol::command_model::TypedResponse,crate::state_machine::ReadFailure>{
        self.submit_root_control_with_id(command,deadline,clock).await.map(|(_,reply)|reply)
    }
    pub(crate) async fn submit_root_control_with_id(&self,command:meta_protocol::command_model::TypedCommand,
        deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)
        ->Result<(meta_protocol::storage_model::PersistedLogId,meta_protocol::command_model::TypedResponse),crate::state_machine::ReadFailure>{
        self.submit_root_inner(command,Some((deadline,clock))).await.map_err(|e|{
            if e.kind()==io::ErrorKind::TimedOut{crate::state_machine::ReadFailure::DeadlineExceeded}else{crate::state_machine::ReadFailure::Unavailable}
        })
    }
    // Same actual owner/gate for bootstrap, root admin and original provider
    // admission. Internal typed callers cannot choose reserved capacity.
    async fn submit_root_inner(&self,mut command:meta_protocol::command_model::TypedCommand,
        deadline:Option<(crate::state_machine::read_deadline::ReadDeadline,Arc<dyn crate::state_machine::TrustedReadClock>)>)
        ->io::Result<(meta_protocol::storage_model::PersistedLogId,meta_protocol::command_model::TypedResponse)>{
        use meta_protocol::{command_model::TypedCommand,root_actor_command::RootActorChange,root_directory_model::{RootActorRole,ROOT_DIRECTORY_SCOPE}};
        // These commands use the host sample for business expiry
        // independently of the signed intent and immutable archive proof.
        fn execution_time(command: &mut TypedCommand) -> Option<&mut InstantValue> {
            match command {
                TypedCommand::ExecutionOwner(c) => Some(&mut c.observed_at),
                TypedCommand::TaskWindow(c) => Some(&mut c.observed_at),
                TypedCommand::QueryJournal(c) => Some(&mut c.observed_at),
                _ => None,
            }
        }
        let mut latest = execution_time(&mut command).copied();
        fn require_deadline(
            timing: &Option<(crate::state_machine::read_deadline::ReadDeadline, Arc<dyn crate::state_machine::TrustedReadClock>)>,
            latest: &mut Option<InstantValue>,
        ) -> io::Result<()> {
            if let Some((deadline,clock))=timing{
                let now=clock.now()?;if now.nano%1000!=0{return Err(err("trusted root control time is not canonical"))}
                deadline.check(now,*latest).map_err(|failure|match failure{
                    crate::state_machine::read_deadline::DeadlineFailure::Exceeded=>io::Error::new(io::ErrorKind::TimedOut,"root control deadline before submission"),
                    crate::state_machine::read_deadline::DeadlineFailure::ClockRegressed=>err("trusted root control clock regressed"),
                })?;
                if latest.is_some() {
                    *latest = Some(now);
                }
            }Ok(())
        }
        require_deadline(&deadline, &mut latest)?;
        let lock=self.proposal_gate.clone().lock_owned();
        #[cfg(test)]
        let _ = PROPOSAL_GATE_WAIT.try_with(|ready| ready.notify_one());
        let gate=match &deadline{Some((d,_))=>tokio::time::timeout_at(d.end,lock).await.map_err(|_|io::Error::new(io::ErrorKind::TimedOut,"root proposal gate deadline"))?,None=>lock.await};
        require_deadline(&deadline, &mut latest)?;
        let reserved=match &command{
            TypedCommand::RootGenesis(_)|TypedCommand::RootGenesisReady(_)|TypedCommand::RootGenesisRetention(_)|TypedCommand::RootGroup(meta_protocol::group_provision_model::RootGroupCommand::TargetBootstrap{..})=>true,
            TypedCommand::RootRecoveryAnchor(c)=>c.route.scope_id==ROOT_DIRECTORY_SCOPE,
            TypedCommand::RootEmergency(c)=>c.intent().map_err(err)?.route.scope_id==ROOT_DIRECTORY_SCOPE,
            TypedCommand::RootActor(c) if c.route.scope_id==ROOT_DIRECTORY_SCOPE=>match &c.intent.change{
                RootActorChange::Enroll(enrollment)=>enrollment.role==RootActorRole::BackupProvider,
                RootActorChange::Revoke{certificate,expected_revision}=>self.state.qualified_backup_provider_for_revoke(self.receiver.db_for_startup(),*certificate,*expected_revision).await?,
            },
            TypedCommand::SnapshotArchiveAdminRole(c)=>c.details().map_err(err)?.0.route.scope_id==ROOT_DIRECTORY_SCOPE,
            TypedCommand::SnapshotInstallGrant(c)=>c.details().map_err(err)?.0.route.scope_id==ROOT_DIRECTORY_SCOPE,
            TypedCommand::ArchiveControl(c)=>c.is_root_backup_control(self.limits.entry.max_command_bytes).map_err(err)?,
            _=>false,
        };
        let ordinary=meta_state_machine::requires_live_ordinary_floor(&command,self.limits.entry.max_command_bytes).map_err(err)?;
        let state=self.state.clone();let expected=self.receiver.db_for_startup();
        let reader=self.log_read.clone();let raft=self.raft.clone();let maximum_command=self.limits.entry.max_command_bytes;let max=self.limits.entry.max_encoded_entry_bytes().map_err(err)?;
        let until=deadline.as_ref().map(|(d,_)|d.end);
        // A canceled RPC cannot drop the reservation once actual submission
        // is in flight. A lost/late reply remains unknown, never permission.
        let task=tokio::spawn(async move{
            let _gate=gate;
            reader.require_no_unresolved_root_control(&command).await?;
            let receipt_work=match &command{TypedCommand::ArchiveControl(c)=>c.is_receipt_work_control(maximum_command).map_err(err)?,_=>false};
            let receipt_credit=if receipt_work{
                let Some((timing,_))=&deadline else{return Err(err("receipt capacity preview requires bounded actual deadline"))};
                state.receipt_capacity_credit(expected.clone(),command.clone(),*timing).await?
            }else{None};
            let mut receipt_fence=None;
            if let Some(used)=reader.root_control_capacity(&command,receipt_credit).await?{
                receipt_fence=used.receipt_fence();used.require(max,reserved)?;
            }
            if receipt_work&&receipt_fence.is_none(){return Err(io::Error::new(io::ErrorKind::PermissionDenied,"original receipt capacity transition not proven; nothing appended"))}
            require_deadline(&deadline, &mut latest)?;
            if ordinary{state.require_current_ordinary_floor(expected).await?;}
            require_deadline(&deadline, &mut latest)?;
            // An anchor or window may have expired in the queue even
            // while the Coordinator and request are still live. Replicate
            // the last checked dispatch sample so all voters apply it alike.
            if let (Some(at), Some(now)) = (execution_time(&mut command), latest) {
                *at = now;
            }
            let(id,response)=if let Some((vote,tail))=receipt_fence{
                use futures_util::TryStreamExt;
                use openraft::{errors::ClientWriteError,raft::WriteOption,impls::leader_id_adv::LeaderId};
                // Pinned 0.10.2 enforces both preconditions in the actual
                // Raft core immediately before append, in one message.
                // No locally minted token or follower-side dependency.
                let option=WriteOption::<MetaConfig>::expect_leader(LeaderId{term:vote.term,node_id:vote.node_id}).with_last_log_id(crate::codec::log_to_library(tail));
                let mut result=raft.client_write_many([command],option).await.map_err(|e|err(format!("original conditional receipt submission was not accepted: {e}")))?;
                let written=result.try_next().await.map_err(|e|err(format!("original conditional receipt result unknown: {e}")))?.ok_or_else(||err("original conditional receipt result unknown: no result"))?;
                let written=match written{
                    Ok(v)=>v,
                    Err(e@ClientWriteError::PreconditionFailed(_))|Err(e@ClientWriteError::ForwardToLeader(_))=>return Err(io::Error::new(io::ErrorKind::WouldBlock,format!("original receipt precondition rejected before append: {e}"))),
                    Err(e)=>return Err(err(format!("original conditional receipt result unknown: {e}"))),
                };
                let id=crate::codec::log_from_library(&written.log_id);
                if id.term!=vote.term||id.node_id!=vote.node_id||tail.index.checked_add(1)!=Some(id.index){return Err(err("original conditional receipt committed identity differs"))}
                // Exactly one original command was submitted; no implicit
                // retry or second result can be interpreted as permission.
                if result.try_next().await.map_err(|e|err(format!("original conditional receipt stream outcome unknown: {e}")))?.is_some(){return Err(err("unexpected second original conditional receipt result"))}
                (id,written.response)
            }else{let reply=raft.client_write(command).await.map_err(err)?;(crate::codec::log_from_library(&reply.log_id),reply.data)};
            // After submission, deadline or lost response is UNCERTAIN.
            require_deadline(&deadline, &mut latest).map_err(|_|err("root control reply outcome unknown after deadline"))?;
            Ok((id,response))
        });
        match until{
            Some(end)=>tokio::time::timeout_at(end,task).await.map_err(|_|err("root control submitted outcome unknown"))?.map_err(err)?,
            None=>task.await.map_err(err)?,
        }
    }
    /// Host maintenance: two short actual local state-worker calls with
    /// external original provider hydration strictly BETWEEN them. Neither
    /// Raft callback waits on reverse root ReadIndex or provider I/O.
    pub async fn hydrate_current_recovery_floor(&self,deadline:crate::state_machine::read_deadline::ReadDeadline)->io::Result<bool>{
        let plan=tokio::time::timeout_at(deadline.end,self.raft.with_state_machine(move|sm|Box::pin(async move{
            sm.plan_floor_hydration(deadline).await
        }))).await.map_err(err)?.map_err(err)??;
        let Some(plan)=plan else{return Ok(false)};
        let prepared=plan.execute().await?;
        tokio::time::timeout_at(deadline.end,self.raft.with_state_machine(move|sm|Box::pin(async move{
            sm.publish_floor_hydration(prepared).await
        }))).await.map_err(err)?.map_err(err)??;
        Ok(true)
    }
    /// Current locally durable root membership for consensus transport only.
    pub async fn local_root_peer_descriptor(&self)->io::Result<meta_protocol::root_directory_model::GroupDescriptor>{
        crate::state_machine::local_root_peer_descriptor(&self.raft).await
    }
    /// Actual fresh root directory barrier for non-root consensus routing.
    pub async fn read_directory_group(&self,group:Vec<u8>,deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<meta_protocol::root_directory_model::GroupDescriptor,crate::state_machine::ReadFailure>{
        crate::state_machine::read_directory_group(&self.raft,group,deadline,clock).await
    }

    /// Actual current directory scope, not a caller-selected endpoint.
    pub async fn read_directory_scope(&self,scope:Vec<u8>,deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<meta_protocol::root_directory_model::ScopeRoute,crate::state_machine::ReadFailure>{
        crate::state_machine::read_directory_scope(&self.raft,scope,deadline,clock).await
    }

    /// Same actual root-selected qualified witness for trusted colocated
    /// owner startup. The local host supplies its enrolled TLS/process
    /// identity, and the pinned root view checks both root and target nodes.
    pub async fn current_colocated_placement(&self,requester:GroupPlacementIdentity,process:Vec<u8>,leaf:[u8;32],
        deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)
        ->Result<crate::state_machine::DirectoryPlacementObservation,crate::state_machine::ReadFailure>{
        crate::state_machine::read_authorized_directory_placement(&self.raft,requester,process.clone(),leaf,
            self.placement.clone(),process,leaf,crate::state_machine::DirectoryPlacementMode::Current,deadline,clock).await
    }

    /// A read-only local observation. This stream carries no quorum proof
    /// and must never substitute for an authorized ReadIndex.
    pub fn metrics(&self) -> openraft::type_config::alias::WatchReceiverOf<
        MetaConfig, openraft::RaftMetrics<MetaConfig>,
    > {
        self.raft.metrics()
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
        if self.initial_root.is_none()&&self.initial_target.is_none(){return Ok(())}
        if request.prev_log_id.is_some(){return Ok(())}
        let Some(first)=request.entries.first() else{return Ok(())};
        let EntryPayload::Membership(membership)=&first.payload else{return Err(io::Error::other("signed initial first entry must be exact initial membership"))};
        let actual=crate::codec::stored_from_library(&openraft::type_config::alias::StoredMembershipOf::<MetaConfig>::new(Some(first.log_id()),membership.clone()));
        if let Some(expected)=&self.initial_root{if &actual!=expected{return Err(io::Error::other("signed root initial membership differs"))}}
        if let Some(expected)=&self.initial_target{if &actual!=expected{return Err(io::Error::other("signed target initial membership differs"))}}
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
    pub async fn initial_target_membership_applied(&self)->io::Result<bool>{
        let expected=self.initial_target.as_ref().ok_or_else(||io::Error::other("not signed initial target owner"))?;
        let current=self.state.membership_for(self.receiver.db_for_startup()).await?;
        if current.log_id.is_none(){return Ok(false)}
        if &current!=expected{return Err(io::Error::other("actual initial target membership differs from signature"))}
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
    pub async fn read_current_execution_anchor(&self,root:&RunningGroup,registry:&RunningGroup,request:crate::state_machine::AnchorRequest,certificate_sha256:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->crate::state_machine::AnchorOutcome{
        crate::state_machine::read_authorized_current_anchor(&root.raft,&registry.raft,&self.raft,request,certificate_sha256,deadline,clock).await
    }

    /// Actual service binds the one authenticated peer authority at assembly,
    /// not on each RPC, and receives only the peer methods, not raw Raft.
    pub fn bind_peer_authority<A:PeerAuthorizer>(self:&Arc<Self>,authority:A,archive_authority:Arc<dyn PeerArchiveAuthority>)->PeerIngress<A>{
        PeerIngress{group:self.clone(),authority,archive_authority}
    }
    /// Leadership is endpoint discovery only; the actual root ReadIndex
    /// below (local or authenticated remote) establishes provider authority.
    pub async fn observed_leader(&self)->Option<u64>{self.raft.current_leader().await}
    pub async fn current_backup_provider(&self,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,
        clock:Arc<dyn crate::state_machine::TrustedReadClock>)->io::Result<(meta_protocol::storage_model::PersistedLogId,meta_protocol::receipt::archive::transfer::ProviderIdentity)>{
        let scope=self.read_directory_scope(meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE.to_vec(),deadline,clock.clone()).await.map_err(|e|io::Error::other(format!("{e:?}")))?;
        let actor=crate::state_machine::root_control_read::read_current_root_actor(&self.raft,scope.binding().map_err(err)?,certificate,
          meta_protocol::root_directory_model::RootActorRole::BackupProvider,deadline,clock).await.map_err(|e|io::Error::other(format!("{e:?}")))?;
        if actor.enrollment.allowed_scopes.as_slice()!=[meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE.to_vec()]{return Err(io::Error::other("provider original root role scope differs"))}
        Ok((actor.applied,meta_protocol::receipt::archive::transfer::ProviderIdentity{certificate_sha256:actor.enrollment.certificate_sha256,
            enrollment_revision:actor.enrollment_revision,enrollment_sha256:actor.enrollment_sha256,process_sha256:actor.permanent_process_sha256}))
    }

    /// Short local selected recovery facts. No external provider network on
    /// the serial state worker; the fixed provider session owns that phase.
    pub async fn root_backup_session_facts(&self,local:crate::state_machine::LocalRootRecoveryIdentity,
        peer:Option<crate::peer::VerifiedPeer>,manifest:[u8;32],released_floor:bool,
        deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)
        ->io::Result<crate::state_machine::RootBackupSessionFacts>{
        crate::state_machine::root_backup_session_cut(&self.raft,self.placement.clone(),local,peer,manifest,
            released_floor,self.limits.snapshot,clock,deadline).await
    }

    /// Actual leader capture under the same verified current root role,
    /// unselected physical SnapshotOwner artifact (no independent selector).
    pub async fn capture_root_backup(&self,credential:[u8;32],clock:Arc<dyn crate::state_machine::TrustedReadClock>,
        window:crate::state_machine::read_deadline::RecoveryMaintenanceWindow,deadline:crate::state_machine::read_deadline::ReadDeadline,chunk:usize)->io::Result<crate::state_machine::RootRecoveryCapture>{
        crate::state_machine::capture_ready_root(&self.raft,&self.placement,credential,clock,window,deadline,chunk).await
    }
    pub async fn root_backup_recovery_status(&self,credential:[u8;32],clock:Arc<dyn crate::state_machine::TrustedReadClock>,
        deadline:crate::state_machine::read_deadline::ReadDeadline)->io::Result<crate::state_machine::RootBackupRecoveryStatus>{
        let result=crate::state_machine::recovery_status(&self.raft,self.placement.clone(),credential,clock,deadline,self.limits.snapshot).await;
        #[cfg(feature = "recovery-test-ledger")]
        recovery_observation::record(&result);
        result
    }
    pub async fn reopen_root_backup_capture(&self,plan:crate::state_machine::RootBackupPlan,clock:Arc<dyn crate::state_machine::TrustedReadClock>,
        deadline:crate::state_machine::read_deadline::ReadDeadline,chunk:usize)->io::Result<Option<crate::state_machine::RootRecoveryCapture>>{
        let placement=self.placement.clone();
        tokio::time::timeout_at(deadline.end,self.raft.with_state_machine(move|sm|Box::pin(async move{
            sm.reopen_root_backup_capture(placement,plan,clock,deadline,chunk).await
        }))).await.map_err(err)?.map_err(err)?
    }

    /// Existing sole root proposal owner and exact originally captured scope.
    /// No network or provider call under the proposal gate.
    pub async fn submit_root_backup_action(&self,plan:&crate::state_machine::RootBackupPlan,
        action:meta_protocol::receipt::archive::root_backup::RootBackupAction,clock:Arc<dyn crate::state_machine::TrustedReadClock>,
        deadline:crate::state_machine::read_deadline::ReadDeadline)->io::Result<crate::state_machine::RootBackupActionResult>{
        let now=clock.now()?;deadline.check(now,None).map_err(|_|io::Error::other("root backup deadline"))?;
        let command=plan.command(&action,now)?;
        let(id,response)=self.submit_root_control_with_id(command,deadline,clock).await.map_err(|e|io::Error::other(format!("root backup outcome unknown: {e:?}")))?;
        match response{
            meta_protocol::command_model::TypedResponse::ArchiveControl{applied_revision,sequence,outcome} if applied_revision==id.index&&sequence==plan.sequence()=>
                Ok(crate::state_machine::RootBackupActionResult{id,outcome}),
            _=>Err(io::Error::other("root backup exact typed result differs")),
        }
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
    /// Actual TLS-authenticated same root voter recovery evidence. This is not
    /// a user query or a remote quorum observation. Host local TLS identity
    /// and absolute deadline are fixed by the original authenticated service.
    pub async fn root_recovery_ack(&self,context:&A::Context,local:crate::state_machine::LocalRootRecoveryIdentity,
        completed_at:meta_protocol::storage_model::PersistedLogId,backup_commitment:[u8;32],manifest:Vec<u8>,
        clock:Arc<dyn crate::state_machine::TrustedReadClock>,deadline:crate::state_machine::read_deadline::ReadDeadline)
        ->io::Result<meta_protocol::root_genesis::RootGenesisRecoveryAck>{
        let peer=tokio::time::timeout_at(deadline.end,self.authority.authorize(context,&self.group.placement)).await.map_err(err)??;
        let backup=crate::state_machine::read_completed_root_backup(&self.group.raft,self.group.placement.clone(),local.clone(),
            peer.clone(),completed_at,backup_commitment,self.group.limits.snapshot,clock.clone(),deadline).await?;
        let ack=crate::state_machine::qualify_root_recovery(&self.group.raft,self.group.placement.clone(),local,
            peer.clone(),backup,manifest,self.archive_authority.clone(),self.group.limits.snapshot,clock.clone(),deadline).await?;
        if tokio::time::timeout_at(deadline.end,self.authority.authorize(context,&self.group.placement)).await.map_err(err)??!=peer{return Err(io::Error::other("root recovery requester identity changed"))}
        let now=clock.now()?;if now.nano%1000!=0||now>=ack.expires||deadline.check(now,Some(ack.observed)).is_err(){return Err(io::Error::other("root recovery local grant expired before peer response"))}
        Ok(ack.ack)
    }

    /// Same strict actual voter and immutable provider qualification for a
    /// committed pending scope roster. Not an alternate root-ready proof.
    pub async fn scope_recovery_ack(&self,context:&A::Context,local:crate::state_machine::LocalRootRecoveryIdentity,
        completed_at:meta_protocol::storage_model::PersistedLogId,backup_commitment:[u8;32],manifest:Vec<u8>,
        clock:Arc<dyn crate::state_machine::TrustedReadClock>,deadline:crate::state_machine::read_deadline::ReadDeadline)
        ->io::Result<meta_protocol::scope_recovery_release::ScopeRecoveryVoterAck>{
        let peer=tokio::time::timeout_at(deadline.end,self.authority.authorize(context,&self.group.placement)).await.map_err(err)??;
        let backup=crate::state_machine::read_completed_root_backup(&self.group.raft,self.group.placement.clone(),local.clone(),
            peer.clone(),completed_at,backup_commitment,self.group.limits.snapshot,clock.clone(),deadline).await?;
        let ack=crate::state_machine::qualify_scope_recovery(&self.group.raft,self.group.placement.clone(),local,
            peer.clone(),backup,manifest,self.archive_authority.clone(),self.group.limits.snapshot,clock.clone(),deadline).await?;
        if tokio::time::timeout_at(deadline.end,self.authority.authorize(context,&self.group.placement)).await.map_err(err)??!=peer{return Err(err("scope recovery requester identity changed"))}
        let now=clock.now()?;if now.nano%1000!=0||now>=ack.expires||deadline.check(now,Some(ack.observed)).is_err(){return Err(err("scope recovery local grant expired before peer response"))}
        Ok(ack.ack)
    }

    /// Current authenticated root peer only, actual fresh root ReadIndex.
    pub async fn backup_provider_role(&self,context:&A::Context,cert:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,
        clock:Arc<dyn crate::state_machine::TrustedReadClock>)->io::Result<(meta_protocol::storage_model::PersistedLogId,meta_protocol::receipt::archive::transfer::ProviderIdentity)>{
        let peer=tokio::time::timeout_at(deadline.end,self.authority.authorize(context,&self.group.placement)).await.map_err(err)??;
        if peer.role!=crate::peer::PeerRole::Voter{return Err(io::Error::other("original root voter role required"))}
        let result=self.group.current_backup_provider(cert,deadline,clock.clone()).await?;
        if tokio::time::timeout_at(deadline.end,self.authority.authorize(context,&self.group.placement)).await.map_err(err)??!=peer{return Err(io::Error::other("provider role current requester changed"))}
        deadline.check(clock.now()?,None).map_err(|_|io::Error::other("backup provider role deadline"))?;
        Ok(result)
    }

    /// Dedicated remote nonroot authority read. This is not the same-group
    /// peer RPC authorizer: the one actual current root selected directory
    /// checks the requester's original enrolled placement and TLS identity.
    pub async fn directory_placement(&self,requester:GroupPlacementIdentity,process:Vec<u8>,certificate:[u8;32],
        local:crate::state_machine::LocalRootRecoveryIdentity,deadline:crate::state_machine::read_deadline::ReadDeadline,
        clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::DirectoryPlacementObservation,crate::state_machine::ReadFailure>{
        crate::state_machine::read_authorized_directory_placement(&self.group.raft,requester,process,certificate,self.group.placement.clone(),
            local.process_incarnation,local.certificate_sha256,crate::state_machine::DirectoryPlacementMode::Current,deadline,clock).await
    }
    pub async fn pending_directory_placement(&self,requester:GroupPlacementIdentity,process:Vec<u8>,certificate:[u8;32],
        local:crate::state_machine::LocalRootRecoveryIdentity,root_created:meta_protocol::storage_model::PersistedLogId,manifest_sha256:[u8;32],
        deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)
        ->Result<crate::state_machine::DirectoryPlacementObservation,crate::state_machine::ReadFailure>{
        crate::state_machine::read_authorized_directory_placement(&self.group.raft,requester,process,certificate,self.group.placement.clone(),
            local.process_incarnation,local.certificate_sha256,crate::state_machine::DirectoryPlacementMode::Pending{root_created,manifest_sha256},deadline,clock).await
    }

    pub async fn group_bootstrap_applied(&self,verified:meta_protocol::group_provision_model::VerifiedPendingGroupBootstrap,
        local:crate::state_machine::LocalRootRecoveryIdentity)->io::Result<meta_protocol::group_provision_model::GroupBootstrapAck>{
        crate::state_machine::local_group_bootstrap_ack(&self.group.raft,self.group.placement.clone(),verified,local).await
    }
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
        meta:openraft::type_config::alias::SnapshotMetaOf<MetaConfig>,manifest:Vec<u8>,bytes:u64,sha:[u8;32],
        deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)
        ->io::Result<PeerSnapshotReceive>{
        let mut deadline=crate::state_machine::read_deadline::SnapshotStreamDeadline::new(deadline,clock);
        let peer=deadline.wait(self.authority.authorize(context,&self.group.placement),"snapshot initial peer authorization deadline").await?;
        self.group.guard.snapshot(&self.group.placement,&peer,&vote,&meta)?;
        self.group.state.require_snapshot_ingress(self.group.receiver.db_for_startup(),&mut deadline).await?;
        let inner=self.group.receiver.begin(&meta,manifest,bytes,sha,&mut deadline).await?;
        deadline.check()?;Ok(PeerSnapshotReceive{inner,vote,meta,peer,deadline})
    }
    pub async fn finish_snapshot(&self,context:&A::Context,mut receive:PeerSnapshotReceive)
        ->io::Result<openraft::raft::SnapshotResponse<MetaConfig>>{
        if !self.group.receiver.same_owner(receive.inner.receiver()){return Err(io::Error::other("snapshot stream belongs to another physical receiver"))}
        let finalization=&mut receive.deadline;
        let peer=finalization.wait(self.authority.authorize(context,&self.group.placement),"snapshot finalization peer deadline").await?;
        if peer!=receive.peer{return Err(io::Error::other("snapshot source authority changed during transfer"))}
        self.group.guard.snapshot(&self.group.placement,&peer,&receive.vote,&receive.meta)?;
        let mut data=receive.inner.finish(self.group.placement.clone(),peer.clone(),self.archive_authority.clone(),finalization).await?;
        finalization.check()?;
        // Revalidate actual current authority after disk verification as well.
        let current=finalization.wait(self.authority.authorize(context,&self.group.placement),"snapshot finalization peer deadline").await?;
        if current!=peer{return Err(io::Error::other("snapshot source authority changed after verification"))}
        finalization.check()?;data.advance_stream_deadline(finalization)?;
        self.group.raft.install_full_snapshot(receive.vote,openraft::type_config::alias::SnapshotOf::<MetaConfig,SnapshotData>{meta:receive.meta,snapshot:data}).await.map_err(err)
    }
    pub async fn wait_for_recovery(&self,timeout:Duration)->io::Result<()>{self.group.wait_for_recovery(timeout).await}
    pub async fn shutdown(&self)->io::Result<()>{self.group.shutdown().await}
    #[cfg(test)] pub(crate) fn qualification_raft(&self)->ActualRaft{self.group.qualification_raft()}
    #[cfg(test)] pub(crate) fn qualification_group(&self)->Arc<RunningGroup>{self.group.clone()}
    #[cfg(test)]
    pub(crate) async fn qualification_hold_proposal_gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.group.proposal_gate.clone().lock_owned().await
    }
    #[cfg(test)] pub(crate) async fn qualification_capacity(&self)->io::Result<(u64,u64,u64,u64)>{self.group.log_read.observed_retention_capacity().await?.ok_or_else(||err("actual signed capacity absent"))}
    #[cfg(test)] pub(crate) async fn qualification_receipt_capacity(&self,command:meta_protocol::command_model::TypedCommand,deadline:crate::state_machine::read_deadline::ReadDeadline)->io::Result<()>{
        let credit=self.group.state.receipt_capacity_credit(self.group.receiver.db_for_startup(),command.clone(),deadline).await?;
        let capacity=self.group.log_read.root_control_capacity(&command,credit).await?.ok_or_else(||err("actual signed receipt capacity absent"))?;
        if capacity.receipt_fence().is_none(){return Err(err("actual receipt transition lacks exact conditional fence"))}
        capacity.require(self.group.limits.entry.max_encoded_entry_bytes().map_err(err)?,false)
    }
    #[cfg(test)] pub(crate) fn qualification_peer_queue<B:PeerAuthorizer>(&self,authority:B)->PeerIngress<B>{
        self.group.bind_peer_authority(authority,self.archive_authority.clone())
    }
}

mod root_backup_provider;
mod root_emergency;
pub use root_emergency::{SignedRootEmergencyIntent,OriginalEmergencyReceipt};
pub use root_backup_provider::{BackupPutAdmission,ReceiptRetirementWork};
pub use crate::state_machine::receipt_archive_provider_read::ReceiptIndexPathClaim;
pub use crate::state_machine::root_backup_read::{BackupAuthorityClaim,BackupAuthorityObservation,BackupSlotClaim,BackupStartedClaim,BackupVerifyClaim,BackupRangeClaim,BackupRangeSelection,CapturedWitnessPreflight};

mod root_recovery_collector;
mod root_control;
pub use root_control::{RootActorEnrollmentRequest,RootRecoveryControlAction,RootRecoveryControlRequest,OriginalRootAdministrator,RootRecoveryActorObservation};

impl RunningGroup {
 pub async fn read_worker_point(&self,root:&RunningGroup,coordinator:&RunningGroup,request:crate::state_machine::WorkerPointRequest,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerAuthorizedPoint,crate::state_machine::ReadFailure>{crate::state_machine::worker_registry_read::read_worker_point(&root.raft,&coordinator.raft,&self.raft,request,certificate,deadline,clock).await}
 pub async fn open_worker_list(&self,root:&RunningGroup,coordinator:&RunningGroup,request:crate::state_machine::WorkerListRequest,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>,permit:tokio::sync::OwnedSemaphorePermit)->Result<crate::state_machine::WorkerListSession,crate::state_machine::ReadFailure>{crate::state_machine::worker_registry_read::open_worker_list(&root.raft,&coordinator.raft,&self.raft,request,certificate,deadline,clock,permit).await}
 pub async fn next_worker_list(&self,root:&RunningGroup,coordinator:&RunningGroup,certificate:[u8;32],session:&mut crate::state_machine::WorkerListSession,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerRegistryPage,crate::state_machine::ReadFailure>{if session.route().group_id!=self.placement.group_id{return Err(crate::state_machine::ReadFailure::StaleRoute)}crate::state_machine::worker_registry_read::next_worker_list(&root.raft,&coordinator.raft,&self.raft,certificate,session,clock).await}
 pub async fn read_worker_watch(&self,root:&RunningGroup,coordinator:&RunningGroup,request:crate::state_machine::WorkerWatchRequest,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>,verify_cursor:impl FnOnce(&crate::state_machine::WorkerReadActorIdentity)->bool)->Result<crate::state_machine::WorkerAuthorizedWatch,crate::state_machine::ReadFailure>{crate::state_machine::worker_registry_read::read_worker_watch(&root.raft,&coordinator.raft,&self.raft,request,certificate,deadline,clock,verify_cursor).await}
 pub async fn verify_worker_telemetry(&self,root:&RunningGroup,coordinator:&RunningGroup,request:crate::state_machine::WorkerTelemetryRequest,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerPeerIdentityObservation,crate::state_machine::ReadFailure>{crate::state_machine::worker_peer_read::verify_worker_telemetry(&root.raft,&coordinator.raft,&self.raft,request,certificate,deadline,clock).await}
 pub async fn report_worker_soft_telemetry(&self,root:&RunningGroup,route:meta_protocol::command_model::MetaScopeRoute,worker_id:String,expected:meta_protocol::worker_model::WorkerFence,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<meta_protocol::worker_telemetry_model::WorkerSoftTelemetryStamp,crate::state_machine::ReadFailure>{crate::state_machine::worker_telemetry_read::report_worker_soft_telemetry(&root.raft,&self.raft,route,worker_id,expected,certificate,deadline,clock).await}
 pub async fn read_worker_soft_telemetry(&self,root:&RunningGroup,coordinator:&RunningGroup,route:meta_protocol::command_model::MetaScopeRoute,worker_id:String,certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerTelemetryReadAuthorization,crate::state_machine::ReadFailure>{crate::state_machine::worker_telemetry_read::read_worker_soft_telemetry(&root.raft,&coordinator.raft,&self.raft,route,worker_id,certificate,deadline,clock).await}
}
impl RunningGroup {
 pub async fn mutate_worker(&self,route:meta_protocol::command_model::MetaScopeRoute,intent:meta_protocol::worker_model::WorkerIntent,intent_sha256:[u8;32],certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<meta_protocol::command_model::TypedResponse,crate::state_machine::ReadFailure>{
  use crate::state_machine::{ReadFailure,worker_mutation_read::prepare_worker_mutation};use meta_protocol::{command_model::TypedCommand,worker_model::{WorkerAction,WorkerCommand}};
  if route.group_id!=self.placement.group_id||route.cluster_incarnation!=self.placement.cluster_incarnation||intent.scope_id!=route.scope_id||intent.absolute_deadline!=deadline.absolute||intent.digest().ok()!=Some(intent_sha256){return Err(ReadFailure::PermissionDenied)}
  let mut prepared=prepare_worker_mutation(&self.raft,route.clone(),certificate,deadline,clock.clone()).await?;if prepared.identity!=intent.identity{return Err(ReadFailure::PermissionDenied)}
  if let WorkerAction::Register{registration,..}=&intent.action{
   if !meta_state_machine::verify_inventory(&registration.capability_inventory).map_err(|_|ReadFailure::Unavailable)?{
    return Err(ReadFailure::PermissionDenied)
   }
  }
  let (mut deadline,mut clock)=(deadline,clock);
  let evidence=if prepared.evidence.is_none(){
   use meta_protocol::{receipt::admission::ReceiptAdmissionIntent,receipt::archive::retention::AdmissionDecision,state_model::OperationReceipt};
   let original=crate::state_machine::ReceiptAdmissionRequest{route:route.clone(),user_certificate:certificate,intent:Arc::new(ReceiptAdmissionIntent::WorkerMutation(intent.clone()))};
   let resolved=self.cold_receipt_admission(original,deadline,clock.clone()).await?;
   let (bounded,accumulated,latest)=resolved.finish_timing(deadline)?;deadline=bounded;clock=accumulated;
   if let AdmissionDecision::ExactReplay(OperationReceipt::Worker(receipt))=resolved.decision{return Ok(meta_protocol::command_model::TypedResponse::Worker(receipt))}
   if !matches!(resolved.decision,AdmissionDecision::ProvenNewOperation){return Err(ReadFailure::PermissionDenied)}
   if resolved.selected.actor.enrollment_revision!=prepared.authority.enrollment_revision||resolved.selected.actor.enrollment_sha256!=prepared.authority.enrollment_sha256||resolved.selected.actor.permanent_process_sha256!=prepared.authority.permanent_process_sha256||resolved.selected.archive.activation_version!=prepared.activation{return Err(ReadFailure::PermissionDenied)}
   prepared.observed=latest;resolved.evidence
  }else{prepared.evidence};
  let command=WorkerCommand{route,intent,intent_sha256,observed_at:prepared.observed,activation_version:prepared.activation,archive_evidence:evidence,authority:prepared.authority};command.validate().map_err(|_|ReadFailure::PermissionDenied)?;
  self.submit_root_control_command(TypedCommand::Worker(command),deadline,clock).await
 }
 pub async fn resolve_worker_operation(&self,route:meta_protocol::command_model::MetaScopeRoute,operation_id:Vec<u8>,digest:[u8;32],certificate:[u8;32],deadline:crate::state_machine::read_deadline::ReadDeadline,clock:Arc<dyn crate::state_machine::TrustedReadClock>)->Result<crate::state_machine::WorkerOperationStatus,crate::state_machine::ReadFailure>{if route.group_id!=self.placement.group_id||route.cluster_incarnation!=self.placement.cluster_incarnation||digest==[0;32]||meta_protocol::state_model::receipt_key(1,&route.scope_id,&operation_id).is_err(){return Err(crate::state_machine::ReadFailure::PermissionDenied)}{
  use crate::state_machine::{ReadFailure,WorkerOperationStatus};
  use meta_protocol::{receipt::admission::ReceiptAdmissionIntent,receipt::archive::retention::AdmissionDecision,state_model::OperationReceipt};
  let status=crate::state_machine::worker_mutation_read::resolve_worker_operation(&self.raft,route.clone(),certificate,operation_id.clone(),digest,deadline,clock.clone()).await?;
  if !matches!(status,WorkerOperationStatus::Unavailable){return Ok(status)}
  let request=crate::state_machine::ReceiptAdmissionRequest{route:route.clone(),user_certificate:certificate,intent:Arc::new(ReceiptAdmissionIntent::WorkerResolve{operation_id,intent_sha256:digest})};
  let result=self.cold_receipt_admission(request,deadline,clock).await?;
  result.finish_timing(deadline)?;
  match result.decision{
   AdmissionDecision::ExactReplay(OperationReceipt::Worker(r))=>Ok(WorkerOperationStatus::Receipt(r)),
   AdmissionDecision::ProvenNewOperation=>Ok(WorkerOperationStatus::KnownMissing{revision:crate::state_machine::WorkerReadRevision{route,activation_version:result.selected.archive.activation_version,generation:result.selected.archive.generation,applied:result.selected.archive.applied,observed_at:result.selected.observed,expires_at:result.selected.expires_at}}),
   AdmissionDecision::Conflict=>Err(ReadFailure::PermissionDenied),
   _=>Ok(WorkerOperationStatus::Unavailable),
  }
 }}
}

mod worker_private;
mod coordinator_membership;
mod coordinator_catalog;
mod execution_owner;
mod root_group;
mod source_bootstrap;
mod source_authority;
mod query_journal;
mod task_window;

mod directory_route;

mod coverage_extension;
pub use coverage_extension::{CoverageExtensionStartClaim,CoverageExtensionReconcileClaim,CoverageExtensionAuthorityClaim,CoverageExtensionAuthorityObservation,CoverageExtensionAdmitted,CoverageWitnessClaim,CoverageMaintenanceWork};

mod receipt_admission;
