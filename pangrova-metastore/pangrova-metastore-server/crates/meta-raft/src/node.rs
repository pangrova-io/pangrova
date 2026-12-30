//! Sole actual Raft construction/recovery owner. Transport is supplied by the
//! authenticated peer service; this module does not construct a fake network,
//! initialize membership, or infer group authority from a storage path.
pub use crate::recovery_floor::GroupRecoveryRuntime;
mod ingress;
pub use ingress::{PeerIngress, PeerSnapshotReceive, PeerTransportLimits};
mod metrics;
mod proposal;
#[cfg(test)]
pub(crate) use proposal::PROPOSAL_GATE_WAIT;
#[cfg(feature = "recovery-test-ledger")]
#[doc(hidden)]
pub mod recovery_observation;
mod archive {
    pub(super) mod admission;
    pub(super) mod coverage;
}
mod coordinator {
    pub(super) mod catalog;
    pub(super) mod membership;
}
mod directory {
    pub(super) mod bootstrap;
    pub(super) mod route;
}
mod execution {
    pub(super) mod owner;
}
mod query {
    pub(super) mod journal;
}
mod root {
    pub(super) mod backup;
    pub(super) mod control;
    pub(super) mod emergency;
    pub(super) mod group;
    pub(super) mod recovery;
}
mod source {
    pub(super) mod authority;
    pub(super) mod bootstrap;
}
mod shuffle;
mod task {
    pub(super) mod window;
}
mod worker {
    mod mutation;
    mod peer;
    mod registry;
    mod telemetry;
}
use crate::{
    codec::MetaConfig,
    live_horizon::LiveHorizon,
    log_store::{CanonicalLogCodec, LogStoreLimits, LogStoreReader, RaftLogStore, StartupRelation},
    peer::{PeerAuthorizer, PeerFrameGuard},
    replica::{
        ApplyLimits, PeerArchiveAuthority, RaftReplica, SnapshotData, SnapshotReceiver,
        SnapshotRuntimeLimits,
    },
    ActualRaft,
};
pub use directory::bootstrap::{
    PreparedTargetBootstrap, RunningTargetBootstrap, TargetBootstrapProposer, TargetInitializer,
};
use meta_protocol::{
    command::InstantValue, root::bootstrap::VerifiedRootBootstrap, snapshot::SnapshotLimits,
    state::GroupPlacementIdentity, storage::entry::EntryLimits, storage::PersistedStoredMembership,
};
use meta_storage::{GroupDb, GroupDirectory};
use openraft::{network::NetSnapshot, Config, Raft, RaftNetworkFactory};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

type ActualLog = RaftLogStore<MetaConfig, CanonicalLogCodec>;
type ActualLogReader = LogStoreReader<MetaConfig, CanonicalLogCodec>;
#[derive(Clone, Copy)]
pub struct GroupStorageConfig {
    pub entry: EntryLimits,
    pub apply: ApplyLimits,
    pub snapshot: SnapshotLimits,
    pub runtime: SnapshotRuntimeLimits,
    pub log: LogStoreLimits,
    pub horizon: LiveHorizon,
}
pub struct PreparedGroup {
    activity: Arc<metrics::Activity>,
    target_marker: Option<meta_protocol::group::provision::GroupBootstrapMarker>,
    log_read: ActualLogReader,
    root_readiness_pending: bool,
    startup: StartupRelation,
    raft: ActualRaft,
    placement: GroupPlacementIdentity,
    guard: PeerFrameGuard,
    receiver: SnapshotReceiver,
    limits: PeerTransportLimits,
    membership: meta_protocol::storage::PersistedStoredMembership,
    state: crate::replica::LocalReplicaReader,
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
    state: crate::replica::LocalReplicaReader,
}
/// Only exact authorized existing membership can produce a running owner.
pub struct AuthorizedExistingGroup(PreparedGroup);
pub struct PreparedRootBootstrap {
    prepared: PreparedGroup,
    verified: Arc<VerifiedRootBootstrap>,
    expected: PersistedStoredMembership,
    local_leaf: [u8; 32],
    allow_initialize: bool,
}
pub struct RunningRootBootstrap {
    pub group: Arc<RunningGroup>,
    pub initializer: Option<RootInitializer>,
    pub genesis: RootGenesisProposer,
    pub ready: RootReadyProposer,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootBootstrapStatus {
    Pending,
    Committed(meta_protocol::storage::PersistedLogId),
}
pub struct RootReadyProposer {
    group: Arc<RunningGroup>,
    verified: Arc<VerifiedRootBootstrap>,
}
pub struct RootGenesisProposer {
    group: Arc<RunningGroup>,
    verified: Arc<VerifiedRootBootstrap>,
    local_leaf: [u8; 32],
}
/// One use; only the designated exact signed node receives this handle.
pub struct RootInitializer {
    group: Arc<RunningGroup>,
    verified: Arc<VerifiedRootBootstrap>,
    local_leaf: [u8; 32],
}
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

impl PreparedGroup {
    /// Open only the trusted persisted placement; never create missing/empty
    /// DB as repair. The caller supplies the authoritative operator placement.
    pub async fn open_existing<N, F>(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        settings: GroupStorageConfig,
        raft_config: Arc<Config>,
        network: F,
        permits: Arc<Semaphore>,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<Self>
    where
        N: RaftNetworkFactory<MetaConfig>,
        N::Network: NetSnapshot<MetaConfig, SnapshotData = SnapshotData>,
        F: FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<N>,
    {
        let id = crate::replica::physical_identity(placement)?;
        // Physical reopen/recovery uses the actual shared host permit until drain.
        let owned_dir = directory.clone();
        let batch = settings.log.batch;
        let permit = permits.clone().acquire_owned().await.map_err(err)?;
        let db = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            GroupDb::open_existing(&owned_dir, &id, batch).map_err(err)
        })
        .await
        .map_err(err)??;
        let state = RaftReplica::claim(
            db.clone(),
            settings.log.batch,
            settings.entry,
            settings.apply,
            settings.snapshot,
            settings.runtime,
            permits.clone(),
            placement,
            recovery.crypto.clone(),
        )
        .await?;
        let log = ActualLog::open(
            db,
            CanonicalLogCodec::new(settings.entry),
            settings.log,
            permits,
        )
        .await?;
        Self::prepare_owned(
            placement,
            raft_config,
            network,
            log,
            state,
            settings.horizon,
            recovery,
        )
        .await
    }
    // Both unshared sole owners are consumed. Explicit creation/bootstrap
    // by the trusted directory owner must not be confused with existing open.
    pub(crate) async fn prepare_owned<N, F>(
        placement: &GroupPlacementIdentity,
        config: Arc<Config>,
        network: F,
        mut log: ActualLog,
        state: RaftReplica,
        horizon: LiveHorizon,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<Self>
    where
        N: RaftNetworkFactory<MetaConfig>,
        N::Network: NetSnapshot<MetaConfig, SnapshotData = SnapshotData>,
        F: FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<N>,
    {
        let guard = log.peer_guard(horizon, &config)?;
        let receiver = state
            .snapshot_receiver(config.snapshot_max_chunk_size)
            .await?;
        let limits = PeerTransportLimits::from_owners(guard, &receiver)?;
        // Exactly the same validated physical constraints drive the outbound
        // factory and inbound service. No second independently supplied spec.
        let network = network(guard, limits)?;
        log.verify_placement(placement).await?;
        log.verify_startup_state(&state).await?;
        log.arm_live(&state, horizon, recovery).await?;
        let log_read = log.reader();
        let state_read = state.local_reader();
        // Actual upstream recovers once here but starts no election/task.
        let raft = Raft::build(placement.node_id, config, network, log, state)
            .await
            .map_err(err)?;
        let startup = log_read.verify_startup_state(&state_read).await?;
        match startup {
            StartupRelation::Empty | StartupRelation::LocalConsistent => {}
            _ => {
                return Err(io::Error::other(
                    "Raft initial recovery did not converge exact durable boundary",
                ))
            }
        }
        let membership = state_read.membership_for(receiver.db_for_startup()).await?;
        let root_readiness_pending = state_read
            .root_readiness_pending(receiver.db_for_startup())
            .await?;
        let target_marker = state_read
            .target_bootstrap_marker(receiver.db_for_startup())
            .await?;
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
    pub fn authorize_existing(
        self,
        expected: &PersistedStoredMembership,
    ) -> io::Result<AuthorizedExistingGroup> {
        if self.target_marker.is_some() {
            return Err(err(
                "target group requires exact current qualified root witness",
            ));
        }
        if self.root_readiness_pending {
            return Err(io::Error::other(
                "root initial all-voter readiness pending; explicit signed recovery required",
            ));
        }
        if expected.log_id.is_none() || &self.membership != expected {
            return Err(io::Error::other(
                "recovered membership differs from authorized exact placement",
            ));
        }
        Ok(AuthorizedExistingGroup(self))
    }
    /// Existing root transport cannot depend on its own fresh quorum at
    /// startup. Use the same actual recovered local selected descriptor and
    /// durable full membership, actual local TLS certificate and enrollment.
    /// This is not a user/admin permission or fallback if another open fails.
    pub async fn authorize_existing_root(
        self,
        actual_leaf: [u8; 32],
        actual_process_incarnation: &[u8],
    ) -> io::Result<AuthorizedExistingGroup> {
        if self.root_readiness_pending {
            return Err(err("initial root all-voter readiness pending"));
        }
        let descriptor = self
            .state
            .current_root_descriptor(self.receiver.db_for_startup(), self.placement.clone())
            .await?;
        let own = descriptor
            .require_peer(
                self.placement.node_id,
                self.placement.storage_generation,
                actual_leaf,
            )
            .map_err(err)?;
        if own.placement != self.placement || own.process_incarnation != actual_process_incarnation
        {
            return Err(err(
                "current durable root process/certificate enrollment mismatch",
            ));
        }
        // Current root authority and exact local applied membership come
        // from the same actual selected state, independently of peers.
        let expected = PersistedStoredMembership {
            log_id: Some(descriptor.membership_log_id),
            membership: meta_protocol::storage::PersistedMembership {
                configs: descriptor.voter_configs,
                nodes: descriptor
                    .replica_nodes
                    .into_iter()
                    .map(|n| (n.placement.node_id, n.peer_endpoint))
                    .collect(),
            },
        };
        self.authorize_existing(&expected)
    }
    // Only sealed existing or explicit signed root bootstrap owners can run.
    fn run_owned(
        self,
        initial_root: Option<PersistedStoredMembership>,
        initial_target: Option<PersistedStoredMembership>,
    ) -> Arc<RunningGroup> {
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
    pub async fn prepare_new_root<N, F>(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        settings: GroupStorageConfig,
        raft_config: Arc<Config>,
        network: F,
        permits: Arc<Semaphore>,
        verified: Arc<VerifiedRootBootstrap>,
        genesis_command: &meta_protocol::root::genesis::RootGenesisCommand,
        actual_leaf: [u8; 32],
        actual_process_incarnation: &[u8],
        now: InstantValue,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<PreparedRootBootstrap>
    where
        N: RaftNetworkFactory<MetaConfig>,
        N::Network: NetSnapshot<MetaConfig, SnapshotData = SnapshotData>,
        F: FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<N>,
    {
        verified.require_current(now).map_err(err)?;
        verified
            .require_process(placement, actual_leaf, actual_process_incarnation)
            .map_err(err)?;
        if genesis_command.digest().map_err(err)? != verified.manifest().root_genesis_sha256 || {
            let body = genesis_command.body().map_err(err)?;
            body.group != verified.manifest().descriptor
                || body.operator_signer_sha256 != verified.signer_sha256()
                || body.unreleased_max_log_entries != verified.manifest().unreleased_max_log_entries
                || body.unreleased_max_log_bytes != verified.manifest().unreleased_max_log_bytes
        } {
            return Err(err("actual signed canonical genesis body differs"));
        }
        meta_state_machine::root::genesis::preflight(
            genesis_command,
            settings.apply,
            settings.snapshot,
            settings.log.batch,
        )?;
        settings.horizon.check(
            verified
                .manifest()
                .unreleased_max_log_entries
                .checked_sub(1)
                .ok_or_else(|| err("zero signed root log limit"))?,
            0,
        )?;
        let max = u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?)
            .map_err(err)?
            .checked_add(8)
            .ok_or_else(|| err("signed root log entry bound overflow"))?;
        let voters =
            u64::try_from(verified.manifest().descriptor.replica_nodes.len()).map_err(err)?;
        let known_control = 18u64
            .checked_add(voters)
            .ok_or_else(|| err("root required control roster overflow"))?
            .max(crate::log_store::repair_control_entries(1, voters, 0)?);
        if verified.manifest().unreleased_max_log_entries / 2 < known_control
            || verified.manifest().unreleased_max_log_bytes / 2
                < max
                    .checked_mul(known_control)
                    .ok_or_else(|| err("root control reserve overflow"))?
        {
            return Err(err("signed root log cap cannot reserve actual complete initial and continual recovery control chain"));
        }
        let expected = verified
            .manifest()
            .expected_membership(settings.entry.membership)
            .map_err(err)?;
        let (db, state) = RaftReplica::create_new_root(
            directory,
            placement,
            settings.log.batch,
            settings.entry,
            settings.apply,
            settings.snapshot,
            settings.runtime,
            permits.clone(),
            &verified,
            actual_leaf,
            actual_process_incarnation,
            now,
            recovery.crypto.clone(),
        )
        .await?;
        let log = ActualLog::open(
            db,
            CanonicalLogCodec::new(settings.entry),
            settings.log,
            permits,
        )
        .await?;
        let prepared = Self::prepare_owned(
            placement,
            raft_config,
            network,
            log,
            state,
            settings.horizon,
            recovery,
        )
        .await?;
        if prepared.startup != StartupRelation::Empty || prepared.membership.log_id.is_some() {
            return Err(io::Error::other(
                "fresh signed root unexpectedly initialized",
            ));
        }
        Ok(PreparedRootBootstrap {
            prepared,
            verified,
            expected,
            local_leaf: actual_leaf,
            allow_initialize: true,
        })
    }

    /// Explicit signed recovery of an originally provisioned pending root.
    /// Existing physical identity/marker and exact genesis membership must
    /// match. An unknown initializer ACK never triggers re-initialization:
    /// only a provably empty local Raft log/vote/applied owner permits it.
    pub async fn resume_pending_root<N, F>(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        settings: GroupStorageConfig,
        raft_config: Arc<Config>,
        network: F,
        permits: Arc<Semaphore>,
        verified: Arc<VerifiedRootBootstrap>,
        genesis_command: &meta_protocol::root::genesis::RootGenesisCommand,
        actual_leaf: [u8; 32],
        actual_process_incarnation: &[u8],
        now: InstantValue,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<PreparedRootBootstrap>
    where
        N: RaftNetworkFactory<MetaConfig>,
        N::Network: NetSnapshot<MetaConfig, SnapshotData = SnapshotData>,
        F: FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<N>,
    {
        use meta_protocol::root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY};
        use meta_storage::Family;
        use openraft::{
            entry::{EntryPayload, RaftEntry},
            storage::RaftLogReaderExt,
        };
        use sha2::{Digest, Sha256};
        verified.require_current(now).map_err(err)?;
        verified
            .require_process(placement, actual_leaf, actual_process_incarnation)
            .map_err(err)?;
        if genesis_command.digest().map_err(err)? != verified.manifest().root_genesis_sha256 || {
            let body = genesis_command.body().map_err(err)?;
            body.group != verified.manifest().descriptor
                || body.operator_signer_sha256 != verified.signer_sha256()
                || body.unreleased_max_log_entries != verified.manifest().unreleased_max_log_entries
                || body.unreleased_max_log_bytes != verified.manifest().unreleased_max_log_bytes
        } {
            return Err(err("actual signed canonical genesis body differs"));
        }
        meta_state_machine::root::genesis::preflight(
            genesis_command,
            settings.apply,
            settings.snapshot,
            settings.log.batch,
        )?;
        settings.horizon.check(
            verified
                .manifest()
                .unreleased_max_log_entries
                .checked_sub(1)
                .ok_or_else(|| err("zero signed root log limit"))?,
            0,
        )?;
        let max = u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?)
            .map_err(err)?
            .checked_add(8)
            .ok_or_else(|| err("signed root log entry bound overflow"))?;
        let voters =
            u64::try_from(verified.manifest().descriptor.replica_nodes.len()).map_err(err)?;
        let known_control = 18u64
            .checked_add(voters)
            .ok_or_else(|| err("root required control roster overflow"))?
            .max(crate::log_store::repair_control_entries(1, voters, 0)?);
        if verified.manifest().unreleased_max_log_entries / 2 < known_control
            || verified.manifest().unreleased_max_log_bytes / 2
                < max
                    .checked_mul(known_control)
                    .ok_or_else(|| err("root control reserve overflow"))?
        {
            return Err(err("signed root log cap cannot reserve actual complete initial and continual recovery control chain"));
        }
        let expected = verified
            .manifest()
            .expected_membership(settings.entry.membership)
            .map_err(err)?;
        let membership_sha256: [u8; 32] =
            Sha256::digest(expected.encode(settings.entry.membership).map_err(err)?).into();
        let id = crate::replica::physical_identity(placement)?;
        let owned = directory.clone();
        let batch = settings.log.batch;
        let permit = permits.clone().acquire_owned().await.map_err(err)?;
        let db = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let db = GroupDb::open_existing(&owned, &id, batch).map_err(err)?;
            let raw = db
                .read(Family::HardState, ROOT_GENESIS_KEY)
                .map_err(err)?
                .ok_or_else(|| io::Error::other("original pending root marker absent"))?;
            let marker = RootGenesisCommitment::decode(&raw).map_err(err)?;
            Ok::<_, io::Error>((db, marker))
        })
        .await
        .map_err(err)??;
        let (db, marker) = db;
        if marker.ready.is_some()
            || marker.signed_manifest_sha256 != verified.body_sha256()
            || marker.operator_signer_sha256 != verified.signer_sha256()
            || marker.root_genesis_sha256 != verified.manifest().root_genesis_sha256
            || marker.initial_membership_sha256 != membership_sha256
            || marker.unreleased_max_log_entries != verified.manifest().unreleased_max_log_entries
            || marker.unreleased_max_log_bytes != verified.manifest().unreleased_max_log_bytes
        {
            return Err(io::Error::other(
                "existing root is not exact original unreleased genesis",
            ));
        }
        let state = RaftReplica::claim(
            db.clone(),
            batch,
            settings.entry,
            settings.apply,
            settings.snapshot,
            settings.runtime,
            permits.clone(),
            placement,
            recovery.crypto.clone(),
        )
        .await?;
        let mut log = ActualLog::open(
            db,
            CanonicalLogCodec::new(settings.entry),
            settings.log,
            permits,
        )
        .await?;
        // If a pending root already has an un-applied retained genesis entry,
        // it must be the exact signed first membership, not another roster.
        if let Some(first) = log.try_get_log_entry(0).await.map_err(err)? {
            let EntryPayload::Membership(m) = &first.payload else {
                return Err(io::Error::other(
                    "pending root retained genesis is not membership",
                ));
            };
            let actual = crate::codec::stored_from_library(
                &openraft::type_config::alias::StoredMembershipOf::<MetaConfig>::new(
                    Some(first.log_id()),
                    m.clone(),
                ),
            );
            if actual != expected {
                return Err(io::Error::other(
                    "pending root retained genesis membership differs",
                ));
            }
        }
        let prepared = Self::prepare_owned(
            placement,
            raft_config,
            network,
            log,
            state,
            settings.horizon,
            recovery,
        )
        .await?;
        if prepared.membership.log_id.is_some() && prepared.membership != expected {
            return Err(io::Error::other(
                "pending root recovered membership differs",
            ));
        }
        let allow_initialize =
            prepared.startup == StartupRelation::Empty && prepared.membership.log_id.is_none();
        Ok(PreparedRootBootstrap {
            prepared,
            verified,
            expected,
            local_leaf: actual_leaf,
            allow_initialize,
        })
    }
}
impl AuthorizedExistingGroup {
    pub fn run(self) -> Arc<RunningGroup> {
        self.0.run_owned(None, None)
    }
}
impl PreparedRootBootstrap {
    /// Starts the same exact peer-only group. Only the designated initializer
    /// receives the one-use command handle; other voters wait for replication.
    pub fn run(self) -> RunningRootBootstrap {
        let designated = self.allow_initialize
            && self.prepared.placement.node_id == self.verified.manifest().initializer_node_id;
        let expected = self.expected.clone();
        let group = self.prepared.run_owned(Some(expected), None);
        let initializer = designated.then(|| RootInitializer {
            group: group.clone(),
            verified: self.verified.clone(),
            local_leaf: self.local_leaf,
        });
        let genesis = RootGenesisProposer {
            group: group.clone(),
            verified: self.verified.clone(),
            local_leaf: self.local_leaf,
        };
        let ready = RootReadyProposer {
            group: group.clone(),
            verified: self.verified,
        };
        RunningRootBootstrap {
            group,
            initializer,
            genesis,
            ready,
        }
    }
}
impl RootInitializer {
    /// Actual OpenRaft initializer. Unknown completion is never retried by
    /// this consuming handle, and ordinary reopen never calls initialize.
    pub async fn initialize(self, now: InstantValue) -> io::Result<()> {
        self.verified.require_current(now).map_err(err)?;
        self.verified
            .require_local(self.group.placement(), self.local_leaf)
            .map_err(err)?;
        if self.group.bootstrap_marker_status(&self.verified).await? != RootBootstrapStatus::Pending
        {
            return Err(io::Error::other("root genesis is no longer pending"));
        }
        if self.group.placement.node_id != self.verified.manifest().initializer_node_id {
            return Err(io::Error::other(
                "not exact signed designated root initializer",
            ));
        }
        let members = self
            .verified
            .manifest()
            .descriptor
            .replica_nodes
            .iter()
            .map(|node| {
                (
                    node.placement.node_id,
                    openraft::impls::BasicNode {
                        addr: node.peer_endpoint.clone(),
                    },
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        self.group.raft.initialize(members).await.map_err(err)
    }
}
impl RootGenesisProposer {
    /// Actual committed RootGenesis proposal, not an out-of-band seed.
    /// The same signed canonical digest and exact original initial membership
    /// are checked before proposal and independently by deterministic apply.
    /// This handle is consumed even on an unknown reply; resolve via marker.
    pub async fn commit(
        self,
        command: meta_protocol::root::genesis::RootGenesisCommand,
        now: InstantValue,
    ) -> io::Result<meta_protocol::command::TypedResponse> {
        self.verified.require_current(now).map_err(err)?;
        self.verified
            .require_local(self.group.placement(), self.local_leaf)
            .map_err(err)?;
        if command.digest().map_err(err)? != self.verified.manifest().root_genesis_sha256
            || command.body().map_err(err)?.group != self.verified.manifest().descriptor
        {
            return Err(io::Error::other(
                "canonical root genesis differs from signed enrollment",
            ));
        }
        if self.group.bootstrap_marker_status(&self.verified).await? != RootBootstrapStatus::Pending
        {
            return Err(io::Error::other(
                "root genesis already consumed; inspect original durable marker",
            ));
        }
        let expected = self
            .group
            .initial_root
            .as_ref()
            .ok_or_else(|| io::Error::other("missing initial root membership witness"))?;
        self.group.require_current_membership(expected).await?;
        self.group
            .submit_root_command(meta_protocol::command::TypedCommand::RootGenesis(command))
            .await
    }
}
impl RootReadyProposer {
    /// Only the trusted initial root host can submit the internal all-voter
    /// Ready proof. The exact original marker, current full descriptor,
    /// actual local applied frontier and all expected voter identities are
    /// compared again before the independent deterministic commit.
    pub async fn declare_ready(
        self,
        proof: meta_protocol::root::genesis::RootGenesisReadyProof,
    ) -> io::Result<meta_protocol::command::TypedResponse> {
        let marker = self
            .group
            .state
            .root_genesis_marker(self.group.receiver.db_for_startup())
            .await?;
        if marker.ready.is_some()
            || marker.signed_manifest_sha256 != self.verified.body_sha256()
            || marker.root_genesis_sha256 != self.verified.manifest().root_genesis_sha256
        {
            return Err(err(
                "original root readiness commitment changed or consumed",
            ));
        }
        let id = marker
            .committed_at
            .ok_or_else(|| err("root genesis not committed"))?;
        let ack = self
            .group
            .root_genesis_local_ack(
                marker.signed_manifest_sha256,
                marker.root_genesis_sha256,
                marker.initial_membership_sha256,
                id,
            )
            .await?;
        proof
            .require(
                &marker,
                &self.verified.manifest().descriptor,
                ack.local_applied,
            )
            .map_err(err)?;
        let command = meta_protocol::root::genesis::RootGenesisReadyCommand::from_proof(&proof)
            .map_err(err)?;
        self.group
            .submit_root_command(meta_protocol::command::TypedCommand::RootGenesisReady(
                command,
            ))
            .await
    }
}
impl RunningGroup {
    /// Host maintenance: two short actual local state-worker calls with
    /// external original provider hydration strictly BETWEEN them. Neither
    /// Raft callback waits on reverse root ReadIndex or provider I/O.
    pub async fn hydrate_current_recovery_floor(
        &self,
        deadline: crate::replica::ReadDeadline,
    ) -> io::Result<bool> {
        let plan = tokio::time::timeout_at(
            deadline.end,
            self.raft.with_state_machine(move |sm| {
                Box::pin(async move { sm.plan_floor_hydration(deadline).await })
            }),
        )
        .await
        .map_err(err)?
        .map_err(err)??;
        let Some(plan) = plan else { return Ok(false) };
        let prepared = plan.execute().await?;
        tokio::time::timeout_at(
            deadline.end,
            self.raft.with_state_machine(move |sm| {
                Box::pin(async move { sm.publish_floor_hydration(prepared).await })
            }),
        )
        .await
        .map_err(err)?
        .map_err(err)??;
        Ok(true)
    }
    /// Current locally durable root membership for consensus transport only.
    pub async fn local_root_peer_descriptor(
        &self,
    ) -> io::Result<meta_protocol::root::directory::GroupDescriptor> {
        use openraft::async_runtime::WatchReceiver;

        // A retained group may outlive its Raft core. A stopped core can
        // only veto the read. Membership still comes from the pinned view.
        let metrics = self.raft.metrics();
        let require_running = || {
            if metrics.borrow_watched().running_state.is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "root Raft node stopped",
                ));
            }
            Ok(())
        };
        require_running()?;
        let (descriptor, _) = self
            .state
            .root_transport(self.receiver.db_for_startup(), self.placement.clone())
            .await?;
        require_running()?;
        Ok(descriptor)
    }
    /// Actual fresh root directory barrier for non-root consensus routing.
    pub async fn read_directory_group(
        &self,
        group: Vec<u8>,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<meta_protocol::root::directory::GroupDescriptor, crate::replica::ReadFailure> {
        crate::replica::read_directory_group(&self.raft, group, deadline, clock).await
    }

    /// Actual current directory scope, not a caller-selected endpoint.
    pub async fn read_directory_scope(
        &self,
        scope: Vec<u8>,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<meta_protocol::root::directory::ScopeRoute, crate::replica::ReadFailure> {
        crate::replica::read_directory_scope(&self.raft, scope, deadline, clock).await
    }

    /// Same actual root-selected qualified witness for trusted colocated
    /// owner startup. The local host supplies its enrolled TLS/process
    /// identity, and the pinned root view checks both root and target nodes.
    pub async fn current_colocated_placement(
        &self,
        requester: GroupPlacementIdentity,
        process: Vec<u8>,
        leaf: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::DirectoryPlacementObservation, crate::replica::ReadFailure> {
        crate::replica::read_authorized_directory_placement(
            &self.raft,
            requester,
            process.clone(),
            leaf,
            self.placement.clone(),
            process,
            leaf,
            crate::replica::DirectoryPlacementMode::Current,
            deadline,
            clock,
        )
        .await
    }

    /// A read-only local observation. This stream carries no quorum proof
    /// and must never substitute for an authorized ReadIndex.
    pub fn metrics(
        &self,
    ) -> openraft::type_config::alias::WatchReceiverOf<MetaConfig, openraft::RaftMetrics<MetaConfig>>
    {
        self.raft.metrics()
    }
    pub fn placement(&self) -> &GroupPlacementIdentity {
        &self.placement
    }
    pub async fn root_genesis_local_ack(
        &self,
        signed: [u8; 32],
        genesis: [u8; 32],
        membership: [u8; 32],
        id: meta_protocol::storage::PersistedLogId,
    ) -> io::Result<meta_protocol::root::genesis::RootGenesisAppliedAck> {
        crate::replica::local_root_genesis_ack(
            &self.raft,
            &self.placement,
            signed,
            genesis,
            membership,
            id,
        )
        .await
    }

    /// Exact same local durable cell determines the one-way transition
    /// from signed initial peer enrollment to committed directory authority.
    /// No signed fallback is permitted after consumption or on corruption.
    pub async fn bootstrap_marker_status(
        &self,
        verified: &VerifiedRootBootstrap,
    ) -> io::Result<RootBootstrapStatus> {
        use sha2::{Digest, Sha256};
        let expected = self
            .initial_root
            .as_ref()
            .ok_or_else(|| io::Error::other("not an explicit signed root startup owner"))?;
        let membership_sha256: [u8; 32] =
            Sha256::digest(expected.encode(self.limits.entry.membership).map_err(err)?).into();
        let marker = self
            .state
            .root_genesis_marker(self.receiver.db_for_startup())
            .await?;
        if marker.signed_manifest_sha256 != verified.body_sha256()
            || marker.root_genesis_sha256 != verified.manifest().root_genesis_sha256
            || marker.initial_membership_sha256 != membership_sha256
            || marker.unreleased_max_log_entries != verified.manifest().unreleased_max_log_entries
            || marker.unreleased_max_log_bytes != verified.manifest().unreleased_max_log_bytes
        {
            return Err(io::Error::other(
                "actual root genesis marker differs from exact original signed enrollment",
            ));
        }
        Ok(match marker.committed_at {
            None => RootBootstrapStatus::Pending,
            Some(id) => RootBootstrapStatus::Committed(id),
        })
    }
    fn require_initial_append(
        &self,
        request: &openraft::raft::AppendEntriesRequest<MetaConfig>,
    ) -> io::Result<()> {
        use openraft::entry::{EntryPayload, RaftEntry};
        if self.initial_root.is_none() && self.initial_target.is_none() {
            return Ok(());
        }
        if request.prev_log_id.is_some() {
            return Ok(());
        }
        let Some(first) = request.entries.first() else {
            return Ok(());
        };
        let EntryPayload::Membership(membership) = &first.payload else {
            return Err(io::Error::other(
                "signed initial first entry must be exact initial membership",
            ));
        };
        let actual =
            crate::codec::stored_from_library(&openraft::type_config::alias::StoredMembershipOf::<
                MetaConfig,
            >::new(
                Some(first.log_id()), membership.clone()
            ));
        if let Some(expected) = &self.initial_root {
            if &actual != expected {
                return Err(io::Error::other("signed root initial membership differs"));
            }
        }
        if let Some(expected) = &self.initial_target {
            if &actual != expected {
                return Err(io::Error::other("signed target initial membership differs"));
            }
        }
        Ok(())
    }
    /// Pending initial membership is observed from the actual selected state,
    /// not the proposed initial roster. Any other applied membership denies.
    /// A local leadership observation is admission guidance only; the
    /// actual client_write still decides and no stale leader grants success.
    pub async fn is_local_leader(&self) -> bool {
        self.raft.current_leader().await == Some(self.placement.node_id)
    }
    pub async fn root_genesis_initial_membership_hash(
        &self,
        verified: &VerifiedRootBootstrap,
    ) -> io::Result<[u8; 32]> {
        self.bootstrap_marker_status(verified).await?;
        Ok(self
            .state
            .root_genesis_marker(self.receiver.db_for_startup())
            .await?
            .initial_membership_sha256)
    }
    pub async fn root_genesis_ready(&self, verified: &VerifiedRootBootstrap) -> io::Result<bool> {
        self.bootstrap_marker_status(verified).await?;
        Ok(!self
            .state
            .root_readiness_pending(self.receiver.db_for_startup())
            .await?)
    }
    pub async fn initial_membership_applied(&self) -> io::Result<bool> {
        let expected = self
            .initial_root
            .as_ref()
            .ok_or_else(|| io::Error::other("not signed initial root owner"))?;
        let current = self
            .state
            .membership_for(self.receiver.db_for_startup())
            .await?;
        if current.log_id.is_none() {
            return Ok(false);
        }
        if &current != expected {
            return Err(io::Error::other(
                "actual initial root membership differs from signature",
            ));
        }
        Ok(true)
    }
    pub async fn initial_target_membership_applied(&self) -> io::Result<bool> {
        let expected = self
            .initial_target
            .as_ref()
            .ok_or_else(|| io::Error::other("not signed initial target owner"))?;
        let current = self
            .state
            .membership_for(self.receiver.db_for_startup())
            .await?;
        if current.log_id.is_none() {
            return Ok(false);
        }
        if &current != expected {
            return Err(io::Error::other(
                "actual initial target membership differs from signature",
            ));
        }
        Ok(true)
    }
    /// Exact actual applied committed membership at the same local state
    /// owner. Caller must first obtain the current authorized directory
    /// membership; an ordinary startup/readiness flag is not that authority.
    pub async fn require_current_membership(
        &self,
        expected: &meta_protocol::storage::PersistedStoredMembership,
    ) -> io::Result<()> {
        let actual = self
            .state
            .membership_for(self.receiver.db_for_startup())
            .await?;
        if expected.log_id.is_none() || &actual != expected {
            return Err(io::Error::other(
                "actual current committed membership differs from authority",
            ));
        }
        Ok(())
    }
    /// Exact internal actor read, not a detached grant; service uses actual TLS.
    pub async fn read_current_execution_anchor(
        &self,
        root: &RunningGroup,
        registry: &RunningGroup,
        request: crate::replica::AnchorRequest,
        certificate_sha256: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> crate::replica::AnchorOutcome {
        crate::replica::read_authorized_current_anchor(
            &root.raft,
            &registry.raft,
            &self.raft,
            request,
            certificate_sha256,
            deadline,
            clock,
        )
        .await
    }

    /// Actual service binds the one authenticated peer authority at assembly,
    /// not on each RPC, and receives only the peer methods, not raw Raft.
    pub fn bind_peer_authority<A: PeerAuthorizer>(
        self: &Arc<Self>,
        authority: A,
        archive_authority: Arc<dyn PeerArchiveAuthority>,
    ) -> PeerIngress<A> {
        PeerIngress {
            group: self.clone(),
            authority,
            archive_authority,
        }
    }
    /// Leadership is endpoint discovery only; the actual root ReadIndex
    /// below (local or authenticated remote) establishes provider authority.
    pub async fn observed_leader(&self) -> Option<u64> {
        self.raft.current_leader().await
    }
    pub async fn current_backup_provider(
        &self,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> io::Result<(
        meta_protocol::storage::PersistedLogId,
        meta_protocol::receipt::archive::transfer::ProviderIdentity,
    )> {
        let scope = self
            .read_directory_scope(
                meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE.to_vec(),
                deadline,
                clock.clone(),
            )
            .await
            .map_err(|e| io::Error::other(format!("{e:?}")))?;
        let actor = crate::replica::root::control::read_current_root_actor(
            &self.raft,
            scope.binding().map_err(err)?,
            certificate,
            meta_protocol::root::directory::RootActorRole::BackupProvider,
            deadline,
            clock,
        )
        .await
        .map_err(|e| io::Error::other(format!("{e:?}")))?;
        if actor.enrollment.allowed_scopes.as_slice()
            != [meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE.to_vec()]
        {
            return Err(io::Error::other(
                "provider original root role scope differs",
            ));
        }
        Ok((
            actor.applied,
            meta_protocol::receipt::archive::transfer::ProviderIdentity {
                certificate_sha256: actor.enrollment.certificate_sha256,
                enrollment_revision: actor.enrollment_revision,
                enrollment_sha256: actor.enrollment_sha256,
                process_sha256: actor.permanent_process_sha256,
            },
        ))
    }

    /// Short local selected recovery facts. No external provider network on
    /// the serial state worker; the fixed provider session owns that phase.
    pub async fn root_backup_session_facts(
        &self,
        local: crate::replica::LocalRootRecoveryIdentity,
        peer: Option<crate::peer::VerifiedPeer>,
        manifest: [u8; 32],
        released_floor: bool,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> io::Result<crate::replica::RootBackupSessionFacts> {
        crate::replica::root_backup_session_cut(
            &self.raft,
            self.placement.clone(),
            local,
            peer,
            manifest,
            released_floor,
            self.limits.snapshot,
            clock,
            deadline,
        )
        .await
    }

    /// Actual leader capture under the same verified current root role,
    /// unselected physical SnapshotOwner artifact (no independent selector).
    pub async fn capture_root_backup(
        &self,
        credential: [u8; 32],
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        window: crate::replica::read::deadline::RecoveryMaintenanceWindow,
        deadline: crate::replica::ReadDeadline,
        chunk: usize,
    ) -> io::Result<crate::replica::RootRecoveryCapture> {
        crate::replica::capture_ready_root(
            &self.raft,
            &self.placement,
            credential,
            clock,
            window,
            deadline,
            chunk,
        )
        .await
    }
    pub async fn root_backup_recovery_status(
        &self,
        credential: [u8; 32],
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        deadline: crate::replica::ReadDeadline,
    ) -> io::Result<crate::replica::RootBackupRecoveryStatus> {
        let result = crate::replica::recovery_status(
            &self.raft,
            self.placement.clone(),
            credential,
            clock,
            deadline,
            self.limits.snapshot,
        )
        .await;
        #[cfg(feature = "recovery-test-ledger")]
        recovery_observation::record(&result);
        result
    }
    pub async fn reopen_root_backup_capture(
        &self,
        plan: crate::replica::RootBackupPlan,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        deadline: crate::replica::ReadDeadline,
        chunk: usize,
    ) -> io::Result<Option<crate::replica::RootRecoveryCapture>> {
        let placement = self.placement.clone();
        tokio::time::timeout_at(
            deadline.end,
            self.raft.with_state_machine(move |sm| {
                Box::pin(async move {
                    sm.reopen_root_backup_capture(placement, plan, clock, deadline, chunk)
                        .await
                })
            }),
        )
        .await
        .map_err(err)?
        .map_err(err)?
    }

    /// Existing sole root proposal owner and exact originally captured scope.
    /// No network or provider call under the proposal gate.
    pub async fn submit_root_backup_action(
        &self,
        plan: &crate::replica::RootBackupPlan,
        action: meta_protocol::receipt::archive::backup::RootBackupAction,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        deadline: crate::replica::ReadDeadline,
    ) -> io::Result<crate::replica::RootBackupActionResult> {
        let now = clock.now()?;
        deadline
            .check(now, None)
            .map_err(|_| io::Error::other("root backup deadline"))?;
        let command = plan.command(&action, now)?;
        let (id, response) = self
            .submit_root_control_with_id(command, deadline, clock)
            .await
            .map_err(|e| io::Error::other(format!("root backup outcome unknown: {e:?}")))?;
        match response {
            meta_protocol::command::TypedResponse::ArchiveControl {
                applied_revision,
                sequence,
                outcome,
            } if applied_revision == id.index && sequence == plan.sequence() => {
                Ok(crate::replica::RootBackupActionResult { id, outcome })
            }
            _ => Err(io::Error::other("root backup exact typed result differs")),
        }
    }

    /// Actual cluster recovery, bounded; callers must still establish
    /// request-time authorized leader ReadIndex before returning data.
    pub async fn wait_for_recovery(&self, timeout: Duration) -> io::Result<()> {
        if timeout.is_zero() {
            return Err(io::Error::other(
                "finite positive recovery timeout required",
            ));
        }
        self.raft
            .wait_for_recovery(Some(timeout))
            .await
            .map_err(err)?;
        Ok(())
    }
    pub async fn shutdown(&self) -> io::Result<()> {
        self.raft.shutdown().await.map_err(err)
    }
    // Tests exercise actual same factory using the existing three-replica
    // in-process peer fixture. No production peer/client raw-handle exposure.
    #[cfg(test)]
    pub(crate) fn qualification_raft(&self) -> ActualRaft {
        self.raft.clone()
    }
}

pub use crate::replica::archive::provider::ReceiptIndexPathClaim;
pub use crate::replica::root::backup::{
    BackupAuthorityClaim, BackupAuthorityObservation, BackupRangeClaim, BackupRangeSelection,
    BackupSlotClaim, BackupStartedClaim, BackupVerifyClaim, CapturedWitnessPreflight,
};
pub use root::backup::{BackupPutAdmission, ReceiptRetirementWork};
pub use root::emergency::{OriginalEmergencyReceipt, SignedRootEmergencyIntent};

pub use root::control::{
    OriginalRootAdministrator, RootActorEnrollmentRequest, RootRecoveryActorObservation,
    RootRecoveryControlAction, RootRecoveryControlRequest,
};

pub use archive::coverage::{
    CoverageExtensionAdmitted, CoverageExtensionAuthorityClaim,
    CoverageExtensionAuthorityObservation, CoverageExtensionReconcileClaim,
    CoverageExtensionStartClaim, CoverageMaintenanceWork, CoverageWitnessClaim,
};
