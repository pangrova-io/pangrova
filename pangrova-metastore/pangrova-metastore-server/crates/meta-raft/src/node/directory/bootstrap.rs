//! Explicit current signed target bootstrap. Same physical GroupDb, log,
//! RaftReplica, Raft owner and proposal gate as existing root startup.
use crate::node::*;
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    group::provision::{
        GroupBootstrapMarker, QualifiedGroupProvision, RootGroupCommand,
        VerifiedPendingGroupBootstrap, GROUP_BOOTSTRAP_KEY,
    },
    root::directory::GroupDescriptor,
    storage::{PersistedLogId, PersistedMembership},
};
use meta_storage::Family;
use openraft::{
    entry::{EntryPayload, RaftEntry},
    storage::RaftLogReaderExt,
};
pub struct PreparedTargetBootstrap {
    prepared: PreparedGroup,
    expected: PersistedStoredMembership,
    verified: Arc<VerifiedPendingGroupBootstrap>,
    local_leaf: [u8; 32],
    process: Vec<u8>,
    initialize: bool,
}
pub struct RunningTargetBootstrap {
    pub group: Arc<RunningGroup>,
    pub initializer: Option<TargetInitializer>,
    pub bootstrap: TargetBootstrapProposer,
}
pub struct TargetInitializer {
    group: Arc<RunningGroup>,
    original: GroupBootstrapMarker,
    leaf: [u8; 32],
    process: Vec<u8>,
}
pub struct TargetBootstrapProposer {
    group: Arc<RunningGroup>,
    original: GroupBootstrapMarker,
    leaf: [u8; 32],
    process: Vec<u8>,
    expected: PersistedStoredMembership,
}
fn require_current(
    verified: &VerifiedPendingGroupBootstrap,
    placement: &GroupPlacementIdentity,
    leaf: [u8; 32],
    process: &[u8],
    now: InstantValue,
) -> io::Result<()> {
    let pending = verified.pending();
    let m = &pending.original.manifest;
    let before = pending
        .refreshed
        .as_ref()
        .map_or(m.not_before, |(_, r)| r.not_before);
    let node = m
        .descriptor
        .require_peer(placement.node_id, placement.storage_generation, leaf)
        .map_err(err)?;
    now.validate().map_err(err)?;
    if now < before
        || now >= pending.expires_at()
        || !node.voter
        || node.placement != *placement
        || node.process_incarnation != process
    {
        return Err(err(
            "current original target bootstrap authorization expired or foreign",
        ));
    }
    Ok(())
}
fn preflight(
    settings: GroupStorageConfig,
    verified: &VerifiedPendingGroupBootstrap,
) -> io::Result<PersistedStoredMembership> {
    let m = &verified.pending().original.manifest;
    let body = &m.body;
    settings.horizon.check(
        body.unreleased_max_log_entries
            .checked_sub(1)
            .ok_or_else(|| err("zero target log cap"))?,
        0,
    )?;
    let charge = u64::try_from(settings.entry.max_encoded_entry_bytes().map_err(err)?)
        .map_err(err)?
        .checked_add(8)
        .ok_or_else(|| err("target entry charge overflow"))?;
    // Mandatory membership0, election blank, typed target application, and
    // bounded one additional election. Further failures consume signed slack.
    if body.unreleased_max_log_entries < 4
        || body.unreleased_max_log_bytes
            < charge
                .checked_mul(4)
                .ok_or_else(|| err("target log reserve overflow"))?
        || body.max_group_records > settings.snapshot.max_records
        || body.max_group_bytes > settings.snapshot.max_stream_bytes
        || body.capability_set & !settings.entry.supported_features != 0
        || body.capability_set & !settings.snapshot.supported_features != 0
    {
        return Err(err(
            "signed target cap cannot cover actual initial bounded control or state",
        ));
    }
    m.expected_membership(settings.entry.membership)
        .map_err(err)
}
fn same_origin(actual: &GroupBootstrapMarker, original: &GroupBootstrapMarker) -> bool {
    let mut a = actual.clone();
    a.committed_at = None;
    a == *original
}
impl PreparedGroup {
    pub async fn prepare_new_target<N, F>(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        settings: GroupStorageConfig,
        raft_config: Arc<Config>,
        network: F,
        permits: Arc<Semaphore>,
        verified: Arc<VerifiedPendingGroupBootstrap>,
        leaf: [u8; 32],
        process: &[u8],
        now: InstantValue,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<PreparedTargetBootstrap>
    where
        N: RaftNetworkFactory<MetaConfig>,
        N::Network: NetSnapshot<MetaConfig, SnapshotData = SnapshotData>,
        F: FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<N>,
    {
        require_current(&verified, placement, leaf, process, now)?;
        let expected = preflight(settings, &verified)?;
        let (db, state) = RaftReplica::create_new_target(
            directory,
            placement,
            settings.log.batch,
            settings.entry,
            settings.apply,
            settings.snapshot,
            settings.runtime,
            permits.clone(),
            &verified,
            leaf,
            process,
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
        if prepared.startup != StartupRelation::Empty
            || prepared.membership.log_id.is_some()
            || prepared.target_marker.as_ref() != Some(verified.marker())
        {
            return Err(err(
                "fresh target does not have exact empty original marker",
            ));
        }
        Ok(PreparedTargetBootstrap {
            prepared,
            expected,
            verified,
            local_leaf: leaf,
            process: process.to_vec(),
            initialize: true,
        })
    }
    pub async fn resume_pending_target<N, F>(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        settings: GroupStorageConfig,
        raft_config: Arc<Config>,
        network: F,
        permits: Arc<Semaphore>,
        verified: Arc<VerifiedPendingGroupBootstrap>,
        leaf: [u8; 32],
        process: &[u8],
        now: InstantValue,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<PreparedTargetBootstrap>
    where
        N: RaftNetworkFactory<MetaConfig>,
        N::Network: NetSnapshot<MetaConfig, SnapshotData = SnapshotData>,
        F: FnOnce(PeerFrameGuard, PeerTransportLimits) -> io::Result<N>,
    {
        require_current(&verified, placement, leaf, process, now)?;
        let expected = preflight(settings, &verified)?;
        let id = crate::replica::physical_identity(placement)?;
        let directory = directory.clone();
        let batch = settings.log.batch;
        let permit = permits.clone().acquire_owned().await.map_err(err)?;
        let db = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            GroupDb::open_existing(&directory, &id, batch).map_err(err)
        })
        .await
        .map_err(err)??;
        if db
            .read(
                Family::HardState,
                meta_protocol::root::genesis::ROOT_GENESIS_KEY,
            )
            .map_err(err)?
            .is_some()
        {
            return Err(err("explicit target resume cannot open root owner"));
        }
        let raw = db
            .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
            .map_err(err)?
            .ok_or_else(|| err("original target marker absent"))?;
        let marker = GroupBootstrapMarker::decode(&raw).map_err(err)?;
        if !same_origin(&marker, verified.marker()) {
            return Err(err(
                "original target marker differs; never repair or recreate",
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
        if let Some(first) = log.try_get_log_entry(0).await.map_err(err)? {
            let EntryPayload::Membership(m) = &first.payload else {
                return Err(err("target first retained entry not membership"));
            };
            let actual = crate::codec::stored_from_library(
                &openraft::type_config::alias::StoredMembershipOf::<MetaConfig>::new(
                    Some(first.log_id()),
                    m.clone(),
                ),
            );
            if actual != expected {
                return Err(err("target first retained membership differs"));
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
        if !prepared
            .target_marker
            .as_ref()
            .is_some_and(|m| same_origin(m, verified.marker()))
            || prepared.membership.log_id.is_some() && prepared.membership != expected
        {
            return Err(err(
                "target recovered original marker or membership differs",
            ));
        }
        let initialize = prepared.startup == StartupRelation::Empty
            && prepared.membership.log_id.is_none()
            && prepared
                .target_marker
                .as_ref()
                .is_some_and(|m| m.committed_at.is_none());
        Ok(PreparedTargetBootstrap {
            prepared,
            expected,
            verified,
            local_leaf: leaf,
            process: process.to_vec(),
            initialize,
        })
    }
    pub fn authorize_existing_target(
        self,
        descriptor: &GroupDescriptor,
        qualified: &QualifiedGroupProvision,
        root_applied: PersistedLogId,
        leaf: [u8; 32],
        process: &[u8],
    ) -> io::Result<AuthorizedExistingGroup> {
        qualified
            .require_descriptor(descriptor, root_applied)
            .map_err(err)?;
        qualified
            .require_local_marker(
                self.target_marker
                    .as_ref()
                    .ok_or_else(|| err("original target marker absent"))?,
            )
            .map_err(err)?;
        let node = descriptor
            .require_peer(
                self.placement.node_id,
                self.placement.storage_generation,
                leaf,
            )
            .map_err(err)?;
        if node.placement != self.placement
            || node.process_incarnation != process
            || self.root_readiness_pending
        {
            return Err(err("current target local enrollment differs"));
        }
        let expected = PersistedStoredMembership {
            log_id: Some(descriptor.membership_log_id),
            membership: PersistedMembership {
                configs: descriptor.voter_configs.clone(),
                nodes: descriptor
                    .replica_nodes
                    .iter()
                    .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
                    .collect(),
            },
        };
        if self.membership != expected {
            return Err(err("target exact current committed membership differs"));
        }
        Ok(AuthorizedExistingGroup(self))
    }
}
impl PreparedTargetBootstrap {
    pub fn run(
        self,
        fresh: &VerifiedPendingGroupBootstrap,
        now: InstantValue,
    ) -> io::Result<RunningTargetBootstrap> {
        require_current(
            fresh,
            &self.prepared.placement,
            self.local_leaf,
            &self.process,
            now,
        )?;
        if fresh.marker() != self.verified.marker() {
            return Err(err(
                "current target authorization changed original marker during preparation",
            ));
        }
        let designated = self.initialize
            && self.prepared.placement.node_id
                == self.verified.pending().original.manifest.initializer;
        let expected = self.expected.clone();
        let group = self.prepared.run_owned(None, Some(expected));
        let original = self.verified.marker().clone();
        let initializer = designated.then(|| TargetInitializer {
            group: group.clone(),
            original: original.clone(),
            leaf: self.local_leaf,
            process: self.process.clone(),
        });
        let bootstrap = TargetBootstrapProposer {
            group: group.clone(),
            original,
            leaf: self.local_leaf,
            process: self.process,
            expected: self.expected,
        };
        Ok(RunningTargetBootstrap {
            group,
            initializer,
            bootstrap,
        })
    }
}
impl TargetInitializer {
    pub async fn initialize(
        self,
        fresh: &VerifiedPendingGroupBootstrap,
        now: InstantValue,
    ) -> io::Result<()> {
        require_current(fresh, self.group.placement(), self.leaf, &self.process, now)?;
        if fresh.marker() != &self.original
            || fresh.pending().original.manifest.initializer != self.group.placement.node_id
        {
            return Err(err(
                "current root proof differs from original designated target",
            ));
        }
        let actual = self
            .group
            .state
            .target_bootstrap_marker(self.group.receiver.db_for_startup())
            .await?
            .ok_or_else(|| err("target original marker absent"))?;
        if actual != self.original {
            return Err(err("original target marker consumed or differs"));
        }
        let members = fresh
            .pending()
            .original
            .manifest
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
impl TargetBootstrapProposer {
    pub async fn commit(
        self,
        fresh: &VerifiedPendingGroupBootstrap,
        now: InstantValue,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> io::Result<TypedResponse> {
        require_current(fresh, self.group.placement(), self.leaf, &self.process, now)?;
        if fresh.marker() != &self.original || deadline.absolute > fresh.pending().expires_at() {
            return Err(err("current target proposal proof or deadline differs"));
        }
        let actual = self
            .group
            .state
            .target_bootstrap_marker(self.group.receiver.db_for_startup())
            .await?
            .ok_or_else(|| err("target original marker absent"))?;
        if actual != self.original {
            return Err(err("original target bootstrap consumed or differs"));
        }
        self.group
            .require_current_membership(&self.expected)
            .await?;
        let command = TypedCommand::RootGroup(
            RootGroupCommand::target(&fresh.pending().original.manifest.body).map_err(err)?,
        );
        self.group
            .submit_root_control_command(command, deadline, clock)
            .await
            .map_err(|e| err(format!("{e:?}")))
    }
}

impl<A: PeerAuthorizer> PeerIngress<A> {
    /// The private peer service has authenticated this voter and fetched a
    /// current root observation. Read only this existing Raft owner's state.
    pub async fn local_target_applied(
        &self,
        descriptor: GroupDescriptor,
        qualified: QualifiedGroupProvision,
        root_applied: PersistedLogId,
        local: crate::replica::LocalRootRecoveryIdentity,
    ) -> io::Result<PersistedLogId> {
        crate::replica::directory::readiness::local_target_applied(
            &self.group.raft,
            self.group.placement.clone(),
            descriptor,
            qualified,
            root_applied,
            local,
        )
        .await
    }
}

impl RunningGroup {
    /// Exact persisted local target commit inspection; only the currently
    /// requalified same original pending proof may resolve its outcome.
    pub async fn target_bootstrap_status(
        &self,
        fresh: &VerifiedPendingGroupBootstrap,
        leaf: [u8; 32],
        process: &[u8],
        now: InstantValue,
    ) -> io::Result<Option<PersistedLogId>> {
        require_current(fresh, self.placement(), leaf, process, now)?;
        let actual = self
            .state
            .target_bootstrap_marker(self.receiver.db_for_startup())
            .await?
            .ok_or_else(|| err("original target marker absent"))?;
        if !same_origin(&actual, fresh.marker()) {
            return Err(err("current original target marker differs"));
        }
        Ok(actual.committed_at)
    }
    /// Cross-check the durable immutable target marker against the current
    /// qualified root directory witness, without a resettable pending proof.
    pub async fn require_qualified_target(
        &self,
        qualified: &QualifiedGroupProvision,
    ) -> io::Result<()> {
        let actual = self
            .state
            .target_bootstrap_marker(self.receiver.db_for_startup())
            .await?
            .ok_or_else(|| err("original target marker absent"))?;
        if actual.committed_at.is_none() {
            return Err(err("actual target bootstrap not committed"));
        }
        qualified.require_local_marker(&actual).map_err(err)
    }
}
