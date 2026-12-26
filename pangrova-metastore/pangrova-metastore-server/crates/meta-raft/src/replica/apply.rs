//! Isolated actual MetaConfig apply stream core. Only a single state owner
//! claims the shared physical GroupDb. Snapshot selection uses the same
//! generation/serialization boundary; no alternate store or public ingress.
use crate::codec::{
    decode_stored_membership, encode_entry, log_from_library, log_to_library, stored_from_library,
    MetaConfig,
};
use futures_util::{Stream, StreamExt};
use meta_protocol::{
    command::TypedResponse,
    state::{
        decode_active_generation, ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY, LAST_APPLIED_KEY,
    },
    storage::entry::EntryLimits,
    storage::PersistedLogId,
};
use meta_state_machine::{ApplyError, CommittedCapacity};
use meta_storage::{AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, ReadView};
use openraft::{
    entry::{EntryPayload, RaftEntry},
    storage::EntryResponder,
    type_config::alias::{EntryOf, LogIdOf, StoredMembershipOf},
    OptionalSend,
};
use std::{
    io,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::Semaphore;

fn error(message: &'static str) -> io::Error {
    io::Error::other(message)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub(super) type Applied = (Option<LogIdOf<MetaConfig>>, StoredMembershipOf<MetaConfig>);

pub(crate) struct ApplyCore(Arc<Inner>);
impl Clone for ApplyCore {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
pub(super) struct Inner {
    pub(super) db: GroupDb,
    pub(super) placement: meta_protocol::state::GroupPlacementIdentity,
    pub(super) live: OnceLock<crate::live_horizon::LiveHorizon>,
    pub(super) live_recovery: OnceLock<crate::recovery_floor::GroupRecoveryRuntime>,
    crypto: OnceLock<Arc<rustls::crypto::CryptoProvider>>,
    pub(super) limits: BatchLimits,
    pub(super) entry_limits: EntryLimits,
    pub(super) apply_limits: meta_state_machine::ApplyLimits,
    pub(super) snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
    permits: Arc<Semaphore>,
    gate: Mutex<()>,
}
pub(super) struct Selected {
    pub(super) generation: u64,
    pub(super) selector_raw: Vec<u8>,
    pub(super) applied_raw: Option<Vec<u8>>,
    pub(super) membership_raw: Vec<u8>,
    pub(super) applied: Applied,
}
impl Inner {
    /// The same actual host-injected original crypto provider is bound
    /// before Raft::build/replay. A signed command never obtains a default.
    pub(super) fn crypto_provider(&self) -> io::Result<&rustls::crypto::CryptoProvider> {
        self.crypto
            .get()
            .map(Arc::as_ref)
            .ok_or_else(|| error("actual selected signature crypto provider not armed"))
    }

    pub(super) fn corrupt<T>(&self, msg: &'static str) -> io::Result<T> {
        self.db.quarantine();
        Err(error(msg))
    }

    pub(super) fn selected(&self, view: &ReadView<'_>) -> io::Result<Selected> {
        // Both metadata values and all logical reads are from one pinned view.
        // Active generation and membership must have been explicitly provisioned.
        let Some(selector_raw) = view
            .read(Family::HardState, ACTIVE_GENERATION_KEY)
            .map_err(ioerr)?
        else {
            return self.corrupt("missing explicit active state generation");
        };
        let generation = decode_active_generation(&selector_raw).map_err(|_| {
            self.db.quarantine();
            error("invalid durable active state generation")
        })?;
        let applied_raw = view
            .read(Family::HardState, LAST_APPLIED_KEY)
            .map_err(ioerr)?;
        let Some(membership_raw) = view
            .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
            .map_err(ioerr)?
        else {
            return self.corrupt("missing explicitly provisioned applied membership");
        };
        let id = applied_raw
            .as_ref()
            .map(|bytes| PersistedLogId::decode(bytes).map(log_to_library))
            .transpose()
            .map_err(|_| {
                self.db.quarantine();
                error("invalid durable applied LogId")
            })?;
        let membership = decode_stored_membership(
            &membership_raw,
            meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS,
        )
        .map_err(|_| {
            self.db.quarantine();
            error("invalid durable applied membership")
        })?;
        // No membership beyond apply is written by this persistent implementation.
        // Upstream's membership-ahead/recovery allowances belong to retained-log
        // recovery, not an excuse to publish an inconsistent active generation.
        if let Some(member_id) = membership.log_id() {
            if id.as_ref().is_none_or(|applied| {
                member_id.index() > applied.index()
                    || (member_id.index() == applied.index() && member_id != applied)
            }) {
                return self.corrupt("durable applied membership disagrees with applied boundary");
            }
        }
        Ok(Selected {
            generation,
            selector_raw,
            applied_raw,
            membership_raw,
            applied: (id, membership),
        })
    }

    fn apply_one(&self, entry: EntryOf<MetaConfig>) -> Result<TypedResponse, ApplyError> {
        if let Some(horizon) = self.live.get() {
            horizon.check_id(&entry.log_id)?;
        }
        self.db.check_healthy().map_err(ioerr)?;
        // Validate the actual typed entry through the canonical model's exact limits.
        encode_entry(&entry, self.entry_limits).map_err(ioerr)?;
        let view = self.db.read_view().map_err(ioerr)?;
        let selected = self.selected(&view)?;
        let id = entry.log_id();
        // Production state machine requires exact contiguous committed index.
        // Upstream direct sparse test fixture calls are not a reason to
        // skip an unknown committed business effect. Actual unmodified
        // Suite incompatibility is reported, not bypassed.
        let next = match &selected.applied.0 {
            None => Some(0),
            Some(old) => old.index().checked_add(1),
        };
        if next != Some(id.index()) || selected.applied.0.as_ref().is_some_and(|old| id < *old) {
            return Err(ApplyError::corrupt(
                "applied LogId gap, regression or duplicate index",
            ));
        }
        let mut batch = AtomicBatch::new(self.limits);
        let root_genesis_marker = view
            .read(
                Family::HardState,
                meta_protocol::root::genesis::ROOT_GENESIS_KEY,
            )
            .map_err(ioerr)?;
        use meta_protocol::command::TypedCommand;
        use meta_protocol::group::provision::{
            GroupBootstrapMarker, RootGroupCommand, GROUP_BOOTSTRAP_KEY,
        };
        let target_bootstrap_marker = view
            .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
            .map_err(ioerr)?;
        if root_genesis_marker.is_some() && target_bootstrap_marker.is_some() {
            return Err(ApplyError::corrupt(
                "root and target bootstrap markers coexist",
            ));
        }
        if let Some(raw) = &target_bootstrap_marker {
            let marker = GroupBootstrapMarker::decode(raw).map_err(ioerr)?;
            let body = marker.body().map_err(ioerr)?;
            if body.root_route.cluster_incarnation != self.placement.cluster_incarnation
                || body.target_group_id != self.placement.group_id
            {
                return Err(ApplyError::corrupt(
                    "target bootstrap marker differs from actual placement",
                ));
            }
            if marker.committed_at.is_none() {
                if id.index() == 0 {
                    let EntryPayload::Membership(m) = &entry.payload else {
                        return Err(ApplyError::corrupt(
                            "signed target first entry must be membership",
                        ));
                    };
                    let actual = stored_from_library(&StoredMembershipOf::<MetaConfig>::new(
                        Some(id.clone()),
                        m.clone(),
                    ));
                    if marker
                        .require_initial_membership(
                            &actual,
                            meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS,
                        )
                        .is_err()
                    {
                        return Err(ApplyError::corrupt(
                            "signed target initial membership differs",
                        ));
                    }
                } else if !matches!(
                    &entry.payload,
                    EntryPayload::Blank
                        | EntryPayload::Normal(TypedCommand::RootGroup(
                            RootGroupCommand::TargetBootstrap { .. }
                        ))
                ) {
                    return Err(ApplyError::corrupt(
                        "uninitialized signed target can apply only its original bootstrap",
                    ));
                }
            } else {
                // Initial local target commitment does not authorize a user
                // scope or compaction. The real target scope-transfer/floor
                // owner must supply its own qualified state before enabling
                // ordinary commands or membership changes, never a fallback.
                let floor_key =
                    meta_protocol::group::floor::group_recovery_floor_key(selected.generation)
                        .map_err(ioerr)?;
                if view
                    .read(Family::State, &floor_key)
                    .map_err(ioerr)?
                    .is_none()
                    && !matches!(&entry.payload, EntryPayload::Blank)
                {
                    return Err(ApplyError::corrupt(
                        "actual target has no qualified scoped recovery floor",
                    ));
                }
                if matches!(
                    &entry.payload,
                    EntryPayload::Normal(TypedCommand::RootGroup(
                        RootGroupCommand::TargetBootstrap { .. }
                    ))
                ) {
                    return Err(ApplyError::corrupt(
                        "original target bootstrap already committed",
                    ));
                }
            }
        } else if matches!(
            &entry.payload,
            EntryPayload::Normal(TypedCommand::RootGroup(
                RootGroupCommand::TargetBootstrap { .. }
            ))
        ) {
            return Err(ApplyError::corrupt(
                "target bootstrap requires explicit physical target marker",
            ));
        }
        if let Some(raw) = &root_genesis_marker {
            let marker =
                meta_protocol::root::genesis::RootGenesisCommitment::decode(raw).map_err(ioerr)?;
            if marker.committed_at.is_none() {
                if id.index() == 0 {
                    let EntryPayload::Membership(m) = &entry.payload else {
                        return Err(ApplyError::corrupt(
                            "signed root genesis initial entry is not membership",
                        ));
                    };
                    let expected = stored_from_library(&StoredMembershipOf::<MetaConfig>::new(
                        Some(id.clone()),
                        m.clone(),
                    ));
                    if marker
                        .require_initial_membership(
                            &expected,
                            meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS,
                        )
                        .is_err()
                    {
                        return Err(ApplyError::corrupt(
                            "signed root initial membership mismatch",
                        ));
                    }
                } else if !matches!(
                    &entry.payload,
                    EntryPayload::Blank
                        | EntryPayload::Normal(meta_protocol::command::TypedCommand::RootGenesis(
                            _
                        ))
                ) {
                    return Err(ApplyError::corrupt("uninitialized signed root cannot apply other business or membership command"));
                }
            } else if marker.ready.is_none()
                && !matches!(
                    &entry.payload,
                    EntryPayload::Blank
                        | EntryPayload::Normal(
                            meta_protocol::command::TypedCommand::RootGenesis(_)
                                | meta_protocol::command::TypedCommand::RootGenesisReady(_)
                        )
                )
            {
                return Err(ApplyError::corrupt("initial root cannot change membership or serve business before all signed voters applied genesis"));
            } else if marker.retention_released.is_none()
                && matches!(&entry.payload, EntryPayload::Membership(_))
            {
                return Err(ApplyError::corrupt(
                    "initial root cannot change membership before exact recovery retention release",
                ));
            }
        }

        batch
            .compare(
                Family::HardState,
                ACTIVE_GENERATION_KEY,
                Some(&selected.selector_raw),
            )
            .map_err(ioerr)?;
        batch
            .compare(
                Family::HardState,
                LAST_APPLIED_KEY,
                selected.applied_raw.as_deref(),
            )
            .map_err(ioerr)?;
        batch
            .compare(
                Family::HardState,
                APPLIED_MEMBERSHIP_KEY,
                Some(&selected.membership_raw),
            )
            .map_err(ioerr)?;
        let membership = match &entry.payload {
            EntryPayload::Membership(m) => {
                StoredMembershipOf::<MetaConfig>::new(Some(id.clone()), m.clone())
            }
            _ => selected.applied.1.clone(),
        };
        // The one original typed command planner reads this exact generation's
        // route/owner/receipt state and stages canonical mutations in this batch.
        let response = match &entry.payload {
            EntryPayload::Blank | EntryPayload::Membership(_) => TypedResponse::ControlApplied {
                applied_revision: id.index(),
            },
            EntryPayload::Normal(meta_protocol::command::TypedCommand::RootGenesis(command)) => {
                meta_state_machine::root::genesis::stage(
                    &view,
                    selected.generation,
                    command,
                    log_from_library(&id),
                    &stored_from_library(&selected.applied.1),
                    &mut batch,
                )?
            }
            EntryPayload::Normal(meta_protocol::command::TypedCommand::RootGenesisReady(
                command,
            )) => meta_state_machine::root::genesis::stage_ready(
                &view,
                selected.generation,
                command,
                log_from_library(&id),
                selected.applied.0.as_ref().map(log_from_library),
                &stored_from_library(&selected.applied.1),
                &mut batch,
            )?,
            EntryPayload::Normal(meta_protocol::command::TypedCommand::RootGenesisRetention(
                command,
            )) => meta_state_machine::root::genesis::stage_retention(
                &view,
                selected.generation,
                command,
                log_from_library(&id),
                selected.applied.0.as_ref().map(log_from_library),
                &stored_from_library(&selected.applied.1),
                &mut batch,
            )?,
            EntryPayload::Normal(TypedCommand::RootGroup(RootGroupCommand::TargetBootstrap {
                canonical_body,
            })) => meta_state_machine::root::group::stage_target(
                &view,
                selected.generation,
                canonical_body,
                log_from_library(&id),
                &stored_from_library(&selected.applied.1),
                &self.placement,
                &mut batch,
            )?,
            EntryPayload::Normal(command) => meta_state_machine::stage(
                &view,
                selected.generation,
                command,
                log_from_library(&id),
                selected.applied.0.as_ref().map(log_from_library),
                &mut batch,
                self.crypto_provider()?,
            )?,
        };
        let applied_raw = log_from_library(&id).encode().map_err(ioerr)?;
        let membership_raw = stored_from_library(&membership)
            .encode(meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS)
            .map_err(ioerr)?;
        batch
            .put(Family::HardState, LAST_APPLIED_KEY, &applied_raw)
            .map_err(ioerr)?;
        batch
            .put(Family::HardState, APPLIED_MEMBERSHIP_KEY, &membership_raw)
            .map_err(ioerr)?;
        drop(view);
        match self.db.commit(batch).map_err(ioerr)? {
            CommitOutcome::Applied => Ok(response),
            CommitOutcome::CompareFailed => Err(ApplyError::corrupt(
                "state owner observed concurrent durable generation/progress change",
            )),
        }
    }
}

impl ApplyCore {
    pub(crate) fn claim(
        db: GroupDb,
        limits: BatchLimits,
        entry_limits: EntryLimits,
        apply_limits: meta_state_machine::ApplyLimits,
        snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
        permits: Arc<Semaphore>,
        placement: meta_protocol::state::GroupPlacementIdentity,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<Self> {
        db.require_identity(&super::physical_identity(&placement)?)
            .map_err(ioerr)?;
        db.require_limits(limits).map_err(ioerr)?;
        apply_limits.require_physical(limits, entry_limits.membership.max_payload_bytes)?;
        db.claim_state_owner().map_err(ioerr)?;
        let result = Self(Arc::new(Inner {
            db,
            placement,
            live: OnceLock::new(),
            live_recovery: OnceLock::new(),
            crypto: OnceLock::from(crypto),
            limits,
            entry_limits,
            apply_limits,
            snapshot_limits,
            permits,
            gate: Mutex::new(()),
        }));
        // Fail closed before serving against an unprovisioned/invalid generation.
        let view = result.0.db.read_view().map_err(ioerr)?;
        let selected = result.0.selected(&view)?;
        let a = snapshot_limits.membership;
        let b = entry_limits.membership;
        if decode_stored_membership(&selected.membership_raw, entry_limits.membership).is_err()
            || a.max_configs != b.max_configs
            || a.max_voters_per_config != b.max_voters_per_config
            || a.max_nodes != b.max_nodes
            || a.max_endpoint_bytes != b.max_endpoint_bytes
            || a.max_payload_bytes != b.max_payload_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local membership limits cannot cover committed membership",
            ));
        }
        let capacity = CommittedCapacity::from_view(&view, selected.generation).map_err(ioerr)?;
        capacity.require_local(apply_limits, snapshot_limits, entry_limits, limits)?;
        drop(view);
        Ok(result)
    }

    pub(super) async fn run<T, F>(&self, f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        let owned = self.0.clone();
        let permit = owned.permits.clone().acquire_owned().await.map_err(ioerr)?;
        let failure_check = owned.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _guard = owned.gate.lock().map_err(|_| {
                owned.db.quarantine();
                error("state owner serialization gate poisoned")
            })?;
            f(&owned)
        })
        .await
        .map_err(|e| {
            failure_check.db.quarantine();
            ioerr(e)
        })?
    }

    /// The original state gate and physical semaphore, with the one stream
    /// deadline checked in both queues and on the owned blocking worker.
    /// Only the fixed ingress validation/selected-aware artifact GC uses this.
    pub(super) async fn run_snapshot_stream<T, F>(
        &self,
        deadline: &mut super::read::deadline::SnapshotStreamDeadline,
        f: F,
    ) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> io::Result<T> + Send + 'static,
    {
        let owned = self.0.clone();
        let permit = deadline.acquire(owned.permits.clone()).await?;
        let failure_check = owned.clone();
        let mut worker = (*deadline).clone();
        let (result, observed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _guard = loop {
                worker.check()?;
                match owned.gate.try_lock() {
                    Ok(guard) => break guard,
                    Err(std::sync::TryLockError::Poisoned(_)) => {
                        owned.db.quarantine();
                        return Err(error("state owner serialization gate poisoned"));
                    }
                    Err(std::sync::TryLockError::WouldBlock) => std::thread::sleep(
                        worker
                            .deadline()
                            .remaining_monotonic()
                            .min(std::time::Duration::from_millis(1)),
                    ),
                }
            };
            worker.check()?;
            let result = f(&owned)?;
            worker.check()?;
            Ok::<_, io::Error>((result, worker))
        })
        .await
        .map_err(|e| {
            failure_check.db.quarantine();
            ioerr(e)
        })??;
        *deadline = observed;
        deadline.check()?;
        Ok(result)
    }

    pub(super) fn host_permits(&self) -> Arc<Semaphore> {
        self.0.permits.clone()
    }
    pub(crate) async fn applied_state(&self) -> io::Result<Applied> {
        self.run(|inner| {
            let view = inner.db.read_view().map_err(ioerr)?;
            Ok(inner.selected(&view)?.applied)
        })
        .await
    }

    async fn apply_durable(&self, entry: EntryOf<MetaConfig>) -> io::Result<TypedResponse> {
        self.run(move |inner| match inner.apply_one(entry) {
            Ok(value) => Ok(value),
            Err(failure) => {
                if failure.quarantines() {
                    inner.db.quarantine();
                }
                Err(failure.into_io())
            }
        })
        .await
    }

    /// Test only: observe the actual same durable response immediately before
    /// the real trait responder is sent. No alternate state or apply logic.
    #[cfg(test)]
    pub(super) async fn qualification_apply_one(
        &self,
        entry: EntryOf<MetaConfig>,
    ) -> io::Result<TypedResponse> {
        self.apply_durable(entry).await
    }

    /// Exact actual RaftStateMachine::apply signature. The later outer
    /// RaftReplica also implements the original same-DB snapshot generation
    /// lifecycle; no placeholder install or unsupported-success path exists.
    pub(crate) async fn apply<Strm>(&self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = Result<EntryResponder<MetaConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            let response = self.apply_durable(entry).await?;
            // GroupDb synchronous WAL WriteBatch was durable before this
            // point. On unknown physical result, no response; original
            // recovery owner reopens and resolves the exact receipt/progress.
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_common::digest::sha256;
    use meta_protocol::{
        command::MetaScopeRoute,
        group::provision::{GroupBootstrapBody, GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY},
        root::directory::ROOT_DIRECTORY_SCOPE,
        snapshot::SnapshotLimits,
        state::{
            encode_active_generation, GroupPlacementIdentity, ACTIVE_GENERATION_KEY,
            APPLIED_MEMBERSHIP_KEY, LAST_APPLIED_KEY,
        },
        storage::entry::EntryLimits,
        storage::{
            MembershipLimits, PersistedLogId, PersistedMembership, PersistedStoredMembership,
        },
    };
    use meta_state_machine::ApplyLimits;
    use meta_storage::{
        AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory, StorageIdentity,
    };
    use openraft::{
        impls::{BasicNode, Membership},
        type_config::alias::StoredMembershipOf,
    };
    use std::{
        collections::{BTreeMap, BTreeSet},
        ffi::OsStr,
        fs,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };
    use tokio::sync::Semaphore;

    static ID: AtomicU64 = AtomicU64::new(1);

    struct TempGroup {
        root: std::path::PathBuf,
        directory: GroupDirectory,
    }
    impl TempGroup {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "meta-apply-capacity-test-{}-{}",
                std::process::id(),
                ID.fetch_add(1, Ordering::Relaxed)
            ));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&root).unwrap();
            let root = fs::canonicalize(root).unwrap();
            let directory = GroupDirectory::new(&root, OsStr::new("db")).unwrap();
            Self { root, directory }
        }
    }
    impl Drop for TempGroup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    struct Config {
        batch: BatchLimits,
        entry: EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
    }
    fn config(local: u8) -> Config {
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 16,
            max_nodes: if local == 1 { 8 } else { 32 },
            max_endpoint_bytes: 1024,
            max_payload_bytes: if local == 1 { 8192 } else { 32768 },
        };
        let features = if local == 1 {
            meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
        } else {
            meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                | meta_protocol::command::FEATURE_RENEW_OWNED
                | meta_protocol::coordinator::FEATURE_COORDINATOR
        };
        let (max_anchors, max_receipt_bytes, scan_records, scan_bytes) = if local == 1 {
            (8, 32768, 64, 1024 * 1024)
        } else {
            (16, 65536, 128, 2 * 1024 * 1024)
        };
        Config {
            batch: BatchLimits::new(
                if local == 1 { 128 } else { 256 },
                16384,
                if local == 1 { 512 * 1024 } else { 1024 * 1024 },
                if local == 1 {
                    16 * 1024 * 1024
                } else {
                    32 * 1024 * 1024
                },
            )
            .unwrap(),
            entry: EntryLimits {
                max_entry_payload_bytes: 2 * 1024 * 1024 + 256,
                max_command_bytes: 2 * 1024 * 1024,
                membership,
                supported_features: features,
            },
            apply: ApplyLimits {
                max_anchors,
                max_receipt_bytes,
                scan_records,
                scan_bytes,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 65536,
                max_records: if local == 1 { 512 } else { 1024 },
                max_stream_bytes: if local == 1 {
                    1024 * 1024
                } else {
                    2 * 1024 * 1024
                },
                max_key_bytes: if local == 1 { 8192 } else { 16375 },
                max_value_bytes: if local == 1 {
                    2 * 1024 * 1024
                } else {
                    4 * 1024 * 1024
                },
            },
        }
    }

    fn placement() -> GroupPlacementIdentity {
        GroupPlacementIdentity {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"target-group".to_vec(),
            node_id: 1,
            storage_generation: 1,
        }
    }
    fn initial_entry() -> EntryOf<MetaConfig> {
        let membership = Membership::new(
            vec![BTreeSet::from([1])],
            BTreeMap::from([(
                1,
                BasicNode {
                    addr: "node:1".into(),
                },
            )]),
        )
        .unwrap();
        openraft::impls::Entry {
            log_id: log_to_library(PersistedLogId {
                term: 0,
                node_id: 1,
                index: 0,
            }),
            payload: EntryPayload::Membership(membership),
        }
    }
    fn marker(entry: &EntryOf<MetaConfig>) -> (GroupBootstrapBody, GroupBootstrapMarker) {
        let EntryPayload::Membership(m) = &entry.payload else {
            panic!("fixture membership");
        };
        let log_id = log_from_library(&entry.log_id);
        let stored = stored_from_library(&StoredMembershipOf::<MetaConfig>::new(
            Some(entry.log_id.clone()),
            m.clone(),
        ));
        let initial_membership_sha256 = sha256(
            &stored
                .encode(meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS)
                .unwrap(),
        );
        let body = GroupBootstrapBody {
            root_route: MetaScopeRoute {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"root-group".to_vec(),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: 1,
                authority_epoch: 1,
            },
            target_group_id: b"target-group".to_vec(),
            descriptor_sha256: [1; 32],
            initial_membership_sha256,
            capability_set: meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
                | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
                | meta_protocol::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            max_group_records: 512,
            max_group_bytes: 1024 * 1024,
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 16 * 1024 * 1024,
        };
        let marker = GroupBootstrapMarker {
            root_created: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            },
            root_group_id: body.root_route.group_id.clone(),
            manifest_sha256: [3; 32],
            body_sha256: body.digest().unwrap(),
            canonical_body: body.canonical_bytes().unwrap(),
            initial_membership: log_id,
            initial_membership_sha256,
            unreleased_max_log_entries: body.unreleased_max_log_entries,
            unreleased_max_log_bytes: body.unreleased_max_log_bytes,
            committed_at: None,
        };
        (body, marker)
    }
    fn prepare(
        temp: &TempGroup,
        cfg: &Config,
        marker: &GroupBootstrapMarker,
    ) -> (GroupDb, GroupPlacementIdentity, Arc<Semaphore>) {
        let p = placement();
        let identity: StorageIdentity = crate::replica::physical_identity(&p).unwrap();
        let db = GroupDb::create_new(&temp.directory, &identity, cfg.batch).unwrap();
        let empty = PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: Vec::new(),
                nodes: Vec::new(),
            },
        };
        let mut batch = AtomicBatch::new(cfg.batch);
        batch
            .put(
                Family::HardState,
                ACTIVE_GENERATION_KEY,
                &encode_active_generation(1).unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::HardState,
                APPLIED_MEMBERSHIP_KEY,
                &empty
                    .encode(meta_state_machine::PROTOCOL_MEMBERSHIP_LIMITS)
                    .unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::HardState,
                GROUP_BOOTSTRAP_KEY,
                &marker.encode().unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        (db, p, Arc::new(Semaphore::new(2)))
    }
    fn crypto() -> Arc<rustls::crypto::CryptoProvider> {
        Arc::new(rustls::crypto::aws_lc_rs::default_provider())
    }
    fn claim(
        db: GroupDb,
        cfg: &Config,
        p: GroupPlacementIdentity,
        permits: Arc<Semaphore>,
    ) -> io::Result<ApplyCore> {
        ApplyCore::claim(
            db,
            cfg.batch,
            cfg.entry,
            cfg.apply,
            cfg.snapshot,
            permits,
            p,
            crypto(),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn same_committed_entry_produces_identical_response_and_state_across_local_configs() {
        let entry = initial_entry();
        let (_, marker) = marker(&entry);
        let mut results = Vec::new();
        for local in [1u8, 2u8] {
            let temp = TempGroup::new();
            let cfg = config(local);
            let (db, p, permits) = prepare(&temp, &cfg, &marker);
            let core = claim(db.clone(), &cfg, p, permits).unwrap();
            let response = core.qualification_apply_one(entry.clone()).await.unwrap();
            assert_eq!(
                response,
                TypedResponse::ControlApplied {
                    applied_revision: 0
                }
            );
            let view = db.read_view().unwrap();
            let applied = view.read(Family::HardState, LAST_APPLIED_KEY).unwrap();
            let membership = view
                .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
                .unwrap();
            results.push((response, applied, membership));
            drop(view);
            drop(core);
            drop(db);
            drop(temp);
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[0].0, results[1].0);
        assert_eq!(results[0].1, results[1].1);
        assert_eq!(results[0].2, results[1].2);
    }

    #[test]
    fn low_local_capacity_fails_at_claim_before_apply() {
        let entry = initial_entry();
        let (_, marker) = marker(&entry);
        let temp = TempGroup::new();
        let mut cfg = config(1);
        cfg.snapshot.max_records = 256;
        let (db, p, permits) = prepare(&temp, &cfg, &marker);
        let failure = claim(db, &cfg, p, permits).err().expect("claim must fail");
        assert!(
            failure.to_string().contains("committed group capacity"),
            "{failure}"
        );

        let temp = TempGroup::new();
        let mut low_batch = config(2);
        low_batch.batch = BatchLimits::new(8, 16384, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let (db, p, permits) = prepare(&temp, &low_batch, &marker);
        let failure = claim(db, &low_batch, p, permits)
            .err()
            .expect("low batch must fail at claim");
        let message = failure.to_string();
        assert!(
            message.contains("committed")
                || message.contains("page")
                || message.contains("physical limits"),
            "{message}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn corrupt_selected_state_triggers_apply_corruption_and_quarantine() {
        let entry = initial_entry();
        let (_, marker) = marker(&entry);
        let temp = TempGroup::new();
        let cfg = config(2);
        let (db, p, permits) = prepare(&temp, &cfg, &marker);
        let handle = db.clone();
        let core = claim(db, &cfg, p, permits).unwrap();
        let mut batch = AtomicBatch::new(cfg.batch);
        batch
            .put(Family::HardState, ACTIVE_GENERATION_KEY, b"corrupt")
            .unwrap();
        assert_eq!(handle.commit(batch).unwrap(), CommitOutcome::Applied);
        let failure = core
            .qualification_apply_one(entry)
            .await
            .expect_err("corrupt selected state must fail");
        assert!(
            failure.to_string().contains("generation") || failure.to_string().contains("corrupt")
        );
        assert!(handle.check_healthy().is_err());
    }
}
