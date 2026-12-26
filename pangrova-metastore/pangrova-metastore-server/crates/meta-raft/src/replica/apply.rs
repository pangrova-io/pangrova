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
        let membership = decode_stored_membership(&membership_raw, self.entry_limits.membership)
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

    fn apply_one(&self, entry: EntryOf<MetaConfig>) -> io::Result<TypedResponse> {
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
            return self.corrupt("applied LogId gap, regression or duplicate index");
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
            return self.corrupt("root and target bootstrap markers coexist");
        }
        if let Some(raw) = &target_bootstrap_marker {
            let marker = GroupBootstrapMarker::decode(raw).map_err(ioerr)?;
            let body = marker.body().map_err(ioerr)?;
            if body.root_route.cluster_incarnation != self.placement.cluster_incarnation
                || body.target_group_id != self.placement.group_id
            {
                return self.corrupt("target bootstrap marker differs from actual placement");
            }
            if marker.committed_at.is_none() {
                if id.index() == 0 {
                    let EntryPayload::Membership(m) = &entry.payload else {
                        return self.corrupt("signed target first entry must be membership");
                    };
                    let actual = stored_from_library(&StoredMembershipOf::<MetaConfig>::new(
                        Some(id.clone()),
                        m.clone(),
                    ));
                    if marker
                        .require_initial_membership(&actual, self.entry_limits.membership)
                        .is_err()
                    {
                        return self.corrupt("signed target initial membership differs");
                    }
                } else if !matches!(
                    &entry.payload,
                    EntryPayload::Blank
                        | EntryPayload::Normal(TypedCommand::RootGroup(
                            RootGroupCommand::TargetBootstrap { .. }
                        ))
                ) {
                    return self.corrupt(
                        "uninitialized signed target can apply only its original bootstrap",
                    );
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
                    return self.corrupt("actual target has no qualified scoped recovery floor");
                }
                if matches!(
                    &entry.payload,
                    EntryPayload::Normal(TypedCommand::RootGroup(
                        RootGroupCommand::TargetBootstrap { .. }
                    ))
                ) {
                    return self.corrupt("original target bootstrap already committed");
                }
            }
        } else if matches!(
            &entry.payload,
            EntryPayload::Normal(TypedCommand::RootGroup(
                RootGroupCommand::TargetBootstrap { .. }
            ))
        ) {
            return self.corrupt("target bootstrap requires explicit physical target marker");
        }
        if let Some(raw) = &root_genesis_marker {
            let marker =
                meta_protocol::root::genesis::RootGenesisCommitment::decode(raw).map_err(ioerr)?;
            if marker.committed_at.is_none() {
                if id.index() == 0 {
                    let EntryPayload::Membership(m) = &entry.payload else {
                        return self.corrupt("signed root genesis initial entry is not membership");
                    };
                    let expected = stored_from_library(&StoredMembershipOf::<MetaConfig>::new(
                        Some(id.clone()),
                        m.clone(),
                    ));
                    if marker
                        .require_initial_membership(&expected, self.entry_limits.membership)
                        .is_err()
                    {
                        return self.corrupt("signed root initial membership mismatch");
                    }
                } else if !matches!(
                    &entry.payload,
                    EntryPayload::Blank
                        | EntryPayload::Normal(meta_protocol::command::TypedCommand::RootGenesis(
                            _
                        ))
                ) {
                    return self.corrupt("uninitialized signed root cannot apply other business or membership command");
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
                return self.corrupt("initial root cannot change membership or serve business before all signed voters applied genesis");
            } else if marker.retention_released.is_none()
                && matches!(&entry.payload, EntryPayload::Membership(_))
            {
                return self.corrupt(
                    "initial root cannot change membership before exact recovery retention release",
                );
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
                    self.apply_limits,
                    self.snapshot_limits,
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
                self.snapshot_limits,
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
                self.snapshot_limits,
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
                self.apply_limits,
                self.snapshot_limits,
            )?,
            EntryPayload::Normal(command) => meta_state_machine::stage(
                &view,
                selected.generation,
                command,
                log_from_library(&id),
                selected.applied.0.as_ref().map(log_from_library),
                &mut batch,
                self.apply_limits,
                self.snapshot_limits,
                self.entry_limits,
                self.crypto_provider()?,
            )?,
        };
        let applied_raw = log_from_library(&id).encode().map_err(ioerr)?;
        let membership_raw = stored_from_library(&membership)
            .encode(self.entry_limits.membership)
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
            CommitOutcome::CompareFailed => {
                self.corrupt("state owner observed concurrent durable generation/progress change")
            }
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
        result.0.selected(&view)?;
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
                inner.db.quarantine();
                Err(failure)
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
