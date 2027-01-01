//! Read local admission and startup facts from the original apply owner.
use super::err as ioerr;
use crate::{
    codec::{log_from_library, stored_from_library, MetaConfig},
    replica::{apply::ApplyCore, read::deadline::ReadDeadline, RaftReplica},
};
use meta_protocol::state::{ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY, LAST_APPLIED_KEY};
use meta_storage::{AtomicBatch, Family, GroupDb};
use openraft::type_config::alias::LogIdOf;
use std::{io, sync::Arc};

fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}

/// Reads local replica facts for startup, admission and receipt retention.
/// These facts do not authorize a client read or replace a quorum barrier.
#[derive(Clone)]
pub(crate) struct LocalReplicaReader(ApplyCore);
impl LocalReplicaReader {
    pub(crate) async fn receipt_provider_authority(
        &self,
        expected: GroupDb,
    ) -> io::Result<(
        Arc<dyn crate::replica::ReceiptAdmissionAuthority>,
        Arc<dyn crate::replica::TrustedReadClock>,
    )> {
        self.0
            .run(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("receipt provider physical state owner changed"));
                }
                let runtime = inner.live_recovery.get().ok_or_else(|| {
                    err("current original receipt provider authority unavailable")
                })?;
                let admission: Arc<dyn crate::replica::ReceiptAdmissionAuthority> =
                    runtime.authority.clone();
                Ok((admission, runtime.clock.clone()))
            })
            .await
    }

    /// Same actual state owner, no commit and no external effects. The
    /// projected log is derived exclusively from the committed local
    /// leader vote and exact already-applied physical tail. The subsequent
    /// log-capacity cut independently compares every observed identity.
    pub(crate) async fn receipt_capacity_credit(
        &self,
        expected: GroupDb,
        command: meta_protocol::command::TypedCommand,
        deadline: ReadDeadline,
    ) -> io::Result<Option<crate::replica::archive::provider::ReceiptCapacityCredit>> {
        self.0
            .run(move |inner| {
                use meta_protocol::{
                    command::TypedCommand,
                    storage::{PersistedLogId, PersistedVote, LAST_KEY, VOTE_KEY},
                };
                let TypedCommand::ArchiveControl(c) = &command else {
                    return Ok(None);
                };
                if !c
                    .is_receipt_work_control(inner.entry_limits.max_command_bytes)
                    .map_err(ioerr)?
                {
                    return Ok(None);
                }
                if !inner.db.same_instance(&expected) {
                    return Err(err("receipt capacity state and log owners differ"));
                }
                let runtime = inner
                    .live_recovery
                    .get()
                    .ok_or_else(|| err("receipt capacity lacks current actual recovery clock"))?;
                let sample = runtime.clock.now()?;
                let check = || {
                    deadline
                        .check(runtime.clock.now()?, Some(sample))
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::TimedOut,
                                "receipt capacity preview deadline",
                            )
                        })
                };
                check()?;
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let Some(applied) = selected.applied.0.as_ref().map(log_from_library) else {
                    return Ok(None);
                };
                let Some(vote_raw) = view.read(Family::HardState, VOTE_KEY).map_err(ioerr)? else {
                    return Ok(None);
                };
                let vote = PersistedVote::decode(&vote_raw).map_err(ioerr)?;
                let Some(tail_raw) = view.read(Family::HardState, LAST_KEY).map_err(ioerr)? else {
                    return Ok(None);
                };
                let tail = PersistedLogId::decode(&tail_raw).map_err(ioerr)?;
                if !vote.committed || vote.node_id != inner.placement.node_id || tail != applied {
                    return Ok(None);
                }
                let next = PersistedLogId {
                    term: vote.term,
                    node_id: vote.node_id,
                    index: tail
                        .index
                        .checked_add(1)
                        .ok_or_else(|| err("receipt capacity prospective index overflow"))?,
                };
                if !applied.at_or_before(next) {
                    return Ok(None);
                }
                let mut batch = AtomicBatch::new(inner.limits);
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
                if !meta_state_machine::archive::preview_receipt_archive_control(
                    &view,
                    selected.generation,
                    applied,
                    next,
                    c,
                    &mut batch,
                    inner.apply_limits,
                    inner.snapshot_limits,
                    inner.entry_limits.max_command_bytes,
                    &check,
                )? {
                    return Ok(None);
                }
                // Include the actual normal-entry bookkeeping in the same
                // bounded in-memory batch. The batch is dropped, never committed.
                batch
                    .put(
                        Family::HardState,
                        LAST_APPLIED_KEY,
                        &next.encode().map_err(ioerr)?,
                    )
                    .map_err(ioerr)?;
                batch
                    .put(
                        Family::HardState,
                        APPLIED_MEMBERSHIP_KEY,
                        &selected.membership_raw,
                    )
                    .map_err(ioerr)?;
                check()?;
                Ok(Some(
                    crate::replica::archive::provider::ReceiptCapacityCredit {
                        command_sha256: meta_common::digest::sha256(
                            &command
                                .encode_payload(inner.entry_limits.max_command_bytes)
                                .map_err(ioerr)?,
                        ),
                        selector_raw: selected.selector_raw,
                        membership_raw: selected.membership_raw,
                        applied,
                        vote,
                    },
                ))
            })
            .await
    }
    /// Last local ordinary-effect admission under the existing proposal gate.
    /// No provider, network lookup, ReadIndex or new authority is reachable.
    pub(crate) async fn require_current_ordinary_floor(&self, expected: GroupDb) -> io::Result<()> {
        self.0
            .run(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("ordinary proposal state and log owners differ"));
                }
                let context = inner
                    .live_recovery
                    .get()
                    .ok_or_else(|| err("ordinary proposal lacks actual live recovery context"))?;
                let view = inner.db.read_view().map_err(ioerr)?;
                let now = context.clock.now()?;
                crate::replica::authority::selection::require_live_ordinary_floor(
                    inner, &view, now,
                )?
                .map(|_| ())
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "ordinary proposal current recovery floor unavailable",
                    )
                })
            })
            .await
    }

    pub(crate) async fn target_bootstrap_marker(
        &self,
        expected: GroupDb,
    ) -> io::Result<Option<meta_protocol::group::provision::GroupBootstrapMarker>> {
        self.0
            .run(move |inner| {
                use meta_protocol::group::provision::{GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY};
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let Some(raw) = view
                    .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
                    .map_err(ioerr)?
                else {
                    return Ok(None);
                };
                if view
                    .read(
                        Family::HardState,
                        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                    )
                    .map_err(ioerr)?
                    .is_some()
                {
                    return inner.corrupt("root and target markers coexist");
                }
                let marker = GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
                if marker.committed_at.is_some_and(|id| {
                    selected
                        .applied
                        .0
                        .as_ref()
                        .map(log_from_library)
                        .is_none_or(|a| !id.at_or_before(a))
                }) {
                    return inner.corrupt("target marker beyond selected actual applied");
                }
                Ok(Some(marker))
            })
            .await
    }

    // Only capacity classification for a narrowly authenticated revoke.
    // This does not authorize the mutation: Apply repeats actual actor,
    // expected row revision and current root policy as before.
    pub(crate) async fn qualified_backup_provider_for_revoke(
        &self,
        expected: GroupDb,
        certificate: [u8; 32],
        revision: u64,
    ) -> io::Result<bool> {
        self.0
            .run(move |inner| {
                use meta_protocol::root::directory::{self, RootActorEnrollment, RootActorRole};
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let Some(applied) = selected.applied.0.as_ref().map(log_from_library) else {
                    return Ok(false);
                };
                let key = directory::actor_enrollment_key(selected.generation, certificate)
                    .map_err(ioerr)?;
                let Some(raw) = view.read(Family::State, &key).map_err(ioerr)? else {
                    return Ok(false);
                };
                let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(ioerr)?;
                if rev > applied.index || actor.certificate_sha256 != certificate {
                    return inner.corrupt(
                        "root revoke classification original actor key/revision mismatch",
                    );
                }
                Ok(rev == revision && actor.active && actor.role == RootActorRole::BackupProvider)
            })
            .await
    }
    pub(crate) async fn applied_for(
        &self,
        expected: GroupDb,
    ) -> io::Result<Option<LogIdOf<MetaConfig>>> {
        self.0
            .run(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                Ok(inner.selected(&view)?.applied.0)
            })
            .await
    }
    pub(crate) async fn membership_for(
        &self,
        expected: GroupDb,
    ) -> io::Result<meta_protocol::storage::PersistedStoredMembership> {
        self.0
            .run(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                Ok(stored_from_library(&inner.selected(&view)?.applied.1))
            })
            .await
    }
    pub(crate) async fn require_snapshot_ingress(
        &self,
        expected: GroupDb,
        deadline: &mut crate::replica::read::deadline::SnapshotStreamDeadline,
    ) -> io::Result<()> {
        self.0.run_snapshot_stream(deadline,move|inner|{
            if !inner.db.same_instance(&expected){return Err(err("state and log owners differ"))}
            let view=inner.db.read_view().map_err(ioerr)?;
            if let Some(raw)=view.read(Family::HardState,meta_protocol::root::genesis::ROOT_GENESIS_KEY).map_err(ioerr)?{
                let marker=meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                if marker.ready.is_none(){return Err(err("initial root without locally applied Ready cannot import ordinary snapshot"))}
            }
            Ok(())
        }).await
    }
    pub(crate) async fn current_root_descriptor(
        &self,
        expected: GroupDb,
        placement: meta_protocol::state::GroupPlacementIdentity,
    ) -> io::Result<meta_protocol::root::directory::GroupDescriptor> {
        let (descriptor, marker) = self.root_transport(expected, placement).await?;
        if marker.ready.is_none() {
            return Err(err("root initial all-voter Ready proof not committed"));
        }
        Ok(descriptor)
    }

    /// Consensus peers use the committed descriptor while collecting the
    /// initial Ready proof. Existing-group startup additionally requires Ready.
    pub(crate) async fn root_transport(
        &self,
        expected: GroupDb,
        placement: meta_protocol::state::GroupPlacementIdentity,
    ) -> io::Result<(
        meta_protocol::root::directory::GroupDescriptor,
        meta_protocol::root::genesis::RootGenesisCommitment,
    )> {
        self.0
            .run_root_transport(move |inner| {
                if !inner.db.same_instance(&expected) || inner.placement != placement {
                    return Err(err("state and root transport owners differ"));
                }
                let (descriptor, marker, _) =
                    crate::replica::authority::selection::local_root_selected_cut(
                        inner,
                        &placement.cluster_incarnation,
                        &placement.group_id,
                    )?;
                Ok((descriptor, marker))
            })
            .await
    }
    pub(crate) async fn root_readiness_pending(&self, expected: GroupDb) -> io::Result<bool> {
        self.0
            .run(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let history = view
                    .read(
                        Family::State,
                        &meta_protocol::root::genesis::root_genesis_history_key(
                            selected.generation,
                        )
                        .map_err(ioerr)?,
                    )
                    .map_err(ioerr)?;
                let Some(raw) = view
                    .read(
                        Family::HardState,
                        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                    )
                    .map_err(ioerr)?
                else {
                    if history.is_some() {
                        return inner
                            .corrupt("selected root history cannot lack same physical marker");
                    }
                    return Ok(false);
                };
                let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw)
                    .map_err(ioerr)?;
                let applied = selected.applied.0.as_ref().map(log_from_library);
                match (marker.committed_at, history) {
                    (None, None) => {}
                    (Some(_), Some(bytes)) => {
                        let h = meta_protocol::root::genesis::RootGenesisHistory::decode(&bytes)
                            .map_err(ioerr)?;
                        let id =
                            applied.ok_or_else(|| err("root history lacks applied boundary"))?;
                        h.require_applied(id).map_err(ioerr)?;
                        if h.marker != marker {
                            return inner.corrupt(
                                "selected root history differs from original physical marker",
                            );
                        }
                    }
                    _ => return inner.corrupt("root history/marker commitment inconsistent"),
                }
                if marker
                    .committed_at
                    .is_some_and(|id| applied.is_none_or(|a| !id.at_or_before(a)))
                    || marker.ready.as_ref().is_some_and(|ready| {
                        applied.is_none_or(|a| !ready.ready_at.at_or_before(a))
                    })
                    || marker.retention_released.as_ref().is_some_and(|release| {
                        applied.is_none_or(|a| !release.released_at.at_or_before(a))
                    })
                {
                    return inner.corrupt("root marker beyond actual applied frontier");
                }
                Ok(marker.ready.is_none())
            })
            .await
    }
    pub(crate) async fn root_genesis_marker(
        &self,
        expected: GroupDb,
    ) -> io::Result<meta_protocol::root::genesis::RootGenesisCommitment> {
        self.0
            .run_root_transport(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let raw = view
                    .read(
                        Family::HardState,
                        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                    )
                    .map_err(ioerr)?
                    .ok_or_else(|| err("original signed root marker absent"))?;
                let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw)
                    .map_err(ioerr)?;
                if let Some(id) = marker.committed_at {
                    let Some(applied) = selected.applied.0.as_ref().map(log_from_library) else {
                        return inner.corrupt("consumed root marker absent applied boundary");
                    };
                    if !id.at_or_before(applied)
                        || marker
                            .ready
                            .as_ref()
                            .is_some_and(|ready| !ready.ready_at.at_or_before(applied))
                        || marker
                            .retention_released
                            .as_ref()
                            .is_some_and(|release| !release.released_at.at_or_before(applied))
                    {
                        return inner
                            .corrupt("consumed root marker beyond actual applied boundary");
                    }
                }
                Ok(marker)
            })
            .await
    }
}

impl RaftReplica {
    pub(crate) fn local_reader(&self) -> LocalReplicaReader {
        LocalReplicaReader(self.current_read_core())
    }
}
