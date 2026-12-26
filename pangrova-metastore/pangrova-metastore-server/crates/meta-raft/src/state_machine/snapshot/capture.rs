//! Capture and select a snapshot from the current physical owner. Floor recovery
//! performs provider I/O before publication under the serialized state gate.
use super::{err, ioerr, SnapshotData, SnapshotGrantIdentity, SnapshotOwner, StateMachine};
use crate::{
    codec::{log_from_library, stored_from_library, MetaConfig},
    recovery_floor::{self, Gate as RecoveryGate, GroupRecoveryRuntime},
    state_machine::{
        apply::{ApplyCore, Inner},
        read::deadline::ReadDeadline,
        root::recovery::{
            read_released_floor_authority, RootCaptureFacts, RootRecoveryArchiveSession,
        },
    },
};
use futures_util::Stream;
use meta_protocol::{
    receipt::archive::backup::proof::VerifiedBackupCoverage,
    scope::recovery::slots::RecoveryRoleSlots,
    snapshot::{SnapshotContent, SnapshotManifest},
    state::SNAPSHOT_SELECTION_KEY,
    storage::max_encoded_envelope_bytes,
};
use meta_state_machine::ApplyLimits;
use meta_storage::{AtomicBatch, CommitOutcome, Family, SnapshotData as PhysicalSnapshot};
use openraft::{
    storage::{EntryResponder, RaftStateMachine},
    type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf},
    OptionalSend, RaftSnapshotBuilder,
};
use std::{io, sync::Arc};

struct FloorArtifact {
    facts: RootCaptureFacts,
    grants: Vec<SnapshotGrantIdentity>,
    session: Option<std::sync::Mutex<Box<dyn RootRecoveryArchiveSession>>>,
    deadline: ReadDeadline,
    last_observed: meta_protocol::command::InstantValue,
}

struct CapturedSnapshot {
    data: PhysicalSnapshot,
    floor: Option<FloorArtifact>,
    already_selected: bool,
}

enum CapturePlan {
    Floor {
        context: GroupRecoveryRuntime,
        facts: RootCaptureFacts,
        apply: ApplyLimits,
    },
    Held,
}

pub(crate) struct FloorHydrationPlan {
    owner: Arc<SnapshotOwner>,
    context: GroupRecoveryRuntime,
    facts: RootCaptureFacts,
    apply: ApplyLimits,
    deadline: ReadDeadline,
}

pub(crate) struct PreparedFloorArtifact {
    owner: Arc<SnapshotOwner>,
    capture: CapturedSnapshot,
}

impl FloorHydrationPlan {
    pub(crate) async fn execute(self) -> io::Result<PreparedFloorArtifact> {
        let Self {
            owner,
            context,
            facts,
            apply,
            deadline,
        } = self;
        let permit = tokio::time::timeout_at(
            deadline.end,
            context.authority.provider_io_permits().acquire_owned(),
        )
        .await
        .map_err(ioerr)?
        .map_err(ioerr)?;
        tokio::time::timeout_at(
            deadline.end,
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let mut capture = owner.hydrate_floor(context, facts, apply, deadline)?;
                let floor = capture
                    .floor
                    .as_mut()
                    .ok_or_else(|| err("actual floor hydration proof missing"))?;
                let mut session = floor
                    .session
                    .take()
                    .ok_or_else(|| err("floor provider session already consumed"))?
                    .into_inner()
                    .map_err(|_| err("floor provider session poisoned"))?;
                if session.local_grants()? != floor.grants {
                    return Err(err("floor current provider role changed before selection"));
                }
                let now = session.current_clock()?;
                if now.nano % 1000 != 0
                    || now >= floor.facts.expires_at
                    || floor
                        .deadline
                        .check(now, Some(floor.last_observed))
                        .is_err()
                {
                    return Err(err("floor provider authority expired before selection"));
                }
                floor.last_observed = now;
                drop(session);
                Ok(PreparedFloorArtifact { owner, capture })
            }),
        )
        .await
        .map_err(ioerr)?
        .map_err(ioerr)?
    }
}

impl SnapshotOwner {
    pub(super) fn collect_artifacts(&self, inner: &Inner) -> io::Result<usize> {
        inner.db.check_healthy().map_err(ioerr)?;
        let selected = inner
            .db
            .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
            .map_err(ioerr)?;
        // Verify exact current selected artifact before treating any other
        // names as unselected. Live handles retain a lease independently.
        let current = self.selected_snapshot(inner)?;
        if selected.is_some() != current.is_some() {
            return inner.corrupt("snapshot selection changed during artifact GC");
        }
        let view = inner.db.read_view().map_err(ioerr)?;
        let state = inner.selected(&view)?;
        let mut active = None;
        if view
            .read(
                Family::HardState,
                meta_protocol::root::genesis::ROOT_GENESIS_KEY,
            )
            .map_err(ioerr)?
            .is_some()
        {
            let key =
                meta_protocol::receipt::archive::backup::root_backup_key(state.generation)
                    .map_err(ioerr)?;
            // A fresh not-yet-Genesis root may have no root backup row. It
            // cannot own any durable active capture yet.
            if let Some(raw) = view.read(Family::State, &key).map_err(ioerr)? {
                let (revision, backup) =
                    meta_protocol::receipt::archive::backup::RootBackupTransfer::decode(&raw)
                        .map_err(ioerr)?;
                let applied = state
                    .applied
                    .0
                    .as_ref()
                    .map(log_from_library)
                    .ok_or_else(|| err("root backup artifact custody lacks applied boundary"))?;
                backup.require_applied(revision, applied).map_err(ioerr)?;
                if let Some(attempt) = backup.attempt {
                    attempt
                        .capture
                        .require_manifest(
                            &attempt.canonical_manifest,
                            self.limits,
                            &self.cluster,
                            &self.group,
                        )
                        .map_err(ioerr)?;
                    active = Some(attempt.canonical_manifest);
                }
            } else {
                let raw = view
                    .read(
                        Family::HardState,
                        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                    )
                    .map_err(ioerr)?
                    .ok_or_else(|| err("root marker changed during GC"))?;
                let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw)
                    .map_err(ioerr)?;
                if marker.committed_at.is_some() {
                    return inner
                        .corrupt("committed root lacks exact backup custody before artifact GC");
                }
            }
        }
        let protected = selected
            .as_deref()
            .into_iter()
            .chain(active.as_deref())
            .collect::<Vec<_>>();
        self.artifacts
            .collect_unselected(&protected, self.runtime.gc_records)
    }

    pub(super) fn capture(&self, inner: &Inner) -> io::Result<PhysicalSnapshot> {
        self.collect_artifacts(inner)?;
        let view = inner.db.read_view().map_err(ioerr)?;
        let selected = inner.selected(&view)?;
        let mut manifest = SnapshotManifest {
            cluster_incarnation: self.cluster.clone(),
            group_id: self.group.clone(),
            last_applied: selected.applied.0.as_ref().map(log_from_library),
            membership: stored_from_library(&selected.applied.1),
            content: SnapshotContent {
                records: 0,
                bytes: 0,
                sha256: [0; 32],
                required_features: 0,
            },
        };
        let mut stage = self.artifacts.new_stage(self.limits.max_stream_bytes)?;
        let (_, content) = self.scan(
            &view,
            selected.generation,
            &manifest,
            inner.apply_limits,
            stage.writer(),
            false,
        )?;
        manifest.content = content;
        let raw = manifest.encode(self.limits).map_err(ioerr)?;
        drop(view);
        self.artifacts
            .seal(stage, raw, self.limits.max_stream_bytes, |file, m| {
                self.validate_artifact(file, m, inner.apply_limits)
                    .map(|_| ())
            })
    }

    // This is a physical metadata read within the existing state owner.
    // No provider access while its gate is held.
    fn floor_facts(
        &self,
        inner: &Inner,
        context: &GroupRecoveryRuntime,
    ) -> io::Result<Option<RootCaptureFacts>> {
        let view = inner.db.read_view().map_err(ioerr)?;
        let selected = inner.selected(&view)?;
        let cut = match recovery_floor::selected(
            &view,
            Some(&context.placement),
            self.limits.membership,
        )? {
            RecoveryGate::Proven(cut) if cut.pending.is_none() => cut,
            RecoveryGate::Held | RecoveryGate::Historical(_) | RecoveryGate::Proven(_) => {
                return Ok(None)
            }
            RecoveryGate::Diagnostic => {
                return Err(err("live snapshot lacks durable recovery authority"))
            }
        };
        let now = context.clock.now()?;
        cut.require_time(now)?;
        let role_key = meta_protocol::snapshot::role::role_key(
            selected.generation,
            meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE,
        )
        .map_err(ioerr)?;
        let cell = RecoveryRoleSlots::decode(&Self::get(&view, Family::State, &role_key)?)
            .map_err(ioerr)?;
        let role = &cell
            .current
            .as_ref()
            .ok_or_else(|| err("root ordinary recovery role absent"))?
            .record;
        let facts = read_released_floor_authority(
            inner,
            &view,
            &selected,
            &context.placement,
            role.credential_sha256,
            now,
            self.limits.membership,
        )?;
        if facts.floor.as_ref() != Some(&cut.floor)
            || !facts.group.replica_nodes.iter().any(|n| {
                n.voter
                    && n.placement == context.placement
                    && n.process_incarnation == context.local.process_incarnation
                    && n.peer_certificate_sha256 == context.local.certificate_sha256
            })
        {
            return Err(err("current floor and actual local voter identity differ"));
        }
        Ok(Some(facts))
    }
    fn plan_capture(&self, inner: &Inner, force: bool) -> io::Result<CapturePlan> {
        if let Some(context) = inner.live_recovery.get() {
            let Some(facts) = self.floor_facts(inner, context)? else {
                return Ok(CapturePlan::Held);
            };
            let floor = facts
                .floor
                .as_ref()
                .ok_or_else(|| err("actual floor absent"))?;
            if !force
                && inner
                    .db
                    .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
                    .map_err(ioerr)?
                    .as_ref()
                    .is_some_and(|raw| {
                        floor
                            .backup
                            .require_selected_manifest(raw, self.limits)
                            .is_ok()
                    })
            {
                return Ok(CapturePlan::Held);
            }
            self.collect_artifacts(inner)?;
            return Ok(CapturePlan::Floor {
                context: context.clone(),
                facts,
                apply: inner.apply_limits,
            });
        }
        Err(err("floor hydration requires actual live recovery context"))
    }
    // Actual current floor provider I/O, outside the serialized apply gate.
    // Reuse an already sealed local exact artifact only after full immutable
    // digest/length/canonical verification. Absent file alone allows one
    // authorized original provider hydration; corrupt file is not overwritten.
    fn hydrate_floor(
        &self,
        context: GroupRecoveryRuntime,
        facts: RootCaptureFacts,
        apply: ApplyLimits,
        deadline: ReadDeadline,
    ) -> io::Result<CapturedSnapshot> {
        use std::io::{Read, Seek, SeekFrom, Write};
        let floor = facts
            .floor
            .as_ref()
            .ok_or_else(|| err("actual recovery floor absent"))?;
        let now = context.clock.now()?;
        let deadline = deadline
            .shorten_recovery_to(now, facts.expires_at)
            .map_err(|_| err("actual floor recovery deadline"))?;
        let grants = facts.local_grant_identities(&context.placement)?;
        let mut session = context.authority.open_floor_recovery(
            &context.placement,
            &context.local,
            floor,
            deadline,
        )?;
        if session.local_grants()? != grants {
            return Err(err("current floor provider session local grant differs"));
        }
        let (manifest_ref, content_ref) = floor.backup.original_refs();
        let manifest_bound = u64::try_from(
            max_encoded_envelope_bytes(self.limits.max_manifest_bytes).map_err(ioerr)?,
        )
        .map_err(ioerr)?;
        manifest_ref.validate(manifest_bound).map_err(ioerr)?;
        content_ref
            .validate(self.limits.max_stream_bytes)
            .map_err(ioerr)?;
        let manifest = session.read_backup_manifest(manifest_ref).map_err(ioerr)?;
        floor
            .backup
            .require_selected_manifest(&manifest, self.limits)
            .map_err(ioerr)?;
        let required = floor.minimum_retained_through();
        if required < facts.required_horizon {
            return Err(err("original floor retention below current policy"));
        }
        let m_retention = session
            .fixed_retention_backup(manifest_ref, required)
            .map_err(ioerr)?;
        let c_retention = session
            .fixed_retention_backup(content_ref, required)
            .map_err(ioerr)?;
        let observed = context.clock.now()?;
        deadline
            .check(observed, Some(now))
            .map_err(|_| err("floor provider retention observation deadline"))?;
        if m_retention.observed_at < now || c_retention.observed_at < now {
            return Err(err(
                "floor provider retention observation stale before current session",
            ));
        }
        let archive = facts.archive_limits();
        let verify = |file: &mut std::fs::File, raw: &[u8]| -> io::Result<()> {
            if raw != manifest.as_slice() {
                return Err(err("local immutable floor manifest differs"));
            }
            file.seek(SeekFrom::Start(0))?;
            self.validate_artifact(&mut *file, raw, apply)?;
            file.seek(SeekFrom::Start(0))?;
            let proof = VerifiedBackupCoverage::verify(
                raw,
                &self.cluster,
                &self.group,
                manifest_ref.clone(),
                m_retention.clone(),
                raw,
                content_ref.clone(),
                c_retention.clone(),
                &mut *file,
                required,
                observed,
                self.limits,
                archive.max_receipt_payload,
                archive.max_roster_anchors,
            )?;
            if proof.applied() != floor.floor()
                || proof.original_refs() != floor.backup.original_refs()
                || proof.minimum_retained_through() < floor.minimum_retained_through()
            {
                return Err(err("rehydrated original floor proof differs"));
            }
            Ok(())
        };
        let data = match self.artifacts.open_selected(
            manifest.clone(),
            self.limits.max_stream_bytes,
            verify,
        ) {
            Ok(data) => data,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let bytes = u64::try_from(content_ref.size_bytes).map_err(ioerr)?;
                let cap = bytes
                    .checked_add(1)
                    .ok_or_else(|| err("floor exact content read bound overflow"))?;
                let mut reader = session.open_exact_backup(content_ref, cap, deadline)?;
                let mut stage = self.artifacts.new_stage(bytes)?;
                let mut remaining = bytes;
                let mut buf = [0u8; 65536];
                while remaining > 0 {
                    deadline
                        .check(context.clock.now()?, Some(observed))
                        .map_err(|_| err("floor content recovery deadline"))?;
                    let n = remaining.min(buf.len() as u64) as usize;
                    reader.read_exact(&mut buf[..n])?;
                    stage.writer().write_all(&buf[..n])?;
                    remaining -= n as u64;
                }
                if reader.read(&mut buf[..1])? != 0 {
                    return Err(err("floor original exact content has trailing bytes"));
                }
                self.artifacts.seal(
                    stage,
                    manifest.clone(),
                    self.limits.max_stream_bytes,
                    verify,
                )?
            }
            Err(e) => return Err(e),
        };
        if session.local_grants()? != grants {
            return Err(err("floor provider grant changed during exact recovery"));
        }
        let completed = context.clock.now()?;
        let provider_now = session.current_clock()?;
        if completed >= facts.expires_at
            || provider_now.nano % 1000 != 0
            || provider_now < observed
            || deadline.check(completed, Some(observed)).is_err()
            || deadline.check(provider_now, Some(observed)).is_err()
        {
            return Err(err("floor actual provider recovery no longer live"));
        }
        Ok(CapturedSnapshot {
            data,
            floor: Some(FloorArtifact {
                facts,
                grants,
                session: Some(std::sync::Mutex::new(session)),
                deadline,
                last_observed: completed.max(provider_now),
            }),
            already_selected: false,
        })
    }
    pub(super) fn selected_snapshot(
        &self,
        inner: &Inner,
    ) -> io::Result<Option<SnapshotOf<MetaConfig, SnapshotData>>> {
        let raw = inner
            .db
            .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
            .map_err(ioerr)?;
        raw.map(|manifest| {
            let parsed = SnapshotManifest::decode(&manifest, self.limits).map_err(ioerr)?;
            let data = self.artifacts.open_selected(
                manifest,
                self.limits.max_stream_bytes,
                |file, m| {
                    self.validate_artifact(file, m, inner.apply_limits)
                        .map(|_| ())
                },
            )?;
            Ok(SnapshotOf::<MetaConfig, SnapshotData> {
                meta: self.library_meta(&parsed)?,
                snapshot: SnapshotData::local(
                    data,
                    inner.db.clone(),
                    inner.live_recovery.get(),
                    self.limits,
                ),
            })
        })
        .transpose()
    }

    fn select_built(
        &self,
        inner: &Inner,
        capture: CapturedSnapshot,
    ) -> io::Result<SnapshotOf<MetaConfig, SnapshotData>> {
        let CapturedSnapshot {
            data,
            floor,
            already_selected,
        } = capture;
        if already_selected {
            let context = inner
                .live_recovery
                .get()
                .ok_or_else(|| err("selected physical floor context missing"))?;
            let facts = self
                .floor_facts(inner, context)?
                .ok_or_else(|| err("selected physical floor no longer qualified"))?;
            facts
                .floor
                .as_ref()
                .ok_or_else(|| err("selected current floor absent"))?
                .backup
                .require_selected_manifest(data.manifest(), self.limits)
                .map_err(ioerr)?;
            if inner
                .db
                .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
                .map_err(ioerr)?
                .as_deref()
                != Some(data.manifest())
            {
                return Err(err("selected physical floor was superseded"));
            }
            let manifest = SnapshotManifest::decode(data.manifest(), self.limits).map_err(ioerr)?;
            return Ok(SnapshotOf::<MetaConfig, SnapshotData> {
                meta: self.library_meta(&manifest)?,
                snapshot: SnapshotData::local(
                    data,
                    inner.db.clone(),
                    inner.live_recovery.get(),
                    self.limits,
                ),
            });
        }
        let proof_cut = if let Some(captured) = &floor {
            if captured.session.is_some() {
                return Err(err(
                    "provider session cannot enter physical snapshot selector",
                ));
            }
            let context = inner
                .live_recovery
                .get()
                .ok_or_else(|| err("floor snapshot context missing"))?;
            let facts = self
                .floor_facts(inner, context)?
                .ok_or_else(|| err("current recovery floor no longer selectable"))?;
            if !captured.facts.same_authority(&facts) {
                return Err(err(
                    "current floor original role/authority changed after hydration",
                ));
            }
            let view = inner.db.read_view().map_err(ioerr)?;
            let RecoveryGate::Proven(cut) =
                recovery_floor::selected(&view, Some(&context.placement), self.limits.membership)?
            else {
                return Err(err("current floor CAS unavailable"));
            };
            if !cut.permits_publish(
                facts
                    .floor
                    .as_ref()
                    .ok_or_else(|| err("current floor missing"))?
                    .floor(),
            ) {
                return Err(err(
                    "new floor publication prohibited during scope recovery",
                ));
            }
            cut.floor
                .backup
                .require_selected_manifest(data.manifest(), self.limits)
                .map_err(ioerr)?;
            Some(cut)
        } else {
            let view = inner.db.read_view().map_err(ioerr)?;
            if inner.live_recovery.get().is_some()
                || !matches!(
                    recovery_floor::selected(&view, None, self.limits.membership)?,
                    RecoveryGate::Diagnostic
                )
            {
                return Err(err(
                    "unqualified local capture cannot select a physical recovery floor",
                ));
            }
            None
        };
        let raw = data.manifest();
        let manifest = SnapshotManifest::decode(raw, self.limits).map_err(ioerr)?;
        let previous = inner
            .db
            .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
            .map_err(ioerr)?;
        let mut publish = true;
        if let Some(old) = &previous {
            let old_manifest = SnapshotManifest::decode(old, self.limits).map_err(ioerr)?;
            match (old_manifest.last_applied, manifest.last_applied) {
                (Some(a), Some(b)) if a.index > b.index => publish = false,
                (Some(_), None) => publish = false,
                (Some(a), Some(b)) if a.index == b.index => {
                    if old != raw {
                        return inner
                            .corrupt("same applied snapshot boundary has inconsistent manifest");
                    }
                    publish = false;
                }
                (None, None) => {
                    if old != raw {
                        return inner
                            .corrupt("same empty snapshot boundary has inconsistent manifest");
                    }
                    publish = false;
                }
                _ => (),
            }
        }
        if publish {
            let mut batch = AtomicBatch::new(inner.limits);
            batch
                .compare(
                    Family::HardState,
                    SNAPSHOT_SELECTION_KEY,
                    previous.as_deref(),
                )
                .map_err(ioerr)?;
            batch
                .put(Family::HardState, SNAPSHOT_SELECTION_KEY, raw)
                .map_err(ioerr)?;
            let outcome = if let (Some(cut), Some(captured)) = (&proof_cut, &floor) {
                cut.compare(&mut batch)?;
                let clock = &inner
                    .live_recovery
                    .get()
                    .ok_or_else(|| err("floor selection clock missing"))?
                    .clock;
                inner
                    .db
                    .commit_checked(batch, || {
                        let now = clock
                            .now()
                            .map_err(|_| meta_storage::GroupError::CommitAdmissionRejected)?;
                        cut.require_time(now)
                            .map_err(|_| meta_storage::GroupError::CommitAdmissionRejected)?;
                        if now >= captured.facts.expires_at
                            || captured
                                .deadline
                                .check(now, Some(captured.last_observed))
                                .is_err()
                        {
                            return Err(meta_storage::GroupError::CommitAdmissionRejected);
                        }
                        Ok(())
                    })
                    .map_err(ioerr)?
            } else {
                inner.db.commit(batch).map_err(ioerr)?
            };
            if outcome != CommitOutcome::Applied {
                return inner.corrupt("snapshot selection concurrently changed");
            }
        }
        Ok(SnapshotOf::<MetaConfig, SnapshotData> {
            meta: self.library_meta(&manifest)?,
            snapshot: SnapshotData::local(
                data,
                inner.db.clone(),
                inner.live_recovery.get(),
                self.limits,
            ),
        })
    }
}

pub struct SnapshotBuilder {
    core: ApplyCore,
    snapshots: Arc<SnapshotOwner>,
    captured: Option<io::Result<CapturedSnapshot>>,
}

impl RaftSnapshotBuilder<MetaConfig> for SnapshotBuilder {
    type SnapshotData = SnapshotData;
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<MetaConfig, SnapshotData>> {
        let data = self
            .captured
            .take()
            .ok_or_else(|| err("snapshot builder already consumed"))??;
        if data.floor.is_some() {
            return Err(err(
                "external floor hydration cannot run inside Raft snapshot builder",
            ));
        }
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| owner.select_built(inner, data))
            .await
    }
}

impl StateMachine {
    /// Called by host outside the OpenRaft state-worker. The first actual
    /// with_state_machine call only obtains a local immutable plan.
    pub(crate) async fn plan_floor_hydration(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<Option<FloorHydrationPlan>> {
        let owner = self.snapshots.clone();
        let plan = self
            .core
            .run(move |inner| {
                if inner.live_recovery.get().is_none() {
                    return Err(err("floor hydration requires actual running host owner"));
                }
                owner.plan_capture(inner, false)
            })
            .await?;
        match plan {
            CapturePlan::Floor {
                context,
                facts,
                apply,
            } => {
                let configured = tokio::time::Instant::now()
                    .checked_add(context.recovery_timeout)
                    .ok_or_else(|| err("configured live recovery deadline overflow"))?;
                let deadline = ReadDeadline {
                    end: deadline.end.min(configured),
                    ..deadline
                };
                Ok(Some(FloorHydrationPlan {
                    owner: self.snapshots.clone(),
                    context,
                    facts,
                    apply,
                    deadline,
                }))
            }
            CapturePlan::Held => Ok(None),
        }
    }
    pub(crate) async fn publish_floor_hydration(
        &self,
        prepared: PreparedFloorArtifact,
    ) -> io::Result<()> {
        if !Arc::ptr_eq(&self.snapshots, &prepared.owner) {
            return Err(err("floor artifact belongs to another actual state owner"));
        }
        let PreparedFloorArtifact { owner, capture } = prepared;
        self.core
            .run(move |inner| owner.select_built(inner, capture).map(|_| ()))
            .await
    }
    async fn builder(&self, _force: bool) -> io::Result<Option<SnapshotBuilder>> {
        let owner = self.snapshots.clone();
        let capture = self
            .core
            .run(move |inner| {
                if let Some(context) = inner.live_recovery.get() {
                    let Some(facts) = owner.floor_facts(inner, context)? else {
                        return Ok(None);
                    };
                    let Some(floor) = facts.floor.as_ref() else {
                        return Ok(None);
                    };
                    let Some(current) = owner.selected_snapshot(inner)? else {
                        return Ok(None);
                    };
                    if floor
                        .backup
                        .require_selected_manifest(current.snapshot.manifest(), owner.limits)
                        .is_err()
                    {
                        return Ok(None);
                    }
                    let (data, _) = current.snapshot.into_parts();
                    return Ok(Some(CapturedSnapshot {
                        data,
                        floor: None,
                        already_selected: true,
                    }));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                match recovery_floor::selected(&view, None, owner.limits.membership)? {
                    RecoveryGate::Diagnostic => {
                        drop(view);
                        Ok(Some(CapturedSnapshot {
                            data: owner.capture(inner)?,
                            floor: None,
                            already_selected: false,
                        }))
                    }
                    _ => Ok(None),
                }
            })
            .await?;
        Ok(capture.map(|data| SnapshotBuilder {
            core: self.core.clone(),
            snapshots: self.snapshots.clone(),
            captured: Some(Ok(data)),
        }))
    }
}

impl RaftStateMachine<MetaConfig> for StateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = SnapshotBuilder;
    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<MetaConfig>>, StoredMembershipOf<MetaConfig>)> {
        self.core.applied_state().await
    }
    // Keep the one actual ApplyCore stream future off the upstream
    // caller's suspended stack. No extra task, stream buffering or owner;
    // each durable response is still sent by the same core.
    #[inline(never)]
    fn apply<Strm>(
        &mut self,
        entries: Strm,
    ) -> impl std::future::Future<Output = io::Result<()>> + Send
    where
        Strm: Stream<Item = Result<EntryResponder<MetaConfig>, io::Error>> + Unpin + OptionalSend,
    {
        // A non-async producer constructs the box before returning. Using
        // async { Box::pin(...).await } would retain its construction
        // temporary in the enclosing caller's poll stack.
        Box::pin(self.core.apply(entries))
    }
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        match self.builder(force).await {
            Ok(builder) => builder,
            // Actual provider/floor currently unavailable must not create a
            // fake selected snapshot. Keep logs retained until legitimate
            // recovery qualification; a forced request returns exact error.
            Err(error) => {
                if force {
                    Some(SnapshotBuilder {
                        core: self.core.clone(),
                        snapshots: self.snapshots.clone(),
                        captured: Some(Err(error)),
                    })
                } else {
                    None
                }
            }
        }
    }
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        match self.builder(true).await {
            Ok(Some(builder)) => builder,
            Ok(None) => SnapshotBuilder {
                core: self.core.clone(),
                snapshots: self.snapshots.clone(),
                captured: Some(Err(err(
                    "actual group recovery floor not qualified for snapshot selection",
                ))),
            },
            Err(error) => SnapshotBuilder {
                core: self.core.clone(),
                snapshots: self.snapshots.clone(),
                captured: Some(Err(error)),
            },
        }
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<MetaConfig>,
        data: Self::SnapshotData,
    ) -> io::Result<()> {
        let owner = self.snapshots.clone();
        let meta = meta.clone();
        self.core
            .run(move |inner| owner.install(inner, &meta, data))
            .await
    }
    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<MetaConfig, Self::SnapshotData>>> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| owner.selected_snapshot(inner))
            .await
    }
}
