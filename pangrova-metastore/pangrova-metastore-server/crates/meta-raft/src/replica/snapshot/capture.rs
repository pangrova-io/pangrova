//! Capture and select a snapshot from the current physical owner. Floor recovery
//! performs provider I/O before publication under the serialized state gate.
mod builder;
mod floor;
use super::{err, ioerr, snapshot_planned, SnapshotData, SnapshotOwner};
use crate::{
    codec::{log_from_library, stored_from_library, MetaConfig},
    recovery_floor::{self, Gate as RecoveryGate, GroupRecoveryRuntime},
    replica::{
        apply::{commit_planned, commit_planned_checked, Inner},
        root::recovery::{read_released_floor_authority, RootCaptureFacts},
    },
};
pub use builder::SnapshotBuilder;
use floor::{CapturePlan, CapturedSnapshot};
use meta_protocol::{
    scope::recovery::slots::RecoveryRoleSlots,
    snapshot::{SnapshotContent, SnapshotManifest},
    state::SNAPSHOT_SELECTION_KEY,
};
use meta_state_machine::SnapshotSelectInput;
use meta_storage::{CommitOutcome, Family, SnapshotData as PhysicalSnapshot};
use openraft::type_config::alias::SnapshotOf;
use std::io;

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
            let key = meta_protocol::receipt::archive::backup::root_backup_key(state.generation)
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
    pub(in crate::replica) fn selected_snapshot(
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
        let view = inner.db.read_view().map_err(ioerr)?;
        let planned = self.run_snapshot_plan_quarantining(
            &view,
            inner,
            SnapshotSelectInput::PublishSelection {
                manifest: &manifest,
                manifest_raw: raw,
            },
        )?;
        let (_, batch) = snapshot_planned(planned)?;
        drop(view);
        if let Some(mut batch) = batch {
            let outcome = if let (Some(cut), Some(captured)) = (&proof_cut, &floor) {
                cut.compare(&mut batch)?;
                let clock = &inner
                    .live_recovery
                    .get()
                    .ok_or_else(|| err("floor selection clock missing"))?
                    .clock;
                commit_planned_checked(&inner.db, batch, || {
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
                commit_planned(&inner.db, batch).map_err(ioerr)?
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
