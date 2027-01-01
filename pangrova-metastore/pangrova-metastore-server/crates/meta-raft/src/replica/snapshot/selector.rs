//! Stage an inactive generation and atomically switch the durable selector.
use super::{
    err, grant_inputs, install::Provenance, ioerr, snapshot_planned, SnapshotData, SnapshotOwner,
};
use crate::{
    codec::{log_from_library, log_to_library, stored_from_library, MetaConfig},
    replica::apply::{commit_planned, commit_planned_checked, Inner, Selected},
};
use meta_protocol::{
    snapshot::read_snapshot,
    state::{self, GENERATION_HIGH_WATER_KEY, SNAPSHOT_SELECTION_KEY},
};
use meta_state_machine::{SnapshotSelectAuthorization, SnapshotSelectInput, SnapshotStageBatch};
use meta_storage::{CommitOutcome, Family, ReadView};
use openraft::type_config::alias::SnapshotMetaOf;
use std::io;

impl SnapshotOwner {
    fn selected_root_history(
        &self,
        view: &ReadView<'_>,
        selected: &Selected,
    ) -> io::Result<Option<(Vec<u8>, meta_protocol::root::genesis::RootGenesisHistory)>> {
        use meta_protocol::root::genesis::{
            root_genesis_history_key, RootGenesisCommitment, RootGenesisHistory, ROOT_GENESIS_KEY,
        };
        let key = root_genesis_history_key(selected.generation).map_err(ioerr)?;
        let raw = view
            .read(Family::HardState, ROOT_GENESIS_KEY)
            .map_err(ioerr)?;
        let history = view.read(Family::State, &key).map_err(ioerr)?;
        match (raw, history) {
            (None, None) => Ok(None),
            (Some(raw), Some(history)) => {
                let marker = RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                let h = RootGenesisHistory::decode(&history).map_err(ioerr)?;
                let id = selected
                    .applied
                    .0
                    .as_ref()
                    .map(log_from_library)
                    .ok_or_else(|| err("root snapshot missing actual selected applied identity"))?;
                h.require_applied(id).map_err(ioerr)?;
                if marker != h.marker {
                    return Err(err(
                        "selected root snapshot history differs from exact local signed marker",
                    ));
                }
                Ok(Some((raw, h)))
            }
            (Some(_), None) => Err(err(
                "pending or missing original root history cannot install a snapshot",
            )),
            (None, Some(_)) => Err(err("root history cannot select a non-root physical owner")),
        }
    }
    pub(in crate::replica) fn install(
        &self,
        inner: &Inner,
        expected: &SnapshotMetaOf<MetaConfig>,
        data: SnapshotData,
    ) -> io::Result<()> {
        let (mut data, provenance) = data.into_parts();
        if matches!(&provenance, Provenance::IncomingPending(_)) {
            return Err(err(
                "unqualified external snapshot proof cannot enter selector",
            ));
        }
        if let Some(horizon) = inner.live.get() {
            if let Some(id) = expected.last_log_id.as_ref() {
                horizon.check_id(id)?;
            }
            if let Some(id) = expected.last_membership.log_id().as_ref() {
                horizon.check_id(id)?;
            }
        }
        let raw = data.manifest().to_vec();
        // Complete content/metadata validation before allocation or selection.
        let manifest = self.validate_artifact(data.read_handle()?, &raw, inner.apply_limits)?;
        if self.library_meta(&manifest)? != *expected {
            return Err(err(
                "snapshot library metadata differs from canonical manifest",
            ));
        }
        let view = inner.db.read_view().map_err(ioerr)?;
        let old = inner.selected(&view)?;
        let root_history = self.selected_root_history(&view, &old)?;
        if matches!(&provenance, Provenance::Incoming(_))
            && root_history
                .as_ref()
                .is_some_and(|(_, h)| h.marker.ready.is_none())
        {
            return Err(err("root Ready has not been applied locally"));
        }
        let incoming = manifest.last_applied.map(log_to_library);
        if let Provenance::LocalCaptured(owner) = &provenance {
            if !owner.same_instance(&inner.db) || incoming != old.applied.0 {
                return Err(err(
                    "local capture cannot install another owner or applied boundary",
                ));
            }
        }
        #[cfg(test)]
        if let Provenance::Fixture(owner) = &provenance {
            if !owner.same_instance(&inner.db) {
                return Err(err("test fixture belongs to another original owner"));
            }
        }
        if let Some(current) = old.applied.0.as_ref() {
            let Some(next) = incoming.as_ref() else {
                return Err(err("snapshot would regress applied boundary"));
            };
            if next.index() < current.index()
                || next < current
                || (next.index() == current.index() && next != current)
            {
                return Err(err(
                    "snapshot would regress or conflict with applied boundary",
                ));
            }
        }
        if incoming == old.applied.0 {
            if self.library_meta(&manifest)?.last_membership != old.applied.1 {
                return Err(err("same applied snapshot membership conflict"));
            }
            let (_, existing) = self.scan(
                &view,
                old.generation,
                &manifest,
                inner.apply_limits,
                io::sink(),
                false,
            )?;
            if existing != manifest.content {
                return Err(err("same applied snapshot state content conflict"));
            }
            let selected_raw = view
                .read(Family::HardState, SNAPSHOT_SELECTION_KEY)
                .map_err(ioerr)?;
            if selected_raw.as_deref() == Some(raw.as_slice()) {
                let mut final_check = if let Provenance::Incoming(check) = provenance {
                    let grants = grant_inputs(&check.grants);
                    let planned = self.run_snapshot_plan(
                        &view,
                        inner,
                        SnapshotSelectInput::ValidateGrants {
                            generation: old.generation,
                            manifest: &manifest,
                            grants: &grants,
                            observed_at: check.observed_at,
                        },
                    )?;
                    let (outcome, _) = snapshot_planned(planned)?;
                    Some((check, outcome.minimum_grant_expiry))
                } else {
                    None
                };
                drop(view);
                let selected = self
                    .selected_snapshot(inner)?
                    .ok_or_else(|| err("exact replay missing selected artifact"))?;
                if selected.snapshot.manifest() != raw.as_slice() || selected.meta != *expected {
                    return inner.corrupt("exact snapshot replay disagrees with selected artifact");
                }
                if let Some((check, deadline)) = &mut final_check {
                    check.require_live(*deadline)?;
                }
                // Original exact durable snapshot installation replay. Never
                // allocate another generation or rewrite state on lost ACK.
                return Ok(());
            }
        }
        if let Provenance::Incoming(check) = &provenance {
            // External proof already consumed outside this state gate.
            // Reject stale local role/grant before allocation; compare the
            // exact same selected authority in the final physical CAS.
            let grants = grant_inputs(&check.grants);
            let planned = self.run_snapshot_plan(
                &view,
                inner,
                SnapshotSelectInput::ValidateGrants {
                    generation: old.generation,
                    manifest: &manifest,
                    grants: &grants,
                    observed_at: check.observed_at,
                },
            )?;
            let _ = snapshot_planned(planned)?;
        }
        if matches!(&provenance, Provenance::LocalCaptured(_)) {
            return Err(err(
                "local capture is not exact already-selected snapshot replay",
            ));
        }
        drop(view);
        self.collect_retired(inner)?;
        self.collect_artifacts(inner)?;
        let view = inner.db.read_view().map_err(ioerr)?;
        let old = inner.selected(&view)?;
        let high_raw = Self::get(&view, Family::HardState, GENERATION_HIGH_WATER_KEY)?;
        let high = state::decode_active_generation(&high_raw).map_err(ioerr)?;
        if high < old.generation {
            return inner.corrupt("generation high water precedes active generation");
        }
        // High-water is a never-reused identity, not a lifetime allocation
        // quota. Bound ACTUAL retained inactive rows and bytes instead.
        let (retired_records, retired_bytes) =
            self.inactive_usage(&view, old.generation, high, inner.apply_limits)?;
        let mut old_manifest = manifest.clone();
        old_manifest.last_applied = old.applied.0.as_ref().map(log_from_library);
        old_manifest.membership = stored_from_library(&old.applied.1);
        let (_, old_content) = self.scan(
            &view,
            old.generation,
            &old_manifest,
            inner.apply_limits,
            io::sink(),
            false,
        )?;
        if retired_records
            .checked_add(old_content.records.max(manifest.content.records))
            .is_none_or(|n| n > self.runtime.max_inactive_records)
            || retired_bytes
                .checked_add(old_content.bytes.max(manifest.content.bytes))
                .is_none_or(|n| n > self.runtime.max_inactive_bytes)
        {
            return Err(err(
                "snapshot inactive generation capacity insufficient; preserve old state",
            ));
        }
        let planned = self.run_snapshot_plan(
            &view,
            inner,
            SnapshotSelectInput::AllocateGeneration {
                generation: old.generation,
            },
        )?;
        let (allocation_outcome, allocation_batch) = snapshot_planned(planned)?;
        let next = allocation_outcome
            .next_generation
            .ok_or_else(|| err("snapshot generation allocation plan missing identity"))?;
        let allocation = allocation_batch
            .ok_or_else(|| err("snapshot generation allocation plan missing batch"))?;
        drop(view);
        if commit_planned(&inner.db, allocation).map_err(ioerr)? != CommitOutcome::Applied {
            return inner.corrupt("generation allocation changed");
        }

        // The incoming local transport already sealed the exact artifact
        // under THIS store's live immutable lease. Reuse after original
        // full validation; a distinct actual replica needs one bounded copy.
        let mut data = if self.artifacts.owns(&data)? {
            data
        } else {
            let mut local_stage = self.artifacts.new_stage(manifest.content.bytes)?;
            {
                use std::io::Read;
                let cap = manifest
                    .content
                    .bytes
                    .checked_add(1)
                    .ok_or_else(|| err("snapshot transport bound overflow"))?;
                let copied = io::copy(&mut data.read_handle()?.take(cap), local_stage.writer())?;
                if copied != manifest.content.bytes {
                    return Err(err("incoming snapshot file length differs from manifest"));
                }
            }
            self.artifacts.seal(
                local_stage,
                raw.clone(),
                self.limits.max_stream_bytes,
                |file, m| {
                    self.validate_artifact(file, m, inner.apply_limits)
                        .map(|_| ())
                },
            )?
        };

        let mut stage = SnapshotStageBatch::new(
            inner.limits,
            next,
            self.runtime.stage_records,
            self.runtime.stage_bytes,
        )
        .map_err(meta_state_machine::ApplyError::into_io)?;
        read_snapshot(
            data.read_handle()?,
            &manifest,
            &self.cluster,
            &self.group,
            self.limits,
            |f, k, v| {
                self.typed(&manifest, f, k, v, inner.apply_limits)
                    .map(|r| r.required_features)
            },
            |family, relative, value| {
                if let Some(pending) = stage
                    .stage(family, relative, value)
                    .map_err(meta_state_machine::ApplyError::into_io)?
                {
                    if commit_planned(&inner.db, pending).map_err(ioerr)? != CommitOutcome::Applied
                    {
                        return inner.corrupt("inactive snapshot generation unexpectedly occupied");
                    }
                }
                Ok(())
            },
        )?;
        if let Some(pending) = stage.finish() {
            if commit_planned(&inner.db, pending).map_err(ioerr)? != CommitOutcome::Applied {
                return inner.corrupt("inactive snapshot generation unexpectedly occupied");
            }
        }

        // Full independently re-read staged generation: exact hash/count,
        // every typed value and original local reference closure.
        let view = inner.db.read_view().map_err(ioerr)?;
        let (_, actual) = self.scan(
            &view,
            next,
            &manifest,
            inner.apply_limits,
            io::sink(),
            false,
        )?;
        if actual != manifest.content {
            return inner.corrupt("staged generation differs from canonical content");
        }
        // The sole selected-state owner consumes the original proof after
        // complete staging/readback, checks exact current co-located durable
        // grant/route/anchor/clock, and plans the selector CAS.
        let (select, mut final_check) = match provenance {
            Provenance::Incoming(check) => {
                let grants = grant_inputs(&check.grants);
                let planned = self.run_snapshot_plan(
                    &view,
                    inner,
                    SnapshotSelectInput::Select {
                        generation: old.generation,
                        next_generation: next,
                        manifest: &manifest,
                        manifest_raw: &raw,
                        authorization: SnapshotSelectAuthorization::Incoming {
                            grants: &grants,
                            observed_at: check.observed_at,
                        },
                    },
                )?;
                let (outcome, batch) = snapshot_planned(planned)?;
                (
                    batch.ok_or_else(|| err("snapshot selection plan produced no batch"))?,
                    Some((check, outcome.minimum_grant_expiry)),
                )
            }
            Provenance::IncomingPending(_) => {
                return Err(err(
                    "unqualified external snapshot proof cannot activate a generation",
                ))
            }
            Provenance::LocalCaptured(_) => {
                return Err(err("local snapshot cannot activate a new generation"))
            }
            #[cfg(test)]
            Provenance::Fixture(_) => {
                let planned = self.run_snapshot_plan(
                    &view,
                    inner,
                    SnapshotSelectInput::Select {
                        generation: old.generation,
                        next_generation: next,
                        manifest: &manifest,
                        manifest_raw: &raw,
                        authorization: SnapshotSelectAuthorization::Fixture,
                    },
                )?;
                let (_, batch) = snapshot_planned(planned)?;
                (
                    batch.ok_or_else(|| err("fixture selection plan produced no batch"))?,
                    None,
                )
            }
        };
        drop(view);
        // SnapshotData was validated and immutable durable file published by
        // the one local artifact owner; no remote path or alternate authority.
        // The physical original writer owns the final deadline sample after
        // mutex/CAS and native WriteBatch construction, just before sync WAL.
        // This callback only samples the already-authenticated local clock;
        // no provider/network/role mint or storage mutation inside it.
        match commit_planned_checked(&inner.db, select, || {
            if let Some((check, deadline)) = &mut final_check {
                check
                    .require_live(*deadline)
                    .map_err(|_| meta_storage::GroupError::CommitAdmissionRejected)?;
            }
            Ok(())
        }) {
            Ok(CommitOutcome::Applied) => (),
            Ok(CommitOutcome::CompareFailed) => {
                return inner.corrupt("snapshot selector CAS failed")
            }
            Err(meta_storage::GroupError::CommitAdmissionRejected) => {
                return Err(err(
                    "snapshot original grant expired before physical selector commit",
                ))
            }
            Err(e) => return Err(ioerr(e)),
        }
        // Previously active generation remains inaccessible to ordinary
        // reads. Later bounded reader-drain owner performs safe reclamation.
        Ok(())
    }
}
