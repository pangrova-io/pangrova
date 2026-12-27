//! Account for and reclaim inactive generations while holding the state owner's gate.
use super::{err, ioerr, snapshot_planned, RaftReplica, SnapshotOwner};
use crate::replica::apply::{commit_planned, Inner};
use meta_protocol::{snapshot::SnapshotFamily, state};
use meta_state_machine::{ApplyLimits, SnapshotSelectInput};
use meta_storage::{CommitOutcome, ReadView, ScanStart, StateFamily};
use std::io;

impl SnapshotOwner {
    fn inactive_ranges(&self, active: u64) -> io::Result<[(Vec<u8>, Vec<u8>); 2]> {
        let (start, end) = state::generation_range(active).map_err(ioerr)?;
        Ok([(vec![1], start), (end, vec![2])])
    }

    /// Every state/aux record belongs to exactly one canonical generation.
    /// Do not silently ignore unknown old-format key prefixes.
    pub(super) fn namespace_check(
        &self,
        view: &ReadView<'_>,
        apply: ApplyLimits,
    ) -> io::Result<()> {
        for family in [StateFamily::State, StateFamily::Auxiliary] {
            let mut before = view
                .state_cursor(family, ScanStart::Beginning, Some(&[1]))
                .map_err(ioerr)?;
            if !before
                .next_page(1, apply.scan_bytes)
                .map_err(ioerr)?
                .records
                .is_empty()
            {
                return Err(err("unknown state generation key version"));
            }
            let mut after = view
                .state_cursor(family, ScanStart::Inclusive(&[2]), None)
                .map_err(ioerr)?;
            if !after
                .next_page(1, apply.scan_bytes)
                .map_err(ioerr)?
                .records
                .is_empty()
            {
                return Err(err("unknown state generation key version"));
            }
        }
        Ok(())
    }

    fn retired_record(
        &self,
        active: u64,
        high: u64,
        family: SnapshotFamily,
        key: &[u8],
        value: &[u8],
        apply: ApplyLimits,
    ) -> io::Result<()> {
        let (generation, relative) = state::split_generation_key(key).map_err(ioerr)?;
        if generation == active || generation > high {
            return Err(err(
                "inactive generation range violates durable selector/highwater",
            ));
        }
        // Old interrupted generation may legitimately be partial; each cell
        // was canonical, but never reinterpret it as the current state.
        state::validate_relative_record(
            family == SnapshotFamily::Auxiliary,
            relative,
            value,
            apply.max_receipt_bytes,
            apply.max_anchors,
        )
        .map_err(ioerr)?;
        Ok(())
    }

    pub(super) fn inactive_usage(
        &self,
        view: &ReadView<'_>,
        active: u64,
        high: u64,
        apply: ApplyLimits,
    ) -> io::Result<(u64, u64)> {
        self.namespace_check(view, apply)?;
        let mut records = 0u64;
        let mut bytes = 0u64;
        for (family, physical) in [
            (SnapshotFamily::State, StateFamily::State),
            (SnapshotFamily::Auxiliary, StateFamily::Auxiliary),
        ] {
            for (start, end) in self.inactive_ranges(active)? {
                let mut c = view
                    .state_cursor(physical, ScanStart::Inclusive(&start), Some(&end))
                    .map_err(ioerr)?;
                loop {
                    let page = c
                        .next_page(apply.scan_records, apply.scan_bytes)
                        .map_err(ioerr)?;
                    if page.records.is_empty() && page.has_more {
                        return Err(err("inactive generation scan made no progress"));
                    }
                    for row in page.records {
                        self.retired_record(active, high, family, &row.key, &row.value, apply)?;
                        records = records
                            .checked_add(1)
                            .ok_or_else(|| err("inactive count overflow"))?;
                        let len = row
                            .key
                            .len()
                            .checked_add(row.value.len())
                            .ok_or_else(|| err("inactive byte overflow"))?;
                        bytes = bytes
                            .checked_add(
                                u64::try_from(len).map_err(|_| err("inactive byte overflow"))?,
                            )
                            .ok_or_else(|| err("inactive byte overflow"))?;
                        if records > self.runtime.max_inactive_records
                            || bytes > self.runtime.max_inactive_bytes
                        {
                            return Err(err("inactive generation quota exhausted; no allocation"));
                        }
                    }
                    if !page.has_more {
                        break;
                    }
                }
            }
        }
        Ok((records, bytes))
    }

    /// Called only under the single state owner's serialization gate.
    /// Once zero old views have been observed after durable selector commit,
    /// newly created views can only observe the current selector. Never
    /// reclaim from an uncertain physical outcome or a pinned old view.
    pub(super) fn collect_retired(&self, inner: &Inner) -> io::Result<usize> {
        if !inner.db.read_views_drained().map_err(ioerr)? {
            return Ok(0);
        }
        let view = inner.db.read_view().map_err(ioerr)?;
        let selected = inner.selected(&view)?;
        let planned = self.run_snapshot_plan(
            &view,
            inner,
            SnapshotSelectInput::CollectRetired {
                generation: selected.generation,
            },
        )?;
        let (outcome, batch) = snapshot_planned(planned)?;
        drop(view);
        if let Some(batch) = batch {
            if commit_planned(&inner.db, batch).map_err(ioerr)? != CommitOutcome::Applied {
                return inner.corrupt("retired generation selector/record CAS failed");
            }
        }
        Ok(outcome.reclaimed_records)
    }
}

impl RaftReplica {
    /// One bounded owned maintenance action. Service scheduling remains
    /// with the actual placement supervisor; no background alternate writer.
    pub async fn collect_retired(&self) -> io::Result<usize> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| {
                let rows = owner.collect_retired(inner)?;
                owner.collect_artifacts(inner)?;
                Ok(rows)
            })
            .await
    }
}
