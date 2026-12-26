//! Account for and reclaim inactive generations while holding the state owner's gate.
use super::{err, ioerr, SnapshotOwner, StateMachine};
use crate::state_machine::apply::Inner;
use meta_protocol::{
    snapshot::SnapshotFamily,
    state::{self, ACTIVE_GENERATION_KEY, GENERATION_HIGH_WATER_KEY},
};
use meta_state_machine::ApplyLimits;
use meta_storage::{AtomicBatch, CommitOutcome, Family, ReadView, ScanStart, StateFamily};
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
        let high_raw = Self::get(&view, Family::HardState, GENERATION_HIGH_WATER_KEY)?;
        let high = state::decode_active_generation(&high_raw).map_err(ioerr)?;
        if high < selected.generation {
            return inner.corrupt("invalid high water during retired generation collection");
        }
        self.namespace_check(&view, inner.apply_limits)?;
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
                GENERATION_HIGH_WATER_KEY,
                Some(&high_raw),
            )
            .map_err(ioerr)?;
        let mut count = 0usize;
        let mut bytes = 0usize;
        'families: for (family, physical, cf) in [
            (SnapshotFamily::State, StateFamily::State, Family::State),
            (
                SnapshotFamily::Auxiliary,
                StateFamily::Auxiliary,
                Family::Auxiliary,
            ),
        ] {
            for (start, end) in self.inactive_ranges(selected.generation)? {
                let mut c = view
                    .state_cursor(physical, ScanStart::Inclusive(&start), Some(&end))
                    .map_err(ioerr)?;
                loop {
                    let page = c
                        .next_page(
                            inner.apply_limits.scan_records,
                            inner.apply_limits.scan_bytes,
                        )
                        .map_err(ioerr)?;
                    if page.records.is_empty() && page.has_more {
                        return Err(err("retired generation collector made no progress"));
                    }
                    for row in page.records {
                        self.retired_record(
                            selected.generation,
                            high,
                            family,
                            &row.key,
                            &row.value,
                            inner.apply_limits,
                        )?;
                        let amount = row
                            .key
                            .len()
                            .checked_mul(2)
                            .and_then(|n| n.checked_add(row.value.len()))
                            .ok_or_else(|| err("retired generation collector byte overflow"))?;
                        if amount > self.runtime.gc_bytes {
                            return Err(err("retired record exceeds collector batch"));
                        }
                        if count >= self.runtime.gc_records
                            || bytes
                                .checked_add(amount)
                                .is_none_or(|n| n > self.runtime.gc_bytes)
                        {
                            break 'families;
                        }
                        batch
                            .compare(cf, &row.key, Some(&row.value))
                            .map_err(ioerr)?;
                        batch.delete(cf, &row.key).map_err(ioerr)?;
                        count += 1;
                        bytes += amount;
                    }
                    if !page.has_more {
                        break;
                    }
                }
            }
        }
        drop(view);
        if count > 0 && inner.db.commit(batch).map_err(ioerr)? != CommitOutcome::Applied {
            return inner.corrupt("retired generation selector/record CAS failed");
        }
        Ok(count)
    }
}

impl StateMachine {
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
