//! Deterministic snapshot generation, selection, grant/history staging and
//! inactive generation reclamation planning.
use super::{ApplyError, PlanContext, PlanOutput, Planned, SelectedHardState};
use crate::ApplyLimits;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::transfer::ArchiveActor,
    snapshot::{SnapshotFamily, SnapshotLimits, SnapshotManifest},
    state::{self, ACTIVE_GENERATION_KEY, GENERATION_HIGH_WATER_KEY},
};
use meta_storage::{AtomicBatch, BatchLimits, Family, ReadView, ScanStart, StateFamily};
use std::io;

mod select;

pub(super) fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}

pub(super) fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub(super) fn get(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(ioerr)?
        .ok_or_else(|| err("snapshot generation missing exact referenced record"))
}

/// Bounded runtime configuration needed by snapshot planning.
pub struct SnapshotPlanContext {
    pub limits: SnapshotLimits,
    pub grant_scope_capacity: usize,
    pub stage_records: usize,
    pub stage_bytes: usize,
    pub gc_records: usize,
    pub gc_bytes: usize,
    pub max_inactive_records: u64,
    pub max_inactive_bytes: u64,
    pub scan_limits: ApplyLimits,
}

/// Identity of one exact original locally persisted snapshot install grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotGrantInput {
    pub route: MetaScopeRoute,
    pub actor: ArchiveActor,
    pub credential_sha256: [u8; 32],
    pub revision: u64,
    pub sha256: [u8; 32],
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SnapshotPlanOutcome {
    pub next_generation: Option<u64>,
    pub minimum_grant_expiry: Option<InstantValue>,
    pub reclaimed_records: usize,
    pub published_selection: bool,
}

pub enum SnapshotSelectAuthorization<'a> {
    Incoming {
        grants: &'a [SnapshotGrantInput],
        observed_at: InstantValue,
    },
    /// Only Raft's test dependency enables installation into a pristine fixture.
    #[cfg(feature = "snapshot-test-fixtures")]
    Fixture,
}

/// One snapshot selector/retention planning input.
pub enum SnapshotSelectInput<'a> {
    AllocateGeneration {
        generation: u64,
    },
    Select {
        generation: u64,
        next_generation: u64,
        manifest: &'a SnapshotManifest,
        manifest_raw: &'a [u8],
        authorization: SnapshotSelectAuthorization<'a>,
    },
    ValidateGrants {
        generation: u64,
        manifest: &'a SnapshotManifest,
        grants: &'a [SnapshotGrantInput],
        observed_at: InstantValue,
    },
    CollectRetired {
        generation: u64,
    },
    PublishSelection {
        manifest: &'a SnapshotManifest,
        manifest_raw: &'a [u8],
    },
}

fn selected_hard_state(
    view: &ReadView<'_>,
    generation: u64,
) -> Result<SelectedHardState, ApplyError> {
    let selected = super::selected_hard_state(view)?;
    if selected.generation != generation {
        return Err(ApplyError::corrupt(
            "snapshot plan generation differs from durable active generation",
        ));
    }
    Ok(selected)
}

fn inactive_ranges(active: u64) -> io::Result<[(Vec<u8>, Vec<u8>); 2]> {
    let (start, end) = state::generation_range(active).map_err(ioerr)?;
    Ok([(vec![1], start), (end, vec![2])])
}

fn namespace_check(view: &ReadView<'_>, apply: ApplyLimits) -> io::Result<()> {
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
    // Old interrupted generation may legitimately be partial; each cell was
    // canonical, but never reinterpret it as the current state.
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

pub(super) fn plan_snapshot(
    input: SnapshotSelectInput<'_>,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
) -> Result<Planned, ApplyError> {
    let snapshot = ctx
        .snapshot
        .ok_or_else(|| ApplyError::internal("snapshot plan requires snapshot plan context"))?;
    match input {
        SnapshotSelectInput::AllocateGeneration { generation } => {
            allocate_generation(generation, view, ctx, snapshot)
        }
        SnapshotSelectInput::Select {
            generation,
            next_generation,
            manifest,
            manifest_raw,
            authorization,
        } => select::plan_select(
            generation,
            next_generation,
            manifest,
            manifest_raw,
            authorization,
            view,
            ctx,
            snapshot,
        ),
        SnapshotSelectInput::ValidateGrants {
            generation,
            manifest,
            grants,
            observed_at,
        } => select::plan_validate_grants(
            generation,
            manifest,
            grants,
            observed_at,
            view,
            ctx,
            snapshot,
        ),
        SnapshotSelectInput::CollectRetired { generation } => {
            collect_retired(generation, view, ctx, snapshot)
        }
        SnapshotSelectInput::PublishSelection {
            manifest,
            manifest_raw,
        } => select::plan_publish_selection(manifest, manifest_raw, view, ctx, snapshot),
    }
}

fn allocate_generation(
    generation: u64,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
    snapshot: &SnapshotPlanContext,
) -> Result<Planned, ApplyError> {
    let selected = selected_hard_state(view, generation)?;
    let high_raw = get(view, Family::HardState, GENERATION_HIGH_WATER_KEY)
        .map_err(|_| ApplyError::corrupt("generation high water missing"))?;
    let high = state::decode_active_generation(&high_raw)
        .map_err(|_| ApplyError::corrupt("invalid generation high water"))?;
    if high < selected.generation {
        return Err(ApplyError::corrupt(
            "generation high water precedes active generation",
        ));
    }
    let next = high
        .checked_add(1)
        .ok_or_else(|| ApplyError::corrupt("snapshot generation identity exhausted"))?;
    let next_raw = state::encode_active_generation(next).map_err(ioerr)?;
    // Confirm both inactive generation ranges are empty; never reuse an
    // interrupted or uncertain generation id.
    let (start, end) = state::generation_range(next).map_err(ioerr)?;
    for family in [StateFamily::State, StateFamily::Auxiliary] {
        let mut c = view
            .state_cursor(family, ScanStart::Inclusive(&start), Some(&end))
            .map_err(ioerr)?;
        if !c
            .next_page(1, snapshot.scan_limits.scan_bytes)
            .map_err(ioerr)?
            .records
            .is_empty()
        {
            return Err(ApplyError::corrupt(
                "unallocated generation already has records",
            ));
        }
    }
    let mut batch = AtomicBatch::new(ctx.batch);
    batch
        .compare(
            Family::HardState,
            GENERATION_HIGH_WATER_KEY,
            Some(&high_raw),
        )
        .map_err(ioerr)?;
    batch
        .compare(
            Family::HardState,
            ACTIVE_GENERATION_KEY,
            Some(&selected.selector_raw),
        )
        .map_err(ioerr)?;
    batch
        .put(Family::HardState, GENERATION_HIGH_WATER_KEY, &next_raw)
        .map_err(ioerr)?;
    Ok(Planned {
        output: PlanOutput::Snapshot(SnapshotPlanOutcome {
            next_generation: Some(next),
            ..SnapshotPlanOutcome::default()
        }),
        batch: Some(batch),
    })
}

fn collect_retired(
    generation: u64,
    view: &ReadView<'_>,
    ctx: &PlanContext<'_>,
    snapshot: &SnapshotPlanContext,
) -> Result<Planned, ApplyError> {
    let selected = selected_hard_state(view, generation)?;
    let high_raw = get(view, Family::HardState, GENERATION_HIGH_WATER_KEY).map_err(|_| {
        ApplyError::corrupt("invalid high water during retired generation collection")
    })?;
    let high = state::decode_active_generation(&high_raw).map_err(ioerr)?;
    if high < selected.generation {
        return Err(ApplyError::corrupt(
            "invalid high water during retired generation collection",
        ));
    }
    namespace_check(view, snapshot.scan_limits)?;
    let mut batch = AtomicBatch::new(ctx.batch);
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
        for (start, end) in inactive_ranges(selected.generation)? {
            let mut c = view
                .state_cursor(physical, ScanStart::Inclusive(&start), Some(&end))
                .map_err(ioerr)?;
            loop {
                let page = c
                    .next_page(
                        snapshot.scan_limits.scan_records,
                        snapshot.scan_limits.scan_bytes,
                    )
                    .map_err(ioerr)?;
                if page.records.is_empty() && page.has_more {
                    return Err(err("retired generation collector made no progress").into());
                }
                for row in page.records {
                    retired_record(
                        selected.generation,
                        high,
                        family,
                        &row.key,
                        &row.value,
                        snapshot.scan_limits,
                    )?;
                    let amount = row
                        .key
                        .len()
                        .checked_mul(2)
                        .and_then(|n| n.checked_add(row.value.len()))
                        .ok_or_else(|| err("retired generation collector byte overflow"))?;
                    if amount > snapshot.gc_bytes {
                        return Err(err("retired record exceeds collector batch").into());
                    }
                    if count >= snapshot.gc_records
                        || bytes
                            .checked_add(amount)
                            .is_none_or(|n| n > snapshot.gc_bytes)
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
    Ok(Planned {
        output: PlanOutput::Snapshot(SnapshotPlanOutcome {
            reclaimed_records: count,
            ..SnapshotPlanOutcome::default()
        }),
        batch: (count > 0).then_some(batch),
    })
}

/// Bounded staging batch for one inactive snapshot generation. The state
/// machine constructs/flushes batches; the meta-raft adapter commits them
/// under its existing state gate.
pub struct SnapshotStageBatch {
    limits: BatchLimits,
    stage_records: usize,
    stage_bytes: usize,
    prefix: Vec<u8>,
    batch: AtomicBatch,
    count: usize,
    bytes: usize,
}

impl SnapshotStageBatch {
    pub fn new(
        limits: BatchLimits,
        generation: u64,
        stage_records: usize,
        stage_bytes: usize,
    ) -> Result<Self, ApplyError> {
        let prefix = state::generation_prefix(generation).map_err(ioerr)?;
        Ok(Self {
            limits,
            stage_records,
            stage_bytes,
            prefix,
            batch: AtomicBatch::new(limits),
            count: 0,
            bytes: 0,
        })
    }

    /// Stage one canonical snapshot row. Returns a full batch that must be
    /// committed by the caller before the next call; the row is retained in a
    /// fresh batch when a flush occurs.
    pub fn stage(
        &mut self,
        family: SnapshotFamily,
        relative: &[u8],
        value: &[u8],
    ) -> Result<Option<AtomicBatch>, ApplyError> {
        let mut key = self.prefix.clone();
        key.extend(relative);
        let amount = key
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(value.len()))
            .ok_or_else(|| err("snapshot stage byte overflow"))?;
        if amount > self.stage_bytes {
            return Err(err("snapshot record exceeds stage batch").into());
        }
        let mut ready = None;
        if self.count >= self.stage_records
            || self
                .bytes
                .checked_add(amount)
                .is_none_or(|n| n > self.stage_bytes)
        {
            ready = Some(std::mem::replace(
                &mut self.batch,
                AtomicBatch::new(self.limits),
            ));
            self.count = 0;
            self.bytes = 0;
        }
        let cf = match family {
            SnapshotFamily::State => Family::State,
            SnapshotFamily::Auxiliary => Family::Auxiliary,
        };
        self.batch.compare(cf, &key, None).map_err(ioerr)?;
        self.batch.put(cf, &key, value).map_err(ioerr)?;
        self.count += 1;
        self.bytes += amount;
        Ok(ready)
    }

    pub fn finish(self) -> Option<AtomicBatch> {
        (self.count > 0).then_some(self.batch)
    }
}
