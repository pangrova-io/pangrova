// SPDX-License-Identifier: Apache-2.0
//! Resolve an event base and its published Arrow stage by immutable checkpoint
//! ordinal. The current stream name alone must never select a replacement.
use super::*;
use meta_protocol::source::{
    event::{
        Head, dispatch,
        merge::{self, Selection},
        publication, slot,
    },
    lance,
    stream::{self as log, Cell, history::Terminal},
};

pub(super) struct Evidence {
    pub base: Box<Head>,
    pub frame: Vec<u8>,
    pub template: [u8; 32],
    pub stage: [u8; 32],
    pub rows: u64,
}

/// A previous pin always names its own version. A v3 reader must also see the
/// adopted merge which produced every object in the current head. For a CDC
/// read the selected stage must be newer than the one consumed by that merge.
pub(in crate::source) fn history_base(
    selected: &mut Selected<'_, '_>,
    current: &Head,
    version: u64,
    stage: Option<&Selection>,
) -> io::Result<Option<Head>> {
    let key = publication::creation_key(selected.generation, &current.source).map_err(err)?;
    let Some(SourceCell::EventPublication(publication::Row::Creation(intent))) =
        selected.source(key)?
    else {
        return Ok(None);
    };
    let Some(base) = intent.head().map_err(err)? else {
        return Ok(None);
    };
    if base.version() != 2
        || current.source != base.source
        || current.schema != base.schema
        || current.store_incarnation != base.store_incarnation
        || current.version() == 2 && current != &base
        || selected.exhausted
    {
        return Ok(None);
    }
    if version == 2 {
        return Ok(Some(base));
    }
    if version != 3 || current.version() != 3 {
        return Ok(None);
    }
    let key = merge::Command::key_for(selected.generation, &current.source).map_err(err)?;
    let Some(SourceCell::EventPublication(publication::Row::Merge(original))) = selected.source(key)?
    else {
        return Ok(None);
    };
    let prior = original.command.selection();
    if !original.command.adopted()
        || stage.is_some_and(|q| {
            prior.fingerprint == q.fingerprint
                || prior.checkpoint == q.checkpoint && prior.ordinal >= q.ordinal
        })
        || original.command.head(&base, current.rows).map_err(err)? != *current
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(current.clone()))
}

struct Inventory {
    base: Box<Head>,
    declaration: Vec<u8>,
    seal: [u8; 32],
    stages: Vec<Terminal>,
}

fn inventory(
    selected: &mut Selected<'_, '_>,
    q: &Selection,
    advancing: bool,
) -> io::Result<Option<Inventory>> {
    let g = selected.generation;
    let t = &q.source.table;
    let id = q.source.table_uuid().map_err(err)?;
    let Some(SourceCell::StreamCheckpoint(enrollment)) =
        selected.source(log::checkpoint::key(g, &q.checkpoint).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(stream) = crate::source::stream::head(selected, &t.tenant, &q.stream)? else {
        return Ok(None);
    };
    if stream.identity != enrollment.identity
        || stream.identity.subject.tenant != t.tenant
        || stream.identity.subject.principal != q.principal
        || stream.identity.table != *t
        || stream.identity.checkpoint != q.checkpoint
        || enrollment.provider != q.source_provider
        || enrollment.incarnation != q.source_incarnation
    {
        return Ok(None);
    }
    let Some(SourceCell::Stream(progress)) =
        selected.source(log::progress_key(g, &q.checkpoint).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Cell::Progress(progress) = *progress else {
        return Ok(None);
    };
    let key = log::receipt_key(g, &q.checkpoint, q.ordinal).map_err(err)?;
    let Some((revision, SourceCell::Stream(row))) = selected.table_cell(key)? else {
        return Ok(None);
    };
    let Cell::Receipt(row) = *row else {
        return Ok(None);
    };
    let index = log::position_key(g, &row.position.query_id).map_err(err)?;
    if revision != row.applied
        || !progress.matches_enrollment(&enrollment)
        || progress.table_uuid != id
        || !row.belongs(&enrollment, &progress)
        || row.table_uuid != id
        || row.position.ordinal != q.ordinal
        || row.fingerprint != q.fingerprint
        || advancing && (row.previous_event.is_some() || progress.last_event != Some(q.fingerprint))
        || !matches!(selected.table_cell(index)?,Some((r,SourceCell::Stream(c))) if r==revision
                     && matches!(*c,Cell::Position(ref p) if p==&row.position))
    {
        return Ok(None);
    }
    let Some(terminals) = event_posting::committed_terminals(selected, &enrollment, &row)? else {
        return Ok(None);
    };
    let Some(SourceCell::EventDispatch(plan)) =
        selected.source(dispatch::key(g, &row.position.query_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::LanceDeclaration(d)) =
        selected.source(lance::declaration_key(g, id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let lance::Slot::Document(declaration) = *d else {
        return Ok(None);
    };
    let key = published::source_head_key(g, &q.source).map_err(err)?;
    let Some(SourceCell::EventHead(current)) = selected.source(key)? else {
        return Ok(None);
    };
    if advancing && (current.version() != 2 || plan.version != 2) {
        return Ok(None);
    }
    let Some(base) = history_base(selected, &current, plan.version, Some(q))? else {
        return Ok(None);
    };
    if !declaration.event_table()
        || declaration.source != q.source
        || declaration.schema_sha256 != q.schema
        || base.source != q.source
        || base.membership != q.membership
        || base.schema != q.schema
        || base.manifest.content_sha256 != q.manifest
        || terminals.is_empty()
        || terminals.iter().any(|t| t.rows == 0 || t.stage == [0; 32])
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(Inventory {
        base: Box::new(base),
        declaration: declaration.document,
        seal: plan.seal_hash(),
        stages: terminals,
    }))
}

fn append_original(
    selected: &mut Selected<'_, '_>,
    held: &Inventory,
    terminal: &Terminal,
    frame: &mut Vec<u8>,
) -> io::Result<bool> {
    let key = slot::key(selected.generation, &held.seal, &terminal.template).map_err(err)?;
    let Some(SourceCell::EventSlot(slot)) = selected.source(key)? else {
        return Ok(false);
    };
    let base = &held.base;
    if slot.issue.table_id != base.source.table_id
        || slot.issue.membership != base.membership
        || slot.issue.manifest != base.manifest.content_sha256
        || slot.issue.store != base.store_incarnation
        || slot.issue.catalog_revision != base.source.deployment_revision
        || selected.exhausted
    {
        return Ok(false);
    }
    merge::append_stage(frame, &slot, terminal).map_err(err)?;
    Ok(true)
}

/// A merge must consume the complete, single-stage commit. A one-item page
/// is insufficient even when it happens to be the final page.
pub(super) fn retained(
    selected: &mut Selected<'_, '_>,
    q: &Selection,
    advancing: bool,
) -> io::Result<Option<Evidence>> {
    let Some(held) = inventory(selected, q, advancing)? else {
        return Ok(None);
    };
    let [terminal] = held.stages.as_slice() else {
        return Ok(None);
    };
    let mut frame = merge::retained_frame(&held.declaration).map_err(err)?;
    if !append_original(selected, &held, terminal, &mut frame)? {
        return Ok(None);
    }
    Ok(Some(Evidence {
        base: held.base,
        frame,
        template: terminal.template,
        stage: terminal.stage,
        rows: terminal.rows,
    }))
}

pub(super) fn history(
    selected: &mut Selected<'_, '_>,
    request: &merge::RetainedRead,
) -> io::Result<Option<(Box<Head>, Vec<u8>)>> {
    let Some(page) = &request.page else {
        return Ok(retained(selected, &request.selection, false)?.map(|e| (e.base, e.frame)));
    };
    let Some(mut held) = inventory(selected, &request.selection, false)? else {
        return Ok(None);
    };
    let Some(range) = page_range(&mut held.stages, page) else {
        return Ok(None);
    };
    let mut frame = merge::stage_page_frame(range.len(), range.end < held.stages.len()).map_err(err)?;
    for terminal in &held.stages[range] {
        if !append_original(selected, &held, terminal, &mut frame)? {
            return Ok(None);
        }
    }
    Ok(Some((held.base, frame)))
}

// Verify the committed digest in template order before sorting for the read API.
fn page_range(stages: &mut [Terminal], page: &merge::StagePage) -> Option<std::ops::Range<usize>> {
    stages.sort_unstable_by_key(|t| t.stage);
    if !(1..=1024).contains(&page.limit) || stages.windows(2).any(|w| w[0].stage == w[1].stage) {
        return None;
    }
    let start = match page.after {
        None => 0,
        Some(after) => stages.binary_search_by_key(&after, |t| t.stage).ok()? + 1,
    };
    Some(start..(start + usize::from(page.limit)).min(stages.len()))
}

impl table::LogicalRow for merge::Record {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        vec![SourceCell::EventPublication(publication::Row::Merge(
            self.clone(),
        ))]
    }
}

/// Recheck the current published base and CDC predecessor at each issued effect.
/// Only the terminal transition may advance the head in the receipt's own batch.
pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    next: &merge::Command,
    applied_revision: u64,
) -> Result<(Vec<Change>, bool), PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let q = next.selection();
    let key = next.key(selected.generation).map_err(err)?;
    let before = match selected.source(key)? {
        Some(SourceCell::EventPublication(publication::Row::Merge(m))) => Some(m),
        None => None,
        _ => return Err(conflict()),
    };
    if !next.advances(before.as_ref().map(|v| v.command.as_ref())) {
        return Err(conflict());
    }
    let proof = retained(selected, q, true)?.ok_or_else(conflict)?;
    if next.stage() != proof.stage
        || before
            .as_ref()
            .is_some_and(|v| v.template != proof.template)
    {
        return Err(conflict());
    }
    let row = merge::Record {
        command: Box::new(next.clone()),
        template: proof.template,
    };
    let mut changes = selected
        .plan_row(before.as_ref(), Some(&row), applied_revision)?
        .ok_or_else(conflict)?;
    if next.adopted() {
        let key = published::source_head_key(selected.generation, &q.source).map_err(err)?;
        let head = next.head(&proof.base, proof.rows).map_err(|_| conflict())?;
        changes.push(Change::Put(
            key,
            SourceCell::EventHead(Box::new(head))
                .encode(applied_revision)
                .map_err(err)?,
        ));
    }
    Ok((changes, next.entered()))
}

#[cfg(test)]
mod tests {
    use super::{Terminal, merge::StagePage, page_range};

    #[test]
    fn history_pages_require_a_unique_member_of_the_original_commit_as_cursor() {
        let stage = |n: u8| Terminal {
            template: [n; 32],
            stage: [n; 32],
            request: [3; 32],
            shard: [4; 16],
            version: 1,
            epoch: 1,
            inserted: 1,
            rows: 1,
        };
        let mut stages = [stage(7), stage(2), stage(4)];
        let mut page = StagePage { after: None, limit: 2 };
        assert_eq!(page_range(&mut stages, &page), Some(0..2));
        assert_eq!(stages[0].stage, [2; 32]);
        page.after = Some([4; 32]);
        assert_eq!(page_range(&mut stages, &page), Some(2..3));
        page.after = Some([7; 32]);
        assert_eq!(page_range(&mut stages, &page), Some(3..3));
        page.after = Some([5; 32]);
        assert_eq!(page_range(&mut stages, &page), None);
        page.after = None;
        stages[2].stage = [2; 32];
        assert_eq!(page_range(&mut stages, &page), None);
    }
}
