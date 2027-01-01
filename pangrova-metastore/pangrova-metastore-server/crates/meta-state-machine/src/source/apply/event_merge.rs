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
    stream::{self as log, Cell},
};

pub(super) struct Evidence {
    pub base: Box<Head>,
    pub frame: Vec<u8>,
    pub template: [u8; 32],
    pub stage: [u8; 32],
    pub rows: u64,
}

/// Resolve the initial accepted head independently of a later merge. Callers
/// enforce the exact Dataset pin and revision of the selected catalog.
pub(in crate::source) fn original_base(
    selected: &mut Selected<'_, '_>,
    current: &Head,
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
    Ok((base.version() == 2
        && current.source == base.source
        && current.schema == base.schema
        && current.store_incarnation == base.store_incarnation
        && (current.version() != 2 || current == &base)
        && !selected.exhausted)
        .then_some(base))
}

pub(super) fn retained(
    selected: &mut Selected<'_, '_>,
    q: &Selection,
    advancing: bool,
) -> io::Result<Option<Evidence>> {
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
    let [terminal] = terminals.as_slice() else {
        return Ok(None);
    };
    let Some(SourceCell::EventDispatch(plan)) =
        selected.source(dispatch::key(g, &row.position.query_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let key = slot::key(g, &plan.seal_hash(), &terminal.template).map_err(err)?;
    let Some(SourceCell::EventSlot(slot)) = selected.source(key)? else {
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
    let Some(base) = original_base(selected, &current)? else {
        return Ok(None);
    };
    // An older pin keeps its own v2 receipts even after adoption. A new v3
    // read may select only a later commit that was itself staged against v3.
    let base = match plan.version {
        2 if current.version() == 2 => base,
        2 if current.version() == 3 && !advancing => base,
        3 if current.version() == 3 && !advancing => {
            let key = merge::Command::key_for(g, &q.source).map_err(err)?;
            let Some(SourceCell::EventPublication(publication::Row::Merge(original))) =
                selected.source(key)?
            else {
                return Ok(None);
            };
            let prior = original.command.selection();
            if !original.command.adopted()
                || prior.fingerprint == q.fingerprint
                || prior.checkpoint == q.checkpoint && prior.ordinal >= q.ordinal
                || original.command.head(&base, current.rows).map_err(err)? != *current
            {
                return Ok(None);
            }
            *current.clone()
        }
        _ => return Ok(None),
    };
    if !declaration.event_table()
        || declaration.source != q.source
        || declaration.schema_sha256 != q.schema
        || base.source != q.source
        || base.membership != q.membership
        || base.schema != q.schema
        || base.manifest.content_sha256 != q.manifest
        || terminal.rows == 0
        || slot.issue.table_id != q.source.table_id
        || slot.issue.membership != q.membership
        || slot.issue.manifest != q.manifest
        || slot.issue.store != base.store_incarnation
        || slot.issue.catalog_revision != q.source.deployment_revision
        || selected.exhausted
    {
        return Ok(None);
    }
    let frame = merge::retained_frame(&declaration.document, &slot, terminal).map_err(err)?;
    Ok(Some(Evidence {
        base: Box::new(base),
        frame,
        template: terminal.template,
        stage: terminal.stage,
        rows: terminal.rows,
    }))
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
