// SPDX-License-Identifier: Apache-2.0
//! A grouped query over the first ordinary append has no before snapshot.
//! Verify its old, possibly drained, declaration as evidence only. The new
//! reader must hold current authority on the exact first native publication.
use super::*;
use crate::source::apply::retained;
use meta_protocol::{
    managed::iceberg::{IcebergInputProvenance, IcebergSnapshot, OrdinaryFirstHistory},
    source::materialization::{FirstSnapshot, OriginalSourceProof, RetainedRole},
};

pub(super) fn current(
    selected: &mut Selected<'_, '_>,
    seed: &Seed,
    first: &FirstSnapshot,
    route: &MetaScopeRoute,
    now: InstantValue,
    through: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let g = selected.generation;
    let req = &seed.request;
    let Some((revision, Cell::Declared(row))) =
        selected.table_cell::<Cell>(req.identity.key(g).map_err(err)?)?
    else { return Ok(false) };
    let Some((at, Cell::Capture(base))) =
        selected.table_cell::<Cell>(capture_key(g, &first.base_generation).map_err(err)?)?
    else { return Ok(false) };
    if at > revision || !base.matches(&row, at) || !seed.current(&row)
    {
        return Ok(false);
    }
    let schedule = match super::super::materialization::schedule(selected, &row) {
        Ok(Some(schedule)) => schedule,
        Err(PlanError::Storage(error)) => return Err(error),
        _ => return Ok(false),
    };
    if base.history_origin.is_none_or(|origin| origin.definition_revision != schedule.definition_revision) {
        return Ok(false);
    }
    let original = &base.refresh.request;
    let Some((cut, Cell::RetainedSource(prior))) = selected.table_cell::<Cell>(
        retained::selected_key(g, &original.owner.execution_id, RetainedRole::Target)?,
    )? else { return Ok(false) };
    let OriginalSourceProof::Empty { declaration_sha256 } = &prior.proof else { return Ok(false) };
    if !first.matches_original(req, seed.definition_sha256, &base, &prior).map_err(err)?
        || !retained::original_custody(selected, cut, &prior, base.published_at, now)?
    {
        return Ok(false);
    }
    let Some(input) = retained::input_request(selected, req, 2, now, through, route, provider)?
    else { return Ok(false) };
    let table = &input.table;
    if !matches!(input.provenance, IcebergInputProvenance::NativeMembershipEvidence { .. })
        || input.snapshot.snapshot_id != first.target_snapshot
        || input.snapshot.head_sha256 != first.target_head_sha256
        || table.location != prior.root || table.catalog_revision != prior.catalog_revision
        || table.previous_metadata_location.as_ref() != Some(&prior.metadata_uri)
        || table.generated.is_some() || table.ordinary.is_some()
    {
        return Ok(false);
    }
    let Some((accepted, SourceCell::OrdinaryIcebergFirstHistory(history))) =
        selected.table_cell::<SourceCell>(OrdinaryFirstHistory::table_key(g, table).map_err(err)?)?
    else { return Ok(false) };
    let empty = &history.empty;
    let Some(declaration) = &empty.ordinary else { return Ok(false) };
    if accepted != history.accepted_at.index || accepted <= at
        || !history.accepted_at.at_or_before(selected.applied)
        || !base.applied.at_or_before(history.accepted_at)
        || history.accepted_head_sha256 != first.target_head_sha256
        || empty.table_identity() != table.table_identity() || empty.table_uuid != table.table_uuid
        || empty.catalog_revision != table.catalog_revision || empty.catalog_incarnation != table.catalog_incarnation
        || empty.location != table.location || empty.metadata_location != prior.metadata_uri
        || declaration.metadata != prior.metadata
        || declaration.fields.len() != input.policy.columns.len()
        || input.policy.columns.iter().any(|c| declaration.fields.get(&c.field_id) != Some(&c.name))
        || IcebergSnapshot::empty_declaration(empty, *declaration_sha256).map_err(err)?.head_sha256 != prior.head_sha256
    {
        return Ok(false);
    }
    let slot = &history.next_slot;
    let Some((sr, SourceCell::OrdinaryIcebergAppendSlot(sealed))) =
        selected.table_cell::<SourceCell>(slot.key(g).map_err(err)?)?
    else { return Ok(false) };
    let Some((jr, SourceCell::ManagedFormatJournal(journal))) = selected.table_cell::<SourceCell>(
        published::original_journal_key(g, &slot.owner.write.owner.execution_id).map_err(err)?,
    )? else { return Ok(false) };
    if sr != sealed.last().index || jr != accepted
        || selected.source(slot.claim_key(g).map_err(err)?)?
            != Some(SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.clone())))
    {
        return Ok(false);
    }
    let head = history.project(&journal, &sealed).map_err(err)?;
    Ok(!selected.exhausted && input.snapshot.require_head(table, &head).is_ok()
        && head.metadata == input.policy.metadata && head.previous_metadata.as_ref() == Some(&prior.metadata))
}
