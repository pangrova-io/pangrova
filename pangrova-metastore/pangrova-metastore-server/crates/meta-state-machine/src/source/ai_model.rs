// SPDX-License-Identifier: Apache-2.0
//! Point and directory reads apply model privileges and the requested AI model
//! kind in the same selected view. Legacy embedding records remain readable
//! through the embedding path and are skipped by this AI-model directory.
use super::{err, load_acl, table::LogicalRow, ReadView, Selected};
use meta_protocol::{
    source::{
        ai_model::{self, AiModelDirectory, Model, Query},
        publication::SourceCell,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};
use std::io;

impl LogicalRow for Model {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![SourceCell::AiModel(Box::new(self.clone()))]
    }
}

pub fn read_ai_models(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &Query,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<AiModelDirectory>> {
    if !query.valid() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(owner) = load_acl(&mut selected, &query.tenant, &query.principal)? else {
        return Ok(selected.exhausted.then_some(AiModelDirectory::Capacity));
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    if acl.require_active(&query.principal, &query.tenant).is_err() {
        return Ok(None);
    }
    let mut rows = Vec::new();
    if let Some(name) = &query.name {
        if !acl.covers_model(name, query.manage) {
            return Ok(None);
        }
        let key = ai_model::key(generation, &query.tenant, name).map_err(err)?;
        match selected.source(key)? {
            Some(SourceCell::AiModel(model)) => {
                if query.kind.is_none_or(|kind| kind == model.kind) {
                    rows.push(*model);
                }
            }
            // A legacy embedding record or another primary cell is not an AI
            // model revision; the point lookup reports absence, never a
            // different kind under the same logical name.
            Some(SourceCell::Embedding(_)) | None => {}
            Some(_) => return Err(err("unexpected AI model record")),
        }
    } else {
        let prefix = ai_model::prefix(generation, &query.tenant).map_err(err)?;
        let complete = selected.table_range::<SourceCell>(
            &prefix,
            ai_model::DIRECTORY_LIMIT,
            |_, page| {
                for (_, cell) in page.rows {
                    match cell {
                        SourceCell::AiModel(model) => {
                            if query.kind.is_none_or(|kind| kind == model.kind)
                                && acl.covers_model(&model.name, false)
                            {
                                rows.push(*model)
                            }
                        }
                        SourceCell::Embedding(_) => {}
                        _ => return Err(err("unexpected AI model directory record")),
                    }
                }
                Ok(())
            },
        )?;
        if !complete {
            return Ok(Some(AiModelDirectory::Capacity));
        }
        rows.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(Some(if selected.exhausted {
        AiModelDirectory::Capacity
    } else {
        AiModelDirectory::Complete { models: rows }
    }))
}
