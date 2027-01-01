// SPDX-License-Identifier: Apache-2.0
//! Point and directory reads apply model privileges in the same selected view.
use super::{err, load_acl, table::LogicalRow, ReadView, Selected};
use meta_protocol::{
    source::{
        embedding::{self, Model, Query},
        publication::SourceCell,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};
use std::io;

impl LogicalRow for Model {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![SourceCell::Embedding(Box::new(self.clone()))]
    }
}

use meta_protocol::source::embedding::EmbeddingDirectory;
pub fn read_embedding_models(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &Query,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<EmbeddingDirectory>> {
    if !query.valid() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(owner) = load_acl(&mut selected, &query.tenant, &query.principal)? else {
        return Ok(selected.exhausted.then_some(EmbeddingDirectory::Capacity));
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    if acl.require_active(&query.principal, &query.tenant).is_err() {
        return Ok(None);
    }
    let mut rows = Vec::new();
    let mut managed_iceberg_reference = None;
    if let Some(name) = &query.name {
        if !acl.covers_model(name, query.manage) {
            return Ok(None);
        }
        let key = embedding::key(generation, &query.tenant, name).map_err(err)?;
        if let Some(cell) = selected.source(key)? {
            match cell {
                SourceCell::Embedding(model) => {
                    if query.manage {
                        managed_iceberg_reference =
                            Some(has_managed_reference(&mut selected, &model)?);
                    }
                    rows.push(*model);
                }
                // Another versioned model kind owns this exact logical name.
                SourceCell::AiModel(_) => {}
                _ => return Err(err("unexpected embedding record")),
            }
        }
    } else {
        let prefix = embedding::prefix(generation, &query.tenant).map_err(err)?;
        let complete = selected.table_range::<SourceCell>(
            &prefix,
            embedding::DIRECTORY_LIMIT,
            |_, page| {
                for (_, cell) in page.rows {
                    match cell {
                        SourceCell::Embedding(model) => {
                            if acl.covers_model(&model.name, false) {
                                rows.push(*model)
                            }
                        }
                        SourceCell::AiModel(_) => {}
                        _ => return Err(err("unexpected embedding directory record")),
                    }
                }
                Ok(())
            },
        )?;
        if !complete {
            return Ok(Some(EmbeddingDirectory::Capacity));
        }
        rows.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(Some(if selected.exhausted {
        EmbeddingDirectory::Capacity
    } else {
        EmbeddingDirectory::Complete {
            models: rows,
            managed_iceberg_reference,
        }
    }))
}

/// Only an exact MANAGE_MODEL read can learn this bit. Scan at most one
/// reverse row even when many tables reference the same logical model.
fn has_managed_reference(selected: &mut Selected<'_, '_>, model: &Model) -> io::Result<bool> {
    use meta_protocol::managed::iceberg::ModelReference;
    let prefix =
        ModelReference::prefix(selected.generation, &model.tenant, &model.name).map_err(err)?;
    let mut found = false;
    let complete = selected.table_range::<SourceCell>(&prefix, 1, |_, page| {
        for (_, cell) in page.rows {
            let SourceCell::ModelReference(binding) = cell else {
                return Err(err("invalid generated model reference"));
            };
            if binding.tenant != model.tenant || binding.name != model.name {
                return Err(err("invalid generated model reference scope"));
            }
            found = true;
        }
        Ok(())
    })?;
    if !complete && !found && !selected.exhausted {
        return Err(err("incomplete generated model lookup"));
    }
    Ok(found)
}

/// Read the current grant and exact revision in the admission's own pinned view.
pub(super) fn require_current(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
    name: &str,
    digest: &[u8; 32],
) -> io::Result<bool> {
    let Ok(key) = embedding::key(selected.generation, tenant, name) else {
        return Ok(false);
    };
    let Some(owner) = load_acl(selected, tenant, principal)? else {
        return Ok(false);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    if acl.require_active(principal, tenant).is_err() || !acl.covers_model(name, false) {
        return Ok(false);
    }
    match selected.source(key)? {
        Some(SourceCell::Embedding(model)) => Ok(model.digest().map_err(err)? == *digest),
        Some(SourceCell::AiModel(_)) | None => Ok(false),
        Some(_) => Err(err("unexpected embedding record")),
    }
}
