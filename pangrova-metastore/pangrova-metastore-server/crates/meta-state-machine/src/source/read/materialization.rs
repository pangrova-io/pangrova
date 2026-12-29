// SPDX-License-Identifier: Apache-2.0
//! A directory either contains all current readable heads or is unavailable.
//! An ACL, role roster, publication, or source from another cut is never reused.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        acl::ScopePrivileges,
        materialization::{
            clock_key, heads_prefix, Declaration, MaterializationCell as Cell, MaterializationHead,
            PublicationQuery, PublicationRead, MAX_HEADS,
        },
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub fn read_materialization_publications(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &PublicationQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<PublicationRead>> {
    if query.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(query.authorization_revision))
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(&mut selected, &query.tenant, &query.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(acl) = owned
        .view(&refs)
        .scope_privileges(&query.principal, &query.tenant)
    else {
        return Ok(None);
    };
    directory(
        &mut selected,
        query,
        now,
        valid_through,
        |selected, row| {
            crate::source::apply::materialization::visible(
                selected,
                &row.identity,
                &acl,
                "SHOW_TABLES",
            )
        },
        |selected, head| visible(selected, &acl, head),
    )
}

fn visible(
    selected: &mut Selected<'_, '_>,
    acl: &ScopePrivileges<'_>,
    head: &MaterializationHead,
) -> io::Result<bool> {
    let name = &head.id.name;
    // Exact name grants alone cannot be transferred to a replacement generation.
    if !["SELECT", "SHOW_TABLES"]
        .iter()
        .all(|p| iceberg::covers_tables(acl, &name.catalog, Some(&name.schema), p))
    {
        return Ok(false);
    }
    let Some(catalog) = checked_acl_catalog(selected, Some(&name.catalog))? else {
        return Ok(false);
    };
    if catalog.incarnation != head.id.catalog_incarnation
        || !iceberg::serving(&catalog, &name.tenant)
    {
        return Ok(false);
    }
    for source in &head.sources {
        if iceberg::target::verified_target(selected, source, acl, false)?.is_none() {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

fn directory(
    selected: &mut Selected<'_, '_>,
    query: &PublicationQuery,
    now: InstantValue,
    valid_through: InstantValue,
    mut declaration_visible: impl FnMut(&mut Selected<'_, '_>, &Declaration) -> io::Result<bool>,
    mut accessible: impl FnMut(&mut Selected<'_, '_>, &MaterializationHead) -> io::Result<bool>,
) -> io::Result<Option<PublicationRead>> {
    let generation = selected.generation;
    let revision = match selected.table_cell(clock_key(generation, &query.tenant).map_err(err)?)? {
        None => 0,
        Some((at, Cell::Clock(_))) => at,
        Some(_) => return Err(err("materialization clock changed kind")),
    };
    if selected.exhausted || revision < query.minimum_publication_revision {
        return Ok(None);
    }
    let prefix = heads_prefix(generation, &query.tenant).map_err(err)?;
    let mut declarations = Vec::new();
    let mut rows = Vec::new();
    let complete = selected.table_range::<Cell>(&prefix, MAX_HEADS, |selected, page| {
        let mut heads = Vec::with_capacity(page.rows.len());
        let mut keys = Vec::with_capacity(page.rows.len());
        for (at, cell) in page.rows {
            if let Cell::Declared(row) = cell {
                if at > revision || row.updated > now {
                    return Err(err("declaration ahead of directory"));
                }
                if row.identity.subject.principal == query.principal
                    && row.identity.subject.tenant == query.tenant
                    && declaration_visible(selected, &row)?
                {
                    if let Some(active)=&row.active {
                        let key=meta_protocol::source::materialization::capture_key(generation,&active.id).map_err(err)?;
                        let Some((cut,Cell::Capture(capture)))=selected.table_cell(key)? else {
                            return Err(err("active generation is missing"));
                        };
                        if cut>at || !capture.matches(&row,cut) {
                            return Err(err("generation capture mismatch"));
                        }
                        let physical=capture.table_key(generation).map_err(err)?;
                        if !matches!(selected.source(physical)?,Some(SourceCell::ManagedIcebergTable(native)) if capture.matches_table(&native)) {
                            return Err(err("generation has no native table"));
                        }
                    }
                    declarations.push(*row);
                }
                continue;
            }
            let Cell::Head(head) = cell else {
                return Err(err("materialization head changed kind"));
            };
            if at > revision || head.published_at > now {
                return Err(err("materialization head ahead of directory"));
            }
            keys.push(head.id.generation_key(generation).map_err(err)?);
            heads.push((at, head));
        }
        let Some(indexes) = selected.table_batch::<Cell>(keys)? else { return Ok(()); };
        for ((at, head), index) in heads.into_iter().zip(indexes) {
            if !matches!(index.as_deref(), Some((r, Cell::Generation(id))) if *r == at && id == &head.id) {
                return Err(err("materialization generation index mismatch"));
            }
            if accessible(selected, &head)? { rows.push(*head); }
            if selected.exhausted { break; }
        }
        Ok(())
    })?;
    Ok(
        (complete && !selected.exhausted).then_some(PublicationRead {
            valid_through,
            revision,
            declarations,
            rows,
        }),
    )
}

#[cfg(test)]
mod tests;
