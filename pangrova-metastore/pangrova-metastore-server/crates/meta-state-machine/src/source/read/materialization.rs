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
            PublicationQuery, PublicationRead, PublishedCommit, PublishedDeclaration, MAX_HEADS,
        },
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

/// Join the tenant clock to the execution grant, including a conditional
/// absence when the tenant has never published a generation.
pub(crate) fn select_publication_revision(
    view: &ReadView<'_>,
    generation: u64,
    previous: u64,
    tenant: &str,
    batch: &mut meta_storage::AtomicBatch,
) -> io::Result<Option<u64>> {
    let Ok(key) = clock_key(generation, tenant) else {
        return Ok(None);
    };
    let raw = view.read(meta_storage::Family::State, &key).map_err(err)?;
    let revision = meta_protocol::source::materialization::clock_revision(tenant, raw.as_deref())
        .map_err(err)?;
    crate::preimage::prior(revision, previous)?;
    batch
        .compare(meta_storage::Family::State, &key, raw.as_deref())
        .map_err(err)?;
    Ok(Some(revision))
}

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
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<PublicationRead>> {
    if query.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(None);
    };
    if let Some(intent) = &query.reader {
        use crate::source::apply::materialization_reader;
        if intent.owner.coordinator_certificate_sha256 != transport.certificate_sha256
            || intent.owner.coordinator_enrollment_revision != transport.enrollment_revision
        {
            return Ok(None);
        }
        let publication = selected.original_publication_revision(&intent.owner)?;
        let Some(auth) = materialization_reader::authorize(
            &mut selected, intent, publication, target, now, provider,
        )? else {
            return Ok(None);
        };
        let Some((revision, row)) = materialization_reader::current(&mut selected, intent, now)? else {
            return Ok(None);
        };
        let through = valid_through.min(row.valid_through).min(auth.expires_at.unwrap_or(valid_through));
        if through <= now || selected.exhausted {
            return Ok(None);
        }
        let location = materialization_reader::native::locations(&mut selected, &row)?;
        if matches!(&row.selection, meta_protocol::source::materialization::ReaderSelection::Pinned(_))
            != location.is_some() || selected.exhausted
        {
            return Ok(None);
        }
        return Ok(Some(PublicationRead {
            reader: Some((revision, row)),
            reader_location: location,
            revision: intent.publication_revision,
            valid_through: through,
            declarations: Vec::new(),
            rows: Vec::new(),
            refreshes: Vec::new(),
            gc: Vec::new(),
        }));
    }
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
        for (at, cell) in page.rows {
            if let Cell::Declared(row) = cell {
                if at > revision || row.updated > now {
                    return Err(err("declaration ahead of directory"));
                }
                if row.identity.subject.principal == query.principal
                    && row.identity.subject.tenant == query.tenant
                    && declaration_visible(selected, &row)?
                {
                    let commit = if let Some(active)=&row.active {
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
                        Some(PublishedCommit {
                            table_uuid: capture.table_uuid,
                            fingerprint: capture.commit_fingerprint,
                            metadata_location_sha256: capture.metadata_location_sha256,
                            source_heads: capture.refresh.source_heads,
                        })
                    } else {
                        None
                    };
                    declarations.push(PublishedDeclaration { definition: *row, commit });
                }
                continue;
            }
            let Cell::Head(head) = cell else {
                return Err(err("materialization head changed kind"));
            };
            if at > revision || head.published_at > now {
                return Err(err("materialization head ahead of directory"));
            }
            let key = head.id.generation_key(generation).map_err(err)?;
            heads.push(((at, head), key));
        }
        let Some(indexes) = selected.table_index_batch::<Cell, _>(heads)? else { return Ok(()); };
        for ((at, head), index) in indexes {
            if !matches!(index.as_deref(), Some((r, Cell::Generation(id))) if *r == at && id == &head.id) {
                return Err(err("materialization generation index mismatch"));
            }
            if accessible(selected, &head)? { rows.push(*head); }
            if selected.exhausted { break; }
        }
        Ok(())
    })?;
    if !complete || selected.exhausted {
        return Ok(None);
    }
    let mut refreshes = Vec::new();
    let mut gc = Vec::new();
    if let Some(history) = &query.history {
        use meta_protocol::source::materialization::{
            history::selection::{HistoryScope, HistoryWindow},
            Attempt, Deferral, HistoryKind,
        };
        if rows.iter().any(|h| {
            history
                .object
                .as_ref()
                .is_none_or(|object| object == &h.id.name)
        }) {
            return Ok(None);
        }
        let mut found = false;
        for row in declarations.iter().map(|d| &d.definition) {
            let id = &row.identity;
            if history
                .object
                .as_ref()
                .is_some_and(|object| object != &id.name)
            {
                continue;
            }
            if found && history.object.is_some() {
                return Err(err("ambiguous materialization name"));
            }
            found = true;
            let prefix = match history.kind {
                HistoryKind::Refresh => Attempt::prefix(generation, &query.tenant, id.incarnation),
                HistoryKind::Gc => Deferral::prefix(generation, &query.tenant, id.incarnation),
            }
            .map_err(err)?;
            let mut count = 0;
            let complete = selected.table_range::<Cell>(&prefix, history.limit, |_, page| {
                for (at, cell) in page.rows {
                    let (object, time) = match (&cell, history.kind) {
                        (Cell::Attempt(attempt), HistoryKind::Refresh)
                            if attempt.fact.requesting == query.principal
                                && attempt.fact.definer == id.subject.principal =>
                        {
                            (&attempt.fact.object, attempt.fact.time)
                        }
                        (Cell::Deferral(entry), HistoryKind::Gc)
                            if entry.successor.is_some()
                                && row.active.as_ref().is_some_and(|active| {
                                    active.id != entry.fact.generation_id
                                        && active.revision >= at
                                        && active.published_at >= entry.fact.time.created
                                }) =>
                        {
                            (&entry.fact.object, entry.fact.time)
                        }
                        _ => return Err(err("history index has incompatible type or owner")),
                    };
                    if at > revision
                        || object.name != id.name
                        || object.catalog_incarnation != id.catalog_incarnation
                        || object.incarnation != id.incarnation
                        || time.created < row.created
                        || time.updated > now
                    {
                        return Err(err("history does not match selected declaration"));
                    }
                    match cell {
                        Cell::Attempt(attempt) => refreshes.push(attempt.fact),
                        Cell::Deferral(entry) => gc.push(entry.fact),
                        _ => return Err(err("changed history kind")),
                    }
                    count += 1;
                }
                Ok(())
            })?;
            // Each prefix is already newest first. Its first N rows contain every
            // possible contributor to the global newest N. Exhaustion is never EOF.
            if selected.exhausted || !complete && count != history.limit {
                return Ok(None);
            }
        }
        if !found && history.object.is_some() {
            return Ok(None);
        }
        let scope = HistoryScope::tenant(query.tenant.clone()).map_err(err)?;
        let window = HistoryWindow::new(scope, history.limit).map_err(err)?;
        match history.kind {
            HistoryKind::Refresh => refreshes = window.refresh(refreshes).map_err(err)?,
            HistoryKind::Gc => gc = window.gc(gc).map_err(err)?,
        }
    }
    Ok(Some(PublicationRead {
        reader: None,
        reader_location: None,
        valid_through,
        revision,
        declarations,
        rows,
        refreshes,
        gc,
    }))
}

#[cfg(test)]
mod tests;
