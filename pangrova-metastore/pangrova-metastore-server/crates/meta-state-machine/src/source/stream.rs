// SPDX-License-Identifier: Apache-2.0
//! Stream reads use the same applied view for the owner, ACL revision and current names.
use super::*;
use meta_protocol::{
    command::InstantValue,
    object::transfer::OriginalAction,
    source::{
        input::FrameTransferPhase,
        stream::{self, Action, Cell, Head, Intent, Pending, StreamQuery, MAX_ROWS},
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub(super) fn pending(
    selected: &mut Selected<'_, '_>,
    query: &str,
) -> io::Result<Option<Box<Pending>>> {
    let key = stream::pending_key(selected.generation, query).map_err(err)?;
    match selected.source(key)? {
        None => Ok(None),
        Some(SourceCell::Stream(c)) => match *c {
            Cell::Pending(row) => Ok(Some(row)),
            _ => Err(err("invalid stream transfer key")),
        },
        _ => Err(err("invalid stream transfer")),
    }
}
pub(super) fn head(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    name: &str,
) -> io::Result<Option<Head>> {
    let key = stream::head_key(selected.generation, tenant, name).map_err(err)?;
    match selected.source(key)? {
        None => Ok(None),
        Some(SourceCell::Stream(c)) => match *c {
            Cell::Head(row) => Ok(Some(row)),
            _ => Err(err("invalid stream head key")),
        },
        _ => Err(err("invalid stream head")),
    }
}

pub(super) fn all(selected: &mut Selected<'_, '_>, tenant: &str) -> io::Result<Option<Vec<Head>>> {
    let prefix = stream::tenant_prefix(selected.generation, tenant).map_err(err)?;
    let mut rows = Vec::new();
    let complete = selected.table_range::<SourceCell>(&prefix, MAX_ROWS + 1, |_, page| {
        for (_, cell) in page.rows {
            let SourceCell::Stream(c) = cell else {
                return Err(err("unexpected stream key"));
            };
            let Cell::Head(h) = *c else {
                return Err(err("invalid stream head key"));
            };
            rows.push(h);
        }
        Ok(())
    })?;
    Ok((complete && !selected.exhausted && rows.len() <= MAX_ROWS).then_some(rows))
}
pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    policy: &SourceScopePolicy,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let r = &intent.request;
    let query = &r.owner.execution_id;
    let actor = &r.identity.subject;
    let Some(subject) = selected.subject(query.as_bytes())? else {
        return Ok(None);
    };
    if subject.principal != actor.principal
        || subject.tenant != actor.tenant
        || subject.query_operation_id != query.as_bytes()
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    if let Action::Define(draft, act) = &intent.action {
        if !draft.allowed(r, &policy.frame_provider)
            || !selected.source_provider_actor(
                RootActorRole::SemanticDefinitionProvider,
                draft.provider,
                draft.enrollment,
                route,
            )?
        {
            return Ok(None);
        }
        if let OriginalAction::Ack(proof) = act {
            let Some(slot) = pending(selected, query)? else {
                return Ok(None);
            };
            let matches = match &slot.phase {
                FrameTransferPhase::Started { start_sha256 } => *start_sha256 == proof.start_sha256,
                FrameTransferPhase::Acknowledged {
                    start_sha256,
                    revision,
                }
                | FrameTransferPhase::Verified {
                    start_sha256,
                    revision,
                } => *start_sha256 == proof.start_sha256 && *revision == proof.revision,
                FrameTransferPhase::Reserved => false,
            };
            return Ok((matches
                && slot.request == *r
                && slot.draft == **draft
                && !selected.exhausted)
                .then_some(SourceAuthorization { expires_at: None }));
        }
    }
    let Some(auth) = statement::authorize(
        selected,
        &r.owner,
        r.acceptance,
        subject,
        r.revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some(owned) = load_acl(selected, &actor.tenant, &actor.principal)? else {
        return Ok(None);
    };
    if !read::semantic::visible_catalog(selected, &actor.tenant, &r.identity.table.catalog)?
        || selected.exhausted
    {
        return Ok(None);
    }
    let refs = owned.refs();
    if owned
        .view(&refs)
        .require_insert(&actor.principal, &r.identity.table)
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some(auth))
}

/// An execution is globally unique. Never expose its stream name to another principal,
/// or follow a retired checkpoint through a replacement stream of the same name.
fn event_owner(
    selected: &mut Selected<'_, '_>,
    actor: &meta_protocol::source::session::SqlOwner,
    execution: &str,
) -> io::Result<Option<Head>> {
    let g = selected.generation;
    let key = stream::position_key(g, execution).map_err(err)?;
    let position = match selected.source(key)? {
        None => return Ok(None),
        Some(SourceCell::Stream(c)) => match *c {
            Cell::Position(p) if p.query_id == execution => p,
            _ => return Err(err("invalid stream execution index")),
        },
        _ => return Err(err("wrong stream execution index")),
    };
    let key = stream::checkpoint::key(g, &position.checkpoint).map_err(err)?;
    let Some(SourceCell::StreamCheckpoint(enrollment)) = selected.source(key)? else {
        return Err(err("missing original event enrollment"));
    };
    if enrollment.identity.subject != *actor {
        return Ok(None);
    }
    let current = head(selected, &actor.tenant, &enrollment.identity.name)?;
    Ok(current.filter(|h| h.identity == enrollment.identity))
}

fn history_page(
    selected: &mut Selected<'_, '_>,
    query: &stream::history::Selection,
    exact_event: bool,
    h: &Head,
    enrollment: &stream::checkpoint::Enrollment,
    progress: &stream::progress::Progress,
) -> io::Result<Option<stream::history::Page>> {
    use stream::history::{Page, Publication, PAGE_ROWS};
    if h.identity.checkpoint != query.checkpoint
        || h.epoch != query.epoch
        || query.progress_revision != progress.applied
    {
        return Ok(None);
    }
    let g = selected.generation;
    let target = &h.identity.table;
    let principal = &h.identity.subject.principal;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &target.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    // Resolve the current UUID and SELECT against the same view as INSERT.
    let base = match catalog.provider.as_str() {
        "lance" => {
            let Some(live) = event::current(selected, target, principal, progress.table_uuid)?
            else {
                return Ok(None);
            };
            Some(live)
        }
        "iceberg" if !exact_event => {
            let Some((uuid, root)) =
                table::identity::resolve(selected, target, &catalog.incarnation, principal)?
            else {
                return Ok(None);
            };
            if uuid != progress.table_uuid || root.catalog_revision != catalog.revision {
                return Ok(None);
            }
            None
        }
        _ => return Ok(None),
    };
    let total = progress.ordinal;
    let mut terminals = Vec::new();
    let mut rows = Vec::new();
    let checkpoint = &query.checkpoint;
    let end = if let Some(id) = &query.through_query {
        let position = stream::position_key(g, id).map_err(err)?;
        match selected.source(position)? {
            None => return Ok((!selected.exhausted).then_some(Page { total, rows, base, terminals })),
            Some(SourceCell::Stream(c)) => match *c {
                Cell::Position(p) if p.checkpoint != *checkpoint => {
                    return Ok((!selected.exhausted).then_some(Page { total, rows, base, terminals }));
                }
                Cell::Position(p) if p.ordinal <= total => p.ordinal,
                _ => return Err(err("invalid checkpoint execution position")),
            },
            _ => return Err(err("wrong checkpoint execution locator")),
        }
    } else if let Some(before) = query.before {
        if before > total {
            return Ok(None);
        }
        before - 1
    } else {
        total
    };
    for ordinal in (1..=end)
        .rev()
        .take(if exact_event { 1 } else { PAGE_ROWS })
    {
        let key = stream::receipt_key(g, checkpoint, ordinal).map_err(err)?;
        let Some((revision, SourceCell::Stream(c))) = selected.table_cell(key)? else {
            return Ok(None);
        };
        let Cell::Receipt(row) = *c else {
            return Err(err("wrong checkpoint ordinal"));
        };
        let index = stream::position_key(g, &row.position.query_id).map_err(err)?;
        if revision != row.applied
            || !row.belongs(enrollment, progress)
            || matches!(row.publication, Publication::Event { .. }) != base.is_some()
            || ordinal == end
                && query
                    .through_query
                    .as_ref()
                    .is_some_and(|id| id != &row.position.query_id)
            || !matches!(selected.table_cell(index)?,Some((r,SourceCell::Stream(c))) if r==revision && matches!(*c,Cell::Position(ref p) if p==&row.position))
        {
            return Ok(None);
        }
        if exact_event {
            let Some(proof) = apply::event_posting::committed_terminals(selected, enrollment, &row)? else {
                return Ok(None);
            };
            terminals = proof;
        }
        rows.push(*row);
    }
    Ok((!selected.exhausted).then_some(Page { total, rows, base, terminals }))
}

pub fn read_stream_definitions(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &StreamQuery,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Vec<stream::SelectedDefinition>>> {
    if !query.valid() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let actor = &query.subject;
    if !matches!(selected.acl(AclIdentity::AuthorizationRevision)?,Some(AclCell::AuthorizationRevision(rev)) if rev==query.revision)
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(&mut selected, &actor.tenant, &actor.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    if acl.require_active(&actor.principal, &actor.tenant).is_err() {
        return Ok(None);
    }
    let rows = match (&query.event_execution_id, &query.name) {
        (Some(id), _) => event_owner(&mut selected, actor, id)?.into_iter().collect(),
        (None, Some(key)) => head(&mut selected, &actor.tenant, key)?
            .into_iter()
            .collect(),
        (None, None) => {
            let Some(rows) = all(&mut selected, &actor.tenant)? else {
                return Ok(None);
            };
            rows
        }
    };
    let mut visible = Vec::new();
    for h in rows {
        if h.identity.subject == *actor
            && acl
                .require_insert(&actor.principal, &h.identity.table)
                .is_ok()
            && read::semantic::visible_catalog(
                &mut selected,
                &actor.tenant,
                &h.identity.table.catalog,
            )?
        {
            let enrollment = if query.name.is_some() || query.event_execution_id.is_some() {
                let k = stream::checkpoint::key(generation, &h.identity.checkpoint).map_err(err)?;
                match selected.source(k)? {
                    None => None,
                    Some(SourceCell::StreamCheckpoint(row)) if row.identity == h.identity => {
                        Some(row)
                    }
                    _ => return Err(err("wrong stream checkpoint binding")),
                }
            } else {
                None
            };
            let progress = if let Some(enrolled) = &enrollment {
                let key = stream::progress_key(generation, &h.identity.checkpoint).map_err(err)?;
                match selected.source(key)? {
                    None => None,
                    Some(SourceCell::Stream(row)) => match *row {
                        Cell::Progress(progress) if progress.matches_enrollment(enrolled) => {
                            Some(progress)
                        }
                        _ => return Err(err("invalid stream progress binding")),
                    },
                    _ => return Err(err("invalid stream progress key")),
                }
            } else {
                None
            };
            let exact = query.event_execution_id.as_ref().and_then(|id| {
                progress.as_ref().map(|p| stream::history::Selection {
                    checkpoint: h.identity.checkpoint,
                    epoch: h.epoch,
                    through_query: Some(id.clone()),
                    before: None,
                    progress_revision: p.applied,
                })
            });
            if query.event_execution_id.is_some() && exact.is_none() {
                return Ok(None);
            }
            let committed = if let Some(selector) = query.committed.as_ref().or(exact.as_ref()) {
                let (Some(enrolled), Some(current)) = (&enrollment, &progress) else {
                    return Ok(None);
                };
                let Some(page) = history_page(
                    &mut selected,
                    selector,
                    exact.is_some(),
                    &h,
                    enrolled,
                    current,
                )?
                else {
                    return Ok(None);
                };
                Some(page)
            } else {
                None
            };
            visible.push(stream::SelectedDefinition {
                committed,
                progress,
                head: h,
                enrollment,
            });
        }
    }
    Ok((!selected.exhausted).then_some(visible))
}

/// The scope is the current managed source generation held by this process.
/// Read at most eight index entries. Revoked owners never yield a discovery row.
pub fn read_running_streams(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &stream::RunningQuery,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<stream::RunningPage>> {
    if query.term <= 0 || query.after == Some([0; 16]) {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = read::maintenance_term(
        &mut selected, target, &query.holder, query.term, transport, now,
    )?
    else {
        return Ok(None);
    };
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let mut result = stream::RunningPage {
        valid_through,
        revision,
        next: None,
        streams: Vec::new(),
    };
    let prefix = stream::running_prefix(generation).map_err(err)?;
    let after = query
        .after
        .map(|id| stream::running_key(generation, &id))
        .transpose()
        .map_err(err)?;
    let done =
        selected.table_range_after::<SourceCell>(&prefix, after.as_deref(), 8, |sel, page| {
            for (_, cell) in page.rows {
                let SourceCell::Stream(row) = cell else {
                    return Err(err("invalid running stream index"));
                };
                let Cell::Running(identity) = *row else {
                    return Err(err("expected running stream"));
                };
                result.next = Some(identity.checkpoint);
                let actor = &identity.subject;
                let Some(current) = head(sel, &actor.tenant, &identity.name)? else {
                    return Err(err("missing running stream"));
                };
                if current.suspended || current.identity != identity {
                    return Err(err("changed running stream identity"));
                }
                let Some(owned) = load_acl(sel, &actor.tenant, &actor.principal)? else {
                    continue;
                };
                let refs = owned.refs();
                let acl = owned.view(&refs);
                if acl.require_active(&actor.principal, &actor.tenant).is_ok()
                    && acl
                        .require_insert(&actor.principal, &identity.table)
                        .is_ok()
                    && read::semantic::visible_catalog(sel, &actor.tenant, &identity.table.catalog)?
                {
                    result.streams.push((identity, current.epoch));
                }
            }
            Ok(())
        })?;
    if done {
        result.next = None
    }
    Ok((!selected.exhausted).then_some(result))
}
