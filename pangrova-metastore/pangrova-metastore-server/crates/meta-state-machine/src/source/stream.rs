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

pub fn read_stream_definitions(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &StreamQuery,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Vec<Head>>> {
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
    let rows = match &query.name {
        Some(key) => head(&mut selected, &actor.tenant, key)?
            .into_iter()
            .collect(),
        None => {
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
            visible.push(h);
        }
    }
    Ok((!selected.exhausted).then_some(visible))
}
