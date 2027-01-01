// SPDX-License-Identifier: Apache-2.0
//! Dataset history authorizes a single foreground operation in the caller's pinned cut.
//! The event owner must also join the exact original stage, checkpoint and native base.
use super::*;
use meta_protocol::source::{
    catalog::{catalog_current_key, CatalogCell},
    event::{merge::Selection as EventSelection, posting::{History, Observation, Publication, Query}},
    lance::{self, Slot},
    query::QueryOrigin,
    training::history::{matches_base, retains, Purpose},
};

pub(in crate::source) fn retained_event(
    s: &mut Selected<'_, '_>,
    q: &EventSelection,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
    merge: bool,
) -> io::Result<Option<SourceAuthorization>> {
    let Some((purpose, end)) = original(s, &q.owner, q.acceptance, &q.dataset, q.dataset_manifest,
        &q.principal, route, now, provider)? else { return Ok(None) };
    if merge && purpose != Purpose::Merge || q.dataset.tenant != q.source.table.tenant {
        return Ok(None);
    }
    let Some((_, row)) = lookup(s, &q.dataset)? else { return Ok(None) };
    if row.expires <= now || !retains(&row, q, purpose)
        || source(s, &q.source, q.schema, &q.principal, q.revision, purpose == Purpose::Merge)?.is_none()
        || !dataset_access(s, &row, now)? {
        return Ok(None);
    }
    Ok(Some(SourceAuthorization { expires_at: Some(end.min(row.expires)) }))
}

#[allow(clippy::too_many_arguments)]
fn original(
    s: &mut Selected<'_, '_>,
    owner: &published::DdlExecutionOwner,
    acceptance: [u8; 32],
    key: &Key,
    manifest: [u8; 32],
    principal: &str,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(Purpose, InstantValue)>> {
    let execution = owner.execution_id.as_bytes();
    if route.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
        || acceptance == [0; 32] {
        return Ok(None);
    }
    let Some(admitted) = s.admission(execution)? else { return Ok(None) };
    let Some(purpose) = Purpose::original(key, &manifest, admitted.raw_request_fingerprint)
    else { return Ok(None) };
    if admitted.owner.principal != principal || admitted.owner.tenant != key.tenant
        || admitted.origin != QueryOrigin::Ordinary || admitted.expires_at <= now || s.subject(execution)?.is_some()
        || !journal::permits_ddl_statement(s, owner, acceptance, &admitted, now, provider)? {
        return Ok(None);
    }
    let Some(live) = s.ddl_owner(owner, route, now)? else { return Ok(None) };
    if live.anchor.query_tenant.as_deref() != Some(key.tenant.as_str())
        || live.anchor.coordinator_work.is_some() || live.anchor.quality_parent.is_some() {
        return Ok(None);
    }
    let end = admitted.expires_at.min(live.member_expires_at).min(live.anchor.anchor.expires_at);
    Ok((end > now).then_some((purpose, end)))
}

fn dataset_access(s: &mut Selected<'_, '_>, row: &Row, now: InstantValue) -> io::Result<bool> {
    let k = &row.id;
    let Some(owned) = load_acl(s, &k.tenant, &row.principal)? else { return Ok(false) };
    let roles = owned.refs();
    let acl = owned.view(&roles);
    Ok(acl.require_scope_privilege(&row.principal, &k.tenant, &k.catalog,
        Some(&k.schema), Some(&k.dataset), "ALTER").is_ok()
        && media_authorized(s, row, &acl)? && lineage::authorized(s, row, &acl, now, false)? && !s.exhausted)
}

fn source(s: &mut Selected<'_, '_>, src: &published::SourceIdentity, schema: [u8; 32],
    principal: &str, revision: u64, merge: bool) -> io::Result<Option<Vec<u8>>> {
    let t = &src.table;
    if revision == 0 || !lance_declaration::scalar_read::full_select(s, principal, revision, src)? {
        return Ok(None);
    }
    if merge {
        let Some(owned) = load_acl(s, &t.tenant, principal)? else { return Ok(None) };
        let roles = owned.refs();
        if owned.view(&roles).require_scope_privilege(principal, &t.tenant, &t.catalog, Some(&t.schema),
            Some(&t.table), "ALTER").is_err() { return Ok(None); }
    }
    let g = s.generation;
    let Some(CatalogCell::Current(catalog)) = s.catalog(catalog_current_key(g, &t.catalog).map_err(err)?)?
    else { return Ok(None) };
    let key = lance::declaration_key(g, src.table_uuid().map_err(err)?).map_err(err)?;
    let Some(SourceCell::LanceDeclaration(slot)) = s.source(key)? else { return Ok(None) };
    let Slot::Document(declaration) = *slot else { return Ok(None) };
    let physical = Slot::Physical(src.clone());
    if catalog.require_lance_source(t, &src.deployment_incarnation, src.deployment_revision, &src.dataset_uri).is_err()
        || declaration.source != *src || declaration.schema_sha256 != schema || !declaration.event_table()
        || s.source(physical.key(g).map_err(err)?)? != Some(SourceCell::LanceDeclaration(Box::new(physical)))
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(declaration.document))
}

/// Name-based preflight yields no metadata. Only a live authenticated Dataset
/// request can reopen its immutable v2 without exposing a newer merged head.
pub(in crate::source) fn history_metadata(
    s: &mut Selected<'_, '_>, q: &Query, route: &MetaScopeRoute,
    actor: &meta_protocol::source::transport::SourceTransportActor, now: InstantValue,
    mut until: InstantValue, provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Observation>> {
    let (Some(history), Some(revision)) = (q.history.as_deref(), q.resolve_revision) else { return Ok(None) };
    if q.retained.is_some() || q.original_step.is_some() || q.commit.is_some() || !q.table_id.is_empty()
        || q.membership != [0;32] || q.manifest != [0;32] { return Ok(None); }
    let key = published::source_head_identity_key(s.generation, &q.table, &q.catalog_incarnation).map_err(err)?;
    let Some(SourceCell::EventHead(current)) = s.source(key)? else { return Ok(None) };
    let src = &current.source;
    if src.table != q.table || src.deployment_revision != q.catalog_revision
        || src.deployment_incarnation != q.catalog_incarnation { return Ok(None); }
    let state = match history {
        History::Check { merge } => {
            if source(s, src, current.schema, &q.principal, revision, *merge)?.is_none() { return Ok(None); }
            Publication::HistoryAllowed
        }
        History::Base { owner, acceptance, dataset, manifest } => {
            if dataset.tenant != q.table.tenant || owner.owner_id != q.actor || owner.owner_incarnation != q.incarnation
                || owner.coordinator_certificate_sha256 != actor.certificate_sha256
                || owner.coordinator_enrollment_revision != actor.enrollment_revision { return Ok(None); }
            let Some((purpose, end)) = original(s, owner, *acceptance, dataset, *manifest, &q.principal, route, now, provider)?
            else { return Ok(None) };
            until = until.min(end);
            let Some(declaration) = source(s, src, current.schema, &q.principal, revision, purpose == Purpose::Merge)?
            else { return Ok(None) };
            let Some(base) = event_merge::original_base(s, &current)? else { return Ok(None) };
            let held = lookup(s, dataset)?;
            if purpose == Purpose::Enroll {
                let Some(owned) = load_acl(s, &dataset.tenant, &q.principal)? else { return Ok(None) };
                let roles = owned.refs();
                if current.version() != 2 || owned.view(&roles).require_scope_privilege(
                    &q.principal, &dataset.tenant, &dataset.catalog, Some(&dataset.schema), None, "CREATE_TABLE"
                ).is_err() { return Ok(None); }
            } else if held.is_none() { return Ok(None); }
            if let Some((_, row)) = held {
                if row.id != *dataset || row.expires <= now || row.principal != q.principal
                    || !matches_base(&row, &base, *manifest, purpose) || !dataset_access(s, &row, now)? {
                    return Ok(None);
                }
                until = until.min(row.expires);
            }
            Publication::Retained(Box::new(base), declaration)
        }
    };
    Ok((!s.exhausted && now < until).then_some(Observation {
        valid_through: until, state, assignment: None, slots: Vec::new(),
    }))
}
