// SPDX-License-Identifier: Apache-2.0
//! Exact logical input of an original private materialization write. This
//! cannot be used as the ordinary foreground materialization read authority.
use super::*;
use meta_protocol::{
    command::InstantValue,
    object::transfer::OriginalAction,
    source::materialization::{
        Action, Intent, LogicalDependency, MaterializationSource, Request, pending_key,
    },
};

fn declared_source(
    id: &meta_protocol::source::materialization::Identity,
    intent: &ReaderIntent,
) -> Option<LogicalDependency> {
    let [MaterializationSource::Logical(source)] = id.sources.as_slice() else {
        return None;
    };
    (source.name == intent.logical).then(|| source.clone())
}

fn matches(request: &Request, intent: &ReaderIntent) -> bool {
    let Some(dep) = &intent.dependency else {
        return false;
    };
    request.owner == intent.owner
        && request.acceptance == intent.acceptance
        && request.revision == intent.authorization_revision
        && request.identity.subject == intent.subject
        && request.identity.name == dep.downstream.name
        && request.identity.incarnation == dep.downstream.incarnation
        && request.identity.catalog_incarnation == dep.downstream.catalog_incarnation
        && declared_source(&request.identity, intent).is_some()
}

/// CREATE can acquire under its exact original Pending draft before that
/// declaration advances the materialization clock. Later reads recheck the
/// committed CREATE claim. Manual refresh signs one immutable dependency
/// subject before preparing the native output metadata.
pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(dep) = &intent.dependency else {
        return Ok(None);
    };
    let Some(subject) = selected.subject(intent.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if subject.tenant != intent.subject.tenant
        || subject.principal != intent.subject.principal
        || subject.statement_sha256 != dep.original_subject_sha256
    {
        return Ok(None);
    }
    // Keep the original DDL subject issuer, live coordinator work, admission,
    // original execution lease and current effective ACL gate unchanged.
    let Some(auth) = statement::authorize(
        selected,
        &intent.owner,
        intent.acceptance,
        subject,
        intent.authorization_revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let g = selected.generation;
    let downstream = if dep.epoch == 1 {
        if let Some((_, Cell::Pending(pending))) =
            selected.table_cell::<Cell>(pending_key(g, &intent.owner.execution_id).map_err(err)?)?
        {
            let original = Intent {
                request: pending.request.clone(),
                action: Action::Define(Box::new(pending.draft.clone()), OriginalAction::Reserve),
            };
            if !matches(&pending.request, intent)
                || pending.request.epoch != 0
                || pending.draft.target.content_sha256 != dep.definition_sha256
                || original.statement_sha256().map_err(err)? != dep.original_subject_sha256
            {
                return Ok(None);
            }
            pending.request.identity
        } else {
            let Some((_, Cell::Declared(row))) =
                selected.table_cell::<Cell>(dep.downstream.key(g).map_err(err)?)?
            else {
                return Ok(None);
            };
            let Some(claim) = super::super::materialization::bootstrap(selected, &row)? else {
                return Ok(None);
            };
            if !matches(&claim.original_create, intent)
                || row.original.content_sha256 != dep.definition_sha256
                || claim.create_statement_sha256 != dep.original_subject_sha256
                || claim.definition_sha256 != dep.definition_sha256
            {
                return Ok(None);
            }
            row.identity
        }
    } else {
        let Some((_, Cell::Declared(row))) =
            selected.table_cell::<Cell>(dep.downstream.key(g).map_err(err)?)?
        else {
            return Ok(None);
        };
        if row.identity.name != dep.downstream.name
            || row.identity.catalog_incarnation != dep.downstream.catalog_incarnation
            || row.identity.incarnation != dep.downstream.incarnation
            || row.identity.subject != intent.subject
            || row.suspended
            || row.epoch.checked_add(1) != Some(dep.epoch)
            || row.active.is_none()
            || row.original.content_sha256 != dep.definition_sha256
        {
            return Ok(None);
        }
        let Some(source) = declared_source(&row.identity, intent) else {
            return Ok(None);
        };
        if super::super::dependency::direct(selected, &row.identity, &source)?.is_none() {
            return Ok(None);
        }
        row.identity
    };
    let Some(source) = declared_source(&downstream, intent) else {
        return Ok(None);
    };
    let Some((_, Cell::Declared(upstream))) =
        selected.table_cell::<Cell>(source.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    if upstream.identity.incarnation != source.incarnation
        || upstream.identity.name != source.name
        || upstream.identity.catalog_incarnation != source.catalog_incarnation
        || upstream.active.is_none()
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &intent.subject.tenant, &intent.subject.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(acl) = owned
        .view(&refs)
        .scope_privileges(&intent.subject.principal, &intent.subject.tenant)
    else {
        return Ok(None);
    };
    if !super::super::materialization::visible(selected, &downstream, &acl, "CREATE_TABLE")?
        || dep.epoch > 1
            && !super::super::materialization::visible(selected, &downstream, &acl, "ALTER")?
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(auth))
}
