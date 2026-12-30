// SPDX-License-Identifier: Apache-2.0
//! A quality rule follows the native table UUID. Its SQL authority always names the
//! current binding, never a historical table or a caller-provided control UUID.
mod scheduled;
use super::*;
use meta_protocol::{command::InstantValue, source::quality::QualityIntent};
pub(super) use scheduled::scheduled_origin;

pub(super) use super::table::identity::{binding_with_acl, VerifiedTableRoot};

/// Quality accepts a managed Paimon table only through its real published native
/// declaration. Generic table identity lookups for other domains are unchanged.
fn paimon_root(
    selected: &mut Selected<'_, '_>,
    name: &meta_protocol::source::acl::TableIdentity,
    incarnation: &str,
    principal: &str,
    mutation: bool,
) -> io::Result<Option<([u8; 16], VerifiedTableRoot)>> {
    use meta_protocol::managed::{format::ManagedFormat, iceberg::PaimonSchemaPurpose};
    let key = catalog::catalog_current_key(selected.generation, &name.catalog).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else { return Ok(None) };
    if catalog.provider != "paimon" || catalog.incarnation != incarnation || catalog.name != name.catalog {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &name.tenant, principal)? else { return Ok(None) };
    let refs = owned.refs();
    let Ok(acl) = owned.view(&refs).scope_privileges(principal, &name.tenant) else { return Ok(None) };
    if acl.require(&name.catalog, Some(&name.schema), None, "SELECT").is_err()
        || mutation && acl.require(&name.catalog, Some(&name.schema), None, "ALTER").is_err()
    {
        return Ok(None);
    }
    let Some(parent) = table::declaration::authorized(selected, &catalog, &name.tenant, &acl,
        &name.schema, &name.table, &owned.direct_roles, PaimonSchemaPurpose::Describe)? else { return Ok(None) };
    if parent.publication.is_none() || parent.parent_snapshot() == 0 || selected.exhausted {
        return Ok(None);
    }
    let identity = parent.declaration.identity();
    let root_sha256 = identity.stable_identity(ManagedFormat::Paimon).map_err(err)?;
    Ok(Some((identity.table_uuid, VerifiedTableRoot {
        catalog_revision: catalog.revision, root_sha256, lance: None, paimon: Some(Box::new(parent)),
    })))
}

pub(super) fn resolve(selected: &mut Selected<'_, '_>, name: &meta_protocol::source::acl::TableIdentity,
    incarnation: &str, principal: &str) -> io::Result<Option<([u8; 16], VerifiedTableRoot)>> {
    if let Some(root) = table::identity::resolve(selected, name, incarnation, principal)? {
        return Ok(Some(root));
    }
    paimon_root(selected, name, incarnation, principal, false)
}

pub(super) fn binding(selected: &mut Selected<'_, '_>, target: &meta_protocol::managed::iceberg::ManagedTableTarget,
    principal: &str, mutation: bool) -> io::Result<Option<VerifiedTableRoot>> {
    if let Some(root) = table::identity::binding(selected, target, principal, mutation)? {
        return Ok(Some(root));
    }
    let name = meta_protocol::source::acl::TableIdentity {
        tenant: target.tenant.clone(), catalog: target.catalog.clone(),
        schema: target.schema.clone(), table: target.table.clone(),
    };
    Ok(paimon_root(selected, &name, &target.catalog_incarnation, principal, mutation)?
        .and_then(|(uuid, root)| (uuid == target.table_uuid).then_some(root)))
}

/// One exact original rule and current authorization revision; a distinct
/// native-format owner can never satisfy another format's read purpose.
pub(in crate::source) fn matches_original_rule(
    selected: &mut Selected<'_, '_>,
    target: &meta_protocol::source::quality::QualityTarget,
    principal: &str,
    catalog_revision: u64,
    rule_id: u64,
    rule_revision: u64,
    root_sha256: [u8; 32],
    paimon: Option<&meta_protocol::managed::format::ManagedFormatIdentity>,
    lance: Option<&published::SourceIdentity>,
    now: InstantValue,
) -> io::Result<bool> {
    if selected.quality_revision(target)? != rule_revision {
        return Ok(false);
    }
    let Some(rule) = selected.quality_rule(rule_id)? else { return Ok(false) };
    Ok(!selected.exhausted && rule.owner.matches(target)
        && rule.principal == principal && rule.created_at <= now
        && rule.owner.catalog_revision <= catalog_revision
        && rule.owner.root_sha256 == root_sha256
        && rule.owner.paimon.as_deref() == paimon
        && rule.owner.lance.as_deref() == lance)
}

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &QualityIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, VerifiedTableRoot)>> {
    if now.validate_micros().is_err() {
        return Ok(None);
    }
    let query = intent.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.principal != intent.principal
        || subject.tenant != intent.target.tenant
        || subject.query_operation_id != query
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(auth) = statement::authorize(
        selected,
        &intent.owner,
        intent.acceptance_sha256,
        subject,
        intent.authorization_revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    Ok(binding(selected, &intent.target, &intent.principal, true)?.map(|table| (auth, table)))
}

/// Only the enrolled object writer can positively identify custody after an expired
/// business grant. All other phases need the current accepted manual RUN and rule.
pub(super) fn authorize_result(
    selected: &mut Selected<'_, '_>,
    intent: &meta_protocol::source::quality::QualityResultIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    policy: &SourceScopePolicy,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    use meta_protocol::source::{input::FrameTransferPhase, quality::QualityResultAction};
    let request = &intent.request;
    let draft = &intent.draft;
    if now.validate_micros().is_err()
        || draft
            .require_policy(request, &policy.frame_provider)
            .is_err()
        || !selected.source_provider_actor(
            RootActorRole::QualityResultProvider,
            draft.provider_certificate_sha256,
            draft.provider_enrollment_revision,
            route,
        )?
    {
        return Ok(None);
    }
    if let QualityResultAction::Ack(proof) = &intent.action {
        let Some(event) = selected.quality_event(request)? else {
            return Ok(None);
        };
        let matches = match &event.phase {
            FrameTransferPhase::Reserved => false,
            FrameTransferPhase::Started { start_sha256 } => *start_sha256 == proof.start_sha256,
            FrameTransferPhase::Acknowledged {
                start_sha256,
                revision,
            }
            | FrameTransferPhase::Verified {
                start_sha256,
                revision,
            } => *start_sha256 == proof.start_sha256 && revision == &proof.revision,
        };
        return Ok((matches && event.matches(intent) && !selected.exhausted)
            .then_some(SourceAuthorization { expires_at: None }));
    }
    if request.write_gate.is_some() {
        return Ok(selected
            .write_result_roster(route, request, now, provider)?
            .map(|page| SourceAuthorization {
                expires_at: Some(page.valid_through),
            }));
    }
    if request.scheduled_issuer.is_some() {
        return scheduled::authorize(selected, request, route, now, provider);
    }
    let query = request.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.principal != request.principal
        || subject.tenant != request.target.tenant
        || subject.query_operation_id != query
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(auth) = statement::authorize(
        selected,
        &request.owner,
        request.acceptance_sha256,
        subject,
        request.authorization_revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some(table) = binding(selected, &request.target, &request.principal, false)? else {
        return Ok(None);
    };
    // A native Lance publication is not a signed quality scan. Do not let a
    // submitted result infer execution authority from an existing rule.
    if table.lance.is_some() {
        return Ok(None);
    }
    if table.paimon.is_some() && !apply::paimon_quality_reader::result_holds(selected,request,now)? {return Ok(None);}
    if table.lance.is_some() && !apply::lance_quality_reader::result_holds(selected,request,now)? {return Ok(None);}
    Ok(selected
        .matches_quality_batch(request, &table, now)?
        .then_some(auth))
}
