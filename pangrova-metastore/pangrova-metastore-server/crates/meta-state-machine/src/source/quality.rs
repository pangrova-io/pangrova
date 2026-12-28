// SPDX-License-Identifier: Apache-2.0
//! A quality rule follows the native table UUID. Its SQL authority always names the
//! current binding, never a historical table or a caller-provided control UUID.
mod scheduled;
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{table_uuid_key, IcebergIdentity},
    source::quality::{QualityIntent, QualityTarget},
};
pub(super) use scheduled::scheduled_origin;

pub(super) struct VerifiedTableRoot {
    pub catalog_revision: u64,
    pub root_sha256: [u8; 32],
}

pub(super) fn binding(
    selected: &mut Selected<'_, '_>,
    t: &QualityTarget,
    principal: &str,
    mutation: bool,
) -> io::Result<Option<VerifiedTableRoot>> {
    let Some(owned) = load_acl(selected, &t.tenant, principal)? else {
        return Ok(None);
    };
    binding_with_acl(selected, t, principal, mutation, &owned)
}

pub(super) fn binding_with_acl(
    selected: &mut Selected<'_, '_>,
    t: &QualityTarget,
    principal: &str,
    mutation: bool,
    owned: &OwnedAcl,
) -> io::Result<Option<VerifiedTableRoot>> {
    let refs = owned.refs();
    let Ok(acl) = owned.view(&refs).scope_privileges(principal, &t.tenant) else {
        return Ok(None);
    };
    // A grant on a name alone cannot survive same-name table replacement.
    let required = |privilege| iceberg::covers_tables(&acl, &t.catalog, Some(&t.schema), privilege);
    if !required("SELECT") || mutation && !required("ALTER") {
        return Ok(None);
    }
    let g = selected.generation;
    let Some(CatalogCell::Current(c)) =
        selected.catalog(catalog::catalog_current_key(g, &t.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if c.incarnation != t.catalog_incarnation || !iceberg::serving(&c, &t.tenant) {
        return Ok(None);
    }
    let Some((_, SourceCell::IcebergUuid(identity))) =
        selected.table_cell(table_uuid_key(g, t.table_uuid).map_err(err)?)?
    else {
        return Ok(None);
    };
    let IcebergIdentity::Current { binding, .. } = identity.as_ref() else {
        return Ok(None);
    };
    if binding.tenant != t.tenant
        || binding.catalog != t.catalog
        || binding.catalog_incarnation != t.catalog_incarnation
        || binding.namespace != t.schema
        || binding.table != t.table
    {
        return Ok(None);
    }
    let Some(table) = iceberg::identity::resolve(
        selected,
        &t.tenant,
        &t.catalog,
        &t.catalog_incarnation,
        c.revision,
        &t.schema,
        &t.table,
        Some(t.table_uuid),
    )?
    else {
        return Ok(None);
    };
    let IcebergIdentity::Retained { root_sha256, .. } = table.retained().map_err(err)? else {
        return Err(err("missing stable table root"));
    };
    Ok((!selected.exhausted).then_some(VerifiedTableRoot {
        catalog_revision: c.revision,
        root_sha256,
    }))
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
    Ok(selected
        .matches_quality_batch(request, &table, now)?
        .then_some(auth))
}
