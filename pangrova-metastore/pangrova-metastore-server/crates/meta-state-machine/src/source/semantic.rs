// SPDX-License-Identifier: Apache-2.0
//! The preflight read, receipt lookup and deterministic planner share this authority check.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        input::FrameTransferPhase,
        semantic::{
            semantic_transfer_key, SemanticAction, SemanticCell, SemanticIntent, SemanticMutation,
            SemanticTransfer,
        },
    },
};

pub(super) fn transfer(
    selected: &mut Selected<'_, '_>,
    query: &str,
) -> io::Result<Option<Box<SemanticTransfer>>> {
    let key = semantic_transfer_key(selected.generation, query).map_err(err)?;
    match selected.semantic_row(key)? {
        Some((_, SemanticCell::Transfer(transfer))) => Ok(Some(transfer)),
        None => Ok(None),
        _ => Err(err("semantic pending transfer key/body mismatch")),
    }
}

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &SemanticIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    policy: &SourceScopePolicy,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let request = &intent.request;
    let query = &request.owner.execution_id;
    let id = &request.id;
    let Some(subject) = selected.subject(query.as_bytes())? else {
        return Ok(None);
    };
    if subject.principal != request.principal
        || subject.tenant != id.tenant
        || subject.query_operation_id != query.as_bytes()
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    if let SemanticMutation::Create { draft, action } = &intent.mutation {
        if draft
            .require_policy(request, &policy.frame_provider)
            .is_err()
            || !selected.source_provider_actor(
                RootActorRole::SemanticDefinitionProvider,
                draft.provider_certificate_sha256,
                draft.provider_enrollment_revision,
                route,
            )?
        {
            return Ok(None);
        }
        // Positive ACK only records immutable custody under the original, still enrolled
        // provider. It never issues I/O or authorizes verification or a SQL mutation.
        if let SemanticAction::Ack(proof) = action {
            let Some(slot) = transfer(selected, query)? else {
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
                } => *start_sha256 == proof.start_sha256 && revision == &proof.revision,
                FrameTransferPhase::Reserved => false,
            };
            return Ok(
                (matches && slot.matches(request, draft) && !selected.exhausted)
                    .then_some(SourceAuthorization { expires_at: None }),
            );
        }
    }
    let Some(owner) = selected.ddl_owner(&request.owner, route, now)? else {
        return Ok(None);
    };
    if owner.anchor.query_tenant.as_deref() != Some(&id.tenant)
        || owner.anchor.coordinator_work.as_ref().is_none_or(|w| {
            w.exited
                || w.token != request.owner.fence
                || w.incarnation_id != request.owner.owner_incarnation
        })
    {
        return Ok(None);
    }
    let Some((_, admission, receipt)) = read::live_freeze(selected, route, query.as_bytes(), now)?
    else {
        return Ok(None);
    };
    if admission.owner != request.subject()
        || publication::require_freeze_outcome(&admission, &receipt).is_err()
        || !journal::permits_semantic_statement(selected, request, &admission, now, provider)?
    {
        return Ok(None);
    }
    let Some(original) = load_subject(selected, query.as_bytes())? else {
        return Ok(None);
    };
    if original.admission != admission || original.subject != subject {
        return Ok(None);
    }
    let issuer = original.current(route, now)?;
    let chain = SourceAuthorization {
        expires_at: Some(owner.member_expires_at.min(owner.anchor.anchor.expires_at)),
    };
    let Some(authorization) = chain.with_subject(&issuer, &subject) else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(
            request.authorization_revision,
        ))
        || !read::semantic::visible_catalog(selected, &id.tenant, &id.catalog)?
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &id.tenant, &request.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(acl) = owned
        .view(&refs)
        .scope_privileges(&request.principal, &id.tenant)
    else {
        return Ok(None);
    };
    let privilege = match &intent.mutation {
        SemanticMutation::Create { .. } => "CREATE_TABLE",
        SemanticMutation::Publish { .. } => "ALTER",
    };
    if acl
        .require(&id.catalog, Some(&id.schema), Some(&id.view), privilege)
        .is_err()
    {
        return Ok(None);
    }
    let version;
    let dependencies = match &intent.mutation {
        SemanticMutation::Create { draft, .. } => &draft.sources,
        SemanticMutation::Publish {
            definition_sha256, ..
        } => {
            let Some(target) = selected.semantic_version(id, request.version)? else {
                return Ok(None);
            };
            if target.definition_sha256 != *definition_sha256 {
                return Ok(None);
            }
            version = target;
            &version.sources
        }
    };
    if !read::semantic::readable_sources(selected, &acl, id, dependencies)? || selected.exhausted {
        return Ok(None);
    }
    Ok(Some(authorization))
}
