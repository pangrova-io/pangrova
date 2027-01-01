// SPDX-License-Identifier: Apache-2.0
//! Scheduled RUN has no user session. The original issuer reserves one result
//! under the same frozen occurrence; a Coordinator cannot attest it for itself.
use super::*;
use meta_protocol::source::{
    quality::QualityResultRequest,
    query::{FreezeQueryIntent, QueryOrigin, ScheduledRun},
};

pub(in crate::source) fn scheduled_origin(
    request: &QualityResultRequest,
    admission: &OriginalQueryAdmission,
) -> Option<ScheduledRun> {
    let QueryOrigin::ScheduledRun(run) = admission.origin else {
        return None;
    };
    (request.scheduled_issuer.is_some()
        && request.owner.execution_id.as_bytes() == admission.query_operation_id
        && request.principal == admission.owner.principal
        && request.target.tenant == admission.owner.tenant
        && request.authorization_revision == run.authorization_revision
        && request.rule_ids == [run.rule_id]
        && request.rule_revision == run.rule_revision)
        .then_some(run)
}

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    request: &QualityResultRequest,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some((issuer_certificate_sha256, enrollment_revision)) = request.scheduled_issuer else {
        return Ok(None);
    };
    let original = &request.owner;
    let Some(owner) = selected.ddl_owner(original, route, now)? else {
        return Ok(None);
    };
    if owner.anchor.query_tenant.as_ref() != Some(&request.target.tenant)
        || owner.anchor.recovery_drain_state != 0
        || owner.anchor.coordinator_work.as_ref().is_none_or(|w| {
            w.exited || w.token != original.fence || w.incarnation_id != original.owner_incarnation
        })
    {
        return Ok(None);
    }
    let Some((_, admission, receipt)) =
        read::live_freeze(selected, route, original.execution_id.as_bytes(), now)?
    else {
        return Ok(None);
    };
    let Some(run) = scheduled_origin(request, &admission) else {
        return Ok(None);
    };
    let freeze = FreezeQueryIntent {
        actor: sql::SessionActor {
            owner: admission.owner.clone(),
            issuer_certificate_sha256,
            enrollment_revision,
        },
        query_operation_id: admission.query_operation_id.clone(),
        origin: admission.origin,
        raw_request_fingerprint: admission.raw_request_fingerprint,
        effective_properties: sql::SqlProperties(Vec::new()),
    };
    if publication::require_freeze_outcome(&admission, &receipt).is_err()
        || !live_query_issuer(selected, &freeze, route, now)?
        || receipt.intent_sha256
            != SourceAuthorityCommand::intent_digest(
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &freeze.shared_operation_id().map_err(err)?,
                receipt.absolute_deadline,
                &SourceIntent::FreezeQuery(freeze),
            )
            .map_err(err)?
        || !journal::permits_active_statement(
            selected,
            original,
            request.acceptance_sha256,
            &admission,
            now,
            provider,
        )?
    {
        return Ok(None);
    }
    let Some((until, target)) =
        selected.scheduled_run_selection(run, &admission.owner, Some(original), now)?
    else {
        return Ok(None);
    };
    if target != request.target {
        return Ok(None);
    }
    Ok(Some(SourceAuthorization {
        expires_at: Some(
            until
                .min(admission.expires_at)
                .min(owner.anchor.anchor.expires_at)
                .min(owner.member_expires_at),
        ),
    }))
}
