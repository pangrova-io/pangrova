// SPDX-License-Identifier: Apache-2.0
//! A DDL writer needs the original signed subject, accepted foreground SQL, live
//! execution owner and current ACL cut, both before dispatch and during Apply.
use super::*;
use meta_protocol::command::InstantValue;

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    execution: &published::DdlExecutionOwner,
    acceptance_sha256: [u8; 32],
    subject: SourceSubjectAttestation,
    authorization_revision: u64,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let query = &execution.execution_id;
    let Some(owner) = selected.ddl_owner(execution, route, now)? else {
        return Ok(None);
    };
    if owner.anchor.query_tenant.as_deref() != Some(&subject.tenant)
        || owner.anchor.coordinator_work.as_ref().is_none_or(|w| {
            w.exited
                || w.token != execution.fence
                || w.incarnation_id != execution.owner_incarnation
        })
    {
        return Ok(None);
    }
    let Some((_, admission, receipt)) = read::live_freeze(selected, route, query.as_bytes(), now)?
    else {
        return Ok(None);
    };
    if admission.owner.tenant != subject.tenant
        || admission.owner.principal != subject.principal
        || publication::require_freeze_outcome(&admission, &receipt).is_err()
        || !journal::permits_ddl_statement(
            selected,
            execution,
            acceptance_sha256,
            &admission,
            now,
            provider,
        )?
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
        != Some(AclCell::AuthorizationRevision(authorization_revision))
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(authorization))
}
