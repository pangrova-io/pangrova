// SPDX-License-Identifier: Apache-2.0
//! A DDL writer needs the original signed subject, accepted foreground SQL, live
//! execution owner and current ACL cut, both before dispatch and during Apply.
use super::*;
use meta_protocol::command::InstantValue;
use meta_protocol::source::materialization::{IntervalPreparationIntent, ReaderIntent, Seed};

/// Only these exact operations may use a scheduled occurrence instead of foreground DDL.
enum ScheduledWrite<'a> {
    Prepare(&'a IntervalPreparationIntent),
    Dependency(&'a ReaderIntent),
    Refresh(&'a Seed),
}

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
    if subject.file_plan().is_some() {
        return Ok(None);
    }
    authorize_inner(selected, execution, acceptance_sha256, subject, authorization_revision, route, now, provider, None)
}

/// An ordinary FILE attestation authorizes only its elected write. Other SQL
/// statements retain the session-bound subject requirement.
pub(super) fn authorize_writer(
    selected: &mut Selected<'_, '_>,
    query: &meta_protocol::source::quality::WriteQualityQuery,
    subject: SourceSubjectAttestation,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Ok(digest) = query.statement_sha256() else { return Ok(None) };
    if (subject.file_plan().is_some() || subject.statement_sha256 != digest)
        && !selected.blob_plan_quality(query, &subject, now)? {
        return Ok(None);
    }
    authorize_inner(selected, &query.owner, query.acceptance_sha256, subject,
        query.scope.authorization_revision, route, now, provider, None)
}

pub(super) fn authorize_refresh(
    selected: &mut Selected<'_, '_>,
    refresh: &meta_protocol::source::materialization::Seed,
    subject: SourceSubjectAttestation,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let r = &refresh.request;
    authorize_inner(selected, &r.owner, r.acceptance, subject, r.revision, route, now, provider,
        Some(ScheduledWrite::Refresh(refresh)))
}

pub(super) fn authorize_interval(
    selected: &mut Selected<'_, '_>,
    intent: &IntervalPreparationIntent,
    subject: SourceSubjectAttestation,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let r = &intent.request;
    authorize_inner(selected, &r.owner, r.acceptance, subject, r.revision, route, now, provider,
        Some(ScheduledWrite::Prepare(intent)))
}

pub(super) fn authorize_dependency(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    subject: SourceSubjectAttestation,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    authorize_inner(selected, &intent.owner, intent.acceptance, subject,
        intent.authorization_revision, route, now, provider,
        Some(ScheduledWrite::Dependency(intent)))
}

fn authorize_inner(
    selected: &mut Selected<'_, '_>,
    execution: &published::DdlExecutionOwner,
    acceptance_sha256: [u8; 32],
    subject: SourceSubjectAttestation,
    authorization_revision: u64,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
    scheduled_write: Option<ScheduledWrite<'_>>,
) -> io::Result<Option<SourceAuthorization>> {
    if scheduled_write.is_some() && subject.file_plan().is_some() {
        return Ok(None);
    }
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
    {
        return Ok(None);
    }
    let mut horizon = owner.member_expires_at.min(owner.anchor.anchor.expires_at);
    if let meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(run) = admission.origin {
        let Some(current) = selected.scheduled_materialization(run, &admission.owner, Some(execution), now)?
        else { return Ok(None); };
        let declaration = &current.declaration;
        // A dependency pin or interval preparation and its seed must use the same
        // signed subject. The seed also rechecks the persisted original pin or holds.
        let (epoch, digest) = match scheduled_write {
            Some(ScheduledWrite::Prepare(intent))
                if intent.base_generation == run.generation
                    && intent.request.identity == declaration.identity
                    && intent.definition_revision == run.definition_revision =>
            {
                (intent.request.epoch, intent.digest().map_err(err)?)
            }
            Some(ScheduledWrite::Dependency(intent)) => {
                let Some(dep) = &intent.dependency else { return Ok(None); };
                if dep.epoch <= 1 || dep.downstream.name != declaration.identity.name
                    || dep.downstream.incarnation != declaration.identity.incarnation
                    || dep.downstream.catalog_incarnation != declaration.identity.catalog_incarnation
                    || dep.definition_sha256 != declaration.original.content_sha256
                    || dep.original_subject_sha256 != subject.statement_sha256
                {
                    return Ok(None);
                }
                (dep.epoch, dep.refresh_subject_sha256(intent).map_err(err)?)
            }
            Some(ScheduledWrite::Refresh(seed))
                if seed.bootstrap_create_sha256.is_none() && seed.mode_change.is_none()
                    && seed.request.identity == declaration.identity
                    && seed.definition_sha256 == declaration.original.content_sha256
                    && !(seed.dependency.is_some() && seed.interval.is_some())
                    && seed.interval.as_ref().is_none_or(|v| v.base_generation == run.generation) =>
            {
                (seed.request.epoch, seed.subject_statement_sha256().map_err(err)?)
            }
            _ => return Ok(None),
        };
        if current.schedule.lease.is_none() || declaration.epoch.checked_add(1) != Some(epoch)
            || authorization_revision != run.authorization_revision
            || digest != subject.statement_sha256
            || !journal::permits_active_statement(selected, execution, acceptance_sha256, &admission, now, provider)?
        {
            return Ok(None);
        }
        horizon = horizon.min(current.until);
    } else if !journal::permits_ddl_statement(selected, execution, acceptance_sha256, &admission, now, provider)? {
        return Ok(None);
    }
    let Some(original) = load_issued_subject(selected, query.as_bytes())? else {
        return Ok(None);
    };
    if original.admission != admission || original.subject != subject {
        return Ok(None);
    }
    let issuer = original.current(route, now)?;
    let chain = SourceAuthorization {
        expires_at: Some(horizon),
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

pub(super) enum TableIntent<'a> {
    Lance(&'a meta_protocol::source::lance::Command),
    Create(&'a meta_protocol::source::paimon::CreateIntent),
    DropEmpty(&'a meta_protocol::source::paimon::retirement::DropEmpty),
    DropPublished(&'a meta_protocol::source::paimon::retirement::DropPublished),
    Rename(&'a meta_protocol::source::paimon::retirement::Rename),
    Add(&'a meta_protocol::source::paimon::AddColumnIntent),
}

pub(super) fn admit_table(
    selected: &mut Selected<'_, '_>,
    intent: TableIntent<'_>,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<
    Option<(
        SourceAuthorization,
        u64,
        meta_protocol::source::catalog::CatalogDescriptor,
    )>,
> {
    let destination = match &intent {
        TableIntent::Rename(i) => Some(&i.destination),
        _ => None,
    };
    let (table, owner, actor, acceptance, digest, privilege) = match intent {
        TableIntent::Lance(i) => (
            &i.declaration.source.table,
            &i.owner,
            &i.actor,
            i.acceptance_sha256,
            i.statement_sha256().ok(),
            "CREATE_TABLE",
        ),
        TableIntent::Create(i) => (
            &i.declaration.table,
            &i.owner,
            &i.actor,
            i.acceptance_sha256,
            i.statement_sha256().ok(),
            "CREATE_TABLE",
        ),
        TableIntent::Rename(i) => (
            &i.target.table,
            &i.target.owner,
            &i.target.actor,
            i.target.acceptance_sha256,
            i.statement_sha256().ok(),
            "RENAME_TABLE",
        ),
        TableIntent::DropPublished(i) => (
            &i.target.table,
            &i.target.owner,
            &i.target.actor,
            i.target.acceptance_sha256,
            i.statement_sha256().ok(),
            "DROP",
        ),
        TableIntent::DropEmpty(i) => (
            &i.table,
            &i.owner,
            &i.actor,
            i.acceptance_sha256,
            i.statement_sha256().ok(),
            "DROP",
        ),
        TableIntent::Add(i) => (
            &i.table,
            &i.owner,
            &i.actor,
            i.acceptance_sha256,
            i.statement_sha256().ok(),
            "ALTER",
        ),
    };
    if table.schema == meta_protocol::managed::iceberg::VisibleNames::RESERVED
        || meta_protocol::managed::iceberg::VisibleNames::reserved_table(&table.table)
    {
        return Ok(None);
    }
    let query = owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.principal != actor.principal
        || subject.tenant != actor.tenant
        || subject.query_operation_id != query
        || digest != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(current)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(descriptor)) = selected
        .catalog(catalog::catalog_current_key(selected.generation, &table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(acl) = load_acl(selected, &subject.tenant, &subject.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    let Ok(privileges) = view.scope_privileges(&subject.principal, &subject.tenant) else {
        return Ok(None);
    };
    if let Some(to) = destination {
        if to.catalog != table.catalog || to.tenant != table.tenant
            || !iceberg::covers_tables(&privileges, &table.catalog, Some(&to.schema), "RENAME_TABLE")
            || !iceberg::covers_tables(&privileges, &table.catalog, Some(&to.schema), "CREATE_TABLE")
        {
            return Ok(None);
        }
    }
    if !iceberg::covers_tables(&privileges, &table.catalog, Some(&table.schema), privilege) {
        return Ok(None);
    }
    let auth = authorize(
        selected, owner, acceptance, subject, current, route, now, provider,
    )?;
    Ok(auth.map(|auth| (auth, current, descriptor)))
}
