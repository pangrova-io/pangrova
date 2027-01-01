// SPDX-License-Identifier: Apache-2.0
//! Only the two separately enrolled original private OSS writes, in order. No public SELECT or arbitrary history.
use super::*;
use meta_protocol::{command::{InstantValue, MetaScopeRoute}, source::{
    catalog::{catalog_revision_key, DeploymentUse}, publication::DdlExecutionOwner, query::QueryOrigin,
    transport::SourceTransportActor,
}};

pub(in crate::source) enum Issuer<'a> {
    Coordinator(&'a SourceTransportActor),
    Accepted(&'a DdlExecutionOwner, [u8;32]),
}

pub(in crate::source) fn parent(selected: &mut Selected<'_, '_>, tenant: &str, principal: &str,
        name: &str, incarnation: &str, catalog_revision: u64, schema: &str, table: &str, query: &str,
        evidence: Issuer<'_>, target: &MetaScopeRoute, now: InstantValue)
        -> io::Result<Option<ManagedPaimonSchemaRead>> {
    observed_parent(selected, tenant, principal, name, incarnation, catalog_revision, schema, table, query,
            evidence, target, now, PaimonSchemaPurpose::Append)
}

pub(in crate::source) fn observed_parent(selected: &mut Selected<'_, '_>, tenant: &str, principal: &str,
        name: &str, incarnation: &str, catalog_revision: u64, schema: &str, table: &str, query: &str,
        evidence: Issuer<'_>, target: &MetaScopeRoute, now: InstantValue, purpose: PaimonSchemaPurpose)
        -> io::Result<Option<ManagedPaimonSchemaRead>> {
    let generation = selected.generation;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(catalog_current_key(generation, name).map_err(err)?)?
        else { return Ok(None); };
    if catalog.name != name || catalog.incarnation != incarnation || catalog.revision != catalog_revision
        || catalog.provider != "paimon" { return Ok(None); }
    if catalog.deployment_use != DeploymentUse::PrivateRetainedMetadata {
        let Issuer::Accepted(owner, _) = evidence else { return Ok(None); };
        if owner.execution_id != query { return Ok(None); }
        let Some(row) = super::append_parent(selected, tenant, principal, name, incarnation,
                catalog_revision, schema, table)? else { return Ok(None); };
        // A -> B -> A preserves both UUID and head. The original SQL admission,
        // not a later Worker dispatch or commit attempt, must postdate the binding.
        if let Some(bound_at) = row.binding_revision {
            let Some((admitted_at, admission)) = selected.admission_record(query.as_bytes())?
                else { return Ok(None); };
            if admitted_at <= bound_at || admission.owner.tenant != tenant
                || admission.owner.principal != principal || admission.expires_at <= now
                || selected.exhausted { return Ok(None); }
        }
        return Ok(Some(row));
    }
    let id = TableIdentity { tenant: tenant.into(), catalog: name.into(), schema: schema.into(), table: table.into() };
    let Some(AclCell::PrivatePaimon(slot)) = selected.acl(AclIdentity::PrivatePaimon(id.clone(), incarnation.into()))?
        else { return Ok(None); };
    let Some((uuid, initial_schema, _)) = slot.claimed else { return Ok(None); };
    if slot.table != id || slot.incarnation != incarnation || slot.catalog_revision != catalog_revision
        || slot.principal != principal { return Ok(None); }
    let (expected, raw) = if slot.writer_id == query { (0, slot.write_request) }
            else if let Some((next, raw)) = &slot.successor {
                if next != query { return Ok(None); }
                (1, *raw)
            } else { return Ok(None); };
    let Some(admission) = selected.admission(query.as_bytes())? else { return Ok(None); };
    if !matches!(admission.origin, QueryOrigin::Session { .. }) || admission.owner.tenant != tenant
        || admission.owner.principal != principal || admission.query_operation_id != query.as_bytes()
        || admission.expires_at <= now || admission.raw_request_fingerprint != raw { return Ok(None); }
    let Some((owner, accepted)) = crate::source::journal::private_paimon_owner(selected, query, &admission)?
        else { return Ok(None); };
    match evidence {
        Issuer::Coordinator(actor) if actor.certificate_sha256 == owner.coordinator_certificate_sha256
                && actor.enrollment_revision == owner.coordinator_enrollment_revision => (),
        Issuer::Accepted(original, hash) if *original == owner && hash == accepted => (),
        _ => return Ok(None),
    };
    if selected.ddl_owner(&owner, target, now)?.is_none() { return Ok(None); }
    let Some(acl) = crate::source::load_acl(selected, tenant, principal)? else { return Ok(None); };
    if acl.direct_roles.principal != principal || acl.direct_roles.roles != slot.roles { return Ok(None); }
    let refs = acl.refs();
    let Ok(privileges) = acl.view(&refs).scope_privileges(principal, tenant) else { return Ok(None); };
    let Some(CatalogCell::Revision(historical)) = selected.catalog(
        catalog_revision_key(generation, name, incarnation, catalog_revision).map_err(err)?)? else { return Ok(None); };
    let private = PrivateCut { uuid, historical };
    let Some(row) = super::authorized_at(selected, &catalog, tenant, &privileges, schema, table,
            &acl.direct_roles, PaimonSchemaPurpose::Append, Some(&private))? else { return Ok(None); };
    if row.declaration.uuid != uuid || row.schema_sha256 != initial_schema || row.schema_id != 0
        || row.declaration.fingerprint != slot.schema_fingerprint || row.authorization_revision != slot.authorization_revision
        || selected.exhausted { return Ok(None); }
    if expected == 0 {
        return Ok((row.publication.is_none() && matches!(purpose,PaimonSchemaPurpose::Append)).then_some(row));
    }
    let Some(head) = &row.publication else { return Ok(None); };
    let Some((applied,SourceCell::PaimonPublication(first))) = selected.table_cell::<SourceCell>(
        meta_protocol::source::paimon::publication::version_key(generation,&uuid,1).map_err(err)?)? else { return Ok(None); };
    let q = &first.original.query;
    if head.snapshot != 1 || first.published != Some(head.reference) || head.applied != applied
        || q.commit_fingerprint != head.fingerprint || q.owner.execution_id != slot.writer_id
        || q.scope.principal != principal || q.scope.target.tenant != tenant || q.scope.target.catalog != name
        || q.scope.target.schema != schema || q.scope.target.table != table || q.scope.target.table_uuid != uuid
        || q.scope.target.catalog_incarnation != incarnation || q.scope.catalog_revision != catalog_revision
        || selected.exhausted { return Ok(None); }
    match purpose {
        PaimonSchemaPurpose::Append => Ok(Some(row)),
        PaimonSchemaPurpose::Publication{table_uuid,authorization_revision,reference,retained:None,..}
            if table_uuid == uuid && authorization_revision == row.authorization_revision && reference == head.reference.0 =>
                super::authorized_at(selected, &catalog, tenant, &privileges, schema, table, &acl.direct_roles,
                        purpose, Some(&private)),
        _ => Ok(None)
    }
}
