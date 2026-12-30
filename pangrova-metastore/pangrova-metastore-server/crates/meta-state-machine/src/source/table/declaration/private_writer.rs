// SPDX-License-Identifier: Apache-2.0
//! One initially empty private OSS table and one operator-enrolled original INSERT. This code cannot authorize a read.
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
    let generation = selected.generation;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(catalog_current_key(generation, name).map_err(err)?)?
        else { return Ok(None); };
    if catalog.name != name || catalog.incarnation != incarnation || catalog.revision != catalog_revision
        || catalog.provider != "paimon" { return Ok(None); }
    if catalog.deployment_use != DeploymentUse::PrivateRetainedMetadata {
        return match evidence {
            Issuer::Coordinator(_) => Ok(None),
            Issuer::Accepted(_, _) => super::append_parent(selected, tenant, principal, name, incarnation,
                    catalog_revision, schema, table),
        };
    }
    let id = TableIdentity { tenant: tenant.into(), catalog: name.into(), schema: schema.into(), table: table.into() };
    let Some(AclCell::PrivatePaimon(slot)) = selected.acl(AclIdentity::PrivatePaimon(id.clone(), incarnation.into()))?
        else { return Ok(None); };
    let Some((uuid, initial_schema, _)) = slot.claimed else { return Ok(None); };
    if slot.table != id || slot.incarnation != incarnation || slot.catalog_revision != catalog_revision
        || slot.principal != principal || slot.writer_id != query { return Ok(None); }
    let Some(admission) = selected.admission(query.as_bytes())? else { return Ok(None); };
    if !matches!(admission.origin, QueryOrigin::Session { .. }) || admission.owner.tenant != tenant
        || admission.owner.principal != principal || admission.query_operation_id != query.as_bytes()
        || admission.expires_at <= now || admission.raw_request_fingerprint != slot.write_request { return Ok(None); }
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
    // Only the first original INSERT, no private continuation, no broad snapshot or page observation.
    if row.declaration.uuid != uuid || row.schema_sha256 != initial_schema || row.schema_id != 0
        || row.publication.is_some() || row.declaration.fingerprint != slot.schema_fingerprint
        || row.authorization_revision != slot.authorization_revision || selected.exhausted { return Ok(None); }
    Ok(Some(row))
}
