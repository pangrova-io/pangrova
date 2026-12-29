// SPDX-License-Identifier: Apache-2.0
//! Resolve one unpublished Paimon declaration. All observation purposes
//! must observe the same original reservations and the same latest schema.
use super::{err, Selected};
use meta_protocol::{
    managed::{
        format::{ManagedFormat, NativeNameIndex},
        iceberg::{ManagedPaimonSchemaRead, PaimonSchemaPurpose, VisibleNames},
    },
    source::{
        acl::{AclCell, AclIdentity, ScopePrivileges, TableIdentity},
        catalog::{catalog_current_key, CatalogCell, CatalogDescriptor},
        paimon::{evolution_key, PaimonCell},
        publication::{source_head_identity_key, SourceCell},
    },
};
use std::io;

/// The elected worker and final write gate must use the same authorization and
/// the same declaration checks. No name binding alone is an append permission.
pub(in crate::source) fn append_parent(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
    catalog_name: &str,
    incarnation: &str,
    revision: u64,
    namespace: &str,
    table: &str,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    let key = catalog_current_key(selected.generation, catalog_name).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
        return Ok(None);
    };
    if catalog.name != catalog_name
        || catalog.provider != "paimon"
        || catalog.incarnation != incarnation
        || catalog.revision != revision
    {
        return Ok(None);
    }
    let Some(owned) = crate::source::load_acl(selected, tenant, principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(privileges) = owned.view(&refs).scope_privileges(principal, tenant) else {
        return Ok(None);
    };
    authorized(
        selected,
        &catalog,
        tenant,
        &privileges,
        namespace,
        table,
        PaimonSchemaPurpose::Append,
    )
}

pub(in crate::source) fn authorized(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    tenant: &str,
    privileges: &ScopePrivileges<'_>,
    namespace: &str,
    table: &str,
    purpose: PaimonSchemaPurpose,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    // Name-only grants cannot follow a different table UUID into a reused name.
    let required: &[&str] = match purpose {
        PaimonSchemaPurpose::Describe => &["SELECT"],
        PaimonSchemaPurpose::Alter => &["ALTER"],
        PaimonSchemaPurpose::Append => &["SELECT", "ALTER", "INSERT"],
    };
    if catalog.provider != "paimon"
        || required.iter().any(|privilege| {
            privileges
                .require(&catalog.name, Some(namespace), None, privilege)
                .is_err()
        })
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let target = TableIdentity {
        tenant: tenant.to_owned(),
        catalog: catalog.name.clone(),
        schema: namespace.to_owned(),
        table: table.to_owned(),
    };
    resolve(selected, catalog, &target, revision)
}

/// After the caller verifies privileges in this cut, resolve the exact name
/// and the original UUID and root indexes at one creation revision.
pub(in crate::source) fn resolve(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    table: &TableIdentity,
    authorization_revision: u64,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    if table.catalog != catalog.name
        || table.schema == VisibleNames::RESERVED
        || VisibleNames::reserved_table(&table.table)
        || catalog.provider != "paimon"
    {
        return Ok(None);
    }
    let generation = selected.generation;
    let key = source_head_identity_key(generation, table, &catalog.incarnation).map_err(err)?;
    let Some((created, SourceCell::Paimon(value))) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let PaimonCell::Declaration(declaration) = *value else {
        return Err(err("invalid Paimon name binding"));
    };
    let identity = declaration.identity();
    if declaration.table != *table
        || identity
            .require_catalog_projection(ManagedFormat::Paimon, catalog)
            .is_err()
    {
        return Ok(None);
    }
    let schema_key = declaration.schema_key(generation).map_err(err)?;
    let Some((version, SourceCell::Paimon(initial))) =
        selected.table_cell::<SourceCell>(schema_key)?
    else {
        return Ok(None);
    };
    let PaimonCell::Schema(original, body, reference_revision) = *initial else {
        return Err(err("invalid Paimon schema binding"));
    };
    if original != declaration || version != created {
        return Err(err("Paimon schema does not match its original declaration"));
    }
    for reservation in NativeNameIndex::for_head(&identity, ManagedFormat::Paimon).map_err(err)? {
        let expected = PaimonCell::Reservation(reservation);
        let key = expected.key(generation).map_err(err)?;
        let Some((version, SourceCell::Paimon(cell))) = selected.table_cell::<SourceCell>(key)?
        else {
            return Ok(None);
        };
        if version != created || *cell != expected {
            return Err(err("Paimon declaration reservation mismatch"));
        }
    }
    let declaration_sha256 = declaration.commitment().map_err(err)?;
    let key = evolution_key(generation, declaration.uuid).map_err(err)?;
    let (schema_revision, schema_id, fingerprint, schema_sha256, schema_json) =
        match selected.table_cell::<SourceCell>(key)? {
            Some((version, SourceCell::PaimonEvolution(next))) if version > created => {
                next.require_parent(&declaration).map_err(err)?;
                (
                    version,
                    1,
                    next.fingerprint,
                    next.schema_sha256,
                    next.schema_json,
                )
            }
            Some(_) => return Err(err("Paimon evolution belongs to a different declaration")),
            // A budget failure does not prove absence of an evolution.
            None if selected.exhausted => return Ok(None),
            None => (
                created,
                0,
                declaration.fingerprint,
                declaration.schema_sha256,
                body,
            ),
        };
    Ok(Some(ManagedPaimonSchemaRead {
        schema_revision,
        declaration,
        declaration_sha256,
        reference_revision,
        schema_id,
        fingerprint,
        schema_sha256,
        schema_json,
        authorization_revision,
    }))
}

#[cfg(test)]
mod tests;
