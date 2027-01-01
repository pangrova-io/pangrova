// SPDX-License-Identifier: Apache-2.0
//! Resolve the attested name and stable identity in the selected authority view.
use crate::source::*;
use meta_protocol::managed::iceberg::{table_uuid_key, IcebergIdentity, ManagedTableTarget};

use crate::source::table::identity::VerifiedTableRoot;

pub(in crate::source) fn verified_target(
    selected: &mut Selected<'_, '_>,
    t: &ManagedTableTarget,
    acl: &meta_protocol::source::acl::ScopePrivileges<'_>,
    mutation: bool,
) -> io::Result<Option<VerifiedTableRoot>> {
    // A grant on a name alone cannot survive same-name table replacement.
    let required = |privilege| iceberg::covers_tables(acl, &t.catalog, Some(&t.schema), privilege);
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
        lance: None,
        paimon: None,
        root_sha256,
    }))
}
