// SPDX-License-Identifier: Apache-2.0
//! Reopen only the exact unpublished target under its original authorization revision,
//! in the same view as the accepted SQL, Worker, participant and external-write window.
use super::*;
use crate::source::{load_acl, table::declaration};
use meta_protocol::{
    managed::iceberg::PaimonSchemaPurpose,
    source::{
        catalog::{catalog_current_key, CatalogCell},
        paimon::PaimonAppendTarget,
    },
};

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    target: &PaimonAppendTarget,
) -> io::Result<bool> {
    if target.output_sha256 == [0; 32] || target.authorization_sha256 == [0; 32] {
        return Ok(false);
    }
    let Some(owned) = load_acl(selected, &approval.tenant, &approval.principal)? else {
        return Ok(false);
    };
    let refs = owned.refs();
    let Ok(privileges) = owned
        .view(&refs)
        .scope_privileges(&approval.principal, &approval.tenant)
    else {
        return Ok(false);
    };
    let key = catalog_current_key(selected.generation, &target.catalog).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
        return Ok(false);
    };
    if catalog.name != target.catalog
        || catalog.incarnation != target.incarnation
        || catalog.revision != target.catalog_revision
    {
        return Ok(false);
    }
    let Some(row) = declaration::authorized(
        selected,
        &catalog,
        &approval.tenant,
        &privileges,
        &target.schema,
        &target.table,
        PaimonSchemaPurpose::Append,
    )?
    else {
        return Ok(false);
    };
    Ok(!selected.exhausted
        && target.authorization_revision == row.authorization_revision
        && target.uuid == row.declaration.uuid
        && target.declaration_sha256 == row.declaration_sha256
        && target.reference_revision == row.reference_revision
        && target.schema_id == row.schema_id
        && target.schema_sha256 == row.schema_sha256)
}
