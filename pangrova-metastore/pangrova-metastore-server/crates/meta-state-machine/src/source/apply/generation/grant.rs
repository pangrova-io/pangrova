// SPDX-License-Identifier: Apache-2.0
//! Bind untransformed generation inputs to the signed catalog version and
//! physical table identity used for the Worker assignment.
use super::*;
use meta_protocol::source::generation::lease::Grant;

pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
    now: InstantValue,
) -> io::Result<Option<Grant>> {
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let Some(owned) = load_acl(selected, &input.tenant, &input.principal)? else {
        return Ok(None);
    };
    let mut hashes = Vec::new();
    for read in input
        .permissions
        .iter()
        .filter(|permission| permission.privilege == "SELECT")
    {
        let key = catalog::catalog_current_key(selected.generation, &read.catalog).map_err(err)?;
        let Some(CatalogCell::Current(c)) = selected.catalog(key)? else {
            return Ok(None);
        };
        if !iceberg::serving(&c, &input.tenant) {
            let Some(proof) = super::super::lance_declaration::dataset_export_grant(selected,input,read,&c,revision,now)? else { return Ok(None); };
            hashes.push(proof);
            continue;
        }
        let Some(table) = iceberg::identity::resolve(
            selected,
            &input.tenant,
            &read.catalog,
            &c.incarnation,
            c.revision,
            &read.schema,
            &read.table,
            None,
        )?
        else {
            return Ok(None);
        };
        let Some(policy) =
            selected.table_read_policy(&table, &owned, &input.principal, revision)?
        else {
            return Ok(None);
        };
        // Until transformed reads can present their signed expression transcript,
        // no predicate or masked column is admitted to a raw page.
        if policy.row_filter.is_some()
            || table.column_tags.requires_mask()
            || policy.columns.is_empty()
            || policy
                .columns
                .iter()
                .any(|column| !column.readable || column.mask.is_some())
        {
            return Ok(None);
        }
        hashes.push(meta_common::digest::sha256(
            &AclCell::IcebergRead(Box::new(policy))
                .encode(1)
                .map_err(err)?,
        ));
    }
    if hashes.is_empty() || selected.exhausted {
        return Ok(None);
    }
    Ok(Some(Grant {
        revision,
        roles: owned.direct_roles.roles,
        inputs: hashes,
    }))
}
