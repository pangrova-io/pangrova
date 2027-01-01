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
    with_candidate(selected, input, now, None)
}

pub(in crate::source) struct Candidate<'a> {
    pub request: &'a meta_protocol::source::generation::dataset::LanceInput,
    pub response: Option<Vec<u8>>,
}

pub(super) fn with_candidate(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
    now: InstantValue,
    mut candidate: Option<&mut Candidate<'_>>,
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
    let mut dataset = None;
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
            use super::super::training::generated;
            if dataset.is_none() {
                let Some((_, row)) = generated::owned_export(selected, input)? else { return Ok(None) };
                if row.control.stage != 2 || row.expires <= now
                    || !generated::selects_originals(&row, &input.artifact, &input.permissions)
                    || !generated::reader_authorized(selected, &row, now)?
                {
                    return Ok(None);
                }
                dataset = Some(row);
            }
            let Some(row) = dataset.as_ref() else { return Ok(None) };
            let attested = candidate.as_deref_mut().filter(|v| v.request.source == format!("{}.{}.{}", read.catalog, read.schema, read.table));
            let Some(proof) = super::super::lance_declaration::dataset_export_grant(
                selected,input,read,&c,revision,now,row,attested,
            )? else { return Ok(None); };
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
    if hashes.is_empty() || selected.exhausted || candidate.is_some_and(|v| v.response.is_none()) {
        return Ok(None);
    }
    Ok(Some(Grant {
        revision,
        roles: owned.direct_roles.roles,
        inputs: hashes,
    }))
}
