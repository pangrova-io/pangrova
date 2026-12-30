// SPDX-License-Identifier: Apache-2.0
//! Validate original approvals on the same apply/read view as the target version.
use super::*;

pub(super) fn transition(a: &Control, b: &Control) -> bool {
    match (&a.publication, &b.publication) {
        (None, None) => true,
        (Some(_), None) => false,
        (None, Some(next)) => {
            a.stage == 0 && b.stage == 1 && next.approved.is_empty() && next.withdrawn.is_empty()
        }
        (Some(prior), Some(next)) => {
            prior == next || a.stage == 1 && b.stage == 1 && a.records != b.records
                && a.reads == b.reads && next.extends(prior)
        }
    }
}

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    acl: &CurrentAcl<'_>,
    now: InstantValue,
    publishing: bool,
) -> io::Result<bool> {
    let Some(release) = &row.control.publication else {
        return Ok(true);
    };
    let Ok(grants) = acl.scope_privileges(&row.principal, &row.id.tenant) else {
        return Ok(false);
    };
    let mut edge = release.inputs.first().cloned();
    let mut seen = vec![row.id.clone()];
    while let Some(input) = edge {
        if seen.len() > 16 || seen.contains(&input.key) || input.key.tenant != row.id.tenant {
            return Ok(false);
        }
        let Some((_, original)) = lookup(selected, &input.key)? else {
            return Ok(false);
        };
        let Some(parent) = original.control.publication.as_ref() else {
            return Ok(false);
        };
        if original.control.stage != 1
            || original.expires <= now
            || original.expires < row.expires
            || original.holds.iter().any(|hold| hold.phase != 3)
            || !parent.authorizes(&input)
            || !allowed(&original, &grants)
            || !sources(selected, &original, acl, &grants)?
            || grants.require(&input.key.catalog, Some(&input.key.schema), Some(&input.key.dataset), "ALTER").is_err()
            || !stages_authorized(selected, &original, acl, &row.principal)?
        {
            return Ok(false);
        }
        seen.push(input.key);
        edge = parent.inputs.first().cloned();
    }
    // A correction can supersede a withdrawn release. It cannot obtain bytes from it.
    if let Some(prior) = release.inputs.get(1) {
        if prior.key.tenant != row.id.tenant
            || prior.key.catalog != row.id.catalog
            || prior.key.schema != row.id.schema
            || prior.key.dataset != row.id.dataset
            || prior.key.version >= row.id.version
        {
            return Ok(false);
        }
        if publishing {
            let Some((_, audit)) = lookup(selected, &prior.key)? else {
                return Ok(false);
            };
            if audit.control.stage != 1 || audit.expires <= now
                || !audit.control.publication.as_ref().is_some_and(|p| p.authorizes(prior))
                || !allowed(&audit, &grants)
                || !stages_authorized(selected, &audit, acl, &row.principal)?
            {
                return Ok(false);
            }
        }
    }
    Ok(!selected.exhausted)
}

pub(super) fn available(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    now: InstantValue,
) -> io::Result<bool> {
    if row.control.publication.is_none() || row.control.stage != 1 || row.expires <= now {
        return Ok(false);
    }
    let Some(owner) = load_acl(selected, &row.id.tenant, &row.principal)? else {
        return Ok(false);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    if !media_authorized(selected, row, &acl)? {
        return Ok(false);
    }
    authorized(selected, row, &acl, now, false)
}

/// Version rows remain immutable after a later append. Check the Dataset's exact hold
/// under the present catalog identity and table-scoped access policy at every cut.
pub(super) fn sources(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    acl: &CurrentAcl<'_>,
    grants: &meta_protocol::source::acl::ScopePrivileges<'_>,
) -> io::Result<bool> {
    use meta_protocol::managed::iceberg::PaimonSchemaPurpose;
    use meta_protocol::source::catalog::{catalog_current_key, CatalogCell};

    for hold in &row.holds {
        let Some(original) = &hold.paimon else { continue };
        let mut parts = hold.source.split('.');
        let (Some(name), Some(schema), Some(table), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Ok(false);
        };
        let key = catalog_current_key(selected.generation, name).map_err(err)?;
        let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
            return Ok(false);
        };
        let Some(qualified) = crate::source::table::declaration::authorized(
            selected,
            &catalog,
            &row.id.tenant,
            grants,
            schema,
            table,
            acl.direct_roles,
            PaimonSchemaPurpose::Dataset(original.snapshot),
        )? else {
            return Ok(false);
        };
        let Some(page) = qualified.publication else {
            return Ok(false);
        };
        if !qualified.raw_read || qualified.declaration.uuid != original.table
            || page.snapshot != original.snapshot
            || page.reference.0 != original.reference
            || page.fingerprint != original.fingerprint
        {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}
