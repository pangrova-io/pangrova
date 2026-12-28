//! Semantic metadata and its authorization are selected from the same applied view.
use super::*;
#[cfg(test)]
mod tests;
use meta_protocol::{
    command::InstantValue,
    source::{
        semantic::{
            semantic_schema_prefix, SemanticPurpose, SemanticQuery, SemanticRead, SemanticResult,
            SemanticStatus, SemanticValidation, SemanticVersion, SemanticViewId,
        },
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

fn visible_catalog(selected: &mut Selected<'_, '_>, tenant: &str, name: &str) -> io::Result<bool> {
    let Some(descriptor) = checked_acl_catalog(selected, Some(name))? else {
        return Ok(false);
    };
    Ok(descriptor.name == name
        && descriptor.deployment_use == catalog::DeploymentUse::Serving
        && descriptor.state == catalog::CatalogState::Active
        && (descriptor.allowed_tenants.is_empty()
            || descriptor
                .allowed_tenants
                .iter()
                .any(|allowed| allowed == tenant)))
}

fn readable_sources(
    selected: &mut Selected<'_, '_>,
    acl: &CurrentAcl<'_>,
    principal: &str,
    version: &SemanticVersion,
) -> io::Result<bool> {
    // Sources are canonical and sorted by catalog, schema, table. Validate each additional
    // catalog once while retaining a separate exact table privilege check for every source.
    let tenant = version.id.tenant.as_str();
    let mut catalog = version.id.catalog.as_str();
    for table in &version.sources {
        if table.tenant != tenant
            || acl
                .require_scope_privilege(
                    principal,
                    tenant,
                    &table.catalog,
                    Some(&table.schema),
                    Some(&table.table),
                    "SELECT",
                )
                .is_err()
        {
            return Ok(false);
        }
        if table.catalog != catalog {
            if !visible_catalog(selected, tenant, &table.catalog)? {
                return Ok(false);
            }
            catalog = &table.catalog;
        }
    }
    Ok(!selected.exhausted)
}

fn statuses(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    catalog: &str,
    schema: &str,
    limit: usize,
) -> io::Result<SemanticResult> {
    let prefix =
        semantic_schema_prefix(selected.generation, tenant, catalog, schema).map_err(err)?;
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut statuses: Vec<SemanticStatus> = Vec::new();
    let mut publication = None;
    loop {
        let count = SOURCE_PAGE_RECORDS.min(limit - statuses.len());
        let page = cursor.next_page(count, SOURCE_PAGE_BYTES).map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("Semantic View scan made no progress"));
        }
        for row in page.records {
            if !row.key.starts_with(&prefix) {
                return Err(err("Semantic View scan crossed its schema"));
            }
            let key = (Family::State, row.key.clone());
            if (!selected.raw.contains_key(&key) && !selected.has_record_capacity())
                || selected.cache_preimage(key, Some(row.value))?.is_none()
            {
                return Ok(SemanticResult::TooMany);
            }
            let Some((_, version)) = selected.semantic_version_at_key(row.key)? else {
                if selected.exhausted {
                    return Ok(SemanticResult::TooMany);
                }
                return Err(err("Semantic View version lost from pinned scan"));
            };
            if statuses
                .last()
                .is_none_or(|previous| previous.view != version.id.view)
            {
                publication = selected.semantic_publication(&version.id)?;
                if selected.exhausted {
                    return Ok(SemanticResult::TooMany);
                }
            }
            statuses.push(SemanticStatus {
                view: version.id.view,
                version: version.version,
                owner_principal: version.owner.principal,
                validated: version.validation == SemanticValidation::Validated,
                created_at: version.created_at,
                active_version: publication.as_ref().map(|p| p.active_version),
                publication_epoch: publication.as_ref().map_or(0, |p| p.epoch),
            });
        }
        if !page.has_more {
            return Ok(SemanticResult::Statuses(statuses));
        }
        if statuses.len() == limit {
            return Ok(SemanticResult::TooMany);
        }
    }
}

/// A missing version or publication is returned only after current target authorization.
/// A denied or exhausted point selection is never a successful negative observation.
pub fn read_semantic_view(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    tenant: &str,
    principal: &str,
    catalog: &str,
    schema: &str,
    expected_authorization_revision: u64,
    query: &SemanticQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<SemanticRead>> {
    if query.validate(tenant, catalog, schema).is_err()
        || principal.trim().is_empty()
        || expected_authorization_revision == 0
    {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(None);
    };
    let Some(AclCell::AuthorizationRevision(authorization_revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    if expected_authorization_revision != authorization_revision {
        return Ok(None);
    }
    let Some(owned) = load_acl(&mut selected, tenant, principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    let permitted = |table: Option<&str>, privilege: &str| {
        acl.require_scope_privilege(principal, tenant, catalog, Some(schema), table, privilege)
            .is_ok()
    };
    let allowed = match query {
        SemanticQuery::Version {
            view,
            purpose: SemanticPurpose::Create,
            ..
        } => permitted(Some(view), "CREATE_TABLE"),
        SemanticQuery::Version {
            view,
            purpose: SemanticPurpose::Publish,
            ..
        }
        | SemanticQuery::Publication { view } => permitted(Some(view), "ALTER"),
        SemanticQuery::Statuses { .. } => {
            permitted(None, "SELECT") && permitted(None, "SHOW_TABLES")
        }
    };
    if !allowed || !visible_catalog(&mut selected, tenant, catalog)? {
        return Ok(None);
    }
    let id = |name: &str| SemanticViewId {
        tenant: tenant.to_owned(),
        catalog: catalog.to_owned(),
        schema: schema.to_owned(),
        view: name.to_owned(),
    };
    let result = match query {
        SemanticQuery::Version { view, version, .. } => {
            let value = selected.semantic_version(&id(view), *version)?;
            if let Some(candidate) = &value {
                if !readable_sources(&mut selected, &acl, principal, candidate)? {
                    return Ok(None);
                }
            }
            SemanticResult::Version(value)
        }
        SemanticQuery::Publication { view } => {
            let value = selected.semantic_publication_record(&id(view))?;
            if let Some((_, candidate)) = &value {
                if !readable_sources(&mut selected, &acl, principal, candidate)? {
                    return Ok(None);
                }
            }
            SemanticResult::Publication(value.map(|(head, _)| head))
        }
        SemanticQuery::Statuses { limit } => {
            statuses(&mut selected, tenant, catalog, schema, *limit as usize)?
        }
    };
    if selected.exhausted && result != SemanticResult::TooMany {
        return Ok(None);
    }
    Ok(Some(SemanticRead {
        authorization_revision,
        valid_through,
        result,
    }))
}
