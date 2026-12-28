//! Semantic metadata and its authorization are selected from the same applied view.
use super::*;
#[cfg(test)]
mod tests;
use meta_protocol::{
    command::InstantValue,
    source::{
        semantic::{
            semantic_schema_prefix, SemanticPurpose, SemanticQuery, SemanticRead, SemanticResult,
            SemanticStatus, SemanticValidation, SemanticViewId,
        },
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub(in crate::source) fn visible_catalog(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    name: &str,
) -> io::Result<bool> {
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

pub(in crate::source) fn readable_sources(
    selected: &mut Selected<'_, '_>,
    acl: &meta_protocol::source::acl::ScopePrivileges<'_>,
    id: &SemanticViewId,
    sources: &[meta_protocol::source::acl::TableIdentity],
) -> io::Result<bool> {
    // Sources are canonical and sorted by catalog, schema, table. Validate each additional
    // catalog once while retaining a separate exact table privilege check for every source.
    let tenant = id.tenant.as_str();
    let mut catalog = id.catalog.as_str();
    for table in sources {
        if table.tenant != tenant
            || acl
                .require(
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
    use meta_protocol::source::semantic::{semantic_digest_key, SemanticCell};
    let mut statuses: Vec<SemanticStatus> = Vec::new();
    let mut publication = None;
    let complete = selected.table_range::<SemanticCell>(&prefix, limit, |selected, page| {
        let mut versions = Vec::with_capacity(page.rows.len());
        let mut keys = Vec::with_capacity(page.rows.len());
        for (at, cell) in page.rows {
            let SemanticCell::Version(version) = cell else {
                return Err(err("expected a Semantic View version in the ordered scan"));
            };
            keys.push(
                semantic_digest_key(selected.generation, &version.id, &version.definition_sha256)
                    .map_err(err)?,
            );
            versions.push((at, version));
        }
        let Some(indexes) = selected.table_batch::<SemanticCell>(keys)? else {
            return Ok(());
        };
        for ((at, version), index) in versions.into_iter().zip(indexes) {
            let Some((revision, SemanticCell::Digest(digest))) = index.as_deref() else {
                return Err(err("Semantic View scan lost a digest index"));
            };
            if at != *revision {
                return Err(err("Semantic View scan found a torn digest index"));
            }
            digest.require_version(&version).map_err(err)?;
            if statuses
                .last()
                .is_none_or(|previous| previous.view != version.id.view)
            {
                publication = selected.semantic_publication(&version.id)?;
                if selected.exhausted {
                    return Ok(());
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
        Ok(())
    })?;
    Ok(if complete {
        SemanticResult::Statuses(statuses)
    } else {
        SemanticResult::TooMany
    })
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
    let Ok(acl) = owned.view(&refs).scope_privileges(principal, tenant) else {
        return Ok(None);
    };
    let permitted = |table: Option<&str>, privilege: &str| {
        acl.require(catalog, Some(schema), table, privilege).is_ok()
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
                if !readable_sources(&mut selected, &acl, &candidate.id, &candidate.sources)? {
                    return Ok(None);
                }
            }
            SemanticResult::Version(value)
        }
        SemanticQuery::Publication { view } => {
            let value = selected.semantic_publication_record(&id(view))?;
            if let Some((_, candidate)) = &value {
                if !readable_sources(&mut selected, &acl, &candidate.id, &candidate.sources)? {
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
