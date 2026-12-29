// SPDX-License-Identifier: Apache-2.0
//! Authority for immutable, externally owned Lance inventories. A declaration
//! in the producer registry is intentionally insufficient to resolve a table.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::VisibleNames,
    source::{external::*, file::FileRegistryObservation as ResultPage},
};

impl table::LogicalRow for Header {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        let mut records = vec![SourceCell::External(Box::new(Cell::Header(self.clone())))];
        if self.active() {
            records.push(SourceCell::External(Box::new(Cell::Binding(
                self.original.target.clone(),
                self.original.id,
            ))));
        }
        records
    }
}
impl table::LogicalRow for Page {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![SourceCell::External(Box::new(Cell::Page(self.clone())))]
    }
}

fn permitted(
    selected: &mut Selected<'_, '_>,
    target: &Target,
    principal: &str,
    purpose: Purpose,
) -> io::Result<Option<catalog::CatalogDescriptor>> {
    let table = &target.table;
    if table.schema == VisibleNames::RESERVED || VisibleNames::reserved_table(&table.table) {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &table.tenant, principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(grants) = owned.view(&refs).scope_privileges(principal, &table.tenant) else {
        return Ok(None);
    };
    // A grant on an old table name must not follow a new registration.
    if ["SELECT", purpose.privilege()].iter().any(|privilege| {
        grants
            .require(&table.catalog, Some(&table.schema), None, privilege)
            .is_err()
    }) {
        return Ok(None);
    }
    let Some(CatalogCell::Current(c)) = selected
        .catalog(catalog::catalog_current_key(selected.generation, &table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if c.incarnation != target.incarnation
        || c.revision != target.revision
        || c.provider != "lance"
        || c.catalog_type != catalog::CatalogType::Connector
        || c.state != catalog::CatalogState::Active
        || c.deployment_use != catalog::DeploymentUse::Serving
        || c.storage.as_ref().is_none_or(|s| s.provider != "lance")
        || !c.allowed_tenants.is_empty() && !c.allowed_tenants.contains(&table.tenant)
    {
        return Ok(None);
    }
    Ok(Some(c))
}
pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let query = intent.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    let t = &intent.original.target;
    if subject.query_operation_id != query
        || subject.tenant != t.table.tenant
        || subject.principal != intent.principal
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(auth) = statement::authorize(
        selected,
        &intent.owner,
        intent.acceptance_sha256,
        subject,
        intent.authorization_revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let purpose = if intent.page.is_some() {
        Purpose::Register
    } else {
        Purpose::Unregister
    };
    let Some(catalog) = permitted(selected, t, &intent.principal, purpose)? else {
        return Ok(None);
    };
    Ok((!selected.exhausted
        && catalog
            .require_lance_source(
                &t.table,
                &t.incarnation,
                t.revision,
                &intent.original.snapshot.dataset_uri,
            )
            .is_ok())
    .then_some(auth))
}

pub(super) fn header(
    selected: &mut Selected<'_, '_>,
    id: &Id,
) -> io::Result<Option<(u64, Header)>> {
    let key = record_key(selected.generation, id, None).map_err(err)?;
    let Some((rev, value)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    if let SourceCell::External(cell) = value {
        if let Cell::Header(h) = *cell {
            return Ok(Some((rev, h)));
        }
    }
    Err(err("wrong external primary"))
}
pub(super) fn bound(
    selected: &mut Selected<'_, '_>,
    id: &Id,
    target: &Target,
    revision: u64,
) -> io::Result<Original> {
    let Some((version, h)) = header(selected, id)? else {
        return Err(err("missing external registration"));
    };
    if version != revision || !h.active() || &h.original.target != target {
        return Err(err("stale external binding"));
    }
    Ok(h.original)
}
fn page(selected: &mut Selected<'_, '_>, id: &Id, ordinal: u16, revision: u64) -> io::Result<Page> {
    let key = record_key(selected.generation, id, Some(ordinal)).map_err(err)?;
    if let Some((cut, SourceCell::External(cell))) = selected.table_cell::<SourceCell>(key)? {
        if let Cell::Page(v) = *cell {
            if cut <= revision {
                return Ok(v);
            }
        }
    }
    Err(err("missing or future external registration page"))
}
/// One applied view must still contain the signed publication and current grants.
pub(super) fn authorized_task(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
    approval: &TaskSelection,
) -> io::Result<bool> {
    let Some((_, current)) = header(selected, &approval.id)? else {
        return Ok(false);
    };
    if !current.active()
        || current.original.target.table.tenant != tenant
        || !current.original.snapshot.dataset_uri.starts_with("oss://")
        || current.original.digest().map_err(err)? != approval.original_sha256
    {
        return Ok(false);
    }
    let query = Query {
        target: current.original.target,
        purpose: Purpose::Select,
        authorization_revision: approval.authorization_revision,
        principal: principal.into(),
        id: Some(approval.id),
        page: 0,
    };
    Ok(matches!(
        read(selected, &query)?,
        Some(ResultPage::ExternalRegistration(Some(_)))
    ) && !selected.exhausted)
}

pub(super) fn read(
    selected: &mut Selected<'_, '_>,
    request: &Query,
) -> io::Result<Option<ResultPage>> {
    request.validate().map_err(err)?;
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(
            request.authorization_revision,
        ))
    {
        return Ok(None);
    }
    let t = &request.target;
    let Some(catalog) = permitted(selected, t, &request.principal, request.purpose.clone())? else {
        return Ok(None);
    };
    let key = t.binding(selected.generation).map_err(err)?;
    let Some((revision, SourceCell::External(cell))) = selected.table_cell::<SourceCell>(key)?
    else {
        return Ok((!selected.exhausted && request.id.is_none())
            .then_some(ResultPage::ExternalRegistration(None)));
    };
    let Cell::Binding(target, id) = *cell else {
        return Err(err("wrong external binding"));
    };
    if &target != t || request.id.is_some_and(|v| v != id) {
        return Ok(None);
    }
    let original = bound(selected, &id, t, revision)?;
    if request.purpose == Purpose::Select
        && !has_read_grant(selected, &request.principal, &original)?
    {
        return Ok(None);
    }
    if request.page >= original.count()
        || catalog
            .require_lance_source(
                &t.table,
                &t.incarnation,
                t.revision,
                &original.snapshot.dataset_uri,
            )
            .is_err()
    {
        return Ok(None);
    }
    let item = page(selected, &id, request.page, revision)?;
    let expected = if request.page == 0 {
        original.first
    } else {
        page(selected, &id, request.page - 1, revision)?.next
    };
    item.require(&original, expected).map_err(err)?;
    let observation = Observation {
        original: original.encode().map_err(err)?,
        revision,
        page: item,
    };
    Ok(Some(ResultPage::ExternalRegistration(Some(Box::new(
        observation,
    )))))
}

/// A role or schema grant permits discovery only. An explicit, whole-table
/// GRANT after registration selects the original physical declaration.
pub(super) fn has_read_grant(
    selected: &mut Selected<'_, '_>,
    principal: &str,
    original: &Original,
) -> io::Result<bool> {
    let table = &original.target.table;
    let Some(AclCell::DirectRoles(assigned)) =
        selected.acl(AclIdentity::DirectRoles(principal.to_owned()))?
    else {
        return Ok(false);
    };
    let expected = (original.id, original.digest().map_err(err)?);
    for role in assigned.roles {
        let Some(AclCell::Delegations(row)) =
            selected.acl(AclIdentity::Delegations(table.tenant.clone(), role))?
        else {
            continue;
        };
        if row.issued.iter().any(|g| {
            row.external_reads.get(&g.id) == Some(&expected)
                && g.catalog.as_ref() == Some(&table.catalog)
                && g.schema.as_ref() == Some(&table.schema)
                && g.table.as_ref() == Some(&table.table)
        }) {
            return Ok(!selected.exhausted);
        }
    }
    Ok(false)
}
