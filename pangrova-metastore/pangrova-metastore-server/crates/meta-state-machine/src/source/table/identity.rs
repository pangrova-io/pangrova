// SPDX-License-Identifier: Apache-2.0
//! Resolve the selected catalog, ACL, stable table identity and root from one view.
use crate::source::*;
use meta_protocol::{
    managed::iceberg::{IcebergIdentity, ManagedTableTarget},
    source::acl::TableIdentity,
};

pub(in crate::source) struct VerifiedTableRoot {
    pub catalog_revision: u64,
    pub root_sha256: [u8; 32],
    pub lance: Option<Box<published::SourceIdentity>>,
    pub paimon: Option<Box<meta_protocol::managed::iceberg::ManagedPaimonSchemaRead>>,
}

pub(in crate::source) fn binding(
    selected: &mut Selected<'_, '_>,
    target: &ManagedTableTarget,
    principal: &str,
    mutation: bool,
) -> io::Result<Option<VerifiedTableRoot>> {
    let Some(owned) = load_acl(selected, &target.tenant, principal)? else {
        return Ok(None);
    };
    binding_with_acl(selected, target, principal, mutation, &owned)
}

pub(in crate::source) fn binding_with_acl(
    selected: &mut Selected<'_, '_>,
    target: &ManagedTableTarget,
    principal: &str,
    mutation: bool,
    owned: &OwnedAcl,
) -> io::Result<Option<VerifiedTableRoot>> {
    let name = TableIdentity {
        tenant: target.tenant.clone(),
        catalog: target.catalog.clone(),
        schema: target.schema.clone(),
        table: target.table.clone(),
    };
    let row = lookup(
        selected,
        &name,
        &target.catalog_incarnation,
        principal,
        mutation,
        owned,
    )?;
    Ok(row.and_then(|(uuid, table)| (uuid == target.table_uuid).then_some(table)))
}

pub(in crate::source) fn resolve(
    selected: &mut Selected<'_, '_>,
    name: &TableIdentity,
    incarnation: &str,
    principal: &str,
) -> io::Result<Option<([u8; 16], VerifiedTableRoot)>> {
    let Some(owned) = load_acl(selected, &name.tenant, principal)? else {
        return Ok(None);
    };
    lookup(selected, name, incarnation, principal, false, &owned)
}

fn lookup(
    selected: &mut Selected<'_, '_>,
    name: &TableIdentity,
    incarnation: &str,
    principal: &str,
    mutation: bool,
    owned: &OwnedAcl,
) -> io::Result<Option<([u8; 16], VerifiedTableRoot)>> {
    let refs = owned.refs();
    let Ok(acl) = owned.view(&refs).scope_privileges(principal, &name.tenant) else {
        return Ok(None);
    };
    // A name-only grant cannot follow an old object to a newly created table.
    let allows = |privilege| {
        acl.require(&name.catalog, Some(&name.schema), None, privilege)
            .is_ok()
    };
    if !allows("SELECT") || mutation && !allows("ALTER") {
        return Ok(None);
    }
    let g = selected.generation;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &name.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if catalog.incarnation != incarnation || catalog.name != name.catalog {
        return Ok(None);
    }
    let catalog_revision = catalog.revision;
    let (uuid, root_sha256, lance) = match catalog.provider.as_str() {
        "iceberg" if iceberg::serving(&catalog, &name.tenant) => {
            let Some(table) = iceberg::identity::resolve(
                selected,
                &name.tenant,
                &name.catalog,
                incarnation,
                catalog_revision,
                &name.schema,
                &name.table,
                None,
            )?
            else {
                return Ok(None);
            };
            let IcebergIdentity::Retained { root_sha256, .. } = table.retained().map_err(err)?
            else {
                return Err(err("missing retained Iceberg root"));
            };
            (table.table_uuid, root_sha256, None)
        }
        "lance" => {
            let key = published::source_head_identity_key(g, name, incarnation).map_err(err)?;
            let (source, renamed) = match selected.source(key)? {
                Some(SourceCell::Head(head)) if !selected.pending_event(&head)? => (head.source, false),
                Some(SourceCell::EventHead(head)) => (head.source, false),
                Some(SourceCell::LanceDeclaration(_)) => {
                    let Some(bound) = crate::source::apply::lance_namespace::binding::select(selected, name, incarnation)?
                        else { return Ok(None) };
                    (bound.current.head.source, true)
                }
                _ => return Ok(None),
            };
            if !renamed && source.table != *name
                || source.deployment_incarnation != incarnation
                || catalog
                    .require_lance_source(
                        name,
                        incarnation,
                        source.deployment_revision,
                        &source.dataset_uri,
                    )
                    .is_err()
            {
                return Ok(None);
            }
            (
                source.table_uuid().map_err(err)?,
                source.table_root_sha256().map_err(err)?,
                Some(Box::new(source)),
            )
        }
        // Native physical name custody alone does not prove a qualified Paimon head.
        _ => return Ok(None),
    };
    Ok((!selected.exhausted).then_some((
        uuid,
        VerifiedTableRoot {
            catalog_revision,
            root_sha256,
            lance,
            paimon: None,
        },
    )))
}
