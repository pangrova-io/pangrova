// SPDX-License-Identifier: Apache-2.0
//! Explicit Lance namespaces and implicit table bindings share a single authorized cut.
//! Only declaration names are visible here, never a Paimon SDK snapshot.
use super::super::{err, Selected};
use meta_protocol::{
    managed::{
        format::{ManagedFormat, ManagedNativeAuthority},
        iceberg::{VisibleNames, MAX_LIST_RECORDS},
    },
    source::{
        acl::ScopePrivileges,
        catalog::{CatalogDescriptor, CatalogState, CatalogType, DeploymentUse},
        lance::namespace::Name,
        publication::{source_head_prefix, SourceCell},
    },
};
use std::{collections::BTreeSet, io};

pub(in crate::source) fn visible_names(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    tenant: &str,
    acl: &ScopePrivileges<'_>,
    projection: &mut VisibleNames,
) -> io::Result<bool> {
    let schema = projection.namespace.as_deref();
    let permitted = |namespace: Option<&str>, privilege: &str| {
        acl.require(&catalog.name, namespace, None, privilege)
            .is_ok()
    };
    if catalog.catalog_type != CatalogType::Connector
        || !matches!(catalog.provider.as_str(), "lance" | "paimon")
        || catalog.provider == "paimon"
            && !matches!(
                catalog.native_format_owner,
                Some(ManagedNativeAuthority::InternalMetaManaged { .. })
            )
        || catalog.state != CatalogState::Active
        || catalog.deployment_use != DeploymentUse::Serving
        || catalog
            .storage
            .as_ref()
            .is_none_or(|contract| contract.provider != catalog.provider)
        || !catalog.allowed_tenants.is_empty()
            && !catalog.allowed_tenants.iter().any(|name| name == tenant)
        || schema == Some(VisibleNames::RESERVED)
        || !permitted(
            schema,
            if schema.is_some() {
                "SHOW_TABLES"
            } else {
                "SHOW_SCHEMAS"
            },
        )
    {
        return Ok(false);
    }
    let prefix = source_head_prefix(
        selected.generation,
        tenant,
        &catalog.name,
        &catalog.incarnation,
        schema,
    )
    .map_err(err)?;
    let mut names = BTreeSet::new();
    let mut dropped = BTreeSet::new();
    let mut visible_empty = false;
    if catalog.provider == "lance" {
        if let Some(schema) = schema {
            let name = Name {
                tenant: tenant.into(),
                catalog: catalog.name.clone(),
                incarnation: catalog.incarnation.clone(),
                schema: schema.into(),
            };
            if let Some(row) = crate::source::apply::lance_namespace::read(selected, &name)? {
                if !row.live {
                    return Ok(false);
                }
                visible_empty = permitted(Some(schema), "SELECT");
            }
        } else {
            let parents = Name::prefix(
                selected.generation,
                tenant,
                &catalog.name,
                &catalog.incarnation,
            )
            .map_err(err)?;
            if !selected.table_range::<SourceCell>(&parents, MAX_LIST_RECORDS, |_, page| {
                for (revision, cell) in page.rows {
                    let SourceCell::LanceNamespace(row) = cell else {
                        return Err(err("unexpected Lance namespace record"));
                    };
                    let name = row.name;
                    if name.tenant != tenant
                        || name.catalog != catalog.name
                        || name.incarnation != catalog.incarnation
                        || row.generation != revision
                    {
                        return Err(err("misbound Lance namespace"));
                    }
                    if !row.live {
                        dropped.insert(name.schema);
                    } else if permitted(Some(&name.schema), "SELECT")
                        && permitted(Some(&name.schema), "SHOW_SCHEMAS")
                    {
                        names.insert(name.schema);
                    }
                }
                Ok(())
            })? {
                return Err(err("incomplete Lance namespace projection"));
            }
        }
    }
    let mut ids = BTreeSet::new();
    let complete =
        selected.table_range::<SourceCell>(&prefix, MAX_LIST_RECORDS, |selected, page| {
            for (revision, cell) in page.rows {
                let (name, uuid) = match (catalog.provider.as_str(), &cell) {
                    ("lance", SourceCell::Head(head)) if selected.pending_event(head)? => continue,
                    ("lance", SourceCell::Head(_) | SourceCell::EventHead(_)) => {
                        let source = cell
                            .lance_identity()
                            .ok_or_else(|| err("unexpected Lance head"))?;
                        catalog
                            .require_lance_source(
                                &source.table,
                                &source.deployment_incarnation,
                                source.deployment_revision,
                                &source.dataset_uri,
                            )
                            .map_err(err)?;
                        (&source.table, source.table_uuid().map_err(err)?)
                    }
                    ("lance", SourceCell::LanceDeclaration(slot)) => {
                        let meta_protocol::source::lance::Slot::Name(name) = slot.as_ref() else {
                            return Err(err("unexpected Lance name in catalog"));
                        };
                        let bound = crate::source::apply::lance_namespace::binding::bound(selected, name, revision)?;
                        catalog.require_lance_source(&name.table, &name.incarnation,
                            bound.head.source.deployment_revision, &bound.head.source.dataset_uri).map_err(err)?;
                        (&name.table, name.uuid)
                    }
                    ("lance", SourceCell::External(cell)) => {
                        let meta_protocol::source::external::Cell::Binding(target, id) =
                            cell.as_ref()
                        else {
                            return Err(err("unexpected external record in name index"));
                        };
                        let original =
                            crate::source::external::bound(selected, id, target, revision)?;
                        catalog
                            .require_lance_source(
                                &target.table,
                                &target.incarnation,
                                target.revision,
                                &original.snapshot.dataset_uri,
                            )
                            .map_err(err)?;
                        (&target.table, *id)
                    }
                    ("paimon", SourceCell::Paimon(value)) => {
                        let Some((declaration, current)) =
                            super::declaration::bound_name(selected, revision, value)? else {
                            return Err(err("incomplete Paimon name binding"));
                        };
                        declaration
                            .identity()
                            .require_catalog_projection(ManagedFormat::Paimon, catalog)
                            .map_err(err)?;
                        (current, declaration.uuid)
                    }
                    _ => return Err(err("unexpected declaration in catalog namespace")),
                };
                if name.tenant != tenant
                    || schema.is_some_and(|expected| expected != name.schema)
                    || !ids.insert(uuid)
                {
                    return Err(err("misbound table name or duplicate stable identity"));
                }
                if dropped.contains(&name.schema)
                    || name.schema == VisibleNames::RESERVED
                    || VisibleNames::reserved_table(&name.table)
                    || !permitted(Some(&name.schema), "SELECT")
                {
                    continue;
                }
                if schema.is_some() {
                    names.insert(name.table.clone());
                } else if permitted(Some(&name.schema), "SHOW_SCHEMAS") {
                    names.insert(name.schema.clone());
                }
            }
            Ok(())
        })?;
    if !complete {
        return Err(err("incomplete namespace projection"));
    }
    if names.len() > MAX_LIST_RECORDS {
        return Err(err("too many visible names"));
    }
    if schema.is_some() && names.is_empty() && !visible_empty {
        // A missing implicit namespace and an inaccessible one are indistinguishable.
        return Ok(false);
    }
    projection.names = names.into_iter().collect();
    Ok(true)
}
