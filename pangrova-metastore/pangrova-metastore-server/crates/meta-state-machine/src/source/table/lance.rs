// SPDX-License-Identifier: Apache-2.0
//! Native Lance schemas are implicit. Enumerate only the selected tenant and
//! deployment, using the same current heads that resolve individual names.
use super::super::{err, Selected};
use meta_protocol::{
    managed::iceberg::{VisibleNames, MAX_LIST_RECORDS},
    source::{
        acl::ScopePrivileges,
        catalog::{CatalogDescriptor, CatalogState, CatalogType, DeploymentUse},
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
        || catalog.provider != "lance"
        || catalog.state != CatalogState::Active
        || catalog.deployment_use != DeploymentUse::Serving
        || catalog
            .storage
            .as_ref()
            .is_none_or(|contract| contract.provider != "lance")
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
    let mut ids = BTreeSet::new();
    let complete = selected.table_range::<SourceCell>(&prefix, MAX_LIST_RECORDS, |_, page| {
        for (_, cell) in page.rows {
            let SourceCell::Head(head) = cell else {
                return Err(err("unexpected native head in Lance namespace"));
            };
            let source = &head.source;
            let name = &source.table;
            if name.tenant != tenant
                || name.catalog != catalog.name
                || source.deployment_incarnation != catalog.incarnation
                || schema.is_some_and(|expected| expected != name.schema)
                || !ids.insert(source.table_uuid().map_err(err)?)
            {
                return Err(err("misbound Lance source or duplicate stable identity"));
            }
            catalog
                .require_lance_source(
                    name,
                    &catalog.incarnation,
                    source.deployment_revision,
                    &source.dataset_uri,
                )
                .map_err(err)?;
            if name.schema == VisibleNames::RESERVED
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
        return Err(err("incomplete Lance namespace projection"));
    }
    if schema.is_some() && names.is_empty() {
        // A missing implicit namespace and an inaccessible one are indistinguishable.
        return Ok(false);
    }
    projection.names = names.into_iter().collect();
    Ok(true)
}
