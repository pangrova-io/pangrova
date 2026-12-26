//! Deterministic managed Iceberg namespace/table binding CAS. Native
//! metadata files, manifests, snapshots, statistics and data stay with the
//! SDK/object store; only the bounded current pointer and namespace bindings
//! are stored in Meta.
use super::{err, load_acl, prior, Change, Selected, SOURCE_PAGE_BYTES, SOURCE_PAGE_RECORDS};
use meta_protocol::managed::iceberg::{
    next_revision, require_property_budget, ManagedIcebergCatalogAction,
    ManagedIcebergCatalogIntent, ManagedIcebergCatalogOutcome, ManagedIcebergCatalogQuery,
    ManagedIcebergCatalogRead, ManagedIcebergNamespace, ManagedIcebergTable, MAX_LIST_RECORDS,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    managed::format::ManagedNativeAuthority,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::catalog::{CatalogCell, CatalogState, CatalogType, DeploymentUse},
    source::publication::SourceCell,
    state,
    storage::{CodecError, PersistedLogId},
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::collections::BTreeMap;
use std::io;

#[cfg(test)]
mod tests;

pub(super) enum PlanDecision {
    Conflict,
    Applied {
        changes: Vec<Change>,
        outcome: ManagedIcebergCatalogOutcome,
    },
}

fn decode_namespace(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    key: Vec<u8>,
) -> io::Result<Option<(Vec<u8>, ManagedIcebergNamespace)>> {
    let Some(raw) = selected.get(key.clone())? else {
        return Ok(None);
    };
    let (record_revision, cell) = SourceCell::decode(&raw).map_err(err)?;
    prior(record_revision, selected.previous)?;
    let SourceCell::ManagedIcebergNamespace(value) = cell else {
        return Err(err("managed Iceberg namespace key changed kind"));
    };
    if value.tenant != intent.tenant || value.catalog != intent.catalog {
        return Err(err(
            "managed Iceberg namespace identity differs from selected catalog",
        ));
    }
    if SourceCell::ManagedIcebergNamespace(Box::new((*value).clone()))
        .key(selected.generation)
        .map_err(err)?
        != key
    {
        return Err(err("managed Iceberg namespace key/body mismatch"));
    }
    Ok(Some((key, *value)))
}

fn decode_table(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    key: Vec<u8>,
) -> io::Result<Option<(Vec<u8>, ManagedIcebergTable)>> {
    let Some(raw) = selected.get(key.clone())? else {
        return Ok(None);
    };
    let (record_revision, cell) = SourceCell::decode(&raw).map_err(err)?;
    prior(record_revision, selected.previous)?;
    let SourceCell::ManagedIcebergTable(value) = cell else {
        return Err(err("managed Iceberg table key changed kind"));
    };
    if value.tenant != intent.tenant || value.catalog != intent.catalog {
        return Err(err(
            "managed Iceberg table identity differs from selected catalog",
        ));
    }
    if SourceCell::ManagedIcebergTable(Box::new((*value).clone()))
        .key(selected.generation)
        .map_err(err)?
        != key
    {
        return Err(err("managed Iceberg table key/body mismatch"));
    }
    Ok(Some((key, *value)))
}

fn properties_map(entries: &[(String, String)]) -> BTreeMap<String, String> {
    entries.iter().cloned().collect()
}

fn cell_change(
    _selected: &mut Selected<'_, '_>,
    generation: u64,
    revision: u64,
    cell: SourceCell,
) -> io::Result<Change> {
    let key = cell.key(generation).map_err(err)?;
    let raw = cell.encode(revision).map_err(err)?;
    Ok(Change::Put(key, raw))
}

fn prefix_has_records(selected: &Selected<'_, '_>, prefix: Vec<u8>) -> io::Result<bool> {
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut count = 0usize;
    loop {
        let page = cursor
            .next_page(SOURCE_PAGE_RECORDS, SOURCE_PAGE_BYTES)
            .map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("managed Iceberg prefix scan made no progress"));
        }
        for record in page.records {
            if !record.key.starts_with(&prefix) {
                return Err(err("managed Iceberg prefix scan left its key prefix"));
            }
            count += 1;
            if count > MAX_LIST_RECORDS {
                return Err(err(
                    "managed Iceberg namespace table roster exceeds its bound",
                ));
            }
            return Ok(true);
        }
        if !page.has_more {
            return Ok(false);
        }
    }
}

fn catalog_descriptor(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
) -> io::Result<Option<meta_protocol::source::catalog::CatalogDescriptor>> {
    let Some(CatalogCell::Current(descriptor)) = selected.catalog(
        meta_protocol::source::catalog::catalog_current_key(selected.generation, &intent.catalog)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let managed = matches!(
        descriptor.native_format_owner,
        Some(ManagedNativeAuthority::InternalMetaManaged { .. })
    );
    if descriptor.name != intent.catalog
        || descriptor.incarnation != intent.catalog_incarnation
        || descriptor.revision != intent.catalog_revision
        || descriptor.catalog_type != CatalogType::Connector
        || descriptor.provider != "iceberg"
        || descriptor.state != CatalogState::Active
        || descriptor.deployment_use != DeploymentUse::Serving
        || !descriptor.allowed_tenants.is_empty()
            && !descriptor.allowed_tenants.contains(&intent.tenant)
        || !managed
    {
        return Ok(None);
    }
    Ok(Some(descriptor))
}

fn clock_floor(selected: &Selected<'_, '_>, now: InstantValue) -> io::Result<bool> {
    let Some(raw) = selected
        .view
        .read(
            Family::State,
            &state::clock_key(selected.generation, SECURITY_SOURCE_PUBLICATION_SCOPE)
                .map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(false);
    };
    let (clock_revision, floor) = state::decode_clock(&raw).map_err(err)?;
    prior(clock_revision, selected.previous)?;
    Ok(now >= floor)
}

/// Validate the selected current Coordinator actor target, active tenant
/// membership, catalog projection and action-specific privilege. No state CAS
/// here; an exact operation replay is decided by the shared receipt gate.
pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some((current, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    if &current != target {
        return Ok(None);
    }
    if !clock_floor(selected, now)? {
        return Ok(None);
    }
    // No execution anchor accompanies this request. A draining process
    // cannot start a new mutation or disclose a previous receipt.
    let Some(expires) = selected.coordinator_lease(
        intent.coordinator_certificate_sha256,
        None,
        target,
        now,
        meta_protocol::coordinator::CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    if catalog_descriptor(selected, intent)?.is_none() {
        return Ok(None);
    }
    let Some(acl) = load_acl(selected, &intent.tenant, &intent.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    let check = |catalog: &str, schema: Option<&str>, table: Option<&str>, privilege: &str| {
        view.require_scope_privilege(
            &intent.principal,
            &intent.tenant,
            catalog,
            schema,
            table,
            privilege,
        )
        .is_ok()
    };
    let allowed = match &intent.action {
        ManagedIcebergCatalogAction::CreateNamespace { .. } => {
            check(&intent.catalog, None, None, "CREATE_SCHEMA")
        }
        ManagedIcebergCatalogAction::AlterNamespace { namespace, .. } => {
            check(&intent.catalog, Some(namespace), None, "ALTER_SCHEMA")
        }
        ManagedIcebergCatalogAction::DropNamespace { namespace, .. } => {
            check(&intent.catalog, Some(namespace), None, "DROP_SCHEMA")
        }
        ManagedIcebergCatalogAction::CreateTable {
            namespace, table, ..
        } => check(
            &intent.catalog,
            Some(namespace),
            Some(table),
            "CREATE_TABLE",
        ),
        ManagedIcebergCatalogAction::CommitTable {
            namespace, table, ..
        } => check(&intent.catalog, Some(namespace), Some(table), "ALTER"),
        ManagedIcebergCatalogAction::RenameTable {
            namespace,
            table,
            new_namespace,
            new_table,
            ..
        } => {
            check(
                &intent.catalog,
                Some(namespace),
                Some(table),
                "RENAME_TABLE",
            ) && check(
                &intent.catalog,
                Some(new_namespace),
                Some(new_table),
                "RENAME_TABLE",
            )
        }
        ManagedIcebergCatalogAction::DropTable {
            namespace, table, ..
        } => check(&intent.catalog, Some(namespace), Some(table), "DROP"),
    };
    Ok(allowed.then_some(expires))
}

pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    revision: u64,
) -> io::Result<PlanDecision> {
    let g = selected.generation;
    match &intent.action {
        ManagedIcebergCatalogAction::CreateNamespace {
            namespace,
            properties,
        } => {
            let key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            if selected.get(key.clone())?.is_some() {
                return Ok(PlanDecision::Conflict);
            }
            let record = ManagedIcebergNamespace {
                tenant: intent.tenant.clone(),
                catalog: intent.catalog.clone(),
                namespace: namespace.clone(),
                properties: properties_map(properties).into_iter().collect(),
                revision: 1,
            };
            let change = cell_change(
                selected,
                g,
                revision,
                SourceCell::ManagedIcebergNamespace(Box::new(record)),
            )?;
            Ok(PlanDecision::Applied {
                changes: vec![change],
                outcome: ManagedIcebergCatalogOutcome {
                    action: 1,
                    catalog: intent.catalog.clone(),
                    namespace: namespace.clone(),
                    table: String::new(),
                    table_uuid: [0; 16],
                    namespace_revision: 1,
                    head_revision: 0,
                    metadata_location: String::new(),
                },
            })
        }
        ManagedIcebergCatalogAction::AlterNamespace {
            namespace,
            expected_revision,
            updates,
            removals,
        } => {
            let key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            let Some((key, existing)) = decode_namespace(selected, intent, key)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.revision != *expected_revision {
                return Ok(PlanDecision::Conflict);
            }
            let Some(next_revision) = next_revision(existing.revision).map_err(err)? else {
                return Ok(PlanDecision::Conflict);
            };
            let mut map: BTreeMap<_, _> = existing.properties.into_iter().collect();
            for removal in removals {
                map.remove(removal);
            }
            for (field, value) in updates {
                map.insert(field.clone(), value.clone());
            }
            // Both inputs have been decoded independently. Only the merged
            // set can exceed the aggregate count or UTF-8 byte budget here.
            let properties: Vec<_> = map.into_iter().collect();
            match require_property_budget(&properties) {
                Ok(()) => {}
                Err(CodecError::Bounds) => return Ok(PlanDecision::Conflict),
                Err(e) => return Err(err(e)),
            }
            let record = ManagedIcebergNamespace {
                tenant: existing.tenant,
                catalog: existing.catalog,
                namespace: existing.namespace,
                properties,
                revision: next_revision,
            };
            let change = cell_change(
                selected,
                g,
                revision,
                SourceCell::ManagedIcebergNamespace(Box::new(record)),
            )?;
            let _ = key;
            Ok(PlanDecision::Applied {
                changes: vec![change],
                outcome: ManagedIcebergCatalogOutcome {
                    action: 2,
                    catalog: intent.catalog.clone(),
                    namespace: namespace.clone(),
                    table: String::new(),
                    table_uuid: [0; 16],
                    namespace_revision: next_revision,
                    head_revision: 0,
                    metadata_location: String::new(),
                },
            })
        }
        ManagedIcebergCatalogAction::DropNamespace {
            namespace,
            expected_revision,
        } => {
            let key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            let Some((key, existing)) = decode_namespace(selected, intent, key)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.revision != *expected_revision {
                return Ok(PlanDecision::Conflict);
            }
            if prefix_has_records(
                selected,
                meta_protocol::managed::iceberg::table_prefix(
                    g,
                    &intent.tenant,
                    &intent.catalog,
                    namespace,
                )
                .map_err(err)?,
            )? {
                return Ok(PlanDecision::Conflict);
            }
            let outcome = ManagedIcebergCatalogOutcome {
                action: 3,
                catalog: intent.catalog.clone(),
                namespace: namespace.clone(),
                table: String::new(),
                table_uuid: [0; 16],
                namespace_revision: existing.revision,
                head_revision: 0,
                metadata_location: String::new(),
            };
            Ok(PlanDecision::Applied {
                changes: vec![Change::Delete(key)],
                outcome,
            })
        }
        ManagedIcebergCatalogAction::CreateTable {
            namespace,
            table,
            table_uuid,
            location,
            metadata_location,
            format_version,
        } => {
            let ns_key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            let Some((_, namespace_record)) = decode_namespace(selected, intent, ns_key)? else {
                return Ok(PlanDecision::Conflict);
            };
            let key = meta_protocol::managed::iceberg::table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
                table,
            )
            .map_err(err)?;
            if selected.get(key.clone())?.is_some() {
                return Ok(PlanDecision::Conflict);
            }
            let record = ManagedIcebergTable {
                tenant: intent.tenant.clone(),
                catalog: intent.catalog.clone(),
                namespace: namespace.clone(),
                table: table.clone(),
                table_uuid: *table_uuid,
                location: location.clone(),
                metadata_location: metadata_location.clone(),
                previous_metadata_location: None,
                format_version: *format_version,
                head_revision: 1,
            };
            let change = cell_change(
                selected,
                g,
                revision,
                SourceCell::ManagedIcebergTable(Box::new(record)),
            )?;
            Ok(PlanDecision::Applied {
                changes: vec![change],
                outcome: ManagedIcebergCatalogOutcome {
                    action: 4,
                    catalog: intent.catalog.clone(),
                    namespace: namespace.clone(),
                    table: table.clone(),
                    table_uuid: *table_uuid,
                    namespace_revision: namespace_record.revision,
                    head_revision: 1,
                    metadata_location: metadata_location.clone(),
                },
            })
        }
        ManagedIcebergCatalogAction::CommitTable {
            namespace,
            table,
            table_uuid,
            expected_head_revision,
            expected_metadata_location,
            format_version,
            next_metadata_location,
        } => {
            let ns_key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            let Some((_, namespace_record)) = decode_namespace(selected, intent, ns_key)? else {
                return Ok(PlanDecision::Conflict);
            };
            let key = meta_protocol::managed::iceberg::table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
                table,
            )
            .map_err(err)?;
            let Some((key, existing)) = decode_table(selected, intent, key)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.table_uuid != *table_uuid
                || existing.head_revision != *expected_head_revision
                || existing.metadata_location != *expected_metadata_location
            {
                return Ok(PlanDecision::Conflict);
            }
            let Some(next_revision) = next_revision(existing.head_revision).map_err(err)? else {
                return Ok(PlanDecision::Conflict);
            };
            let record = ManagedIcebergTable {
                tenant: existing.tenant,
                catalog: existing.catalog,
                namespace: existing.namespace,
                table: existing.table,
                table_uuid: existing.table_uuid,
                location: existing.location,
                metadata_location: next_metadata_location.clone(),
                previous_metadata_location: Some(existing.metadata_location),
                format_version: *format_version,
                head_revision: next_revision,
            };
            let change = cell_change(
                selected,
                g,
                revision,
                SourceCell::ManagedIcebergTable(Box::new(record)),
            )?;
            let _ = key;
            Ok(PlanDecision::Applied {
                changes: vec![change],
                outcome: ManagedIcebergCatalogOutcome {
                    action: 5,
                    catalog: intent.catalog.clone(),
                    namespace: namespace.clone(),
                    table: table.clone(),
                    table_uuid: *table_uuid,
                    namespace_revision: namespace_record.revision,
                    head_revision: next_revision,
                    metadata_location: next_metadata_location.clone(),
                },
            })
        }
        ManagedIcebergCatalogAction::RenameTable {
            namespace,
            table,
            expected_head_revision,
            expected_metadata_location,
            new_namespace,
            new_table,
        } => {
            let ns_key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            let Some((_, namespace_record)) = decode_namespace(selected, intent, ns_key)? else {
                return Ok(PlanDecision::Conflict);
            };
            let target_ns_key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                new_namespace,
            )
            .map_err(err)?;
            let Some((_, target_namespace)) = decode_namespace(selected, intent, target_ns_key)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            let old_key = meta_protocol::managed::iceberg::table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
                table,
            )
            .map_err(err)?;
            let Some((old_key, existing)) = decode_table(selected, intent, old_key)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.head_revision != *expected_head_revision
                || existing.metadata_location != *expected_metadata_location
                || existing.namespace == *new_namespace && existing.table == *new_table
            {
                return Ok(PlanDecision::Conflict);
            }
            let new_key = meta_protocol::managed::iceberg::table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                new_namespace,
                new_table,
            )
            .map_err(err)?;
            if selected.get(new_key.clone())?.is_some() {
                return Ok(PlanDecision::Conflict);
            }
            let Some(next_revision) = next_revision(existing.head_revision).map_err(err)? else {
                return Ok(PlanDecision::Conflict);
            };
            let record = ManagedIcebergTable {
                tenant: existing.tenant,
                catalog: existing.catalog,
                namespace: new_namespace.clone(),
                table: new_table.clone(),
                table_uuid: existing.table_uuid,
                location: existing.location,
                metadata_location: existing.metadata_location.clone(),
                previous_metadata_location: existing.previous_metadata_location,
                format_version: existing.format_version,
                head_revision: next_revision,
            };
            let put = cell_change(
                selected,
                g,
                revision,
                SourceCell::ManagedIcebergTable(Box::new(record)),
            )?;
            let outcome = ManagedIcebergCatalogOutcome {
                action: 6,
                catalog: intent.catalog.clone(),
                namespace: namespace.clone(),
                table: table.clone(),
                table_uuid: existing.table_uuid,
                namespace_revision: target_namespace.revision.max(namespace_record.revision),
                head_revision: next_revision,
                metadata_location: existing.metadata_location.clone(),
            };
            let _ = new_key;
            Ok(PlanDecision::Applied {
                changes: vec![Change::Delete(old_key), put],
                outcome,
            })
        }
        ManagedIcebergCatalogAction::DropTable {
            namespace,
            table,
            expected_head_revision,
            expected_metadata_location,
        } => {
            let ns_key = meta_protocol::managed::iceberg::namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
            )
            .map_err(err)?;
            let namespace_record = decode_namespace(selected, intent, ns_key)?;
            let key = meta_protocol::managed::iceberg::table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                namespace,
                table,
            )
            .map_err(err)?;
            let Some((key, existing)) = decode_table(selected, intent, key)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.head_revision != *expected_head_revision
                || existing.metadata_location != *expected_metadata_location
            {
                return Ok(PlanDecision::Conflict);
            }
            let outcome = ManagedIcebergCatalogOutcome {
                action: 7,
                catalog: intent.catalog.clone(),
                namespace: namespace.clone(),
                table: table.clone(),
                table_uuid: existing.table_uuid,
                namespace_revision: namespace_record
                    .map(|(_, value)| value.revision)
                    .unwrap_or(1),
                head_revision: existing.head_revision,
                metadata_location: String::new(),
            };
            Ok(PlanDecision::Applied {
                changes: vec![Change::Delete(key)],
                outcome,
            })
        }
    }
}

/// Read a bounded observation for one authenticated Coordinator actor and
/// selected source cut. None means denied, stale, unmanaged or unavailable.
pub(crate) fn read(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    tenant: &str,
    principal: &str,
    catalog: &str,
    query: &ManagedIcebergCatalogQuery,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<ManagedIcebergCatalogRead>> {
    let mut selected = Selected {
        view,
        generation,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits
            .scan_records
            .min(meta_protocol::source::policy::MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits
            .scan_bytes
            .min(meta_protocol::source::policy::MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    if !selected.require_transport_subject(
        &meta_protocol::root::directory::RootActorRole::Coordinator,
        transport.certificate_sha256,
        None,
        transport,
        target,
        applied,
    )? {
        return Ok(None);
    }
    let Some((current, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    if &current != target {
        return Ok(None);
    }
    if !clock_floor(&selected, now)? {
        return Ok(None);
    }
    let Some(CatalogCell::Current(descriptor)) = selected.catalog(
        meta_protocol::source::catalog::catalog_current_key(generation, catalog).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if descriptor.name != catalog
        || descriptor.catalog_type != CatalogType::Connector
        || descriptor.provider != "iceberg"
        || descriptor.state != CatalogState::Active
        || descriptor.deployment_use != DeploymentUse::Serving
        || !descriptor.allowed_tenants.is_empty()
            && !descriptor.allowed_tenants.contains(&tenant.to_owned())
        || !matches!(
            descriptor.native_format_owner,
            Some(ManagedNativeAuthority::InternalMetaManaged { .. })
        )
    {
        return Ok(None);
    }
    let Some(acl) = load_acl(&mut selected, tenant, principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let acl_view = acl.view(&refs);
    let permitted = match query {
        ManagedIcebergCatalogQuery::ListNamespaces => acl_view
            .require_scope_privilege(principal, tenant, catalog, None, None, "SHOW_SCHEMAS")
            .is_ok(),
        ManagedIcebergCatalogQuery::Namespace { .. } => acl_view
            .require_scope_privilege(principal, tenant, catalog, None, None, "SHOW_SCHEMAS")
            .is_ok(),
        ManagedIcebergCatalogQuery::ListTables { namespace } => acl_view
            .require_scope_privilege(
                principal,
                tenant,
                catalog,
                Some(namespace),
                None,
                "SHOW_TABLES",
            )
            .is_ok(),
        ManagedIcebergCatalogQuery::Table { namespace, table } => acl_view
            .require_scope_privilege(
                principal,
                tenant,
                catalog,
                Some(namespace),
                Some(table),
                "SELECT",
            )
            .is_ok(),
    };
    if !permitted || selected.exhausted {
        return Ok(None);
    }
    let catalog_incarnation = descriptor.incarnation.clone();
    let catalog_revision = descriptor.revision;
    match query {
        ManagedIcebergCatalogQuery::ListNamespaces => {
            let (namespaces, present) = scan_namespaces(&mut selected, tenant, catalog)?;
            let read = ManagedIcebergCatalogRead {
                catalog: catalog.to_owned(),
                catalog_incarnation,
                catalog_revision,
                present,
                namespaces,
                tables: vec![],
            };
            read.require_bounds().map_err(err)?;
            Ok(Some(read))
        }
        ManagedIcebergCatalogQuery::Namespace { namespace } => {
            let key = meta_protocol::managed::iceberg::namespace_key(
                generation, tenant, catalog, namespace,
            )
            .map_err(err)?;
            let raw = match selected.get(key.clone())? {
                Some(raw) => raw,
                None if selected.exhausted => return Ok(None),
                None => {
                    return Ok(Some(ManagedIcebergCatalogRead {
                        catalog: catalog.to_owned(),
                        catalog_incarnation,
                        catalog_revision,
                        present: false,
                        namespaces: vec![],
                        tables: vec![],
                    }))
                }
            };
            let (record_revision, cell) = SourceCell::decode(&raw).map_err(err)?;
            prior(record_revision, selected.previous)?;
            let SourceCell::ManagedIcebergNamespace(value) = cell else {
                return Err(err("managed Iceberg namespace key changed kind"));
            };
            if value.tenant != tenant
                || value.catalog != catalog
                || value.namespace != *namespace
                || SourceCell::ManagedIcebergNamespace(value.clone())
                    .key(generation)
                    .map_err(err)?
                    != key
            {
                return Err(err("managed Iceberg namespace key/body mismatch"));
            }
            let read = ManagedIcebergCatalogRead {
                catalog: catalog.to_owned(),
                catalog_incarnation,
                catalog_revision,
                present: true,
                namespaces: vec![*value],
                tables: vec![],
            };
            read.require_bounds().map_err(err)?;
            Ok(Some(read))
        }
        ManagedIcebergCatalogQuery::ListTables { namespace } => {
            let ns_key = meta_protocol::managed::iceberg::namespace_key(
                generation, tenant, catalog, namespace,
            )
            .map_err(err)?;
            let namespace_present = selected.get(ns_key)?.is_some();
            if selected.exhausted {
                return Ok(None);
            }
            let tables = if namespace_present {
                scan_tables(&mut selected, tenant, catalog, namespace)?
            } else {
                vec![]
            };
            let read = ManagedIcebergCatalogRead {
                catalog: catalog.to_owned(),
                catalog_incarnation,
                catalog_revision,
                present: namespace_present,
                namespaces: vec![],
                tables,
            };
            read.require_bounds().map_err(err)?;
            Ok(Some(read))
        }
        ManagedIcebergCatalogQuery::Table { namespace, table } => {
            let key = meta_protocol::managed::iceberg::table_key(
                generation, tenant, catalog, namespace, table,
            )
            .map_err(err)?;
            let raw = match selected.get(key.clone())? {
                Some(raw) => raw,
                None if selected.exhausted => return Ok(None),
                None => {
                    return Ok(Some(ManagedIcebergCatalogRead {
                        catalog: catalog.to_owned(),
                        catalog_incarnation,
                        catalog_revision,
                        present: false,
                        namespaces: vec![],
                        tables: vec![],
                    }))
                }
            };
            let (record_revision, cell) = SourceCell::decode(&raw).map_err(err)?;
            prior(record_revision, selected.previous)?;
            let SourceCell::ManagedIcebergTable(value) = cell else {
                return Err(err("managed Iceberg table key changed kind"));
            };
            if value.tenant != tenant
                || value.catalog != catalog
                || value.namespace != *namespace
                || value.table != *table
                || SourceCell::ManagedIcebergTable(value.clone())
                    .key(generation)
                    .map_err(err)?
                    != key
            {
                return Err(err("managed Iceberg table key/body mismatch"));
            }
            let read = ManagedIcebergCatalogRead {
                catalog: catalog.to_owned(),
                catalog_incarnation,
                catalog_revision,
                present: true,
                namespaces: vec![],
                tables: vec![*value],
            };
            read.require_bounds().map_err(err)?;
            Ok(Some(read))
        }
    }
}

fn scan_namespaces(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    catalog: &str,
) -> io::Result<(Vec<ManagedIcebergNamespace>, bool)> {
    let prefix =
        meta_protocol::managed::iceberg::namespace_prefix(selected.generation, tenant, catalog)
            .map_err(err)?;
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut out = Vec::new();
    let mut bytes = 0usize;
    loop {
        let page = cursor
            .next_page(SOURCE_PAGE_RECORDS, SOURCE_PAGE_BYTES)
            .map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("managed Iceberg namespace scan made no progress"));
        }
        for record in page.records {
            if !record.key.starts_with(&prefix) {
                return Err(err("managed Iceberg namespace scan left its prefix"));
            }
            bytes = bytes
                .checked_add(record.key.len() + record.value.len())
                .ok_or_else(|| err("namespace scan overflow"))?;
            if bytes
                > selected
                    .max_bytes
                    .min(meta_protocol::source::policy::MAX_SOURCE_SELECTED_BYTES)
            {
                return Err(err(
                    "managed Iceberg namespace scan exceeded selected bound",
                ));
            }
            let (record_revision, cell) = SourceCell::decode(&record.value).map_err(err)?;
            prior(record_revision, selected.previous)?;
            let SourceCell::ManagedIcebergNamespace(value) = cell else {
                return Err(err("managed Iceberg namespace prefix key changed kind"));
            };
            if value.tenant != tenant
                || value.catalog != catalog
                || SourceCell::ManagedIcebergNamespace(value.clone())
                    .key(selected.generation)
                    .map_err(err)?
                    != record.key
            {
                return Err(err("managed Iceberg namespace scan key/body mismatch"));
            }
            if out.len() >= MAX_LIST_RECORDS {
                return Err(err("managed Iceberg namespace roster exceeds its bound"));
            }
            out.push(*value);
        }
        if !page.has_more {
            break;
        }
    }
    Ok((out, true))
}

fn scan_tables(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    catalog: &str,
    namespace: &str,
) -> io::Result<Vec<ManagedIcebergTable>> {
    let prefix = meta_protocol::managed::iceberg::table_prefix(
        selected.generation,
        tenant,
        catalog,
        namespace,
    )
    .map_err(err)?;
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut out = Vec::new();
    let mut bytes = 0usize;
    loop {
        let page = cursor
            .next_page(SOURCE_PAGE_RECORDS, SOURCE_PAGE_BYTES)
            .map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("managed Iceberg table scan made no progress"));
        }
        for record in page.records {
            if !record.key.starts_with(&prefix) {
                return Err(err("managed Iceberg table scan left its prefix"));
            }
            bytes = bytes
                .checked_add(record.key.len() + record.value.len())
                .ok_or_else(|| err("table scan overflow"))?;
            if bytes
                > selected
                    .max_bytes
                    .min(meta_protocol::source::policy::MAX_SOURCE_SELECTED_BYTES)
            {
                return Err(err("managed Iceberg table scan exceeded selected bound"));
            }
            let (record_revision, cell) = SourceCell::decode(&record.value).map_err(err)?;
            prior(record_revision, selected.previous)?;
            let SourceCell::ManagedIcebergTable(value) = cell else {
                return Err(err("managed Iceberg table prefix key changed kind"));
            };
            if value.tenant != tenant
                || value.catalog != catalog
                || value.namespace != namespace
                || SourceCell::ManagedIcebergTable(value.clone())
                    .key(selected.generation)
                    .map_err(err)?
                    != record.key
            {
                return Err(err("managed Iceberg table scan key/body mismatch"));
            }
            if out.len() >= MAX_LIST_RECORDS {
                return Err(err("managed Iceberg table roster exceeds its bound"));
            }
            out.push(*value);
        }
        if !page.has_more {
            break;
        }
    }
    Ok(out)
}
