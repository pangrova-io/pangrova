//! Deterministic managed Iceberg namespace/table binding CAS. Native
//! metadata files, manifests, snapshots, statistics and data stay with the
//! SDK/object store; Meta owns bounded catalog bindings, current pointers
//! and the exclusive identity indexes.
mod first;
mod retained_original;
pub(super) mod index_reference;
pub(super) mod identity;
mod tags;
pub(super) mod target;

use super::table::TableCell;
use super::{err, load_acl, prior, Change, Selected, SOURCE_PAGE_BYTES, SOURCE_PAGE_RECORDS};
use meta_protocol::managed::iceberg::{
    namespace_key, namespace_prefix, next_revision, require_property_budget, table_key,
    table_prefix, table_uuid_key, IcebergIdentity, ManagedIcebergCatalogAction,
    ManagedIcebergCatalogIntent, ManagedIcebergCatalogOutcome, ManagedIcebergCatalogQuery,
    ManagedIcebergCatalogRead, ManagedIcebergNamespace, ManagedIcebergTable, VisibleNames,
    MAX_LIST_RECORDS,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    managed::format::ManagedNativeAuthority,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::acl::{AclCell, AclIdentity, ScopePrivileges},
    source::catalog::{CatalogCell, CatalogDescriptor, CatalogState, CatalogType, DeploymentUse},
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
    key: Vec<u8>,
    catalog_revision: u64,
) -> io::Result<Option<ManagedIcebergNamespace>> {
    let Some((_, cell)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let SourceCell::ManagedIcebergNamespace(value) = cell else {
        return Err(err("managed Iceberg namespace key changed kind"));
    };
    if value.catalog_revision > catalog_revision {
        return Err(err("managed Iceberg namespace is newer than the catalog"));
    }
    Ok(Some(*value))
}

fn decode_table(
    selected: &mut Selected<'_, '_>,
    key: Vec<u8>,
    catalog_revision: u64,
) -> io::Result<Option<(u64, ManagedIcebergTable)>> {
    let Some((version, cell)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let SourceCell::ManagedIcebergTable(value) = cell else {
        return Err(err("managed Iceberg table key changed kind"));
    };
    if value.catalog_revision > catalog_revision {
        return Err(err("managed Iceberg table is newer than the catalog"));
    }
    Ok(Some((version, *value)))
}

fn properties_map(entries: &[(String, String)]) -> BTreeMap<String, String> {
    entries.iter().cloned().collect()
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
    // Namespace removal only needs a witness of non-emptiness.
    let page = cursor.next_page(1, SOURCE_PAGE_BYTES).map_err(err)?;
    match page.records.first() {
        Some(record) if record.key.starts_with(&prefix) => Ok(true),
        Some(_) => Err(err("managed Iceberg prefix scan left its key prefix")),
        None if page.has_more => Err(err("managed Iceberg prefix scan made no progress")),
        None => Ok(false),
    }
}

pub(super) fn catalog_descriptor(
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
    Ok((serving(&descriptor, &intent.tenant)
        && descriptor.name == intent.catalog
        && descriptor.incarnation == intent.catalog_incarnation
        && descriptor.revision == intent.catalog_revision)
        .then_some(descriptor))
}

pub(super) fn serving(descriptor: &CatalogDescriptor, tenant: &str) -> bool {
    descriptor.catalog_type == CatalogType::Connector
        && descriptor.provider == "iceberg"
        && descriptor.state == CatalogState::Active
        && descriptor.deployment_use == DeploymentUse::Serving
        && (descriptor.allowed_tenants.is_empty()
            || descriptor.allowed_tenants.iter().any(|t| t == tenant))
        && matches!(
            descriptor.native_format_owner,
            Some(ManagedNativeAuthority::InternalMetaManaged { .. })
        )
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

/// Original ACL grants predate managed tables. A named table grant has no
/// UUID and a later role revision can be an unrelated revocation. Only an
/// existing policy covering all tables at the selected scope can authorize a
/// fresh binding. Passing no table to the ACL matches wildcard coverage only.
pub(super) fn covers_tables(
    privileges: &ScopePrivileges<'_>,
    catalog: &str,
    namespace: Option<&str>,
    privilege: &str,
) -> bool {
    privileges
        .require(catalog, namespace, None, privilege)
        .is_ok()
}

/// Validate the selected current Coordinator actor target, active tenant
/// membership, catalog projection and action-specific privilege. No state CAS
/// here; an exact operation replay is decided by the shared receipt gate.
pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    authorize_statement(selected, intent, None, target, now, provider)
}

pub(super) fn authorize_statement(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    seed_statement: Option<[u8;32]>,
    target: &MetaScopeRoute, now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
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
    // All mutations require a current non-draining Coordinator. SQL table DDL
    // also requires its original query owner and the signed statement below.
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
    let Some(descriptor) = catalog_descriptor(selected, intent)? else {
        return Ok(None);
    };
    // Replay also passes this gate. A catalog-wide grant, or even another live writer,
    // cannot request a prior native reference receipt under a foreign tenant/owner.
    if let ManagedIcebergCatalogAction::IndexReference { namespace, table, proof } = &intent.action {
        use meta_protocol::source::indexing::reference;
        if intent.coordinator_certificate_sha256 != proof.owner.certificate
            || selected.coordinator_owner_purpose(proof.owner.certificate, proof.owner.enrollment,
                &proof.owner.coordinator, &proof.owner.incarnation, target, now,
                meta_protocol::coordinator::CoordinatorPurpose::NewQuery)?.is_none() {
            return Ok(None);
        }
        let g=selected.generation;
        let Some(SourceCell::IndexReference(original)) = selected.source(reference::key(g,&proof.id,&proof.owner,proof.attach).map_err(err)?)? else {return Ok(None)};
        let Some(SourceCell::IndexBuild(build))=selected.source(proof.id.key(g).map_err(err)?)? else {return Ok(None)};
        let Some(policy) = crate::source::apply::native_origin::current_for_reference(selected,target,now,provider,&build.target,&build.principal,original.draft.authorization_revision,original.draft.catalog_revision)? else {return Ok(None)};
        if build.id!=proof.id || build.principal!=intent.principal || build.target.tenant!=intent.tenant
            || build.target.catalog!=intent.catalog || build.target.catalog_incarnation!=intent.catalog_incarnation
            || &build.target.schema!=namespace || &build.target.table!=table || build.target.table_uuid!=proof.table
            || original.draft.catalog_revision!=intent.catalog_revision || !proof.matches(&original).map_err(err)?
            || original.verification.as_ref().is_none_or(|(_,w)|!w.selected(&policy)) {
            return Ok(None);
        }
    }
    if let Some(origin) = intent.ddl_permit().and_then(|p| p.ordinary.as_ref()) {
        use meta_protocol::{object::ObjectProvider, source::catalog::RoutePolicy};
        let Some(storage) = descriptor.storage.as_ref() else {
            return Ok(None);
        };
        let route = match origin.metadata.provider {
            ObjectProvider::S3 => storage.s3,
            ObjectProvider::Oss => storage.oss,
        };
        if route != RoutePolicy::RequireStandardBinding {
            return Ok(None);
        }
    }
    let Some(acl) = load_acl(selected, &intent.tenant, &intent.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    let Ok(privileges) = view.scope_privileges(&intent.principal, &intent.tenant) else {
        return Ok(None);
    };
    let check = |namespace: Option<&str>, privilege: &str| {
        covers_tables(&privileges, &intent.catalog, namespace, privilege)
    };
    let allowed = match &intent.action {
        ManagedIcebergCatalogAction::CreateNamespace { namespace, .. } => {
            // Require both catalog-wide authority and admission to the target namespace.
            check(None, "CREATE_SCHEMA") && check(Some(namespace), "CREATE_SCHEMA")
        }
        ManagedIcebergCatalogAction::AlterNamespace { namespace, .. } => {
            check(Some(namespace), "ALTER_SCHEMA")
        }
        ManagedIcebergCatalogAction::DropNamespace { namespace, .. } => {
            check(Some(namespace), "DROP_SCHEMA")
        }
        ManagedIcebergCatalogAction::CreateTable { namespace, .. } => {
            check(Some(namespace), "CREATE_TABLE")
        }
        ManagedIcebergCatalogAction::IndexReference{namespace,..} | ManagedIcebergCatalogAction::ColumnTag { namespace, .. } => {
            check(Some(namespace), "ALTER") && check(Some(namespace), "SELECT")
        }
        ManagedIcebergCatalogAction::CommitTable { namespace, .. } => {
            check(Some(namespace), "ALTER")
        }
        ManagedIcebergCatalogAction::RenameTable {
            namespace,
            new_namespace,
            ..
        } => {
            check(Some(namespace), "RENAME_TABLE")
                && check(Some(new_namespace), "RENAME_TABLE")
                && check(Some(new_namespace), "CREATE_TABLE")
        }
        ManagedIcebergCatalogAction::DropTable { namespace, .. } => check(Some(namespace), "DROP"),
    };
    if !allowed {
        return Ok(None);
    }
    if let Some(permit) = intent.ddl_permit() {
        if let Some(generated) = &permit.generated {
            for binding in &generated.models {
                if !view.covers_model(&binding.name, false) {
                    return Ok(None);
                }
                let key = meta_protocol::source::embedding::key(
                    selected.generation,
                    &intent.tenant,
                    &binding.name,
                )
                .map_err(err)?;
                let Some(SourceCell::Embedding(model)) = selected.source(key)? else {
                    return Ok(None);
                };
                if !binding.matches(&model).map_err(err)? {
                    return Ok(None);
                }
            }
        }
        let query = permit.owner.execution_id.as_bytes();
        let Some(subject) = selected.subject(query)? else {
            return Ok(None);
        };
        if subject.query_operation_id != query
            || subject.tenant != intent.tenant
            || subject.principal != intent.principal
            || seed_statement.or_else(|| intent.ddl_statement_sha256().ok()) != Some(subject.statement_sha256)
        {
            return Ok(None);
        }
        let Some(current) = super::statement::authorize(
            selected,
            &permit.owner,
            permit.acceptance_sha256,
            subject,
            permit.authorization_revision,
            target,
            now,
            provider,
        )?
        else {
            return Ok(None);
        };
        return Ok(current.expires_at.map(|until| expires.min(until)));
    }
    Ok(Some(expires))
}

pub(super) fn seed_destination(selected:&mut Selected<'_, '_>,seed:&meta_protocol::managed::iceberg::OrdinaryCreateSeed,
    revision:u64)->io::Result<bool>{
    let table=seed.candidate().map_err(err)?;
    let g=selected.generation;
    let key=namespace_key(g,&table.tenant,&table.catalog,&table.catalog_incarnation,&table.namespace).map_err(err)?;
    if decode_namespace(selected,key,table.catalog_revision)?.is_none() || !selected.publication_name_available(&table.catalog_incarnation,&table.table_identity())?
        || !super::apply::seed::unclaimed(selected,&table)? {return Ok(false);}
    Ok(selected.plan_row(None,Some(&table),revision)?.is_some() && !selected.exhausted)
}

pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    revision: u64,
) -> io::Result<PlanDecision> {
    plan_inner(selected,intent,revision,None)
}
pub(super) fn plan_original(selected:&mut Selected<'_,'_>,intent:&ManagedIcebergCatalogIntent,
    command:&meta_protocol::source::publication::SourceAuthorityCommand,applied:PersistedLogId,
    crypto:&rustls::crypto::CryptoProvider)->io::Result<PlanDecision>{
    plan_inner(selected,intent,applied.index,Some(first::Context{command,applied,crypto}))
}
fn plan_inner(selected:&mut Selected<'_,'_>,intent:&ManagedIcebergCatalogIntent,revision:u64,first:Option<first::Context<'_>>)->io::Result<PlanDecision>{
    let g = selected.generation;
    match &intent.action {
        ManagedIcebergCatalogAction::IndexReference{namespace,table,proof}=>{
            let Some(ctx)=first.as_ref() else{return Ok(PlanDecision::Conflict)};
            index_reference::plan(selected,ctx,intent,namespace,table,proof)
        }
        ManagedIcebergCatalogAction::ColumnTag { change, .. } => {
            tags::plan(selected, intent, revision, change)
        }
        ManagedIcebergCatalogAction::CreateNamespace {
            permit: _,
            namespace,
            properties,
        } => {
            let record = ManagedIcebergNamespace {
                tenant: intent.tenant.clone(),
                catalog: intent.catalog.clone(),
                catalog_revision: intent.catalog_revision,
                catalog_incarnation: intent.catalog_incarnation.clone(),
                namespace: namespace.clone(),
                properties: properties_map(properties).into_iter().collect(),
                revision: 1,
            };
            let Some(changes) = selected.plan_row(None, Some(&record), revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            Ok(PlanDecision::Applied {
                changes,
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
            let key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )
            .map_err(err)?;
            let Some(existing) = decode_namespace(selected, key, intent.catalog_revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.revision != *expected_revision {
                return Ok(PlanDecision::Conflict);
            }
            let Some(next_revision) = next_revision(existing.revision).map_err(err)? else {
                return Ok(PlanDecision::Conflict);
            };
            let mut map: BTreeMap<_, _> = properties_map(&existing.properties);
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
                catalog_revision: intent.catalog_revision,
                properties,
                revision: next_revision,
                ..existing.clone()
            };
            let Some(changes) = selected.plan_row(Some(&existing), Some(&record), revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            Ok(PlanDecision::Applied {
                changes,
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
            let key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )
            .map_err(err)?;
            let Some(existing) = decode_namespace(selected, key, intent.catalog_revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.revision != *expected_revision {
                return Ok(PlanDecision::Conflict);
            }
            if !selected.publication_namespace_empty(
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )? || prefix_has_records(selected, meta_protocol::managed::iceberg::OrdinarySeedClaim::namespace_prefix(
                g,&intent.tenant,&intent.catalog,&intent.catalog_incarnation,namespace,
            ).map_err(err)?)? || prefix_has_records(
                selected,
                table_prefix(
                    g,
                    &intent.tenant,
                    &intent.catalog,
                    &intent.catalog_incarnation,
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
            let Some(changes) = selected.plan_row(Some(&existing), None, revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            Ok(PlanDecision::Applied { changes, outcome })
        }
        ManagedIcebergCatalogAction::CreateTable {
            namespace,
            table,
            table_uuid,
            location,
            metadata_location,
            format_version,
            permit,
        } => {
            let ns_key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )
            .map_err(err)?;
            let Some(namespace_record) =
                decode_namespace(selected, ns_key, intent.catalog_revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            let record = ManagedIcebergTable {
                ordinary: permit.as_ref().and_then(|p| p.ordinary.clone()),
                generated: permit.as_ref().and_then(|p| p.generated.clone()),
                column_tags: Default::default(),
                catalog_incarnation: intent.catalog_incarnation.clone(),
                catalog_revision: intent.catalog_revision,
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
            if !selected.publication_name_available(
                &intent.catalog_incarnation,
                &intent.table_identity(namespace, table),
            )? {
                return Ok(PlanDecision::Conflict);
            }
            if !super::apply::seed::unclaimed(selected, &record)? {
                return Ok(PlanDecision::Conflict);
            }
            let Some(mut changes) = selected.plan_row(None, Some(&record), revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            if record.ordinary.is_some() {
                let Some(consume)=super::apply::iceberg_seed::consume(selected,intent)? else {return Ok(PlanDecision::Conflict)};
                changes.extend(consume);
            } else if !super::apply::iceberg_seed::unclaimed(selected,&record)? {
                return Ok(PlanDecision::Conflict);
            }
            // A grant belongs to the first UUID occupying the reserved name. Even
            // a differently shaped first occupant must prevent subsequent reuse.
            use meta_protocol::source::acl::{AclCell, AclIdentity};
            let read_id = AclIdentity::OrdinaryRead(record.table_identity(), record.catalog_incarnation.clone());
            if let Some(AclCell::OrdinaryRead(mut grant)) = selected.acl(read_id.clone())? {
                if grant.claimed.is_none() {
                    grant.claimed = Some(*table_uuid);
                    changes.push(Change::Put(
                        read_id.key(g).map_err(err)?,
                        AclCell::OrdinaryRead(grant).encode(revision).map_err(err)?,
                    ));
                }
            }
            let ordinary_id = AclIdentity::OrdinaryFirstWrite(record.table_identity(),record.catalog_incarnation.clone());
            if let Some(AclCell::OrdinaryFirstWrite(mut grant))=selected.acl(ordinary_id.clone())?{
                if grant.claimed.is_none(){
                    grant.claimed=Some(*table_uuid);
                    changes.push(Change::Put(ordinary_id.key(g).map_err(err)?,AclCell::OrdinaryFirstWrite(grant).encode(revision).map_err(err)?));
                }
            }
            let id = AclIdentity::GeneratedWrite(
                record.table_identity(),
                record.catalog_incarnation.clone(),
            );
            if let Some(AclCell::GeneratedWrite(mut grant)) = selected.acl(id.clone())? {
                if grant.claimed.is_none() {
                    grant.claimed = Some(*table_uuid);
                    changes.push(Change::Put(
                        id.key(g).map_err(err)?,
                        AclCell::GeneratedWrite(grant)
                            .encode(revision)
                            .map_err(err)?,
                    ));
                }
            }
            Ok(PlanDecision::Applied {
                changes,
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
            permit,
        } => {
            let ns_key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )
            .map_err(err)?;
            let Some(namespace_record) =
                decode_namespace(selected, ns_key, intent.catalog_revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            let key = table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
                table,
            )
            .map_err(err)?;
            let Some((_, existing)) = decode_table(selected, key, intent.catalog_revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.table_uuid != *table_uuid
                || existing.head_revision != *expected_head_revision
                || existing.metadata_location != *expected_metadata_location
            {
                return Ok(PlanDecision::Conflict);
            }
            // Never erase a captured empty SDK root through a pointer-only or
            // unrelated write. Its first successor requires its own original parent proof.
            if existing.ordinary.is_some() || (existing.head_revision>=2 && existing.generated.is_none()
                    && selected.source(meta_protocol::managed::iceberg::OrdinaryFirstHistory::table_key(g,&existing).map_err(err)?)?.is_some()) {
                let Some(context)=&first else{return Ok(PlanDecision::Conflict)};
                return first::plan(selected,context,intent,&existing,&namespace_record);
            }
            // An ordinary positive proof cannot be ignored by an unrelated pointer-only route.
            // The private refresh route admits its own original selected journal, never this fallback.
            if super::apply::refresh::reserved(&existing.namespace, &existing.table) {
                let Some(permit) = permit else { return Ok(PlanDecision::Conflict); };
                let Some(context) = &first else { return Ok(PlanDecision::Conflict); };
                if !super::apply::refresh::native::validate_private_commit(
                    selected, intent, &existing, permit, &context.command.route, context.command.observed_at, context.crypto,
                )? {
                    return Ok(PlanDecision::Conflict);
                }
            } else if permit.as_ref().is_some_and(|p| p.native_preparation_sha256.is_some()) {
                return Ok(PlanDecision::Conflict);
            }
            // Neither a generic quality receipt nor a CDC proof can replace a
            // generated declaration. Rebind the exact parent at the atomic CAS.
            let generated = match (
                &existing.generated,
                permit.as_ref().and_then(|p| p.generated.as_ref()),
            ) {
                (None, None) => None,
                (Some(_), Some(append)) => {
                    let Some(authorized) = permit.as_ref() else {
                        return Ok(PlanDecision::Conflict);
                    };
                    let Some(owned) = load_acl(selected, &intent.tenant, &intent.principal)? else {
                        return Ok(PlanDecision::Conflict);
                    };
                    let Some((_, proof)) = selected.generated_write_policy(
                        &existing,
                        &owned,
                        &intent.principal,
                        authorized.authorization_revision,
                    )?
                    else {
                        return Ok(PlanDecision::Conflict);
                    };
                    if authorized.stream.is_some()
                        || existing.catalog_revision != intent.catalog_revision
                        || !append
                            .matches(&existing, proof, next_metadata_location, *format_version)
                            .map_err(err)?
                    {
                        return Ok(PlanDecision::Conflict);
                    }
                    Some(Box::new(append.head.clone()))
                }
                _ => return Ok(PlanDecision::Conflict),
            };
            // Recheck after receipt replay, in the same snapshot as the head CAS.
            // Neither an earlier empty SQL listing nor ALTER conveys a gate proof.
            if permit.is_none() && !selected.has_no_quality_rules(&intent.tenant, *table_uuid)? {
                return Ok(PlanDecision::Conflict);
            }
            let Some(next_revision) = next_revision(existing.head_revision).map_err(err)? else {
                return Ok(PlanDecision::Conflict);
            };
            let record = ManagedIcebergTable {
                catalog_revision: intent.catalog_revision,
                metadata_location: next_metadata_location.clone(),
                generated,
                previous_metadata_location: Some(existing.metadata_location.clone()),
                format_version: *format_version,
                head_revision: next_revision,
                ..existing.clone()
            };
            let Some(mut changes) = selected.plan_row(Some(&existing), Some(&record), revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            // This is a unique work index, not a second body or an execution grant.
            // The enclosing apply also binds the query journal and receipt in this batch.
            if let Some(work) =
                meta_protocol::managed::iceberg::GeneratedWork::for_intent(intent).map_err(err)?
            {
                let cell = SourceCell::GeneratedWork(Box::new(work));
                let key = cell.key(g).map_err(err)?;
                if selected.get(key.clone())?.is_some() {
                    return Ok(PlanDecision::Conflict);
                }
                changes.push(Change::Put(key, cell.encode(revision).map_err(err)?));
            }
            Ok(PlanDecision::Applied {
                changes,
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
            permit: _,
            namespace,
            table,
            table_uuid,
            expected_head_revision,
            expected_metadata_location,
            new_namespace,
            new_table,
        } => {
            let ns_key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )
            .map_err(err)?;
            let Some(namespace_record) =
                decode_namespace(selected, ns_key, intent.catalog_revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            let target_ns_key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                new_namespace,
            )
            .map_err(err)?;
            let Some(target_namespace) =
                decode_namespace(selected, target_ns_key, intent.catalog_revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            let old_key = table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
                table,
            )
            .map_err(err)?;
            let Some((_, existing)) = decode_table(selected, old_key, intent.catalog_revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.table_uuid != *table_uuid
                || existing.head_revision != *expected_head_revision
                || existing.metadata_location != *expected_metadata_location
                || existing.namespace == *new_namespace && existing.table == *new_table
            {
                return Ok(PlanDecision::Conflict);
            }
            let Some(next_revision) = next_revision(existing.head_revision).map_err(err)? else {
                return Ok(PlanDecision::Conflict);
            };
            let record = ManagedIcebergTable {
                catalog_revision: intent.catalog_revision,
                namespace: new_namespace.clone(),
                table: new_table.clone(),
                head_revision: next_revision,
                ..existing.clone()
            };
            if !selected.publication_name_available(
                &intent.catalog_incarnation,
                &intent.table_identity(new_namespace, new_table),
            )? || !crate::source::apply::iceberg_seed::unclaimed(selected, &record)? {
                return Ok(PlanDecision::Conflict);
            }
            let Some(changes) = selected.plan_row(Some(&existing), Some(&record), revision)? else {
                return Ok(PlanDecision::Conflict);
            };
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
            Ok(PlanDecision::Applied { changes, outcome })
        }
        ManagedIcebergCatalogAction::DropTable {
            permit: _,
            namespace,
            table,
            table_uuid,
            expected_head_revision,
            expected_metadata_location,
        } => {
            let ns_key = namespace_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
            )
            .map_err(err)?;
            let Some(namespace_record) =
                decode_namespace(selected, ns_key, intent.catalog_revision)?
            else {
                return Ok(PlanDecision::Conflict);
            };
            let key = table_key(
                g,
                &intent.tenant,
                &intent.catalog,
                &intent.catalog_incarnation,
                namespace,
                table,
            )
            .map_err(err)?;
            let Some((_, existing)) = decode_table(selected, key, intent.catalog_revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            if existing.table_uuid != *table_uuid
                || existing.head_revision != *expected_head_revision
                || existing.metadata_location != *expected_metadata_location
            {
                return Ok(PlanDecision::Conflict);
            }
            if crate::source::apply::retained::has_source_holds(selected, existing.table_uuid)? {
                return Ok(PlanDecision::Conflict);
            }
            let outcome = ManagedIcebergCatalogOutcome {
                action: 7,
                catalog: intent.catalog.clone(),
                namespace: namespace.clone(),
                table: table.clone(),
                table_uuid: existing.table_uuid,
                namespace_revision: namespace_record.revision,
                head_revision: existing.head_revision,
                metadata_location: String::new(),
            };
            let Some(changes) = identity::plan_drop(selected, &existing, revision)? else {
                return Ok(PlanDecision::Conflict);
            };
            Ok(PlanDecision::Applied { changes, outcome })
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
    provider: &rustls::crypto::CryptoProvider,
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
    if super::read::selected_reader_deadline(&mut selected, target, transport, now)?.is_none() {
        return Ok(None);
    }
    let Some(CatalogCell::Current(descriptor)) = selected.catalog(
        meta_protocol::source::catalog::catalog_current_key(generation, catalog).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if descriptor.name != catalog {
        return Ok(None);
    }
    let implicit_schemas = matches!(descriptor.provider.as_str(), "lance" | "paimon");
    if !implicit_schemas && !serving(&descriptor, tenant) {
        return Ok(None);
    }
    let Some(acl) = load_acl(&mut selected, tenant, principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let acl_view = acl.view(&refs);
    let Ok(privileges) = acl_view.scope_privileges(principal, tenant) else {
        return Ok(None);
    };
    let permitted = |namespace: Option<&str>, privilege: &str| {
        covers_tables(&privileges, catalog, namespace, privilege)
    };
    let inc = &descriptor.incarnation;
    let mut read = ManagedIcebergCatalogRead {
        retained_original: None,
        catalog: catalog.to_owned(),
        catalog_incarnation: inc.clone(),
        catalog_revision: descriptor.revision,
        present: false,
        visible_names: None,
        paimon_schema: None,
        namespaces: vec![],
        tables: vec![],
    };
    let parent_key =
        |name: &str| namespace_key(generation, tenant, catalog, inc, name).map_err(err);
    let projection = match query {
        ManagedIcebergCatalogQuery::VisibleNamespaces {
            authorization_revision,
        } => Some((*authorization_revision, None)),
        ManagedIcebergCatalogQuery::VisibleTables {
            authorization_revision,
            namespace,
        } => {
            if namespace == VisibleNames::RESERVED {
                return Ok(None);
            }
            Some((*authorization_revision, Some(namespace.clone())))
        }
        _ => None,
    };
    if let Some((revision, namespace)) = projection {
        if selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(revision))
        {
            return Ok(None);
        }
        read.visible_names = Some(VisibleNames {
            namespace,
            authorization_revision: revision,
            names: Vec::new(),
        });
    }
    if implicit_schemas && !matches!(query, ManagedIcebergCatalogQuery::PaimonDrop { .. } | ManagedIcebergCatalogQuery::PaimonSchema { .. } | ManagedIcebergCatalogQuery::PaimonReader { .. } | ManagedIcebergCatalogQuery::PaimonQualityReader { .. } | ManagedIcebergCatalogQuery::PaimonPrivateDataset { .. } | ManagedIcebergCatalogQuery::PaimonPrivateWriter { .. } | ManagedIcebergCatalogQuery::PaimonPrivateDatasetCreate { .. }) {
        // Only the names-only SQL projection is common across formats.
        let Some(names) = read.visible_names.as_mut() else {
            return Ok(None);
        };
        if !super::table::names::visible_names(
            &mut selected,
            &descriptor,
            tenant,
            &privileges,
            names,
        )? {
            return Ok(None);
        }
        read.present = true;
        read.require_bounds().map_err(err)?;
        return Ok(Some(read));
    }
    match query {
        ManagedIcebergCatalogQuery::PaimonPrivateDatasetCreate {namespace,table,snapshot,owner,query_id}=>{
            use super::table::declaration::private_enrollment::{original,active};
            let Some(cut)=original(&mut selected,&descriptor,tenant,&privileges,namespace,table,
                    &acl.direct_roles,*snapshot,owner)? else{return Ok(None)};
            if !active(&mut selected,&cut,principal,query_id,owner,transport.certificate_sha256,transport.enrollment_revision,target,now)? {return Ok(None)}
            if selected.table_cell::<SourceCell>(cut.grant.key.key(generation).map_err(err)?)?.is_some() || selected.exhausted {return Ok(None)}
            read.paimon_schema=Some(cut.schema);read.present=true;
        }
        ManagedIcebergCatalogQuery::RetainedOriginal(q) => {
            if q.validate().is_err() || q.catalog_incarnation!=descriptor.incarnation || q.catalog_revision!=descriptor.revision
                || !permitted(Some(&q.namespace),"SELECT") {return Ok(None);}
            let Some(t)=identity::resolve(&mut selected,tenant,catalog,inc,descriptor.revision,&q.namespace,&q.table,None)?
                else{return Ok(None)};
            let Some(proof)=retained_original::read(&mut selected,&acl,principal,&descriptor,t,q,target,now,provider)?
                else{return Ok(None)};
            read.present=true;read.retained_original=Some(Box::new(proof));
        }
        ManagedIcebergCatalogQuery::PaimonPrivateWriter { namespace, table, query_id, purpose } => {
            use super::table::declaration::private_writer::{observed_parent, Issuer};
            let Some(schema) = observed_parent(&mut selected, tenant, principal, catalog, &descriptor.incarnation,
                    descriptor.revision, namespace, table, query_id, Issuer::Coordinator(transport), target, now, *purpose)?
                else { return Ok(None); };
            read.paimon_schema = Some(schema);
            read.present = true;
        }
        ManagedIcebergCatalogQuery::PaimonPrivateDataset { namespace, table, owner, purpose } => {
            let Some(schema) = super::table::declaration::private_dataset::authorized(
                &mut selected, &descriptor, tenant, &privileges, namespace, table, &acl.direct_roles,
                *purpose, owner, now,
            )? else { return Ok(None); };
            read.paimon_schema = Some(schema);
            read.present = true;
        }
        ManagedIcebergCatalogQuery::PaimonQualityReader { request, revision, pin, purpose } => {
            let intent = &request.original;
            if intent.table.catalog != catalog || intent.table.tenant != tenant || intent.actor.principal != principal
                || intent.incarnation != descriptor.incarnation || intent.catalog_revision != descriptor.revision {
                return Ok(None);
            }
            let Some((at, original)) = super::apply::paimon_quality_reader::current(
                    &mut selected, request, target, transport, now, provider)? else { return Ok(None); };
            if at != *revision || original.digest().map_err(err)? != *pin { return Ok(None); }
            let Some(schema) = super::table::declaration::authorized(&mut selected, &descriptor, tenant, &privileges,
                &intent.table.schema, &intent.table.table, &acl.direct_roles, *purpose)? else { return Ok(None); };
            let original = original.source;
            if !schema.raw_read || schema.declaration.uuid != intent.uuid || schema.schema_sha256 != original.schema_sha256
                || !schema.publication.as_ref().is_some_and(|p| p.snapshot == intent.snapshot && p.applied == original.head_revision
                    && p.reference == original.reference && p.request_sha256 == original.request_sha256
                    && p.membership == original.membership_sha256) { return Ok(None); }
            read.paimon_schema = Some(schema);
            read.present = true;
        }
        ManagedIcebergCatalogQuery::PaimonReader { request, revision, pin, purpose } => {
            let intent = request.as_ref();
            if intent.table.catalog != catalog || intent.table.tenant != tenant || intent.actor.principal != principal
                || intent.incarnation != descriptor.incarnation || intent.catalog_revision != descriptor.revision
                || transport.certificate_sha256 != intent.owner.coordinator_certificate_sha256
                || transport.enrollment_revision != intent.owner.coordinator_enrollment_revision
                || selected.ddl_owner(&intent.owner, target, now)?.is_none() { return Ok(None); }
            let Some(admission) = selected.admission(intent.owner.execution_id.as_bytes())? else { return Ok(None); };
            if admission.owner != intent.actor || admission.expires_at <= now { return Ok(None); }
            let Some((at, original)) = super::apply::paimon_reader::current(&mut selected, intent)? else { return Ok(None); };
            if at != *revision || original.digest().map_err(err)? != *pin { return Ok(None); }
            let Some(schema) = super::table::declaration::authorized(&mut selected, &descriptor, tenant, &privileges,
                &intent.table.schema, &intent.table.table, &acl.direct_roles, *purpose)? else { return Ok(None); };
            if !schema.raw_read || schema.declaration.uuid != intent.uuid || schema.schema_sha256 != original.schema_sha256
                || !schema.publication.as_ref().is_some_and(|p| p.snapshot == intent.snapshot && p.applied == original.head_revision
                    && p.reference == original.reference && p.request_sha256 == original.request_sha256
                    && p.membership == original.membership_sha256) { return Ok(None); }
            read.paimon_schema = Some(schema);
            read.present = true;
        }
        ManagedIcebergCatalogQuery::PaimonDrop { namespace, table, authorization_revision, include_published, rename_table } => {
            use super::table::declaration;
            use meta_protocol::source::{acl::TableIdentity, publication::source_head_identity_key};
            if !declaration::drop_scope(&descriptor, tenant)
                || (*rename_table && !*include_published)
                || !permitted(Some(namespace), if *rename_table { "RENAME_TABLE" } else { "DROP" })
                || namespace == VisibleNames::RESERVED || VisibleNames::reserved_table(table)
                || selected.acl(AclIdentity::AuthorizationRevision)?
                    != Some(AclCell::AuthorizationRevision(*authorization_revision))
            {
                return Ok(None);
            }
            let name = TableIdentity { tenant: tenant.to_owned(), catalog: catalog.to_owned(),
                schema: namespace.clone(), table: table.clone() };
            let key = source_head_identity_key(generation, &name, inc).map_err(err)?;
            if selected.source(key)?.is_some() {
                let Some(mut original) = declaration::resolve(
                    &mut selected, &descriptor, &name, *authorization_revision,
                )? else { return Ok(None) };
                if *include_published {
                    original.drop_head = declaration::drop_head(&mut selected, &original)?;
                } else if !declaration::unpublished(&mut selected, &original.declaration.uuid)? {
                    return Ok(None);
                }
                read.present = true;
                read.paimon_schema = Some(original);
            } else if selected.exhausted {
                return Ok(None);
            }
        }
        ManagedIcebergCatalogQuery::PaimonSchema {
            namespace,
            table,
            purpose,
        } => {
            let Some(schema) = super::table::declaration::authorized(
                &mut selected,
                &descriptor,
                tenant,
                &privileges,
                namespace,
                table,
                &acl.direct_roles,
                *purpose,
            )?
            else {
                return Ok(None);
            };
            read.paimon_schema = Some(schema);
            read.present = true;
        }
        ManagedIcebergCatalogQuery::ListNamespaces
        | ManagedIcebergCatalogQuery::VisibleNamespaces { .. } => {
            if !permitted(None, "SHOW_SCHEMAS") {
                return Ok(None);
            }
            read.present = true;
            scan(
                &selected,
                namespace_prefix(generation, tenant, catalog, inc).map_err(err)?,
                |_, cell, _| {
                    let SourceCell::ManagedIcebergNamespace(value) = cell else {
                        return Err(err("invalid managed Iceberg namespace roster entry"));
                    };
                    if value.catalog_revision > descriptor.revision {
                        return Err(err("managed Iceberg namespace ahead of selected catalog"));
                    }
                    if !permitted(Some(&value.namespace), "SHOW_SCHEMAS") {
                        return Ok(());
                    }
                    if let Some(projection) = &mut read.visible_names {
                        if value.namespace != VisibleNames::RESERVED
                            && permitted(Some(&value.namespace), "SELECT")
                        {
                            projection.names.push(value.namespace);
                        }
                    } else {
                        read.namespaces.push(*value);
                    }
                    Ok(())
                },
            )?;
        }
        ManagedIcebergCatalogQuery::Namespace { namespace } => {
            if !permitted(None, "SHOW_SCHEMAS") || !permitted(Some(namespace), "SHOW_SCHEMAS") {
                return Ok(None);
            }
            if let Some(value) =
                decode_namespace(&mut selected, parent_key(namespace)?, descriptor.revision)?
            {
                read.present = true;
                read.namespaces.push(value);
            }
        }
        ManagedIcebergCatalogQuery::ListTables { namespace }
        | ManagedIcebergCatalogQuery::VisibleTables { namespace, .. } => {
            if !permitted(Some(namespace), "SHOW_TABLES") {
                return Ok(None);
            }
            if decode_namespace(&mut selected, parent_key(namespace)?, descriptor.revision)?
                .is_some()
            {
                read.present = true;
                let include_pointers = permitted(Some(namespace), "SELECT");
                scan(
                    &selected,
                    table_prefix(generation, tenant, catalog, inc, namespace).map_err(err)?,
                    |version, cell, bytes| {
                        let SourceCell::ManagedIcebergTable(value) = cell else {
                            return Err(err("invalid managed Iceberg table roster entry"));
                        };
                        if value.catalog_revision > descriptor.revision {
                            return Err(err("managed Iceberg roster is newer than catalog"));
                        }
                        // The table roster includes native pointers, not just names.
                        if include_pointers {
                            for index in identity::indexes(value.identity()) {
                                let key = index.key(generation).map_err(err)?;
                                let raw = view
                                    .read(Family::State, &key)
                                    .map_err(err)?
                                    .ok_or_else(|| err("missing managed Iceberg roster index"))?;
                                charge(&selected, bytes, key.len(), raw.len())?;
                                if SourceCell::decode_at(&raw, applied)? != (version, index) {
                                    return Err(err("managed Iceberg roster index mismatch"));
                                }
                            }
                            if let Some(projection) = &mut read.visible_names {
                                if !VisibleNames::reserved_table(&value.table) {
                                    projection.names.push(value.table);
                                }
                            } else {
                                read.tables.push(*value);
                            }
                        }
                        Ok(())
                    },
                )?;
            } else if read.visible_names.is_some() {
                // A missing parent is not an authorized empty namespace.
                return Ok(None);
            }
        }
        ManagedIcebergCatalogQuery::Table { .. } | ManagedIcebergCatalogQuery::TableById { .. } => {
            let binding;
            let (namespace, table, uuid) = match query {
                ManagedIcebergCatalogQuery::Table { namespace, table } => (namespace, table, None),
                ManagedIcebergCatalogQuery::TableById { table_uuid } => {
                    let key = table_uuid_key(generation, *table_uuid).map_err(err)?;
                    let Some((_, SourceCell::IcebergUuid(identity))) =
                        selected.table_cell::<SourceCell>(key)?
                    else {
                        return Ok(None);
                    };
                    let IcebergIdentity::Current {
                        binding: current, ..
                    } = *identity
                    else {
                        return Ok(None);
                    };
                    if current.tenant != tenant
                        || current.catalog != catalog
                        || current.catalog_incarnation != *inc
                    {
                        return Ok(None);
                    }
                    binding = current;
                    (&binding.namespace, &binding.table, Some(*table_uuid))
                }
                _ => unreachable!(),
            };
            if !permitted(Some(namespace), "SELECT") {
                return Ok(None);
            }
            if let Some(value) = identity::resolve(
                &mut selected,
                tenant,
                catalog,
                inc,
                descriptor.revision,
                namespace,
                table,
                uuid,
            )? {
                read.present = true;
                read.tables.push(value);
            }
        }
    }
    if selected.exhausted {
        return Ok(None);
    }
    read.require_query_bounds(tenant, query).map_err(err)?;
    Ok(Some(read))
}

fn charge(
    selected: &Selected<'_, '_>,
    bytes: &mut usize,
    key: usize,
    value: usize,
) -> io::Result<()> {
    *bytes = bytes
        .checked_add(key)
        .and_then(|n| n.checked_add(value))
        .filter(|n| *n <= selected.max_bytes)
        .ok_or_else(|| err("managed Iceberg roster exceeded selected bytes"))?;
    Ok(())
}

/// Stream ordered rows in this read cut. The physical rows visited are
/// bounded even when a principal can only see a few of the table pointers.
fn scan(
    selected: &Selected<'_, '_>,
    prefix: Vec<u8>,
    mut visit: impl FnMut(u64, SourceCell, &mut usize) -> io::Result<()>,
) -> io::Result<()> {
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut bytes = selected.bytes;
    let mut count = 0;
    loop {
        let page = cursor
            .next_page(SOURCE_PAGE_RECORDS, SOURCE_PAGE_BYTES)
            .map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("managed Iceberg roster scan made no progress"));
        }
        for record in page.records {
            count += 1;
            if count > MAX_LIST_RECORDS || !record.key.starts_with(&prefix) {
                return Err(err("managed Iceberg roster exceeded selected range"));
            }
            charge(selected, &mut bytes, record.key.len(), record.value.len())?;
            let (version, cell) = SourceCell::decode_at(&record.value, selected.applied)?;
            prior(version, selected.previous)?;
            if cell.key(selected.generation).map_err(err)? != record.key {
                return Err(err("managed Iceberg roster key/body mismatch"));
            }
            visit(version, cell, &mut bytes)?;
        }
        if !page.has_more {
            return Ok(());
        }
    }
}
