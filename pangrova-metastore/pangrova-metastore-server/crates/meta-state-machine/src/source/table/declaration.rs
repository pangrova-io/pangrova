// SPDX-License-Identifier: Apache-2.0
//! Resolve one unpublished Paimon declaration. All observation purposes
//! must observe the same original reservations and the same latest schema.
use super::{err, Selected};
use meta_protocol::{
    managed::{
        format::{ManagedFormat, NativeNameIndex},
        iceberg::{ManagedPaimonSchemaRead, PaimonSchemaPurpose, VisibleNames},
    },
    source::{
        acl::{AclCell, AclIdentity, ScopePrivileges, TableIdentity},
        catalog::{catalog_current_key, CatalogCell, CatalogDescriptor},
        paimon::{evolution_key, retirement, PaimonCell, PaimonDeclaration},
        publication::{source_head_identity_key, SourceCell},
    },
};
use std::io;
pub(in crate::source) mod private_dataset;
pub(in crate::source) mod private_enrollment;
pub(in crate::source) mod private_writer;

struct PrivateCut {
    uuid: [u8; 16],
    historical: CatalogDescriptor,
}


/// The elected worker and final write gate must use the same authorization and
/// the same declaration checks. No name binding alone is an append permission.
pub(in crate::source) fn append_parent(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
    catalog_name: &str,
    incarnation: &str,
    revision: u64,
    namespace: &str,
    table: &str,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    current_parent(selected, tenant, principal, catalog_name, incarnation, revision,
        namespace, table, PaimonSchemaPurpose::Append)
}

pub(in crate::source) fn current_parent(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
    catalog_name: &str,
    incarnation: &str,
    revision: u64,
    namespace: &str,
    table: &str,
    purpose: PaimonSchemaPurpose,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    let key = catalog_current_key(selected.generation, catalog_name).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
        return Ok(None);
    };
    if catalog.name != catalog_name
        || catalog.provider != "paimon"
        || catalog.incarnation != incarnation
        || catalog.revision != revision
    {
        return Ok(None);
    }
    let Some(owned) = crate::source::load_acl(selected, tenant, principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(privileges) = owned.view(&refs).scope_privileges(principal, tenant) else {
        return Ok(None);
    };
    authorized(
        selected,
        &catalog,
        tenant,
        &privileges,
        namespace,
        table,
        &owned.direct_roles,
        purpose,
    )
}

pub(in crate::source) fn authorized(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    tenant: &str,
    privileges: &ScopePrivileges<'_>,
    namespace: &str,
    table: &str,
    subject: &meta_protocol::source::acl::DirectRoleAssignments,
    purpose: PaimonSchemaPurpose,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    authorized_at(selected, catalog, tenant, privileges, namespace, table, subject, purpose, None)
}

fn authorized_at(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    tenant: &str,
    privileges: &ScopePrivileges<'_>,
    namespace: &str,
    table: &str,
    subject: &meta_protocol::source::acl::DirectRoleAssignments,
    purpose: PaimonSchemaPurpose,
    held: Option<&PrivateCut>,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    // Name-only grants cannot follow a different table UUID into a reused name.
    let required: &[&str] = match purpose {
        PaimonSchemaPurpose::Read | PaimonSchemaPurpose::Dataset(_) | PaimonSchemaPurpose::Describe | PaimonSchemaPurpose::Publication { .. } => &["SELECT"],
        PaimonSchemaPurpose::Alter => &["ALTER"],
        PaimonSchemaPurpose::Append => &["SELECT", "ALTER", "INSERT"],
    };
    if catalog.provider != "paimon"
        || required.iter().any(|privilege| {
            privileges
                .require(&catalog.name, Some(namespace), None, privilege)
                .is_err()
        })
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let target = TableIdentity {
        tenant: tenant.to_owned(),
        catalog: catalog.name.clone(),
        schema: namespace.to_owned(),
        table: table.to_owned(),
    };
    let Some(mut value) = resolve_at(selected, catalog, &target, revision, held)? else {
        return Ok(None);
    };
    if let PaimonSchemaPurpose::Publication {
        table_uuid,
        authorization_revision,
        ordinal,
        reference,
        retained,
    } = purpose
    {
        if value.declaration.uuid != table_uuid || revision != authorization_revision {
            return Ok(None);
        }
        let Some(page) = publication(selected, &value, ordinal, Some(reference), retained)? else {
            return Ok(None);
        };
        value.publication = Some(page);
    } else if let PaimonSchemaPurpose::Dataset(snapshot) = purpose {
        let Some(summary) = publication(selected, &value, 0, None, Some(snapshot))? else {
            return Ok(None);
        };
        value.publication = Some(summary);
    } else if !unpublished(selected, &value.declaration.uuid)? {
        if purpose == PaimonSchemaPurpose::Alter || selected.exhausted {
            return Ok(None);
        }
        let Some(summary) = publication(selected, &value, 0, None, None)? else {
            return Ok(None);
        };
        value.publication = Some(summary);
    }
    if matches!(purpose, PaimonSchemaPurpose::Read | PaimonSchemaPurpose::Dataset(_)
        | PaimonSchemaPurpose::Publication { retained: Some(_), .. }) {
        // A restricted cell is additional to role grants and never falls back to the
        // whole-table cell when its binding or schema digest is stale.
        let restricted_id = AclIdentity::PaimonRestrictedRead(
            target.clone(),
            catalog.incarnation.clone(),
            subject.principal.clone(),
        );
        // A→B→A has the same UUID and schema, but a new binding. A first-occupant
        // signature consumed by a prior binding cannot authorize the new one.
        let restricted = selected.acl_record(restricted_id)?;
        if let Some((claimed_at, AclCell::PaimonRestrictedRead(p))) = restricted {
            if (value.publication.is_none() && purpose != PaimonSchemaPurpose::Read)
                || value.binding_revision.is_some_and(|at| at != claimed_at)
                || p.table != target
                || p.claimed != Some((value.declaration.uuid, value.schema_sha256))
                || p.catalog_revision != catalog.revision
                || p.catalog_incarnation != catalog.incarnation
                || p.authorization_revision != revision
                || p.principal != subject.principal
                || p.direct_roles != subject.roles
                || p.fingerprint != value.fingerprint
                || selected.exhausted
            {
                return Ok(None);
            }
            value.read_policy = Some(meta_protocol::managed::iceberg::ManagedPaimonReadPolicy {
                row_filter: p.row_filter.clone(),
                columns: p.columns.clone(),
            });
            value.raw_read = true;
        } else {
            let id = AclIdentity::PaimonRead(target.clone(), catalog.incarnation.clone());
            let Some((claimed_at, AclCell::PaimonRead(p))) = selected.acl_record(id)? else {
                return Ok(None);
            };
            // Only a current foreground READ may observe an authentically unpublished declaration.
            // Dataset and retained page requests still require a real, accepted publication.
            if (value.publication.is_none() && purpose != PaimonSchemaPurpose::Read)
                || value.binding_revision.is_some_and(|at| at != claimed_at)
                || p.table != target
                || p.claimed != Some((value.declaration.uuid, value.schema_sha256))
                || p.catalog_revision != catalog.revision
                || p.catalog_incarnation != catalog.incarnation
                || p.authorization_revision != revision
                || p.principal != subject.principal
                || p.direct_roles != subject.roles
                || p.fingerprint != value.fingerprint
                || selected.exhausted
            {
                return Ok(None);
            }
            value.raw_read = true;
        }
    }
    Ok(Some(value))
}

pub(in crate::source) fn drop_scope(catalog: &CatalogDescriptor, tenant: &str) -> bool {
    use meta_protocol::{
        managed::format::ManagedNativeAuthority,
        source::catalog::{CatalogState, CatalogType, DeploymentUse},
    };
    catalog.provider == "paimon"
        && matches!(&catalog.native_format_owner, Some(ManagedNativeAuthority::InternalMetaManaged { .. }))
        && catalog.catalog_type == CatalogType::Connector
        && catalog.deployment_use == DeploymentUse::Serving
        && catalog.state == CatalogState::Active
        && (catalog.allowed_tenants.is_empty() || catalog.allowed_tenants.iter().any(|t| t == tenant))
}

pub(in crate::source) fn unpublished(
    selected: &mut Selected<'_, '_>,
    uuid: &[u8; 16],
) -> io::Result<bool> {
    let key = meta_protocol::source::paimon::publication::head_key(selected.generation, uuid)
        .map_err(err)?;
    Ok(selected.source(key)?.is_none() && !selected.exhausted)
}

/// The current pointer and exact immutable accepted version must agree at one revision.
/// A budget failure, malformed row or missing version is never an unpublished table.
pub(in crate::source) fn drop_head(
    selected: &mut Selected<'_, '_>,
    schema: &ManagedPaimonSchemaRead,
) -> io::Result<Option<meta_protocol::source::paimon::retirement::PublishedHead>> {
    use meta_protocol::source::paimon::{publication, retirement::PublishedHead};
    let g = selected.generation;
    let uuid = schema.declaration.uuid;
    let key = publication::head_key(g, &uuid).map_err(err)?;
    let Some((applied, row)) = selected.table_cell::<SourceCell>(key)? else {
        if selected.exhausted {
            return Err(err("incomplete Paimon DROP observation"));
        }
        return Ok(None);
    };
    let SourceCell::PaimonPointer(pointer) = row else {
        return Err(err("invalid Paimon DROP pointer"));
    };
    if pointer.uuid != uuid || applied <= schema.schema_revision {
        return Err(err("Paimon DROP pointer differs from declaration"));
    }
    let (at, row) = selected.table_cell::<SourceCell>(pointer.version(g).map_err(err)?)?
        .ok_or_else(|| err("missing Paimon DROP version"))?;
    let accepted = publication::version(&row).map_err(err)?;
    if at != applied || accepted.pointer != pointer || selected.exhausted {
        return Err(err("Paimon DROP version differs from pointer"));
    }
    Ok(Some(PublishedHead {
        applied,
        snapshot: pointer.snapshot,
        reference: pointer.reference,
        digest: pointer.digest,
    }))
}

/// The name range and point lookup use the same reverse proof. The declared name
/// is immutable even after moving across schemas or moving back to that name.
pub(super) fn bound_name<'a>(
    selected: &mut Selected<'_, '_>,
    at: u64,
    cell: &'a PaimonCell,
) -> io::Result<Option<(&'a PaimonDeclaration, &'a TableIdentity)>> {
    let (declaration, name, renamed) = match cell {
        PaimonCell::Declaration(d) => (d, &d.table, false),
        PaimonCell::Binding(d, name) => (d, name, true),
        _ => return Err(err("invalid Paimon name binding")),
    };
    if declaration.table.tenant != name.tenant || declaration.table.catalog != name.catalog {
        return Err(err("Paimon name outside its original tenant or catalog"));
    }
    let g = selected.generation;
    let reverse = selected.table_cell::<SourceCell>(
        retirement::current_name_key(g, declaration.uuid).map_err(err)?)?;
    if selected.exhausted { return Ok(None); }
    match reverse {
        None if !renamed => {}
        Some((revision, SourceCell::Paimon(peer))) if renamed && revision == at
            && matches!(peer.as_ref(), PaimonCell::CurrentName(d, n) if d == declaration && n == name) => {}
        _ => return Err(err("Paimon name and UUID bindings disagree")),
    }
    if selected.table_cell::<SourceCell>(
        retirement::retired_key(g, declaration.uuid).map_err(err)?)?.is_some() {
        return Err(err("retired Paimon identity remains bound"));
    }
    if selected.exhausted { return Ok(None); }
    Ok(Some((declaration, name)))
}

/// After the caller verifies privileges in this cut, resolve the exact name
/// and the original UUID and root indexes at one creation revision.
pub(in crate::source) fn resolve(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    table: &TableIdentity,
    authorization_revision: u64,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    resolve_at(selected, catalog, table, authorization_revision, None)
}

fn resolve_at(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    table: &TableIdentity,
    authorization_revision: u64,
    held: Option<&PrivateCut>,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    if table.catalog != catalog.name
        || table.schema == VisibleNames::RESERVED
        || VisibleNames::reserved_table(&table.table)
        || catalog.provider != "paimon"
    {
        return Ok(None);
    }
    let generation = selected.generation;
    let key = source_head_identity_key(generation, table, &catalog.incarnation).map_err(err)?;
    let Some((bound_at, SourceCell::Paimon(value))) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let Some((bound, name)) = bound_name(selected, bound_at, &value)? else {
        return Ok(None);
    };
    if name != table { return Ok(None); }
    let renamed = matches!(value.as_ref(), PaimonCell::Binding(..));
    let identity = bound.identity();
    let projection = match held {
        None => identity.require_catalog_projection(ManagedFormat::Paimon, catalog),
        Some(owner) if !renamed && owner.uuid == bound.uuid =>
            identity.require_private_paimon_projection(catalog, &owner.historical),
        Some(_) => return Ok(None),
    };
    if projection.is_err() {
        return Ok(None);
    }
    let schema_key = bound.schema_key(generation).map_err(err)?;
    let Some((created, SourceCell::Paimon(initial))) =
        selected.table_cell::<SourceCell>(schema_key)?
    else {
        return Ok(None);
    };
    let PaimonCell::Schema(declaration, body, reference_revision) = *initial else {
        return Err(err("invalid Paimon schema binding"));
    };
    let valid_revision = if renamed { created < bound_at } else { created == bound_at };
    if declaration.as_ref() != bound || !valid_revision {
        return Err(err("Paimon schema does not match its original declaration"));
    }
    for reservation in NativeNameIndex::for_head(&identity, ManagedFormat::Paimon).map_err(err)? {
        let expected = PaimonCell::Reservation(reservation);
        let key = expected.key(generation).map_err(err)?;
        let Some((version, SourceCell::Paimon(cell))) = selected.table_cell::<SourceCell>(key)?
        else {
            return Ok(None);
        };
        if version != created || *cell != expected {
            return Err(err("Paimon declaration reservation mismatch"));
        }
    }
    let declaration_sha256 = declaration.commitment().map_err(err)?;
    let key = evolution_key(generation, declaration.uuid).map_err(err)?;
    let (schema_revision, schema_id, fingerprint, schema_sha256, schema_json) =
        match selected.table_cell::<SourceCell>(key)? {
            Some((version, SourceCell::PaimonEvolution(next))) if version > created => {
                next.require_parent(&declaration).map_err(err)?;
                (
                    version,
                    1,
                    next.fingerprint,
                    next.schema_sha256,
                    next.schema_json,
                )
            }
            Some(_) => return Err(err("Paimon evolution belongs to a different declaration")),
            // A budget failure does not prove absence of an evolution.
            None if selected.exhausted => return Ok(None),
            None => (
                created,
                0,
                declaration.fingerprint,
                declaration.schema_sha256,
                body,
            ),
        };
    Ok(Some(ManagedPaimonSchemaRead {
        current_name: table.clone(),
        binding_revision: renamed.then_some(bound_at),
        drop_head: None,
        raw_read: false,
        read_policy: None,
        publication: None,
        schema_revision,
        declaration,
        declaration_sha256,
        reference_revision,
        schema_id,
        fingerprint,
        schema_sha256,
        schema_json,
        authorization_revision,
    }))
}

/// Every continuation re-enters the target ACL and selects its own same-cut
/// immutable request chunk and object references, never a current provider key.
fn publication(
    selected: &mut Selected<'_, '_>,
    schema: &ManagedPaimonSchemaRead,
    ordinal: u32,
    reference: Option<[u8; 16]>,
    retained: Option<u64>,
) -> io::Result<Option<meta_protocol::source::paimon::publication::Page>> {
    use meta_protocol::source::paimon::publication::{self as model, Action, Page};
    let g = selected.generation;
    let d = &schema.declaration;
    let key = model::head_key(g, &d.uuid).map_err(err)?;
    let Some((point, SourceCell::PaimonPointer(pointer))) =
        selected.table_cell::<SourceCell>(key)?
    else {
        return Ok(None);
    };
    let snapshot = retained.unwrap_or(pointer.snapshot);
    if snapshot == 0 || snapshot > pointer.snapshot || pointer.uuid != d.uuid {
        return Ok(None);
    }
    let key = model::version_key(g, &d.uuid, snapshot).map_err(err)?;
    let Some((applied, head)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let version = model::version(&head).map_err(err)?;
    if version.pointer.uuid != d.uuid || version.pointer.snapshot != snapshot
        || if snapshot == pointer.snapshot {
            applied != point || version.pointer != pointer
        } else {
            applied >= point
        }
    {
        return Err(err("Paimon pointer differs from its accepted version"));
    }
    let published = version.pointer.reference;
    let commit = version.commit;
    let Some(membership) = commit.membership else {
        return Ok(None);
    };
    if reference.is_some_and(|r| r != published.0)
        || applied <= schema.schema_revision
        || commit.parent_snapshot == 0 && commit.parent != schema.reference_revision
    {
        return Ok(None);
    }
    if let SourceCell::PaimonPublication(value) = &head {
        let query = &value.original.query;
        if query.scope.target.table_uuid != d.uuid
            || query.expected_head_revision < schema.schema_revision
            || query.expected_head_revision >= applied
        {
            return Ok(None);
        }
    }
    let chunks = (commit.request_size as usize).div_ceil(model::CHUNK);
    let pos = ordinal as usize;
    if pos >= chunks.max(commit.slots.len().div_ceil(model::PAGE_MEMBERS)) {
        return Ok(None);
    }
    let mut page = Page {
        ordinal,
        reference: published,
        parent: commit.parent,
        snapshot,
        applied,
        compact: version.compact.is_some(),
        fingerprint: version.fingerprint,
        membership,
        request_sha256: commit.request_sha256,
        request_size: commit.request_size,
        member_count: commit.slots.len() as u32,
        chunk: Vec::new(),
        members: Vec::new(),
    };
    if reference.is_none() {
        // DESCRIBE exposes no SDK request, versioned object name or file contents.
        return Ok(Some(page));
    }
    if pos < chunks {
        use meta_protocol::source::compaction::paimon::{part_key, Evidence};
        let key = match version.compact {
            Some(id) => part_key(g, id, ordinal + 1),
            None => model::chunk_key(g, &version.fingerprint, ordinal),
        }
        .map_err(err)?;
        let Some((at, chunk)) = selected.table_cell::<SourceCell>(key)? else {
            return Ok(None);
        };
        if at >= applied {
            return Ok(None);
        }
        let bytes = match (&head, &chunk) {
            (SourceCell::PaimonPublication(original), SourceCell::PaimonPublication(part))
                if original.original.query == part.original.query
                    && original.original.rule_revision == part.original.rule_revision
                    && original.original.parent_snapshot == part.original.parent_snapshot =>
            {
                let Action::Chunk(n, bytes) = &part.original.action else {
                    return Ok(None);
                };
                if *n != ordinal {
                    return Ok(None);
                }
                bytes
            }
            _ => {
                let Some(part) = model::maintenance(&chunk) else {
                    return Ok(None);
                };
                let Evidence::Chunk(n, bytes) = &part.value else {
                    return Ok(None);
                };
                if Some(&part.id) != version.compact
                    || part.fingerprint != version.fingerprint
                    || part.parent_snapshot != commit.parent_snapshot
                    || *n != ordinal + 1
                {
                    return Ok(None);
                }
                bytes
            }
        };
        if bytes.len() != (commit.request_size as usize - pos * model::CHUNK).min(model::CHUNK) {
            return Ok(None);
        }
        page.chunk = bytes.clone();
    }
    for id in commit
        .slots
        .iter()
        .skip(pos * model::PAGE_MEMBERS)
        .take(model::PAGE_MEMBERS)
    {
        let key = model::slot_key(g, id).map_err(err)?;
        let Some((at, cell)) = selected.table_cell::<SourceCell>(key)? else {
            return Ok(None);
        };
        if at >= applied {
            return Ok(None);
        }
        let Some(object) = model::object(&cell, &d.uuid) else {
            return Ok(None);
        };
        page.push(object).map_err(err)?;
    }
    Ok((!selected.exhausted).then_some(page))
}

#[cfg(test)]
mod tests;
