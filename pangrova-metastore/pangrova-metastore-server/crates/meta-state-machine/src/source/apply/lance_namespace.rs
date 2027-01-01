// SPDX-License-Identifier: Apache-2.0
//! The same authorized read cut binds a Lance schema, its incarnation and any selected name.
pub(in crate::source) mod binding;
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        catalog::{CatalogDescriptor, CatalogState, CatalogType, DeploymentUse},
        lance::{self, namespace::{Change as Action, Intent, Name, Namespace, Purpose, Lookup, Observed, Binding}, Slot},
    },
};

impl crate::source::table::LogicalRow for Namespace {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![SourceCell::LanceNamespace(Box::new(self.clone()))]
    }
}

fn current(
    selected: &mut Selected<'_, '_>,
    name: &Name,
    revision: u64,
) -> io::Result<Option<CatalogDescriptor>> {
    let Some(CatalogCell::Current(c)) = selected.catalog(
        catalog::catalog_current_key(selected.generation, &name.catalog).map_err(err)?,
    )? else { return Ok(None) };
    Ok((c.name == name.catalog
        && c.incarnation == name.incarnation
        && c.revision == revision
        && c.catalog_type == CatalogType::Connector
        && c.provider == "lance"
        && c.state == CatalogState::Active
        && c.deployment_use == DeploymentUse::Serving
        && (c.allowed_tenants.is_empty() || c.allowed_tenants.contains(&name.tenant)))
        .then_some(c))
}

pub(in crate::source) fn read(selected: &mut Selected<'_, '_>, name: &Name) -> io::Result<Option<Box<Namespace>>> {
    match selected.source(name.key(selected.generation).map_err(err)?)? {
        Some(SourceCell::LanceNamespace(row)) if row.name == *name => Ok(Some(row)),
        None if !selected.exhausted => Ok(None),
        _ => Err(err("invalid Lance namespace observation")),
    }
}

fn may_change(
    selected: &mut Selected<'_, '_>,
    name: &Name,
    principal: &str,
    purpose: Purpose,
) -> io::Result<bool> {
    let Some(acl) = load_acl(selected, &name.tenant, principal)? else { return Ok(false) };
    let refs = acl.refs();
    let view = acl.view(&refs);
    let Ok(rights) = view.scope_privileges(principal, &name.tenant) else { return Ok(false) };
    let check = |schema: Option<&str>, privilege: &str| {
        iceberg::covers_tables(&rights, &name.catalog, schema, privilege)
    };
    Ok(match purpose {
        Purpose::CreateSchema => check(None, "CREATE_SCHEMA") && check(Some(&name.schema), "CREATE_SCHEMA"),
        Purpose::RenameTable => check(Some(&name.schema), "RENAME_TABLE") && check(Some(&name.schema), "CREATE_TABLE"),
        Purpose::DropSchema => check(Some(&name.schema), "DROP_SCHEMA"),
        Purpose::CreateTable => check(Some(&name.schema), "CREATE_TABLE"),
        Purpose::DropEmptyTable | Purpose::DropTable => check(Some(&name.schema), "DROP"),
        Purpose::DescribeTable => false, // The read below uses the exact table, never a DDL grant.
    })
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let purpose = match &intent.change {
        Action::Rename { .. } => Purpose::RenameTable,
        Action::Create => Purpose::CreateSchema,
        Action::Drop => Purpose::DropSchema,
        Action::DropEmpty { .. } => Purpose::DropEmptyTable,
        Action::DropPublished { .. } => Purpose::DropTable,
    };
    let query = intent.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else { return Ok(None) };
    if subject.principal != intent.actor.principal || subject.tenant != intent.name.tenant
        || subject.query_operation_id != query || intent.statement_sha256().ok() != Some(subject.statement_sha256)
        || current(selected, &intent.name, intent.catalog_revision)?.is_none()
        || !may_change(selected, &intent.name, &subject.principal, purpose)?
    {
        return Ok(None);
    }
    statement::authorize(selected, &intent.owner, intent.acceptance_sha256, subject,
        intent.authorization_revision, route, now, provider)
}

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

/// Re-read the same physical reservation, coverage and published version at
/// statement selection and at commit. No DROP operation reads provider objects.
fn published_digest(
    selected: &mut Selected<'_, '_>,
    d: &lance::Declaration,
    created: u64,
    head: &published::SourceHead,
    at: u64,
) -> io::Result<Option<[u8; 32]>> {
    use lance::retention::{Coverage, Live, Origin};
    if d.event_table() || d.source != head.source || d.schema_sha256 != head.schema_sha256
        || head.version == 0 || head.version.checked_add(1) != Some(head.head_revision)
        || at <= created
    {
        return Ok(None);
    }
    let g = selected.generation;
    let uuid = d.source.table_uuid().map_err(err)?;
    let root = Slot::Physical(d.source.clone());
    if selected.table_cell::<SourceCell>(root.key(g).map_err(err)?)?
        != Some((created, SourceCell::LanceDeclaration(Box::new(root)))) {
        return Ok(None);
    }
    let key = Coverage::key_for(g, uuid).map_err(err)?;
    let Some((revision, SourceCell::BlobRetentionCoverage(c))) = selected.table_cell::<SourceCell>(key)?
        else { return Ok(None) };
    if c.declared_revision != created || c.declaration != d.declaration_sha256
        || c.table != uuid || c.allocated != c.accepted {
        return Ok(None);
    }
    if let Some(root) = &head.accepted {
        let key = Origin::key_for(g, uuid, head.version).map_err(err)?;
        let Some((original, SourceCell::BlobRetentionOrigin(o))) = selected.table_cell::<SourceCell>(key)?
            else { return Ok(None) };
        let key = Live::key_for(g, uuid, head.version).map_err(err)?;
        let Some((active, SourceCell::BlobRetentionLive(live))) = selected.table_cell::<SourceCell>(key)?
            else { return Ok(None) };
        let key = published::original_reservation_key(g, &root.membership_id).map_err(err)?;
        let Some(SourceCell::Reservation(r)) = selected.source(key)? else { return Ok(None) };
        if revision != at || original != at || active != at || c.accepted != head.version
            || r.source != d.source || r.candidate != *root || !live.matches(&o, &r).map_err(err)?
        {
            return Ok(None);
        }
    } else if c.accepted != 0 || revision != created
        || lance_declaration::version::committed(selected, head, head.version)?.as_ref() != Some(head)
    {
        return Ok(None);
    }
    let digest = lance::namespace::head_sha256(head, at).map_err(err)?;
    Ok((!selected.exhausted).then_some(digest))
}

impl Transition<'_> {
    /// A catalog-scoped schema owner may create the initial parent in the table batch.
    /// A dropped parent always requires a fresh explicit CREATE SCHEMA.
    pub(super) fn lance_parent(
        &self,
        selected: &mut Selected<'_, '_>,
        original: &lance::Command,
    ) -> Result<Vec<Change>, PlanError> {
        let name = Name::for_source(&original.declaration.source);
        match read(selected, &name)? {
            Some(schema) if schema.live && schema.generation == original.namespace_generation => Ok(vec![]),
            Some(_) => Err(conflict()),
            None if original.namespace_generation == 0 && may_change(selected, &name, &original.actor.principal, Purpose::CreateSchema)? => {
                let row = Namespace {name, generation: self.applied.index, live: true};
                selected.plan_row(None, Some(&row), self.applied.index)?.ok_or_else(conflict)
            }
            None => Err(PlanError::Denied),
        }
    }

    pub(super) fn lance_namespace(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(selected)? { return Ok(replay) }
        let name = &intent.name;
        let before = read(selected, name)?;
        if intent.expected != before.as_ref().map_or(0, |row| row.generation) {
            return Err(conflict());
        }
        let live = before.as_ref().is_some_and(|row| row.live);
        let changes = match &intent.change {
            Action::Create | Action::Drop => {
                if (intent.change == Action::Create) == live {
                    return Err(conflict());
                }
                let prefix = published::source_head_prefix(
                    selected.generation, &name.tenant, &name.catalog, &name.incarnation, Some(&name.schema),
                ).map_err(err)?;
                let mut occupied = false;
                if !selected.table_range::<SourceCell>(&prefix, 1, |_, page| {
                    occupied |= !page.rows.is_empty();
                    Ok(())
                })? || occupied {
                    return Err(conflict());
                }
                let after = Namespace {name: name.clone(), generation: self.applied.index, live: !live};
                selected.plan_row(before.as_deref(), Some(&after), self.applied.index)?.ok_or_else(conflict)?
            }
            Action::DropEmpty {table, uuid, declaration}
            | Action::DropPublished {table, uuid, declaration, ..}
            | Action::Rename {table, uuid, declaration, ..} => {
                if !live { return Err(conflict()) }
                let key = lance::declaration_key(selected.generation, *uuid).map_err(err)?;
                let Some((created, SourceCell::LanceDeclaration(row))) = selected.table_cell::<SourceCell>(key)? else {
                    return Err(conflict());
                };
                let Slot::Document(d) = row.as_ref() else { return Err(conflict()) };
                let logical = meta_protocol::source::acl::TableIdentity {
                    tenant: name.tenant.clone(), catalog: name.catalog.clone(),
                    schema: name.schema.clone(), table: table.clone(),
                };
                let original = binding::select(selected, &logical, &name.incarnation)?.ok_or_else(conflict)?;
                if original.current.name.uuid != *uuid || original.current.head.source != d.source
                    || d.source.deployment_revision != intent.catalog_revision
                    || original.declaration(d)? != *declaration
                    || before.as_ref().is_none_or(|parent| parent.generation > created)
                {
                    return Err(conflict());
                }
                original.change(selected, d, created, &intent.change, self.applied.index)?
            }
        };
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::LanceNamespace(intent.operation_id().map_err(err)?
                    .try_into().map_err(|_| err("invalid Lance namespace operation id"))?),
            },
            entered_now: false,
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub fn read_lance_namespace(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    request: &Lookup,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Observed>> {
    let q = &request.selected;
    let describe = request.change == Purpose::DescribeTable;
    let table_ddl = matches!(request.change, Purpose::DropTable | Purpose::DropEmptyTable | Purpose::RenameTable);
    if !q.by_name() || q.maintenance.is_some() || q.compaction_candidate || q.official_btree.is_some()
        || q.blob_audit.is_some() || q.custody_counts || q.append.is_some() || q.reader.is_some()
        || q.original.is_some() || q.dataset.is_some() || q.protected.is_some() || q.scalar.is_some()
        || q.quality.is_some()
        || (table_ddl || describe) == q.table.table.is_empty()
    {
        return Ok(None);
    }
    let name = Name {
        tenant: q.table.tenant.clone(),
        catalog: q.table.catalog.clone(),
        incarnation: q.catalog_incarnation.clone(),
        schema: q.table.schema.clone(),
    };
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected.coordinator_owner_purpose(
        transport.certificate_sha256,
        transport.enrollment_revision,
        &q.coordinator,
        &q.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )? else { return Ok(None) };
    let Some(catalog) = current(&mut selected, &name, q.catalog_revision)? else { return Ok(None) };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(q.authorization_revision))
        || !describe && !may_change(&mut selected, &name, &q.principal, request.change)?
    {
        return Ok(None);
    }
    if describe {
        use meta_protocol::managed::iceberg::VisibleNames;
        if name.schema.eq_ignore_ascii_case(VisibleNames::RESERVED)
            || VisibleNames::reserved_table(&q.table.table) { return Ok(None); }
        let Some(acl) = load_acl(&mut selected, &name.tenant, &q.principal)? else { return Ok(None) };
        let refs = acl.refs();
        // A grant on a retired name alone cannot disclose a replacement declaration.
        let view = acl.view(&refs);
        let Ok(rights) = view.scope_privileges(&q.principal, &name.tenant) else { return Ok(None) };
        if !iceberg::covers_tables(&rights, &name.catalog, Some(&name.schema), "SELECT")
            || view.require_metadata(&q.principal, &name.tenant, &name.catalog,
                Some(&name.schema), Some(&q.table.table), "SHOW_COLUMNS").is_err() {
            return Ok(None);
        }
    }
    let namespace = read(&mut selected, &name)?;
    let live = namespace.as_ref().is_some_and(|v| v.live);
    let mut table = None;
    let mut description = None;
    if describe {
        if !live { return Ok(None); }
        let key = published::source_head_identity_key(generation, &q.table, &name.incarnation).map_err(err)?;
        let Some(value) = selected.source(key)? else { return Ok(None) };
        let bound;
        let (source, schema, logical) = match &value {
            SourceCell::Head(h) if !selected.pending_event(h)? => (&h.source, h.schema_sha256, &h.source.table),
            SourceCell::EventHead(h) => (&h.source, h.schema, &h.source.table),
            SourceCell::LanceDeclaration(_) => {
                let Some(row) = binding::select(&mut selected, &q.table, &name.incarnation)? else {return Ok(None)};
                bound = row.current;
                (&bound.head.source, bound.head.schema_sha256, &bound.name.table)
            }
            _ => return Ok(None),
        };
        if logical != &q.table || catalog.require_lance_source(
            &source.table, &source.deployment_incarnation, source.deployment_revision, &source.dataset_uri,
        ).is_err() { return Ok(None); }
        let key = lance::declaration_key(generation, source.table_uuid().map_err(err)?).map_err(err)?;
        let Some((revision, SourceCell::LanceDeclaration(row))) = selected.table_cell::<SourceCell>(key)? else {
            return Ok(None);
        };
        let Slot::Document(d) = row.as_ref() else { return Ok(None) };
        if &d.source != source || d.schema_sha256 != schema
            || namespace.as_ref().is_none_or(|ns| ns.generation > revision) {
            return Ok(None);
        }
        description = Some(lance::namespace::Description::project(d).map_err(err)?);
    }
    if table_ddl && live {
        if let Some(original) = binding::select(&mut selected, &q.table, &name.incarnation)? {
            let head = &original.current.head;
            let at = original.current.published;
            if head.source.deployment_revision != q.catalog_revision
                || head.source.deployment_incarnation != name.incarnation
            {
                return Ok(None);
            }
            let uuid = head.source.table_uuid().map_err(err)?;
            let key = lance::declaration_key(generation, uuid).map_err(err)?;
            let Some((created, SourceCell::LanceDeclaration(row))) = selected.table_cell::<SourceCell>(key)?
                else { return Ok(None) };
            let Slot::Document(d) = row.as_ref() else { return Ok(None) };
            if d.source != head.source || d.event_table()
                || namespace.as_ref().is_none_or(|ns| ns.generation > created)
            {
                return Ok(None);
            }
            let head_sha256 = if request.change != Purpose::DropEmptyTable && head.version != 0 {
                let Some(digest) = published_digest(&mut selected, d, created, head, at)?
                    else { return Ok(None) };
                Some(digest)
            } else { None };
            table = Some(Binding {uuid, declaration: original.declaration(d)?, version: head.version, head_sha256});
        }
    }
    Ok((!selected.exhausted).then_some(Observed {
        valid_through,
        generation: namespace.map_or(0, |row| row.generation),
        live,
        table,
        description,
    }))
}
