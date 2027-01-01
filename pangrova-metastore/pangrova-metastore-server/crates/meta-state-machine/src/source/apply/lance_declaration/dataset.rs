// SPDX-License-Identifier: Apache-2.0
//! A Dataset can reopen its *own* admitted ordinary Lance selector after a newer append.
//! Never expose a current object for an old selector, or infer an empty physical roster from a missing row.
use super::*;
use meta_protocol::source::lance::DatasetOriginal;

/// Constructed only after the original Dataset document, its source slot and current
/// read grant agree. This is neither an INSERT grant nor an external provider pin.
pub(in crate::source::apply) struct DatasetCut<'a>(&'a published::SourceHead);

impl DatasetCut<'_> {
    pub(in crate::source::apply) fn head(&self) -> &published::SourceHead { self.0 }
}

pub(super) fn read(
    s: &mut Selected<'_, '_>, q: &Query, held: &DatasetOriginal,
    current: published::SourceHead, declaration: Declaration, expires: InstantValue, now: InstantValue,
) -> io::Result<Option<Observation>> {
    if q.by_name() && (held.include_members || held.blob_read.is_some())
        || q.original.is_some() || q.maintenance.is_some() { return Ok(None); }
    use super::super::training;
    let Some((revision, dataset)) = training::lookup(s, &held.key)? else { return Ok(None); };
    let projection = match dataset.control.stage {
        0 | 1 => Projection::Dataset,
        2 | 3 if q.by_name() && !held.include_members && held.blob_read.is_none()
            && dataset.principal == q.principal && dataset.expires > now
            && training::owns_export(s, &dataset, revision)?
            && training::generated::reader_authorized(s, &dataset, now)?
            && read::semantic::visible_catalog(s, &q.table.tenant, &q.table.catalog)? =>
        {
            Projection::ExportDeclaration
        }
        _ => return Ok(None),
    };
    let uuid = current.source.table_uuid().map_err(err)?;
    if !q.by_name() && uuid != q.table_uuid { return Ok(None); }
    exact(s,&q.table,uuid,&q.principal,q.authorization_revision,&dataset,held,current,declaration,expires,now,projection)
}

/// The Coordinator revalidates the original declaration before dispatch and while reading the
/// published export. Only the independent Generation grant can select the actual SDK members.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Projection {
    Dataset,
    ExportDeclaration,
    ExportMembers,
}

impl Projection {
    fn accepts_custody(self, s3: bool, phase: u8, local: bool, members: bool) -> bool {
        // Only the declaration can be resolved before acquisition. An external ACK never
        // substitutes for a missing ordinary S3 reverse owner, including on Worker dispatch.
        if s3 {
            return (phase == 3 && local)
                || (self == Self::Dataset && phase == 1 && !local && !members);
        }
        !local && self != Self::ExportDeclaration
    }

    fn accepts(self, stage: u8, members: bool, pinned: bool) -> bool {
        match self {
            Self::Dataset => stage <= 1,
            Self::ExportDeclaration => matches!(stage, 2 | 3) && !members && pinned,
            Self::ExportMembers => stage == 2 && members && pinned,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn exact(s:&mut Selected<'_, '_>, table:&meta_protocol::source::acl::TableIdentity,
    table_uuid:[u8;16], principal:&str, authorization_revision:u64,
    dataset:&meta_protocol::source::training::Row, held:&DatasetOriginal,
    current: published::SourceHead,declaration:Declaration,expires:InstantValue,now:InstantValue, projection:Projection)
    ->io::Result<Option<Observation>> {
    if held.key.tenant!=table.tenant || held.version==0 || held.version>current.version || held.version>256
        || current.ordinary.is_none() || current.accepted.is_some()
        || !projection.accepts(dataset.control.stage, held.include_members,
            dataset.holds.iter().all(|h| h.phase == 3))
    { return Ok(None); }
    let name = format!("{}.{}.{}", table.catalog, table.schema, table.table);
    let Some(member) = dataset.holds.iter().find(|h| h.source == name && h.identity == held.hold
        && h.phase != 0 && (!held.include_members || h.phase == 3))
    else { return Ok(None); };
    let Some(physical) = &member.lance else { return Ok(None); };
    let ordinary_s3 = current.source.dataset_uri.starts_with("s3://");
    if !projection.accepts_custody(ordinary_s3, member.phase, physical.co_located, held.include_members)
        || ordinary_s3 && (current.source.table != *table || current.source != declaration.source
            || current.source.table_uuid().map_err(err)? != table_uuid || declaration.event_table()
            || !meta_protocol::source::training::lance::ordinary_lance_owner(dataset, member, &current.source)
            || s.acl(AclIdentity::AuthorizationRevision)? != Some(AclCell::AuthorizationRevision(authorization_revision))
            || !read::semantic::visible_catalog(s, &table.tenant, &table.catalog)?)
    {
        return Ok(None);
    }
    if dataset.id != held.key || dataset.principal != principal || dataset.expires <= now
        || dataset.intent.is_empty() || physical.owner != held.owner
        || physical.physical_id != current.source.table_id || physical.snapshot != held.version
        || physical.membership != held.membership || physical.manifest != held.manifest
        || physical.schema != current.schema_sha256 || physical.schema != declaration.schema_sha256
    { return Ok(None); }
    let Some(owned) = load_acl(s, &table.tenant, principal)? else { return Ok(None); };
    let refs = owned.refs(); let acl = owned.view(&refs);
    let Ok(grants) = acl.scope_privileges(principal, &table.tenant) else { return Ok(None); };
    if !s.lance_scope(&acl, table, principal, &["SELECT"])? || grants.require(&held.key.catalog,Some(&held.key.schema),Some(&held.key.dataset),"ALTER").is_err()
        || grants.require(&table.catalog,Some(&table.schema),Some(&table.table),"SELECT").is_err()
        || owned.grants.iter().flat_map(|r| &r.grants).any(|g| {
              g.column.as_deref().is_some_and(|v| v != "*") && [&g.catalog,&g.schema,&g.table]
                  .into_iter().zip([&table.catalog,&table.schema,&table.table])
                  .all(|(scope,value)| scope.as_ref().is_none_or(|v| v=="*" || v==value))
        })
        || s.acl(AclIdentity::LanceProtectedRead(table.clone(), current.source.deployment_incarnation.clone()))?.is_some()
        || s.acl(AclIdentity::PaimonRead(table.clone(),principal.to_owned()))?.is_some()
        || s.acl(AclIdentity::GeneratedWrite(table.clone(),principal.to_owned()))?.is_some()
        || s.acl(AclIdentity::IcebergRead(table.tenant.clone(),table_uuid,principal.to_owned()))?.is_some()
        || (held.include_members && projection != Projection::ExportMembers && !super::super::training::physical_read(s, dataset, now)?)
    { return Ok(None); }
    let Some(head) = super::version::committed(s, &current, held.version)? else {
        return Ok(None);
    };
    if head.ordinary.as_ref().is_none_or(|root| {
        root.fingerprint != held.membership || root.manifest.content_sha256 != held.manifest
    }) {
        return Ok(None);
    }
    // The selected S3 publication already passed its write gate. Rules installed later
    // govern new writes. Reconstruct its committed winners under the live Dataset grant.
    // External and indexed reads keep their own rule and original publisher checks.
    let roster = if ordinary_s3 {
        lance_ordinary_slot::accepted_dataset_members(s, &DatasetCut(&head))?
    } else {
        lance_ordinary_slot::accepted_members(s, &head, Some((principal, authorization_revision)))?
    };
    let Some(data) = roster else { return Ok(None); };
    if s.exhausted { return Ok(None); }
    Ok(Some(Observation { name_revision: None, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy:None, positive_blob:None, data: if held.include_members { data } else { Vec::new() },
        valid_through: expires.min(dataset.expires), declaration, head }))
}

/// A co-located PINNED transition is only a ledger change. Reopen the
/// original published version on the same authority cut without issuing
/// an object read grant or admitting a Blob or event-history request.
pub(in crate::source) fn dataset_pin(
    s: &mut Selected<'_, '_>,
    row: &meta_protocol::source::training::Row,
    hold: &meta_protocol::source::training::Hold,
    now: InstantValue,
) -> io::Result<bool> {
    use meta_protocol::{object::ObjectProvider, source::{acl::TableIdentity, training}};
    let Some(physical) = &hold.lance else { return Ok(false) };
    if hold.phase != 3 || !physical.co_located || row.control.stage > 1
        || row.expires <= now || row.intent.is_empty() || training::history::is_history(row)
    {
        return Ok(false);
    }
    let mut parts = hold.source.split('.');
    let (Some(name), Some(schema), Some(table), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else { return Ok(false) };
    let table = TableIdentity {
        tenant: row.id.tenant.clone(), catalog: name.into(), schema: schema.into(), table: table.into(),
    };
    let g = s.generation;
    let Some(AclCell::AuthorizationRevision(revision)) = s.acl(AclIdentity::AuthorizationRevision)?
    else { return Ok(false) };
    let Some(CatalogCell::Current(catalog)) =
        s.catalog(catalog::catalog_current_key(g, name).map_err(err)?)?
    else { return Ok(false) };
    let Some(selected) = lance_namespace::binding::select(s, &table, &catalog.incarnation)?
    else { return Ok(false) };
    let head = selected.current.head;
    let source = &head.source;
    // Never follow a rebound name. Both directions of the original
    // declaration and the immutable deployment must still be current.
    if selected.revision.is_some() || selected.current.name.table != table || source.table != table
        || source.deployment_revision != catalog.revision || source.deployment_incarnation != catalog.incarnation
        || catalog.require_lance_source(&table, &catalog.incarnation, catalog.revision, &source.dataset_uri).is_err()
        || s.catalog(catalog::catalog_revision_key(g, name, &catalog.incarnation, catalog.revision).map_err(err)?)?
            != Some(CatalogCell::Revision(catalog))
        || !scalar_read::full_select(s, &row.principal, revision, source)?
    {
        return Ok(false);
    }
    let uuid = source.table_uuid().map_err(err)?;
    let Some(SourceCell::LanceDeclaration(document)) = s.source(lance::declaration_key(g, uuid).map_err(err)?)?
    else { return Ok(false) };
    let Slot::Document(declaration) = *document else { return Ok(false) };
    let claim = Slot::Physical(source.clone());
    if declaration.event_table() || declaration.source != *source
        || declaration.schema_sha256 != head.schema_sha256
        || s.source(claim.key(g).map_err(err)?)? != Some(SourceCell::LanceDeclaration(Box::new(claim)))
    {
        return Ok(false);
    }
    let original = DatasetOriginal {
        key: row.id.clone(), hold: hold.identity, owner: physical.owner.clone(),
        version: physical.snapshot, membership: physical.membership, manifest: physical.manifest,
        include_members: false, blob_read: None,
    };
    let Some(proof) = exact(s, &table, uuid, &row.principal, revision, row, &original,
        head, declaration, row.expires, now, Projection::Dataset)?
    else { return Ok(false) };
    Ok(!s.exhausted && proof.head.version == physical.snapshot
        && proof.head.schema_sha256 == physical.schema && proof.head.accepted.is_none()
        && proof.head.ordinary.as_ref().is_some_and(|root|
            root.transaction.provider == ObjectProvider::S3 && root.manifest.provider == ObjectProvider::S3))
}

#[cfg(test)]
mod tests {
    use super::Projection;

    #[test]
    fn ordinary_s3_needs_a_local_pin_after_the_declaration_read() {
        assert!(Projection::Dataset.accepts_custody(true, 1, false, false));
        assert!(!Projection::Dataset.accepts_custody(true, 1, false, true));
        assert!(!Projection::Dataset.accepts_custody(true, 2, false, false));
        for projection in [Projection::Dataset, Projection::ExportMembers] {
            assert!(!projection.accepts_custody(true, 3, false, true));
            assert!(projection.accepts_custody(true, 3, true, true));
            assert!(projection.accepts_custody(false, 3, false, true));
            assert!(!projection.accepts_custody(false, 3, true, true));
        }
    }

    #[test]
    fn export_declaration_can_never_reveal_the_worker_roster() {
        for stage in 0..=6 {
            assert!(!Projection::ExportDeclaration.accepts(stage, true, true));
            assert!(!Projection::ExportDeclaration.accepts(stage, false, false));
            assert_eq!(Projection::ExportDeclaration.accepts(stage, false, true), matches!(stage, 2 | 3));
            assert_eq!(Projection::ExportMembers.accepts(stage, true, true), stage == 2);
            assert!(!Projection::ExportMembers.accepts(stage, false, true));
            assert!(!Projection::ExportMembers.accepts(stage, true, false));
            assert_eq!(Projection::Dataset.accepts(stage, false, true), stage <= 1);
        }
    }
}
