// SPDX-License-Identifier: Apache-2.0
//! A Dataset can reopen its *own* admitted ordinary Lance selector after a newer append.
//! Never expose a current object for an old selector, or infer an empty physical roster from a missing row.
use super::*;
use meta_protocol::source::lance::DatasetOriginal;

pub(super) fn read(
    s: &mut Selected<'_, '_>, q: &Query, held: &DatasetOriginal,
    current: published::SourceHead, declaration: Declaration, expires: InstantValue, now: InstantValue,
) -> io::Result<Option<Observation>> {
    if q.by_name() && (held.include_members || held.blob_read.is_some())
        || q.original.is_some() || q.maintenance.is_some() { return Ok(None); }
    let Some((_, dataset)) = super::super::training::lookup(s, &held.key)? else { return Ok(None); };
    if dataset.control.stage > 1 { return Ok(None); }
    let uuid = current.source.table_uuid().map_err(err)?;
    if !q.by_name() && uuid != q.table_uuid { return Ok(None); }
    exact(s,&q.table,uuid,&q.principal,q.authorization_revision,&dataset,held,current,declaration,expires,now,false)
}

// This internal selector cannot open the public historical Dataset reader at another lifecycle stage.
// The only caller requesting an export has independently matched the original job index and stage.
#[allow(clippy::too_many_arguments)]
pub(super) fn exact(s:&mut Selected<'_, '_>, table:&meta_protocol::source::acl::TableIdentity,
    table_uuid:[u8;16], principal:&str, authorization_revision:u64,
    dataset:&meta_protocol::source::training::Row, held:&DatasetOriginal,
    current: published::SourceHead,declaration:Declaration,expires:InstantValue,now:InstantValue, export:bool)
    ->io::Result<Option<Observation>> {
    if held.key.tenant!=table.tenant || held.version==0 || held.version>current.version || held.version>256
        || current.ordinary.is_none() || current.accepted.is_some() || !s.lance_rules_absent(&current.source)?
        || export && (dataset.control.stage!=2 || !held.include_members || dataset.holds.iter().any(|h|h.phase!=3))
        || !export && dataset.control.stage>1
    { return Ok(None); }
    let name = format!("{}.{}.{}", table.catalog, table.schema, table.table);
    let Some(physical) = dataset.holds.iter().find(|h| h.source == name && h.identity == held.hold
        && h.phase != 0 && (!held.include_members || h.phase == 3)).and_then(|h| h.lance.as_ref())
    else { return Ok(None); };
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
        || s.acl(AclIdentity::PaimonRead(table.clone(),principal.to_owned()))?.is_some()
        || s.acl(AclIdentity::GeneratedWrite(table.clone(),principal.to_owned()))?.is_some()
        || s.acl(AclIdentity::IcebergRead(table.tenant.clone(),table_uuid,principal.to_owned()))?.is_some()
        || (held.include_members && !export && !super::super::training::physical_read(s, dataset, now)?)
    { return Ok(None); }
    let Some(head) = super::version::committed(s, &current, held.version)? else {
        return Ok(None);
    };
    if head.ordinary.as_ref().is_none_or(|root| {
        root.fingerprint != held.membership || root.manifest.content_sha256 != held.manifest
    }) {
        return Ok(None);
    }
    // The full chain below checks every writer, including the original indexed DDL.
    let Some(data) = lance_ordinary_slot::accepted_members(s, &head, Some((principal,authorization_revision)))?
        else { return Ok(None); };
    if s.exhausted { return Ok(None); }
    Ok(Some(Observation { name_revision: None, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy:None, positive_blob:None, data: if held.include_members { data } else { Vec::new() },
        valid_through: expires.min(dataset.expires), declaration, head }))
}
