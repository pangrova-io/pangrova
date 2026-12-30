// SPDX-License-Identifier: Apache-2.0
//! Resolve the tenant, ACL, table UUID and declarations from the same Meta cut.
use super::*;
mod retained;
mod reference;
mod native;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::ManagedTableTarget,
    source::{
        indexing::{self, Observation, Query, publication},
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub fn read_index_directory(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
    q: &Query,
    actor: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider:&rustls::crypto::CryptoProvider,
) -> io::Result<Option<Observation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, route, actor, now)? else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(q.authorization_revision))
    {
        return Ok(None);
    }
    let Some((table_uuid, binding)) = crate::source::table::identity::resolve(
        &mut selected,
        &q.name,
        &q.catalog_incarnation,
        &q.principal,
    )?
    else {
        return Ok(None);
    };
    if q.catalog_revision != binding.catalog_revision {
        return Ok(None);
    }
    let target = ManagedTableTarget {
        tenant: q.name.tenant.clone(),
        catalog: q.name.catalog.clone(),
        catalog_incarnation: q.catalog_incarnation.clone(),
        schema: q.name.schema.clone(),
        table: q.name.table.clone(),
        table_uuid,
    };
    if let Some(lookup)=&q.reference_base {
        if q.reference.is_some()||q.retained||q.detail.as_ref()!=Some(&lookup.id){return Ok(None)}
        return reference::base(&mut selected,q,&target,route,actor,lookup,now,valid_through,provider);
    }
    if let Some(lookup)=&q.reference {
        if q.retained || q.detail.as_ref()!=Some(&lookup.id){return Ok(None)}
        return reference::read(&mut selected,q,&target,route,actor,lookup,now,valid_through,provider);
    }
    if q.retained {
        return retained::read(&mut selected,q,&target,now,valid_through);
    }
    let key = indexing::key(generation, &target).map_err(err)?;
    let (revision, rows): (u64, Vec<indexing::Entry>) = match selected.source(key)? {
        Some(SourceCell::Index(row)) if row.root_sha256 == binding.root_sha256 => (
            row.revision,
            row.rows
                .into_iter()
                .filter(|r| !r.identity.dropped)
                .collect(),
        ),
        Some(SourceCell::Index(_)) => return Ok(None),
        None => (0, vec![]),
        _ => return Err(err("index directory key mismatch")),
    };
    if let Some(id)=&q.detail {
        if let Some(row)=rows.iter().find(|r| r.identity.index_id==id.index && r.identity.generation==id.generation && matches!(r.definition.kind,2|11)) {
            return native::read(&mut selected,q,&target,binding.root_sha256,revision,row,now,valid_through);
        }
    }
    let mut active = Vec::new();
    let mut publication = None;
    let mut until = valid_through;
    let mut table_input = None;
    for row in &rows {
        if matches!(row.definition.kind, 2 | 11) {
            continue;
        }
        let k = publication::head_key(generation, &row.identity.index_id).map_err(err)?;
        let Some(head) = selected.source(k)? else {
            continue;
        };
        let SourceCell::IndexHead(head) = head else {
            return Err(err("wrong index head"));
        };
        if head.id.index != row.identity.index_id || head.id.generation > row.identity.generation {
            return Err(err("stale index directory"));
        }
        if table_input.is_none() {
            let request = meta_protocol::managed::iceberg::IcebergInputRequest {
                tenant: target.tenant.clone(),
                principal: q.principal.clone(),
                authorization_revision: q.authorization_revision,
                catalog: target.catalog.clone(),
                catalog_incarnation: target.catalog_incarnation.clone(),
                catalog_revision: q.catalog_revision,
                schema: target.schema.clone(),
                table: target.table.clone(),
                table_uuid: Some(table_uuid),
                snapshot: None,
                purpose: meta_protocol::managed::iceberg::IcebergReadPurpose::Select,
            };
            table_input = Some(super::select_iceberg_input(
                &mut selected,
                &request,
                now,
                valid_through,
                false,
            )?);
        }
        let Some(Some(input)) = &table_input else {
            continue;
        };
        if input.table.column_tags.requires_mask()
            || input.policy.row_filter.is_some()
            || row.definition.columns.iter().any(|name| {
                !input
                    .policy
                    .columns
                    .iter()
                    .any(|c| c.name == *name && c.readable && c.mask.is_none())
            })
        {
            continue;
        }
        until = until.min(input.valid_through);
        if head.id.generation == row.identity.generation
            && input.snapshot == row.definition.snapshot
        {
            let key = publication::history_key(generation, &head.id).map_err(err)?;
            let Some(SourceCell::IndexHistory(history)) = selected.source(key)? else {
                return Err(err("missing exact active index history"));
            };
            if history.head().map_err(err)? != head {
                return Err(err("active index history does not match its head"));
            }
            // Never relabel a former catalog deployment's remote version with today's scope.
            if history.intent.catalog_revision == q.catalog_revision {
                active.push(head.clone());
            }
        }
        let Some(id) = q
            .detail
            .as_ref()
            .filter(|id| id.index == row.identity.index_id)
        else {
            continue;
        };
        if (!active.iter().any(|h| &h.id == id))
            && crate::source::table::identity::binding(&mut selected, &target, &q.principal, true)?
                .is_none()
        {
            continue;
        }
        let key = publication::history_key(generation, id).map_err(err)?;
        let Some(item) = selected.source(key)? else {
            if id == &head.id {
                return Err(err("missing active generation"));
            }
            continue;
        };
        let SourceCell::IndexHistory(record) = item else {
            return Err(err("invalid publication history"));
        };
        if record.intent.id != *id
            || id.generation > head.id.generation
            || (id == &head.id && record.head().map_err(err)? != head)
        {
            return Err(err("incorrect generation in publication history"));
        }
        // A remote active generation is usable only while its original enrolled writer's
        // sealed object slots and source pin still agree at this same cut. Never infer
        // custody from paths in a historical manifest or HEAD the provider afresh.
        if active.iter().any(|h| &h.id == id)
            && record.intent.files.iter().any(|m| m.original.is_some())
            && !active_remote_originals(&mut selected, generation, &record.intent)?
        {
            return Ok(None);
        }
        publication = Some(*record);
    }
    Ok((!selected.exhausted).then_some(Observation {
        reference_base:None,reference:None,native:None,
        retention: None,
        active,
        publication,
        table_uuid,
        revision,
        rows,
        valid_through: until,
    }))
}

fn active_remote_originals(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    intent: &publication::Intent,
) -> io::Result<bool> {
    use indexing::{custody, pin};
    let key = pin::key(generation, &intent.id, &intent.owner).map_err(err)?;
    let Some(SourceCell::IndexPin(held)) = selected.source(key)? else {
        return Ok(false);
    };
    if held.id != intent.id
        || held.owner != intent.owner
        || held.phase != pin::Phase::Drained
        || held.source.directory_revision != intent.directory_revision
        || held.source.authorization_revision != intent.authorization_revision
        || held.source.catalog_revision != intent.catalog_revision
        || held.source.physical != intent.physical
        || held
            .source
            .logical
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
            != intent.source
    {
        return Ok(false);
    }
    for m in &intent.files {
        let key = custody::key(generation, &intent.id, &intent.owner, m.sequence).map_err(err)?;
        let Some(SourceCell::IndexArtifact(slot)) = selected.source(key)? else {
            return Ok(false);
        };
        if selected.exhausted
            || slot.id != intent.id
            || slot.owner != intent.owner
            || slot.sealed.as_ref() != Some(m)
            || m.original.is_none()
            || slot.started.as_ref().and_then(|x| x.original.as_ref()) != m.original.as_ref()
        {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}
