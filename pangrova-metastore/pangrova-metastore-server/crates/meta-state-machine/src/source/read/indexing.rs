// SPDX-License-Identifier: Apache-2.0
//! Resolve the tenant, ACL, table UUID and declarations from the same Meta cut.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::ManagedTableTarget,
    source::{
        indexing::{self, Observation, Query},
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
    let key = indexing::key(generation, &target).map_err(err)?;
    let (revision, rows) = match selected.source(key)? {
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
    Ok((!selected.exhausted).then_some(Observation {
        table_uuid,
        revision,
        rows,
        valid_through,
    }))
}
