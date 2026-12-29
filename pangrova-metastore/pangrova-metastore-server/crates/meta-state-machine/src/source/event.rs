// SPDX-License-Identifier: Apache-2.0
//! The original event receipt identifies the stream. Read the current manifest from the table.
use super::*;
use meta_protocol::source::acl::TableIdentity;

pub(super) fn current(
    selected: &mut Selected<'_, '_>,
    target: &TableIdentity,
    principal: &str,
    table_uuid: [u8; 16],
) -> io::Result<Option<(u64, u64, [u8; 32])>> {
    let g = selected.generation;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &target.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if catalog.provider != "lance" || catalog.name != target.catalog {
        return Ok(None);
    }
    let Some((uuid, root)) =
        table::identity::resolve(selected, target, &catalog.incarnation, principal)?
    else {
        return Ok(None);
    };
    if uuid != table_uuid || root.catalog_revision != catalog.revision {
        return Ok(None);
    }
    let Some(source) = root.lance else {
        return Ok(None);
    };
    let key = published::source_head_key(g, &source).map_err(err)?;
    let Some(SourceCell::EventHead(head)) = selected.source(key)? else {
        return Ok(None);
    };
    if selected.exhausted || *source != head.source {
        return Ok(None);
    }
    Ok(Some((
        head.version(),
        head.rows,
        head.manifest.content_sha256,
    )))
}

/// Resolve an original slot under the same live authority as a new START,
/// without consuming that effect or interpreting any read as PUT permission.
#[allow(clippy::too_many_arguments)]
pub fn read_realtime_event_slot(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    query: &meta_protocol::source::event::slot::Query,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<meta_protocol::source::event::slot::Observation>> {
    use meta_protocol::source::event::slot::{Action, Command, Observation};
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let request = Command {
        certificate: transport.certificate_sha256,
        enrollment: transport.enrollment_revision,
        actor: query.actor.clone(),
        incarnation: query.incarnation.clone(),
        fingerprint: query.fingerprint,
        template_sha256: query.template_sha256,
        action: Action::Start,
    };
    let Some((valid_through, Some(slot))) =
        apply::event_slot::authorize(&mut selected, &request, target, now)?
    else {
        return Ok(None);
    };
    Ok(Some(Observation {
        valid_through,
        reservation: slot.issue.id(),
        phase: slot.phase,
    }))
}
