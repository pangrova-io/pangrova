// SPDX-License-Identifier: Apache-2.0
//! Exact current candidate bytes are disclosed solely to the installed independent native observer.
use super::*;
use meta_protocol::source::indexing::{
    build::{Action, Intent},
    pin,
    reference::{self, observation::Lookup},
};
#[allow(clippy::too_many_arguments)]
pub(super) fn read(
    s: &mut Selected<'_, '_>,
    q: &Query,
    t: &ManagedTableTarget,
    route: &MetaScopeRoute,
    actor: &SourceTransportActor,
    lookup: &Lookup,
    now: InstantValue,
    mut until: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Observation>> {
    let Some(policy) =
        crate::source::apply::native_origin::current_installed(s, route, now, provider)?
    else {
        return Ok(None);
    };
    if !reference::observation::observer_is(actor, &policy.body.observer) {
        return Ok(None);
    }
    let g = s.generation;
    let Some((build_revision, SourceCell::IndexBuild(build))) =
        s.table_cell(lookup.id.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(claim) = &build.claim else {
        return Ok(None);
    };
    if build.target != *t
        || build.principal != q.principal
        || build.id != lookup.id
        || claim.owner.attempt != meta_protocol::source::compaction::uuid(&lookup.attempt)
        || claim.owner.certificate != policy.body.writer.certificate_sha256
        || claim.owner.enrollment != policy.body.writer.enrollment_revision
    {
        return Ok(None);
    }
    let Some(SourceCell::IndexReference(row)) =
        s.source(reference::key(g, &lookup.id, &claim.owner, lookup.attach).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some((ack, ref_object)) = row.acknowledged.as_ref() else {
        return Ok(None);
    };
    if !lookup.matches(&row)
        || build_revision != row.draft.claim_revision
        || row.owner != claim.owner
        || row.draft.authorization_revision != q.authorization_revision
        || row.draft.catalog_revision != q.catalog_revision
        || row.published.is_some()
        || row.verification.is_some()
        || *ack <= row.started_at
    {
        return Ok(None);
    }
    // Reopen the original permitted table/whole signed physical roster and protection under that live owner.
    let probe = Intent {
        id: lookup.id.clone(),
        owner: claim.owner.clone(),
        nonce: row.draft.operation,
        action: Action::AckReference {
            attach: lookup.attach,
            draft: row.draft.digest().map_err(err)?,
            started_at: row.started_at,
            original: ref_object.clone(),
        },
    };
    let Some((auth, _)) = crate::source::apply::index_build::authorize(s, &probe, route, now)?
    else {
        return Ok(None);
    };
    let Some((pin_at, SourceCell::IndexPin(current))) =
        s.table_cell(pin::key(g, &lookup.id, &claim.owner).map_err(err)?)?
    else {
        return Ok(None);
    };
    if current.phase != pin::Phase::Held
        || pin_at != row.draft.pin_revision
        || current.id != lookup.id
        || current.owner != row.owner
        || current.source.authorization_revision != q.authorization_revision
        || current.coverage.as_ref().is_none_or(|c| c.through <= now)
    {
        return Ok(None);
    }
    until = until.min(auth.expires_at.unwrap_or(until));
    Ok((!s.exhausted && until > now).then_some(Observation {
        reference: Some(reference::observation::original(&row, &policy).map_err(err)?),
        native: None,
        retention: None,
        active: vec![],
        publication: None,
        table_uuid: t.table_uuid,
        revision: *ack,
        rows: vec![],
        valid_through: until,
    }))
}
