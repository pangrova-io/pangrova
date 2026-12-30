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
        crate::source::apply::native_origin::current_for_reference(s, route, now, provider,t,&q.principal,q.authorization_revision,q.catalog_revision)?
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
        || *ack <= row.started_at
    {
        return Ok(None);
    }
    // Re-observe an already committed original verifier result after a transport failure.
    // The same independently selected observer, exact immutable ACK and live owner are still mandatory.
    let observed_cut = match row.verification.as_ref() {
        Some((cut, w)) if *cut > *ack && w.selected(&policy) && w.matches(&row).map_err(err)? => {
            *cut
        }
        Some(_) => return Ok(None),
        None => *ack,
    };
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
        reference_base: None,
        reference: Some(reference::observation::original(&row, &policy).map_err(err)?),
        native: None,
        retention: None,
        active: vec![],
        publication: None,
        table_uuid: t.table_uuid,
        revision: observed_cut,
        rows: vec![],
        valid_through: until,
    }))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn base(
    s: &mut Selected<'_, '_>,
    q: &Query,
    t: &ManagedTableTarget,
    route: &MetaScopeRoute,
    actor: &SourceTransportActor,
    lookup: &reference::base::Lookup,
    now: InstantValue,
    until: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Observation>> {
    let Some(policy) =
        crate::source::apply::native_origin::current_for_reference(s, route, now, provider,t,&q.principal,q.authorization_revision,q.catalog_revision)?
    else {
        return Ok(None);
    };
    if !reference::observation::observer_is(actor, &policy.body.writer) {
        return Ok(None);
    }
    let g = s.generation;
    let Some((at, SourceCell::IndexBuild(b))) =
        s.table_cell::<SourceCell>(lookup.id.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(claim) = &b.claim else {
        return Ok(None);
    };
    if b.id != lookup.id
        || b.target != *t
        || b.principal != q.principal
        || at != lookup.claim
        || claim.owner.certificate != actor.certificate_sha256
        || claim.owner.enrollment != actor.enrollment_revision
        || claim.owner.attempt != meta_protocol::source::compaction::uuid(&lookup.attempt)
    {
        return Ok(None);
    }
    let Some((at, SourceCell::IndexPin(pin))) =
        s.table_cell::<SourceCell>(pin::key(g, &lookup.id, &claim.owner).map_err(err)?)?
    else {
        return Ok(None);
    };
    if at != lookup.pin
        || pin.owner != claim.owner
        || pin.id != lookup.id
        || pin.phase != pin::Phase::Held
        || pin.coverage.as_ref().is_none_or(|c| c.through <= now)
        || pin.source.catalog_revision != q.catalog_revision
        || pin.source.authorization_revision != q.authorization_revision
    {
        return Ok(None);
    }
    let p = Intent {
        id: lookup.id.clone(),
        owner: claim.owner.clone(),
        nonce: lookup.attempt,
        action: Action::Heartbeat,
    };
    let Some((auth, _)) = crate::source::apply::index_build::authorize(s, &p, route, now)? else {
        return Ok(None);
    };
    let Some((table, grant)) = crate::source::iceberg::index_reference::physical_base(
        s,
        t,
        &q.principal,
        q.authorization_revision,
        q.catalog_revision,
    )?
    else {
        return Ok(None);
    };
    if grant.snapshot_id != b.definition.snapshot.snapshot_id {
        return Ok(None);
    }
    let expires = until.min(auth.expires_at.unwrap_or(until));
    Ok((!s.exhausted && expires > now).then_some(Observation {
        reference_base: Some(
            lookup
                .observed(&table, grant.snapshot_id, &grant.metadata, &policy)
                .map_err(err)?,
        ),
        reference: None,
        native: None,
        retention: None,
        active: vec![],
        publication: None,
        table_uuid: t.table_uuid,
        revision: lookup.claim,
        rows: vec![],
        valid_through: expires,
    }))
}
