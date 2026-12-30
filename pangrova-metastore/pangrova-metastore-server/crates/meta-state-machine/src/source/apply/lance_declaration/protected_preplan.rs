//! Same ReadIndex as the authorized foreground declaration. No Worker can
//! obtain row or extent evidence via this pre-dispatch metadata observation.
use super::*;
use meta_protocol::{
    source::{lance::preplan::Worker, transport::SourceTransportActor},
    worker::WorkerLifecycle,
};

pub fn read_lance_preplan(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    query: &Query,
    proof: &Worker,
    provider: &rustls::crypto::CryptoProvider,
    coordinator: &SourceTransportActor,
    worker: &SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Observation>> {
    let Some((_, _, version)) = &query.protected else {
        return Ok(None);
    };
    if query.by_name()
        || *version == 0
        || query.maintenance.is_some()
        || query.reader.is_some()
        || query.dataset.is_some()
        || query.append.is_some()
        || query.original.is_some()
        || !proof.valid()
        || coordinator.certificate_sha256 == worker.certificate_sha256
    {
        return Ok(None);
    }
    let mut selection = Selected::at_prior(view, generation, applied, membership.clone(), limits);
    if !selection.require_transport_subject(
        &RootActorRole::Worker,
        worker.certificate_sha256,
        None,
        worker,
        target,
        applied,
    )? {
        return Ok(None);
    }
    let Some(raw) = selection.get(
        directory::actor_enrollment_key(generation, worker.certificate_sha256).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (revision, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
    prior(revision, selection.previous)?;
    let identity = actor.worker_identity().map_err(err)?;
    if revision != worker.enrollment_revision || identity != proof.fence.identity {
        return Ok(None);
    }
    let Some(member) = selection.registered_worker(&identity, now)? else {
        return Ok(None);
    };
    if member.fence != proof.fence
        || member.registration.identity != identity
        || member.lifecycle != WorkerLifecycle::Ready
        || member.expires_at <= now
        || revision > member.registration_revision
        || member.qualified_worker_pool_id != actor.qualified_worker_pool_id
        || selection.exhausted
    {
        return Ok(None);
    }
    let Some(mut value) = read_lance_declaration(
        view,
        generation,
        applied,
        target,
        query,
        provider,
        coordinator,
        now,
        membership,
        limits,
    )?
    else {
        return Ok(None);
    };
    let Some(raw) = value.protected_policy.as_deref() else {
        return Ok(None);
    };
    if raw.len() < 70
        || &raw[..4] != b"PLP1"
        || !value.data.is_empty()
        || value.positive_blob.is_some()
    {
        return Ok(None);
    }
    let n = u16::from_be_bytes([raw[4], raw[5]]) as usize;
    if raw.len() != 6 + n + 64 {
        return Ok(None);
    }
    let (mode, fingerprint, manifest) = match (&value.head.ordinary, &value.head.accepted) {
        (Some(o), None) => (1, o.fingerprint, o.manifest.content_sha256),
        (None, Some(b)) => (2, b.membership_id, b.manifest.content_sha256),
        _ => return Ok(None),
    };
    use sha2::{Digest, Sha256};
    let mut expected = b"LPN1".to_vec();
    expected.push(mode);
    for v in [
        query.authorization_revision,
        value.head.version,
        value.head.head_revision,
    ] {
        expected.extend(v.to_be_bytes());
    }
    expected.extend(Sha256::digest(&raw[6..6 + n]));
    expected.extend(fingerprint);
    expected.extend(manifest);
    if expected != proof.pin || value.head.version != *version {
        return Ok(None);
    }
    value.valid_through = value.valid_through.min(member.expires_at);
    Ok(Some(value))
}
