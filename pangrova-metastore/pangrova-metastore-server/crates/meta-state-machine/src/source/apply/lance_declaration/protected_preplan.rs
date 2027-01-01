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
    let version=match (&query.scalar,&query.protected,&query.quality){
        (Some(owner),None,None) if proof.scalar()=>owner.version,
        (None,Some((_,_,version)),None) if !proof.scalar() && !proof.quality()=>*version,
        (None,None,Some(meta_protocol::source::lance::quality_read::Selection::Pinned{intent,..})) if proof.quality()=>intent.version,
        _=>return Ok(None),
    };
    if query.by_name()
        || version == 0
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
    if proof.quality(){
        let Some(digest)=value.quality else{return Ok(None)};
        let (mode,fingerprint,manifest)=match (&value.head.ordinary,&value.head.accepted,&value.positive_blob) {
            (Some(o),None,None)=>(4,o.fingerprint,o.manifest.content_sha256),
            (None,Some(b),Some(_))=>(5,b.membership_id,b.manifest.content_sha256),
            _=>return Ok(None),
        };
        if value.scalar.is_some() || value.protected_policy.is_some() || !value.data.is_empty()
            || value.head.version!=version {return Ok(None);}
        let mut pin=b"LQN1".to_vec();pin.push(mode);
        for n in [query.authorization_revision,version,value.head.head_revision]{pin.extend(n.to_be_bytes());}
        pin.extend(digest);pin.extend(fingerprint);pin.extend(manifest);
        if pin!=proof.pin{return Ok(None);}
        value.valid_through=value.valid_through.min(member.expires_at);return Ok(Some(value));
    }
    if proof.scalar(){
        use meta_protocol::source::lance::scalar_read::Decision;
        let (raw, mut pin) = match &value.scalar {
            Some(Decision::Ordinary(raw)) if !proof.indexed() && raw.starts_with(b"LSP1")
                && value.data.is_empty() => (raw, b"LSN1\x03".to_vec()),
            Some(Decision::Indexed(raw)) if proof.indexed() && raw.starts_with(b"LBP1")
                && !value.data.is_empty() => (raw, b"LBN1\x05".to_vec()),
            _ => return Ok(None),
        };
        let Some(original)=&value.head.ordinary else{return Ok(None);};
        if value.protected_policy.is_some() || value.head.accepted.is_some()
            || value.head.version!=version {return Ok(None);}
        use sha2::{Digest,Sha256};
        for n in [query.authorization_revision,version,value.head.head_revision]{pin.extend(n.to_be_bytes());}
        pin.extend(Sha256::digest(raw));pin.extend(original.fingerprint);pin.extend(original.manifest.content_sha256);
        if pin!=proof.pin{return Ok(None);}
        value.valid_through=value.valid_through.min(member.expires_at);return Ok(Some(value));
    }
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
    if expected != proof.pin || value.head.version != version {
        return Ok(None);
    }
    value.valid_through = value.valid_through.min(member.expires_at);
    Ok(Some(value))
}
