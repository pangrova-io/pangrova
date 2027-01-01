//! A single purpose-specific dispatch, never a generic Worker catalog read.
use super::*;
use meta_protocol::source::lance::{preplan::Worker, Observation, Query};
use rustls::{
    crypto::{verify_tls13_signature, CryptoProvider},
    internal::msgs::codec::Codec,
    pki_types::CertificateDer,
    DigitallySignedStruct, SignatureScheme,
};
use sha2::{Digest, Sha256};

fn frame<'a>(v: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = u16::from_be_bytes(v.split_off(..2)?.try_into().ok()?) as usize;
    if n == 0 {
        return None;
    }
    v.split_off(..n)
}
fn signer(p: &Worker, provider: &CryptoProvider) -> Option<([u8; 32], u64)> {
    if !p.valid() {
        return None;
    }
    let (prefix, domain): (&[u8], &[u8]) = if p.indexed() {
        (b"LBM1", b"pangrova.lance-oss-btree-manifest.v1\0")
    } else if p.quality() {
        (b"LQW1", b"pangrova.lance-quality-manifest-preplan.v1\0")
    } else if p.scalar() {
        (b"SPW1", b"pangrova.lance-ordinary-scalar-manifest.v1\0")
    } else {
        (b"PPW1", b"pangrova.lance-protected-manifest-preplan.v1\0")
    };
    let mut raw = p.approval.strip_prefix(prefix)?;
    if frame(&mut raw)? != p.wire_query
        || frame(&mut raw)? != p.wire_fence
        || frame(&mut raw)? != p.pin
        || raw.split_off(..32)? != p.command
    {
        return None;
    }
    let enrollment = u64::from_be_bytes(raw.split_off(..8)?.try_into().ok()?);
    if enrollment == 0 {
        return None;
    }
    let leaf = frame(&mut raw)?;
    let signature = DigitallySignedStruct::read_bytes(raw).ok()?;
    if !matches!(
        signature.scheme,
        SignatureScheme::ECDSA_NISTP256_SHA256
            | SignatureScheme::ED25519
            | SignatureScheme::RSA_PSS_SHA256
    ) {
        return None;
    }
    let cut = p.approval.len().checked_sub(raw.len())?;
    let mut message = domain.to_vec();
    message.extend(&p.approval[..cut]);
    verify_tls13_signature(
        &message,
        &CertificateDer::from(leaf),
        &signature,
        &provider.signature_verification_algorithms,
    )
    .ok()?;
    Some((Sha256::digest(leaf).into(), enrollment))
}

pub(super) async fn read(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: Query,
    proof: Worker,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoordinatorMetadataRead<Observation>, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            use crate::replica::authority::selection::{
                read_coordinator_lease, require_live_ordinary_floor,
            };
            if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            if proof.scalar()!=query.scalar.is_some() || proof.quality()!=query.quality.is_some() || ((!proof.scalar() && !proof.quality()) != query.protected.is_some()) {return Ok(Err(ReadFailure::PermissionDenied));}
            let provider = inner.crypto_provider()?;
            let Some((leaf, enrollment)) = signer(&proof, provider) else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let worker = match select_enrolled_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                ActorTarget::WorkerExecution,
                &RootActorRole::Worker,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let coordinator = match select_enrolled_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                ActorTarget::Expected(&route),
                &RootActorRole::Coordinator,
                leaf,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if worker.target != route
                || coordinator.target != route
                || coordinator.transport.enrollment_revision != enrollment
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            match require_live_ordinary_floor(inner, view, observed)? {
                Ok(_) => {}
                Err(e) => return Ok(Err(e)),
            };
            let lease = match read_coordinator_lease(
                inner,
                view,
                selected,
                applied,
                observed,
                &coordinator.enrollment,
                enrollment,
                &coordinator.transport.registry_route,
                &route,
                meta_protocol::coordinator::CoordinatorPurpose::NewQuery,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Some(value) = meta_state_machine::source::read_lance_preplan(
                view,
                selected.generation,
                applied,
                &route,
                &query,
                &proof,
                provider,
                &coordinator.transport,
                &worker.transport,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let Ok(limit) =
                deadline.shorten_to(observed, value.valid_through.min(lease.expires_at))
            else {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            };
            Ok(Ok((route, value, limit)))
        },
    )
    .await?;
    let (route, value, limit) = cut.value;
    let publication = metadata_publication(limit, cut.observed, clock.as_ref())?;
    Ok(CoordinatorMetadataRead {
        route,
        value,
        applied: cut.applied,
        observed: cut.observed,
        expires_at: limit.absolute,
        publication,
    })
}
