//! Actual selected root/source signature preflight for new command31/3.
//! This deliberately does not authorize provider access, establish exclusive
//! ownership, return a live capability, or mutate a source row. The separate
//! original complete externally verified authority/roster and retention
//! proof is mandatory before the future deterministic install plan.
use super::*;
use meta_protocol::{
    coordinator::CoordinatorLifecycle,
    managed::names::NativeNameCustody,
    managed::origin::{InstallNativeProofPolicy, NativeProofPolicyInstallAction},
    managed::policy::{self, SignedNativeProofPolicy},
    root::genesis::{root_genesis_history_key, RootGenesisHistory},
};
/// Source-only precursor deliberately lacks actual external original proof
/// installation. Absence is unavailable, presence without that qualified
/// producer is corruption. Do not treat a dual signature as a grant.
pub(super) fn require_installed(selected: &mut Selected<'_, '_>) -> io::Result<bool> {
    let key = policy::native_proof_policy_key(selected.generation).map_err(err)?;
    if selected.get(key)?.is_some() {
        return Err(err(
            "native proof policy lacks actual qualified external provider custody",
        ));
    }
    Ok(false)
}
pub(super) fn verify_signature_cut(
    selected: &mut Selected<'_, '_>,
    intent: &InstallNativeProofPolicy,
    target: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let g = selected.generation;
    let Some((policy, _)) = selected_source_policy(selected, target, now, crypto)? else {
        return Ok(false);
    };
    let Some((root, _)) = selected.active_route(ROOT_DIRECTORY_SCOPE)? else {
        return Ok(false);
    };
    let Some((registry, _)) = selected.active_route(COORDINATOR_REGISTRY_SCOPE)? else {
        return Ok(false);
    };
    if root.group_id != target.group_id
        || registry.group_id != target.group_id
        || root.cluster_incarnation != target.cluster_incarnation
        || registry.cluster_incarnation != target.cluster_incarnation
    {
        return Ok(false);
    }
    // Exact selected root signed genesis history, not a caller operator key.
    let Some(raw) = selected.get(root_genesis_history_key(g).map_err(err)?)? else {
        return Ok(false);
    };
    let history = RootGenesisHistory::decode(&raw).map_err(err)?;
    prior(history.revision().map_err(err)?, selected.previous)?;
    if history
        .marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(selected.applied))
    {
        return Ok(false);
    }
    let Some(marker_raw) = selected.get_family(
        Family::HardState,
        meta_protocol::root::genesis::ROOT_GENESIS_KEY.to_vec(),
    )?
    else {
        return Ok(false);
    };
    let marker =
        meta_protocol::root::genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker != history.marker {
        return Err(err(
            "native policy exact root genesis marker/history differs",
        ));
    }
    let operator_pin = history.marker.operator_signer_sha256;
    let Some(raw) = selected.get(
        directory::actor_enrollment_key(g, intent.administrator_certificate_sha256).map_err(err)?,
    )?
    else {
        return Ok(false);
    };
    let (rev, admin) = RootActorEnrollment::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    if admin.certificate_sha256 != intent.administrator_certificate_sha256
        || rev != intent.administrator_enrollment_revision
        || !admin.active
        || admin.role != RootActorRole::Administrator
        || admin.cluster_incarnation != root.cluster_incarnation
        || admin.root_authority_epoch != root.authority_epoch
        || admin.registry_authority_epoch != root.authority_epoch
        || admin.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
        || !selected.actor_process(&admin, rev)?
    {
        return Ok(false);
    }
    let q = &intent.qualification;
    if q.verify(crypto, operator_pin, &policy, &root, target)
        .is_err()
    {
        return Ok(false);
    }
    let mut raw_actors = Vec::with_capacity(2);
    for actor in [&q.body.writer, &q.body.observer] {
        let Some(raw) = selected
            .get(directory::actor_enrollment_key(g, actor.certificate_sha256).map_err(err)?)?
        else {
            return Ok(false);
        };
        let (rev, enrollment) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, selected.previous)?;
        let process = RootActorProcess::for_actor(&enrollment).map_err(err)?;
        let Some(process_raw) = selected.get(process.key(g).map_err(err)?)? else {
            return Ok(false);
        };
        if rev != actor.enrollment_revision
            || !selected.coordinator_owner(
                actor.certificate_sha256,
                rev,
                &enrollment.logical_id,
                &enrollment.process_incarnation,
                target,
                now,
            )?
        {
            return Ok(false);
        }
        let Some(member_raw) =
            selected.get(coordinator::member_key(g, &enrollment.logical_id).map_err(err)?)?
        else {
            return Ok(false);
        };
        let mr = CoordinatorMembershipCell::decode(&member_raw).map_err(err)?;
        prior(mr.0, selected.previous)?;
        if mr.1.member.lifecycle != CoordinatorLifecycle::Ready {
            return Ok(false);
        }
        raw_actors.push((raw, process_raw));
    }
    if q.body
        .require_actors(
            &root,
            &registry,
            target,
            (&raw_actors[0].0, &raw_actors[0].1),
            (&raw_actors[1].0, &raw_actors[1].1),
        )
        .is_err()
    {
        return Ok(false);
    }
    let current = selected
        .get(policy::native_proof_policy_key(g).map_err(err)?)?
        .map(|raw| {
            let (rev, v) = SignedNativeProofPolicy::decode(&raw).map_err(err)?;
            prior(rev, selected.previous)?;
            Ok::<_, io::Error>(v)
        })
        .transpose()?;
    let custody =
        match selected.source(published::native_global_name_custody_key(g).map_err(err)?)? {
            None => None,
            Some(SourceCell::NativeNameCustody(v)) => Some(v),
            _ => return Err(err("native global name custody wrong source kind")),
        };
    match (&intent.action, current.as_ref(), custody.as_ref()) {
        (NativeProofPolicyInstallAction::Initial { origin }, None, None) => Ok(origin
            .verify_signatures(
                q,
                policy.catalog_baseline_max_records,
                crypto,
                operator_pin,
                policy.native_release_signer_sha256,
            )
            .is_ok()),
        (NativeProofPolicyInstallAction::Refresh { .. }, Some(old), Some(c)) => {
            let c: &NativeNameCustody = c;
            let old_namespace = old.body.namespace(old.original.clone()).map_err(err)?;
            if old
                .verify_historical(
                    crypto,
                    operator_pin,
                    policy.native_release_signer_sha256,
                    &old_namespace,
                )
                .is_err()
            {
                return Ok(false);
            }
            Ok(intent.require_refresh(old, c).is_ok())
        }
        _ => Ok(false),
    }
}
