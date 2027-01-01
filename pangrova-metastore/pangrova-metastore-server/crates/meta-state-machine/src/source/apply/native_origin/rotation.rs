// SPDX-License-Identifier: Apache-2.0
//! Replace only the retired writer in an existing independently witnessed
//! allocation. Preserve the original namespace, observations and name custody.
use super::*;
use meta_protocol::{
    managed::{
        names::NativeNameCustody,
        origin::NativePriorPolicy,
        policy::{SignedNativeProofPolicy, native_proof_policy_key},
    },
    source::budget::{SourceDomainBudget, source_domain_budget_key},
};

pub(super) fn drained(s: &mut Selected<'_, '_>, custody: &NativeNameCustody) -> io::Result<bool> {
    let Some(bytes) = s.get(source_domain_budget_key(s.generation).map_err(err)?)? else {
        return Ok(false);
    };
    let (revision, budget) = SourceDomainBudget::decode(&bytes).map_err(err)?;
    prior(revision, s.previous)?;
    // Pending/staging/prepared native journals reserve future bytes until a
    // terminal transition. Name folds and archive reservations share that cut.
    Ok(custody.active.is_none() && custody.active_reservation.is_none()
        && budget.reserved_native_bytes == 0 && !s.exhausted)
}

fn revoked_writer(
    s: &mut Selected<'_, '_>, policy: &SignedNativeProofPolicy,
) -> io::Result<Option<RootActorEnrollment>> {
    let actor = &policy.body.writer;
    let key = directory::actor_enrollment_key(s.generation, actor.certificate_sha256).map_err(err)?;
    let Some(raw) = s.get(key)? else { return Ok(None) };
    let (rev, old) = RootActorEnrollment::decode(&raw).map_err(err)?;
    prior(rev, s.previous)?;
    if rev <= actor.enrollment_revision || old.active || old.role != RootActorRole::Coordinator
        || old.certificate_sha256 != actor.certificate_sha256
    {
        return Ok(None);
    }
    let permanent = RootActorProcess::for_actor(&old).map_err(err)?;
    let Some(raw) = s.get(permanent.key(s.generation).map_err(err)?)? else { return Ok(None) };
    let (installed, process) = RootActorProcess::decode(&raw).map_err(err)?;
    if installed != actor.enrollment_revision || process != permanent
        || meta_common::digest::sha256(&raw) != actor.permanent_process_sha256 || s.exhausted
    {
        return Ok(None);
    }
    // Root revocation fences the credential. The registry tombstone
    // independently proves that this exact coordinator incarnation retired.
    let identity = coordinator::CoordinatorIdentity {
        coordinator_id: old.logical_id.clone(),
        incarnation: old.process_incarnation.clone(),
    };
    let key = coordinator::retired_key(s.generation, &identity).map_err(err)?;
    let Some(raw) = s.get_family(Family::Auxiliary, key)? else { return Ok(None) };
    let retirement = coordinator::RetiredCoordinatorIdentity::decode(&raw).map_err(err)?;
    prior(retirement.retired_revision, s.previous)?;
    if retirement.fence.identity != identity
        || retirement.certificate_sha256 != actor.certificate_sha256
        || retirement.retired_revision <= actor.enrollment_revision || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(old))
}

pub(super) fn retired(s: &mut Selected<'_, '_>, previous: &SignedNativeProofPolicy) -> io::Result<bool> {
    Ok(revoked_writer(s, previous)?.is_some())
}

/// The original installation is always checked against its own signed bytes.
/// Every succeeding policy is linked by digest and strictly increasing log
/// index. No writer's historical certificate grants access to the current cut.
pub(super) fn current(
    s: &mut Selected<'_, '_>, policy: &SignedNativeProofPolicy, revision: u64,
    custody: &NativeNameCustody, crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let Some(obs) = stored(s)? else { return Ok(false) };
    let g = s.generation;
    let Some((_, SourceCell::NativeFreshOrigin(fresh))) =
        s.table_cell::<SourceCell>(published::native_fresh_origin_key(g).map_err(err)?)?
    else { return Ok(false) };
    let initial = &obs.original.qualification;
    if initial == policy {
        return Ok(fresh.require_install(&obs, initial, revision, custody, s.applied).is_ok()
            && !s.exhausted);
    }
    let mut digest = initial.body.commitment().map_err(err)?;
    let mut previous: Option<Box<NativePriorPolicy>> = None;
    let latest = policy.body.commitment().map_err(err)?;
    while digest != latest {
        let key = published::native_prior_policy_key(g, digest).map_err(err)?;
        let Some((at, SourceCell::NativePriorPolicy(row))) = s.table_cell::<SourceCell>(key)? else {
            return Ok(false);
        };
        if at > revision || row.retired_at.index != at || !row.retired_at.at_or_before(s.applied)
            || row.policy.body.commitment().map_err(err)? != digest
            || !row.custody_changed_at.at_or_before(custody.changed_at)
            || row.custody_changed_at == custody.changed_at && row.custody_sha256 != custody.commitment().map_err(err)?
            || row.policy.operator_key != policy.operator_key || row.policy.release_key != policy.release_key
            || s.exhausted
        {
            return Ok(false);
        }
        // The live policy's two keys are independently pinned by the caller.
        let namespace = row.policy.body.namespace(row.policy.original.clone()).map_err(err)?;
        if row.policy.verify_historical(
            crypto,
            meta_common::digest::sha256(&policy.operator_key),
            meta_common::digest::sha256(&policy.release_key),
            &namespace,
        ).is_err() {
            return Ok(false);
        }
        if let Some(prev) = previous {
            if prev.require_successor(&row.policy, row.installed_revision).is_err()
                || !prev.retired_at.at_or_before(row.retired_at)
                || !prev.custody_changed_at.at_or_before(row.custody_changed_at)
                || (prev.custody_changed_at == row.custody_changed_at && prev.custody_sha256 != row.custody_sha256)
            {
                return Ok(false);
            }
        } else if &row.policy != initial
            || fresh.require_install(&obs, initial, row.installed_revision, custody, s.applied).is_err()
        {
            return Ok(false);
        }
        digest = row.successor_sha256;
        previous = Some(row);
    }
    Ok(previous.is_some_and(|row| row.require_successor(policy, revision).is_ok()) && !s.exhausted)
}

struct Handoff {
    old: SignedNativeProofPolicy,
    revision: u64,
    custody: Box<NativeNameCustody>,
}

fn select(
    s: &mut Selected<'_, '_>, i: &InstallNativeProofPolicy, target: &MetaScopeRoute,
    now: InstantValue, crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Handoff>> {
    let Action::Refresh { expected_policy_sha256, .. } = i.action else { return Ok(None) };
    let g = s.generation;
    let Some(obs) = stored(s)? else { return Ok(None) };
    if obs.original.administrator_certificate_sha256 != i.administrator_certificate_sha256
        || obs.original.administrator_enrollment_revision != i.administrator_enrollment_revision
        || !verify_reserved(s, i, target, now, crypto)?
    {
        return Ok(None);
    }
    let Some(bytes) = s.get(native_proof_policy_key(g).map_err(err)?)? else { return Ok(None) };
    let (revision, old) = SignedNativeProofPolicy::decode(&bytes).map_err(err)?;
    prior(revision, s.previous)?;
    let Some((at, SourceCell::NativeNameCustody(custody))) =
        s.table_cell::<SourceCell>(published::native_global_name_custody_key(g).map_err(err)?)?
    else { return Ok(None) };
    let Some((_, SourceCell::NativeFreshOrigin(f))) =
        s.table_cell::<SourceCell>(published::native_fresh_origin_key(g).map_err(err)?)?
    else { return Ok(None) };
    if custody.changed_at.index != at || !current(s, &old, revision, &custody, crypto)?
        || !fresh::current_owners(s, &f.witness.sources)?
    {
        return Ok(None);
    }
    let key = published::native_prior_policy_key(g, expected_policy_sha256).map_err(err)?;
    if old == i.qualification {
        // Resolution of the exact completed operation, never another promotion.
        let Some((at, SourceCell::NativePriorPolicy(row))) = s.table_cell::<SourceCell>(key)? else {
            return Ok(None);
        };
        let Action::Refresh { expected_global_custody_sha256, .. } = i.action else { return Ok(None) };
        if at != revision || row.custody_sha256 != expected_global_custody_sha256
            || row.require_successor(&old, revision).is_err()
        {
            return Ok(None);
        }
    } else {
        let Some(revoked) = revoked_writer(s, &old)? else { return Ok(None) };
        let Some((raw, _)) = raw_actor(s, i.qualification.body.writer.certificate_sha256)? else {
            return Ok(None);
        };
        let (_, writer) = RootActorEnrollment::decode(&raw).map_err(err)?;
        let Some((root, _)) = s.active_route(ROOT_DIRECTORY_SCOPE)? else { return Ok(None) };
        let Some((scope, _)) = crate::source::selected_source_policy(s, target, now, crypto)? else {
            return Ok(None);
        };
        let Some(marker) = s.get_family(Family::HardState, ROOT_GENESIS_KEY.to_vec())? else {
            return Ok(None);
        };
        let pin = RootGenesisCommitment::decode(&marker).map_err(err)?.operator_signer_sha256;
        if writer.logical_id != revoked.logical_id || writer.process_incarnation == revoked.process_incarnation
            || old.verify(crypto, pin, &scope, &root, target).is_err()
            || !drained(s, &custody)? || i.require_refresh(&old, &custody).is_err()
            || s.get(key)?.is_some()
            || s.get(published::native_prior_policy_key(g, i.qualification.body.commitment().map_err(err)?).map_err(err)?)?.is_some()
        {
            return Ok(None);
        }
    }
    Ok((!s.exhausted).then_some(Handoff { old, revision, custody }))
}

pub(super) fn authorize(
    s: &mut Selected<'_, '_>, i: &InstallNativeProofPolicy, target: &MetaScopeRoute,
    now: InstantValue, crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    Ok(select(s, i, target, now, crypto)?.map(|_| SourceAuthorization { expires_at: None }))
}

impl Transition<'_> {
    pub(in crate::source::apply) fn rotate_native_writer(
        &mut self, s: &mut Selected<'_, '_>, i: &InstallNativeProofPolicy,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Handoff { old, revision, custody } =
            select(s, i, &cmd.route, cmd.observed_at, self.provider)?.ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let cut = self.applied;
        let policy_sha256 = i.qualification.body.commitment().map_err(err)?;
        let custody_root_sha256 = custody.published.commitment(&custody.domain).map_err(err)?;
        let original = NativePriorPolicy {
            policy: old,
            installed_revision: revision,
            retired_at: cut,
            successor_sha256: policy_sha256,
            custody_sha256: custody.commitment().map_err(err)?,
            custody_changed_at: custody.changed_at,
        };
        original.require_successor(&i.qualification, cut.index).map_err(|_| PlanError::Denied)?;
        let key = published::native_prior_policy_key(s.generation, original.policy.body.commitment().map_err(err)?).map_err(err)?;
        let pk = native_proof_policy_key(s.generation).map_err(err)?;
        Ok(Mutation {
            changes: vec![
                Change::Put(key, SourceCell::NativePriorPolicy(Box::new(original)).encode(cut.index).map_err(err)?),
                Change::Put(pk, i.qualification.encode(cut.index).map_err(err)?),
            ],
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: cut.index,
                outcome: SourceOutcome::NativeProofPolicyQualified {
                    policy_sha256,
                    exclusive_namespace_sha256: i.qualification.body.exclusive_namespace_sha256,
                    custody_root_sha256,
                },
            },
        })
    }
}
