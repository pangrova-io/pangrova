// SPDX-License-Identifier: Apache-2.0
//! The narrow deployed OSS scalar roles. This validates an existing release document
//! against a *selected* registration. No release role is a source lease, SQL owner,
//! catalog authorization, or permission to issue/start an external operation.
use super::{CodecError, Hash, OriginalRoleAcceptance, SignedOriginalReleaseRole};
use crate::command::InstantValue;
use crate::worker::{WorkerFence, WorkerLifecycle, WorkerMember};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Build,
    IndependentObserve,
    SelectedRead,
}
impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Build => "OFFICIAL_SCALAR_INDEX_BUILD",
            Self::IndependentObserve => "OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE",
            Self::SelectedRead => "OFFICIAL_SCALAR_INDEX_SELECTED_READ",
        }
    }
    fn cohort(self, id: &str) -> String {
        match self {
            Self::SelectedRead => format!("LANCE15:OSS:STABLE_ID:BTREE:EQUALITY:{id}"),
            _ => format!("LANCE15:OSS:STABLE_ID:BTREE:{id}"),
        }
    }
}
/// One exact Worker incarnation/fence. The signed report and already-rooted live
/// registration have separate origins. These fields cannot be supplied by the SQL client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Qualified {
    role: Role,
    release: OriginalRoleAcceptance,
    pub fence: WorkerFence,
    pub registration_revision: u64,
    pub acceptance: Hash,
    pub release_key: Hash,
}
#[cfg(feature = "bootstrap-signature")]
pub fn verify(
    role: Role,
    proof: &SignedOriginalReleaseRole,
    current: &WorkerMember,
    now: InstantValue,
    expected_report: Hash,
    policy: &super::SourceScopePolicy,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<Qualified, CodecError> {
    now.validate()?;
    current.fence.validate()?;
    if current.lifecycle != WorkerLifecycle::Ready
        || current.fence.identity != current.registration.identity
        || current.registered_at > now
        || now >= current.expires_at
        || current.registration_revision == 0
        || current.registration_revision > current.revision
        || expected_report == [0; 32]
        || current.registration.capability_inventory.is_empty()
    {
        return Err(CodecError::Inconsistent);
    }
    let claim = OriginalRoleAcceptance::decode_role(&proof.body, |name| name == role.name())?;
    let inventory: Hash = Sha256::digest(&current.registration.capability_inventory).into();
    if claim.cohort != role.cohort(&current.fence.identity.worker_id)
        || claim.acceptance != expected_report
        || claim.inventory != inventory
    {
        return Err(CodecError::Inconsistent);
    }
    crate::root::bootstrap::verify_operator_signature(
        provider,
        &proof.signer_key,
        policy.native_release_signer_sha256,
        &proof.body,
        &proof.signature,
    )?;
    Ok(Qualified {
        role,
        release: claim,
        fence: current.fence.clone(),
        registration_revision: current.registration_revision,
        acceptance: expected_report,
        release_key: proof.signer_key,
    })
}
/// Reuse only an independently signed pair from the same measured release selected
/// on the same original source. Never substitute two reports from one worker.
pub fn original_pair(build: &Qualified, observe: &Qualified) -> bool {
    build.role == Role::Build
        && observe.role == Role::IndependentObserve
        && build.release_key == observe.release_key
        && build.acceptance == observe.acceptance
        && build.release.same_release(&observe.release)
        && build.fence.identity.worker_id != observe.fence.identity.worker_id
        && (build.fence.identity.admission_domain_id != observe.fence.identity.admission_domain_id
            || build.fence.identity.incarnation_id != observe.fence.identity.incarnation_id)
}
/// Existing qualification may restart the logical producer as a *new* independent
/// selected-reader incarnation. Its signed report is from the published index, not
/// the earlier build source report. Testing logical Worker ID alone is incorrect.
pub fn selected_reader(reader: &Qualified, build: &Qualified, observe: &Qualified) -> bool {
    original_pair(build, observe)
        && reader.role == Role::SelectedRead
        && [&build.fence, &observe.fence].iter().all(|f| {
            f.identity.admission_domain_id != reader.fence.identity.admission_domain_id
                || f.identity.incarnation_id != reader.fence.identity.incarnation_id
        })
}

#[cfg(all(test, feature = "bootstrap-signature"))]
mod tests;

// These are B-tree-only proof frames. The generic source qualification codec continues
// rejecting them. A valid frame is still not a verified release or a live Worker.
impl Role {
    pub(crate) fn append_proof(
        self,
        worker: &str,
        proof: &SignedOriginalReleaseRole,
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        let c = OriginalRoleAcceptance::decode_role(&proof.body, |n| n == self.name())?;
        if c.cohort != self.cohort(worker)
            || proof.signer_key == [0; 32]
            || proof.signature == [0; 64]
        {
            return Err(CodecError::Inconsistent);
        }
        out.extend(proof.signer_key);
        crate::command::framed(out, &proof.body)?;
        out.extend(proof.signature);
        Ok(())
    }
    pub(crate) fn read_proof(
        self,
        worker: &str,
        r: &mut crate::storage::Cursor<'_>,
    ) -> Result<SignedOriginalReleaseRole, CodecError> {
        let proof = SignedOriginalReleaseRole {
            signer_key: super::hash(r)?,
            body: crate::command::read_frame(r, super::MAX_ROLE_BODY)?,
            signature: r.take(64)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        self.append_proof(worker, &proof, &mut Vec::new())?;
        Ok(proof)
    }
}
/// Verify the original release pair for recovery without pretending a historical
/// worker registration still has a lease. Callers must separately recover the exact
/// original certificate/identity at the accepted revision.
#[cfg(feature = "bootstrap-signature")]
pub fn historical_pair(
    build: (&str, &SignedOriginalReleaseRole),
    observer: (&str, &SignedOriginalReleaseRole),
    manifest: Hash,
    signer_pin: Hash,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<(), CodecError> {
    if build.0 == observer.0 || build.1.signer_key != observer.1.signer_key || manifest == [0; 32] {
        return Err(CodecError::Inconsistent);
    }
    let read = |role: Role,
                id: &str,
                p: &SignedOriginalReleaseRole|
     -> Result<OriginalRoleAcceptance, CodecError> {
        role.append_proof(id, p, &mut Vec::new())?;
        let v = OriginalRoleAcceptance::decode_role(&p.body, |n| n == role.name())?;
        if v.acceptance != manifest {
            return Err(CodecError::Inconsistent);
        }
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &p.signer_key,
            signer_pin,
            &p.body,
            &p.signature,
        )?;
        Ok(v)
    };
    let a = read(Role::Build, build.0, build.1)?;
    let b = read(Role::IndependentObserve, observer.0, observer.1)?;
    if !a.same_release(&b) {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
