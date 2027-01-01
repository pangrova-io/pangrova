//! Positive, independent original authority import proof. This receipt
//! records verified immutable manifest provenance, never a user privilege.
//! It is admitted only under the original pending scope recovery actor;
//! the activation scanner independently checks every actual primary row.
use crate::{
    command::{framed, read_frame},
    index::Hash,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    root::scope::ScopeRecoveryPending,
    source::acl::FEATURE_SOURCE_PUBLICATION,
    source::policy::{InitialSourceAuthority, SourceScopePolicy},
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
use sha2::{Digest, Sha256};

pub const MAX_RECEIPT_BYTES: usize = 8192;
const DOMAIN: &[u8] = b"PANGROVA-META-ORIGINAL-INITIAL-SOURCE-AUTHORITY-READBACK-V17\0";
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn log(r: &mut Cursor<'_>) -> Result<PersistedLogId, CodecError> {
    Ok(PersistedLogId {
        term: r.u64()?,
        node_id: r.u64()?,
        index: r.u64()?,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceBootstrapEvidence {
    pub pending: ScopeRecoveryPending,
    pub observed_cut: PersistedLogId,
    pub policy_sha256: Hash,
    pub verified_original_authority: InitialSourceAuthority,
    pub signer_key: Hash,
    pub signature: [u8; 64],
}
impl SourceBootstrapEvidence {
    /// The independent signer certifies the actual original provider exact
    /// version/readback + native-authority roster, at this exact pending cut.
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-SOURCE-BOOTSTRAP-COMPLETE-OPERATION-V17\0".to_vec();
        framed(&mut p, &self.pending.encode()?)?;
        p.extend(self.policy_sha256);
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        if p.len() > MAX_RECEIPT_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_RECEIPT_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let v = Self::read(&mut r)?;
        r.finish()?;
        if v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn canonical_signed_body(&self) -> Result<Vec<u8>, CodecError> {
        if self.pending.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || !self.pending.created.at_or_before(self.observed_cut)
            || self.policy_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = DOMAIN.to_vec();
        framed(&mut p, &self.pending.encode()?)?;
        self.observed_cut.append_payload(&mut p);
        p.extend(self.policy_sha256);
        self.verified_original_authority.append(&mut p)?;
        Ok(p)
    }
    pub fn require_current(
        &self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.canonical_signed_body()?;
        if &self.pending != pending
            || !self.observed_cut.at_or_before(previous)
            || self.policy_sha256 != policy.commitment()?
            || self.signer_key == [0; 32]
            || self.signature == [0; 64]
            || <[u8; 32]>::from(Sha256::digest(self.signer_key))
                != policy.bootstrap_authority_signer_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        policy
            .initial_authority
            .require_verified(&self.verified_original_authority)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        previous: PersistedLogId,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<(), CodecError> {
        self.require_current(pending, policy, previous)?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.signer_key,
            policy.bootstrap_authority_signer_sha256,
            &self.canonical_signed_body()?,
            &self.signature,
        )
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.canonical_signed_body()?;
        if self.signer_key == [0; 32] || self.signature == [0; 64] {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.pending.encode()?)?;
        self.observed_cut.append_payload(p);
        p.extend(self.policy_sha256);
        self.verified_original_authority.append(p)?;
        p.extend(self.signer_key);
        p.extend(self.signature);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            pending: ScopeRecoveryPending::decode(&read_frame(r, 2048)?)?,
            observed_cut: log(r)?,
            policy_sha256: hash(r)?,
            verified_original_authority: InitialSourceAuthority::read(r)?,
            signer_key: hash(r)?,
            signature: r.take(64)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

/// Exact one-time receipt retained in the same selected scope state after
/// real signature verification and independent current pending-role check.
/// The private constructors do not provide an alternative grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceBootstrapReceipt {
    /// Derived by the selected complete page scan, never supplied by the signer or RPC.
    pub initial_rows_sha256: Hash,
    pub evidence: SourceBootstrapEvidence,
    pub admitted: PersistedLogId,
}
impl SourceBootstrapReceipt {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.initial_rows_sha256 == [0; 32]
            || self.admitted.index == 0
            || !self.evidence.observed_cut.at_or_before(self.admitted)
            || self.evidence.observed_cut.index >= self.admitted.index
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = vec![2];
        self.admitted.append_payload(&mut p);
        self.evidence.append(&mut p)?;
        p.extend(self.initial_rows_sha256);
        storage::encode(
            Kind::SourceScopePolicy,
            self.admitted.index,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_RECEIPT_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        let (revision, features, p) = storage::decode(
            Kind::SourceScopePolicy,
            raw,
            FEATURE_SOURCE_PUBLICATION,
            MAX_RECEIPT_BYTES,
        )?;
        if features != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        if r.u8()? != 2 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            admitted: log(&mut r)?,
            evidence: SourceBootstrapEvidence::read(&mut r)?,
            initial_rows_sha256: hash(&mut r)?,
        };
        r.finish()?;
        if v.admitted.index != revision || v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
/// Unconstructible outside this module except by actual configured crypto
/// verification. A selected byte-for-byte receipt match is still required
/// at activation, so the token cannot be transplanted across pending cuts.
pub struct VerifiedSourceBootstrap {
    receipt: SourceBootstrapReceipt,
}
impl VerifiedSourceBootstrap {
    #[cfg(feature = "bootstrap-signature")]
    pub fn qualify(
        receipt: SourceBootstrapReceipt,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        previous: PersistedLogId,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Self, CodecError> {
        receipt.encode()?;
        if !receipt.admitted.at_or_before(previous) {
            return Err(CodecError::Inconsistent);
        }
        receipt
            .evidence
            .verify(pending, policy, previous, provider)?;
        Ok(Self { receipt })
    }
    pub fn require_selected(
        &self,
        raw: &[u8],
        initial_rows_sha256: Hash,
        pending: &ScopeRecoveryPending,
        policy: &SourceScopePolicy,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        if self.receipt.initial_rows_sha256 != initial_rows_sha256
            || self.receipt.encode()? != raw
            || !self.receipt.admitted.at_or_before(previous)
        {
            return Err(CodecError::Inconsistent);
        }
        self.receipt
            .evidence
            .require_current(pending, policy, previous)
    }
}
pub fn source_bootstrap_receipt_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([51, 2]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(k)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::MetaScopeRoute;
    #[test]
    fn exact_scope_pending_cut_and_original_manifest_provenance() {
        let mut policy = crate::source::policy::tests::policy();
        let signer = [11; 32];
        policy.bootstrap_authority_signer_sha256 = Sha256::digest(signer).into();
        let created = PersistedLogId {
            term: 1,
            node_id: 1,
            index: 8,
        };
        let pending = ScopeRecoveryPending {
            route: MetaScopeRoute {
                cluster_incarnation: b"test-cluster".to_vec(),
                scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                group_id: vec![1],
                owner_epoch: 1,
                authority_epoch: 1,
                directory_revision: 8,
            },
            created,
            membership: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 3,
            },
            group_descriptor_sha256: [10; 32],
        };
        let cut = PersistedLogId {
            index: 12,
            ..created
        };
        let evidence = SourceBootstrapEvidence {
            pending: pending.clone(),
            observed_cut: cut,
            policy_sha256: policy.commitment().unwrap(),
            verified_original_authority: policy.initial_authority.clone(),
            signer_key: signer,
            signature: [12; 64],
        };
        // Structural/provenance checks only. No synthetic signature is qualified.
        evidence.require_current(&pending, &policy, cut).unwrap();
        let mut changed_pending = pending.clone();
        changed_pending.group_descriptor_sha256 = [17; 32];
        assert!(evidence
            .require_current(&changed_pending, &policy, cut)
            .is_err());
        assert!(evidence
            .require_current(&pending, &policy, created)
            .is_err());
        let mut changed = evidence.clone();
        changed
            .verified_original_authority
            .exact_manifest
            .version_id = "foreign".into();
        assert!(changed.require_current(&pending, &policy, cut).is_err());
        let mut changed = evidence.clone();
        changed.signer_key = [13; 32];
        assert!(changed.require_current(&pending, &policy, cut).is_err());
        let receipt = SourceBootstrapReceipt {
            initial_rows_sha256: [9; 32],
            evidence,
            admitted: PersistedLogId { index: 13, ..cut },
        };
        assert!(SourceBootstrapReceipt {
            initial_rows_sha256: [0; 32],
            ..receipt.clone()
        }
        .encode()
        .is_err());
        let raw = receipt.encode().unwrap();
        assert_eq!(SourceBootstrapReceipt::decode(&raw).unwrap(), receipt);
        // Generation belongs only to local key selection. Both independently
        // restored physical generations reconstruct the same semantic receipt.
        let first = source_bootstrap_receipt_key(7).unwrap();
        let second = source_bootstrap_receipt_key(19).unwrap();
        assert_ne!(first, second);
        assert_eq!(&first[9..], &second[9..]);
        assert_eq!(
            SourceBootstrapReceipt::decode(&raw)
                .unwrap()
                .encode()
                .unwrap(),
            raw
        );
        assert!(SourceScopePolicy::decode(&receipt.encode().unwrap()).is_err());
        assert!(SourceBootstrapReceipt::decode(&policy.encode(8).unwrap()).is_err());
        assert!(SourceBootstrapReceipt {
            admitted: cut,
            ..receipt
        }
        .encode()
        .is_err());
    }
}
