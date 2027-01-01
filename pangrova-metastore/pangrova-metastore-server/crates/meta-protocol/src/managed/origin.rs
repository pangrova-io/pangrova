//! Canonical signed original exclusive-namespace and historical native-name
//! authority evidence for command31/subtype3. A signature is ownership
//! attestation, never proof that the external roster was actually read or
//! that prior historical names/UNKNOWN effects are absent. Actual selected
//! root/source admin, provider original-version proof and complete original
//! baseline verification MUST produce the first admitted source cell.
#[cfg(feature = "bootstrap-signature")]
pub mod physical;
pub mod observation;
pub mod fresh;
mod rotation;
pub use rotation::NativePriorPolicy;
use crate::{
    command::{framed, read_frame},
    index::pages::{DomainLeaf, MAX_PAGE_BYTES},
    index::Hash,
    managed::format::{self as format, NativeProofNamespace},
    managed::names::NativeNameDomain,
    managed::policy::SignedNativeProofPolicy,
    object::{ImmutableObjectRef, ImmutableRootRef, RootLimits, RootOwner, RootType},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    storage::{CodecError, Cursor},
};
use meta_common::digest::sha256 as sha;
pub const MAX_NATIVE_ORIGIN_WIRE_BYTES: u64 = 64 * 1024;
const MAX_ORIGINAL_OWNER_ROSTER_BYTES: u64 = 128 * 1024 * 1024;

fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(h: &Hash) -> Result<(), CodecError> {
    if *h == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn sig(r: &mut Cursor<'_>) -> Result<[u8; 64], CodecError> {
    r.take(64)?.try_into().map_err(|_| CodecError::Truncated)
}
fn require_private_object(
    root_uri: &str,
    scope: Hash,
    object: &ImmutableObjectRef,
    kind: &str,
    max: u64,
) -> Result<(), CodecError> {
    let (provider, _, prefix) = format::canonical_root(root_uri)?;
    let key = format!(
        "{prefix}/native-origin/{kind}/{}.bin",
        crate::source::publication::hex(&object.content_sha256)
    );
    object.validate(max)?;
    if object.provider != provider || object.scope_sha256 != scope || object.object_key != key {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
/// Stable original allocation provenance; no current process or route here.
/// Both exact immutable owner roster and independent exclusive original
/// provider/namespace authority evidence have to be read, verified, and
/// checked against all source/format authority routes before installation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeExclusiveAllocation {
    pub origin_cluster_incarnation: Vec<u8>,
    pub original_authority_sha256: Hash,
    pub owner_roster_count: u64,
    pub owner_roster: ImmutableObjectRef,
    pub provider_authority_evidence: ImmutableObjectRef,
}
impl NativeExclusiveAllocation {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        crate::command::opaque(&self.origin_cluster_incarnation)?;
        nz(&self.original_authority_sha256)?;
        if self.owner_roster_count == 0 || self.owner_roster_count > 1_048_576 {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.origin_cluster_incarnation)?;
        p.extend(self.original_authority_sha256);
        p.extend(self.owner_roster_count.to_be_bytes());
        self.owner_roster
            .append(p, MAX_ORIGINAL_OWNER_ROSTER_BYTES)?;
        self.provider_authority_evidence
            .append(p, MAX_ORIGINAL_OWNER_ROSTER_BYTES)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            origin_cluster_incarnation: read_frame(r, 128)?,
            original_authority_sha256: hash(r)?,
            owner_roster_count: r.u64()?,
            owner_roster: ImmutableObjectRef::read(r, MAX_ORIGINAL_OWNER_ROSTER_BYTES)?,
            provider_authority_evidence: ImmutableObjectRef::read(
                r,
                MAX_ORIGINAL_OWNER_ROSTER_BYTES,
            )?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-EXCLUSIVE-NATIVE-ALLOCATION-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }
    pub fn require_policy(
        &self,
        policy: &SignedNativeProofPolicy,
        maximum_owner_records: u64,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.commitment()? != policy.body.exclusive_namespace_sha256
            || self.owner_roster_count > maximum_owner_records
        {
            return Err(CodecError::Inconsistent);
        }
        require_private_object(
            &policy.body.proof_root_uri,
            policy.body.proof_provider_scope_sha256,
            &self.owner_roster,
            "owner-roster",
            MAX_ORIGINAL_OWNER_ROSTER_BYTES,
        )?;
        require_private_object(
            &policy.body.proof_root_uri,
            policy.body.proof_provider_scope_sha256,
            &self.provider_authority_evidence,
            "provider-authority",
            MAX_ORIGINAL_OWNER_ROSTER_BYTES,
        )
    }
}
/// Actual pre-existing authoritative original physical-name population.
/// No invented destination LogId for a historical origin. Initial current
/// adoption gets a genuine committed destination LogId only after verified
/// original complete evidence; no partial baseline, or free-name inference
/// from absence of an object or a metadata row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeOriginalNameBaseline {
    FreshExclusive,
    CompleteHistorical { root: ImmutableRootRef },
}
fn limits() -> RootLimits {
    RootLimits {
        max_object_bytes: MAX_PAGE_BYTES as u64,
        max_member_count: i64::MAX as u64,
        activated_features: format::MANAGED_SOURCE_FEATURES,
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeOriginalNamespaceProof {
    pub allocation: NativeExclusiveAllocation,
    pub original_complete_authority_cut_sha256: Hash,
    pub complete_original_name_count: u64,
    pub complete_original_name_evidence: ImmutableObjectRef,
    pub baseline: NativeOriginalNameBaseline,
}
impl NativeOriginalNamespaceProof {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.allocation.append(p)?;
        nz(&self.original_complete_authority_cut_sha256)?;
        p.extend(self.original_complete_authority_cut_sha256);
        p.extend(self.complete_original_name_count.to_be_bytes());
        self.complete_original_name_evidence
            .append(p, MAX_ORIGINAL_OWNER_ROSTER_BYTES)?;
        match &self.baseline {
            NativeOriginalNameBaseline::FreshExclusive
                if self.complete_original_name_count == 0 =>
            {
                p.push(1)
            }
            NativeOriginalNameBaseline::CompleteHistorical { root }
                if self.complete_original_name_count > 0
                    && root.member_count == self.complete_original_name_count =>
            {
                p.push(2);
                framed(p, &root.encode(limits())?)?;
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let allocation = NativeExclusiveAllocation::read(r)?;
        let original_complete_authority_cut_sha256 = hash(r)?;
        let complete_original_name_count = r.u64()?;
        let complete_original_name_evidence =
            ImmutableObjectRef::read(r, MAX_ORIGINAL_OWNER_ROSTER_BYTES)?;
        let baseline = match r.u8()? {
            1 => NativeOriginalNameBaseline::FreshExclusive,
            2 => NativeOriginalNameBaseline::CompleteHistorical {
                root: ImmutableRootRef::decode(
                    &read_frame(r, crate::object::MAX_ROOT_REF_BYTES)?,
                    limits(),
                )?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            allocation,
            original_complete_authority_cut_sha256,
            complete_original_name_count,
            complete_original_name_evidence,
            baseline,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-NATIVE-COMPLETE-NAMESPACE-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        Ok(sha(&self.canonical_bytes()?))
    }
    pub fn require_policy(
        &self,
        policy: &SignedNativeProofPolicy,
        maximum_owner_records: u64,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        self.allocation
            .require_policy(policy, maximum_owner_records)?;
        require_private_object(
            &policy.body.proof_root_uri,
            policy.body.proof_provider_scope_sha256,
            &self.complete_original_name_evidence,
            "complete-names",
            MAX_ORIGINAL_OWNER_ROSTER_BYTES,
        )?;
        if matches!(self.baseline, NativeOriginalNameBaseline::FreshExclusive)
            && self.allocation.origin_cluster_incarnation
                != policy.body.root_route.cluster_incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        if let NativeOriginalNameBaseline::CompleteHistorical { root } = &self.baseline {
            let d = NativeNameDomain::from_policy(&policy.body)?;
            if root.root_type != RootType::NativePhysicalNameCustody
                || root.owner
                    != (RootOwner::NativePhysicalNames {
                        scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                        exclusive_namespace_sha256: policy.body.exclusive_namespace_sha256,
                    })
                || root.accepted_source_sha256 != d.commitment()?
                || root.required_features != format::MANAGED_SOURCE_FEATURES
            {
                return Err(CodecError::Inconsistent);
            }
            d.require_object(&root.object)?;
        }
        Ok(())
    }
}
/// Same two exact pinned signing identities as the native proof policy, now
/// signing the complete ORIGINAL namespace evidence and origin cut. The
/// immutable original signed body itself is kept externally (one reference
/// in the current custody owner), not duplicated as unbounded Meta history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedNativeOriginalNamespaceProof {
    pub body: NativeOriginalNamespaceProof,
    pub operator_signature: [u8; 64],
    pub release_signature: [u8; 64],
    pub original: ImmutableObjectRef,
}
impl SignedNativeOriginalNamespaceProof {
    fn signed_body(&self) -> Result<Vec<u8>, CodecError> {
        if self.operator_signature == [0; 64] || self.release_signature == [0; 64] {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-META-ORIGINAL-SIGNED-NATIVE-NAMESPACE-V17\0".to_vec();
        self.body.append(&mut p)?;
        p.extend(self.operator_signature);
        p.extend(self.release_signature);
        if p.len() as u64 > MAX_NATIVE_ORIGIN_WIRE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let bytes = self.signed_body()?;
        if self.original.size_bytes != bytes.len() as i64
            || self.original.content_sha256 != sha(&bytes)
        {
            return Err(CodecError::Checksum);
        }
        self.body.append(p)?;
        p.extend(self.operator_signature);
        p.extend(self.release_signature);
        self.original.append(p, MAX_NATIVE_ORIGIN_WIRE_BYTES)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            body: NativeOriginalNamespaceProof::read(r)?,
            operator_signature: sig(r)?,
            release_signature: sig(r)?,
            original: ImmutableObjectRef::read(r, MAX_NATIVE_ORIGIN_WIRE_BYTES)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify_signatures(
        &self,
        policy: &SignedNativeProofPolicy,
        maximum_owner_records: u64,
        crypto: &rustls::crypto::CryptoProvider,
        operator_pin: Hash,
        release_pin: Hash,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        self.body.require_policy(policy, maximum_owner_records)?;
        require_private_object(
            &policy.body.proof_root_uri,
            policy.body.proof_provider_scope_sha256,
            &self.original,
            "signed-proof",
            MAX_NATIVE_ORIGIN_WIRE_BYTES,
        )?;
        let body = self.body.canonical_bytes()?;
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &policy.operator_key,
            operator_pin,
            &body,
            &self.operator_signature,
        )?;
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &policy.release_key,
            release_pin,
            &body,
            &self.release_signature,
        )
    }
    /// Actual physical read+complete original authority proof is required in
    /// the selected stage separately; this method does not create a root.
    pub fn original_wire(&self) -> Result<Vec<u8>, CodecError> {
        self.signed_body()
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeProofPolicyInstallAction {
    /// Freeze actual signed inputs for read-only observation; no policy is installed.
    ReserveOriginalObservation { origin: SignedNativeOriginalNamespaceProof },
    WitnessOriginalBytes { reservation_sha256: Hash, reservation_revision: u64, physical_sha256: Hash },
    WitnessFreshAllocation(fresh::FreshWitness),
    Initial {
        origin: SignedNativeOriginalNamespaceProof,
    },
    Refresh {
        expected_policy_sha256: Hash,
        expected_global_custody_sha256: Hash,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallNativeProofPolicy {
    pub administrator_certificate_sha256: Hash,
    pub administrator_enrollment_revision: u64,
    pub qualification: SignedNativeProofPolicy,
    pub action: NativeProofPolicyInstallAction,
}
impl InstallNativeProofPolicy {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.administrator_certificate_sha256)?;
        if self.administrator_enrollment_revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.administrator_certificate_sha256);
        p.extend(self.administrator_enrollment_revision.to_be_bytes());
        self.qualification.append(p)?;
        match &self.action {
            NativeProofPolicyInstallAction::ReserveOriginalObservation { origin } => {
                p.push(3);
                origin.append(p)?;
            }
            NativeProofPolicyInstallAction::WitnessOriginalBytes { reservation_sha256, reservation_revision, physical_sha256 } => {
                nz(reservation_sha256)?;
                nz(physical_sha256)?;
                if *reservation_revision == 0 { return Err(CodecError::Bounds); }
                p.push(4);
                p.extend(reservation_sha256);
                p.extend(reservation_revision.to_be_bytes());
                p.extend(physical_sha256);
            }
            NativeProofPolicyInstallAction::WitnessFreshAllocation(w) => {p.push(5); w.append(p)?;}
            NativeProofPolicyInstallAction::Initial { origin } => {
                p.push(1);
                origin.append(p)?;
            }
            NativeProofPolicyInstallAction::Refresh {
                expected_policy_sha256,
                expected_global_custody_sha256,
            } => {
                p.push(2);
                nz(expected_policy_sha256)?;
                nz(expected_global_custody_sha256)?;
                p.extend(expected_policy_sha256);
                p.extend(expected_global_custody_sha256);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let administrator_certificate_sha256 = hash(r)?;
        let administrator_enrollment_revision = r.u64()?;
        let qualification = SignedNativeProofPolicy::read(r)?;
        let action = match r.u8()? {
            3 => NativeProofPolicyInstallAction::ReserveOriginalObservation { origin: SignedNativeOriginalNamespaceProof::read(r)? },
            4 => NativeProofPolicyInstallAction::WitnessOriginalBytes { reservation_sha256: hash(r)?, reservation_revision: r.u64()?, physical_sha256: hash(r)? },
            5 => NativeProofPolicyInstallAction::WitnessFreshAllocation(fresh::FreshWitness::read(r)?),
            1 => NativeProofPolicyInstallAction::Initial {
                origin: SignedNativeOriginalNamespaceProof::read(r)?,
            },
            2 => NativeProofPolicyInstallAction::Refresh {
                expected_policy_sha256: hash(r)?,
                expected_global_custody_sha256: hash(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            administrator_certificate_sha256,
            administrator_enrollment_revision,
            qualification,
            action,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Current root/actor rotation must not reset global names or replace an
    /// active original global-name fold. Actual state must additionally prove
    /// complete current ordinary native slot custody/role semantics, and exact
    /// signed provider/source qualification before admitting this transition.
    pub fn require_refresh(
        &self,
        selected: &SignedNativeProofPolicy,
        custody: &crate::managed::names::NativeNameCustody,
    ) -> Result<NativeProofNamespace, CodecError> {
        let NativeProofPolicyInstallAction::Refresh {
            expected_policy_sha256,
            expected_global_custody_sha256,
        } = self.action
        else {
            return Err(CodecError::Kind);
        };
        rotation::require_writer_only(selected, &self.qualification)?;
        if expected_policy_sha256 != selected.body.commitment()?
            || expected_global_custody_sha256 != custody.commitment()?
            || custody.active.is_some() || custody.active_reservation.is_some()
            || custody.domain != NativeNameDomain::from_policy(&selected.body)?
            || custody.domain != NativeNameDomain::from_policy(&self.qualification.body)?
            || self.qualification.body.allocation_bytes()? != selected.body.allocation_bytes()?
        {
            return Err(CodecError::Inconsistent);
        }
        self.qualification
            .body
            .namespace(self.qualification.original.clone())
    }
}

#[cfg(all(test, feature = "bootstrap-signature"))]
mod tests {
    use super::*;
    use crate::{
        command::MetaScopeRoute, managed::policy::NativeProofPolicyBody,
        managed::slots::NativeSlotActor, object::ObjectProvider,
        root::directory::ROOT_DIRECTORY_SCOPE,
    };
    use aws_lc_rs::{
        rand::SystemRandom,
        signature::{Ed25519KeyPair, KeyPair},
    };
    fn route(scope: &[u8]) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"home".to_vec(),
            scope_id: scope.to_vec(),
            owner_epoch: 1,
            directory_revision: 4,
            authority_epoch: 1,
        }
    }
    fn actor(n: u8) -> NativeSlotActor {
        NativeSlotActor {
            certificate_sha256: [n; 32],
            permanent_process_sha256: [n + 10; 32],
            enrollment_revision: 2,
        }
    }
    fn original(kind: &str, raw: &[u8]) -> ImmutableObjectRef {
        let content_sha256 = sha(raw);
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [4; 32],
            object_key: format!(
                "private/native-proof/native-origin/{kind}/{}.bin",
                crate::source::publication::hex(&content_sha256)
            ),
            version_id: "v1".into(),
            size_bytes: raw.len() as i64,
            content_sha256,
        }
    }
    #[test]
    fn actual_dual_signed_origin_complete_empty_binding_and_command31_subtype3() {
        let rng = SystemRandom::new();
        let op = Ed25519KeyPair::from_pkcs8(Ed25519KeyPair::generate_pkcs8(&rng).unwrap().as_ref())
            .unwrap();
        let release =
            Ed25519KeyPair::from_pkcs8(Ed25519KeyPair::generate_pkcs8(&rng).unwrap().as_ref())
                .unwrap();
        let op_key: Hash = op.public_key().as_ref().try_into().unwrap();
        let release_key: Hash = release.public_key().as_ref().try_into().unwrap();
        let op_pin = sha(&op_key);
        let release_pin = sha(&release_key);
        let mut scope_policy = crate::source::policy::tests::policy();
        scope_policy.native_release_signer_sha256 = release_pin;
        let allocation = NativeExclusiveAllocation {
            origin_cluster_incarnation: b"cluster".to_vec(),
            original_authority_sha256: [17; 32],
            owner_roster_count: 1,
            owner_roster: original("owner-roster", b"isolated original fixture scope roster"),
            provider_authority_evidence: original(
                "provider-authority",
                b"isolated fixture authority",
            ),
        };
        let root = route(ROOT_DIRECTORY_SCOPE);
        let source = route(SECURITY_SOURCE_PUBLICATION_SCOPE);
        let body = NativeProofPolicyBody {
            root_route: root.clone(),
            source_route: source.clone(),
            source_policy_sha256: scope_policy.commitment().unwrap(),
            proof_root_uri: "s3://control/private/native-proof".into(),
            proof_provider_scope_sha256: [4; 32],
            exclusive_namespace_sha256: allocation.commitment().unwrap(),
            original_iceberg_sdk_acceptance_sha256: [6; 32],
            original_paimon_sdk_acceptance_sha256: [7; 32],
            writer: actor(11),
            observer: actor(12),
        };
        let external = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [4; 32],
            object_key: format!(
                "private/native-proof/native-policy/{}.bin",
                crate::source::publication::hex(&body.commitment().unwrap())
            ),
            version_id: "v1".into(),
            size_bytes: 1,
            content_sha256: [1; 32],
        };
        let mut policy = SignedNativeProofPolicy {
            operator_key: op_key,
            operator_signature: op
                .sign(&body.allocation_bytes().unwrap())
                .as_ref()
                .try_into()
                .unwrap(),
            release_key,
            release_signature: release
                .sign(&body.canonical_bytes().unwrap())
                .as_ref()
                .try_into()
                .unwrap(),
            body,
            original: external,
        };
        let wire = policy.original_wire().unwrap();
        policy.original.content_sha256 = sha(&wire);
        policy.original.size_bytes = wire.len() as i64;
        let body = NativeOriginalNamespaceProof {
            allocation,
            original_complete_authority_cut_sha256: [18; 32],
            complete_original_name_count: 0,
            complete_original_name_evidence: original(
                "complete-names",
                b"isolated signed zero-count proof fixture",
            ),
            baseline: NativeOriginalNameBaseline::FreshExclusive,
        };
        let raw = body.canonical_bytes().unwrap();
        let mut origin = SignedNativeOriginalNamespaceProof {
            operator_signature: op.sign(&raw).as_ref().try_into().unwrap(),
            release_signature: release.sign(&raw).as_ref().try_into().unwrap(),
            body,
            original: original("signed-proof", b"placeholder"),
        };
        origin.original = original("signed-proof", &origin.original_wire().unwrap());
        let crypto = rustls::crypto::aws_lc_rs::default_provider();
        policy
            .verify(&crypto, op_pin, &scope_policy, &root, &source)
            .unwrap();
        origin
            .verify_signatures(&policy, 32, &crypto, op_pin, release_pin)
            .unwrap();
        assert!(origin
            .verify_signatures(&policy, 0, &crypto, op_pin, release_pin)
            .is_err());
        let mut wrong = origin.clone();
        wrong.body.complete_original_name_count = 1;
        assert!(wrong.original_wire().is_err());
        let body = crate::source::publication::SourceIntent::QualifyNativeProofPolicy(Box::new(
            InstallNativeProofPolicy {
                administrator_certificate_sha256: [20; 32],
                administrator_enrollment_revision: 1,
                qualification: policy.clone(),
                action: NativeProofPolicyInstallAction::Initial {
                    origin: origin.clone(),
                },
            },
        ));
        assert_eq!(
            body.require_ordinary_authority(),
            Err(crate::source::publication::SourceAuthorityRejection::Unsupported)
        );
        let wire = body.encode_body().unwrap();
        assert_eq!(wire[0], 3);
        assert_eq!(
            crate::source::publication::SourceIntent::decode_body(31, &wire).unwrap(),
            body
        );
        let receipt = crate::source::publication::SourceAuthorityReceipt {
            operation_id: b"policy".to_vec(),
            intent_sha256: [21; 32],
            absolute_deadline: crate::command::InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            applied_revision: 5,
            outcome: crate::source::publication::SourceOutcome::NativeProofPolicyQualified {
                policy_sha256: policy.body.commitment().unwrap(),
                exclusive_namespace_sha256: policy.body.exclusive_namespace_sha256,
                custody_root_sha256: [22; 32],
            },
        };
        body.require_outcome(&receipt.outcome).unwrap();
        let raw = receipt.encode(64 * 1024).unwrap();
        assert_eq!(
            crate::source::publication::SourceAuthorityReceipt::decode(&raw, 64 * 1024).unwrap(),
            receipt
        );
        // A real signed policy is not an installed proof when the operator
        // merely authorizes an independent read of the frozen original set.
        use crate::source::publication::{SourceCell, SourceIntent, SourceOutcome};
        use observation::NativeOriginInspection;
        // A real successor uses a fresh release signature and a new exact
        // immutable object. Neither the allocation nor its observer changes.
        {
            use crate::{managed::names::{NativeNameCustody, NativeNameRoot}, storage::PersistedLogId};
            let at = |index| PersistedLogId { term: 2, node_id: 1, index };
            let custody = NativeNameCustody {
                active_reservation: None, last_promotion: None, confirmed_scope: Vec::new(),
                domain: NativeNameDomain::from_policy(&policy.body).unwrap(),
                original_origin: origin.original.clone(), published: NativeNameRoot::empty(),
                active: None, changed_at: at(5),
            };
            let mut next = policy.clone();
            next.body.writer = actor(13);
            next.original.object_key = format!("private/native-proof/native-policy/{}.bin",
                crate::source::publication::hex(&next.body.commitment().unwrap()));
            next.original.content_sha256 = sha(&next.original_wire().unwrap());
            assert!(next.verify(&crypto, op_pin, &scope_policy, &root, &source).is_err());
            next.release_signature = release.sign(&next.body.canonical_bytes().unwrap()).as_ref().try_into().unwrap();
            next.original.content_sha256 = sha(&next.original_wire().unwrap());
            next.verify(&crypto, op_pin, &scope_policy, &root, &source).unwrap();
            let rotate = InstallNativeProofPolicy {
                administrator_certificate_sha256: [20; 32], administrator_enrollment_revision: 1,
                qualification: next.clone(),
                action: NativeProofPolicyInstallAction::Refresh {
                    expected_policy_sha256: policy.body.commitment().unwrap(),
                    expected_global_custody_sha256: custody.commitment().unwrap(),
                },
            };
            rotate.require_refresh(&policy, &custody).unwrap();
            let mut canonical = b"PANGROVA-NATIVE-WRITER-REFRESH-V17\0".to_vec();
            canonical.extend(rotate.inspection_wire().unwrap());
            assert_eq!(rotate.install_operation().unwrap(), Some(sha(&canonical)));
            let intent = SourceIntent::QualifyNativeProofPolicy(Box::new(rotate.clone()));
            intent.require_ordinary_authority().unwrap();
            assert_eq!(SourceIntent::decode_body(31, &intent.encode_body().unwrap()).unwrap(), intent);
            let old = NativePriorPolicy {
                policy: policy.clone(), installed_revision: 5, retired_at: at(9),
                successor_sha256: next.body.commitment().unwrap(),
                custody_sha256: custody.commitment().unwrap(), custody_changed_at: at(5),
            };
            old.require_successor(&next, 9).unwrap();
            assert!(old.require_successor(&next, 10).is_err());
            // The second INSERT must retain the original head's exact proof.
            // Its writer may never substitute the new signed policy in that head.
            let parent = old.policy.body.namespace(old.policy.original.clone()).unwrap();
            old.policy.verify_historical(&crypto, op_pin, release_pin, &parent).unwrap();
            assert!(next.verify_historical(&crypto, op_pin, release_pin, &parent).is_err());
            let mut substituted = parent.clone();
            substituted.original_signed_policy.version_id.push_str("-different");
            assert!(old.policy.verify_historical(&crypto, op_pin, release_pin, &substituted).is_err());
            let cell = SourceCell::NativePriorPolicy(Box::new(old));
            assert_eq!(SourceCell::decode(&cell.encode(9).unwrap()).unwrap(), (9, cell));
            let mut moved = custody.clone();
            moved.changed_at = at(6);
            assert!(rotate.require_refresh(&policy, &moved).is_err());
            assert!(rotate.require_refresh(&next, &custody).is_err());
            let mut wrong = rotate.clone();
            wrong.qualification.body.observer = actor(14);
            assert!(wrong.require_refresh(&policy, &custody).is_err());
            wrong = rotate.clone();
            wrong.qualification.body.proof_root_uri.push_str("/other");
            assert!(wrong.require_refresh(&policy, &custody).is_err());
            wrong = rotate;
            wrong.qualification.original = policy.original.clone();
            assert!(wrong.require_refresh(&policy, &custody).is_err());
        }
        let reserved=InstallNativeProofPolicy {
            administrator_certificate_sha256:[20;32],administrator_enrollment_revision:1,
            qualification:policy.clone(),action:NativeProofPolicyInstallAction::ReserveOriginalObservation {origin:origin.clone()},
        };
        let id=reserved.inspection_operation().unwrap().unwrap();
        let expected=reserved.physical_commitment().unwrap();
        let intent=SourceIntent::QualifyNativeProofPolicy(Box::new(reserved.clone()));
        intent.require_ordinary_authority().unwrap();
        assert_eq!(SourceIntent::decode_body(31,&intent.encode_body().unwrap()).unwrap(),intent);
        assert!(intent.require_outcome(&receipt.outcome).is_err());
        intent.require_outcome(&SourceOutcome::NativeOriginInspection(id)).unwrap();
        let row=NativeOriginInspection {original:reserved.clone(),reserved_at:crate::storage::PersistedLogId{term:1,node_id:1,index:7},
            valid_through:crate::command::InstantValue{epoch_second:600,nano:0},witnessed_at:None};
        let stored=SourceCell::NativeOriginInspection(Box::new(row.clone()));
        assert_eq!(SourceCell::decode(&stored.encode(7).unwrap()).unwrap(),(7,stored));
        let mut witness=reserved.clone();
        witness.action=NativeProofPolicyInstallAction::WitnessOriginalBytes {reservation_sha256:id,reservation_revision:7,physical_sha256:expected};
        row.require_witness(&witness).unwrap();
        assert_ne!(witness.inspection_operation().unwrap(),Some(id));
        for (rev,physical) in [(8,expected),(7,[3;32])] {
            witness.action=NativeProofPolicyInstallAction::WitnessOriginalBytes {reservation_sha256:id,reservation_revision:rev,physical_sha256:physical};
            assert!(row.require_witness(&witness).is_err());
        }
        // This is a cryptographic/codec test only; actual external roster and
        // original provider custody are not proved by these synthetic bytes.
    }
}
