//! Original-source private native proof policy. A signed policy is not a
//! dispatch capability: the actual selected root/registry actors, immutable
//! namespace ownership, exact original SDK qualification and receipt must
//! still be proved before a native effect. No bucket/path fallback.
use crate::{
    command::{framed, read_frame, MetaScopeRoute},
    index::Hash,
    managed::format::{self, ManagedFormatIdentity, NativeProofNamespace},
    managed::slots::NativeSlotActor,
    object::ImmutableObjectRef,
    root::directory::{
        RootActorEnrollment, RootActorProcess, ROOT_DIRECTORY_SCOPE,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::policy::SourceScopePolicy,
    storage::{self, CodecError, Cursor, Kind},
};
use meta_common::digest::sha256 as sha;
pub const MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES: u64 = 8192;
pub const MAX_NATIVE_PROOF_POLICY_BYTES: usize = 16 * 1024;

fn h(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(v: &Hash) -> Result<(), CodecError> {
    if *v == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn sig(r: &mut Cursor<'_>) -> Result<[u8; 64], CodecError> {
    r.take(64)?.try_into().map_err(|_| CodecError::Truncated)
}
fn text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)
}
/// Full source authority and original independently approved exclusive
/// physical namespace commitment. namespace_epoch is NOT a probabilistic
/// UUID prefix: any cross-cluster move requires original ownership transfer
/// and preserves the sole source native issuance highwater.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeProofPolicyBody {
    pub root_route: MetaScopeRoute,
    pub source_route: MetaScopeRoute,
    pub source_policy_sha256: Hash,
    pub proof_root_uri: String,
    pub proof_provider_scope_sha256: Hash,
    pub exclusive_namespace_sha256: Hash,
    pub original_iceberg_sdk_acceptance_sha256: Hash,
    pub original_paimon_sdk_acceptance_sha256: Hash,
    pub writer: NativeSlotActor,
    pub observer: NativeSlotActor,
}
impl NativeProofPolicyBody {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.root_route.append(p)?;
        self.source_route.append(p)?;
        if self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.source_route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.root_route.cluster_incarnation != self.source_route.cluster_incarnation
            || self.root_route.group_id != self.source_route.group_id
        {
            return Err(CodecError::Inconsistent);
        }
        format::canonical_root(&self.proof_root_uri)?;
        if self.proof_root_uri.len() > 4096 {
            return Err(CodecError::Bounds);
        }
        nz(&self.source_policy_sha256)?;
        p.extend(self.source_policy_sha256);
        framed(p, self.proof_root_uri.as_bytes())?;
        for x in [
            &self.proof_provider_scope_sha256,
            &self.exclusive_namespace_sha256,
            &self.original_iceberg_sdk_acceptance_sha256,
            &self.original_paimon_sdk_acceptance_sha256,
        ] {
            nz(x)?;
            p.extend(x)
        }
        self.writer.append(p)?;
        self.observer.append(p)?;
        if self.writer.certificate_sha256 == self.observer.certificate_sha256
            || self.writer.permanent_process_sha256 == self.observer.permanent_process_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            root_route: MetaScopeRoute::read(r)?,
            source_route: MetaScopeRoute::read(r)?,
            source_policy_sha256: h(r)?,
            proof_root_uri: text(r)?,
            proof_provider_scope_sha256: h(r)?,
            exclusive_namespace_sha256: h(r)?,
            original_iceberg_sdk_acceptance_sha256: h(r)?,
            original_paimon_sdk_acceptance_sha256: h(r)?,
            writer: NativeSlotActor::read(r)?,
            observer: NativeSlotActor::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-NATIVE-PROOF-OWNERSHIP-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        Ok(sha(&self.canonical_bytes()?))
    }
    pub fn allocation_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = b"PANGROVA-META-NATIVE-EXCLUSIVE-NAMESPACE-ALLOCATION-V17\0".to_vec();
        framed(&mut p, self.proof_root_uri.as_bytes())?;
        p.extend(self.proof_provider_scope_sha256);
        p.extend(self.exclusive_namespace_sha256);
        Ok(p)
    }
    pub fn namespace(
        &self,
        original_signed_policy: ImmutableObjectRef,
    ) -> Result<NativeProofNamespace, CodecError> {
        let v = NativeProofNamespace {
            root_uri: self.proof_root_uri.clone(),
            provider_scope_sha256: self.proof_provider_scope_sha256,
            exclusive_namespace_sha256: self.exclusive_namespace_sha256,
            signed_policy_sha256: self.commitment()?,
            original_signed_policy,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Same-provider lexical namespace overlap remains denied even if scope
    /// hashes differ: aliases never establish physical disjointness.
    pub fn require_policy(
        &self,
        policy: &SourceScopePolicy,
        root: &MetaScopeRoute,
        source: &MetaScopeRoute,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if &self.root_route != root
            || &self.source_route != source
            || self.source_policy_sha256 != policy.commitment()?
        {
            return Err(CodecError::Inconsistent);
        }
        let (p, _, prefix) = format::canonical_root(&self.proof_root_uri)?;
        for (provider, other) in [
            (
                policy.frame_provider.provider,
                policy.frame_provider.key_prefix.as_str(),
            ),
            (
                policy.catalog_config_provider.provider,
                policy.catalog_config_provider.key_prefix.as_str(),
            ),
        ] {
            if p == provider && !crate::source::policy::private_prefixes_disjoint(prefix, other) {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub fn require_data_root(
        &self,
        original: &ImmutableObjectRef,
        data: &ManagedFormatIdentity,
    ) -> Result<(), CodecError> {
        self.namespace(original.clone())?.require_disjoint(data)
    }
    /// Exact selected current enrollment and permanent process identity. The
    /// original qualified SDK host may be the same Coordinator that writes;
    /// the independently signed observer cannot be the same physical process.
    pub fn require_actors(
        &self,
        root: &MetaScopeRoute,
        registry: &MetaScopeRoute,
        source: &MetaScopeRoute,
        writer: (&[u8], &[u8]),
        observer: (&[u8], &[u8]),
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if root != &self.root_route || source != &self.source_route {
            return Err(CodecError::Inconsistent);
        }
        let select = |raw: (&[u8], &[u8]),
                      actor: &NativeSlotActor|
         -> Result<RootActorEnrollment, CodecError> {
            let (rev, a) = RootActorEnrollment::decode(raw.0)?;
            let (pr, p) = RootActorProcess::decode(raw.1)?;
            if rev != actor.enrollment_revision
                || pr != rev
                || sha(raw.1) != actor.permanent_process_sha256
                || p != RootActorProcess::for_actor(&a)?
                || !a.permits_coordinator_read(root, registry, source, actor.certificate_sha256)
            {
                return Err(CodecError::Inconsistent);
            }
            Ok(a)
        };
        let w = select(writer, &self.writer)?;
        let o = select(observer, &self.observer)?;
        if w.process_incarnation == o.process_incarnation {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Root operator signature owns namespace allocation; independent original
/// release signature authenticates the same scoped body, not a naked digest.
/// Both pins are selected from existing trusted root/source policy, never
/// caller input to an actual command. This codec has no Apply/dispatch route.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedNativeProofPolicy {
    pub body: NativeProofPolicyBody,
    pub operator_key: Hash,
    pub operator_signature: [u8; 64],
    pub release_key: Hash,
    pub release_signature: [u8; 64],
    pub original: ImmutableObjectRef,
}
impl SignedNativeProofPolicy {
    fn append_signed(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.body.append(p)?;
        nz(&self.operator_key)?;
        nz(&self.release_key)?;
        if self.operator_key == self.release_key
            || self.operator_signature == [0; 64]
            || self.release_signature == [0; 64]
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.operator_key);
        p.extend(self.operator_signature);
        p.extend(self.release_key);
        p.extend(self.release_signature);
        Ok(())
    }
    pub fn original_wire(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY-V17\0".to_vec();
        self.append_signed(&mut p)?;
        if p.len() as u64 > MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let raw = self.original_wire()?;
        self.body.namespace(self.original.clone())?;
        if self.original.content_sha256 != sha(&raw) || self.original.size_bytes != raw.len() as i64
        {
            return Err(CodecError::Checksum);
        }
        self.append_signed(p)?;
        self.original.append(p, MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES)
    }
    fn read_signed(r: &mut Cursor<'_>, original: ImmutableObjectRef) -> Result<Self, CodecError> {
        let v = Self {
            body: NativeProofPolicyBody::read(r)?,
            operator_key: h(r)?,
            operator_signature: sig(r)?,
            release_key: h(r)?,
            release_signature: sig(r)?,
            original,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let body = NativeProofPolicyBody::read(r)?;
        let operator_key = h(r)?;
        let operator_signature = sig(r)?;
        let release_key = h(r)?;
        let release_signature = sig(r)?;
        let original = ImmutableObjectRef::read(r, MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES)?;
        let v = Self {
            body,
            operator_key,
            operator_signature,
            release_key,
            release_signature,
            original,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Exact original version readback from a historical head's immutable ref.
    /// Does not perform I/O or authorize historical reads; current ACL and
    /// actual original immutable provider proof remain mandatory.
    pub fn decode_original_wire(
        raw: &[u8],
        namespace: &NativeProofNamespace,
    ) -> Result<Self, CodecError> {
        const PREFIX: &[u8] = b"PANGROVA-META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY-V17\0";
        if !raw.starts_with(PREFIX) || raw.len() as u64 > MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(&raw[PREFIX.len()..]);
        let v = Self::read_signed(&mut r, namespace.original_signed_policy.clone())?;
        r.finish()?;
        if v.original_wire()? != raw || v.body.namespace(v.original.clone())? != *namespace {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify_historical(
        &self,
        crypto: &rustls::crypto::CryptoProvider,
        original_operator_pin: Hash,
        original_release_pin: Hash,
        namespace: &NativeProofNamespace,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.body.namespace(self.original.clone())? != *namespace {
            return Err(CodecError::Inconsistent);
        }
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &self.operator_key,
            original_operator_pin,
            &self.body.allocation_bytes()?,
            &self.operator_signature,
        )?;
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &self.release_key,
            original_release_pin,
            &self.body.canonical_bytes()?,
            &self.release_signature,
        )
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        crypto: &rustls::crypto::CryptoProvider,
        operator_pin: Hash,
        policy: &SourceScopePolicy,
        root: &MetaScopeRoute,
        source: &MetaScopeRoute,
    ) -> Result<NativeProofNamespace, CodecError> {
        self.append(&mut Vec::new())?;
        self.body.require_policy(policy, root, source)?;
        let raw = self.body.canonical_bytes()?;
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &self.operator_key,
            operator_pin,
            &self.body.allocation_bytes()?,
            &self.operator_signature,
        )?;
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &self.release_key,
            policy.native_release_signer_sha256,
            &raw,
            &self.release_signature,
        )?;
        self.body.namespace(self.original.clone())
    }
    pub fn encode(&self, rev: u64) -> Result<Vec<u8>, CodecError> {
        if rev == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = vec![5];
        self.append(&mut p)?;
        storage::encode(
            Kind::SourceScopePolicy,
            rev,
            format::MANAGED_SOURCE_FEATURES,
            &p,
            MAX_NATIVE_PROOF_POLICY_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = storage::decode(
            Kind::SourceScopePolicy,
            raw,
            format::MANAGED_SOURCE_FEATURES,
            MAX_NATIVE_PROOF_POLICY_BYTES,
        )?;
        if features != format::MANAGED_SOURCE_FEATURES {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        if r.u8()? != 5 {
            return Err(CodecError::Kind);
        }
        let v = Self::read(&mut r)?;
        r.finish()?;
        if v.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
pub fn native_proof_policy_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([51, 5]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(k)
}
#[cfg(test)]
mod tests {
    use super::*;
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
    #[test]
    fn exact_signed_namespace_structural_scope_and_independence() {
        let policy = crate::source::policy::tests::policy();
        let root = route(ROOT_DIRECTORY_SCOPE);
        let source = route(SECURITY_SOURCE_PUBLICATION_SCOPE);
        let body = NativeProofPolicyBody {
            root_route: root.clone(),
            source_route: source.clone(),
            source_policy_sha256: policy.commitment().unwrap(),
            proof_root_uri: "s3://control/private/native-proof".into(),
            proof_provider_scope_sha256: [4; 32],
            exclusive_namespace_sha256: [5; 32],
            original_iceberg_sdk_acceptance_sha256: [6; 32],
            original_paimon_sdk_acceptance_sha256: [7; 32],
            writer: actor(11),
            observer: actor(12),
        };
        body.require_policy(&policy, &root, &source).unwrap();
        let signed = SignedNativeProofPolicy {
            body: body.clone(),
            operator_key: [8; 32],
            operator_signature: [9; 64],
            release_key: [10; 32],
            release_signature: [11; 64],
            original: ImmutableObjectRef {
                provider: crate::object::ObjectProvider::S3,
                scope_sha256: [4; 32],
                object_key: format!(
                    "private/native-proof/native-policy/{}.bin",
                    crate::source::publication::hex(&body.commitment().unwrap())
                ),
                version_id: "v1".into(),
                size_bytes: 1,
                content_sha256: [1; 32],
            },
        };
        let mut signed = signed;
        let wire = signed.original_wire().unwrap();
        signed.original.size_bytes = wire.len() as i64;
        signed.original.content_sha256 = sha(&wire);
        assert_eq!(
            SignedNativeProofPolicy::decode(&signed.encode(8).unwrap()).unwrap(),
            (8, signed.clone())
        );
        let ns = signed.body.namespace(signed.original.clone()).unwrap();
        assert_eq!(
            SignedNativeProofPolicy::decode_original_wire(&wire, &ns).unwrap(),
            signed
        );
        let mut corrupt = wire.clone();
        corrupt[0] ^= 1;
        assert!(SignedNativeProofPolicy::decode_original_wire(&corrupt, &ns).is_err());
        let mut renewed = body.clone();
        renewed.writer = actor(13);
        renewed.root_route.directory_revision += 1;
        assert_eq!(
            renewed.allocation_bytes().unwrap(),
            body.allocation_bytes().unwrap()
        );
        assert_ne!(renewed.commitment().unwrap(), body.commitment().unwrap());
        let mut bad = body.clone();
        bad.proof_root_uri = "s3://alias/private/source-frames/sub".into();
        assert!(bad.require_policy(&policy, &root, &source).is_err());
        let mut bad = body.clone();
        bad.observer = bad.writer.clone();
        assert!(bad.canonical_bytes().is_err());
        let mut foreign = source.clone();
        foreign.owner_epoch += 1;
        assert!(body.require_policy(&policy, &root, &foreign).is_err());
        let mut changed = signed;
        changed.body.exclusive_namespace_sha256 = [15; 32];
        assert_ne!(
            changed.body.commitment().unwrap(),
            body.commitment().unwrap()
        );
        assert!(changed.encode(8).is_err());
    }
    #[cfg(feature = "bootstrap-signature")]
    #[test]
    fn actual_aws_lc_dual_signed_current_renewal_and_original_historical_policy() {
        use aws_lc_rs::{
            rand::SystemRandom,
            signature::{Ed25519KeyPair, KeyPair},
        };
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
        let mut policy = crate::source::policy::tests::policy();
        policy.native_release_signer_sha256 = release_pin;
        let root = route(ROOT_DIRECTORY_SCOPE);
        let source = route(SECURITY_SOURCE_PUBLICATION_SCOPE);
        let body = NativeProofPolicyBody {
            root_route: root.clone(),
            source_route: source.clone(),
            source_policy_sha256: policy.commitment().unwrap(),
            proof_root_uri: "s3://control/private/native-proof".into(),
            proof_provider_scope_sha256: [4; 32],
            exclusive_namespace_sha256: [5; 32],
            original_iceberg_sdk_acceptance_sha256: [6; 32],
            original_paimon_sdk_acceptance_sha256: [7; 32],
            writer: actor(11),
            observer: actor(12),
        };
        let seal = |body: NativeProofPolicyBody, version: &str| {
            let operator_signature = op
                .sign(&body.allocation_bytes().unwrap())
                .as_ref()
                .try_into()
                .unwrap();
            let release_signature = release
                .sign(&body.canonical_bytes().unwrap())
                .as_ref()
                .try_into()
                .unwrap();
            let original = ImmutableObjectRef {
                provider: crate::object::ObjectProvider::S3,
                scope_sha256: body.proof_provider_scope_sha256,
                object_key: format!(
                    "private/native-proof/native-policy/{}.bin",
                    crate::source::publication::hex(&body.commitment().unwrap())
                ),
                version_id: version.into(),
                size_bytes: 1,
                content_sha256: [1; 32],
            };
            let mut v = SignedNativeProofPolicy {
                body,
                operator_key: op_key,
                operator_signature,
                release_key,
                release_signature,
                original,
            };
            let wire = v.original_wire().unwrap();
            v.original.size_bytes = wire.len() as i64;
            v.original.content_sha256 = sha(&wire);
            v
        };
        let signed = seal(body.clone(), "v1");
        let crypto = rustls::crypto::aws_lc_rs::default_provider();
        let old = signed
            .verify(&crypto, op_pin, &policy, &root, &source)
            .unwrap();
        assert!(signed
            .verify(&crypto, [99; 32], &policy, &root, &source)
            .is_err());
        assert_eq!(
            SignedNativeProofPolicy::decode_original_wire(&signed.original_wire().unwrap(), &old)
                .unwrap(),
            signed
        );
        signed
            .verify_historical(&crypto, op_pin, release_pin, &old)
            .unwrap();
        let mut renewal = body;
        renewal.writer = actor(13);
        renewal.root_route.directory_revision += 1;
        let next_root = renewal.root_route.clone();
        let updated = seal(renewal, "v2");
        let new = updated
            .verify(&crypto, op_pin, &policy, &next_root, &source)
            .unwrap();
        assert_ne!(old, new);
        assert_eq!(
            old.exclusive_namespace_sha256,
            new.exclusive_namespace_sha256
        );
        assert_eq!(signed.operator_signature, updated.operator_signature);
        assert_ne!(signed.release_signature, updated.release_signature);
        assert!(signed
            .verify(&crypto, op_pin, &policy, &next_root, &source)
            .is_err());
        signed
            .verify_historical(&crypto, op_pin, release_pin, &old)
            .unwrap();
        assert!(updated
            .verify_historical(&crypto, op_pin, release_pin, &old)
            .is_err());
        let mut wrong = updated.clone();
        wrong.release_signature[0] ^= 1;
        let wire = wrong.original_wire().unwrap();
        wrong.original.content_sha256 = sha(&wire);
        assert!(wrong
            .verify(&crypto, op_pin, &policy, &next_root, &source)
            .is_err());
    }
}
