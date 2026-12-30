//! Independent original signed Native ABI49 and immutable source-frame
//! provider qualification. Both existing Java canonical signed bodies are
//! verified on the same current source/administrator and committed scope
//! policy, never derived from a Coordinator role or a URI.
#[cfg(feature = "bootstrap-signature")]
use crate::source::stage::SignedSourceQualification;
use crate::{
    command::{framed, read_frame, MetaScopeRoute},
    index::Hash,
    root::directory::{
        RootActorEnrollment, RootActorRole, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::policy::SourceScopePolicy,
    source::publication::{SourceHead, SourceIdentity},
    storage::{CodecError, Cursor},
};
pub mod scalar_btree;
const MAX_ROLE_BODY: usize = 4096;
const ORIGINAL_SIGNATURE_DOMAIN: &str = "pangrova-independent-role-acceptance-v1";
const NATIVE_ROLE: &str = "LANCE_BLOB_EXTENT_PACK";
const FRAME_ROLE: &str = "META_SOURCE_FRAME_PROVIDER";
const CONFIG_ROLE: &str = "META_CATALOG_CONFIG_PROVIDER";
const JOURNAL_ROLE: &str = "META_QUERY_JOURNAL_PROVIDER";
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn ascii(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let bytes = read_frame(r, 256)?;
    if bytes.is_empty()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
    {
        return Err(CodecError::NonCanonical);
    }
    String::from_utf8(bytes).map_err(|_| CodecError::Utf8)
}
fn hex_bytes(s: &str) -> Result<Hash, CodecError> {
    if s.len() != 64
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(CodecError::NonCanonical);
    }
    let nibble = |b: u8| {
        if b.is_ascii_digit() {
            b - b'0'
        } else {
            b - b'a' + 10
        }
    };
    let mut out = [0; 32];
    for (i, pair) in s.as_bytes().chunks_exact(2).enumerate() {
        out[i] = nibble(pair[0]) * 16 + nibble(pair[1]);
    }
    nz(&out)?;
    Ok(out)
}
/// Exact Java TrustedReleaseEvidence.Acceptance.canonicalPayload reader.
/// Each original signed field is ASCII restricted, hence Java writeUTF is
/// exactly a u16 byte length followed by bytes. No other role is admitted.
#[derive(Clone, Debug, Eq, PartialEq)]
struct OriginalRoleAcceptance {
    role: String,
    source_commit: String,
    release_tag: String,
    classifier: String,
    ci_run_id: String,
    ci_run_attempt: String,
    coordinator: Hash,
    worker: Hash,
    native: Hash,
    inventory: Hash,
    name: String,
    acceptance: Hash,
    cohort: String,
}
impl OriginalRoleAcceptance {
    fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        Self::decode_expected(raw,false)
    }
    fn decode_expected(raw:&[u8],retirement:bool)->Result<Self,CodecError>{
        Self::decode_role(raw, |role| if retirement {role=="NATIVE_INDEX_EXACT_RETIREMENT"} else {
            matches!(role, NATIVE_ROLE | FRAME_ROLE | CONFIG_ROLE | JOURNAL_ROLE)
        })
    }
    fn decode_role(raw:&[u8], expected:impl FnOnce(&str)->bool)->Result<Self,CodecError>{
        if raw.len() > MAX_ROLE_BODY {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        if ascii(&mut r)? != ORIGINAL_SIGNATURE_DOMAIN {
            return Err(CodecError::NonCanonical);
        }
        let role = ascii(&mut r)?;
        let source_commit = ascii(&mut r)?;
        let release_tag = ascii(&mut r)?;
        let classifier = ascii(&mut r)?;
        let ci_run_id = ascii(&mut r)?;
        let ci_run_attempt = ascii(&mut r)?;
        if !expected(&role) || source_commit.len() != 40
            || !source_commit
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !matches!(
                classifier.as_str(),
                "linux-x86_64"
                    | "linux-aarch_64"
                    | "linux-aarch64"
                    | "linux-arm64"
                    | "osx-x86_64"
                    | "osx-aarch_64"
                    | "osx-aarch64"
                    | "osx-arm64"
            )
            || [&ci_run_id, &ci_run_attempt]
                .into_iter()
                .any(|s| s.starts_with('0') || !s.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(CodecError::NonCanonical);
        }
        let coordinator = hex_bytes(&ascii(&mut r)?)?;
        let worker = hex_bytes(&ascii(&mut r)?)?;
        let native = hex_bytes(&ascii(&mut r)?)?;
        let inventory = hex_bytes(&ascii(&mut r)?)?;
        let name = ascii(&mut r)?;
        let acceptance = hex_bytes(&ascii(&mut r)?)?;
        if r.u32()? != 1 {
            return Err(CodecError::Inconsistent);
        }
        let cohort = ascii(&mut r)?;
        r.finish()?;
        let v = Self {
            role,
            source_commit,
            release_tag,
            classifier,
            ci_run_id,
            ci_run_attempt,
            coordinator,
            worker,
            native,
            inventory,
            name,
            acceptance,
            cohort,
        };
        if v.canonical()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        for s in [
            ORIGINAL_SIGNATURE_DOMAIN,
            &self.role,
            &self.source_commit,
            &self.release_tag,
            &self.classifier,
            &self.ci_run_id,
            &self.ci_run_attempt,
        ] {
            framed(&mut p, s.as_bytes())?;
        }
        for h in [
            &self.coordinator,
            &self.worker,
            &self.native,
            &self.inventory,
        ] {
            framed(&mut p, crate::source::publication::hex(h).as_bytes())?;
        }
        framed(&mut p, self.name.as_bytes())?;
        framed(
            &mut p,
            crate::source::publication::hex(&self.acceptance).as_bytes(),
        )?;
        p.extend(1u32.to_be_bytes());
        framed(&mut p, self.cohort.as_bytes())?;
        Ok(p)
    }
    fn same_release(&self, o: &Self) -> bool {
        self.source_commit == o.source_commit
            && self.release_tag == o.release_tag
            && self.classifier == o.classifier
            && self.ci_run_id == o.ci_run_id
            && self.ci_run_attempt == o.ci_run_attempt
            && self.coordinator == o.coordinator
            && self.worker == o.worker
            && self.native == o.native
            && self.inventory == o.inventory
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedOriginalReleaseRole {
    pub signer_key: [u8; 32],
    pub body: Vec<u8>,
    pub signature: [u8; 64],
}
impl SignedOriginalReleaseRole {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.signer_key)?;
        OriginalRoleAcceptance::decode(&self.body)?;
        if self.signature == [0; 64] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.signer_key);
        framed(p, &self.body)?;
        p.extend(self.signature);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            signer_key: hash(r)?,
            body: read_frame(r, MAX_ROLE_BODY)?,
            signature: r.take(64)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    /// Separate from original source/frame roles. This proof is not a transport role or
    /// a delete permit; only a separately selected enrolled operator delegate may use it.
    pub fn native_index_retirement_claim(&self, configuration:Hash)->Result<Hash,CodecError>{
        nz(&configuration)?;nz(&self.signer_key)?;
        if self.signature==[0;64]{return Err(CodecError::Inconsistent);}
        let claim=OriginalRoleAcceptance::decode_expected(&self.body,true)?;
        if claim.cohort!=format!("NATIVE_INDEX:EXACT_RETIREMENT_V1:{}",crate::source::publication::hex(&configuration)){
            return Err(CodecError::Inconsistent);
        }
        Ok(claim.acceptance)
    }
    #[cfg(feature="bootstrap-signature")]
    pub fn verify_native_index_retirement(&self, configuration:Hash, signer_pin:Hash,
        provider:&rustls::crypto::CryptoProvider)->Result<Hash,CodecError>{
        let accepted=self.native_index_retirement_claim(configuration)?;
        crate::root::bootstrap::verify_operator_signature(provider,&self.signer_key,signer_pin,&self.body,&self.signature)?;
        Ok(accepted)
    }
    pub(crate) fn query_journal_claim(&self, policy_sha256: Hash) -> Result<Hash, CodecError> {
        self.append(&mut Vec::new())?;
        let claim = OriginalRoleAcceptance::decode(&self.body)?;
        if claim.role != JOURNAL_ROLE
            || claim.cohort
                != format!(
                    "META_QUERY_JOURNAL_V17:{}",
                    crate::source::publication::hex(&policy_sha256)
                )
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(claim.acceptance)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub(crate) fn verify_query_journal(
        &self,
        policy_sha256: Hash,
        signer_pin: Hash,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Hash, CodecError> {
        let acceptance = self.query_journal_claim(policy_sha256)?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.signer_key,
            signer_pin,
            &self.body,
            &self.signature,
        )?;
        Ok(acceptance)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallSourceQualification {
    pub source: SourceIdentity,
    pub physical_schema_sha256: Hash,
    pub scope_policy_sha256: Hash,
    pub administrator_certificate_sha256: Hash,
    pub administrator_enrollment_revision: u64,
    pub native_evidence: SignedOriginalReleaseRole,
    pub frame_evidence: SignedOriginalReleaseRole,
    pub retirement_attested: bool,
}
impl InstallSourceQualification {
    pub fn stable_scope(&self) -> Result<Hash, CodecError> {
        self.source.stable_scope(&self.physical_schema_sha256)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        for h in [
            &self.physical_schema_sha256,
            &self.scope_policy_sha256,
            &self.administrator_certificate_sha256,
        ] {
            nz(h)?;
            p.extend(h);
        }
        if self.administrator_enrollment_revision == 0 || !self.retirement_attested {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.administrator_enrollment_revision.to_be_bytes());
        self.native_evidence.append(p)?;
        self.frame_evidence.append(p)?;
        p.push(1);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            source: SourceIdentity::read(r)?,
            physical_schema_sha256: hash(r)?,
            scope_policy_sha256: hash(r)?,
            administrator_certificate_sha256: hash(r)?,
            administrator_enrollment_revision: r.u64()?,
            native_evidence: SignedOriginalReleaseRole::read(r)?,
            frame_evidence: SignedOriginalReleaseRole::read(r)?,
            retirement_attested: match r.u8()? {
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn exact_claims(
        &self,
        policy: &SourceScopePolicy,
    ) -> Result<(OriginalRoleAcceptance, OriginalRoleAcceptance), CodecError> {
        self.append(&mut Vec::new())?;
        if self.scope_policy_sha256 != policy.commitment()? {
            return Err(CodecError::Inconsistent);
        }
        let native = OriginalRoleAcceptance::decode(&self.native_evidence.body)?;
        let frame = OriginalRoleAcceptance::decode(&self.frame_evidence.body)?;
        let stable = crate::source::publication::hex(
            &self.source.stable_scope(&self.physical_schema_sha256)?,
        );
        let provider = if self.source.dataset_uri.starts_with("s3://") {
            "S3"
        } else {
            "OSS"
        };
        let native_cohort = format!("LANCE:{provider}:BLOB_EXTENT_ABI49_V1:{stable}");
        let frame_cohort = format!(
            "META_SOURCE_FRAME_V17:{stable}:{}",
            crate::source::publication::hex(&policy.frame_policy_sha256()?)
        );
        if native.role != NATIVE_ROLE
            || frame.role != FRAME_ROLE
            || native.cohort != native_cohort
            || frame.cohort != frame_cohort
            || !native.same_release(&frame)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok((native, frame))
    }
    /// The same configured original Ed25519 signature verifier as root
    /// bootstrap, but separate committed role-specific trusted signer pins.
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        policy: &SourceScopePolicy,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<SignedSourceQualification, CodecError> {
        let (native, frame) = self.exact_claims(policy)?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.native_evidence.signer_key,
            policy.native_release_signer_sha256,
            &self.native_evidence.body,
            &self.native_evidence.signature,
        )?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.frame_evidence.signer_key,
            policy.frame_provider_signer_sha256,
            &self.frame_evidence.body,
            &self.frame_evidence.signature,
        )?;
        Ok(SignedSourceQualification {
            stable_scope_sha256: self.source.stable_scope(&self.physical_schema_sha256)?,
            acceptance_sha256: native.acceptance,
            inventory_sha256: native.inventory,
            retirement_enabled: true,
            frame_provider: policy.frame_provider.clone(),
            frame_authority_sha256: frame.acceptance,
        })
    }
}
/// Positive independent original catalog configuration provider proof.
/// The private role is not a Native frame, backup, SQL or Coordinator role.
pub const MAX_CATALOG_CONFIG_QUALIFICATION_BYTES: usize = 8192;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallCatalogConfigQualification {
    pub scope_policy_sha256: Hash,
    pub administrator_certificate_sha256: Hash,
    pub administrator_enrollment_revision: u64,
    pub evidence: SignedOriginalReleaseRole,
}
impl InstallCatalogConfigQualification {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.scope_policy_sha256)?;
        nz(&self.administrator_certificate_sha256)?;
        if self.administrator_enrollment_revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.scope_policy_sha256);
        p.extend(self.administrator_certificate_sha256);
        p.extend(self.administrator_enrollment_revision.to_be_bytes());
        self.evidence.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            scope_policy_sha256: hash(r)?,
            administrator_certificate_sha256: hash(r)?,
            administrator_enrollment_revision: r.u64()?,
            evidence: SignedOriginalReleaseRole::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_policy(&self, policy: &SourceScopePolicy) -> Result<(), CodecError> {
        self.exact_claim(policy).map(|_| ())
    }
    /// Structural acceptance digest of the exact selected already-qualified persisted proof.
    /// Actual activation/import/snapshot still independently verify the configured signature.
    pub fn acceptance_sha256(&self, policy: &SourceScopePolicy) -> Result<Hash, CodecError> {
        Ok(self.exact_claim(policy)?.acceptance)
    }
    fn exact_claim(
        &self,
        policy: &SourceScopePolicy,
    ) -> Result<OriginalRoleAcceptance, CodecError> {
        self.append(&mut Vec::new())?;
        let a = OriginalRoleAcceptance::decode(&self.evidence.body)?;
        if self.scope_policy_sha256 != policy.commitment()?
            || a.role != CONFIG_ROLE
            || a.cohort
                != format!(
                    "META_CATALOG_CONFIG_V17:{}",
                    crate::source::publication::hex(&policy.catalog_config_provider.commitment()?)
                )
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(a)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        policy: &SourceScopePolicy,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Hash, CodecError> {
        let a = self.exact_claim(policy)?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.evidence.signer_key,
            policy.catalog_config_signer_sha256,
            &self.evidence.body,
            &self.evidence.signature,
        )?;
        Ok(a.acceptance)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = vec![4];
        self.append(&mut p)?;
        crate::storage::encode(
            crate::storage::Kind::SourceScopePolicy,
            revision,
            crate::source::acl::FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_CATALOG_CONFIG_QUALIFICATION_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, f, p) = crate::storage::decode(
            crate::storage::Kind::SourceScopePolicy,
            raw,
            crate::source::acl::FEATURE_SOURCE_PUBLICATION,
            MAX_CATALOG_CONFIG_QUALIFICATION_BYTES,
        )?;
        if f != crate::source::acl::FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        if r.u8()? != 4 {
            return Err(CodecError::Kind);
        }
        let v = Self::read(&mut r)?;
        r.finish()?;
        if v.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
}
pub fn catalog_config_qualification_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([51, 4]);
    framed(&mut k, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(k)
}

pub struct CurrentSourceQualification<'a> {
    pub route: &'a MetaScopeRoute,
    pub root_route: &'a MetaScopeRoute,
    pub head: &'a SourceHead,
    pub policy: &'a SourceScopePolicy,
    pub administrator: &'a RootActorEnrollment,
    pub administrator_revision: u64,
    pub existing: Option<&'a InstallSourceQualification>,
}
impl CurrentSourceQualification<'_> {
    pub fn require(&self, i: &InstallSourceQualification) -> Result<(), CodecError> {
        self.route.validate()?;
        self.root_route.validate()?;
        self.administrator.encode(self.administrator_revision)?;
        if self.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.route.cluster_incarnation != self.root_route.cluster_incarnation
            || self.route.group_id != self.root_route.group_id
            || !self.administrator.active
            || self.administrator.role != RootActorRole::Administrator
            || self.administrator.cluster_incarnation != self.route.cluster_incarnation
            || self.administrator.root_authority_epoch != self.root_route.authority_epoch
            || !self
                .administrator
                .allowed_scopes
                .contains(&self.root_route.scope_id)
            || self.administrator.certificate_sha256 != i.administrator_certificate_sha256
            || self.administrator_revision != i.administrator_enrollment_revision
            || self.head.source != i.source
            || self.head.schema_sha256 != i.physical_schema_sha256
            || self.policy.commitment()? != i.scope_policy_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        // Structural original signed payload semantics are checked independently
        // before the caller obtains the exact signed crypto qualification.
        i.exact_claims(self.policy)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        source::acl::TableIdentity,
        source::publication::{SourceAuthorityCommand, SourceCell, SourceIntent},
    };
    fn source() -> SourceIdentity {
        SourceIdentity {
            table: TableIdentity {
                tenant: "tenant-a".into(),
                catalog: "lance".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            table_id: "table-id".into(),
            dataset_uri: "s3://bucket/table".into(),
            generation: 1,
            deployment_incarnation: "catalog-incarnation".into(),
            deployment_revision: 1,
            exact_storage_scope_sha256: [11; 32],
        }
    }
    fn evidence(role: &str, cohort: String, sha: Hash) -> SignedOriginalReleaseRole {
        let a = OriginalRoleAcceptance {
            role: role.into(),
            source_commit: "e".repeat(40),
            release_tag: "fixture".into(),
            classifier: "linux-x86_64".into(),
            ci_run_id: "49".into(),
            ci_run_attempt: "1".into(),
            coordinator: [1; 32],
            worker: [2; 32],
            native: [3; 32],
            inventory: [4; 32],
            name: "fixture-role".into(),
            acceptance: sha,
            cohort,
        };
        SignedOriginalReleaseRole {
            signer_key: [11; 32],
            body: a.canonical().unwrap(),
            signature: [12; 64],
        }
    }
    #[cfg(feature = "bootstrap-signature")]
    #[test]
    fn retirement_release_proof_matches_only_original_pinned_role_geometry_and_signature() {
        use aws_lc_rs::{rand::SystemRandom,signature::{Ed25519KeyPair,KeyPair}};
        use sha2::{Digest,Sha256};
        let key=Ed25519KeyPair::from_pkcs8(Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap().as_ref()).unwrap();
        let public:[u8;32]=key.public_key().as_ref().try_into().unwrap();
        let pin:[u8;32]=Sha256::digest(public).into();
        let configuration=[0x41;32];let acceptance=[0x61;32];
        let cohort=format!("NATIVE_INDEX:EXACT_RETIREMENT_V1:{}",crate::source::publication::hex(&configuration));
        let sign=|role:&str|{let mut proof=evidence(role,cohort.clone(),acceptance);proof.signer_key=public;
            proof.signature=key.sign(&proof.body).as_ref().try_into().unwrap();proof};
        let crypto=rustls::crypto::aws_lc_rs::default_provider();
        let signed=sign("NATIVE_INDEX_EXACT_RETIREMENT");
        assert_eq!(signed.verify_native_index_retirement(configuration,pin,&crypto),Ok(acceptance));
        assert!(signed.verify_native_index_retirement([0x42;32],pin,&crypto).is_err());
        assert!(signed.verify_native_index_retirement(configuration,[0x62;32],&crypto).is_err());
        assert!(sign("NATIVE_INDEX_VERSIONED_OUTPUT").verify_native_index_retirement(configuration,pin,&crypto).is_err());
        assert!(signed.append(&mut Vec::new()).is_err());
        let mut changed=signed;changed.signature[6]^=1;
        assert!(changed.verify_native_index_retirement(configuration,pin,&crypto).is_err());
    }
    #[cfg(feature = "bootstrap-signature")]
    #[test]
    fn signed_original_journal_provider_never_crosses_roles_or_namespace() {
        use crate::{
            journal::provider::{QueryJournalProviderAuthority, QueryJournalProviderPolicy},
            object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider},
        };
        use aws_lc_rs::{
            rand::SystemRandom,
            signature::{Ed25519KeyPair, KeyPair},
        };
        use sha2::{Digest, Sha256};
        let key = Ed25519KeyPair::from_pkcs8(
            Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
                .unwrap()
                .as_ref(),
        )
        .unwrap();
        let public: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
        let policy = QueryJournalProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [41; 32],
            key_prefix: "private/query-journal".into(),
            signer_sha256: Sha256::digest(public).into(),
            maximum_event_bytes: 65536,
        };
        let pending = QueryJournalProviderAuthority {
            policy: policy.clone(),
            scope_policy_sha256: [42; 32],
            evidence: None,
        };
        let crypto = rustls::crypto::aws_lc_rs::default_provider();
        let signed = |role: &str, cohort: String| {
            let mut p = evidence(role, cohort, [43; 32]);
            p.signer_key = public;
            p.signature = key.sign(&p.body).as_ref().try_into().unwrap();
            p
        };
        let cohort = format!(
            "META_QUERY_JOURNAL_V17:{}",
            crate::source::publication::hex(&policy.commitment().unwrap())
        );
        assert!(pending.verify([42; 32], &crypto).is_err());
        assert!(pending
            .qualify([42; 32], signed(CONFIG_ROLE, cohort.clone()), &crypto)
            .is_err());
        assert!(pending
            .qualify(
                [42; 32],
                signed(JOURNAL_ROLE, "META_QUERY_JOURNAL_V17:changed".into()),
                &crypto
            )
            .is_err());
        let proof = pending
            .qualify([42; 32], signed(JOURNAL_ROLE, cohort), &crypto)
            .unwrap();
        assert_eq!(proof.verify([42; 32], &crypto).unwrap(), [43; 32]);
        assert!(proof.verify([44; 32], &crypto).is_err());
        assert_eq!(
            QueryJournalProviderAuthority::decode(&proof.encode(9).unwrap()).unwrap(),
            (9, proof.clone())
        );
        assert!(policy
            .require_disjoint(ObjectProvider::S3, "private/query-journal/foreign")
            .is_err());
        assert!(policy
            .require_disjoint(ObjectProvider::S3, "private/query-journal-others")
            .is_ok());
        let query = crate::source::publication::hex(&Sha256::digest(b"query").into());
        let target = ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [41; 32],
            object_key: format!(
                "private/query-journal/{}/{}/{}.json",
                query,
                "2d".repeat(16),
                "2e".repeat(32)
            ),
            size_bytes: 42,
            content_sha256: [46; 32],
        };
        let exact = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: "original".into(),
            size_bytes: 42,
            content_sha256: [46; 32],
        };
        assert!(policy
            .require_revision("query", [45; 16], &target, &exact)
            .is_ok());
        assert!(policy
            .require_revision("other", [45; 16], &target, &exact)
            .is_err());
        let mut wrong = exact.clone();
        wrong.scope_sha256 = [47; 32];
        assert!(policy
            .require_revision("query", [45; 16], &target, &wrong)
            .is_err());
    }
    #[test]
    fn dedicated_catalog_config_role_is_not_frame_or_native() {
        let p = crate::source::policy::tests::policy();
        let cohort = format!(
            "META_CATALOG_CONFIG_V17:{}",
            crate::source::publication::hex(&p.catalog_config_provider.commitment().unwrap())
        );
        let i = InstallCatalogConfigQualification {
            scope_policy_sha256: p.commitment().unwrap(),
            administrator_certificate_sha256: [13; 32],
            administrator_enrollment_revision: 2,
            evidence: evidence(CONFIG_ROLE, cohort.clone(), [9; 32]),
        };
        i.require_policy(&p).unwrap();
        assert_eq!(
            InstallCatalogConfigQualification::decode(&i.encode(3).unwrap()).unwrap(),
            (3, i.clone())
        );
        let mut wrong = i.clone();
        wrong.evidence = evidence(FRAME_ROLE, cohort, [9; 32]);
        assert!(wrong.require_policy(&p).is_err());
        let mut wrong_policy = p.clone();
        wrong_policy.catalog_config_provider.key_prefix = "private/other-config".into();
        assert!(i.require_policy(&wrong_policy).is_err());
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            group_id: vec![1],
            owner_epoch: 1,
            authority_epoch: 1,
            directory_revision: 1,
        };
        let intent = SourceIntent::QualifyCatalogConfig(i);
        let transport_actor = crate::source::publication::test_transport_actor(&intent, &route);
        let mut cmd = SourceAuthorityCommand {
            transport_actor,
            route,
            operation_id: b"catalog-qualify".to_vec(),
            absolute_deadline: InstantValue {
                epoch_second: 2,
                nano: 0,
            },
            intent,
            intent_sha256: [0; 32],
            observed_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            activation_version: 1,
            archive_evidence: None,
        };
        cmd.intent_sha256 = cmd.digest().unwrap();
        assert_eq!(cmd.discriminator(), 31);
        assert_eq!(
            SourceAuthorityCommand::decode_payload(&cmd.encode_payload(65536).unwrap(), 1, 65536)
                .unwrap(),
            cmd
        );
    }
    #[test]
    fn exact_two_original_roles_and_persisted_signed_record() {
        let policy = crate::source::policy::tests::policy();
        let source = source();
        let schema = [8; 32];
        let stable = crate::source::publication::hex(&source.stable_scope(&schema).unwrap());
        let native = evidence(
            NATIVE_ROLE,
            format!("LANCE:S3:BLOB_EXTENT_ABI49_V1:{stable}"),
            [9; 32],
        );
        let frame = evidence(
            FRAME_ROLE,
            format!(
                "META_SOURCE_FRAME_V17:{stable}:{}",
                crate::source::publication::hex(&policy.frame_policy_sha256().unwrap())
            ),
            [10; 32],
        );
        let i = InstallSourceQualification {
            source,
            physical_schema_sha256: schema,
            scope_policy_sha256: policy.commitment().unwrap(),
            administrator_certificate_sha256: [13; 32],
            administrator_enrollment_revision: 2,
            native_evidence: native,
            frame_evidence: frame,
            retirement_attested: true,
        };
        i.exact_claims(&policy).unwrap(); // structural only, not actual crypto qualification.
        assert_eq!(
            SourceCell::decode(
                &SourceCell::SourceQualification(i.clone())
                    .encode(3)
                    .unwrap()
            )
            .unwrap(),
            (3, SourceCell::SourceQualification(i.clone()))
        );
        let mut changed = i.clone();
        changed.frame_evidence = changed.native_evidence.clone();
        assert!(changed.exact_claims(&policy).is_err());
        let mut changed = i.clone();
        changed.source.table.tenant = "foreign".into();
        assert!(changed.exact_claims(&policy).is_err());
        let mut changed = i.clone();
        changed.retirement_attested = false;
        assert!(changed.exact_claims(&policy).is_err());
        let mut changed = policy.clone();
        changed.frame_provider.key_prefix = "foreign/frames".into();
        assert!(i.exact_claims(&changed).is_err());
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            group_id: vec![1],
            owner_epoch: 1,
            authority_epoch: 1,
            directory_revision: 1,
        };
        let intent = SourceIntent::Qualify(i);
        let transport_actor = crate::source::publication::test_transport_actor(&intent, &route);
        let mut cmd = SourceAuthorityCommand {
            transport_actor,
            route,
            operation_id: b"qualify".to_vec(),
            absolute_deadline: InstantValue {
                epoch_second: 2,
                nano: 0,
            },
            intent,
            intent_sha256: [0; 32],
            observed_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            activation_version: 1,
            archive_evidence: None,
        };
        cmd.intent_sha256 = cmd.digest().unwrap();
        assert_eq!(cmd.discriminator(), 31);
        assert_eq!(
            SourceAuthorityCommand::decode_payload(&cmd.encode_payload(65536).unwrap(), 1, 65536)
                .unwrap(),
            cmd
        );
    }
}
