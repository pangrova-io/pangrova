// SPDX-License-Identifier: Apache-2.0
//! Canonical originals for an exclusive namespace. MinIO qualification is limited to
//! explicitly enabled debug builds. Both domains require independent custody observation
//! and rebinding every declared source owner before administrator installation.
use super::*;
use crate::{
    managed::format::ManagedNativeAuthority,
    object::ObjectProvider,
    source::catalog::{CatalogDescriptor, CatalogState, DeploymentUse},
    storage::PersistedLogId,
};
const MAX_OWNERS: usize = 8;
const MAX_WIRE: usize = 32 * 1024;
const ROSTER: &[u8] = b"PANGROVA-NATIVE-FRESH-SOURCE-OWNERS-V17\0";
const MINIO_QUALIFICATION: bool = cfg!(all(feature = "minio-qualification", debug_assertions));
const NAMES: &[u8] = b"PANGROVA-NATIVE-FRESH-COMPLETE-NAME-ORIGIN-V17\0";

/// Cheap structural pre-gate only. Opaque old signed reports did not commit the
/// actual V17 roster/provider/name documents and must remain unsupported.
/// Positive source reconstruction, live actors and independent semantic witness
/// are additionally required at the admission cut.
pub(super) fn has_fresh_commitments(
    original: &SignedNativeOriginalNamespaceProof,
    policy: &crate::managed::policy::NativeProofPolicyBody,
) -> Result<bool, CodecError> {
    let o = &original.body;
    let a = &o.allocation;
    if !matches!(o.baseline, NativeOriginalNameBaseline::FreshExclusive)
        || o.complete_original_name_count != 0
        || !(1..=MAX_OWNERS as u64).contains(&a.owner_roster_count)
        || a.origin_cluster_incarnation != policy.root_route.cluster_incarnation
    {
        return Ok(false);
    }
    let mut authority = b"PANGROVA-NATIVE-EXCLUSIVE-FRESH-PROVIDER-AUTHORITY-V17\0".to_vec();
    authority.extend(a.owner_roster.content_sha256);
    authority.extend(a.provider_authority_evidence.content_sha256);
    if a.original_authority_sha256 != sha(&authority) {
        return Ok(false);
    }
    let mut cut = b"PANGROVA-NATIVE-EXCLUSIVE-FRESH-ORIGIN-CUT-V17\0".to_vec();
    cut.extend(a.original_authority_sha256);
    policy.root_route.append(&mut cut)?;
    policy.source_route.append(&mut cut)?;
    cut.extend(policy.source_policy_sha256);
    let c = sha(&cut);
    let mut names = NAMES.to_vec();
    names.extend(c);
    names.push(a.owner_roster_count as u8);
    names.extend(0u64.to_be_bytes());
    Ok(o.original_complete_authority_cut_sha256 == c
        && o.complete_original_name_evidence.content_sha256 == sha(&names)
        && o.complete_original_name_evidence.size_bytes == names.len() as i64)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreshProvider {
    pub root: String,
    pub scope: Hash,
    pub account: String,
    pub writer_role: String,
    pub observer_role: String,
    pub bucket_policy: Hash,
}
fn text(b: &mut Vec<u8>, v: &str, max: usize) -> Result<(), CodecError> {
    if v.is_empty() || v.len() > max || !v.bytes().all(|c| (33..=126).contains(&c)) {
        return Err(CodecError::NonCanonical);
    }
    framed(b, v.as_bytes())
}
fn read_text(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, max)?).map_err(|_| CodecError::Utf8)
}
/// One discriminator binds both the roster wire and the independent provider evidence.
#[derive(Clone, Copy, Eq, PartialEq)]
enum ProviderDomain {
    Aws = 1,
    Minio = 2,
}
impl ProviderDomain {
    fn control_prefix(self) -> &'static [u8] {
        match self {
            Self::Aws => b"PANGROVA-NATIVE-FRESH-AWS-PROVIDER-CONTROL-V17\0",
            Self::Minio => b"PANGROVA-NATIVE-FRESH-MINIO-PROVIDER-CONTROL-V17\0",
        }
    }
}

impl FreshProvider {
    fn domain(&self) -> Result<ProviderDomain, CodecError> {
        if self.account.len() == 12 && self.account.bytes().all(|x| x.is_ascii_digit()) {
            Ok(ProviderDomain::Aws)
        } else if MINIO_QUALIFICATION && self.account == "minio" {
            Ok(ProviderDomain::Minio)
        } else {
            Err(CodecError::Inconsistent)
        }
    }

    fn validate(&self) -> Result<(), CodecError> {
        let (p, _, prefix) = format::canonical_root(&self.root)?;
        if p != ObjectProvider::S3
            || self.root.len() > 2048
            || prefix.is_empty()
            || !prefix
                .bytes()
                .all(|x| x.is_ascii_alphanumeric() || b"-_./".contains(&x))
            || self.writer_role == self.observer_role
        {
            return Err(CodecError::Inconsistent);
        }
        let domain = self.domain()?;
        let start = match domain {
            ProviderDomain::Aws => format!("arn:aws:iam::{}:role/", self.account),
            ProviderDomain::Minio => "minio:user:".to_owned(),
        };
        for role in [&self.writer_role, &self.observer_role] {
            let n = role.strip_prefix(&start).ok_or(CodecError::Inconsistent)?;
            let valid = match domain {
                ProviderDomain::Aws => {
                    n.len() <= 128
                        && !n.starts_with('/')
                        && !n.ends_with('/')
                        && !n.contains("//")
                        && n.bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"+=,.@_/-".contains(&c))
                }
                ProviderDomain::Minio => {
                    n.len() <= 64
                        && n.bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
                }
            };
            if n.is_empty() || !valid {
                return Err(CodecError::NonCanonical);
            }
        }
        nz(&self.scope)?;
        nz(&self.bucket_policy)
    }
    fn append(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        text(b, &self.root, 2048)?;
        b.extend(self.scope);
        text(b, &self.account, 12)?;
        text(b, &self.writer_role, 192)?;
        text(b, &self.observer_role, 192)?;
        b.extend(self.bucket_policy);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let s = Self {
            root: read_text(r, 2048)?,
            scope: hash(r)?,
            account: read_text(r, 12)?,
            writer_role: read_text(r, 192)?,
            observer_role: read_text(r, 192)?,
            bucket_policy: hash(r)?,
        };
        s.validate()?;
        Ok(s)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreshOwner {
    pub tenant: String,
    pub catalog: String,
    pub incarnation: String,
    pub revision: u64,
    pub namespace: Vec<u8>,
    pub descriptor_receipt: Hash,
    pub storage: FreshProvider,
    /// Encoded once per MinIO roster. Never included in the signed provider document.
    pub minio_endpoint: Option<String>,
}

// ObjectLocation.revisionScopeSha256 encodes every field with an unsigned 32-bit
// byte length. The table location is a new profile rooted at the exact table key.
fn minio_scope(root: &str, name: &str, endpoint: &str) -> Result<Hash, CodecError> {
    let (provider, bucket, key) = format::canonical_root(root)?;
    let port = endpoint
        .strip_prefix("https://127.0.0.1:")
        .or_else(|| endpoint.strip_prefix("https://localhost:"))
        .ok_or(CodecError::NonCanonical)?;
    if !MINIO_QUALIFICATION
        || provider != ObjectProvider::S3
        || port.starts_with('0')
        || !port.bytes().all(|b| b.is_ascii_digit())
        || port.parse::<u16>().is_err()
    {
        return Err(CodecError::NonCanonical);
    }
    let mut bytes = Vec::new();
    for field in [
        "pangrova-object-route-v1", name, "S3", bucket, key, endpoint, "us-east-1", key,
        "true", "", "",
    ] {
        bytes.extend((field.len() as u32).to_be_bytes());
        bytes.extend(field.as_bytes());
    }
    Ok(sha(&bytes))
}

impl FreshOwner {
    fn append_owner(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        for v in [&self.tenant, &self.catalog, &self.incarnation] {
            text(b, v, 128)?;
        }
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        b.extend(self.revision.to_be_bytes());
        crate::command::opaque(&self.namespace)?;
        framed(b, &self.namespace)?;
        nz(&self.descriptor_receipt)?;
        b.extend(self.descriptor_receipt);
        Ok(())
    }
    pub fn matches_catalog(&self, c: &CatalogDescriptor) -> bool {
        c.name == self.catalog
            && c.incarnation == self.incarnation
            && c.revision == self.revision
            && c.provider == "iceberg"
            && c.state == CatalogState::Active
            && c.deployment_use == DeploymentUse::Serving
            && c.verified_descriptor_receipt == self.descriptor_receipt
            && (c.allowed_tenants.is_empty() || c.allowed_tenants.contains(&self.tenant))
            && matches!(&c.native_format_owner,Some(ManagedNativeAuthority::InternalMetaManaged{namespace_id}) if *namespace_id==self.namespace)
    }
    pub fn permits(&self, w: &format::ManagedFormatWrite) -> bool {
        let t = &w.identity;
        w.format == format::ManagedFormat::Iceberg
            && t.table.tenant == self.tenant
            && t.table.catalog == self.catalog
            && t.deployment_incarnation == self.incarnation
            && t.deployment_revision == self.revision
            && t.native_catalog_namespace_id == self.namespace
            && self.permits_location(&t.table_root, t.storage_namespace_sha256)
    }

    /// Use the same route for initial writes, retained reads and recovery. A table
    /// hash must be derived from a preimage of the original signed warehouse hash.
    pub fn permits_location(&self, root: &str, scope: Hash) -> bool {
        if !root.strip_prefix(&self.storage.root)
            .is_some_and(|n| n.starts_with('/') && n.len() > 1)
        {
            return false;
        }
        match (self.storage.domain(), self.minio_endpoint.as_deref()) {
            (Ok(ProviderDomain::Aws), None) => self.storage.scope == scope,
            (Ok(ProviderDomain::Minio), Some(endpoint)) => {
                minio_scope(&self.storage.root, "iceberg-warehouse", endpoint).ok()
                    == Some(self.storage.scope)
                    && minio_scope(root, "iceberg-warehouse", endpoint).ok() == Some(scope)
            }
            _ => false,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreshOwners {
    pub proof: FreshProvider,
    pub owners: Vec<FreshOwner>,
}
impl FreshOwners {
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        if self.owners.is_empty() || self.owners.len() > MAX_OWNERS {
            return Err(CodecError::Bounds);
        }
        let domain = self.proof.domain()?;
        let endpoint = self.owners[0].minio_endpoint.as_deref();
        match (domain, endpoint) {
            (ProviderDomain::Aws, None) => {}
            (ProviderDomain::Minio, Some(route))
                if minio_scope(&self.proof.root, "native-proof", route)? == self.proof.scope => {}
            _ => return Err(CodecError::Inconsistent),
        }
        let mut b = vec![domain as u8];
        self.proof.append(&mut b)?;
        b.push(self.owners.len() as u8);
        let mut buckets = std::collections::BTreeSet::new();
        buckets.insert(format::canonical_root(&self.proof.root)?.1);
        let mut prev = None;
        for x in &self.owners {
            if x.storage.domain()? != domain
                || x.minio_endpoint.as_deref() != endpoint
                || endpoint.is_some_and(|route| {
                    minio_scope(&x.storage.root, "iceberg-warehouse", route).ok()
                        != Some(x.storage.scope)
                })
                || prev.is_some_and(|q| q >= x.catalog.as_str())
                || !buckets.insert(format::canonical_root(&x.storage.root)?.1)
                || x.storage.scope == self.proof.scope
            {
                return Err(CodecError::NonCanonical);
            }
            prev = Some(x.catalog.as_str());
            x.append_owner(&mut b)?;
            x.storage.append(&mut b)?;
        }
        if let Some(route) = endpoint {
            b.push(1);
            text(&mut b, route, 32)?;
        }
        if b.len() > MAX_WIRE {
            return Err(CodecError::Bounds);
        }
        Ok(b)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > MAX_WIRE {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let tag = r.u8()?;
        if tag != ProviderDomain::Aws as u8
            && !(MINIO_QUALIFICATION && tag == ProviderDomain::Minio as u8)
        {
            return Err(CodecError::Kind);
        }
        let proof = FreshProvider::read(&mut r)?;
        if proof.domain()? as u8 != tag {
            return Err(CodecError::Inconsistent);
        }
        let n = r.u8()? as usize;
        if n == 0 || n > MAX_OWNERS {
            return Err(CodecError::Bounds);
        }
        let mut owners = Vec::with_capacity(n);
        for _ in 0..n {
            owners.push(FreshOwner {
                tenant: read_text(&mut r, 128)?,
                catalog: read_text(&mut r, 128)?,
                incarnation: read_text(&mut r, 128)?,
                revision: r.u64()?,
                namespace: read_frame(&mut r, 128)?,
                descriptor_receipt: hash(&mut r)?,
                storage: FreshProvider::read(&mut r)?,
                minio_endpoint: None,
            });
        }
        if tag == ProviderDomain::Minio as u8 {
            if r.u8()? != 1 {
                return Err(CodecError::Kind);
            }
            let endpoint = read_text(&mut r, 32)?;
            for owner in &mut owners {
                owner.minio_endpoint = Some(endpoint.clone());
            }
        }
        r.finish()?;
        let o = Self { proof, owners };
        if o.canonical()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(o)
    }
    /// Verify the three independently fetched and signed immutable documents. No object listing or
    /// self-asserted certificate may replace the issuer's positive whole-population declaration.
    pub fn require_originals(&self, reserved: &InstallNativeProofPolicy) -> Result<(), CodecError> {
        self.canonical()?;
        let origin = reserved.read_original_plan().ok_or(CodecError::Kind)?;
        let q = &reserved.qualification.body;
        let o = &origin.body;
        let a = &o.allocation;
        if !matches!(o.baseline, NativeOriginalNameBaseline::FreshExclusive)
            || o.complete_original_name_count != 0
            || a.owner_roster_count != self.owners.len() as u64
            || a.origin_cluster_incarnation != q.root_route.cluster_incarnation
            || self.proof.root != q.proof_root_uri
            || self.proof.scope != q.proof_provider_scope_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let mut roster = ROSTER.to_vec();
        q.root_route.append(&mut roster)?;
        q.source_route.append(&mut roster)?;
        roster.extend(q.source_policy_sha256);
        roster.push(self.owners.len() as u8);
        for x in &self.owners {
            x.append_owner(&mut roster)?;
            text(&mut roster, &x.storage.root, 2048)?;
            roster.extend(x.storage.scope);
        }
        fn matches(r: &ImmutableObjectRef, b: &[u8]) -> bool {
            r.size_bytes == b.len() as i64 && r.content_sha256 == sha(b)
        }
        if !matches(&a.owner_roster, &roster) {
            return Err(CodecError::Inconsistent);
        }
        let mut p = self.proof.domain()?.control_prefix().to_vec();
        p.extend(sha(&roster));
        p.extend(q.writer.certificate_sha256);
        p.extend(q.observer.certificate_sha256);
        p.extend(q.original_iceberg_sdk_acceptance_sha256);
        p.extend(q.original_paimon_sdk_acceptance_sha256);
        self.proof.append(&mut p)?;
        for x in &self.owners {
            x.storage.append(&mut p)?;
        }
        if !matches(&a.provider_authority_evidence, &p) {
            return Err(CodecError::Inconsistent);
        }
        let mut authority = b"PANGROVA-NATIVE-EXCLUSIVE-FRESH-PROVIDER-AUTHORITY-V17\0".to_vec();
        authority.extend(sha(&roster));
        authority.extend(sha(&p));
        if sha(&authority) != a.original_authority_sha256 {
            return Err(CodecError::Inconsistent);
        }
        let mut cut = b"PANGROVA-NATIVE-EXCLUSIVE-FRESH-ORIGIN-CUT-V17\0".to_vec();
        cut.extend(sha(&authority));
        q.root_route.append(&mut cut)?;
        q.source_route.append(&mut cut)?;
        cut.extend(q.source_policy_sha256);
        let mut names = NAMES.to_vec();
        names.extend(sha(&cut));
        names.push(self.owners.len() as u8);
        names.extend(0u64.to_be_bytes());
        if o.original_complete_authority_cut_sha256 != sha(&cut)
            || !matches(&o.complete_original_name_evidence, &names)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreshWitness {
    pub original: Hash,
    pub physical_revision: u64,
    pub sources: FreshOwners,
}
impl FreshWitness {
    pub(crate) fn append(&self, b: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.original)?;
        if self.physical_revision == 0 {
            return Err(CodecError::Bounds);
        }
        b.extend(self.original);
        b.extend(self.physical_revision.to_be_bytes());
        framed(b, &self.sources.canonical()?)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let s = Self {
            original: hash(r)?,
            physical_revision: r.u64()?,
            sources: FreshOwners::decode(&read_frame(r, MAX_WIRE)?)?,
        };
        s.append(&mut Vec::new())?;
        Ok(s)
    }
    pub fn require_observation(
        &self,
        obs: &super::observation::NativeOriginInspection,
    ) -> Result<(), CodecError> {
        if obs.original.inspection_operation()? != Some(self.original)
            || obs
                .witnessed_at
                .is_none_or(|at| at.index != self.physical_revision)
        {
            return Err(CodecError::Inconsistent);
        }
        self.sources.require_originals(&obs.original)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreshRecord {
    pub witness: FreshWitness,
    pub at: PersistedLogId,
}
impl FreshRecord {
    /// The sole original enrollment is reconstructed from both earlier receipts, never from a
    /// present-day role, a new empty listing, or a newly minted empty root on restart.
    pub fn require_install(
        &self,
        obs: &super::observation::NativeOriginInspection,
        installed: &crate::managed::policy::SignedNativeProofPolicy,
        revision: u64,
        custody: &crate::managed::names::NativeNameCustody,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.witness.require_observation(obs)?;
        let o = obs.original.read_original_plan().ok_or(CodecError::Kind)?;
        let b = obs.witnessed_at.ok_or(CodecError::Inconsistent)?;
        if !obs.reserved_at.at_or_before(b)
            || obs.reserved_at.index >= b.index
            || b.index >= self.at.index
            || !b.at_or_before(self.at)
            || self.at.index >= revision
            || !self.at.at_or_before(custody.changed_at)
            || revision > custody.changed_at.index
            || !custody.changed_at.at_or_before(applied)
            || obs.original.qualification != *installed
            || custody.original_origin != o.original
            || custody.domain
                != crate::managed::names::NativeNameDomain::from_policy(&installed.body)?
            || revision == custody.changed_at.index
                && (custody.active.is_some()
                    || custody.published != crate::managed::names::NativeNameRoot::empty())
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append(&self, b: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        if self.at.index != revision || revision <= self.witness.physical_revision {
            return Err(CodecError::Inconsistent);
        }
        self.witness.append(b)?;
        self.at.append_payload(b);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let s = Self {
            witness: FreshWitness::read(r)?,
            at: PersistedLogId::read_payload(r)?,
        };
        s.append(&mut Vec::new(), s.at.index)?;
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn provider(bucket: &str, scope: u8) -> FreshProvider {
        FreshProvider {
            root: format!("s3://{bucket}/allocation"),
            scope: [scope; 32],
            account: "123456789012".into(),
            writer_role: "arn:aws:iam::123456789012:role/writer".into(),
            observer_role: "arn:aws:iam::123456789012:role/observer".into(),
            bucket_policy: [13; 32],
        }
    }
    fn sources() -> FreshOwners {
        FreshOwners {
            proof: provider("proof-native", 1),
            owners: vec![FreshOwner {
                tenant: "tenant".into(),
                catalog: "data".into(),
                incarnation: "exact".into(),
                revision: 41,
                namespace: b"native-source".to_vec(),
                descriptor_receipt: [27; 32],
                storage: provider("native-data", 2),
                minio_endpoint: None,
            }],
        }
    }
    const ENDPOINT: &str = "https://127.0.0.1:29000";
    const PROOF: &str = "s3://proof-native/native-proof";
    const DATA: &str = "s3://native-data/warehouse";
    const PROOF_SCOPE: &str = "85200434f4822a38785397b4cfb0103f9fc6b1667def52766d23ac3555528685";
    const DATA_SCOPE: &str = "889758f52c8f9b188dd1726cb50fbdaa03a645e804c297078917e88c6624585c";

    fn vector(hex: &str) -> Hash {
        std::array::from_fn(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
    }

    fn minio_sources() -> FreshOwners {
        let mut s = sources();
        s.proof.root = PROOF.into();
        s.proof.scope = vector(PROOF_SCOPE);
        s.owners[0].storage.root = DATA.into();
        s.owners[0].storage.scope = vector(DATA_SCOPE);
        s.owners[0].minio_endpoint = Some(ENDPOINT.into());
        for provider in [&mut s.proof, &mut s.owners[0].storage] {
            provider.account = "minio".into();
            provider.writer_role = "minio:user:writer".into();
            provider.observer_role = "minio:user:observer".into();
        }
        s
    }

    // Construct an independent qualification wire, including in builds that must never emit it.
    fn minio_wire() -> Vec<u8> {
        fn storage(b: &mut Vec<u8>, root: &str, scope: &str) {
            framed(b, root.as_bytes()).unwrap();
            b.extend(vector(scope));
            for value in ["minio", "minio:user:writer", "minio:user:observer"] {
                framed(b, value.as_bytes()).unwrap();
            }
            b.extend([13; 32]);
        }
        let mut b = vec![2];
        storage(&mut b, PROOF, PROOF_SCOPE);
        b.push(1);
        sources().owners[0].append_owner(&mut b).unwrap();
        storage(&mut b, DATA, DATA_SCOPE);
        b.push(1);
        framed(&mut b, ENDPOINT.as_bytes()).unwrap();
        b
    }

    #[test]
    fn aws_wire_is_stable_and_provider_tags_cannot_be_exchanged() {
        let aws = sources();
        let owner = &aws.owners[0];
        assert!(owner.permits_location("s3://native-data/allocation/table", owner.storage.scope));
        assert!(!owner.permits_location("s3://native-data/allocation/table", [19; 32]));
        let mut wire = aws.canonical().unwrap();
        assert_eq!(wire[0], 1);
        assert_eq!(
            crate::source::publication::hex(&sha(&wire)),
            "c8e93eb8eb5fb3ba12970368ac119ee159c1847eb679bb78b849c5ae52e127c1"
        );
        assert_eq!(
            aws.proof.domain().unwrap().control_prefix(),
            b"PANGROVA-NATIVE-FRESH-AWS-PROVIDER-CONTROL-V17\0"
        );
        wire[0] = 2;
        assert!(FreshOwners::decode(&wire).is_err());
        let mut other = minio_wire();
        other[0] = 1;
        assert!(FreshOwners::decode(&other).is_err());
        let mut mixed = minio_sources();
        mixed.proof = aws.proof.clone();
        assert!(mixed.canonical().is_err());
        let mut mixed = minio_sources();
        mixed.owners = aws.owners;
        assert!(mixed.canonical().is_err());
    }

    #[cfg(not(all(feature = "minio-qualification", debug_assertions)))]
    #[test]
    fn standard_build_rejects_minio_even_during_restore() {
        assert!(minio_sources().canonical().is_err());
        let wire = minio_wire();
        assert!(FreshOwners::decode(&wire).is_err());
        let mut bytes = vec![7; 32];
        bytes.extend(1_u64.to_be_bytes());
        framed(&mut bytes, &wire).unwrap();
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: 2,
        }
        .append_payload(&mut bytes);
        assert!(FreshRecord::read(&mut Cursor::new(&bytes)).is_err());
    }

    #[cfg(all(feature = "minio-qualification", debug_assertions))]
    #[test]
    fn minio_derives_only_table_scopes_on_the_original_route() {
        let wire = minio_wire();
        let mut owner = FreshOwners::decode(&wire).unwrap().owners.remove(0);
        let table = "s3://native-data/warehouse/__pangrova_materializations/tenant/first";
        let exact = vector("51bb7b5fa7bd9d9b534d979ae1d84b7aea9b29fc6935aef21029aee79498d582");
        assert!(owner.permits_location(table, exact));
        assert!(!owner.permits_location(table, owner.storage.scope));
        assert!(!owner.permits_location(DATA, owner.storage.scope));
        assert!(!owner.permits_location(&format!("{table}/other"), exact));
        let sibling = "s3://native-data/warehouse2/table";
        let sibling_scope = minio_scope(sibling, "iceberg-warehouse", ENDPOINT).unwrap();
        assert!(!owner.permits_location(sibling, sibling_scope));
        let changed = "https://localhost:29000";
        let changed_scope = minio_scope(table, "iceberg-warehouse", changed).unwrap();
        owner.minio_endpoint = Some(changed.into());
        assert!(!owner.permits_location(table, changed_scope));
        for invalid in [
            "http://localhost:29000", "https://localhost", "https://localhost:0",
            "https://localhost:002", "https://localhost:65536", "https://127.0.0.2:29000",
            "https://127.0.0.1:29000/", "https://127.0.0.1:29000?x",
        ] {
            assert!(minio_scope(DATA, "iceberg-warehouse", invalid).is_err());
        }
        let suffix = wire.len() - ENDPOINT.len() - 3;
        assert!(FreshOwners::decode(&wire[..suffix]).is_err());
        let mut unknown = wire.clone();
        unknown[suffix] = 2;
        assert!(FreshOwners::decode(&unknown).is_err());
        let mut other_port = wire;
        *other_port.last_mut().unwrap() = b'1';
        assert!(FreshOwners::decode(&other_port).is_err());
    }

    #[cfg(all(feature = "minio-qualification", debug_assertions))]
    #[test]
    fn qualification_binds_minio_roles_and_persists_the_exact_domain() {
        let s = minio_sources();
        let wire = minio_wire();
        assert_eq!(s.canonical().unwrap(), wire);
        assert_eq!(FreshOwners::decode(&wire).unwrap(), s);
        assert_eq!(
            s.proof.domain().unwrap().control_prefix(),
            b"PANGROVA-NATIVE-FRESH-MINIO-PROVIDER-CONTROL-V17\0"
        );
        let original = FreshRecord {
            witness: FreshWitness {
                original: [7; 32],
                physical_revision: 1,
                sources: s.clone(),
            },
            at: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 2,
            },
        };
        let mut raw = Vec::new();
        original.append(&mut raw, 2).unwrap();
        let mut reader = Cursor::new(&raw);
        assert_eq!(FreshRecord::read(&mut reader).unwrap(), original);
        reader.finish().unwrap();

        let mut changed = s.clone();
        changed.proof.writer_role = format!("minio:user:{}", "A9_-".repeat(16));
        changed.proof.observer_role = "minio:user:b".into();
        assert!(changed.canonical().is_ok());
        changed.proof.writer_role.push('X');
        assert!(changed.canonical().is_err());
        for role in [
            "minio:user:",
            "minio:user:observer",
            "minio:user:a/b",
            "minio:user:a.b",
            "minio:user:é",
            "arn:aws:iam::123456789012:role/writer",
        ] {
            let mut changed = s.clone();
            changed.owners[0].storage.writer_role = role.into();
            assert!(changed.canonical().is_err());
        }
        let mut changed = s.clone();
        changed.owners[0].storage.scope = changed.proof.scope;
        assert!(changed.canonical().is_err());
        let mut changed = s.clone();
        changed.owners[0].storage.root = changed.proof.root.clone();
        assert!(changed.canonical().is_err());
    }

    #[test]
    fn finite_registered_scopes_reject_ambiguous_providers_and_trailing_bytes() {
        let a = sources();
        let bytes = a.canonical().unwrap();
        assert_eq!(FreshOwners::decode(&bytes).unwrap(), a);
        let mut extended = bytes;
        extended.push(0);
        assert!(FreshOwners::decode(&extended).is_err());
        let mut s = a.clone();
        s.owners[0].storage.root = s.proof.root.clone();
        assert!(s.canonical().is_err());
        let mut s = a.clone();
        s.owners[0].storage.scope = s.proof.scope;
        assert!(s.canonical().is_err());
        let mut s = a.clone();
        s.proof.observer_role = s.proof.writer_role.clone();
        assert!(s.canonical().is_err());
        let mut s = a.clone();
        s.owners[0].storage.observer_role = "arn:aws:iam::111111111111:role/observer".into();
        assert!(s.canonical().is_err());
        let mut s = a.clone();
        s.owners[0].storage.root = "s3://native-data/data/*".into();
        assert!(s.canonical().is_err());
        let mut s = a.clone();
        s.owners.push(a.owners[0].clone());
        assert!(s.canonical().is_err());
    }
}
