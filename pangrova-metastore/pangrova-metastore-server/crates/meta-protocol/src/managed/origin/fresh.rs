// SPDX-License-Identifier: Apache-2.0
//! Canonical originals for a newly and exclusively allocated AWS namespace. This *shape*
//! is not a grant: an independently enrolled observer must reconcile actual AWS custody,
//! and the source admission must rebind all declared owners before the admin can install.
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
const PROVIDER: &[u8] = b"PANGROVA-NATIVE-FRESH-AWS-PROVIDER-CONTROL-V17\0";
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
impl FreshProvider {
    fn validate(&self) -> Result<(), CodecError> {
        let (p, _, prefix) = format::canonical_root(&self.root)?;
        if p != ObjectProvider::S3
            || self.root.len() > 2048
            || self.account.len() != 12
            || !self.account.bytes().all(|x| x.is_ascii_digit())
            || prefix.is_empty()
            || !prefix
                .bytes()
                .all(|x| x.is_ascii_alphanumeric() || b"-_./".contains(&x))
            || self.writer_role == self.observer_role
        {
            return Err(CodecError::Inconsistent);
        }
        let start = format!("arn:aws:iam::{}:role/", self.account);
        for role in [&self.writer_role, &self.observer_role] {
            let n = role.strip_prefix(&start).ok_or(CodecError::Inconsistent)?;
            if n.is_empty()
                || n.len() > 128
                || n.starts_with('/')
                || n.ends_with('/')
                || n.contains("//")
                || !n
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"+=,.@_/-".contains(&c))
            {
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
            && t.storage_namespace_sha256 == self.storage.scope
            && t.table_root
                .strip_prefix(&self.storage.root)
                .is_some_and(|n| n.starts_with('/') && n.len() > 1)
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
        let mut b = vec![1];
        self.proof.append(&mut b)?;
        b.push(self.owners.len() as u8);
        let mut buckets = std::collections::BTreeSet::new();
        buckets.insert(format::canonical_root(&self.proof.root)?.1);
        let mut prev = None;
        for x in &self.owners {
            if prev.is_some_and(|q| q >= x.catalog.as_str())
                || !buckets.insert(format::canonical_root(&x.storage.root)?.1)
                || x.storage.scope == self.proof.scope
            {
                return Err(CodecError::NonCanonical);
            }
            prev = Some(x.catalog.as_str());
            x.append_owner(&mut b)?;
            x.storage.append(&mut b)?;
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
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let proof = FreshProvider::read(&mut r)?;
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
            });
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
        let mut p = PROVIDER.to_vec();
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
            }],
        }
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
