// SPDX-License-Identifier: Apache-2.0
//! An independent release statement qualifies code and storage geometry, not a bearer.
//! A root operator separately selects the enrolled actor, current source policy, tenant and
//! canonical namespace. Never accept a caller-chosen signer, table, bucket or credential.
use super::*;
use crate::{
    command::MetaScopeRoute,
    source::{policy::SourceScopePolicy, qualification::SignedOriginalReleaseRole},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Delegate {
    pub route: MetaScopeRoute,
    pub policy: Hash,
    pub tenant: String,
    pub root: String,
    pub configuration: Hash,
    pub coordinator: String,
    pub incarnation: String,
    pub certificate: Hash,
    pub enrollment: u64,
    pub start: InstantValue,
    pub end: InstantValue,
    pub key: Hash,
    pub signature: [u8; 64],
    pub release: SignedOriginalReleaseRole,
}
impl Delegate {
    fn operator_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-NATIVE-INDEX-EXACT-RETIREMENT-DELEGATE-V17\0".to_vec();
        if self.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.enrollment == 0
            || self.start >= self.end
            || self.end > self.start.checked_add_millis(24 * 60 * 60 * 1000)?
        {
            return Err(CodecError::Bounds);
        }
        crate::managed::format::canonical_root(&self.root)?;
        self.route.append(&mut p)?;
        require_hash(&self.policy)?;
        p.extend(self.policy);
        field(&mut p, &self.tenant, 256)?;
        field(&mut p, &self.root, 4096)?;
        require_hash(&self.configuration)?;
        p.extend(self.configuration);
        field(&mut p, &self.coordinator, 512)?;
        field(&mut p, &self.incarnation, 256)?;
        for h in [&self.certificate, &self.key] {
            require_hash(h)?;
            p.extend(h);
        }
        p.extend(self.enrollment.to_be_bytes());
        self.start.append(&mut p);
        self.end.append(&mut p);
        let acceptance = self
            .release
            .native_index_retirement_claim(self.configuration)?;
        p.extend(acceptance);
        let commitment: [u8; 32] = Sha256::digest(&self.release.body).into();
        p.extend(commitment);
        Ok(p)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        Ok(Sha256::digest(self.operator_body()?).into())
    }
    pub fn matches(
        &self,
        route: &MetaScopeRoute,
        owner: &build::Owner,
        tenant: &str,
        now: InstantValue,
    ) -> bool {
        &self.route == route
            && self.tenant == tenant
            && self.coordinator == owner.coordinator
            && self.incarnation == owner.incarnation
            && self.certificate == owner.certificate
            && self.enrollment == owner.enrollment
            && self.start <= now
            && now < self.end
    }
    /// The scope root must be the precise original job namespace, not a caller suggestion.
    pub fn contains(&self, input: &crate::source::generation::Submission) -> bool {
        input.tenant==self.tenant && super::discovery::root_owned(input).as_deref()==Some(self.root.as_str())
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        route: &MetaScopeRoute,
        owner: &build::Owner,
        now: InstantValue,
        tenant: &str,
        policy: &SourceScopePolicy,
        root_key: Hash,
        crypto: &rustls::crypto::CryptoProvider,
    ) -> Result<Hash, CodecError> {
        if !self.matches(route,owner,tenant,now){return Err(CodecError::Inconsistent);}
        self.verify_current(route,owner.certificate,now,policy,root_key,crypto)
    }
    /// Discovery verifies the actual private peer and the root-selected enrollment, strictly without claiming a table term.
    #[cfg(feature="bootstrap-signature")]
    pub fn verify_current(&self,route:&MetaScopeRoute,certificate:Hash,now:InstantValue,policy:&SourceScopePolicy,
            root_key:Hash,crypto:&rustls::crypto::CryptoProvider)->Result<Hash,CodecError>{
        if self.route!=*route||self.certificate!=certificate||now<self.start||now>=self.end
            || self.policy != policy.commitment()?
            || self.key == self.release.signer_key
            || self.signature == [0; 64]
        {
            return Err(CodecError::Inconsistent);
        }
        let msg = self.operator_body()?;
        crate::root::bootstrap::verify_operator_signature(
            crypto,
            &self.key,
            root_key,
            &msg,
            &self.signature,
        )?;
        self.release.verify_native_index_retirement(
            self.configuration,
            policy.native_release_signer_sha256,
            crypto,
        )?;
        Ok(Sha256::digest(&msg).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.operator_body()?;
        if self.signature == [0; 64] {
            return Err(CodecError::Inconsistent);
        }
        self.route.append(p)?;
        p.extend(self.policy);
        field(p, &self.tenant, 256)?;
        field(p, &self.root, 4096)?;
        p.extend(self.configuration);
        field(p, &self.coordinator, 512)?;
        field(p, &self.incarnation, 256)?;
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        self.start.append(p);
        self.end.append(p);
        p.extend(self.key);
        p.extend(self.signature);
        p.extend(self.release.signer_key);
        framed(p, &self.release.body)?;
        p.extend(self.release.signature);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let s = Self {
            route: MetaScopeRoute::read(r)?,
            policy: hash(r)?,
            tenant: text(r, 256)?,
            root: text(r, 4096)?,
            configuration: hash(r)?,
            coordinator: text(r, 512)?,
            incarnation: text(r, 256)?,
            certificate: hash(r)?,
            enrollment: r.u64()?,
            start: InstantValue::read(r)?,
            end: InstantValue::read(r)?,
            key: hash(r)?,
            signature: bytes(r)?,
            release: SignedOriginalReleaseRole {
                signer_key: hash(r)?,
                body: read_frame(r, 4096)?,
                signature: bytes(r)?,
            },
        };
        s.append(&mut Vec::new())?;
        Ok(s)
    }
}
