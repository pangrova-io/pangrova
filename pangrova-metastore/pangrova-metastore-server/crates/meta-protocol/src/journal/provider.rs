//! One dedicated independently qualified original journal I provider.
//! Its selected role never grants source/frame/catalog/backup access.
use crate::{
    command::{framed, read_frame},
    index::Hash,
    journal::acceptance::FEATURE_QUERY_JOURNAL,
    object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider},
    root::directory::EXECUTION_OWNER_SCOPE,
    source::qualification::SignedOriginalReleaseRole,
    state::generation_prefix,
    storage::{self, CodecError, Cursor, Kind},
};
use meta_common::hex::encode_lower;
use sha2::{Digest, Sha256};

const TAG: u8 = 60;
pub const MAX_JOURNAL_PROVIDER_POLICY_BYTES: usize = 8192;
/// Maximum representable original Java byte[] event frame, not a suggested
/// deployment allocation. The signed policy sets a smaller actual cap.
pub const MAX_JOURNAL_EVENT_BYTES: u64 = i32::MAX as u64;
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(v: &Hash) -> Result<(), CodecError> {
    if *v == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn prefix(v: &str) -> Result<(), CodecError> {
    if v.is_empty()
        || v.len() > 800
        || v.split('/').any(|p| p.is_empty() || p == "." || p == "..")
        || !v
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'='))
    {
        return Err(CodecError::NonCanonical);
    }
    Ok(())
}
pub fn query_journal_provider_key(g: u64) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(g)?;
    key.extend([TAG, 1]);
    framed(&mut key, EXECUTION_OWNER_SCOPE)?;
    Ok(key)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalProviderPolicy {
    pub provider: ObjectProvider,
    pub scope_sha256: Hash,
    pub key_prefix: String,
    pub signer_sha256: Hash,
    pub maximum_event_bytes: u64,
}
impl QueryJournalProviderPolicy {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.scope_sha256)?;
        nz(&self.signer_sha256)?;
        prefix(&self.key_prefix)?;
        if self.maximum_event_bytes == 0 || self.maximum_event_bytes > MAX_JOURNAL_EVENT_BYTES {
            return Err(CodecError::Bounds);
        }
        p.push(self.provider as u8);
        p.extend(self.scope_sha256);
        framed(p, self.key_prefix.as_bytes())?;
        p.extend(self.signer_sha256);
        p.extend(self.maximum_event_bytes.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            provider: ObjectProvider::read(r)?,
            scope_sha256: hash(r)?,
            key_prefix: String::from_utf8(read_frame(r, 800)?).map_err(|_| CodecError::Utf8)?,
            signer_sha256: hash(r)?,
            maximum_event_bytes: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-QUERY-JOURNAL-PROVIDER-POLICY-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    /// Same-provider aliases may designate the same physical namespace even
    /// when opaque route hashes differ; always conservatively check prefixes.
    pub fn require_disjoint(
        &self,
        other_provider: ObjectProvider,
        other_prefix: &str,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.provider == other_provider
            && !crate::source::policy::private_prefixes_disjoint(&self.key_prefix, other_prefix)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn expected_key(
        &self,
        query: &str,
        event_id: [u8; 16],
        content: Hash,
    ) -> Result<String, CodecError> {
        self.append(&mut Vec::new())?;
        nz(&content)?;
        if event_id == [0; 16]
            || crate::state::execution_owner_scope(query)? != EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        let query_sha: Hash = Sha256::digest(query.as_bytes()).into();
        let key = format!(
            "{}/{}/{}/{}.json",
            self.key_prefix,
            encode_lower(&query_sha),
            encode_lower(&event_id),
            encode_lower(&content)
        );
        crate::object::require_object_key(&key)?;
        Ok(key)
    }
    pub fn require_target(
        &self,
        query: &str,
        event_id: [u8; 16],
        target: &ImmutableObjectTarget,
    ) -> Result<(), CodecError> {
        target.validate(self.maximum_event_bytes)?;
        if target.provider != self.provider
            || target.scope_sha256 != self.scope_sha256
            || target.object_key != self.expected_key(query, event_id, target.content_sha256)?
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_revision(
        &self,
        query: &str,
        event_id: [u8; 16],
        target: &ImmutableObjectTarget,
        original: &ImmutableObjectRef,
    ) -> Result<(), CodecError> {
        self.require_target(query, event_id, target)?;
        target.require_matches(original, self.maximum_event_bytes)
    }
}
/// One current planned scope policy and independently signed release qualifier.
/// No evidence is deliberately only a pending bootstrap state, not default authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalProviderAuthority {
    pub policy: QueryJournalProviderPolicy,
    pub scope_policy_sha256: Hash,
    pub evidence: Option<SignedOriginalReleaseRole>,
}
impl QueryJournalProviderAuthority {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.policy.append(p)?;
        nz(&self.scope_policy_sha256)?;
        p.extend(self.scope_policy_sha256);
        match &self.evidence {
            None => p.push(0),
            Some(e) => {
                e.query_journal_claim(self.policy.commitment()?)?;
                p.push(1);
                e.append(p)?;
            }
        }
        Ok(())
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        self.append(&mut p)?;
        storage::encode(
            Kind::QueryJournalProviderPolicy,
            revision,
            FEATURE_QUERY_JOURNAL,
            &p,
            MAX_JOURNAL_PROVIDER_POLICY_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (r, f, p) = storage::decode(
            Kind::QueryJournalProviderPolicy,
            raw,
            FEATURE_QUERY_JOURNAL,
            MAX_JOURNAL_PROVIDER_POLICY_BYTES,
        )?;
        if f != FEATURE_QUERY_JOURNAL {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            policy: QueryJournalProviderPolicy::read(&mut c)?,
            scope_policy_sha256: hash(&mut c)?,
            evidence: match c.u8()? {
                0 => None,
                1 => Some(SignedOriginalReleaseRole::read(&mut c)?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        c.finish()?;
        if v.encode(r)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((r, v))
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        expected_scope_policy_sha256: Hash,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Hash, CodecError> {
        if self.scope_policy_sha256 != expected_scope_policy_sha256 {
            return Err(CodecError::Inconsistent);
        }
        self.verify_selected(provider)
    }
    /// Already selected immutable active scope policy, after the actual pending
    /// root qualification and activated scope witness. This checks the exact
    /// original configured role signature, not a caller-supplied policy claim.
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify_selected(
        &self,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Hash, CodecError> {
        self.append(&mut Vec::new())?;
        self.evidence
            .as_ref()
            .ok_or(CodecError::Inconsistent)?
            .verify_query_journal(
                self.policy.commitment()?,
                self.policy.signer_sha256,
                provider,
            )
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn qualify(
        &self,
        expected_scope_policy_sha256: Hash,
        evidence: SignedOriginalReleaseRole,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Self, CodecError> {
        if self.evidence.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let next = Self {
            evidence: Some(evidence),
            ..self.clone()
        };
        next.verify(expected_scope_policy_sha256, provider)?;
        Ok(next)
    }
}
