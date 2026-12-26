//! Exact committed occupancy for members and tombstones. Shared operation receipts have their
//! own budget.
use super::lease::WorkerRetiredIdentity;
use super::member::{MemberEncoding, WorkerMember};
use super::registry::{actual_record_bytes, lease_key, registration_key, retired_identity_key};
use super::{FEATURE_WORKER_REGISTRY, MAX_WORKER_STATIC_PAYLOAD};
use crate::codec::{CodecError, Cursor};
use crate::storage_model::{decode, encode, Kind};

/// Exact committed worker-scope state policy and occupancy. Receipt count/bytes
/// belong solely to the existing shared ReceiptBudget, never this record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerRegistryBudget {
    pub max_lease_millis: i64,
    pub max_members: u64,
    pub max_retired_identities: u64,
    pub max_bytes: u64,
    pub used_members: u64,
    pub used_retired_identities: u64,
    pub used_bytes: u64,
}
impl WorkerRegistryBudget {
    pub fn validate(self) -> Result<(), CodecError> {
        if self.max_lease_millis <= 0
            || self.max_members == 0
            || self.max_retired_identities == 0
            || self.max_bytes == 0
            || self.used_members > self.max_members
            || self.used_retired_identities > self.max_retired_identities
            || self.used_bytes > self.max_bytes
            || (self.used_members == 0 && self.used_retired_identities == 0)
                != (self.used_bytes == 0)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn canonical_bytes(self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        p.extend(self.max_lease_millis.to_be_bytes());
        for v in [
            self.max_members,
            self.max_retired_identities,
            self.max_bytes,
            self.used_members,
            self.used_retired_identities,
            self.used_bytes,
        ] {
            p.extend(v.to_be_bytes())
        }
        Ok(p)
    }
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let v = Self {
            max_lease_millis: r.u64()? as i64,
            max_members: r.u64()?,
            max_retired_identities: r.u64()?,
            max_bytes: r.u64()?,
            used_members: r.u64()?,
            used_retired_identities: r.u64()?,
            used_bytes: r.u64()?,
        };
        r.finish()?;
        v.validate()?;
        Ok(v)
    }
    pub(super) fn admit(
        self,
        scope: &[u8],
        prior: Option<&WorkerMember>,
        next: &MemberEncoding,
        registration_changed: bool,
        retired: Option<&WorkerRetiredIdentity>,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        if prior.is_some() && self.used_members == 0 {
            return Err(CodecError::Inconsistent);
        }
        let next_bytes = encoded_member_bytes(scope, next)?;
        // The planner has verified that the entire static record and fence
        // are unchanged for a lease-only mutation. Revision, expiry and
        // lifecycle have fixed widths. Still check the previous byte charge.
        let old = match prior {
            None => 0,
            Some(m) if registration_changed => member_storage_bytes(scope, m)?,
            Some(_) => next_bytes,
        };
        let mut total = self
            .used_bytes
            .checked_sub(old)
            .ok_or(CodecError::Inconsistent)?;
        let mut count = self.used_members;
        let mut retired_count = self.used_retired_identities;
        if prior.is_none() {
            let Some(next) = count.checked_add(1) else {
                return Ok(None);
            };
            count = next
        }
        let Some(v) = total.checked_add(next_bytes) else {
            return Ok(None);
        };
        total = v;
        if let Some(r) = retired {
            let Some(n) = retired_count.checked_add(1) else {
                return Ok(None);
            };
            retired_count = n;
            let Some(n) = total.checked_add(retired_storage_bytes(scope, r)?) else {
                return Ok(None);
            };
            total = n;
        }
        if count > self.max_members
            || retired_count > self.max_retired_identities
            || total > self.max_bytes
        {
            return Ok(None);
        }
        Ok(Some(Self {
            used_members: count,
            used_retired_identities: retired_count,
            used_bytes: total,
            ..self
        }))
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0
            && (self.used_members != 0 || self.used_retired_identities != 0 || self.used_bytes != 0)
        {
            return Err(CodecError::Bounds);
        }
        encode(
            Kind::WorkerRegistryBudget,
            revision,
            FEATURE_WORKER_REGISTRY,
            &self.canonical_bytes()?,
            56,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::WorkerRegistryBudget,
            bytes,
            FEATURE_WORKER_REGISTRY,
            56,
        )?;
        if features != FEATURE_WORKER_REGISTRY {
            return Err(CodecError::Feature);
        }
        let v = Self::decode_canonical(p)?;
        if rev == 0 && (v.used_members != 0 || v.used_retired_identities != 0 || v.used_bytes != 0)
        {
            return Err(CodecError::Bounds);
        }
        Ok((rev, v))
    }
}

/// The storage envelope has a fixed header and checksum. Measure the exact
/// canonical registration once, then price its envelope without copying
/// the capability inventory into a second buffer for a quota check.
fn encoded_member_bytes(scope: &[u8], encoding: &MemberEncoding) -> Result<u64, CodecError> {
    if encoding.registration_record_len > MAX_WORKER_STATIC_PAYLOAD {
        return Err(CodecError::Bounds);
    }
    let identity = &encoding.lease.fence.identity;
    let key = registration_key(1, scope, identity)?;
    let envelope =
        crate::storage_model::max_encoded_envelope_bytes(encoding.registration_record_len)?;
    let registration = u64::try_from(key.len().checked_add(envelope).ok_or(CodecError::Bounds)?)
        .map_err(|_| CodecError::Bounds)?;
    let lease = actual_record_bytes(&lease_key(1, scope, identity)?, &encoding.lease.encode()?)?;
    registration.checked_add(lease).ok_or(CodecError::Bounds)
}

pub(super) fn member_storage_bytes(scope: &[u8], m: &WorkerMember) -> Result<u64, CodecError> {
    encoded_member_bytes(scope, &m.encoding()?)
}
pub(super) fn retired_storage_bytes(
    scope: &[u8],
    v: &WorkerRetiredIdentity,
) -> Result<u64, CodecError> {
    actual_record_bytes(
        &retired_identity_key(1, scope, &v.fence.identity)?,
        &v.encode()?,
    )
}
