//! Static registration and lease pairing across the same generation, identity and revision.
use super::codec::{decode_envelope, opt_text, read_optional_text};
use super::identity::{read_fence, WorkerFence};
use super::lease::{WorkerLeaseRecord, WorkerLifecycle};
use super::registration::{read_registration, WorkerRegistration};
use super::{FEATURE_WORKER_REGISTRY, MAX_WORKER_INTENT_BYTES, MAX_WORKER_STATIC_PAYLOAD};
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::storage_model::{encode, Kind};
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerMember {
    pub registration: WorkerRegistration,
    pub qualified_worker_pool_id: Option<String>,
    pub fence: WorkerFence,
    pub lifecycle: WorkerLifecycle,
    pub registered_at: InstantValue,
    pub expires_at: InstantValue,
    pub revision: u64,
    pub registration_revision: u64,
}

/// Static hard registration record, independently stored once per change.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerRegistrationRecord {
    pub qualified_worker_pool_id: Option<String>,
    pub fence: WorkerFence,
    pub revision: u64,
    pub registration: WorkerRegistration,
    pub registered_at: InstantValue,
}

// The receipt commits to two different byte ranges. The first is the
// original registration, the second also binds the fence, revision,
// registered-at time and administrator-selected pool.
struct StaticRecord {
    bytes: Vec<u8>,
    registration: std::ops::Range<usize>,
}
impl StaticRecord {
    fn encode(
        registration: &WorkerRegistration,
        fence: &WorkerFence,
        revision: u64,
        registered_at: InstantValue,
        qualified_worker_pool_id: &Option<String>,
    ) -> Result<Self, CodecError> {
        if revision == 0
            || registration.identity != fence.identity
            || registered_at.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        registered_at.validate()?;
        let mut bytes = Vec::new();
        fence.append(&mut bytes)?;
        bytes.extend(revision.to_be_bytes());
        registered_at.append(&mut bytes);
        let begin = bytes.len();
        registration.append(&mut bytes)?;
        let registration = begin..bytes.len();
        crate::root_directory_model::validate_qualified_worker_pool_id(
            qualified_worker_pool_id.as_deref(),
        )?;
        opt_text(&mut bytes, qualified_worker_pool_id)?;
        Ok(Self {
            bytes,
            registration,
        })
    }
}
impl WorkerRegistrationRecord {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        Ok(StaticRecord::encode(
            &self.registration,
            &self.fence,
            self.revision,
            self.registered_at,
            &self.qualified_worker_pool_id,
        )?
        .bytes)
    }
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > MAX_WORKER_INTENT_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let v = Self {
            fence: read_fence(&mut r)?,
            revision: r.u64()?,
            registered_at: InstantValue::read(&mut r)?,
            registration: read_registration(&mut r)?,
            qualified_worker_pool_id: read_optional_text(&mut r)?,
        };
        r.finish()?;
        if v.canonical_bytes()?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::WorkerRegistration,
            self.revision,
            FEATURE_WORKER_REGISTRY,
            &self.canonical_bytes()?,
            MAX_WORKER_STATIC_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, p) = decode_envelope(Kind::WorkerRegistration, bytes, MAX_WORKER_STATIC_PAYLOAD)?;
        let v = Self::decode_canonical(p)?;
        if v.revision != rev {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
}

// These facts live only for the current, validated member. No inventory
// bytes are cached across operations or attached to the lease.
pub(super) struct MemberEncoding {
    pub(super) lease: WorkerLeaseRecord,
    pub(super) registration_payload_sha256: [u8; 32],
    pub(super) registration_record_len: usize,
}

impl WorkerMember {
    fn static_record(&self) -> Result<StaticRecord, CodecError> {
        StaticRecord::encode(
            &self.registration,
            &self.fence,
            self.registration_revision,
            self.registered_at,
            &self.qualified_worker_pool_id,
        )
    }

    fn lease_for(&self, record: &StaticRecord) -> Result<WorkerLeaseRecord, CodecError> {
        let lease = WorkerLeaseRecord {
            fence: self.fence.clone(),
            revision: self.revision,
            registration_revision: self.registration_revision,
            registration_record_sha256: sha256(&record.bytes),
            lifecycle: self.lifecycle.clone(),
            expires_at: self.expires_at,
        };
        lease.canonical_bytes()?;
        if self.registered_at >= self.expires_at {
            return Err(CodecError::Inconsistent);
        }
        Ok(lease)
    }

    pub(super) fn encoding(&self) -> Result<MemberEncoding, CodecError> {
        let record = self.static_record()?;
        let lease = self.lease_for(&record)?;
        Ok(MemberEncoding {
            lease,
            registration_payload_sha256: sha256(&record.bytes[record.registration]),
            registration_record_len: record.bytes.len(),
        })
    }

    pub(super) fn lease_record(&self) -> Result<WorkerLeaseRecord, CodecError> {
        self.lease_for(&self.static_record()?)
    }

    pub fn split_records(
        &self,
    ) -> Result<(WorkerRegistrationRecord, WorkerLeaseRecord), CodecError> {
        let lease = self.lease_record()?;
        let registration = WorkerRegistrationRecord {
            qualified_worker_pool_id: self.qualified_worker_pool_id.clone(),
            fence: self.fence.clone(),
            revision: self.registration_revision,
            registration: self.registration.clone(),
            registered_at: self.registered_at,
        };
        Ok((registration, lease))
    }
    pub fn join_records(
        registration: WorkerRegistrationRecord,
        lease: WorkerLeaseRecord,
    ) -> Result<Self, CodecError> {
        let actual: [u8; 32] = sha256(&registration.canonical_bytes()?);
        lease.canonical_bytes()?;
        if registration.fence != lease.fence
            || registration.revision != lease.registration_revision
            || actual != lease.registration_record_sha256
            || registration.registered_at >= lease.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            qualified_worker_pool_id: registration.qualified_worker_pool_id,
            registration: registration.registration,
            fence: lease.fence,
            lifecycle: lease.lifecycle,
            registered_at: registration.registered_at,
            expires_at: lease.expires_at,
            revision: lease.revision,
            registration_revision: registration.revision,
        })
    }
}
