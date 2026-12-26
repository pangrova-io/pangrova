//! Lease state, lifecycle tags and permanent retirement fences.
use super::codec::decode_envelope;
use super::identity::{read_fence, WorkerFence};
use super::{FEATURE_WORKER_REGISTRY, MAX_WORKER_SMALL_PAYLOAD};
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::storage_model::{encode, Kind};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerLifecycle {
    Registered,
    Ready,
    Draining,
    Retired,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerRetiredIdentity {
    pub fence: WorkerFence,
    pub retired_revision: u64,
}

impl WorkerLifecycle {
    pub(super) fn tag(&self) -> u8 {
        match self {
            Self::Registered => 1,
            Self::Ready => 2,
            Self::Draining => 3,
            Self::Retired => 4,
        }
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Registered),
            2 => Ok(Self::Ready),
            3 => Ok(Self::Draining),
            4 => Ok(Self::Retired),
            _ => Err(CodecError::Kind),
        }
    }
}
impl WorkerRetiredIdentity {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        if self.retired_revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        self.fence.append(&mut p)?;
        p.extend(self.retired_revision.to_be_bytes());
        Ok(p)
    }
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let v = Self {
            fence: read_fence(&mut r)?,
            retired_revision: r.u64()?,
        };
        r.finish()?;
        if v.canonical_bytes()?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::WorkerRetiredIdentity,
            self.retired_revision,
            FEATURE_WORKER_REGISTRY,
            &self.canonical_bytes()?,
            MAX_WORKER_SMALL_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, p) =
            decode_envelope(Kind::WorkerRetiredIdentity, bytes, MAX_WORKER_SMALL_PAYLOAD)?;
        let v = Self::decode_canonical(p)?;
        if v.retired_revision != rev {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
}
/// Small renewed lease record. Its static registration exact digest and revision
/// prevent joining a lease to another membership snapshot during apply/restore.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerLeaseRecord {
    pub fence: WorkerFence,
    pub revision: u64,
    pub registration_revision: u64,
    pub registration_record_sha256: [u8; 32],
    pub lifecycle: WorkerLifecycle,
    pub expires_at: InstantValue,
}
impl WorkerLeaseRecord {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        if self.revision == 0
            || self.registration_revision == 0
            || self.registration_revision > self.revision
            || self.expires_at.nano % 1000 != 0
        {
            return Err(CodecError::Bounds);
        }
        self.expires_at.validate()?;
        let mut p = Vec::new();
        self.fence.append(&mut p)?;
        p.extend(self.revision.to_be_bytes());
        p.extend(self.registration_revision.to_be_bytes());
        p.extend(self.registration_record_sha256);
        p.push(self.lifecycle.tag());
        self.expires_at.append(&mut p);
        Ok(p)
    }
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let v = Self {
            fence: read_fence(&mut r)?,
            revision: r.u64()?,
            registration_revision: r.u64()?,
            registration_record_sha256: r
                .take(32)?
                .try_into()
                .map_err(|_| CodecError::Truncated)?,
            lifecycle: WorkerLifecycle::read(&mut r)?,
            expires_at: InstantValue::read(&mut r)?,
        };
        r.finish()?;
        if v.canonical_bytes()?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::WorkerLease,
            self.revision,
            FEATURE_WORKER_REGISTRY,
            &self.canonical_bytes()?,
            MAX_WORKER_SMALL_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, p) = decode_envelope(Kind::WorkerLease, bytes, MAX_WORKER_SMALL_PAYLOAD)?;
        let v = Self::decode_canonical(p)?;
        if v.revision != rev {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
}
