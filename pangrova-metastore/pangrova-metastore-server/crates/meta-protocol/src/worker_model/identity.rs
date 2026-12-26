//! Exact process identity, UUID spelling and the generation/token fence.
use crate::codec::{CodecError, Cursor};
use crate::command_model::{framed, read_text, text};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerIdentity {
    pub worker_id: String,
    pub admission_domain_id: String,
    pub incarnation_id: String,
}
pub(crate) fn canonical_uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
}
pub(super) fn validate_worker_id(worker_id: &str) -> Result<(), CodecError> {
    text(worker_id)?;
    if worker_id.chars().count() > 128 || worker_id.contains('\0') {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
impl WorkerIdentity {
    pub(crate) fn validate(&self) -> Result<(), CodecError> {
        validate_worker_id(&self.worker_id)?;
        if !canonical_uuid(&self.admission_domain_id) || !canonical_uuid(&self.incarnation_id) {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.append_validated(out)
    }
    fn append_validated(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        for s in [
            &self.worker_id,
            &self.admission_domain_id,
            &self.incarnation_id,
        ] {
            framed(out, s.as_bytes())?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerFence {
    pub identity: WorkerIdentity,
    pub generation: u64,
    pub token: i64,
}
impl WorkerFence {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.generation == 0 || self.token <= 0 {
            return Err(CodecError::Bounds);
        }
        self.identity.validate()
    }
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.identity.append_validated(out)?;
        out.extend(self.generation.to_be_bytes());
        out.extend(self.token.to_be_bytes());
        Ok(())
    }
}

pub(super) fn read_identity(r: &mut Cursor<'_>) -> Result<WorkerIdentity, CodecError> {
    let v = WorkerIdentity {
        worker_id: read_text(r)?,
        admission_domain_id: read_text(r)?,
        incarnation_id: read_text(r)?,
    };
    v.validate()?;
    Ok(v)
}
pub(super) fn read_fence(r: &mut Cursor<'_>) -> Result<WorkerFence, CodecError> {
    let v = WorkerFence {
        identity: read_identity(r)?,
        generation: r.u64()?,
        token: r.u64()? as i64,
    };
    v.validate()?;
    Ok(v)
}
