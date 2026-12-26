//! Exact original outcomes, replay qualification and committed receipt size limits.
use super::codec::{decode_envelope, opt_text, read_optional_text};
use super::command::WorkerCommand;
use super::identity::{read_fence, read_identity, WorkerFence, WorkerIdentity};
use super::lease::WorkerLifecycle;
use super::FEATURE_WORKER_REGISTRY;
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::command_model::{framed, opaque, read_frame};
use crate::state_model::ReceiptBudget;
use crate::storage_model::{encode, Kind};
use serde::{Deserialize, Serialize};

/// Legal maximum encoded rejection, including all 128 Unicode worker-id characters.
pub const MIN_WORKER_RECEIPT_PAYLOAD: usize = 774;
/// Maximum complete successful receipt with the exact legal Worker and qualified pool identity.
pub const MAX_WORKER_MEMBER_RECEIPT_PAYLOAD: usize = 2501;
/// Exact maximum physical key plus envelope of that same successful receipt.
pub const MAX_WORKER_MEMBER_RECEIPT_STORAGE: u64 = 2725;
/// Fresh Worker scope must be serviceable for every legal complete member receipt.
pub fn require_full_worker_receipt_policy(budget: &ReceiptBudget) -> Result<(), CodecError> {
    budget.validate()?;
    if (budget.max_receipt_payload as usize) < MAX_WORKER_MEMBER_RECEIPT_PAYLOAD
        || budget.max_bytes < MAX_WORKER_MEMBER_RECEIPT_STORAGE
    {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerRejection {
    StaleRoute,
    Fenced,
    Absent,
    Conflict,
    Capacity,
    QualificationMismatch,
    InvalidTransition,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerOutcome {
    NotAdmitted,
    Member {
        fence: WorkerFence,
        lifecycle: WorkerLifecycle,
        registered_at: InstantValue,
        expires_at: InstantValue,
        registration_payload_sha256: [u8; 32],
        registration_revision: u64,
        registration_record_sha256: [u8; 32],
        qualified_worker_pool_id: Option<String>,
    },
    Rejected(WorkerRejection),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerReceipt {
    pub identity: WorkerIdentity,
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub applied_revision: u64,
    pub absolute_deadline: InstantValue,
    pub outcome: WorkerOutcome,
}

impl WorkerReceipt {
    pub fn require_qualified_pool(&self, expected: Option<&str>) -> Result<(), CodecError> {
        crate::root_directory_model::validate_qualified_worker_pool_id(expected)?;
        if let WorkerOutcome::Member {
            qualified_worker_pool_id,
            ..
        } = &self.outcome
        {
            if qualified_worker_pool_id.as_deref() != expected {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }

    pub fn canonical_bytes(&self, max_bytes: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        if self.applied_revision == 0 {
            return Err(CodecError::Bounds);
        }
        self.absolute_deadline.validate()?;
        let mut out = Vec::new();
        framed(&mut out, &self.operation_id)?;
        self.identity.append(&mut out)?;
        out.extend(self.intent_sha256);
        out.extend(self.applied_revision.to_be_bytes());
        self.absolute_deadline.append(&mut out);
        match &self.outcome {
            WorkerOutcome::NotAdmitted => return Err(CodecError::Inconsistent),
            WorkerOutcome::Rejected(r) => {
                out.push(0);
                out.push(match r {
                    WorkerRejection::StaleRoute => return Err(CodecError::Inconsistent),
                    WorkerRejection::Absent => 1,
                    WorkerRejection::Fenced => 2,
                    WorkerRejection::Capacity => 3,
                    WorkerRejection::QualificationMismatch => 4,
                    WorkerRejection::InvalidTransition => 5,
                    WorkerRejection::Conflict => return Err(CodecError::Inconsistent),
                })
            }
            WorkerOutcome::Member {
                fence,
                lifecycle,
                registered_at,
                expires_at,
                registration_payload_sha256,
                registration_revision,
                registration_record_sha256,
                qualified_worker_pool_id,
            } => {
                if fence.identity != self.identity {
                    return Err(CodecError::Inconsistent);
                }
                out.push(1);
                fence.append(&mut out)?;
                out.push(lifecycle.tag());
                registered_at.validate()?;
                expires_at.validate()?;
                if registered_at >= expires_at
                    || registered_at.nano % 1000 != 0
                    || expires_at.nano % 1000 != 0
                {
                    return Err(CodecError::Bounds);
                }
                if *registration_revision == 0 || *registration_revision > self.applied_revision {
                    return Err(CodecError::Inconsistent);
                }
                registered_at.append(&mut out);
                expires_at.append(&mut out);
                out.extend(registration_payload_sha256);
                out.extend(registration_revision.to_be_bytes());
                out.extend(registration_record_sha256);
                crate::root_directory_model::validate_qualified_worker_pool_id(
                    qualified_worker_pool_id.as_deref(),
                )?;
                opt_text(&mut out, qualified_worker_pool_id)?;
            }
        };
        if out.len() > max_bytes {
            return Err(CodecError::Bounds);
        }
        Ok(out)
    }
    pub fn decode_canonical(bytes: &[u8], max_bytes: usize) -> Result<Self, CodecError> {
        if bytes.len() > max_bytes {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let operation_id = read_frame(&mut r, 128)?;
        let identity = read_identity(&mut r)?;
        let intent_sha256 = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let applied_revision = r.u64()?;
        let absolute_deadline = InstantValue::read(&mut r)?;
        let outcome = match r.u8()? {
            0 => WorkerOutcome::Rejected(match r.u8()? {
                1 => WorkerRejection::Absent,
                2 => WorkerRejection::Fenced,
                3 => WorkerRejection::Capacity,
                4 => WorkerRejection::QualificationMismatch,
                5 => WorkerRejection::InvalidTransition,
                _ => return Err(CodecError::Kind),
            }),
            1 => WorkerOutcome::Member {
                fence: read_fence(&mut r)?,
                lifecycle: WorkerLifecycle::read(&mut r)?,
                registered_at: InstantValue::read(&mut r)?,
                expires_at: InstantValue::read(&mut r)?,
                registration_payload_sha256: r
                    .take(32)?
                    .try_into()
                    .map_err(|_| CodecError::Truncated)?,
                registration_revision: r.u64()?,
                registration_record_sha256: r
                    .take(32)?
                    .try_into()
                    .map_err(|_| CodecError::Truncated)?,
                qualified_worker_pool_id: read_optional_text(&mut r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let v = Self {
            identity,
            operation_id,
            intent_sha256,
            applied_revision,
            absolute_deadline,
            outcome,
        };
        if v.canonical_bytes(max_bytes)?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn stale_route(command: &WorkerCommand, revision: u64) -> Result<Self, CodecError> {
        command.validate()?;
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(Self {
            identity: command.intent.identity.clone(),
            operation_id: command.intent.operation_id.clone(),
            intent_sha256: command.intent_sha256,
            absolute_deadline: command.intent.absolute_deadline,
            applied_revision: revision,
            outcome: WorkerOutcome::Rejected(WorkerRejection::StaleRoute),
        })
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::WorkerReceipt,
            self.applied_revision,
            FEATURE_WORKER_REGISTRY,
            &self.canonical_bytes(max)?,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, p) = decode_envelope(Kind::WorkerReceipt, bytes, max)?;
        let v = Self::decode_canonical(p, max)?;
        if v.applied_revision != rev {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
}
