//! Worker requests and their canonical digest. Server admission proof stays outside the intent.
use super::identity::{read_fence, read_identity, WorkerFence, WorkerIdentity};
use super::registration::{read_registration, WorkerRegistration};
use super::{require_worker_registry_scope, MAX_WORKER_INTENT_BYTES};
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::command_model::{framed, opaque, read_frame};
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};

const INTENT_DOMAIN: &[u8] = b"PANGROVA-META-INTENT-V1\0WORKER_MEMBERSHIP\0";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RegisterMode {
    Initial,
    Refresh,
    Replace,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerAction {
    Register {
        mode: RegisterMode,
        expected: Option<WorkerFence>,
        registration: WorkerRegistration,
        lease_millis: i64,
    },
    Renew {
        expected: WorkerFence,
        lease_millis: i64,
    },
    /// The trusted role-scoped ingress independently verifies the original
    /// process/endpoint/canonical-inventory qualification before proposing.
    /// This hash is the exact current immutable static record, not a new
    /// self-attested credential or a physical-work receipt.
    MarkReady {
        expected: WorkerFence,
        registration_revision: u64,
        registration_record_sha256: [u8; 32],
    },
    BeginDrain {
        expected: WorkerFence,
    },
    Unregister {
        expected: WorkerFence,
    },
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerIntent {
    pub scope_id: Vec<u8>,
    pub operation_id: Vec<u8>,
    pub identity: WorkerIdentity,
    pub action: WorkerAction,
    pub absolute_deadline: InstantValue,
}
impl WorkerIntent {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        require_worker_registry_scope(&self.scope_id)?;
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        let mut out = INTENT_DOMAIN.to_vec();
        framed(&mut out, &self.scope_id)?;
        framed(&mut out, &self.operation_id)?;
        self.identity.append(&mut out)?;
        match &self.action {
            WorkerAction::Register {
                mode,
                expected,
                registration,
                lease_millis,
            } => {
                if registration.identity != self.identity || *lease_millis <= 0 {
                    return Err(CodecError::Inconsistent);
                }
                out.push(1);
                out.push(match mode {
                    RegisterMode::Initial => 1,
                    RegisterMode::Refresh => 2,
                    RegisterMode::Replace => 3,
                });
                if matches!(mode, RegisterMode::Initial) != expected.is_none()
                    || matches!(mode, RegisterMode::Refresh)
                        && expected
                            .as_ref()
                            .is_some_and(|f| f.identity != self.identity)
                    || matches!(mode, RegisterMode::Replace)
                        && expected
                            .as_ref()
                            .is_some_and(|f| f.identity == self.identity)
                {
                    return Err(CodecError::Inconsistent);
                }
                match expected {
                    None => out.push(0),
                    Some(f) => {
                        if f.identity.worker_id != self.identity.worker_id {
                            return Err(CodecError::Inconsistent);
                        }
                        out.push(1);
                        f.append(&mut out)?;
                    }
                }
                registration.append(&mut out)?;
                out.extend(lease_millis.to_be_bytes());
            }
            WorkerAction::Renew {
                expected,
                lease_millis,
            } => {
                if expected.identity != self.identity || *lease_millis <= 0 {
                    return Err(CodecError::Inconsistent);
                }
                out.push(2);
                expected.append(&mut out)?;
                out.extend(lease_millis.to_be_bytes());
            }
            WorkerAction::MarkReady {
                expected,
                registration_revision,
                registration_record_sha256,
            } => {
                if expected.identity != self.identity || *registration_revision == 0 {
                    return Err(CodecError::Inconsistent);
                }
                out.push(3);
                expected.append(&mut out)?;
                out.extend(registration_revision.to_be_bytes());
                out.extend(registration_record_sha256);
            }
            WorkerAction::BeginDrain { expected } => {
                if expected.identity != self.identity {
                    return Err(CodecError::Inconsistent);
                }
                out.push(4);
                expected.append(&mut out)?;
            }
            WorkerAction::Unregister { expected } => {
                if expected.identity != self.identity {
                    return Err(CodecError::Inconsistent);
                }
                out.push(5);
                expected.append(&mut out)?;
            }
        }
        self.absolute_deadline.append(&mut out);
        Ok(out)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(sha256(&self.canonical_bytes()?))
    }
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > MAX_WORKER_INTENT_BYTES {
            return Err(CodecError::Bounds);
        }
        let bytes_in = bytes.strip_prefix(INTENT_DOMAIN).ok_or(CodecError::Kind)?;
        let mut r = Cursor::new(bytes_in);
        let scope_id = read_frame(&mut r, 128)?;
        let operation_id = read_frame(&mut r, 128)?;
        let identity = read_identity(&mut r)?;
        let action = match r.u8()? {
            1 => {
                let mode = match r.u8()? {
                    1 => RegisterMode::Initial,
                    2 => RegisterMode::Refresh,
                    3 => RegisterMode::Replace,
                    _ => return Err(CodecError::Kind),
                };
                let expected = match r.u8()? {
                    0 => None,
                    1 => Some(read_fence(&mut r)?),
                    _ => return Err(CodecError::NonCanonical),
                };
                let registration = read_registration(&mut r)?;
                let lease_millis = r.u64()? as i64;
                WorkerAction::Register {
                    mode,
                    expected,
                    registration,
                    lease_millis,
                }
            }
            2 => WorkerAction::Renew {
                expected: read_fence(&mut r)?,
                lease_millis: r.u64()? as i64,
            },
            3 => WorkerAction::MarkReady {
                expected: read_fence(&mut r)?,
                registration_revision: r.u64()?,
                registration_record_sha256: r
                    .take(32)?
                    .try_into()
                    .map_err(|_| CodecError::Truncated)?,
            },
            4 => WorkerAction::BeginDrain {
                expected: read_fence(&mut r)?,
            },
            5 => WorkerAction::Unregister {
                expected: read_fence(&mut r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        let absolute_deadline = InstantValue::read(&mut r)?;
        r.finish()?;
        let v = Self {
            scope_id,
            operation_id,
            identity,
            action,
            absolute_deadline,
        };
        if v.canonical_bytes()?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
