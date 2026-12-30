//! Terminal outcome, drain proof state and the canonical report commitment.
use super::codec::{
    bound_text, manifest_ref_canonical_bytes, read_digest, read_manifest_optional,
    require_attempt_id, require_digest, write_manifest_optional,
};
use super::coverage::TaskWindowCoverage;
use super::identity::TaskWindowIdentity;
use super::{MAX_TASK_WINDOW_SLOTS, MAX_TASK_WINDOW_TASK_ID_CHARS};
use crate::codec::{CodecError, Cursor};
use crate::command::framed;
use crate::object::ImmutableObjectRef;
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};

const REPORT_DOMAIN: &[u8] = b"PANGROVA-META-TASK-WINDOW-REPORT-V1\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowOutcome {
    Finished = 1,
    Failed = 2,
    Cancelled = 3,
    Unknown = 4,
}
impl TaskWindowOutcome {
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Finished),
            2 => Ok(Self::Failed),
            3 => Ok(Self::Cancelled),
            4 => Ok(Self::Unknown),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowDrainState {
    Active = 1,
    Draining = 2,
    Drained = 3,
}
impl TaskWindowDrainState {
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Active),
            2 => Ok(Self::Draining),
            3 => Ok(Self::Drained),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowAttemptTerminal {
    pub outcome: TaskWindowOutcome,
    pub drain_state: TaskWindowDrainState,
    pub winning_attempt_number: Option<u32>,
    pub coverage: TaskWindowCoverage,
    pub output_manifest: Option<ImmutableObjectRef>,
    pub report_sha256: [u8; 32],
    pub native_fragment_sha256: Option<[u8;32]>,
}
impl TaskWindowAttemptTerminal {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.outcome != TaskWindowOutcome::Cancelled && self.report_sha256 == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        if let Some(manifest) = &self.output_manifest {
            if self.outcome == TaskWindowOutcome::Cancelled
                || self.outcome == TaskWindowOutcome::Unknown
            {
                return Err(CodecError::Inconsistent);
            }
            manifest_ref_canonical_bytes(manifest)?;
        }
        if self.coverage.bits != 0 && self.outcome != TaskWindowOutcome::Finished {
            return Err(CodecError::Inconsistent);
        }
        if let Some(fragment)=self.native_fragment_sha256 {
            require_digest(&fragment)?;
            if self.outcome!=TaskWindowOutcome::Finished || self.drain_state!=TaskWindowDrainState::Drained
                || self.winning_attempt_number!=Some(1) || self.coverage.bits!=1 {
                return Err(CodecError::Inconsistent)
            }
        }
        match self.outcome {
            TaskWindowOutcome::Finished => {
                if self.winning_attempt_number.is_none()
                    || self.output_manifest.is_none()
                    || self.coverage.bits == 0
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowOutcome::Failed
            | TaskWindowOutcome::Cancelled
            | TaskWindowOutcome::Unknown => {
                if self.winning_attempt_number.is_some() || self.coverage.bits != 0 {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
    fn append_body(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.outcome as u8);
        p.push(self.drain_state as u8);
        match self.winning_attempt_number {
            None => p.push(0),
            Some(number) => {
                p.push(1);
                p.extend(number.to_be_bytes());
            }
        }
        p.extend(self.coverage.bits.to_be_bytes());
        write_manifest_optional(p, self.output_manifest.as_ref())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.append_body(p)?;
        p.extend(self.report_sha256);
        self.append_native_fragment(p);
        Ok(())
    }
    fn append_native_fragment(&self,p:&mut Vec<u8>){
        if let Some(fragment)=self.native_fragment_sha256{
            p.push(0x7d);
            p.extend(fragment);
        }
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            outcome: TaskWindowOutcome::read(r)?,
            drain_state: TaskWindowDrainState::read(r)?,
            winning_attempt_number: match r.u8()? {
                0 => None,
                1 => Some(r.u32()?),
                _ => return Err(CodecError::NonCanonical),
            },
            coverage: TaskWindowCoverage { bits: r.u64()? },
            output_manifest: read_manifest_optional(r)?,
            report_sha256: read_digest(r)?,
            native_fragment_sha256: if r.rest.first()==Some(&0x7d) {
                r.u8()?;Some(read_digest(r)?)
            } else {None},
        };
        value.validate()?;
        Ok(value)
    }
}

/// Canonical task report commitment accepted by completion. It binds the
/// exact attempt/request and every terminal field without embedding the full
/// plan/output report in Raft.
pub fn completion_report_digest(
    identity: &TaskWindowIdentity,
    slot_index: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
    request_checksum: [u8; 32],
    task_id: &str,
    terminal: &TaskWindowAttemptTerminal,
) -> Result<[u8; 32], CodecError> {
    identity.validate()?;
    if slot_index >= MAX_TASK_WINDOW_SLOTS || attempt_number == 0 {
        return Err(CodecError::Bounds);
    }
    require_attempt_id(attempt_id)?;
    require_digest(&request_checksum)?;
    bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
    terminal.validate()?;
    let mut p = REPORT_DOMAIN.to_vec();
    identity.append(&mut p)?;
    p.extend(slot_index.to_be_bytes());
    p.extend(attempt_number.to_be_bytes());
    p.extend(attempt_id);
    p.extend(request_checksum);
    framed(&mut p, task_id.as_bytes())?;
    terminal.append_body(&mut p)?;
    terminal.append_native_fragment(&mut p);
    Ok(sha256(&p))
}
