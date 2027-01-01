//! Roster slot, ordered attempt history and its persisted envelope.
use super::attempt::{TaskWindowAttempt, TaskWindowAttemptState, TaskWindowSinkContract};
use super::codec::{bound_text, read_bound_text, read_digest, require_digest};
use super::identity::TaskWindowIdentity;
use super::report::TaskWindowOutcome;
use super::{
    MAX_TASK_WINDOW_ATTEMPTS, MAX_TASK_WINDOW_SLOTS, MAX_TASK_WINDOW_SLOT_PAYLOAD,
    MAX_TASK_WINDOW_TASK_ID_CHARS, TASK_WINDOW_FEATURES,
};
use crate::codec::{CodecError, Cursor};
use crate::command::framed;
use crate::storage::{self, Kind};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowSlot {
    pub identity: TaskWindowIdentity,
    pub slot_index: u32,
    pub task_id: String,
    pub sink: TaskWindowSinkContract,
    pub roster_entry_sha256: [u8; 32],
    pub attempts: Vec<TaskWindowAttempt>,
}
impl TaskWindowSlot {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.identity.validate()?;
        if self.slot_index >= MAX_TASK_WINDOW_SLOTS {
            return Err(CodecError::Bounds);
        }
        bound_text(&self.task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
        require_digest(&self.roster_entry_sha256)?;
        if self.attempts.is_empty() || self.attempts.len() > MAX_TASK_WINDOW_ATTEMPTS {
            return Err(CodecError::Bounds);
        }
        for (position, attempt) in self.attempts.iter().enumerate() {
            attempt.validate_shape()?;
            if attempt.attempt_number != (position as u32) + 1 {
                return Err(CodecError::NonCanonical);
            }
            // At most four attempts. A bounded prefix check needs no temporary set.
            if self.attempts[..position]
                .iter()
                .any(|prior| prior.attempt_id == attempt.attempt_id)
            {
                return Err(CodecError::Inconsistent);
            }
            if let Some(prior) = self.attempts[..position].last() {
                if prior.state != TaskWindowAttemptState::Superseded
                    || attempt.supersedes != Some((prior.attempt_number, prior.attempt_id))
                {
                    return Err(CodecError::Inconsistent);
                }
            } else if attempt.supersedes.is_some() {
                return Err(CodecError::Inconsistent);
            }
            if position + 1 != self.attempts.len()
                && matches!(
                    attempt.state,
                    TaskWindowAttemptState::Completed
                        | TaskWindowAttemptState::Cancelled
                        | TaskWindowAttemptState::Unknown
                )
            {
                return Err(CodecError::Inconsistent);
            }
            if attempt.state == TaskWindowAttemptState::Completed {
                let terminal = attempt.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                let typed=crate::source::materialization::original_materialization_window(&self.identity.window_id)?.is_some()
                    || crate::source::paimon::mutation::Binding::parse(&self.identity.window_id)?.is_some();
                if terminal.native_fragment_sha256.is_some() != (typed && terminal.outcome==TaskWindowOutcome::Finished) {
                    return Err(CodecError::Inconsistent)
                }
                terminal.coverage.validate(MAX_TASK_WINDOW_SLOTS)?;
                if terminal.outcome == TaskWindowOutcome::Finished
                    && !terminal.coverage.contains(self.slot_index)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            if let Some(dispatch) = &attempt.dispatch {
                if dispatch.task_id != self.task_id {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.identity.append(p)?;
        p.extend(self.slot_index.to_be_bytes());
        framed(p, self.task_id.as_bytes())?;
        p.push(self.sink as u8);
        p.extend(self.roster_entry_sha256);
        p.push(u8::try_from(self.attempts.len()).map_err(|_| CodecError::Bounds)?);
        for attempt in &self.attempts {
            attempt.append(p)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = TaskWindowIdentity::read(r)?;
        let slot_index = r.u32()?;
        let task_id = read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?;
        let sink = TaskWindowSinkContract::read(r)?;
        let roster_entry_sha256 = read_digest(r)?;
        let count = usize::from(r.u8()?);
        if count == 0 || count > MAX_TASK_WINDOW_ATTEMPTS {
            return Err(CodecError::Bounds);
        }
        let mut attempts = Vec::with_capacity(count);
        for _ in 0..count {
            attempts.push(TaskWindowAttempt::read(r)?);
        }
        let value = Self {
            identity,
            slot_index,
            task_id,
            sink,
            roster_entry_sha256,
            attempts,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut payload = Vec::new();
        self.append(&mut payload)?;
        storage::encode(
            Kind::TaskWindowSlot,
            revision,
            TASK_WINDOW_FEATURES,
            &payload,
            MAX_TASK_WINDOW_SLOT_PAYLOAD,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, payload) = storage::decode(
            Kind::TaskWindowSlot,
            raw,
            TASK_WINDOW_FEATURES,
            MAX_TASK_WINDOW_SLOT_PAYLOAD,
        )?;
        if features != TASK_WINDOW_FEATURES {
            return Err(CodecError::Feature);
        }
        let mut cursor = Cursor::new(payload);
        let value = Self::read(&mut cursor)?;
        cursor.finish()?;
        if revision == 0 || value.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, value))
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage::max_encoded_envelope_bytes(MAX_TASK_WINDOW_SLOT_PAYLOAD)
    }
}
