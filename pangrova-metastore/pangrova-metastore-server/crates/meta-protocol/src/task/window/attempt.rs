//! Dispatch, replacement and credit custody for one attempt.
use super::codec::{
    bound_text, read_attempt_id, read_bound_text, read_digest, read_flag, require_attempt_id,
    require_digest,
};
use super::report::{TaskWindowAttemptTerminal, TaskWindowDrainState, TaskWindowOutcome};
use super::{MAX_TASK_WINDOW_CREDITS, MAX_TASK_WINDOW_TASK_ID_CHARS};
use crate::codec::{CodecError, Cursor};
use crate::command::framed;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowSinkContract {
    ExternalWrites = 1,
    PureIdempotent = 2,
}
impl TaskWindowSinkContract {
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::ExternalWrites),
            2 => Ok(Self::PureIdempotent),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowAttemptState {
    Reserved = 1,
    Dispatched = 2,
    Completed = 3,
    Cancelled = 4,
    Superseded = 5,
    Unknown = 6,
}
impl TaskWindowAttemptState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Reserved),
            2 => Ok(Self::Dispatched),
            3 => Ok(Self::Completed),
            4 => Ok(Self::Cancelled),
            5 => Ok(Self::Superseded),
            6 => Ok(Self::Unknown),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowDispatch {
    pub worker: Option<crate::worker::WorkerEndpoint>,
    pub worker_incarnation_sha256: [u8; 32],
    pub task_id: String,
    pub plan_roster_sha256: [u8; 32],
    pub request_checksum: [u8; 32],
}
impl TaskWindowDispatch {
    fn validate(&self) -> Result<(), CodecError> {
        if let Some(endpoint) = &self.worker {
            endpoint.validate()?;
        }
        require_digest(&self.worker_incarnation_sha256)?;
        bound_text(&self.task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
        require_digest(&self.plan_roster_sha256)?;
        require_digest(&self.request_checksum)?;
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.worker_incarnation_sha256);
        framed(p, self.task_id.as_bytes())?;
        p.extend(self.plan_roster_sha256);
        p.extend(self.request_checksum);
        if let Some(endpoint) = &self.worker {
            endpoint.append(p)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, network: bool) -> Result<Self, CodecError> {
        let value = Self {
            worker_incarnation_sha256: read_digest(r)?,
            task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
            plan_roster_sha256: read_digest(r)?,
            request_checksum: read_digest(r)?,
            worker: network
                .then(|| crate::worker::WorkerEndpoint::read(r))
                .transpose()?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowAttempt {
    pub attempt_number: u32,
    pub attempt_id: [u8; 16],
    pub credit_cost: u64,
    pub state: TaskWindowAttemptState,
    pub credit_released: bool,
    pub supersedes: Option<(u32, [u8; 16])>,
    pub dispatch: Option<TaskWindowDispatch>,
    pub terminal: Option<TaskWindowAttemptTerminal>,
}
impl TaskWindowAttempt {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.attempt_number == 0
            || self.credit_cost == 0
            || self.credit_cost > MAX_TASK_WINDOW_CREDITS
        {
            return Err(CodecError::Bounds);
        }
        require_attempt_id(self.attempt_id)?;
        p.extend(self.attempt_number.to_be_bytes());
        p.extend(self.attempt_id);
        p.extend(self.credit_cost.to_be_bytes());
        p.push(self.state as u8);
        p.push(u8::from(self.credit_released));
        match self.supersedes {
            None => p.push(0),
            Some((number, id)) => {
                p.push(1);
                p.extend(number.to_be_bytes());
                require_attempt_id(id)?;
                p.extend(id);
            }
        }
        match &self.dispatch {
            None => p.push(0),
            Some(value) => {
                p.push(if value.worker.is_some() { 2 } else { 1 });
                value.append(p)?;
            }
        }
        match &self.terminal {
            None => p.push(0),
            Some(value) => {
                p.push(1);
                value.append(p)?;
            }
        }
        self.validate_shape()?;
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            attempt_number: r.u32()?,
            attempt_id: read_attempt_id(r)?,
            credit_cost: r.u64()?,
            state: TaskWindowAttemptState::read(r)?,
            credit_released: read_flag(r)?,
            supersedes: match r.u8()? {
                0 => None,
                1 => Some((r.u32()?, read_attempt_id(r)?)),
                _ => return Err(CodecError::NonCanonical),
            },
            dispatch: match r.u8()? {
                0 => None,
                tag @ (1 | 2) => Some(TaskWindowDispatch::read(r, tag == 2)?),
                _ => return Err(CodecError::NonCanonical),
            },
            terminal: match r.u8()? {
                0 => None,
                1 => Some(TaskWindowAttemptTerminal::read(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
    pub(super) fn validate_shape(&self) -> Result<(), CodecError> {
        if self.attempt_number == 0
            || self.credit_cost == 0
            || self.credit_cost > MAX_TASK_WINDOW_CREDITS
        {
            return Err(CodecError::Bounds);
        }
        require_attempt_id(self.attempt_id)?;
        if let Some((number, id)) = self.supersedes {
            if number == 0 || number >= self.attempt_number {
                return Err(CodecError::Inconsistent);
            }
            require_attempt_id(id)?;
        }
        match self.state {
            TaskWindowAttemptState::Reserved => {
                if self.dispatch.is_some() || self.terminal.is_some() || self.credit_released {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowAttemptState::Dispatched => {
                if self.dispatch.is_none() || self.terminal.is_some() || self.credit_released {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowAttemptState::Completed => {
                let terminal = self.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                let dispatch = self.dispatch.as_ref().ok_or(CodecError::Inconsistent)?;
                if terminal.outcome == TaskWindowOutcome::Unknown {
                    return Err(CodecError::Inconsistent);
                }
                if terminal.outcome == TaskWindowOutcome::Finished {
                    if terminal.winning_attempt_number != Some(self.attempt_number)
                        || terminal.coverage.bits == 0
                    {
                        return Err(CodecError::Inconsistent);
                    }
                } else if terminal.winning_attempt_number.is_some() || terminal.coverage.bits != 0 {
                    return Err(CodecError::Inconsistent);
                }
                if (terminal.drain_state == TaskWindowDrainState::Drained) != self.credit_released {
                    return Err(CodecError::Inconsistent);
                }
                require_digest(&dispatch.request_checksum)?;
            }
            TaskWindowAttemptState::Cancelled => {
                let terminal = self.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                if terminal.outcome != TaskWindowOutcome::Cancelled
                    || terminal.drain_state != TaskWindowDrainState::Drained
                    || terminal.winning_attempt_number.is_some()
                    || terminal.coverage.bits != 0
                    || terminal.output_manifest.is_some()
                    || !self.credit_released
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowAttemptState::Superseded => {
                match (&self.dispatch, self.credit_released, &self.terminal) {
                    (None, true, None) => {}
                    (Some(_), false, None) => {}
                    (Some(_), true, Some(terminal)) => {
                        terminal.validate()?;
                        if terminal.outcome != TaskWindowOutcome::Cancelled
                            || terminal.drain_state != TaskWindowDrainState::Drained
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                    _ => return Err(CodecError::Inconsistent),
                }
            }
            TaskWindowAttemptState::Unknown => {
                let terminal = self.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                if self.dispatch.is_none()
                    || terminal.outcome != TaskWindowOutcome::Unknown
                    || terminal.winning_attempt_number.is_some()
                    || terminal.coverage.bits != 0
                    || terminal.output_manifest.is_some()
                    || self.credit_released
                {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
    pub fn is_custody(&self) -> bool {
        self.credit_released
            && matches!(
                self.state,
                TaskWindowAttemptState::Completed
                    | TaskWindowAttemptState::Cancelled
                    | TaskWindowAttemptState::Superseded
            )
    }
}
