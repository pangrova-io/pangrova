//! Roster, quota and root state. Reconcile all slot attempts before publishing a snapshot.
use super::attempt::TaskWindowAttemptState;
use super::codec::{
    manifest_ref_canonical_bytes, read_digest, read_flag, read_manifest, require_digest,
    write_manifest,
};
use super::coverage::TaskWindowCoverage;
use super::identity::{TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowScopeFence};
use super::report::TaskWindowOutcome;
use super::slot::TaskWindowSlot;
use super::{
    MAX_TASK_WINDOW_CREDITS, MAX_TASK_WINDOW_ROOT_PAYLOAD, MAX_TASK_WINDOW_SLOTS,
    TASK_WINDOW_FEATURES,
};
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::object::ImmutableObjectRef;
use crate::storage::{self, Kind};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowQuotaEnvelope {
    pub reserved_credits: u64,
    pub slot_count: u32,
    pub scope_fence: TaskWindowScopeFence,
}
impl TaskWindowQuotaEnvelope {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.scope_fence.validate()?;
        if self.reserved_credits == 0
            || self.reserved_credits > MAX_TASK_WINDOW_CREDITS
            || self.slot_count == 0
            || self.slot_count > MAX_TASK_WINDOW_SLOTS
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.reserved_credits.to_be_bytes());
        p.extend(self.slot_count.to_be_bytes());
        self.scope_fence.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            reserved_credits: r.u64()?,
            slot_count: r.u32()?,
            scope_fence: TaskWindowScopeFence::read(r)?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowRosterRoot {
    pub plan_roster_sha256: [u8; 32],
    pub participant_set_sha256: [u8; 32],
    pub manifest: ImmutableObjectRef,
    pub expected_slots: u32,
}
impl TaskWindowRosterRoot {
    pub fn validate(&self) -> Result<(), CodecError> {
        require_digest(&self.plan_roster_sha256)?;
        require_digest(&self.participant_set_sha256)?;
        manifest_ref_canonical_bytes(&self.manifest)?;
        if self.expected_slots == 0 || self.expected_slots > MAX_TASK_WINDOW_SLOTS {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.plan_roster_sha256);
        p.extend(self.participant_set_sha256);
        write_manifest(p, &self.manifest)?;
        p.extend(self.expected_slots.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            plan_roster_sha256: read_digest(r)?,
            participant_set_sha256: read_digest(r)?,
            manifest: read_manifest(r)?,
            expected_slots: r.u32()?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowState {
    Open = 1,
    Complete = 2,
    Cancelled = 3,
}
impl TaskWindowState {
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Open),
            2 => Ok(Self::Complete),
            3 => Ok(Self::Cancelled),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowRoot {
    pub identity: TaskWindowIdentity,
    pub owner_fence: TaskWindowOwnerFence,
    pub quota: TaskWindowQuotaEnvelope,
    pub roster: TaskWindowRosterRoot,
    pub expiry: InstantValue,
    pub state: TaskWindowState,
    pub coverage: TaskWindowCoverage,
    pub confirmed_frontier: u32,
    pub slots_reserved: u32,
    pub credits_used: u64,
    pub released: bool,
    pub opened_revision: u64,
}
impl TaskWindowRoot {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.identity.validate()?;
        self.owner_fence.validate()?;
        self.quota.validate()?;
        self.roster.validate()?;
        self.expiry.validate_micros()?;
        if self.owner_fence.execution_id != self.identity.execution_id {
            return Err(CodecError::Inconsistent);
        }
        if self.roster.expected_slots > self.quota.slot_count {
            return Err(CodecError::Bounds);
        }
        self.coverage.validate(self.roster.expected_slots)?;
        let frontier = self.coverage.frontier(self.roster.expected_slots);
        if self.confirmed_frontier != frontier {
            return Err(CodecError::Inconsistent);
        }
        match self.state {
            TaskWindowState::Open => {
                if frontier >= self.roster.expected_slots || self.released {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowState::Complete => {
                if frontier != self.roster.expected_slots {
                    return Err(CodecError::Inconsistent);
                }
            }
            TaskWindowState::Cancelled => {}
        }
        if self.opened_revision == 0
            || self.slots_reserved > self.roster.expected_slots
            || self.credits_used > self.quota.reserved_credits
            || self.released && self.state == TaskWindowState::Open
            || self.released && self.credits_used != 0
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn validate_with_slots(&self, slots: &[TaskWindowSlot]) -> Result<(), CodecError> {
        self.validate()?;
        if slots.len() != self.slots_reserved as usize {
            return Err(CodecError::Inconsistent);
        }
        // A completion may cover other slots. Track slot identity separately from coverage.
        let mut seen_slots = 0u64;
        let mut union = TaskWindowCoverage::EMPTY;
        let mut credits = 0u64;
        let mut all_custody = true;
        for slot in slots {
            slot.validate()?;
            if slot.identity != self.identity || slot.slot_index >= self.roster.expected_slots {
                return Err(CodecError::Inconsistent);
            }
            let bit = 1u64 << slot.slot_index;
            if seen_slots & bit != 0 {
                return Err(CodecError::Inconsistent);
            }
            seen_slots |= bit;
            // Superseded attempts may still hold credit until drain is proven.
            for attempt in &slot.attempts {
                // The plan is immutable for the whole window, including replaced attempts
                // whose dispatch still contributes to custody and recovery.
                if attempt
                    .dispatch
                    .as_ref()
                    .is_some_and(|d| d.plan_roster_sha256 != self.roster.plan_roster_sha256)
                {
                    return Err(CodecError::Inconsistent);
                }
                if !attempt.credit_released {
                    credits = credits
                        .checked_add(attempt.credit_cost)
                        .ok_or(CodecError::Bounds)?;
                }
                if !attempt.is_custody() {
                    all_custody = false;
                }
                if attempt.state == TaskWindowAttemptState::Completed {
                    let terminal = attempt.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                    union = union.union_checked(terminal.coverage)?;
                }
                if attempt
                    .terminal
                    .as_ref()
                    .is_some_and(|t| t.outcome == TaskWindowOutcome::Unknown)
                {
                    all_custody = false;
                }
            }
        }
        if credits != self.credits_used || union != self.coverage {
            return Err(CodecError::Inconsistent);
        }
        let expected_release = match self.state {
            TaskWindowState::Open => false,
            TaskWindowState::Complete | TaskWindowState::Cancelled => all_custody,
        };
        if self.released != expected_release {
            return Err(CodecError::Inconsistent);
        }
        if self.state == TaskWindowState::Cancelled && !all_custody {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.identity.append(p)?;
        self.owner_fence.append(p)?;
        self.quota.append(p)?;
        self.roster.append(p)?;
        self.expiry.append(p);
        p.push(self.state as u8);
        p.extend(self.coverage.bits.to_be_bytes());
        p.extend(self.confirmed_frontier.to_be_bytes());
        p.extend(self.slots_reserved.to_be_bytes());
        p.extend(self.credits_used.to_be_bytes());
        p.push(u8::from(self.released));
        p.extend(self.opened_revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            identity: TaskWindowIdentity::read(r)?,
            owner_fence: TaskWindowOwnerFence::read(r)?,
            quota: TaskWindowQuotaEnvelope::read(r)?,
            roster: TaskWindowRosterRoot::read(r)?,
            expiry: InstantValue::read(r)?,
            state: TaskWindowState::read(r)?,
            coverage: TaskWindowCoverage { bits: r.u64()? },
            confirmed_frontier: r.u32()?,
            slots_reserved: r.u32()?,
            credits_used: r.u64()?,
            released: read_flag(r)?,
            opened_revision: r.u64()?,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 || self.opened_revision > revision {
            return Err(CodecError::Bounds);
        }
        let mut payload = Vec::new();
        self.append(&mut payload)?;
        storage::encode(
            Kind::TaskWindowRoot,
            revision,
            TASK_WINDOW_FEATURES,
            &payload,
            MAX_TASK_WINDOW_ROOT_PAYLOAD,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, payload) = storage::decode(
            Kind::TaskWindowRoot,
            raw,
            TASK_WINDOW_FEATURES,
            MAX_TASK_WINDOW_ROOT_PAYLOAD,
        )?;
        if features != TASK_WINDOW_FEATURES {
            return Err(CodecError::Feature);
        }
        let mut cursor = Cursor::new(payload);
        let value = Self::read(&mut cursor)?;
        cursor.finish()?;
        if revision == 0 || value.opened_revision > revision || value.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, value))
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage::max_encoded_envelope_bytes(MAX_TASK_WINDOW_ROOT_PAYLOAD)
    }
}

/// Read-side bounded state for one selected window. Full plans/outputs are not
/// present; slot attempts are compact typed state only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowSnapshot {
    pub root: TaskWindowRoot,
    pub slots: Vec<TaskWindowSlot>,
    pub root_revision: u64,
}
impl TaskWindowSnapshot {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.root.validate_with_slots(&self.slots)?;
        if self.root_revision == 0 || self.root_revision < self.root.opened_revision {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
