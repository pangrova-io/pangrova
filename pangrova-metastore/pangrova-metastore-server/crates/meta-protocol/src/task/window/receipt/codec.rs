//! Persisted receipt envelope and canonical outcome fields.
use super::super::attempt::TaskWindowSinkContract;
use super::super::codec::{
    read_attempt_id, read_bound_text, read_digest, read_flag, MANIFEST_REF_MAX_BYTES,
};
use super::super::coverage::TaskWindowCoverage;
use super::super::identity::{TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowScopeFence};
use super::super::report::{TaskWindowDrainState, TaskWindowOutcome};
use super::super::roster::TaskWindowState;
use super::super::{FEATURE_TASK_WINDOW, MAX_TASK_WINDOW_TASK_ID_CHARS};
use super::{TaskWindowReceipt, TaskWindowReceiptOutcome};
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::command::{framed, read_frame};
use crate::coordinator::{append_fence, read_fence};
use crate::storage::{self, Kind};

impl TaskWindowReceipt {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(p);
        append_fence(&self.owner, p)?;
        self.identity.append(p)?;
        p.push(self.state as u8);
        p.extend(self.coverage.bits.to_be_bytes());
        p.extend(self.confirmed_frontier.to_be_bytes());
        p.push(u8::from(self.released));
        p.extend(self.credits_used.to_be_bytes());
        p.extend(self.slots_reserved.to_be_bytes());
        match &self.outcome {
            TaskWindowReceiptOutcome::Opened {
                owner_fence,
                scope_fence,
                reserved_credits,
                slot_count,
                plan_roster_sha256,
                participant_set_sha256,
                roster_manifest,
                expected_slots,
                expires_at,
            } => {
                p.push(1);
                owner_fence.append(p)?;
                scope_fence.append(p)?;
                p.extend(reserved_credits.to_be_bytes());
                p.extend(slot_count.to_be_bytes());
                p.extend(plan_roster_sha256);
                p.extend(participant_set_sha256);
                framed(p, roster_manifest)?;
                p.extend(expected_slots.to_be_bytes());
                expires_at.append(p);
            }
            TaskWindowReceiptOutcome::Reserved {
                owner_fence,
                slot_index,
                task_id,
                sink,
                attempt_number,
                attempt_id,
                roster_entry_sha256,
                credit_cost,
            } => {
                p.push(2);
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                framed(p, task_id.as_bytes())?;
                p.push(*sink as u8);
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(roster_entry_sha256);
                p.extend(credit_cost.to_be_bytes());
            }
            TaskWindowReceiptOutcome::Dispatched {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                worker_incarnation_sha256,
                task_id,
                plan_roster_sha256,
                request_checksum,
            } => {
                p.push(3);
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(worker_incarnation_sha256);
                framed(p, task_id.as_bytes())?;
                p.extend(plan_roster_sha256);
                p.extend(request_checksum);
            }
            TaskWindowReceiptOutcome::Completed {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                request_checksum,
                outcome,
                drain_state,
                winning_attempt_number,
                coverage,
                output_manifest,
                report_sha256,
            } => {
                p.push(4);
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(request_checksum);
                p.push(*outcome as u8);
                p.push(*drain_state as u8);
                match winning_attempt_number {
                    None => p.push(0),
                    Some(number) => {
                        p.push(1);
                        p.extend(number.to_be_bytes());
                    }
                }
                p.extend(coverage.bits.to_be_bytes());
                framed(p, output_manifest)?;
                p.extend(report_sha256);
            }
            TaskWindowReceiptOutcome::Cancelled {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                request_checksum,
                cancel_window,
                proven_drain,
            } => {
                p.push(5);
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(request_checksum);
                p.push(u8::from(*cancel_window));
                p.push(u8::from(*proven_drain));
            }
            TaskWindowReceiptOutcome::ClosedEmpty {
                owner_fence,
                opened_revision,
            } => {
                p.push(7);
                owner_fence.append(p)?;
                p.extend(opened_revision.to_be_bytes());
            }
            TaskWindowReceiptOutcome::Replaced {
                owner_fence,
                slot_index,
                superseded_attempt_number,
                superseded_attempt_id,
                new_attempt_number,
                new_attempt_id,
                credit_cost,
            } => {
                p.push(6);
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(superseded_attempt_number.to_be_bytes());
                p.extend(superseded_attempt_id);
                p.extend(new_attempt_number.to_be_bytes());
                p.extend(new_attempt_id);
                p.extend(credit_cost.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read_payload(r: &mut Cursor<'_>, applied_revision: u64) -> Result<Self, CodecError> {
        let operation_id = read_frame(r, crate::command::MAX_ID_BYTES)?;
        let intent_sha256 = read_digest(r)?;
        let absolute_deadline = InstantValue::read(r)?;
        let owner = read_fence(r)?;
        let identity = TaskWindowIdentity::read(r)?;
        let state = TaskWindowState::read(r)?;
        let coverage = TaskWindowCoverage { bits: r.u64()? };
        let confirmed_frontier = r.u32()?;
        let released = read_flag(r)?;
        let credits_used = r.u64()?;
        let slots_reserved = r.u32()?;
        let outcome = match r.u8()? {
            1 => TaskWindowReceiptOutcome::Opened {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                scope_fence: TaskWindowScopeFence::read(r)?,
                reserved_credits: r.u64()?,
                slot_count: r.u32()?,
                plan_roster_sha256: read_digest(r)?,
                participant_set_sha256: read_digest(r)?,
                roster_manifest: read_frame(r, MANIFEST_REF_MAX_BYTES)?,
                expected_slots: r.u32()?,
                expires_at: InstantValue::read(r)?,
            },
            2 => TaskWindowReceiptOutcome::Reserved {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                sink: TaskWindowSinkContract::read(r)?,
                attempt_number: r.u32()?,
                attempt_id: read_attempt_id(r)?,
                roster_entry_sha256: read_digest(r)?,
                credit_cost: r.u64()?,
            },
            3 => TaskWindowReceiptOutcome::Dispatched {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: read_attempt_id(r)?,
                worker_incarnation_sha256: read_digest(r)?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                plan_roster_sha256: read_digest(r)?,
                request_checksum: read_digest(r)?,
            },
            4 => TaskWindowReceiptOutcome::Completed {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: read_attempt_id(r)?,
                request_checksum: read_digest(r)?,
                outcome: TaskWindowOutcome::read(r)?,
                drain_state: TaskWindowDrainState::read(r)?,
                winning_attempt_number: match r.u8()? {
                    0 => None,
                    1 => Some(r.u32()?),
                    _ => return Err(CodecError::NonCanonical),
                },
                coverage: TaskWindowCoverage { bits: r.u64()? },
                output_manifest: read_frame(r, MANIFEST_REF_MAX_BYTES)?,
                report_sha256: read_digest(r)?,
            },
            5 => TaskWindowReceiptOutcome::Cancelled {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: read_attempt_id(r)?,
                request_checksum: read_digest(r)?,
                cancel_window: read_flag(r)?,
                proven_drain: read_flag(r)?,
            },
            6 => TaskWindowReceiptOutcome::Replaced {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                superseded_attempt_number: r.u32()?,
                superseded_attempt_id: read_attempt_id(r)?,
                new_attempt_number: r.u32()?,
                new_attempt_id: read_attempt_id(r)?,
                credit_cost: r.u64()?,
            },
            7 => TaskWindowReceiptOutcome::ClosedEmpty {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                opened_revision: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        let value = Self {
            operation_id,
            intent_sha256,
            absolute_deadline,
            applied_revision,
            owner,
            identity,
            state,
            coverage,
            confirmed_frontier,
            released,
            credits_used,
            slots_reserved,
            outcome,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let mut payload = Vec::new();
        self.append(&mut payload)?;
        storage::encode(
            Kind::TaskWindowReceipt,
            self.applied_revision,
            FEATURE_TASK_WINDOW,
            &payload,
            max,
        )
    }
    pub fn decode(raw: &[u8], max: usize) -> Result<Self, CodecError> {
        let (revision, features, payload) =
            storage::decode(Kind::TaskWindowReceipt, raw, FEATURE_TASK_WINDOW, max)?;
        if features != FEATURE_TASK_WINDOW || revision == 0 {
            return Err(CodecError::Feature);
        }
        let mut cursor = Cursor::new(payload);
        let value = Self::read_payload(&mut cursor, revision)?;
        cursor.finish()?;
        if value.encode(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
}
