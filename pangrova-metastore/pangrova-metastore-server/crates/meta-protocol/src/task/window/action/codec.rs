//! Canonical action tags and field order shared by persisted intents and RPCs.
use super::super::attempt::TaskWindowSinkContract;
use super::super::codec::{
    read_attempt_id, read_bound_text, read_digest, read_flag, read_manifest,
    read_manifest_optional, write_manifest, write_manifest_optional,
};
use super::super::coverage::TaskWindowInterval;
use super::super::identity::{TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowScopeFence};
use super::super::report::{TaskWindowDrainState, TaskWindowOutcome};
use super::super::{MAX_TASK_WINDOW_INTERVALS, MAX_TASK_WINDOW_TASK_ID_CHARS};
use super::TaskWindowAction;
use crate::codec::{CodecError, Cursor, InstantValue};
use crate::command::framed;

impl TaskWindowAction {
    pub(in crate::task::window) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::Open {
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
                owner_fence.append(p)?;
                scope_fence.append(p)?;
                p.extend(reserved_credits.to_be_bytes());
                p.extend(slot_count.to_be_bytes());
                p.extend(plan_roster_sha256);
                p.extend(participant_set_sha256);
                write_manifest(p, roster_manifest)?;
                p.extend(expected_slots.to_be_bytes());
                expires_at.append(p);
            }
            Self::Reserve {
                owner_fence,
                slot_index,
                task_id,
                sink,
                roster_entry_sha256,
                credit_cost,
                attempt_id,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                framed(p, task_id.as_bytes())?;
                p.push(*sink as u8);
                p.extend(roster_entry_sha256);
                p.extend(credit_cost.to_be_bytes());
                p.extend(attempt_id);
            }
            Self::Dispatch {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                worker,
                worker_incarnation_sha256,
                task_id,
                plan_roster_sha256,
                request_checksum,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(worker_incarnation_sha256);
                framed(p, task_id.as_bytes())?;
                p.extend(plan_roster_sha256);
                p.extend(request_checksum);
                if let Some(target) = worker {
                    target.append(p)?;
                }
            }
            Self::Complete {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                request_checksum,
                outcome,
                coverage,
                drain_state,
                winning_attempt_number,
                output_manifest,
                report_sha256,
                original_materialization_report,
                original_paimon_mutation_report,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(request_checksum);
                p.push(*outcome as u8);
                p.push(u8::try_from(coverage.len()).map_err(|_| CodecError::Bounds)?);
                for interval in coverage {
                    p.extend(interval.start.to_be_bytes());
                    p.extend(interval.end.to_be_bytes());
                }
                p.push(*drain_state as u8);
                match winning_attempt_number {
                    None => p.push(0),
                    Some(number) => {
                        p.push(1);
                        p.extend(number.to_be_bytes());
                    }
                }
                write_manifest_optional(p, output_manifest.as_ref())?;
                p.extend(report_sha256);
                if let Some(report)=original_materialization_report {framed(p,report)?;}
                if let Some(report)=original_paimon_mutation_report {framed(p,report)?;}
            }
            Self::Cancel {
                owner_fence,
                slot_index,
                attempt_number,
                attempt_id,
                request_checksum,
                cancel_window,
                proven_drain,
                drain_proof_sha256,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id);
                p.extend(request_checksum);
                p.push(u8::from(*cancel_window));
                p.push(u8::from(*proven_drain));
                match drain_proof_sha256 {
                    None => p.push(0),
                    Some(value) => {
                        p.push(1);
                        p.extend(value);
                    }
                }
            }
            Self::CloseEmpty {
                owner_fence,
                opened_revision,
            } => {
                owner_fence.append(p)?;
                p.extend(opened_revision.to_be_bytes());
            }
            Self::Replace {
                owner_fence,
                slot_index,
                superseded_attempt_number,
                superseded_attempt_id,
                new_attempt_number,
                new_attempt_id,
                credit_cost,
            } => {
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
    pub(in crate::task::window) fn read(
        r: &mut Cursor<'_>,
        identity: &TaskWindowIdentity,
    ) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let owner_fence = TaskWindowOwnerFence::read(r)?;
        let value = match tag {
            1 => Self::Open {
                owner_fence,
                scope_fence: TaskWindowScopeFence::read(r)?,
                reserved_credits: r.u64()?,
                slot_count: r.u32()?,
                plan_roster_sha256: read_digest(r)?,
                participant_set_sha256: read_digest(r)?,
                roster_manifest: read_manifest(r)?,
                expected_slots: r.u32()?,
                expires_at: InstantValue::read(r)?,
            },
            2 => Self::Reserve {
                owner_fence,
                slot_index: r.u32()?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                sink: TaskWindowSinkContract::read(r)?,
                roster_entry_sha256: read_digest(r)?,
                credit_cost: r.u64()?,
                attempt_id: read_attempt_id(r)?,
            },
            3 | 8 => Self::Dispatch {
                owner_fence,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: read_attempt_id(r)?,
                worker_incarnation_sha256: read_digest(r)?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                plan_roster_sha256: read_digest(r)?,
                request_checksum: read_digest(r)?,
                worker: (tag == 8)
                    .then(|| crate::worker::WorkerEndpoint::read(r))
                    .transpose()?,
            },
            4 | 9 | 10 => {
                let slot_index = r.u32()?;
                let attempt_number = r.u32()?;
                let attempt_id = read_attempt_id(r)?;
                let request_checksum = read_digest(r)?;
                let outcome = TaskWindowOutcome::read(r)?;
                let count = usize::from(r.u8()?);
                if count > MAX_TASK_WINDOW_INTERVALS {
                    return Err(CodecError::Bounds);
                }
                let mut coverage = Vec::with_capacity(count);
                for _ in 0..count {
                    coverage.push(TaskWindowInterval {
                        start: r.u32()?,
                        end: r.u32()?,
                    });
                }
                let drain_state = TaskWindowDrainState::read(r)?;
                let winning_attempt_number = match r.u8()? {
                    0 => None,
                    1 => Some(r.u32()?),
                    _ => return Err(CodecError::NonCanonical),
                };
                let output_manifest = read_manifest_optional(r)?;
                let report_sha256 = read_digest(r)?;
                Self::Complete {
                    owner_fence,
                    slot_index,
                    attempt_number,
                    attempt_id,
                    request_checksum,
                    outcome,
                    coverage,
                    drain_state,
                    winning_attempt_number,
                    output_manifest,
                    report_sha256,
                    original_paimon_mutation_report:(tag==10).then(||crate::command::read_frame(r,crate::source::paimon::mutation::MAX_REPORT)).transpose()?,
                    original_materialization_report:(tag==9).then(||crate::command::read_frame(r,crate::source::materialization::MAX_DEPENDENCY_REPORT_BYTES)).transpose()?,
                }
            }
            5 => {
                let slot_index = r.u32()?;
                let attempt_number = r.u32()?;
                let attempt_id = read_attempt_id(r)?;
                let request_checksum = read_digest(r)?;
                let cancel_window = read_flag(r)?;
                let proven_drain = read_flag(r)?;
                let drain_proof_sha256 = match r.u8()? {
                    0 => None,
                    1 => Some(read_digest(r)?),
                    _ => return Err(CodecError::NonCanonical),
                };
                Self::Cancel {
                    owner_fence,
                    slot_index,
                    attempt_number,
                    attempt_id,
                    request_checksum,
                    cancel_window,
                    proven_drain,
                    drain_proof_sha256,
                }
            }
            6 => Self::Replace {
                owner_fence,
                slot_index: r.u32()?,
                superseded_attempt_number: r.u32()?,
                superseded_attempt_id: read_attempt_id(r)?,
                new_attempt_number: r.u32()?,
                new_attempt_id: read_attempt_id(r)?,
                credit_cost: r.u64()?,
            },
            7 => Self::CloseEmpty {
                owner_fence,
                opened_revision: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        value.validate(identity)?;
        Ok(value)
    }
}
