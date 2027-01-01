//! Window operations and their pre-apply validation rules.
use super::attempt::TaskWindowSinkContract;
use super::codec::{bound_text, manifest_ref_canonical_bytes, require_attempt_id, require_digest};
use super::coverage::{TaskWindowCoverage, TaskWindowInterval};
use super::identity::{TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowScopeFence};
use super::report::{TaskWindowDrainState, TaskWindowOutcome};
use super::{MAX_TASK_WINDOW_CREDITS, MAX_TASK_WINDOW_SLOTS, MAX_TASK_WINDOW_TASK_ID_CHARS};
use crate::codec::{CodecError, InstantValue};
use crate::object::ImmutableObjectRef;

mod codec;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskWindowAction {
    Open {
        owner_fence: TaskWindowOwnerFence,
        scope_fence: TaskWindowScopeFence,
        reserved_credits: u64,
        slot_count: u32,
        plan_roster_sha256: [u8; 32],
        participant_set_sha256: [u8; 32],
        roster_manifest: ImmutableObjectRef,
        expected_slots: u32,
        expires_at: InstantValue,
    },
    Reserve {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        task_id: String,
        sink: TaskWindowSinkContract,
        roster_entry_sha256: [u8; 32],
        credit_cost: u64,
        attempt_id: [u8; 16],
    },
    Dispatch {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        worker: Option<crate::worker::WorkerEndpoint>,
        worker_incarnation_sha256: [u8; 32],
        task_id: String,
        plan_roster_sha256: [u8; 32],
        request_checksum: [u8; 32],
    },
    Complete {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        outcome: TaskWindowOutcome,
        coverage: Vec<TaskWindowInterval>,
        drain_state: TaskWindowDrainState,
        winning_attempt_number: Option<u32>,
        output_manifest: Option<ImmutableObjectRef>,
        report_sha256: [u8; 32],
        original_materialization_report: Option<Vec<u8>>,
        original_paimon_mutation_report: Option<Vec<u8>>,
    },
    Cancel {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        cancel_window: bool,
        proven_drain: bool,
        drain_proof_sha256: Option<[u8; 32]>,
    },
    Replace {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        superseded_attempt_number: u32,
        superseded_attempt_id: [u8; 16],
        new_attempt_number: u32,
        new_attempt_id: [u8; 16],
        credit_cost: u64,
    },
    CloseEmpty {
        owner_fence: TaskWindowOwnerFence,
        opened_revision: u64,
    },
}
impl TaskWindowAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::Open { .. } => 1,
            Self::Reserve { .. } => 2,
            Self::Dispatch {
                worker: Some(_), ..
            } => 8,
            Self::Dispatch { .. } => 3,
            Self::Complete { original_paimon_mutation_report: Some(_), .. } => 10,
            Self::Complete { original_materialization_report: Some(_), .. } => 9,
            Self::Complete { .. } => 4,
            Self::Cancel { .. } => 5,
            Self::Replace { .. } => 6,
            Self::CloseEmpty { .. } => 7,
        }
    }
    pub fn owner_fence(&self) -> &TaskWindowOwnerFence {
        match self {
            Self::Open { owner_fence, .. }
            | Self::Reserve { owner_fence, .. }
            | Self::Dispatch { owner_fence, .. }
            | Self::Complete { owner_fence, .. }
            | Self::Cancel { owner_fence, .. }
            | Self::CloseEmpty { owner_fence, .. }
            | Self::Replace { owner_fence, .. } => owner_fence,
        }
    }
    pub fn validate(&self, identity: &TaskWindowIdentity) -> Result<(), CodecError> {
        identity.validate()?;
        if identity.compaction_term()?.is_some() {
            match self {
                Self::Open {
                    slot_count: 1,
                    expected_slots: 1,
                    reserved_credits: 1,
                    ..
                }
                | Self::Reserve {
                    sink: TaskWindowSinkContract::ExternalWrites,
                    ..
                }
                | Self::Dispatch {
                    worker: Some(_), ..
                }
                | Self::Complete { .. }
                | Self::Cancel { .. }
                | Self::CloseEmpty { .. } => (),
                _ => return Err(CodecError::Inconsistent),
            }
        }
        let owner = self.owner_fence();
        owner.validate()?;
        if owner.execution_id != identity.execution_id {
            return Err(CodecError::Inconsistent);
        }
        match self {
            Self::Open {
                scope_fence,
                reserved_credits,
                slot_count,
                plan_roster_sha256,
                participant_set_sha256,
                roster_manifest,
                expected_slots,
                expires_at,
                ..
            } => {
                scope_fence.validate()?;
                if *reserved_credits == 0
                    || *reserved_credits > MAX_TASK_WINDOW_CREDITS
                    || *slot_count == 0
                    || *slot_count > MAX_TASK_WINDOW_SLOTS
                    || *expected_slots == 0
                    || *expected_slots > *slot_count
                {
                    return Err(CodecError::Bounds);
                }
                require_digest(plan_roster_sha256)?;
                require_digest(participant_set_sha256)?;
                manifest_ref_canonical_bytes(roster_manifest)?;
                expires_at.validate_micros()?;
            }
            Self::Reserve {
                slot_index,
                task_id,
                roster_entry_sha256,
                credit_cost,
                attempt_id,
                ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *credit_cost == 0
                    || *credit_cost > MAX_TASK_WINDOW_CREDITS
                {
                    return Err(CodecError::Bounds);
                }
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                require_digest(roster_entry_sha256)?;
                require_attempt_id(*attempt_id)?;
            }
            Self::Dispatch {
                slot_index,
                attempt_number,
                attempt_id,
                worker,
                worker_incarnation_sha256,
                task_id,
                plan_roster_sha256,
                request_checksum,
                ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *attempt_number == 0 {
                    return Err(CodecError::Bounds);
                }
                require_attempt_id(*attempt_id)?;
                if let Some(target) = worker {
                    target.validate()?;
                }
                require_digest(worker_incarnation_sha256)?;
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                require_digest(plan_roster_sha256)?;
                require_digest(request_checksum)?;
            }
            Self::Complete {
                slot_index,
                attempt_number,
                attempt_id,
                request_checksum,
                outcome,
                coverage,
                winning_attempt_number,
                output_manifest,
                report_sha256,
                original_materialization_report,
                original_paimon_mutation_report,
                drain_state,
                ..
            } => {
                let dependency=crate::source::materialization::original_materialization_window(&identity.window_id)?;
                let mutation=crate::source::paimon::mutation::Binding::parse(&identity.window_id)?;
                match (mutation,original_paimon_mutation_report){
                    (Some(binding),Some(raw)) if *outcome==TaskWindowOutcome::Finished && *drain_state==TaskWindowDrainState::Drained
                        && identity.attempt_number==1 && *slot_index==0 && *attempt_number==1 && *winning_attempt_number==Some(1)=>{
                        binding.report(raw,output_manifest.as_ref().ok_or(CodecError::Inconsistent)?)?;
                    }
                    (None,None)=>(),
                    _=>return Err(CodecError::Inconsistent),
                }
                match (dependency, original_materialization_report) {
                    (Some(expected),Some(report)) if *outcome==TaskWindowOutcome::Finished
                        && *drain_state==TaskWindowDrainState::Drained
                        && *slot_index==0 && *attempt_number==1 && *winning_attempt_number==Some(1)=>{
                        crate::source::materialization::original_materialization_report(report,
                            output_manifest.as_ref().ok_or(CodecError::Inconsistent)?,expected)?;
                    }
                    (None,None)=>(),
                    _=>return Err(CodecError::Inconsistent),
                }
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *attempt_number == 0 {
                    return Err(CodecError::Bounds);
                }
                require_attempt_id(*attempt_id)?;
                require_digest(request_checksum)?;
                require_digest(report_sha256)?;
                let bits = TaskWindowCoverage::from_intervals(coverage)?;
                match outcome {
                    TaskWindowOutcome::Finished => {
                        if !bits.contains(*slot_index)
                            || bits.bits == 0
                            || winning_attempt_number.is_none()
                            || output_manifest.is_none()
                        {
                            return Err(CodecError::Inconsistent);
                        }
                        manifest_ref_canonical_bytes(
                            output_manifest.as_ref().ok_or(CodecError::Inconsistent)?,
                        )?;
                    }
                    TaskWindowOutcome::Failed => {
                        if bits.bits != 0 || winning_attempt_number.is_some() {
                            return Err(CodecError::Inconsistent);
                        }
                        if let Some(manifest) = output_manifest {
                            manifest_ref_canonical_bytes(manifest)?;
                        }
                    }
                    TaskWindowOutcome::Cancelled | TaskWindowOutcome::Unknown => {
                        if bits.bits != 0
                            || winning_attempt_number.is_some()
                            || output_manifest.is_some()
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                }
            }
            Self::Cancel {
                slot_index,
                attempt_number,
                attempt_id,
                proven_drain,
                drain_proof_sha256,
                ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *attempt_number == 0 {
                    return Err(CodecError::Bounds);
                }
                require_attempt_id(*attempt_id)?;
                if *proven_drain != drain_proof_sha256.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                if let Some(proof) = drain_proof_sha256 {
                    require_digest(proof)?;
                }
            }
            Self::CloseEmpty {
                opened_revision, ..
            } => {
                if *opened_revision == 0 {
                    return Err(CodecError::Bounds);
                }
            }
            Self::Replace {
                slot_index,
                superseded_attempt_number,
                superseded_attempt_id,
                new_attempt_number,
                new_attempt_id,
                credit_cost,
                ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *superseded_attempt_number == 0
                    || *new_attempt_number
                        != superseded_attempt_number
                            .checked_add(1)
                            .ok_or(CodecError::Bounds)?
                    || *credit_cost == 0
                    || *credit_cost > MAX_TASK_WINDOW_CREDITS
                {
                    return Err(CodecError::Bounds);
                }
                require_attempt_id(*superseded_attempt_id)?;
                require_attempt_id(*new_attempt_id)?;
                if superseded_attempt_id == new_attempt_id {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
}
