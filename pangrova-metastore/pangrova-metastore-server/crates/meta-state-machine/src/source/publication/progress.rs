//! Original stage and task plans. Exact replays cannot re-enter external I/O.
use super::*;

/// Proofs bind canonical logical keys, independent of the active storage
/// generation. Only the stage action also appends deleted slot ordinals.
fn cell_proof(domain: &[u8], cells: &[SourceCell], revision: u64) -> Result<Sha256, CodecError> {
    let mut proof = Sha256::new();
    proof.update(domain);
    for cell in cells {
        let key = cell.key(1)?;
        let value = cell.encode(revision)?;
        proof.update((key.len() as u64).to_be_bytes());
        proof.update(key);
        proof.update((value.len() as u64).to_be_bytes());
        proof.update(value);
    }
    Ok(proof)
}

pub(in crate::source) fn plan_stage(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::stage::transition::CurrentSourceStage<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<
    (
        meta_protocol::source::stage::transition::SourceStagePlan,
        SourceAuthorityReceipt,
    ),
    CodecError,
> {
    use meta_protocol::source::stage::transition::SourceStagePlan;
    exact_current(
        cmd,
        current.original.route,
        current.original.effective_at,
        activation,
    )?;
    let SourceIntent::Stage(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    i.require_operation(&cmd.operation_id)?;
    i.require_current(current)?;
    if let Some(r) = existing {
        receipt_matches(cmd, r)?;
        let SourceOutcome::StageProgress {
            action,
            phase,
            ordinal,
            state_sha256: _,
        } = r.outcome
        else {
            return Err(CodecError::Inconsistent);
        };
        // Same immutable receipt proves the original operation only. Even
        // identical Issue/START/Observer replay cannot initiate IO.
        if action != i.action.tag()
            || ordinal != i.action.ordinal()
            || current.stage.is_none_or(|s| s.phase() < phase)
        {
            return Err(CodecError::Inconsistent);
        }
        return Ok((
            SourceStagePlan {
                cells: Vec::new(),
                delete_slots: Vec::new(),
                phase,
                entered_now: false,
            },
            r.clone(),
        ));
    }
    let plan = i.plan_new(current)?;
    let mut proof = cell_proof(
        b"PANGROVA-META-ORIGINAL-STAGE-STATE-V17\0",
        &plan.cells,
        applied_revision,
    )?;
    for ordinal in &plan.delete_slots {
        proof.update(ordinal.to_be_bytes());
    }
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::StageProgress {
            action: i.action.tag(),
            phase: plan.phase,
            ordinal: i.action.ordinal(),
            state_sha256: proof.finalize().into(),
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((plan, receipt))
}
/// Same source receipt ledger; frame START enters once, every exact
/// replay returns the original receipt and never issues another PUT.

pub(in crate::source) fn plan_frame(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::stage::transition::CurrentSourceFrame<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<
    (
        meta_protocol::source::stage::transition::SourceStagePlan,
        SourceAuthorityReceipt,
    ),
    CodecError,
> {
    use meta_protocol::source::stage::transition::SourceStagePlan;
    exact_current(
        cmd,
        current.original.route,
        current.original.effective_at,
        activation,
    )?;
    let SourceIntent::Stage(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    i.require_frame_current(current)?;
    if let Some(r) = existing {
        receipt_matches(cmd, r)?;
        let SourceOutcome::StageProgress {
            action,
            phase,
            ordinal: None,
            ..
        } = r.outcome
        else {
            return Err(CodecError::Inconsistent);
        };
        if action != i.action.tag() || current.transfer.is_none_or(|t| t.phase_number() < phase) {
            return Err(CodecError::Inconsistent);
        }
        return Ok((
            SourceStagePlan {
                cells: Vec::new(),
                delete_slots: Vec::new(),
                phase,
                entered_now: false,
            },
            r.clone(),
        ));
    }
    let plan = i.plan_frame_new(current, &cmd.operation_id)?;
    let proof = cell_proof(
        b"PANGROVA-META-ORIGINAL-INPUT-FRAME-STATE-V17\0",
        &plan.cells,
        applied_revision,
    )?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::StageProgress {
            action: i.action.tag(),
            phase: plan.phase,
            ordinal: None,
            state_sha256: proof.finalize().into(),
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((plan, receipt))
}
pub(in crate::source) fn plan_task(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::task::CurrentTaskCommand<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<
    (
        meta_protocol::source::task::TaskCommandPlan,
        SourceAuthorityReceipt,
    ),
    CodecError,
> {
    use meta_protocol::source::task::TaskCommandPlan;
    exact_current(
        cmd,
        current.current.route,
        current.current.current_at,
        activation,
    )?;
    let SourceIntent::Task(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    if let meta_protocol::source::task::SourceTaskAction::FinishOriginal { original_operation, .. }=&i.action {
        if cmd.operation_id.as_slice()!=original_operation {return Err(CodecError::Inconsistent)}
    }
    i.require_current(current)?;
    if let Some(r) = existing {
        receipt_matches(cmd, r)?;
        if !matches!(r.outcome,SourceOutcome::TaskProgress{action,..} if action==i.tag()) {
            return Err(CodecError::Inconsistent);
        }
        return Ok((
            TaskCommandPlan {
                cells: Vec::new(),
                entered_now: false,
            },
            r.clone(),
        ));
    }
    let plan = i.plan_new(current)?;
    let proof = cell_proof(
        b"PANGROVA-META-ORIGINAL-SOURCE-TASK-STATE-V17\0",
        &plan.cells,
        applied_revision,
    )?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::TaskProgress {
            action: i.tag(),
            state_sha256: proof.finalize().into(),
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((plan, receipt))
}
pub(in crate::source) fn plan_task_frame(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::task::CurrentTaskFrame<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<
    (
        meta_protocol::source::task::TaskCommandPlan,
        SourceAuthorityReceipt,
    ),
    CodecError,
> {
    use meta_protocol::source::task::TaskCommandPlan;
    exact_current(
        cmd,
        current.current.route,
        current.current.current_at,
        activation,
    )?;
    let SourceIntent::TaskFrame(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    i.require_current(current)?;
    if let Some(r) = existing {
        receipt_matches(cmd, r)?;
        if !matches!(r.outcome,SourceOutcome::TaskProgress{action,..} if action==i.tag()) {
            return Err(CodecError::Inconsistent);
        }
        return Ok((
            TaskCommandPlan {
                cells: Vec::new(),
                entered_now: false,
            },
            r.clone(),
        ));
    }
    let plan = i.plan_new(current, &cmd.operation_id)?;
    let proof = cell_proof(
        b"PANGROVA-META-ORIGINAL-TASK-FRAME-STATE-V17\0",
        &plan.cells,
        applied_revision,
    )?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::TaskProgress {
            action: i.tag(),
            state_sha256: proof.finalize().into(),
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((plan, receipt))
}
/// Exact original source task selection registration. The typed service preflight
/// verifies the raw canonical TaskRequest/seal/write binding against selected state;
/// deterministic apply revalidates the same current source/worker/frame identities,
/// rejects any conflicting existing plan/task/frame, and repeats an exact duplicate
/// registration without mutating state.
pub(in crate::source) fn plan_task_registration(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::task::CurrentTaskRegistration<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<
    (
        meta_protocol::source::task::TaskCommandPlan,
        SourceAuthorityReceipt,
    ),
    CodecError,
> {
    use meta_protocol::source::task::{SourceTaskAction, TaskCommandPlan};
    exact_current(
        cmd,
        current.current.route,
        current.current.current_at,
        activation,
    )?;
    let SourceIntent::Task(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    if !matches!(i.action, SourceTaskAction::Register { .. }) {
        return Err(CodecError::Kind);
    }
    if let Some(r) = existing {
        receipt_matches(cmd, r)?;
        if !matches!(r.outcome,SourceOutcome::TaskProgress{action,..} if action==i.tag()) {
            return Err(CodecError::Inconsistent);
        }
        i.require_registration_authority(current)?;
        return Ok((
            TaskCommandPlan {
                cells: Vec::new(),
                entered_now: false,
            },
            r.clone(),
        ));
    }
    let plan = i.plan_registration(current, &cmd.operation_id, applied_revision)?;
    let proof = cell_proof(
        b"PANGROVA-META-ORIGINAL-SOURCE-TASK-STATE-V17\0",
        &plan.cells,
        applied_revision,
    )?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::TaskProgress {
            action: i.tag(),
            state_sha256: proof.finalize().into(),
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((plan, receipt))
}
