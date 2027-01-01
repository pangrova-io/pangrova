//! Terminal reports, coverage and proven drain on an exact attempt.
//! Expiry is never a drain proof. Unknown work keeps its credit.
use super::{attempt::select, Plan};
use crate::preimage::err;
use meta_protocol::task::window::{
    completion_report_digest, manifest_ref_canonical_bytes, TaskWindowAction,
    TaskWindowAttemptState as State, TaskWindowAttemptTerminal as Terminal, TaskWindowCoverage,
    TaskWindowDrainState, TaskWindowOutcome, TaskWindowReceiptOutcome as Outcome,
    TaskWindowRejection as Reject, TaskWindowRoot, TaskWindowSlot, TaskWindowState,
};
use std::io;

fn release(root: &mut TaskWindowRoot, cost: u64) -> io::Result<()> {
    root.credits_used = root
        .credits_used
        .checked_sub(cost)
        .ok_or_else(|| err("task window credit underflow"))?;
    Ok(())
}

pub(super) fn finish(
    root: &mut TaskWindowRoot,
    slot: &mut TaskWindowSlot,
    action: &TaskWindowAction,
) -> Plan<Outcome> {
    match action {
        TaskWindowAction::Complete {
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
            let sole_original_attempt=slot.attempts.len()==1;
            let Some(attempt) = select(&mut slot.attempts, *attempt_number, *attempt_id) else {
                return Ok(Err(Reject::StaleAttempt));
            };
            match attempt.state {
                State::Dispatched => {}
                State::Unknown => return Ok(Err(Reject::UnknownOutcome)),
                _ => return Ok(Err(Reject::Conflict)),
            }
            let dispatch = attempt
                .dispatch
                .as_ref()
                .ok_or_else(|| err("dispatched attempt lacks dispatch binding"))?;
            if dispatch.request_checksum != *request_checksum {
                return Ok(Err(Reject::Conflict));
            }

            let expected_slots = root.roster.expected_slots;
            let claim = TaskWindowCoverage::from_intervals(coverage).map_err(err)?;
            if claim.validate(expected_slots).is_err()
                || (*outcome == TaskWindowOutcome::Finished
                    && (!claim.contains(*slot_index)
                        || *winning_attempt_number != Some(*attempt_number)))
                || (*outcome != TaskWindowOutcome::Finished && claim.bits != 0)
            {
                return Ok(Err(Reject::Conflict));
            }
            let native_fragment_sha256=if let Some(report)=original_materialization_report {
                if slot.sink!=meta_protocol::task::window::TaskWindowSinkContract::ExternalWrites
                    || slot.slot_index!=0 || !sole_original_attempt {
                    return Ok(Err(Reject::Conflict))
                }
                let Some(original)=output_manifest else {return Ok(Err(Reject::Conflict))};
                let Ok(digest)=meta_protocol::source::materialization::dependency_completion_fragment(report,original,root,
                    &slot.task_id,slot.roster_entry_sha256,dispatch,*attempt_id) else {return Ok(Err(Reject::Conflict))};
                Some(digest)
            } else if let Some(report)=original_paimon_mutation_report{
                if slot.sink!=meta_protocol::task::window::TaskWindowSinkContract::ExternalWrites
                    || slot.slot_index!=0 || !sole_original_attempt{return Ok(Err(Reject::Conflict));}
                let Ok(Some(binding))=meta_protocol::source::paimon::mutation::Binding::parse(&root.identity.window_id)
                    else{return Ok(Err(Reject::Conflict));};
                let Some(original)=output_manifest else{return Ok(Err(Reject::Conflict));};
                let Ok(digest)=binding.terminal(report,original,root,&slot.task_id,slot.roster_entry_sha256,
                    dispatch,*attempt_id) else{return Ok(Err(Reject::Conflict));};
                Some(digest)
            } else {None};
            let terminal = Terminal {
                outcome: *outcome,
                drain_state: *drain_state,
                winning_attempt_number: *winning_attempt_number,
                coverage: claim,
                output_manifest: output_manifest.clone(),
                report_sha256: *report_sha256,
                native_fragment_sha256,
            };
            let expected_report = completion_report_digest(
                &root.identity,
                *slot_index,
                *attempt_number,
                *attempt_id,
                *request_checksum,
                &slot.task_id,
                &terminal,
            )
            .map_err(err)?;
            if expected_report != *report_sha256 {
                return Ok(Err(Reject::Conflict));
            }
            if *outcome == TaskWindowOutcome::Finished {
                root.coverage = match root.coverage.union_checked(claim) {
                    Ok(value) => value,
                    Err(_) => return Ok(Err(Reject::Conflict)),
                };
                root.confirmed_frontier = root.coverage.frontier(expected_slots);
                if root.confirmed_frontier == expected_slots {
                    root.state = TaskWindowState::Complete;
                }
            }
            attempt.terminal = Some(terminal);
            if *outcome == TaskWindowOutcome::Unknown {
                attempt.state = State::Unknown;
            } else {
                attempt.state = State::Completed;
                if *drain_state == TaskWindowDrainState::Drained {
                    release(root, attempt.credit_cost)?;
                    attempt.credit_released = true;
                }
            }
            Ok(Ok(Outcome::Completed {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                attempt_number: *attempt_number,
                attempt_id: *attempt_id,
                request_checksum: *request_checksum,
                outcome: *outcome,
                drain_state: *drain_state,
                winning_attempt_number: *winning_attempt_number,
                coverage: claim,
                output_manifest: output_manifest
                    .as_ref()
                    .map(manifest_ref_canonical_bytes)
                    .transpose()
                    .map_err(err)?
                    .unwrap_or_default(),
                report_sha256: *report_sha256,
            }))
        }
        TaskWindowAction::Cancel {
            owner_fence,
            slot_index,
            attempt_number,
            attempt_id,
            request_checksum,
            cancel_window,
            proven_drain,
            drain_proof_sha256,
        } => {
            let Some(attempt) = select(&mut slot.attempts, *attempt_number, *attempt_id) else {
                return Ok(Err(Reject::StaleAttempt));
            };
            let cancelled = Outcome::Cancelled {
                owner_fence: owner_fence.clone(),
                slot_index: *slot_index,
                attempt_number: *attempt_number,
                attempt_id: *attempt_id,
                request_checksum: *request_checksum,
                cancel_window: *cancel_window,
                proven_drain: *proven_drain,
            };
            match attempt.state {
                State::Reserved => {
                    if *request_checksum != [0; 32] {
                        return Ok(Err(Reject::Conflict));
                    }
                }
                State::Dispatched | State::Superseded | State::Completed => {
                    if attempt.credit_released
                        && (attempt.state != State::Completed || !*cancel_window || !*proven_drain)
                    {
                        return Ok(Err(Reject::Conflict));
                    }
                    let dispatch = attempt
                        .dispatch
                        .as_ref()
                        .ok_or_else(|| err("issued attempt lacks dispatch binding"))?;
                    if dispatch.request_checksum != *request_checksum {
                        return Ok(Err(Reject::Conflict));
                    }
                    if attempt.credit_released {
                        // This action closes the window only. Bind it to a report that
                        // originally proved drain, never to a later custody update.
                        let terminal = attempt
                            .terminal
                            .as_ref()
                            .ok_or_else(|| err("completed attempt lacks terminal"))?;
                        let original = completion_report_digest(
                            &root.identity,
                            *slot_index,
                            *attempt_number,
                            *attempt_id,
                            *request_checksum,
                            &slot.task_id,
                            terminal,
                        )
                        .map_err(err)?;
                        if terminal.drain_state != TaskWindowDrainState::Drained
                            || original != terminal.report_sha256
                            || *drain_proof_sha256 != Some(original)
                        {
                            return Ok(Err(Reject::Conflict));
                        }
                        return Ok(Ok(cancelled));
                    }
                    if !*proven_drain || drain_proof_sha256.is_none() {
                        return Ok(Err(Reject::DrainUnproven));
                    }
                }
                State::Unknown => return Ok(Err(Reject::UnknownOutcome)),
                State::Cancelled => return Ok(Err(Reject::Conflict)),
            }
            if attempt.state == State::Completed {
                // Custody changes, the previously accepted completion remains authoritative.
                attempt
                    .terminal
                    .as_mut()
                    .ok_or_else(|| err("completed attempt lacks terminal"))?
                    .drain_state = TaskWindowDrainState::Drained;
            } else {
                if attempt.state != State::Superseded {
                    attempt.state = State::Cancelled;
                }
                attempt.terminal = Some(Terminal {
                    outcome: TaskWindowOutcome::Cancelled,
                    drain_state: TaskWindowDrainState::Drained,
                    winning_attempt_number: None,
                    coverage: TaskWindowCoverage::EMPTY,
                    output_manifest: None,
                    // The finalization record must join this exact physical exit before
                    // an observer can run. This remains a cancellation, never a success.
                    report_sha256: if attempt.dispatch.is_some()
                        && meta_protocol::source::compaction::PageId::is_finalization(&root.identity)
                    {
                        drain_proof_sha256.ok_or_else(|| err("missing finalization drain digest"))?
                    } else {
                        [0; 32]
                    },
                    native_fragment_sha256: None,
                });
            }
            release(root, attempt.credit_cost)?;
            attempt.credit_released = true;
            Ok(Ok(cancelled))
        }
        _ => Err(err("unexpected task window custody action")),
    }
}
