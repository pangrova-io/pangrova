//! One selected stage or frame and its deterministic state changes.
use super::{
    CurrentStageWorker,
    inventory::{OriginalStageInitial, OriginalStageSlot, OriginalStageTerminal},
    observation::{
        OriginalStageRetirement, issue_observer, observe_candidate, stage_verified_objects,
        verify_original_candidate_selection,
    },
    state::{SourceStageAction, SourceStageIntent, SourceStageState},
};
use crate::storage::CodecError;

/// The actual source owner selects these from one original state snapshot.
/// Raw Worker bodies are checked through the sole generated original codec;

/// the shared receipt never itself grants a second dispatch.
pub struct CurrentSourceStage<'a> {
    pub original: &'a crate::source::prepare::CurrentSourcePrepare<'a>,
    pub nominated_verifier: Option<&'a super::StageWorker>,
    pub original_input: Option<&'a crate::source::task::OriginalTaskSource>,
    pub current_worker: CurrentStageWorker<'a>,
    pub stage: Option<&'a SourceStageState>,
    pub selected_input_frame: &'a crate::source::input::OriginalStageInputFrame,
    pub slots: &'a [OriginalStageSlot],
    pub existing_observed: Option<&'a crate::source::prepare::OriginalQualifiedStageSeal>,
}

pub struct SourceStagePlan {
    pub cells: Vec<crate::source::publication::SourceCell>,
    pub delete_slots: Vec<u16>,
    pub phase: u8,
    pub entered_now: bool,
}

impl SourceStageIntent {
    pub fn require_current(&self, current: &CurrentSourceStage<'_>) -> Result<(), CodecError> {
        self.write.require(current.original)?;
        if self.action.is_frame() {
            return Err(CodecError::Kind);
        }
        let allocation = current
            .original
            .allocation
            .ok_or(CodecError::Inconsistent)?;
        if allocation.fingerprint != self.write.fingerprint
            || allocation.exact_elected_journal_sha256 != self.write.exact_elected_journal_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let issue = match &self.action {
            SourceStageAction::Issue(i) => i,
            _ => &current.stage.ok_or(CodecError::Inconsistent)?.issue,
        };
        current
            .selected_input_frame
            .require_issue(allocation, issue)?;
        let independent = matches!(
            self.action,
            SourceStageAction::Start { .. } | SourceStageAction::Verify { .. }
        ) && (allocation.base_version == 0 || current.nominated_verifier.is_some());
        if independent != current.nominated_verifier.is_some() {
            return Err(CodecError::Inconsistent);
        }
        if let Some(v) = current.nominated_verifier {
            if v.fence.identity == issue.producer.fence.identity
                || v.certificate_sha256 == issue.producer.certificate_sha256
                || matches!(&self.action,SourceStageAction::Start{verifier,..} if verifier.as_deref()!=Some(v))
            {
                return Err(CodecError::Inconsistent);
            }
        }
        let worker = match &self.action {
            SourceStageAction::Start { .. } | SourceStageAction::Verify { .. } if independent => {
                current.nominated_verifier.ok_or(CodecError::Inconsistent)?
            }
            SourceStageAction::Issue(i) => &i.producer,
            SourceStageAction::IssueObserver { observer, .. } => &observer.observer,
            SourceStageAction::ObserveCandidate { .. } => {
                &current
                    .stage
                    .and_then(|s| s.observer.as_ref())
                    .ok_or(CodecError::Inconsistent)?
                    .observer
            }
            _ => {
                &current
                    .stage
                    .ok_or(CodecError::Inconsistent)?
                    .issue
                    .producer
            }
        };
        let issuing = matches!(
            self.action,
            SourceStageAction::Issue(_)
                | SourceStageAction::Start { .. }
                | SourceStageAction::IssueObserver { .. }
        );
        current
            .current_worker
            .require(worker, allocation, issuing)?;
        let actor = if issuing {
            self.write.coordinator_certificate_sha256
        } else {
            worker.certificate_sha256
        };
        // Actual ingress must bind this certificate from the authenticated
        // original private HTTP/mTLS actor; not a caller-provided assertion.
        if self.accepted_actor_certificate_sha256 != actor {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn plan_new(
        &self,
        current: &CurrentSourceStage<'_>,
    ) -> Result<SourceStagePlan, CodecError> {
        use crate::source::publication::SourceCell;
        self.require_current(current)?;
        let a = current
            .original
            .allocation
            .ok_or(CodecError::Inconsistent)?;
        let worker = &current.current_worker;
        let (mut cells, mut delete_slots) = (Vec::new(), Vec::new());
        let state = match &self.action {
            SourceStageAction::Issue(issue) => {
                if current.stage.is_some()
                    || !current.slots.is_empty()
                    || current.existing_observed.is_some()
                {
                    return Err(CodecError::Inconsistent);
                }
                issue.require(a, worker)?;
                SourceStageState {
                    fingerprint: a.fingerprint,
                    issue: issue.clone(),
                    initial: None,
                    terminal: None,
                    retirement: None,
                    observer: None,
                    observed_seal_sha256: None,
                }
            }
            action => {
                let mut state = current.stage.ok_or(CodecError::Inconsistent)?.clone();
                if state.fingerprint != a.fingerprint
                    || state.issue.allocation_sha256 != a.commitment()?
                    || state.issue.signed_release_sha256
                        != worker.selected_signed_source_release.acceptance_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                match action {
                    SourceStageAction::Initial { original_response }
                        if state.phase() == 1 && current.slots.is_empty() =>
                    {
                        let parsed = OriginalStageInitial::from_original_inventory(
                            a,
                            &state.issue,
                            original_response,
                        )?;
                        let (header, slots) = parsed.verify(a, &state.issue, worker)?;
                        state.initial = Some(header);
                        cells.extend(slots.into_iter().map(SourceCell::StageSlot));
                    }
                    SourceStageAction::Start {
                        ordinal,
                        original_start_sha256,
                        ..
                    }
                    | SourceStageAction::Ack {
                        ordinal,
                        original_start_sha256,
                        ..
                    }
                    | SourceStageAction::Verify {
                        ordinal,
                        original_start_sha256,
                        ..
                    } if matches!(state.phase(), 2 | 3) => {
                        let slot = current
                            .slots
                            .iter()
                            .find(|s| s.ordinal == *ordinal)
                            .ok_or(CodecError::Inconsistent)?;
                        let count = state
                            .initial
                            .as_ref()
                            .ok_or(CodecError::Inconsistent)?
                            .count;
                        if slot.fingerprint != a.fingerprint
                            || slot.target != slot.member.target(a)?
                            || usize::from(*ordinal)
                                >= usize::from(count) + usize::from(state.terminal.is_some())
                        {
                            return Err(CodecError::Inconsistent);
                        }
                        let next = match action {
                            SourceStageAction::Start { verifier, .. } => {
                                if verifier.as_deref() != current.nominated_verifier {
                                    return Err(CodecError::Inconsistent);
                                }
                                let mut started = slot.start(*original_start_sha256)?;
                                started.verifier = verifier.clone();
                                started
                            }
                            SourceStageAction::Ack {
                                original_response, ..
                            } => slot.original_member_result(
                                &state.issue,
                                a,
                                worker,
                                *original_start_sha256,
                                false,
                                original_response,
                            )?,
                            SourceStageAction::Verify {
                                original_response, ..
                            } => slot.original_member_result(
                                &state.issue,
                                a,
                                worker,
                                *original_start_sha256,
                                true,
                                original_response,
                            )?,
                            _ => return Err(CodecError::Kind),
                        };
                        if &next != slot {
                            cells.push(SourceCell::StageSlot(next));
                        }
                    }
                    SourceStageAction::Finalize { original_response } if state.phase() == 2 => {
                        let initial = state.initial.as_ref().ok_or(CodecError::Inconsistent)?;
                        let terminal = OriginalStageTerminal::from_original_inventory(
                            a,
                            &state.issue,
                            initial,
                            current.slots,
                            original_response,
                        )?;
                        let pack =
                            terminal.verify(a, &state.issue, initial, current.slots, worker)?;
                        state.terminal = Some(Box::new(terminal));
                        cells.push(SourceCell::StageSlot(pack));
                    }
                    SourceStageAction::Retire { original_response } if state.phase() == 3 => {
                        let initial = state.initial.as_ref().ok_or(CodecError::Inconsistent)?;
                        let terminal = state.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                        stage_verified_objects(a, initial, terminal, current.slots)?;
                        state.retirement = Some(OriginalStageRetirement::from_original_response(
                            a,
                            &state.issue,
                            worker,
                            original_response,
                        )?);
                    }
                    SourceStageAction::IssueObserver {
                        observer,
                        original_selection,
                    } if state.phase() == 4 => {
                        let initial = state.initial.as_ref().ok_or(CodecError::Inconsistent)?;
                        let terminal = state.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                        let retirement =
                            state.retirement.as_ref().ok_or(CodecError::Inconsistent)?;
                        verify_original_candidate_selection(
                            a,
                            current.original.head,
                            current.original.catalog,
                            current.original_input,
                            &state.issue,
                            initial,
                            terminal,
                            current.slots,
                            retirement,
                            observer,
                            original_selection,
                        )?;
                        issue_observer(
                            a,
                            &state.issue,
                            initial,
                            terminal,
                            current.slots,
                            retirement,
                            observer,
                            worker,
                        )?;
                        if let Some(frame)=&observer.selection_frame {
                            let expected=crate::object::ImmutableObjectTarget{
                                provider:frame.provider,scope_sha256:frame.scope_sha256,object_key:frame.object_key.clone(),
                                size_bytes:frame.size_bytes,content_sha256:frame.content_sha256,
                            };
                            worker.selected_signed_source_release.frame_provider.require_target(&a.fingerprint,&expected)?;
                            if frame.content_sha256!=observer.selection_sha256 || usize::try_from(frame.size_bytes).ok()!=Some(original_selection.len()) {
                                return Err(CodecError::Inconsistent);
                            }
                        }
                        state.observer = Some(observer.clone());
                    }
                    SourceStageAction::ObserveCandidate { original_response }
                        if state.phase() == 5 && current.existing_observed.is_none() =>
                    {
                        let initial = state.initial.as_ref().ok_or(CodecError::Inconsistent)?;
                        let terminal = state.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
                        let retirement =
                            state.retirement.as_ref().ok_or(CodecError::Inconsistent)?;
                        let observer = state.observer.as_ref().ok_or(CodecError::Inconsistent)?;
                        let observed = observe_candidate(
                            a,
                            &state.issue,
                            initial,
                            terminal,
                            current.slots,
                            retirement,
                            observer,
                            worker,
                            original_response,
                        )?;
                        state.observed_seal_sha256 = Some(observed.commitment()?);
                        // Bind the two provider metadata versions while their original verified slots still exist.
                        // This row cannot authorize deletion and never includes DATA, MEDIA or the Native pack.
                        let metadata = crate::source::lance::retention::Custody::observed(
                            &observed,
                            &state.issue,
                            current.slots,
                        )?;
                        cells.push(SourceCell::BlobMetadataCustody(Box::new(metadata)));
                        cells.push(SourceCell::ObservedStage(observed));
                        // Positive joined producer and independent observer close the transient
                        // roster. Provider object versions are never deleted by this operation.
                        // Native immutable pack/manifest are the sole accepted member authority.
                        delete_slots = current.slots.iter().map(|s| s.ordinal).collect();
                    }
                    _ => return Err(CodecError::Inconsistent),
                }
                state
            }
        };
        let phase = state.phase();
        if current.stage != Some(&state) {
            cells.push(SourceCell::Stage(state));
        }
        Ok(SourceStagePlan {
            cells,
            delete_slots,
            phase,
            entered_now: self.action.may_enter_io(),
        })
    }
}

/// Frame I/O uses the explicitly qualified provider namespace and the
/// original selected source/Coordinator. Every transition preserves the
/// same exact native stage grant and elected input identity.
pub struct CurrentSourceFrame<'a> {
    pub original: &'a crate::source::prepare::CurrentSourcePrepare<'a>,
    pub worker: CurrentStageWorker<'a>,
    pub transfer: Option<&'a crate::source::input::OriginalFrameTransfer>,
    pub frame: Option<&'a crate::source::input::OriginalStageInputFrame>,
}

impl SourceStageIntent {
    pub fn require_frame_current(&self, c: &CurrentSourceFrame<'_>) -> Result<(), CodecError> {
        self.write.require(c.original)?;
        let a = c.original.allocation.ok_or(CodecError::Inconsistent)?;
        if self.accepted_actor_certificate_sha256 != self.write.coordinator_certificate_sha256 {
            return Err(CodecError::Inconsistent);
        }
        let (issue, target) = match &self.action {
            SourceStageAction::FrameReserve {
                stage_issue,
                target,
            } => (stage_issue, target),
            SourceStageAction::FrameStart
            | SourceStageAction::FrameAck { .. }
            | SourceStageAction::FrameVerify { .. } => {
                let t = c.transfer.ok_or(CodecError::Inconsistent)?;
                t.require_allocation(a)?;
                if t.provider_authority_sha256
                    != c.worker
                        .selected_signed_source_release
                        .frame_authority_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                (&t.stage_issue, &t.target)
            }
            _ => return Err(CodecError::Kind),
        };
        // The same signed source-worker policy explicitly delegates frame keys.
        // Neither Native DATA nor a caller-provided current/latest object grants I/O.
        issue.require_grant(
            a,
            &c.worker,
            matches!(
                self.action,
                SourceStageAction::FrameReserve { .. } | SourceStageAction::FrameStart
            ),
        )?;
        c.worker
            .selected_signed_source_release
            .frame_provider
            .require_target(&a.fingerprint, target)?;
        Ok(())
    }

    pub fn plan_frame_new(
        &self,
        c: &CurrentSourceFrame<'_>,
        operation: &[u8],
    ) -> Result<SourceStagePlan, CodecError> {
        use crate::{
            source::input::{FrameTransferPhase, OriginalFrameTransfer},
            source::publication::SourceCell,
        };
        self.require_frame_current(c)?;
        let a = c.original.allocation.ok_or(CodecError::Inconsistent)?;
        let mut cells = Vec::new();
        let transfer = match &self.action {
            SourceStageAction::FrameReserve {
                stage_issue,
                target,
            } if c.transfer.is_none() && c.frame.is_none() => OriginalFrameTransfer {
                fingerprint: a.fingerprint,
                allocation_sha256: a.commitment()?,
                cohort_sha256: a.elected_cohort_sha256,
                target: target.clone(),
                stage_issue: stage_issue.clone(),
                provider_authority_sha256: c
                    .worker
                    .selected_signed_source_release
                    .frame_authority_sha256,
                phase: FrameTransferPhase::Reserved,
            },
            SourceStageAction::FrameStart => c
                .transfer
                .ok_or(CodecError::Inconsistent)?
                .start(operation)?,
            SourceStageAction::FrameAck {
                start_sha256,
                revision,
            } => c
                .transfer
                .ok_or(CodecError::Inconsistent)?
                .acknowledge(*start_sha256, revision.clone())?,
            SourceStageAction::FrameVerify {
                start_sha256,
                frame,
            } if c.frame.is_none() => {
                let t = c.transfer.ok_or(CodecError::Inconsistent)?;
                frame.require_issue(a, &t.stage_issue)?;
                // Trusted original provider actor must have run verify_original_frame
                // on exact immutable readback outside Raft; actual secure command ingress
                // must bind this evidence (no public callback accepts a raw caller frame).
                let next = t.verify(*start_sha256, frame)?;
                cells.push(SourceCell::StageInputFrame(frame.clone()));
                next
            }
            _ => return Err(CodecError::Inconsistent),
        };
        let phase = transfer.phase_number();
        cells.push(SourceCell::FrameTransfer(transfer));
        Ok(SourceStagePlan {
            cells,
            delete_slots: Vec::new(),
            phase,
            entered_now: matches!(self.action, SourceStageAction::FrameStart),
        })
    }
}
