// SPDX-License-Identifier: Apache-2.0
//! All changes use the source domain's receipt, capacity and atomic preimage gate.
use super::*;
use crate::source::semantic::{authorize, transfer};
use meta_protocol::source::semantic::{
    plan_create, plan_publish, semantic_transfer_key, CreateDecision, PublishDecision,
    SemanticAction, SemanticCell, SemanticIntent, SemanticMutation, SemanticOutcome,
    SemanticTransfer,
};

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

impl Transition<'_> {
    pub(super) fn semantic_mutation(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &SemanticIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let now = cmd.observed_at;
        let request = &intent.request;
        let id = &request.id;
        if authorize(
            selected,
            intent,
            &cmd.route,
            now,
            self.scope_policy,
            self.provider,
        )?
        .is_none()
        {
            return Err(PlanError::Denied);
        }
        // live_freeze reads the shared source receipt budget to decode the old
        // freeze receipt. The common gate (replay/conflict) or source writer
        // (new mutation) owns the single comparison of that same pinned key.
        // Keep the original freeze receipt and every other authority preimage.
        let budget =
            state::receipt_budget_key(selected.generation, SECURITY_SOURCE_PUBLICATION_SCOPE)
                .map_err(err)?;
        selected.raw.remove(&(Family::State, budget));
        if let Some(receipt) = self.admit(selected)? {
            if cmd.intent.require_outcome(&receipt.outcome).is_err() {
                return Err(PlanError::Denied);
            }
            return Ok(Mutation {
                changes: Vec::new(),
                receipt,
                entered_now: false,
            });
        }
        let g = selected.generation;
        let revision = self.applied.index;
        let write = |cell: SemanticCell| -> Result<Change, PlanError> {
            let key = cell.key(g).map_err(err)?;
            let raw = cell
                .encode(revision)
                .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
            Ok(Change::Put(key, raw))
        };
        let mut changes = Vec::new();
        let mut outcome = SemanticOutcome {
            action: intent.number(),
            version: request.version,
            definition_sha256: intent.definition_sha256(),
            start_sha256: None,
            publication_epoch: None,
            existing: false,
            committed_at: None,
        };
        let mut entered_now = false;
        match &intent.mutation {
            SemanticMutation::Create { draft, action } => {
                let query = &request.owner.execution_id;
                let slot = transfer(selected, query)?;
                let selected_slot = |slot: Option<Box<SemanticTransfer>>| {
                    slot.filter(|v| v.matches(request, draft))
                        .ok_or_else(conflict)
                };
                match action {
                    SemanticAction::Reserve => {
                        if slot.is_some() {
                            return Err(conflict());
                        }
                        let current = selected.semantic_version(id, request.version)?;
                        let index =
                            selected.semantic_digest(id, &draft.target.content_sha256, None)?;
                        if let Some(value) = current {
                            if !draft.if_not_exists
                                || value.definition_sha256 != draft.target.content_sha256
                                || value.sources != draft.sources
                                || index != Some(value.digest_index())
                            {
                                return Err(conflict());
                            }
                            outcome.existing = true;
                            outcome.committed_at = Some(value.created_at);
                        } else {
                            if index.is_some() {
                                return Err(conflict());
                            }
                            let pending = SemanticTransfer::reserve(request, draft, self.applied)
                                .map_err(|_| {
                                PlanError::Rejected(SourceAuthorityRejection::Capacity)
                            })?;
                            changes.push(write(SemanticCell::Transfer(Box::new(pending)))?);
                        }
                    }
                    SemanticAction::Commit(proof) => {
                        let candidate = selected_slot(slot)?
                            .commit(proof, now, self.applied)
                            .map_err(|_| conflict())?;
                        let current = selected.semantic_version(id, request.version)?;
                        let index =
                            selected.semantic_digest(id, &candidate.definition_sha256, None)?;
                        if selected.exhausted {
                            return Err(PlanError::Denied);
                        }
                        match plan_create(
                            &candidate,
                            current.as_deref(),
                            index.as_ref(),
                            draft.if_not_exists,
                        )
                        .map_err(err)?
                        {
                            CreateDecision::Insert(_) => {
                                outcome.committed_at = Some(now);
                                changes.extend(
                                    selected
                                        .plan_row(None, Some(&candidate), revision)?
                                        .ok_or_else(conflict)?,
                                );
                            }
                            CreateDecision::Existing => {
                                outcome.existing = true;
                                outcome.committed_at =
                                    Some(current.ok_or_else(conflict)?.created_at);
                            }
                            CreateDecision::Conflict => return Err(conflict()),
                        }
                        changes.push(Change::Delete(
                            semantic_transfer_key(g, query).map_err(err)?,
                        ));
                        outcome.start_sha256 = Some(proof.start_sha256);
                    }
                    SemanticAction::Start | SemanticAction::Ack(_) | SemanticAction::Verify(_) => {
                        let mut slot = selected_slot(slot)?;
                        slot.advance(action, cmd.intent_sha256, self.applied)
                            .map_err(|_| conflict())?;
                        entered_now = matches!(action, SemanticAction::Start);
                        outcome.start_sha256 =
                            Some(action.proof().map_or(cmd.intent_sha256, |p| p.start_sha256));
                        changes.push(write(SemanticCell::Transfer(slot))?);
                    }
                }
            }
            SemanticMutation::Publish { expected_epoch, .. } => {
                let version = selected.semantic_version(id, request.version)?;
                let current = selected.semantic_publication(id)?;
                if selected.exhausted {
                    return Err(PlanError::Denied);
                }
                let next = match plan_publish(
                    id,
                    request.version,
                    version.as_deref(),
                    current.as_ref(),
                    *expected_epoch,
                    request.subject(),
                    now,
                )
                .map_err(|_| conflict())?
                {
                    PublishDecision::Publish(next) => next,
                    PublishDecision::StaleEpoch => {
                        return Err(PlanError::Rejected(
                            SourceAuthorityRejection::StalePublicationEpoch,
                        ))
                    }
                    PublishDecision::Missing | PublishDecision::Invalid => return Err(conflict()),
                };
                outcome.publication_epoch = Some(next.epoch);
                outcome.committed_at = Some(next.published_at);
                changes.extend(
                    selected
                        .plan_row(current.as_ref(), Some(&next), revision)?
                        .ok_or_else(conflict)?,
                );
            }
        }
        if !intent.matches_outcome(&outcome) {
            return Err(err("semantic planner produced invalid receipt").into());
        }
        let receipt = SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            applied_revision: revision,
            absolute_deadline: cmd.absolute_deadline,
            outcome: SourceOutcome::Semantic(outcome),
        };
        Ok(Mutation {
            changes,
            receipt,
            entered_now,
        })
    }
}
