// SPDX-License-Identifier: Apache-2.0
//! One selected before image and one charged atomic write for custody or publication.
use super::*;
use meta_protocol::source::quality::{
    QualityEvent, QualityResultAction, QualityResultIntent, QualityResultOutcome,
};

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

impl Transition<'_> {
    pub(super) fn quality_result(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &QualityResultIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if crate::source::quality::authorize_result(
            selected,
            intent,
            &cmd.route,
            cmd.observed_at,
            self.scope_policy,
            self.provider,
        )?
        .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let (changes, outcome) = plan(selected, intent, cmd, self.applied)?;
        let receipt = SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            applied_revision: self.applied.index,
            absolute_deadline: cmd.absolute_deadline,
            outcome: SourceOutcome::QualityResult(outcome),
        };
        Ok(Mutation {
            changes,
            receipt,
            entered_now: matches!(intent.action, QualityResultAction::Start),
        })
    }
}

fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &QualityResultIntent,
    cmd: &SourceAuthorityCommand,
    applied: PersistedLogId,
) -> Result<(Vec<Change>, QualityResultOutcome), PlanError> {
    let before = selected.quality_event(&intent.request)?;
    if selected.exhausted {
        return Err(PlanError::Unavailable);
    }
    let event = match (&intent.action, before.as_deref()) {
        (QualityResultAction::Reserve, None) => QualityEvent::reserve(intent, applied)
            .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?,
        (QualityResultAction::Reserve, Some(_)) | (_, None) => return Err(conflict()),
        (_, Some(existing)) => existing
            .advance(
                intent,
                cmd.intent_sha256,
                cmd.absolute_deadline,
                cmd.observed_at,
                applied,
            )
            .map_err(|_| conflict())?,
    };
    let changes = selected
        .plan_row(before.as_deref(), Some(&event), applied.index)?
        .ok_or_else(conflict)?;
    let outcome = QualityResultOutcome {
        action: intent.number(),
        event_sha256: event.event_sha256,
        content_sha256: event.draft.target.content_sha256,
        start_sha256: match &intent.action {
            QualityResultAction::Start => Some(cmd.intent_sha256),
            action => action.proof().map(|proof| proof.start_sha256),
        },
        committed_at: event.committed.map(|(_, at)| at),
    };
    if !intent.matches_outcome(&outcome) {
        return Err(err("quality result planner produced invalid receipt").into());
    }
    Ok((changes, outcome))
}
