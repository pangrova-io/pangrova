// SPDX-License-Identifier: Apache-2.0
//! Only the final authenticated page takes the shared native name. A losing
//! registration or a stale retirement can never partially alter the binding.
use super::*;
use meta_protocol::source::external::{Header, Intent};

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

impl Transition<'_> {
    pub(super) fn external_registration(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if crate::source::external::authorize(
            selected,
            intent,
            &cmd.route,
            cmd.observed_at,
            self.provider,
        )?
        .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let changes = plan(selected, intent, revision)?;
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::External(intent.outcome().map_err(err)?),
            },
        })
    }
}

fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let before = crate::source::external::header(selected, &intent.original.id)?.map(|(_, v)| v);
    if selected.exhausted {
        return Err(PlanError::Unavailable);
    }
    let after = Header::advance(before.as_ref(), intent).map_err(|_| conflict())?;
    if intent.page.is_some() {
        let key = intent
            .original
            .target
            .binding(selected.generation)
            .map_err(err)?;
        if selected.table_cell::<SourceCell>(key)?.is_some() {
            return Err(conflict());
        }
    }
    let mut changes = selected
        .plan_row(before.as_ref(), Some(&after), revision)?
        .ok_or_else(conflict)?;
    if let Some(page) = &intent.page {
        changes.extend(
            selected
                .plan_row(None, Some(page), revision)?
                .ok_or_else(conflict)?,
        );
    }
    if selected.exhausted {
        return Err(PlanError::Unavailable);
    }
    Ok(changes)
}

#[cfg(test)]
mod tests;
