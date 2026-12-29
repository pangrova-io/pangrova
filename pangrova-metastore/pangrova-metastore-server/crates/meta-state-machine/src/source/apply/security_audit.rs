// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::security_audit::{primary_key, AuditCell, AuditIntent};

impl Transition<'_> {
    pub(super) fn security_audit(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &AuditIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if selected
            .coordinator_lease(
                intent.certificate_sha256,
                None,
                &cmd.route,
                cmd.observed_at,
                CoordinatorPurpose::NewQuery,
            )?
            .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let event = &intent.event;
        let key = primary_key(selected.generation, &event.header.id).map_err(err)?;
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let changes =
            if let Some((at, SourceCell::SecurityAudit(existing))) = selected.table_cell(key)? {
                let AuditCell::Event(row) = *existing else {
                    return Err(err("unexpected security event value").into());
                };
                if row != *event {
                    return Err(conflict());
                }
                let index = AuditCell::Order(row.header);
                let key = index.key(selected.generation).map_err(err)?;
                if selected.table_cell::<SourceCell>(key)?
                    != Some((at, SourceCell::SecurityAudit(Box::new(index))))
                {
                    return Err(err("security audit index missing or corrupt").into());
                }
                Vec::new()
            } else {
                selected
                    .plan_row(None, Some(event), revision)?
                    .ok_or_else(conflict)?
            };
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::SecurityAudit(event.digest().map_err(err)?),
            },
        })
    }
}
