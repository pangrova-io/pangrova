// SPDX-License-Identifier: Apache-2.0
//! A single source transition owns the indexes, cursor fence and retained identity.
use super::*;
use meta_protocol::source::quality::*;

impl Transition<'_> {
    pub(super) fn quality_audit(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &QualityAuditIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, observation)) = selected.quality_audit(
            &cmd.route,
            &cmd.transport_actor,
            intent,
            cmd.observed_at,
            self.provider,
        )?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        Ok(Mutation {
            changes: Vec::new(),
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::QualityAudit(observation),
            },
        })
    }

    pub(super) fn quality_mutation(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &QualityIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, binding)) = crate::source::quality::authorize(
            selected,
            intent,
            &cmd.route,
            cmd.observed_at,
            self.provider,
        )?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let (changes, outcome) = plan(selected, intent, &binding, revision, cmd.observed_at)?;
        let receipt = SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            applied_revision: revision,
            absolute_deadline: cmd.absolute_deadline,
            outcome: SourceOutcome::Quality(outcome),
        };
        Ok(Mutation {
            changes,
            receipt,
            entered_now: false,
        })
    }
}

fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &QualityIntent,
    binding: &crate::source::quality::VerifiedTableRoot,
    revision: u64,
    now: meta_protocol::command::InstantValue,
) -> Result<(Vec<Change>, QualityOutcome), PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let t = &intent.target;
    let g = selected.generation;
    let head = selected.quality_revision(t)?;
    if selected.exhausted || head >= revision || revision > i64::MAX as u64 {
        return Err(PlanError::Unavailable);
    }
    let put = |cell: QualityCell| -> Result<Change, PlanError> {
        Ok(Change::Put(
            cell.key(g).map_err(err)?,
            cell.encode(revision).map_err(err)?,
        ))
    };
    let (rule_id, mut changes) = match &intent.mutation {
        QualityMutation::Create(definition) => {
            // Native Lance counts/samples cannot yet be signed as a scheduled Iceberg read.
            if (binding.lance.is_some() || binding.paimon.is_some()) && definition.schedule.is_some() {
                return Err(PlanError::Denied);
            }
            let owner = QualityOwner {
                lance: binding.lance.clone(),
                paimon: binding.paimon.as_ref().map(|p| Box::new(p.declaration.identity())),
                rule_id: revision,
                tenant: t.tenant.clone(),
                catalog: t.catalog.clone(),
                catalog_incarnation: t.catalog_incarnation.clone(),
                catalog_revision: binding.catalog_revision,
                table_uuid: t.table_uuid,
                root_sha256: binding.root_sha256,
            };
            let rule = QualityRule {
                owner,
                principal: intent.principal.clone(),
                definition: definition.clone(),
                created_at: now,
            };
            if selected
                .get(quality_retired_key(g, revision).map_err(err)?)?
                .is_some()
            {
                return Err(conflict());
            }
            let changes = selected
                .plan_row(None, Some(&rule), revision)?
                .ok_or_else(conflict)?;
            (revision, changes)
        }
        QualityMutation::Drop { name, rule_id } => {
            let rule = selected.quality_rule(*rule_id)?.ok_or_else(conflict)?;
            if head < *rule_id
                || !rule.owner.matches(t)
                || rule.owner.root_sha256 != binding.root_sha256
                || rule.owner.catalog_revision > binding.catalog_revision
                || rule.principal != intent.principal
                || rule.definition.name != *name
            {
                return Err(conflict());
            }
            let mut changes = selected
                .plan_row(Some(rule.as_ref()), None, revision)?
                .ok_or_else(conflict)?;
            changes.push(put(QualityCell::Retired(rule.owner))?);
            (*rule_id, changes)
        }
    };
    if selected.exhausted {
        return Err(PlanError::Unavailable);
    }
    changes.push(put(QualityCell::Table(QualityTableRevision {
        tenant: t.tenant.clone(),
        table_uuid: t.table_uuid,
        rule_id,
    }))?);
    Ok((
        changes,
        QualityOutcome {
            action: intent.number(),
            rule_id,
            committed_at: now,
        },
    ))
}

#[cfg(test)]
mod tests;
