//! Native catalog and managed format bindings under the selected authority.
use super::*;
use meta_protocol::managed::iceberg::ManagedIcebergCatalogAction;

impl Transition<'_> {
    pub(super) fn managed_iceberg_catalog(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::managed::iceberg::ManagedIcebergCatalogIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let clock = self.cmd.observed_at;
        Ok({
            if !super::refresh::public_mutation(&i.action)
                || iceberg::authorize(selected, i, route, clock, self.provider)?.is_none()
            {
                return Err(PlanError::Denied);
            }
            // The signed CREATE reads the SQL freeze receipt during authorization.
            // Its budget comparison belongs to the common gate or writer, including on replay.
            Self::transfer_receipt_budget(selected)?;
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            if let Some(old_receipt) = old {
                let SourceOutcome::ManagedIcebergCatalog(outcome) = &old_receipt.outcome else {
                    return Err(err("managed Iceberg replay changed receipt outcome kind").into());
                };
                if !i.matches_outcome(outcome) {
                    return Err(PlanError::Denied);
                }
                Mutation {
                    changes: Vec::new(),
                    receipt: old_receipt.clone(),
                    entered_now: false,
                }
            } else {
                // Replaying an accepted receipt cannot move the head a second time.
                // Only a new publication must still own its exact execution and roster.
                if let ManagedIcebergCatalogAction::CommitTable {
                    permit: Some(evidence),
                    ..
                } = &i.action
                {
                    let query = evidence.selection(i).map_err(|_| PlanError::Denied)?;
                    let cdc = selected
                        .admission(evidence.owner.execution_id.as_bytes())?
                        .is_some_and(|a| {
                            matches!(
                                a.origin,
                                meta_protocol::source::query::QueryOrigin::ScheduledCdc(_)
                            )
                        });
                    if cdc != evidence.stream.is_some() {
                        return Err(PlanError::Denied);
                    }
                    if !selected.permits_quality_commit(
                        route,
                        &query,
                        evidence.rule_revision,
                        evidence.proof.as_ref(),
                        clock,
                        self.provider,
                    )? {
                        return Err(PlanError::Denied);
                    }
                    Self::transfer_receipt_budget(selected)?;
                }
                match iceberg::plan_original(selected, i, cmd, self.applied, self.provider)? {
                    iceberg::PlanDecision::Conflict => {
                        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
                    }
                    iceberg::PlanDecision::Applied {
                        mut changes,
                        outcome,
                    } => {
                        let receipt = SourceAuthorityReceipt {
                            operation_id: cmd.operation_id.clone(),
                            intent_sha256: cmd.intent_sha256,
                            applied_revision: revision,
                            absolute_deadline: cmd.absolute_deadline,
                            outcome: SourceOutcome::ManagedIcebergCatalog(outcome),
                        };
                        if let ManagedIcebergCatalogAction::CommitTable {
                            permit: Some(permit),
                            ..
                        } = &i.action
                        {
                            let Some(plan) = journal::write::plan_commit(
                                selected,
                                &permit.owner.execution_id,
                                cmd,
                                &receipt,
                                self.applied,
                            )?
                            else {
                                return Err(PlanError::Denied);
                            };
                            if let Some(commit) = &permit.stream {
                                changes.extend(super::stream_commit::plan(
                                    selected, cmd, i, permit, commit, revision,
                                )?);
                            }
                            changes.extend(super::refresh::publish(
                                selected,
                                cmd,
                                permit,
                                &receipt,
                                &plan,
                                self.applied,
                                self.provider,
                            )?);
                            // No work is synthesized by recovery, SELECT or an invalid commit.
                            // This index is written atomically with the original journal link.
                            changes.extend(super::index_rebuild::discover(selected, i, revision)?);
                            self.write_commit = Some(plan);
                        }
                        Mutation {
                            changes,
                            receipt,
                            entered_now: false,
                        }
                    }
                }
            }
        })
    }
}
