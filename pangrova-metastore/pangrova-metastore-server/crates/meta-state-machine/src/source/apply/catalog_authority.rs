use super::*;

impl Transition<'_> {
    pub(super) fn file_space(
        &mut self,
        selected: &mut Selected<'_, '_>,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let clock = self.cmd.observed_at;
        Ok({
            if !file::require_authority(selected, route, clock, &cmd.intent)? {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let (changes, receipt) = if let Some(existing) = old {
                if existing.operation_id != cmd.operation_id
                    || existing.intent_sha256 != cmd.intent_sha256
                    || existing.absolute_deadline != cmd.absolute_deadline
                    || cmd.intent.require_outcome(&existing.outcome).is_err()
                {
                    return Err(PlanError::Denied);
                }
                (Vec::new(), existing.clone())
            } else {
                let planned =
                    match file::plan_new(selected, g, &cmd.operation_id, clock, &cmd.intent)? {
                        Ok(v) => v,
                        Err(reason) => {
                            return Err(PlanError::Rejected(reason));
                        }
                    };
                let file::FileRegistryPlan {
                    cells,
                    deletes,
                    outcome,
                } = planned;
                let mut changes = source_rows(g, revision, cells)?;
                for key in deletes {
                    changes.push(Change::Delete(key));
                }
                for change in &changes {
                    if let Change::Put(key, _) = change {
                        if !selected.raw.contains_key(&(Family::State, key.clone()))
                            && selected.get(key.clone())?.is_some()
                        {
                            return Err(PlanError::Denied);
                        }
                    }
                }
                let receipt = SourceAuthorityReceipt {
                    operation_id: cmd.operation_id.clone(),
                    intent_sha256: cmd.intent_sha256,
                    applied_revision: revision,
                    absolute_deadline: cmd.absolute_deadline,
                    outcome,
                };
                receipt.encode(64 * 1024).map_err(err)?;
                (changes, receipt)
            };
            Mutation {
                changes,
                receipt,
                entered_now: false,
            }
        })
    }
    pub(super) fn managed_iceberg_catalog(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::managed_iceberg_catalog::ManagedIcebergCatalogIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let clock = self.cmd.observed_at;
        Ok({
            if !iceberg::authorize(selected, i, route, clock)? {
                return Err(PlanError::Denied);
            }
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
                match iceberg::plan(selected, i, revision)? {
                    iceberg::PlanDecision::Conflict => {
                        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
                    }
                    iceberg::PlanDecision::Applied { changes, outcome } => {
                        let receipt = SourceAuthorityReceipt {
                            operation_id: cmd.operation_id.clone(),
                            intent_sha256: cmd.intent_sha256,
                            applied_revision: revision,
                            absolute_deadline: cmd.absolute_deadline,
                            outcome: SourceOutcome::ManagedIcebergCatalog(outcome),
                        };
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
    pub(super) fn managed_format(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::managed_format_model::ManagedFormatIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let applied = self.applied;
        let g = selected.generation;
        let clock = self.cmd.observed_at;
        Ok({
            let Some(facts) = format::select(selected, i, route, clock)? else {
                return Err(PlanError::Denied);
            };
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let Some((next_domain, reserve, mutation)) =
                format::plan(facts, i, cmd, old, applied, g, self.format_domain)?
            else {
                return Err(PlanError::Denied);
            };
            self.format_domain = next_domain;
            self.native_reserve = Some(reserve);
            mutation
        })
    }
    pub(super) fn catalog(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &catalog::CatalogMutationIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let applied = self.applied;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        let config = self.config;
        let scope_policy = self.scope_policy;
        Ok({
            let custody_only = matches!(i.action, CatalogMutation::Ack { .. });
            if i.owner.require_query(&i.query_operation_id).is_err() {
                return Err(PlanError::Denied);
            }
            let ddl = if custody_only {
                None
            } else {
                let Some(v) = selected.ddl_owner(&i.owner, route, clock)? else {
                    return Err(PlanError::Denied);
                };
                Some(v)
            };

            let Some(subject) = selected.subject(&i.query_operation_id)? else {
                return Err(PlanError::Denied);
            };
            let live_subject = if custody_only {
                None
            } else {
                let Some(v) = load_subject(selected, &i.query_operation_id)? else {
                    return Err(PlanError::Denied);
                };
                Some(v)
            };
            let issuer = live_subject
                .as_ref()
                .map(|v| v.current(route, clock))
                .transpose()?;
            let Some(draft) = i.action.draft() else {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Unsupported));
            };
            if scope_policy
                .catalog_config_provider
                .require_draft(draft)
                .is_err()
            {
                return Err(PlanError::Denied);
            }
            let candidate = &draft.projection;
            let acl = if custody_only {
                None
            } else {
                let Some(v) = load_acl(selected, &i.tenant, &i.actor_principal)? else {
                    return Err(PlanError::Denied);
                };
                Some(v)
            };
            let refs = acl.as_ref().map(|a| a.refs()).unwrap_or_default();
            let current_acl = acl.as_ref().map(|a| a.view(&refs));
            let provider_actor = if let Some(expected) = i.action.actor() {
                if !selected.catalog_config_actor(expected, route)? {
                    return Err(PlanError::Denied);
                }
                Some(expected)
            } else {
                None
            };
            let current = match selected
                .catalog(catalog::catalog_current_key(g, &candidate.name).map_err(err)?)?
            {
                None => None,
                Some(CatalogCell::Current(v)) => Some(v),
                _ => return Err(err("catalog current key kind mismatch").into()),
            };
            let key = catalog::catalog_config_transfer_key(g, &candidate.name).map_err(err)?;
            let transfer = match selected.catalog(key.clone())? {
                None => None,
                Some(CatalogCell::ConfigTransfer(v)) => Some(v),
                _ => return Err(err("catalog pending key kind mismatch").into()),
            };
            let absent = selected
                .catalog(
                    catalog::catalog_revision_key(
                        g,
                        &candidate.name,
                        &candidate.incarnation,
                        candidate.revision,
                    )
                    .map_err(err)?,
                )?
                .is_none();
            let proof = CurrentCatalogProof {
                route: route,
                observed_at: clock,
                ddl_owner: ddl.as_ref().map(OwnedDdl::current),
                acl: current_acl,
                subject: &subject,
                issuer,
                current: current.as_ref(),
                transfer: transfer.as_ref(),
                candidate_revision_absent: absent,
                provider_policy: &scope_policy.catalog_config_provider,
                provider_acceptance_sha256: config.acceptance_sha256(scope_policy).map_err(err)?,
                provider_actor,
            };
            if i.require_subject(&proof, route).is_err() {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let Ok((cells, delete, entered_now, receipt)) =
                publication::plan_catalog(cmd, &proof, old, applied, activation)
            else {
                return Err(PlanError::Denied);
            };
            if old.is_none() {
                for cell in &cells {
                    if let CatalogCell::Current(descriptor) = cell {
                        if self
                            .catalog_watch
                            .replace((
                                descriptor.name.clone(),
                                descriptor.incarnation.clone(),
                                descriptor.revision,
                                descriptor.commitment().map_err(err)?,
                            ))
                            .is_some()
                        {
                            return Err(err(
                                "one catalog save changed multiple current descriptors",
                            )
                            .into());
                        }
                    }
                }
            }
            let mut changes = catalog_rows(g, revision, cells)?;
            if delete {
                changes.push(Change::Delete(key));
            }
            Mutation {
                changes,
                receipt,
                entered_now,
            }
        })
    }
}
