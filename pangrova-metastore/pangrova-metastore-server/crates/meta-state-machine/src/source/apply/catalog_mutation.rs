//! Catalog configuration change and transfer custody.
use super::*;

impl Transition<'_> {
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
            let (name, incarnation, target_revision) = i.action.target();
            let dropping = matches!(i.action, CatalogMutation::Drop { .. });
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
            let current =
                match selected.catalog(catalog::catalog_current_key(g, name).map_err(err)?)? {
                    None => None,
                    Some(CatalogCell::Current(v)) => Some(v),
                    _ => return Err(err("catalog current key kind mismatch").into()),
                };
            let key = catalog::catalog_config_transfer_key(g, name).map_err(err)?;
            let transfer = match selected.catalog(key.clone())? {
                None => None,
                Some(CatalogCell::ConfigTransfer(v)) => Some(v),
                _ => return Err(err("catalog pending key kind mismatch").into()),
            };
            let original = selected.catalog(
                catalog::catalog_revision_key(g, name, incarnation, target_revision)
                    .map_err(err)?,
            )?;
            let absent = original.is_none();
            let private_first = if i.action.draft().is_some_and(|d| d.projection.deployment_use == catalog::DeploymentUse::PrivateRetainedMetadata) {
                let policy = selected.acl(AclIdentity::PrivatePaimonCatalog(i.tenant.clone(), name.to_owned(), incarnation.to_owned()))?;
                let auth = selected.acl(AclIdentity::AuthorizationRevision)?;
                match (policy, auth) {
                    (Some(AclCell::PrivatePaimonCatalog(p)), Some(AclCell::AuthorizationRevision(rev))) => Some((p, rev)),
                    _ => return Err(PlanError::Denied),
                }
            } else { None };
            let proof = CurrentCatalogProof {
                private_first: private_first.as_ref().map(|(p,r)| (p.as_ref(),*r)),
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
            if dropping && old.is_none() {
                let Some(CatalogCell::Revision(retained)) = original else {
                    return Err(err("missing retained catalog revision").into());
                };
                if Some(&retained) != current.as_ref() {
                    return Err(err("retained catalog differs from removed binding").into());
                }
                // Invalidate the precise prior binding. A watch reader with no
                // current descriptor must resynchronize its authorized baseline.
                self.catalog_watch = Some((
                    name.to_owned(),
                    incarnation.to_owned(),
                    target_revision,
                    retained.commitment().map_err(err)?,
                ));
                changes.push(Change::Delete(
                    catalog::catalog_current_key(g, name).map_err(err)?,
                ));
            }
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
