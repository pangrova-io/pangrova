use super::*;

impl Transition<'_> {
    pub(super) fn revoke_insert_restrict(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &published::RevokeSourceIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        Ok({
            if i.owner.require_query(&cmd.operation_id).is_err()
                || !active_tenant_member(selected, &i.table.tenant, &i.actor_principal)?
            {
                return Err(PlanError::Denied);
            }
            let Some(ddl) = selected.ddl_owner(&i.owner, route, clock)? else {
                return Err(PlanError::Denied);
            };
            let Some(subject) = load_subject(selected, &cmd.operation_id)? else {
                return Err(PlanError::Denied);
            };
            let issuer = subject.current(route, clock)?;
            if issuer.require(route, &subject.subject).is_err()
                || subject.subject.principal != i.actor_principal
                || subject.subject.tenant != i.table.tenant
                || subject.subject.commitment().map_err(err)? != i.subject_attestation_sha256
                || subject.subject.statement_sha256
                    != i.statement_sha256(&cmd.operation_id).map_err(err)?
            {
                return Err(PlanError::Denied);
            }
            let Some(acl) = load_acl(selected, &i.table.tenant, &i.actor_principal)? else {
                return Err(PlanError::Denied);
            };
            let refs = acl.refs();
            let current_acl = acl.view(&refs);
            let Some(AclCell::RoleGrants(target)) =
                selected.acl(AclIdentity::RoleGrants(i.target_role.clone()))?
            else {
                return Err(PlanError::Denied);
            };
            let Some(AclCell::AuthorizationRevision(auth_revision)) =
                selected.acl(AclIdentity::AuthorizationRevision)?
            else {
                return Err(PlanError::Denied);
            };
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let mut children = Vec::new();
            let mut parents = Vec::new();
            if old.is_none() {
                let Ok(ids) =
                    current_acl.selected_revoke_insert(&i.actor_principal, &i.table, &target)
                else {
                    return Err(PlanError::Denied);
                };
                for id in &ids {
                    let Some(AclCell::GrantChildren(c)) =
                        selected.acl(AclIdentity::GrantChildren(*id))?
                    else {
                        return Err(PlanError::Denied);
                    };
                    children.push(c);
                }
                let parent_ids: BTreeSet<u64> = target
                    .grants
                    .iter()
                    .filter(|g| ids.binary_search(&g.id).is_ok())
                    .filter_map(|g| g.parent_grant_id)
                    .collect();
                for id in parent_ids {
                    let Some(AclCell::GrantChildren(c)) =
                        selected.acl(AclIdentity::GrantChildren(id))?
                    else {
                        return Err(PlanError::Denied);
                    };
                    parents.push(c);
                }
            }
            let current = CurrentSourceRevoke {
                ddl_owner: ddl.current(),
                route: route,
                effective_at: clock,
                activation_version: activation,
                subject: &subject.subject,
                current_issuer: issuer,
                acl: current_acl,
                authorization_revision: auth_revision,
                target_role: &target,
                selected_children: &children,
                selected_parent_children: &parents,
            };
            let Ok(plan) = publication::plan_revoke(cmd, &current, old, revision) else {
                return Err(PlanError::Denied);
            };
            let mut changes = Vec::new();
            for v in plan.acl_changes {
                changes.push(Change::Put(
                    v.identity().key(g).map_err(err)?,
                    v.encode(revision).map_err(err)?,
                ));
            }
            for id in plan.removed_grant_child_cells {
                changes.push(Change::Delete(
                    AclIdentity::GrantChildren(id).key(g).map_err(err)?,
                ));
            }
            Mutation {
                changes,
                receipt: plan.receipt,
                entered_now: false,
            }
        })
    }
    pub(super) fn attest_subject(
        &mut self,
        selected: &mut Selected<'_, '_>,
        subject: &SourceSubjectAttestation,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        Ok({
            let Some(admission) = selected.admission(&subject.query_operation_id)? else {
                return Err(PlanError::Denied);
            };
            if !selected.permits_file_subject(subject, route, clock)? {
                return Err(PlanError::Denied);
            }
            let Some((enrollment, enrollment_revision, root)) =
                selected.issuer(subject.issuer_certificate_sha256)?
            else {
                return Err(PlanError::Denied);
            };
            let current = CurrentSubjectIssuer {
                route: route,
                root_route: &root,
                enrollment: &enrollment,
                enrollment_revision,
                original_admission: admission.subject_evidence(subject).map_err(|_| PlanError::Denied)?,
                current_at: clock,
            };
            if current.require(route, subject).is_err() {
                return Err(PlanError::Denied);
            }
            let prior_subject = selected.subject(&subject.query_operation_id)?;
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let Ok((new, receipt)) = publication::plan_attest(
                cmd,
                &current,
                prior_subject.as_ref(),
                old,
                revision,
                activation,
            ) else {
                return Err(PlanError::Denied);
            };
            let mut changes = Vec::new();
            if let Some(v) = new {
                changes.push(Change::Put(
                    subject::source_subject_key(g, &v.query_operation_id).map_err(err)?,
                    v.encode(revision).map_err(err)?,
                ));
            }
            Mutation {
                changes,
                receipt,
                entered_now: false,
            }
        })
    }
    pub(super) fn sql_session(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &sql::SqlSessionIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let prev = selected.previous;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        let provider = self.provider;
        Ok({
            let Some((enrollment, enrollment_revision, root)) =
                selected.issuer(i.actor.issuer_certificate_sha256)?
            else {
                return Err(PlanError::Denied);
            };
            if !active_tenant_member(selected, &i.actor.owner.tenant, &i.actor.owner.principal)? {
                return Err(PlanError::Denied);
            }
            let issuer = CurrentSessionIssuer {
                root: &root,
                route: route,
                enrollment: &enrollment,
                enrollment_revision,
                certificate_sha256: i.actor.issuer_certificate_sha256,
                authenticated_owner: &i.actor.owner,
                effective_at: clock,
            };
            if issuer
                .require(
                    route,
                    &i.actor.owner,
                    &i.actor.issuer_certificate_sha256,
                    i.actor.enrollment_revision,
                )
                .is_err()
            {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let (session_id, open_index, selected_rev) = match &i.mutation {
                SqlSessionMutation::Open {
                    session_id,
                    open_key_sha256,
                    ..
                } => {
                    let current = selected.session(
                        sql::sql_open_index_key(g, &i.actor.owner, open_key_sha256).map_err(err)?,
                    )?;
                    let index = match current {
                        None => None,
                        Some(SqlSessionCell::OpenIndex(x)) => Some(x),
                        _ => return Err(err("original SQL index kind mismatch").into()),
                    };
                    (
                        index.as_ref().map(|x| x.session_id).unwrap_or(*session_id),
                        index,
                        0,
                    )
                }
                SqlSessionMutation::Set {
                    session_id,
                    expected_revision,
                    ..
                } => {
                    let rev = match old.map(|r| &r.outcome) {
                        Some(SourceOutcome::SqlSession { revision, .. }) => *revision,
                        _ => *expected_revision,
                    };
                    (*session_id, None, rev)
                }
                SqlSessionMutation::Close { session_id } => {
                    let Some(SqlSessionCell::Head(h)) =
                        selected.session(sql::sql_head_key(g, *session_id).map_err(err)?)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let rev = match old.map(|r| &r.outcome) {
                        Some(SourceOutcome::SqlSession { revision, .. }) => *revision,
                        _ => h.current_revision,
                    };
                    (*session_id, None, rev)
                }
            };
            let head = match selected.session(sql::sql_head_key(g, session_id).map_err(err)?)? {
                None => None,
                Some(SqlSessionCell::Head(h)) => Some(h),
                _ => return Err(err("original SQL head kind mismatch").into()),
            };
            let selected_revision = match selected
                .session(sql::sql_revision_key(g, session_id, selected_rev).map_err(err)?)?
            {
                None => None,
                Some(SqlSessionCell::Revision(r)) => Some(r),
                _ => return Err(err("original SQL revision kind mismatch").into()),
            };
            let Some(SqlSessionCell::TenantRoster(roster)) = selected
                .session(sql::sql_tenant_roster_key(g, &i.actor.owner.tenant).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            if roster.require_tenant(&i.actor.owner.tenant).is_err() {
                return Err(PlanError::Denied);
            }
            // A new quota mutation verifies every original roster member against its
            // selected raw session head before counting compact principal commitments.
            // Exact historical receipt replay never acquires a new active quota.
            if old.is_none()
                && matches!(
                    &i.mutation,
                    SqlSessionMutation::Open { .. } | SqlSessionMutation::Close { .. }
                )
            {
                for member in &roster.active {
                    let Some(SqlSessionCell::Head(member_head)) =
                        selected.session(sql::sql_head_key(g, member.session_id).map_err(err)?)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    if member_head.owner.tenant != i.actor.owner.tenant
                        || member.require_head(&member_head).is_err()
                    {
                        return Err(PlanError::Denied);
                    }
                }
            }
            // A new SET requires the actual same admitted query journal, not only
            // the current authenticated session and its provisional frozen admission.
            // Exact known receipt replay remains independent of new execution authority.
            let assignment = if old.is_none() {
                if let SqlSessionMutation::Set {
                    execution_owner,
                    assignment_operation_id,
                    ..
                } = &i.mutation
                {
                    use meta_protocol::{
                        journal::acceptance as journal, journal::provider as journal_provider,
                    };
                    let Some(owned) = selected.ddl_owner(execution_owner, route, clock)? else {
                        return Err(PlanError::Denied);
                    };
                    let Some(raw) = selected
                        .get(meta_protocol::execution::owner::budget_key(g).map_err(err)?)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let (budget_rev, budget) =
                        meta_protocol::execution::owner::ExecutionOwnerBudget::decode(&raw)
                            .map_err(err)?;
                    prior(budget_rev, prev)?;
                    let Some(raw) = selected
                        .get(journal_provider::query_journal_provider_key(g).map_err(err)?)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let (policy_rev, journal_policy) =
                        journal_provider::QueryJournalProviderAuthority::decode(&raw)
                            .map_err(err)?;
                    prior(policy_rev, prev)?;
                    if journal_policy.policy.maximum_event_bytes != budget.max_journal_event_bytes
                        || journal_policy.verify_selected(provider).is_err()
                    {
                        return Err(PlanError::Denied);
                    }
                    let Some(raw) = selected.get(
                        journal::query_acceptance_key(g, &execution_owner.execution_id)
                            .map_err(err)?,
                    )?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let (record_rev, record) =
                        journal::QueryJournalRecord::decode(&raw, budget.max_journal_event_bytes)
                            .map_err(err)?;
                    prior(record_rev, prev)?;
                    let Some(accepted) = record.active_accepted() else {
                        return Err(PlanError::Denied);
                    };
                    if record.query_id() != execution_owner.execution_id
                        || accepted.subject != i.actor.owner
                    {
                        return Err(PlanError::Denied);
                    }
                    let Some(raw) = selected.get_family(
                        Family::Auxiliary,
                        journal::query_idempotency_key(
                            g,
                            &accepted.subject.principal,
                            accepted.idempotency_key_sha256,
                        )
                        .map_err(err)?,
                    )?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let (index_rev, index) =
                        journal::QueryJournalIdempotency::decode(&raw).map_err(err)?;
                    prior(index_rev, prev)?;
                    if index_rev != record_rev {
                        return Err(PlanError::Denied);
                    }
                    let Some((admission_rev, admission)) =
                        selected.admission_record(assignment_operation_id)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    prior(admission_rev, prev)?;
                    Some((
                        record,
                        index,
                        admission,
                        owned,
                        budget.max_journal_event_bytes,
                    ))
                } else {
                    None
                }
            } else {
                None
            };
            let accepted_assignment = match assignment.as_ref() {
                None => None,
                Some((record, index, admission, owned, max)) => {
                    let Some(accepted) = record.active_accepted() else {
                        return Err(PlanError::Denied);
                    };
                    Some(
                        meta_protocol::journal::acceptance::CurrentAcceptedSessionAssignment {
                            accepted,
                            index,
                            admission,
                            current_owner: owned.current(),
                            max_event_bytes: *max,
                        },
                    )
                }
            };
            let current = CurrentSqlMutation {
                issuer,
                activation_version: activation,
                head: head.as_ref(),
                selected_revision: selected_revision.as_ref(),
                open_index: open_index.as_ref(),
                tenant_roster: &roster,
                accepted_assignment: accepted_assignment.as_ref(),
            };
            let plan = match publication::plan_sql_session(cmd, &current, old, revision) {
                Ok(plan) => plan,
                Err(sql::SqlSessionPlanError::ActiveQuota) if !selected.exhausted => {
                    return Err(PlanError::Rejected(
                        SourceAuthorityRejection::SqlSessionActiveQuota,
                    ));
                }
                Err(_) => return Err(PlanError::Denied),
            };
            // New revision/open index must be absent prior, not merely omitted from
            // selected inputs. Compare exact original cell currently present/absent.
            for cell in &plan.session_changes {
                let k = cell.key(g).map_err(err)?;
                let raw = selected.get(k)?;
                if matches!(
                    cell,
                    SqlSessionCell::Revision(_) | SqlSessionCell::OpenIndex(_)
                ) && raw.is_some()
                {
                    return Err(PlanError::Denied);
                }
            }
            Mutation {
                changes: session_rows(g, revision, plan.session_changes)?,
                receipt: plan.receipt,
                entered_now: false,
            }
        })
    }
    pub(super) fn freeze_query(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::source::query::FreezeQueryIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        Ok({
            let Some((enrollment, enrollment_revision, root)) =
                selected.issuer(i.actor.issuer_certificate_sha256)?
            else {
                return Err(PlanError::Denied);
            };
            if !active_tenant_member(selected, &i.actor.owner.tenant, &i.actor.owner.principal)? {
                return Err(PlanError::Denied);
            }
            let issuer = CurrentSessionIssuer {
                root: &root,
                route: route,
                enrollment: &enrollment,
                enrollment_revision,
                certificate_sha256: i.actor.issuer_certificate_sha256,
                authenticated_owner: &i.actor.owner,
                effective_at: clock,
            };
            if issuer
                .require(
                    route,
                    &i.actor.owner,
                    &i.actor.issuer_certificate_sha256,
                    i.actor.enrollment_revision,
                )
                .is_err()
            {
                return Err(PlanError::Denied);
            }
            use meta_protocol::source::query::QueryOrigin;
            let session = match i.origin {
                QueryOrigin::ScheduledCdc(run) => {
                    if selected
                        .scheduled_cdc_until(run, &i.actor.owner, None, clock)?
                        .is_none()
                    {
                        return Err(PlanError::Denied);
                    }
                    None
                }
                QueryOrigin::ScheduledRun(run) => {
                    if selected
                        .scheduled_run_until(run, &i.actor.owner, None, clock)?
                        .is_none()
                    {
                        return Err(PlanError::Denied);
                    }
                    None
                }
                QueryOrigin::ScheduledMaterialization(run) => {
                    if selected
                        .scheduled_materialization_until(run, &i.actor.owner, None, clock)?
                        .is_none()
                    {
                        return Err(PlanError::Denied);
                    }
                    None
                }
                QueryOrigin::Ordinary | QueryOrigin::ScheduledQuality { .. } => None,
                QueryOrigin::Session { id, revision } => {
                    let Some(SqlSessionCell::Head(head)) =
                        selected.session(sql::sql_head_key(g, id).map_err(err)?)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    let Some(SqlSessionCell::Revision(cell)) =
                        selected.session(sql::sql_revision_key(g, id, revision).map_err(err)?)?
                    else {
                        return Err(PlanError::Denied);
                    };
                    Some((head, cell))
                }
            };
            let existing_admission = selected.admission(&i.query_operation_id)?;
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let current = CurrentQueryFreeze {
                issuer,
                activation_version: activation,
                session: session.as_ref().map(|(head, cell)| (head, cell)),
                existing_admission: existing_admission.as_ref(),
            };
            let Ok((new, receipt)) = publication::plan_freeze_query(cmd, &current, old, revision)
            else {
                return Err(PlanError::Denied);
            };
            let mut changes = Vec::new();
            if let Some(v) = new {
                changes.push(Change::Put(
                    meta_protocol::source::query::admission_key(g, &v.query_operation_id)
                        .map_err(err)?,
                    v.encode(revision).map_err(err)?,
                ));
            }
            Mutation {
                changes,
                receipt,
                entered_now: false,
            }
        })
    }
}
