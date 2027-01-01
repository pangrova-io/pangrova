use super::*;

impl Transition<'_> {
    pub(super) fn task(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::source::task::SourceTaskIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        let provider = self.provider;
        Ok({
            use meta_protocol::source::task::{
                CurrentSourceTask, CurrentTaskCommand, CurrentTaskRegistration, SourceTaskAction,
                TaskFrameRole,
            };
            let p = &i.plan;
            let Ok(lance) = p.source.lance() else {
                return Err(PlanError::Denied);
            };
            let Some(acl) = load_acl(selected, &lance.table.tenant, &p.principal)? else {
                return Err(PlanError::Denied);
            };
            let refs = acl.refs();
            let current_acl = acl.view(&refs);
            if current_acl
                .require_insert(&p.principal, &lance.table)
                .is_err()
                || !selected.lance_scope(&current_acl, &lance.table, &p.principal, &["INSERT"])?
            {
                return Err(PlanError::Denied);
            }
            if !selected.coordinator_owner(
                p.coordinator_certificate_sha256,
                p.coordinator_enrollment_revision,
                &p.owner,
                &p.owner_incarnation,
                route,
                clock,
            )? {
                return Err(PlanError::Denied);
            }
            let Some((execution_route, _)) = selected.active_route(&p.execution_scope)? else {
                return Err(PlanError::Denied);
            };
            let Some(anchor) = selected.original_execution_anchor(
                &p.execution,
                &p.owner,
                &p.owner_incarnation,
                p.fence,
            )?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Head(head)) =
                selected.source(published::source_head_key(g, lance).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            if !selected.original_retained_task(p,&head,clock)? { return Err(PlanError::Denied); }
            if matches!(p.source, meta_protocol::source::task::OriginalTaskSource::LanceGenesis(_))
                && selected.original_lance_genesis(&head)?.is_none() { return Err(PlanError::Denied); }
            let Some(CatalogCell::Current(catalog)) = selected
                .catalog(catalog::catalog_current_key(g, &lance.table.catalog).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(admission) = selected.admission(p.execution.as_bytes())? else {
                return Err(PlanError::Denied);
            };
            // Foreground issuer selected from the original authenticated request;
            // bare Coordinator process role is insufficient for source admission.
            let Some(subject) = load_task_subject(selected, &p.authority)? else {
                return Err(PlanError::Denied);
            };
            let issuer = subject.current(route, clock)?;
            if issuer.require(route, &subject.subject).is_err()
                || subject.subject.tenant != lance.table.tenant
                || subject.subject.principal != p.principal
            {
                return Err(PlanError::Denied);
            }
            if (head.version==0 || selected.positive_sql_blob(&head,clock)?)
                && subject.subject.statement_sha256!=p.commitment().map_err(err)? {return Err(PlanError::Denied);}
            if !matches!(i.action, SourceTaskAction::Finish { .. } | SourceTaskAction::FinishOriginal {..}) {
                stage_import::require_parent(
                    selected, route, clock, &p.execution, lance, &p.principal, p.base_version,
                )?;
            }
            if let SourceTaskAction::Register { task: registered } = &i.action {
                let stable = lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
                let Some(qualification) = selected.qualification(stable, provider)? else {
                    return Err(PlanError::Denied);
                };
                let Some(worker) =
                    selected.stage_worker(&registered.worker, stable, route, clock, provider)?
                else {
                    return Err(PlanError::Denied);
                };
                let existing_plan = match selected
                    .source(published::original_task_plan_key(g, &p.execution).map_err(err)?)?
                {
                    None => None,
                    Some(SourceCell::TaskPlan(v)) => Some(v),
                    _ => return Err(err("source original task plan wrong kind").into()),
                };
                let existing_task = match selected.source(
                    published::original_task_key(g, &p.execution, &registered.task_id)
                        .map_err(err)?,
                )? {
                    None => None,
                    Some(SourceCell::Task(v)) => Some(v),
                    _ => return Err(err("original source issued task wrong kind").into()),
                };
                let existing_partition = match selected.source(
                    published::original_task_partition_key(
                        g,
                        &p.execution,
                        registered.stage,
                        registered.partition,
                    )
                    .map_err(err)?,
                )? {
                    None => None,
                    Some(SourceCell::TaskPartition(v)) => Some(v),
                    _ => return Err(err("original source task partition wrong kind").into()),
                };
                let logical_role = TaskFrameRole::Logical;
                let logical_frame = match selected.source(
                    published::original_task_frame_key(g, &p.execution, &logical_role)
                        .map_err(err)?,
                )? {
                    None => None,
                    Some(SourceCell::TaskFrame(v)) => Some(v),
                    _ => return Err(err("original task immutable frame wrong kind").into()),
                };
                let request_role = TaskFrameRole::Request {
                    stage: registered.stage,
                    partition: registered.partition,
                    task: registered.task_id.clone(),
                };
                let request_frame = match selected.source(
                    published::original_task_frame_key(g, &p.execution, &request_role)
                        .map_err(err)?,
                )? {
                    None => None,
                    Some(SourceCell::TaskFrame(v)) => Some(v),
                    _ => return Err(err("original task immutable frame wrong kind").into()),
                };
                let journal = match selected
                    .source(published::original_journal_key(g, &p.execution).map_err(err)?)?
                {
                    None => None,
                    Some(SourceCell::Journal(v)) => Some(v),
                    _ => return Err(err("source original elected journal wrong kind").into()),
                };
                let current = CurrentSourceTask {
                    head: &head,
                    route: route,
                    execution_route: &execution_route,
                    acl: current_acl,
                    catalog: &catalog,
                    anchor: &anchor,
                    admission: &admission,
                    current_at: clock,
                    coordinator_certificate_sha256: p.coordinator_certificate_sha256,
                    coordinator_enrollment_revision: p.coordinator_enrollment_revision,
                };
                let facts = CurrentTaskRegistration {
                    current: &current,
                    worker: worker.current(route, clock),
                    signed_source: &qualification,
                    selected_plan: existing_plan.as_ref(),
                    selected_task: existing_task.as_ref(),
                    selected_partition: existing_partition.as_ref(),
                    logical_frame: logical_frame.as_ref(),
                    request_frame: request_frame.as_ref(),
                    journal: journal.as_ref(),
                };
                let replay = self.admit(selected)?;
                let old = replay.as_ref();
                let Ok((plan, receipt)) =
                    publication::plan_task_registration(cmd, &facts, old, revision, activation)
                else {
                    return Err(PlanError::Denied);
                };
                Mutation {
                    changes: source_rows(g, revision, plan.cells)?,
                    receipt,
                    entered_now: plan.entered_now,
                }
            } else {
                let plan = match selected
                    .source(published::original_task_plan_key(g, &p.execution).map_err(err)?)?
                {
                    None => None,
                    Some(SourceCell::TaskPlan(plan)) => Some(plan),
                    _ => return Err(err("source original task plan wrong kind").into()),
                };
                let journal = match selected
                    .source(published::original_journal_key(g, &p.execution).map_err(err)?)?
                {
                    None => None,
                    Some(SourceCell::Journal(journal)) => Some(journal),
                    _ => return Err(err("source original elected journal wrong kind").into()),
                };
                let (mut task, mut partition, mut worker, mut roster) =
                    (None, None, None, Vec::new());
                let stable = lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
                match &i.action {
                    SourceTaskAction::FreezePlan => {}
                    SourceTaskAction::Issue { task: t } => {
                        task = match selected.source(
                            published::original_task_key(g, &p.execution, &t.task_id)
                                .map_err(err)?,
                        )? {
                            None => None,
                            Some(SourceCell::Task(t)) => Some(t),
                            _ => return Err(err("original source issued task wrong kind").into()),
                        };
                        partition = match selected.source(
                            published::original_task_partition_key(
                                g,
                                &p.execution,
                                t.stage,
                                t.partition,
                            )
                            .map_err(err)?,
                        )? {
                            None => None,
                            Some(SourceCell::TaskPartition(v)) => Some(v),
                            _ => {
                                return Err(err("original source task partition wrong kind").into());
                            }
                        };
                        worker =
                            selected.stage_worker(&t.worker, stable, route, clock, provider)?;
                    }
                    SourceTaskAction::Finish { task_id, .. } | SourceTaskAction::FinishOriginal {task_id,..} => {
                        let Some(SourceCell::Task(t)) = selected.source(
                            published::original_task_key(g, &p.execution, task_id).map_err(err)?,
                        )?
                        else {
                            return Err(PlanError::Denied);
                        };
                        let Some(SourceCell::TaskPartition(index)) = selected.source(
                            published::original_task_partition_key(
                                g,
                                &p.execution,
                                t.stage,
                                t.partition,
                            )
                            .map_err(err)?,
                        )?
                        else {
                            return Err(PlanError::Denied);
                        };
                        worker =
                            selected.stage_worker(&t.worker, stable, route, clock, provider)?;
                        task = Some(t);
                        partition = Some(index);
                    }
                    SourceTaskAction::Elect { .. } => {
                        for &(stage, partition_id) in &p.partitions {
                            let Some(SourceCell::TaskPartition(index)) = selected.source(
                                published::original_task_partition_key(
                                    g,
                                    &p.execution,
                                    stage,
                                    partition_id,
                                )
                                .map_err(err)?,
                            )?
                            else {
                                return Err(PlanError::Denied);
                            };
                            let Some(SourceCell::Task(t)) = selected.source(
                                published::original_task_key(g, &p.execution, &index.task_id)
                                    .map_err(err)?,
                            )?
                            else {
                                return Err(PlanError::Denied);
                            };
                            if index.require_task(&t).is_err() {
                                return Err(PlanError::Denied);
                            }
                            roster.push(t);
                        }
                    }
                    SourceTaskAction::Register { .. } => {
                        return Err(err(
                            "original source task registration is not an issue transition",
                        )
                        .into());
                    }
                }
                let frame_role = match &i.action {
                    SourceTaskAction::FreezePlan => Some(TaskFrameRole::Logical),
                    SourceTaskAction::Issue { task: t } => Some(TaskFrameRole::Request {
                        stage: t.stage,
                        partition: t.partition,
                        task: t.task_id.clone(),
                    }),
                    SourceTaskAction::Finish { .. } | SourceTaskAction::FinishOriginal {..} => {
                        task.as_ref().map(|t| TaskFrameRole::Winner {
                            stage: t.stage,
                            partition: t.partition,
                            task: t.task_id.clone(),
                        })
                    }
                    SourceTaskAction::Elect { .. } => None,
                    SourceTaskAction::Register { .. } => {
                        return Err(err(
                            "original source task registration is not a frame transition",
                        )
                        .into());
                    }
                };
                let frame = if let Some(role) = &frame_role {
                    match selected.source(
                        published::original_task_frame_key(g, &p.execution, role).map_err(err)?,
                    )? {
                        None => None,
                        Some(SourceCell::TaskFrame(f)) => Some(f),
                        _ => return Err(err("original task immutable frame wrong kind").into()),
                    }
                } else {
                    None
                };
                let current = CurrentSourceTask {
                    head: &head,
                    route: route,
                    execution_route: &execution_route,
                    acl: current_acl,
                    catalog: &catalog,
                    anchor: &anchor,
                    admission: &admission,
                    current_at: clock,
                    coordinator_certificate_sha256: p.coordinator_certificate_sha256,
                    coordinator_enrollment_revision: p.coordinator_enrollment_revision,
                };
                let facts = CurrentTaskCommand {
                    current: &current,
                    selected_plan: plan.as_ref(),
                    worker: worker.as_ref().map(|w| w.current(route, clock)),
                    task: task.as_ref(),
                    partition: partition.as_ref(),
                    selected_frame: frame.as_ref(),
                    complete_roster: &roster,
                    journal: journal.as_ref(),
                };
                if i.require_current(&facts).is_err() {
                    return Err(PlanError::Denied);
                }
                let replay = self.admit(selected)?;
                let old = replay.as_ref();
                let Ok((plan, receipt)) =
                    publication::plan_task(cmd, &facts, old, revision, activation)
                else {
                    return Err(PlanError::Denied);
                };
                Mutation {
                    changes: source_rows(g, revision, plan.cells)?,
                    receipt,
                    entered_now: plan.entered_now,
                }
            }
        })
    }
    pub(super) fn task_frame(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &meta_protocol::source::task::SourceTaskFrameIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let route = &self.cmd.route;
        let revision = self.applied.index;
        let g = selected.generation;
        let activation = self.cmd.activation_version;
        let clock = self.cmd.observed_at;
        let provider = self.provider;
        Ok({
            use meta_protocol::source::task::CurrentTaskFrame;
            let p = &i.owner;
            let Ok(lance) = p.source.lance() else {
                return Err(PlanError::Denied);
            };
            let Some(acl) = load_acl(selected, &lance.table.tenant, &p.principal)? else {
                return Err(PlanError::Denied);
            };
            let refs = acl.refs();
            let current_acl = acl.view(&refs);
            if current_acl
                .require_insert(&p.principal, &lance.table)
                .is_err()
                || !selected.lance_scope(&current_acl, &lance.table, &p.principal, &["INSERT"])?
            {
                return Err(PlanError::Denied);
            }
            if !selected.coordinator_owner(
                p.coordinator_certificate_sha256,
                p.coordinator_enrollment_revision,
                &p.owner,
                &p.owner_incarnation,
                route,
                clock,
            )? {
                return Err(PlanError::Denied);
            }
            let Some((execution_route, _)) = selected.active_route(&p.execution_scope)? else {
                return Err(PlanError::Denied);
            };
            let Some(anchor) = selected.original_execution_anchor(
                &p.execution,
                &p.owner,
                &p.owner_incarnation,
                p.fence,
            )?
            else {
                return Err(PlanError::Denied);
            };
            let Some(SourceCell::Head(head)) =
                selected.source(published::source_head_key(g, lance).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            if !selected.original_retained_task(p,&head,clock)? { return Err(PlanError::Denied); }
            if matches!(p.source, meta_protocol::source::task::OriginalTaskSource::LanceGenesis(_))
                && selected.original_lance_genesis(&head)?.is_none() { return Err(PlanError::Denied); }
            let Some(CatalogCell::Current(catalog)) = selected
                .catalog(catalog::catalog_current_key(g, &lance.table.catalog).map_err(err)?)?
            else {
                return Err(PlanError::Denied);
            };
            let Some(admission) = selected.admission(p.execution.as_bytes())? else {
                return Err(PlanError::Denied);
            };
            let Some(subject) = load_task_subject(selected, p)? else {
                return Err(PlanError::Denied);
            };
            let issuer = subject.current(route, clock)?;
            if issuer.require(route, &subject.subject).is_err()
                || subject.subject.tenant != lance.table.tenant
                || subject.subject.principal != p.principal
            {
                return Err(PlanError::Denied);
            }
            let stable = lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
            let Some(qualification) = selected.qualification(stable, provider)? else {
                return Err(PlanError::Denied);
            };
            let plan = match selected
                .source(published::original_task_plan_key(g, &p.execution).map_err(err)?)?
            {
                None => None,
                Some(SourceCell::TaskPlan(plan)) => Some(plan),
                _ => return Err(err("source original task plan wrong kind").into()),
            };
            let journal = match selected
                .source(published::original_journal_key(g, &p.execution).map_err(err)?)?
            {
                None => None,
                Some(SourceCell::Journal(journal)) => Some(journal),
                _ => return Err(err("source original elected journal wrong kind").into()),
            };
            let frame = match selected.source(
                published::original_task_frame_key(g, &p.execution, &i.role).map_err(err)?,
            )? {
                None => None,
                Some(SourceCell::TaskFrame(f)) => Some(f),
                _ => return Err(err("original task immutable frame wrong kind").into()),
            };
            let (mut partition, mut task) = (None, None);
            if let Some((stage, partition_id, task_id)) = i.role.task() {
                partition = match selected.source(
                    published::original_task_partition_key(g, &p.execution, stage, partition_id)
                        .map_err(err)?,
                )? {
                    None => None,
                    Some(SourceCell::TaskPartition(i)) => Some(i),
                    _ => return Err(err("original source task partition wrong kind").into()),
                };
                task = match selected
                    .source(published::original_task_key(g, &p.execution, task_id).map_err(err)?)?
                {
                    None => None,
                    Some(SourceCell::Task(t)) => Some(t),
                    _ => return Err(err("original source issued task wrong kind").into()),
                };
            }
            let current = meta_protocol::source::task::CurrentSourceTask {
                head: &head,
                route: route,
                execution_route: &execution_route,
                acl: current_acl,
                catalog: &catalog,
                anchor: &anchor,
                admission: &admission,
                current_at: clock,
                coordinator_certificate_sha256: p.coordinator_certificate_sha256,
                coordinator_enrollment_revision: p.coordinator_enrollment_revision,
            };
            let facts = CurrentTaskFrame {
                current: &current,
                signed_source: &qualification,
                plan: plan.as_ref(),
                partition: partition.as_ref(),
                task: task.as_ref(),
                frame: frame.as_ref(),
                journal: journal.as_ref(),
            };
            if i.require_current(&facts).is_err() {
                return Err(PlanError::Denied);
            }
            let replay = self.admit(selected)?;
            let old = replay.as_ref();
            let Ok((plan, receipt)) =
                publication::plan_task_frame(cmd, &facts, old, revision, activation)
            else {
                return Err(PlanError::Denied);
            };
            Mutation {
                changes: source_rows(g, revision, plan.cells)?,
                receipt,
                entered_now: plan.entered_now,
            }
        })
    }
}
