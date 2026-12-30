//! Derive the compact terminal receipt only from the elected original Worker and immutable frames.
use super::*;
use meta_protocol::source::task::{
    verify_original_task_terminal, CurrentSourceTask, OriginalSourceTaskPlan,
    OriginalTaskFinishRequest, OriginalTaskSource, OriginalTaskTerminal, TaskFrameRole,
};

pub fn prepare_original_task_terminal(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    route: &MetaScopeRoute,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    request: &OriginalTaskFinishRequest,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(OriginalSourceTaskPlan, OriginalTaskTerminal)>> {
    macro_rules! need {
        ($e:expr) => {
            match $e {
                Some(v) => v,
                None => return Ok(None),
            }
        };
    }
    if request.validate_selector().is_err() || now >= request.absolute_deadline {
        return Ok(None);
    }
    let mut s = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    let exec = &request.execution_id;
    let Some(SourceCell::TaskPlan(plan)) =
        s.source(published::original_task_plan_key(g, exec).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Task(mut task)) =
        s.source(published::original_task_key(g, exec, &request.task_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let deadline_ms = i128::from(request.absolute_deadline.epoch_second) * 1000
        + i128::from(request.absolute_deadline.nano / 1_000_000);
    if plan.execution != *exec
        || task.task_id != request.task_id
        || task.require_plan(&plan).is_err()
        || task.worker.certificate_sha256 != transport.certificate_sha256
        || task.worker.enrollment_revision != transport.enrollment_revision
        || request.absolute_deadline.nano % 1_000_000 != 0
        || deadline_ms != i128::from(task.deadline_epoch_ms)
    {
        return Ok(None);
    }
    let Some(SourceCell::TaskPartition(partition)) = s.source(
        published::original_task_partition_key(g, exec, task.stage, task.partition).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if !partition.issued || partition.require_task(&task).is_err() {
        return Ok(None);
    }
    let role = TaskFrameRole::Winner {
        stage: task.stage,
        partition: task.partition,
        task: task.task_id.clone(),
    };
    let req_role = TaskFrameRole::Request {
        stage: task.stage,
        partition: task.partition,
        task: task.task_id.clone(),
    };
    let Some(SourceCell::TaskFrame(request_frame)) =
        s.source(published::original_task_frame_key(g, exec, &req_role).map_err(err)?)?
    else {
        return Ok(None);
    };
    if request_frame
        .require_verified(&plan.authority, &req_role, &task.exact_request)
        .is_err()
    {
        return Ok(None);
    }
    let prior_winner =
        s.source(published::original_task_frame_key(g, exec, &role).map_err(err)?)?;
    if let Some(prior) = prior_winner.as_ref() {
        let SourceCell::TaskFrame(frame) = prior else {
            return Ok(None);
        };
        if frame
            .require_verified(&plan.authority, &role, &request.winner_frame)
            .is_err()
        {
            return Ok(None);
        }
    }
    let Some(source) = plan.source.lance().ok() else {
        return Ok(None);
    };
    let Some(SourceCell::Head(head)) =
        s.source(published::source_head_key(g, source).map_err(err)?)?
    else {
        return Ok(None);
    };
    if !s.original_retained_task(&plan.authority,&head,now)? {return Ok(None);}
    if matches!(plan.source, OriginalTaskSource::LanceGenesis(_))
        && s.original_lance_genesis(&head)?.is_none()
    {
        return Ok(None);
    }
    let (execution_route, _) = need!(s.active_route(&plan.execution_scope)?);
    let anchor = need!(s.original_execution_anchor(
        exec,
        &plan.owner,
        &plan.owner_incarnation,
        plan.fence
    )?);
    let acl = need!(load_acl(&mut s, &source.table.tenant, &plan.principal)?);
    let refs = acl.refs();
    let Some(CatalogCell::Current(catalog)) =
        s.catalog(catalog::catalog_current_key(g, &source.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let admission = need!(s.admission(exec.as_bytes())?);
    let stable = source.stable_scope(&plan.base_schema_sha256).map_err(err)?;
    let worker = need!(s.stage_worker(&task.worker, stable, route, now, provider)?);
    let r = &request.winner_frame;
    let target = meta_protocol::object::ImmutableObjectTarget {
        provider: r.provider,
        scope_sha256: r.scope_sha256,
        object_key: r.object_key.clone(),
        size_bytes: r.size_bytes,
        content_sha256: r.content_sha256,
    };
    if worker
        .qualification
        .frame_provider
        .require_task_target(&plan.authority, &role, &target)
        .is_err()
        || matches!(&prior_winner,Some(SourceCell::TaskFrame(f)) if f.provider_authority_sha256!=worker.qualification.frame_authority_sha256)
        || (task.terminal.is_some() && prior_winner.is_none())
    {
        return Ok(None);
    }
    let current = CurrentSourceTask {
        head: &head,
        route,
        execution_route: &execution_route,
        acl: acl.view(&refs),
        catalog: &catalog,
        anchor: &anchor,
        admission: &admission,
        current_at: now,
        coordinator_certificate_sha256: plan.coordinator_certificate_sha256,
        coordinator_enrollment_revision: plan.coordinator_enrollment_revision,
    };
    // An exact retry may see the original terminal. Re-derive the whole receipt and compare,
    // never let an absent/replaced request or a later report stand in for the first one.
    let stored = task.terminal.take();
    let Ok(terminal) = verify_original_task_terminal(
        &plan,
        &current,
        &worker.current(route, now),
        &task,
        request.report_sequence,
        &request.raw_report,
        request.winner_frame.clone(),
        &request.raw_winner,
        &request.raw_request,
    ) else {
        return Ok(None);
    };
    if s.exhausted || stored.as_ref().is_some_and(|old| old != &terminal) {
        return Ok(None);
    }
    Ok(Some((plan, terminal)))
}
