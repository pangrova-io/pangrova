// SPDX-License-Identifier: Apache-2.0
//! A current maintenance lease and the original durable execution must agree with the same checkpoint cut.
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::event::dispatch::Dispatch,
    state::AnchorState,
};

pub(in crate::source) fn live(
    selected: &mut Selected<'_, '_>,
    task: &Dispatch,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, AnchorState)>> {
    select(selected, task, target, now, true)
}

pub(in crate::source) fn completed(
    selected: &mut Selected<'_, '_>,
    task: &Dispatch,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, AnchorState)>> {
    select(selected, task, target, now, false)
}

fn select(
    selected: &mut Selected<'_, '_>,
    task: &Dispatch,
    target: &MetaScopeRoute,
    now: InstantValue,
    dispatch: bool,
) -> io::Result<Option<(InstantValue, AnchorState)>> {
    let original = task.original().map_err(err)?;
    let Some(a) = original.attempt else {
        return Ok(None);
    };
    let Some(owner) = a.execution_owner else {
        return Ok(None);
    };
    let Some((execution, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    if execution.group_id != target.group_id || execution.authority_epoch != a.control_epoch {
        return Ok(None);
    }
    let Some(anchor) = selected.original_execution_anchor(
        &a.query_or_job_id,
        &owner.owner_id,
        &owner.owner_incarnation,
        owner.fencing_token as i64,
    )?
    else {
        return Ok(None);
    };
    let Some(window) = crate::source::journal::cdc::active(
        selected,
        &a.query_or_job_id,
        &task.tenant,
        &task.principal,
        now,
        None,
    )?
    else {
        return Ok(None);
    };
    let run = window.run;
    if run.checkpoint != task.checkpoint
        || run.stream_epoch != task.epoch
        || run.term != task.term
        || run.topic != meta_common::digest::sha256(task.topic.as_bytes())
        || run.partition != task.partition
        || run.start != task.start
        || run.end != task.end
    {
        return Ok(None);
    }
    let Some(term) = selected.leadership(
        target,
        LeadershipPurpose::MaintenanceControl,
        task.term,
        now,
    )?
    else {
        return Ok(None);
    };
    if term.holder.identity.coordinator_id != owner.owner_id
        || term.holder.identity.incarnation != owner.owner_incarnation
    {
        return Ok(None);
    }
    let deadline = InstantValue {
        epoch_second: (original.deadline_epoch_ms / 1000) as i64,
        nano: (original.deadline_epoch_ms % 1000) as u32 * 1_000_000,
    };
    let expiry = (if dispatch { deadline } else { window.until })
        .min(window.until)
        .min(anchor.anchor.expires_at)
        .min(term.valid_through);
    if expiry <= now || !active(selected, task, &window)? || selected.exhausted {
        return Ok(None);
    }
    Ok(Some((expiry, anchor)))
}

// The shared window already selected the current stream, physical enrollment,
// exact start offset, principal, INSERT grant and visible catalog in this view.
fn active(
    selected: &mut Selected<'_, '_>,
    task: &Dispatch,
    window: &crate::source::read::CdcWindow,
) -> io::Result<bool> {
    let g = selected.generation;
    if !task.enrolled(&window.enrollment) {
        return Ok(false);
    }
    let target = &window.enrollment.identity.table;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &target.catalog).map_err(err)?)?
    else {
        return Ok(false);
    };
    if catalog.provider != "lance"
        || catalog.revision != task.revision
        || catalog.incarnation != task.catalog_incarnation
    {
        return Ok(false);
    }
    let key = published::source_head_identity_key(g, target, &catalog.incarnation).map_err(err)?;
    let Some(SourceCell::EventHead(h)) = selected.source(key)? else {
        return Ok(false);
    };
    if h.source.table != *target
        || h.source.table_id != task.table_id
        || h.source.deployment_incarnation != task.catalog_incarnation
        || h.source.deployment_revision != task.revision
        || h.membership != task.membership
        || h.manifest.content_sha256 != task.manifest
        || h.source.exact_storage_scope_sha256 != task.scope
        || h.version() != task.version
        || h.store_incarnation != task.store
        || catalog
            .require_lance_source(
                target,
                &catalog.incarnation,
                catalog.revision,
                &h.source.dataset_uri,
            )
            .is_err()
    {
        return Ok(false);
    }
    let uuid = h.source.table_uuid().map_err(err)?;
    Ok(window.admits_table(uuid)
        && selected.has_no_quality_rules(&h.source.table.tenant,uuid)?
        && !selected.exhausted)
}
