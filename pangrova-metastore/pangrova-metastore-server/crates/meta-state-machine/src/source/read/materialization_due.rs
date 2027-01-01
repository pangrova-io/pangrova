// SPDX-License-Identifier: Apache-2.0
//! Reconcile a bounded page of currently eligible, unclaimed occurrences.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        materialization::{
            MaterializationCell as Cell, MaterializationDue, MaterializationSchedulePage,
            MaterializationScheduleQuery, SchedulePhase, head_key,
            materialization_schedules_prefix,
        },
        query::ScheduledMaterialization,
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub fn read_materialization_schedule_page(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &MaterializationScheduleQuery,
    actor: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<MaterializationSchedulePage>> {
    if query.validate().is_err() || applied.index == 0 {
        return Ok(None);
    }
    let prefix = if query.collect_garbage {
        meta_protocol::source::materialization::gc::deferrals_prefix(g)
    } else {
        materialization_schedules_prefix(g)
    }.map_err(err)?;
    if query
        .after
        .as_ref()
        .is_some_and(|after| !after.starts_with(&prefix) || after.len() <= prefix.len())
    {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, g, applied, membership, limits);
    let Some(valid_through) = super::maintenance_term(
        &mut selected,
        target,
        &query.holder,
        query.epoch,
        actor,
        now,
    )?
    else {
        return Ok(None);
    };
    let Some(AclCell::AuthorizationRevision(authorization_revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let mut page = MaterializationSchedulePage {
        last_visited: None,
        complete: false,
        rows: Vec::new(),
        gc_rows: Vec::new(),
        authorization_revision,
        valid_through,
    };
    page.complete = selected.table_interval::<Cell>(
        &prefix,
        query.after.as_deref(),
        None,
        query.limit as usize,
        |selected, scanned| {
            for (at, cell) in scanned.rows {
                if query.collect_garbage {
                    let Cell::Deferral(entry) = cell else {
                        return Err(err("GC scan changed materialization row kind"));
                    };
                    let key = entry.key(g).map_err(err)?;
                    if page.last_visited.as_ref().or(query.after.as_ref()).is_some_and(|last| key <= *last) {
                        return Err(err("GC scan lost original ordering"));
                    }
                    page.last_visited = Some(key);
                    if let Some(plan) = apply::materialization_gc::discover(selected, &entry, at, now)? {
                        page.gc_rows.push(plan);
                    }
                    continue;
                }
                let Cell::Schedule(schedule) = cell else {
                    return Err(err(
                        "materialization schedule prefix selected another record kind",
                    ));
                };
                let key = schedule.key(g).map_err(err)?;
                if page
                    .last_visited
                    .as_ref()
                    .or(query.after.as_ref())
                    .is_some_and(|last| key.as_slice() <= last.as_slice())
                {
                    return Err(err("materialization schedule scan lost original ordering"));
                }
                page.last_visited = Some(key);
                if schedule.phase != SchedulePhase::Active
                    || schedule.lease.is_some()
                    || schedule.next_due.is_none_or(|due| due > now)
                {
                    continue;
                }
                let Some((_, Cell::Declared(row))) = selected.table_cell(
                    head_key(g, &schedule.catalog_incarnation, &schedule.name).map_err(err)?,
                )?
                else {
                    return Err(err(
                        "materialization schedule lacks its current declaration",
                    ));
                };
                let Some(generation) = schedule.generation else {
                    return Err(err("active schedule lacks a published generation"));
                };
                let run = ScheduledMaterialization {
                    epoch: query.epoch,
                    holder_generation: query.holder.generation,
                    holder_token: query.holder.token,
                    incarnation: schedule.incarnation,
                    occurrence: schedule
                        .next_due
                        .ok_or_else(|| err("missing due occurrence"))?,
                    occurrence_sha256: schedule.occurrence().map_err(err)?,
                    definition_revision: schedule.definition_revision,
                    object_epoch: schedule.object_epoch,
                    generation,
                    schedule_version: schedule.version,
                    authorization_revision,
                };
                let Some(exact) =
                    selected.scheduled_materialization(run, &row.identity.subject, None, now)?
                else {
                    continue;
                };
                if exact.schedule.as_ref() != schedule.as_ref()
                    || exact.declaration.as_ref() != row.as_ref()
                {
                    return Err(err(
                        "materialization due row differs from current selected authority",
                    ));
                }
                let Some(target_lag_ms) = schedule.target_lag_ms else {
                    return Err(err("active schedule lacks target lag"));
                };
                page.rows.push(MaterializationDue {
                    owner: row.identity.subject.clone(),
                    name: schedule.name.clone(),
                    catalog_incarnation: schedule.catalog_incarnation.clone(),
                    catalog_revision: row.identity.catalog_revision,
                    dynamic_table: row.identity.dynamic_table,
                    run,
                    target_lag_ms,
                });
            }
            Ok(())
        },
    )?;
    Ok((!selected.exhausted && (page.complete || page.last_visited.is_some())).then_some(page))
}
