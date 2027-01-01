// SPDX-License-Identifier: Apache-2.0
//! Maintenance discovery never authorizes I/O. The original one-shot mutation
//! selects the same exact cut again and fences the generation before returning.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::format::ManagedFormat,
    source::{
        materialization::{
            Deferral, DependencyLink, MaterializationCell as Cell, RetainedRole, SchedulePhase,
            capture_key,
            gc::{self, Command, Plan, Record},
            retained_source_prefix, schedule_key,
        },
        transport::SourceTransportActor,
    },
};

pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    cmd: &Command,
    target: &MetaScopeRoute,
    actor: &SourceTransportActor,
    now: InstantValue,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(until) =
        crate::source::read::maintenance_term(s, target, &cmd.holder, cmd.epoch, actor, now)?
    else {
        return Ok(None);
    };
    if s.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(cmd.authorization))
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(SourceAuthorization {
        expires_at: Some(until),
    }))
}

pub(in crate::source) fn record(
    s: &mut Selected<'_, '_>,
    id: [u8; 16],
    role: u8,
) -> io::Result<Option<(u64, Box<Record>)>> {
    let key = gc::collection_key(s.generation, id, role).map_err(err)?;
    match s.table_cell::<Cell>(key)? {
        None => Ok(None),
        Some((at, Cell::Collection(r)))
            if r.issued.plan.generation == id && r.issued.plan.role == role =>
        {
            Ok(Some((at, r)))
        }
        _ => Err(err("invalid collection ledger")),
    }
}

pub(in crate::source) fn project(
    s: &mut Selected<'_, '_>,
    entry: &mut Deferral,
    revision: u64,
    now: InstantValue,
) -> io::Result<()> {
    let mut previous = revision;
    for role in [1, 2] {
        let Some((at, row)) = record(s, entry.fact.generation_id, role)? else {
            break;
        };
        if row.issued.plan.revision != revision
            || row.revision <= previous
            || row.at < entry.fact.time.updated
        {
            return Err(err("materialization removal order changed"));
        }
        row.project(&mut entry.fact).map_err(err)?;
        if entry.fact.time.updated > now {
            return Err(err("materialization collection is ahead of selected clock"));
        }
        if row.finished.is_none() {
            break;
        }
        previous = at;
    }
    Ok(())
}

struct Candidate {
    plan: Plan,
    previous: Option<Box<Record>>,
}
fn candidate(
    s: &mut Selected<'_, '_>,
    entry: &Deferral,
    revision: u64,
    now: InstantValue,
) -> io::Result<Option<Candidate>> {
    let g = s.generation;
    let id = entry.fact.generation_id;
    let (role, previous) = match record(s, id, 1)? {
        None => (1, None),
        Some((_, row)) if row.finished.is_none() => (1, Some(row)),
        Some((_, first)) => {
            if first.finished.as_ref().is_none_or(|(_, at)| *at > now) {
                return Ok(None);
            }
            match record(s, id, 2)? {
                None => (2, None),
                Some((_, second)) if second.finished.is_none() => (2, Some(second)),
                _ => return Ok(None),
            }
        }
    };
    let Some((at, Cell::Capture(capture))) =
        s.table_cell::<Cell>(capture_key(g, &id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let identity = &capture.declaration.identity;
    if at != capture.applied.index
        || at >= revision
        || identity.incarnation != entry.fact.object.incarnation
    {
        return Ok(None);
    }
    let Some((_, Cell::Schedule(schedule))) = s.table_cell::<Cell>(
        schedule_key(g, &identity.name.tenant, &identity.incarnation).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if schedule.name != identity.name
        || schedule.incarnation != identity.incarnation
        || schedule.lease.is_some()
        || schedule.catalog_incarnation != identity.catalog_incarnation
    {
        return Ok(None);
    }
    if schedule.phase == SchedulePhase::Retired {
        let Some((retired_at, Cell::Retired(retired))) =
            s.table_cell::<Cell>(capture.declaration.retired_key(g).map_err(err)?)?
        else {
            return Ok(None);
        };
        if retired.identity != *identity || retired_at < revision {
            return Ok(None);
        }
    } else {
        let Some((current_at, Cell::Declared(active))) =
            s.table_cell::<Cell>(identity.key(g).map_err(err)?)?
        else {
            return Ok(None);
        };
        if active.identity != *identity
            || active
                .active
                .as_ref()
                .is_none_or(|v| v.id == id || v.revision < revision)
            || current_at < revision
            || entry.successor.is_none()
        {
            return Ok(None);
        }
    }
    // No expiry inference: the original query's retained source is released
    // only by terminal journal + execution drain, even if the owner is lost.
    let Some(seal) = capture.retained_target_sha256 else {
        return Ok(None);
    };
    let owner = &capture.refresh.request.owner;
    let mut key = retained_source_prefix(g, &owner.execution_id).map_err(err)?;
    key.push(RetainedRole::Target as u8);
    let Some((_, Cell::RetainedSource(source))) = s.table_cell::<Cell>(key)? else {
        return Ok(None);
    };
    if source.owner != *owner
        || source.original_digest().map_err(err)? != seal
        || source.released.as_ref().is_none_or(|terminal| {
            terminal.execution_id != owner.execution_id || terminal.settled_at > now
        })
        || s.get(source.hold().map_err(err)?.key(g).map_err(err)?)?
            .is_some()
        || super::materialization_reader::generation_has_readers(s, id)?
        || super::retained::has_source_holds(s, capture.table_uuid)?
    {
        return Ok(None);
    }
    let reverse = DependencyLink::prefix(g, &identity.name.tenant, identity.incarnation, true)
        .map_err(err)?;
    let mut linked = false;
    if !s.table_range::<Cell>(&reverse, 1, |_, page| {
        linked |= !page.rows.is_empty();
        Ok(())
    })? || linked
    {
        return Ok(None);
    }
    let Some(SourceCell::ManagedIcebergTable(table)) =
        s.source(capture.table_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let key =
        published::source_head_identity_key(g, &table.table_identity(), &table.catalog_incarnation)
            .map_err(err)?;
    let Some(SourceCell::IcebergHead(head)) = s.source(key)? else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(catalog)) =
        s.catalog(catalog::catalog_current_key(g, &table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if !iceberg::serving(&catalog, &table.tenant)
        || head
            .identity
            .require_catalog_projection(ManagedFormat::Iceberg, &catalog)
            .is_err()
        || s.exhausted
    {
        return Ok(None);
    }
    let Ok(plan) = Plan::original(g, revision, entry, &capture, &table, &head, role) else {
        return Ok(None);
    };
    if !plan.eligible(now)
        || previous
            .as_ref()
            .is_some_and(|r| r.issued.plan != plan || r.at > now)
    {
        return Ok(None);
    }
    Ok(Some(Candidate { plan, previous }))
}

pub(in crate::source) fn discover(
    s: &mut Selected<'_, '_>,
    entry: &Deferral,
    revision: u64,
    now: InstantValue,
) -> io::Result<Option<Vec<u8>>> {
    let Some(c) = candidate(s, entry, revision, now)? else {
        return Ok(None);
    };
    c.plan.page(c.previous.as_deref()).map(Some).map_err(err)
}

impl Transition<'_> {
    pub(super) fn materialization_gc(
        &mut self,
        s: &mut Selected<'_, '_>,
        command: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let now = cmd.observed_at;
        let auth = authorize(s, command, &cmd.route, &cmd.transport_actor, now)?
            .ok_or(PlanError::Denied)?;
        if auth
            .expires_at
            .is_none_or(|end| cmd.absolute_deadline > end)
        {
            return Err(PlanError::Denied);
        }
        let g = s.generation;
        let key = command.plan.deferral_key(g).map_err(err)?;
        let Some((at, Cell::Deferral(entry))) = s.table_cell::<Cell>(key)? else {
            return Err(PlanError::Denied);
        };
        let c = candidate(s, &entry, at, now)?.ok_or(PlanError::Denied)?;
        if c.plan != command.plan || s.exhausted {
            return Err(PlanError::Denied);
        }
        let revision = self.applied.index;
        let row = match (&command.ack, c.previous) {
            (None, None) => Record {
                issued: command.clone(),
                revision,
                at: now,
                finished: None,
            },
            (Some(expected), Some(mut row)) if row.grant().map_err(err)? == *expected => {
                row.finished = Some((command.clone(), now));
                *row
            }
            _ => return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict)),
        };
        Ok(Mutation {
            changes: vec![super::refresh::put(
                Cell::Collection(Box::new(row)),
                g,
                revision,
            )?],
            entered_now: command.ack.is_none(),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::MaterializationGc(command.digest().map_err(err)?),
            },
        })
    }
}
