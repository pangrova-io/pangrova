// SPDX-License-Identifier: Apache-2.0
//! A verified original acquires a name in the same view as catalog ownership,
//! all source identities, the SQL grant, the namespace and the directory clock.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{namespace_key, table_key},
    object::transfer::{OriginalAction, OriginalTransferCuts},
    source::{
        input::FrameTransferPhase,
        materialization::{
            Action, BootstrapClaim, Declaration, Deferral, Identity, Intent, MAX_HEADS,
            MaterializationCell as Cell, Outcome, Pending, SchedulePhase, ScheduleRecord,
            bootstrap_key, capture_key, clock_key, heads_prefix, pending_key, schedule_key,
        },
    },
};
/// Losing the public head transfers the previous private table to the
/// retention queue. It never authorizes a physical delete.
pub(super) fn defer_generation(
    selected: &mut Selected<'_, '_>,
    row: &Declaration,
    successor: Option<[u8; 16]>,
    now: InstantValue,
    revision: u64,
    changes: &mut Vec<Change>,
) -> Result<(), PlanError> {
    let Some(entry) = Deferral::retiring(row, successor, now) else {
        return Ok(());
    };
    let g = selected.generation;
    let key = capture_key(g, &entry.fact.generation_id).map_err(err)?;
    let Some((at, Cell::Capture(previous))) = selected.table_cell(key)? else {
        return Err(conflict());
    };
    if at >= revision
        || !previous.matches(row, at)
        || !matches!(selected.source(previous.table_key(g).map_err(err)?)?,Some(SourceCell::ManagedIcebergTable(target)) if previous.matches_table(&target))
        || selected
            .table_cell::<Cell>(entry.key(g).map_err(err)?)?
            .is_some()
    {
        return Err(conflict());
    }
    if selected.exhausted {
        return Err(capacity());
    }
    changes.push(super::refresh::put(
        Cell::Deferral(Box::new(entry)),
        g,
        revision,
    )?);
    Ok(())
}

pub(in crate::source) fn schedule(
    selected: &mut Selected<'_, '_>,
    row: &Declaration,
) -> Result<Option<Box<ScheduleRecord>>, PlanError> {
    let id = &row.identity;
    let key = schedule_key(selected.generation, &id.name.tenant, &id.incarnation).map_err(err)?;
    match selected.table_cell(key)? {
        None => Ok(None), // pre-schedule declarations cannot start an automatic refresh
        Some((_, Cell::Schedule(record)))
            if record.name == id.name
                && record.incarnation == id.incarnation
                && record.catalog_incarnation == id.catalog_incarnation
                && record.object_epoch == row.epoch
                && record.generation == row.active.as_ref().map(|active| active.id)
                && record.last_success == row.active.as_ref().map(|active| active.published_at)
                && record.phase != SchedulePhase::Retired
                && (record.phase == SchedulePhase::Suspended) == row.suspended
                && row
                    .target_lag_override_ms
                    .is_none_or(|lag| record.target_lag_ms == Some(lag)) =>
        {
            Ok(Some(record))
        }
        _ => Err(err("materialization schedule differs from declaration").into()),
    }
}

/// Original CREATE owns only the unchanged epoch-zero declaration. An absent
/// claim cannot authorize bootstrap, and any explicit lifecycle change revokes it.
pub(super) fn bootstrap(
    selected: &mut Selected<'_, '_>,
    row: &Declaration,
) -> io::Result<Option<Box<BootstrapClaim>>> {
    let key = bootstrap_key(
        selected.generation,
        &row.identity.name.tenant,
        &row.identity.incarnation,
    )
    .map_err(err)?;
    match selected.table_cell::<Cell>(key)? {
        None => Ok(None),
        Some((at, Cell::Bootstrap(claim)))
            if at == claim.definition_revision
                && claim.original_create.identity == row.identity
                && row.epoch == 0
                && row.active.is_none()
                && !row.suspended
                && claim.definition_sha256 == row.original.content_sha256 =>
        {
            Ok(Some(claim))
        }
        _ => Err(err(
            "original CREATE claim differs from current declaration",
        )),
    }
}

pub(super) fn revoke_bootstrap(
    selected: &mut Selected<'_, '_>,
    row: &Declaration,
    changes: &mut Vec<Change>,
) -> Result<(), PlanError> {
    if let Some(claim) = bootstrap(selected, row)? {
        changes.push(Change::Delete(claim.key(selected.generation).map_err(err)?));
    }
    Ok(())
}

fn pending(selected: &mut Selected<'_, '_>, query: &str) -> io::Result<Option<Box<Pending>>> {
    let key = pending_key(selected.generation, query).map_err(err)?;
    match selected.table_cell(key)? {
        None => Ok(None),
        Some((_, Cell::Pending(v))) => Ok(Some(v)),
        _ => Err(err("definition transfer key mismatch")),
    }
}
pub(in crate::source) fn visible(
    selected: &mut Selected<'_, '_>,
    id: &Identity,
    acl: &meta_protocol::source::acl::ScopePrivileges<'_>,
    privilege: &str,
) -> io::Result<bool> {
    visible_path(selected,id,acl,privilege,&mut Vec::new())
}

fn visible_path(selected:&mut Selected<'_, '_>,id:&Identity,acl:&meta_protocol::source::acl::ScopePrivileges<'_>,privilege:&str,path:&mut Vec<[u8;16]>)->io::Result<bool>{
    if path.len()>=64||path.contains(&id.incarnation){return Ok(false)}
    path.push(id.incarnation);
    let valid=visible_node(selected,id,acl,privilege,path)?;
    path.pop();Ok(valid)
}
fn visible_node(selected:&mut Selected<'_, '_>,id:&Identity,acl:&meta_protocol::source::acl::ScopePrivileges<'_>,privilege:&str,path:&mut Vec<[u8;16]>)->io::Result<bool>{
    let name = &id.name;
    let g = selected.generation;
    if ![privilege, "SELECT", "SHOW_TABLES"]
        .iter()
        .all(|p| iceberg::covers_tables(acl, &name.catalog, Some(&name.schema), p))
    {
        return Ok(false);
    }
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &name.catalog).map_err(err)?)?
    else {
        return Ok(false);
    };
    if catalog.incarnation != id.catalog_incarnation
        || catalog.revision != id.catalog_revision
        || !iceberg::serving(&catalog, &name.tenant)
    {
        return Ok(false);
    }
    let ns = namespace_key(
        g,
        &name.tenant,
        &name.catalog,
        &id.catalog_incarnation,
        &name.schema,
    )
    .map_err(err)?;
    let physical = table_key(
        g,
        &name.tenant,
        &name.catalog,
        &id.catalog_incarnation,
        &name.schema,
        &name.table,
    )
    .map_err(err)?;
    if !matches!(
        selected.source(ns)?,
        Some(SourceCell::ManagedIcebergNamespace(_))
    ) || selected.source(physical)?.is_some()
    {
        return Ok(false);
    }
    for source in &id.sources {
        match source {
            meta_protocol::source::materialization::MaterializationSource::Iceberg(target)=>{
                if iceberg::target::verified_target(selected,target,acl,false)?.is_none(){return Ok(false)}
            }
            meta_protocol::source::materialization::MaterializationSource::Logical(target)=>{
                let Some((_,Cell::Declared(upstream)))=selected.table_cell::<Cell>(target.key(g).map_err(err)?)? else{return Ok(false)};
                if upstream.identity.name!=target.name||upstream.identity.incarnation!=target.incarnation
                    ||upstream.identity.catalog_incarnation!=target.catalog_incarnation||upstream.active.is_none()
                    ||!visible_path(selected,&upstream.identity,acl,"SELECT",path)?{return Ok(false)}
            }
        }
    }
    Ok(!selected.exhausted)
}
pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    policy: &SourceScopePolicy,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let r = &intent.request;
    let query = &r.owner.execution_id;
    let actor = &r.identity.subject;
    let Some(subject) = selected.subject(query.as_bytes())? else {
        return Ok(None);
    };
    if subject.principal != actor.principal
        || subject.tenant != actor.tenant
        || subject.query_operation_id != query.as_bytes()
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    if let Action::Define(draft, act) = &intent.action {
        if !draft.allowed(r, &policy.frame_provider)
            || !selected.source_provider_actor(
                RootActorRole::SemanticDefinitionProvider,
                draft.provider,
                draft.enrollment,
                route,
            )?
        {
            return Ok(None);
        }
        if let OriginalAction::Ack(proof) = act {
            let Some(slot) = pending(selected, query)? else {
                return Ok(None);
            };
            let matches = match &slot.phase {
                FrameTransferPhase::Started { start_sha256 } => *start_sha256 == proof.start_sha256,
                FrameTransferPhase::Acknowledged {
                    start_sha256,
                    revision,
                }
                | FrameTransferPhase::Verified {
                    start_sha256,
                    revision,
                } => *start_sha256 == proof.start_sha256 && *revision == proof.revision,
                FrameTransferPhase::Reserved => false,
            };
            return Ok((matches
                && slot.request == *r
                && slot.draft == **draft
                && !selected.exhausted)
                .then_some(SourceAuthorization { expires_at: None }));
        }
    }
    let Some(auth) = statement::authorize(
        selected,
        &r.owner,
        r.acceptance,
        subject,
        r.revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };

    let Some(owned) = load_acl(selected, &actor.tenant, &actor.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(acl) = owned
        .view(&refs)
        .scope_privileges(&actor.principal, &actor.tenant)
    else {
        return Ok(None);
    };
    let required = match &intent.action {
        Action::Define(..) => "CREATE_TABLE",
        Action::Drop | Action::DropCascade => "DROP",
        Action::Suspend | Action::Resume | Action::SetTargetLag(_) => "ALTER",
    };
    Ok(visible(selected, &r.identity, &acl, required)?.then_some(auth))
}
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
fn capacity() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Capacity)
}

fn accepts(current: Option<&Declaration>, intent: &Intent) -> bool {
    let r = &intent.request;
    match (&intent.action, current) {
        (Action::Define(..), None) => r.epoch == 0,
        (Action::Drop | Action::DropCascade | Action::Suspend | Action::Resume | Action::SetTargetLag(_), Some(row)) => {
            row.identity == r.identity && row.epoch.checked_add(1) == Some(r.epoch)
        }
        _ => false,
    }
}
fn room(selected: &mut Selected<'_, '_>, tenant: &str) -> Result<(), PlanError> {
    let prefix = heads_prefix(selected.generation, tenant).map_err(err)?;
    let mut count = 0;
    let complete = selected.table_range::<Cell>(&prefix, MAX_HEADS, |_, page| {
        count += page.rows.len();
        Ok(())
    })?;
    if !complete || selected.exhausted || count >= MAX_HEADS {
        return Err(capacity());
    }
    Ok(())
}
impl Transition<'_> {
    pub(super) fn materialization_mutation(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let now = cmd.observed_at;
        let r = &intent.request;
        let query = &r.owner.execution_id;
        if authorize(
            selected,
            intent,
            &cmd.route,
            now,
            self.scope_policy,
            self.provider,
        )?
        .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replayed) = self.admit_ddl(selected)? {
            return Ok(replayed);
        }
        let identity = &r.identity;
        let tenant = &identity.subject.tenant;
        let revision = self.applied.index;
        let g = selected.generation;
        let write = |cell: Cell| -> Result<Change, PlanError> {
            let key = cell.key(g).map_err(err)?;
            let raw = cell.encode(revision).map_err(|_| capacity())?;
            Ok(Change::Put(key, raw))
        };
        let retire =
            |selected: &mut Selected<'_, '_>, old: Box<Declaration>| -> Result<Change, PlanError> {
                let retired = Cell::Retired(old);
                let key = retired.key(g).map_err(err)?;
                // Pin absence in the very same read view as the replaced head.
                if selected.table_cell::<Cell>(key)?.is_some() {
                    return Err(conflict());
                }
                write(retired)
            };
        let mut changes = Vec::new();
        let mut start = None;
        let mut entered_now = false;
        let current = if intent.custody_only() {
            None
        } else {
            let key = identity.key(g).map_err(err)?;
            let prior = match selected.table_cell(key)? {
                None => None,
                Some((_, Cell::Declared(old))) => Some(old),
                Some(_) => return Err(conflict()),
            };
            if !accepts(prior.as_deref(), intent) || prior.as_ref().is_some_and(|h| h.updated > now)
            {
                return Err(conflict());
            }
            let clock = clock_key(g, tenant).map_err(err)?;
            if !matches!(
                selected.table_cell(clock)?,
                None | Some((_, Cell::Clock(_)))
            ) {
                return Err(err("materialization clock key mismatch").into());
            }
            prior
        };
        match &intent.action {
            Action::Define(draft, action) => {
                let slot = pending(selected, query)?;
                let exact = |slot: Option<Box<Pending>>| {
                    slot.filter(|s| s.request == *r && s.draft == **draft)
                        .ok_or_else(conflict)
                };
                match action {
                    OriginalAction::Reserve => {
                        if slot.is_some() {
                            return Err(conflict());
                        }
                        room(selected, tenant)?;
                        changes.push(write(Cell::Pending(Box::new(Pending {
                            request: r.clone(),
                            draft: (**draft).clone(),
                            reserved: self.applied,
                            phase: FrameTransferPhase::Reserved,
                            cuts: OriginalTransferCuts::reserved(),
                        })))?);
                    }
                    OriginalAction::Commit(proof) => {
                        let slot = exact(slot)?;
                        let FrameTransferPhase::Verified {
                            start_sha256,
                            revision: original,
                        } = slot.phase
                        else {
                            return Err(conflict());
                        };
                        if proof.start_sha256 != start_sha256 || proof.revision != original {
                            return Err(conflict());
                        }
                        room(selected, tenant)?;
                        let row = Box::new(Declaration {
                            active: None,
                            identity: identity.clone(),
                            epoch: r.epoch,
                            suspended: false,
                            target_lag_override_ms: None,
                            created: now,
                            updated: now,
                            original,
                            reserved: slot.reserved,
                            cuts: slot.cuts,
                        });
                        let schedule = Box::new(
                            ScheduleRecord::define(
                                identity.name.clone(),
                                identity.catalog_incarnation.clone(),
                                identity.incarnation,
                                revision,
                                r.initial_lag_ms,
                                now,
                            )
                            .map_err(err)?,
                        );
                        if selected
                            .table_cell::<Cell>(schedule.key(g).map_err(err)?)?
                            .is_some()
                        {
                            return Err(conflict());
                        }
                        let create = Box::new(BootstrapClaim {
                            original_create: r.clone(),
                            create_statement_sha256: intent.statement_sha256().map_err(err)?,
                            definition_sha256: row.original.content_sha256,
                            definition_revision: revision,
                        });
                        if selected
                            .table_cell::<Cell>(create.key(g).map_err(err)?)?
                            .is_some()
                        {
                            return Err(conflict());
                        }
                        changes.extend(super::dependency::define(selected,identity,revision)?);
                        changes.push(write(Cell::Bootstrap(create))?);
                        changes.push(write(Cell::Schedule(schedule))?);
                        changes.push(write(Cell::Declared(row))?);
                        changes.push(Change::Delete(pending_key(g, query).map_err(err)?));
                        start = Some(start_sha256);
                    }
                    _ => {
                        let mut slot = exact(slot)?;
                        slot.advance(action, cmd.intent_sha256, self.applied)
                            .map_err(|_| conflict())?;
                        start = Some(action.proof().map_or(cmd.intent_sha256, |p| p.start_sha256));
                        entered_now = matches!(action, OriginalAction::Start);
                        changes.push(write(Cell::Pending(slot))?);
                    }
                }
            }
            Action::Drop | Action::DropCascade => {
                let old = current.ok_or_else(conflict)?;
                let cascade=matches!(&intent.action,Action::DropCascade);
                let order=if cascade {
                    super::dependency::cascade_order(selected,old)?
                } else {
                    vec![old]
                };
                // Repeat each actual target's governing privilege inside this
                // original accepted command before the first lifecycle change.
                if cascade {
                    let Some(owned)=load_acl(selected,&r.identity.subject.tenant,&r.identity.subject.principal)?
                        else{return Err(PlanError::Denied)};
                    let refs=owned.refs();
                    let Ok(acl)=owned.view(&refs).scope_privileges(&r.identity.subject.principal,&r.identity.subject.tenant)
                        else{return Err(PlanError::Denied)};
                    for dependent in &order{
                        if dependent.updated>now || !visible(selected,&dependent.identity,&acl,"DROP")?{
                            return Err(PlanError::Denied)
                        }
                    }
                }
                for mut old in order{
                    changes.extend(if cascade {
                        super::dependency::drop_outgoing(selected,&old.identity)?
                    } else {super::dependency::drop_links(selected,&old.identity)?});
                    revoke_bootstrap(selected, &old, &mut changes)?;
                    defer_generation(selected, &old, None, now, revision, &mut changes)?;
                    if let Some(schedule) = schedule(selected, &old)? {
                        changes.push(write(Cell::Schedule(Box::new(
                            schedule.retire(old.epoch).map_err(|_| conflict())?,
                        )))?);
                    }
                    old.updated = now;
                    let key=old.identity.key(g).map_err(err)?;
                    changes.push(retire(selected, old)?);
                    changes.push(Change::Delete(key));
                }
            }
            Action::Suspend | Action::Resume | Action::SetTargetLag(_) => {
                let mut row = current.ok_or_else(conflict)?;
                revoke_bootstrap(selected, &row, &mut changes)?;
                let mut current_schedule = schedule(selected, &row)?;
                // An explicit SET TARGET_LAG may enroll an earlier unscheduled
                // declaration using only its actual selected generation and time.
                if current_schedule.is_none() && matches!(intent.action, Action::SetTargetLag(_)) {
                    let mut record = ScheduleRecord::define(
                        identity.name.clone(),
                        identity.catalog_incarnation.clone(),
                        identity.incarnation,
                        revision,
                        None,
                        row.created,
                    )
                    .map_err(err)?;
                    if let Some(active) = &row.active {
                        record = record
                            .publication(record.object_epoch, active.id, active.published_at, None)
                            .map_err(err)?;
                    }
                    record.object_epoch = row.epoch;
                    if row.suspended {
                        record.phase = SchedulePhase::Suspended;
                    }
                    record.validate().map_err(err)?;
                    current_schedule = Some(Box::new(record));
                }
                let resume_policy = current_schedule.as_ref().is_some_and(|prior| {
                    prior.phase == SchedulePhase::PolicySuspended
                        && matches!(intent.action, Action::Resume)
                });
                if let Some(prior) = current_schedule {
                    let record = match intent.action {
                        Action::SetTargetLag(lag) => prior.set_lag(lag, row.epoch, now),
                        Action::Suspend => prior.suspend(row.epoch),
                        Action::Resume => prior.resume(row.epoch, now),
                        _ => unreachable!(),
                    }
                    .map_err(|_| conflict())?;
                    if record.object_epoch != r.epoch {
                        return Err(conflict());
                    }
                    changes.push(write(Cell::Schedule(Box::new(record)))?);
                }
                if let Action::SetTargetLag(millis) = intent.action {
                    row.target_lag_override_ms = Some(millis);
                } else {
                    let suspend = matches!(intent.action, Action::Suspend);
                    if row.suspended == suspend && !resume_policy {
                        return Err(conflict());
                    }
                    row.suspended = suspend;
                }
                row.updated = now;
                row.epoch = r.epoch;
                changes.push(write(Cell::Declared(row))?);
            }
        }
        if matches!(
            intent.action,
            Action::Define(_, OriginalAction::Commit(_))
                | Action::Suspend
                | Action::Resume
                | Action::SetTargetLag(_)
                | Action::Drop
                | Action::DropCascade
        ) {
            changes.push(write(Cell::Clock(tenant.clone()))?);
        }
        if selected.exhausted {
            return Err(capacity());
        }
        Ok(Mutation {
            changes,
            entered_now,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::Materialization(Outcome {
                    action: intent.number(),
                    checkpoint: identity.incarnation,
                    epoch: r.epoch,
                    start,
                }),
            },
        })
    }
}
