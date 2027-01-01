// SPDX-License-Identifier: Apache-2.0
//! One exact point observation. Only an absent key or an unconsumed continuation
//! is a miss. A truncated view or invalid cell must never let a caller issue work.
use super::*;
use meta_protocol::{
    command::InstantValue,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::{
        compaction::{uuid, Action, Cell, Intent, PageId, Query},
        maintenance::{run_key, Cell as MaintenanceCell, Run},
        publication::DdlExecutionOwner,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
    task::window::{TaskWindowAction, TaskWindowIntent},
};
impl Selected<'_, '_> {
    pub(super) fn compaction_projection(
        &mut self,
        table: &meta_protocol::managed::iceberg::ManagedIcebergTable,
        grant: &meta_protocol::source::acl::IcebergReadPolicy,
    ) -> io::Result<Option<Box<meta_protocol::source::acl::IcebergReadPolicy>>> {
        use meta_protocol::source::compaction::membership;
        let key = membership::key(
            self.generation,
            &table.tenant,
            &table.table_uuid,
            table.head_revision,
        )
        .map_err(err)?;
        let Some(Cell::Published(closure)) = self.compaction_cell(key)? else {
            return Ok(None);
        };
        if !closure.preserves(grant).map_err(err)?
            || closure.projection.metadata_location != table.metadata_location
            || closure.projection.head_revision != table.head_revision
        {
            return Ok(None);
        }
        let Some(MaintenanceCell::Run(run)) =
            self.maintenance_cell(run_key(self.generation, &closure.page.run).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some(done) = run.terminal else {
            return Ok(None);
        };
        if done.state != 1
            || !run.worker
            || run.table != table.table_uuid
            || run.tenant != table.tenant
            || run.epoch != closure.page.epoch
            || run.actor != grant.principal
            || done.details.get("iceberg_membership_sha256")
                != Some(&meta_common::hex::encode_lower(&closure.membership))
            || done.details.get("iceberg_snapshot_id")
                != Some(&closure.projection.snapshot_id.to_string())
        {
            return Ok(None);
        }
        Ok(Some(closure.projection))
    }
    pub(super) fn compaction_cell(&mut self, key: Vec<u8>) -> io::Result<Option<Cell>> {
        match self.source(key)? {
            Some(SourceCell::CompactionPage(cell)) => Ok(Some(*cell)),
            None if !self.exhausted => Ok(None),
            _ => Err(err("incomplete compaction observation")),
        }
    }
    pub(super) fn compaction_run(
        &mut self,
        id: &PageId,
        owner: &DdlExecutionOwner,
    ) -> io::Result<Option<Box<Run>>> {
        let Some(run) = self.open_compaction(id)? else {
            return Ok(None);
        };
        Ok((run.fence() == owner.fence
            && run.detail("compaction_owner_id") == owner.owner_id
            && run.detail("compaction_owner_incarnation") == owner.owner_incarnation)
            .then_some(run))
    }
    pub(super) fn open_compaction(&mut self, id: &PageId) -> io::Result<Option<Box<Run>>> {
        let key = run_key(self.generation, &id.run).map_err(err)?;
        let Some(MaintenanceCell::Run(run)) = self.maintenance_cell(key)? else {
            return Ok(None);
        };
        Ok((run.worker && run.run == id.run && run.table == id.table && run.epoch == id.epoch
            && run.terminal.is_none()).then_some(run))
    }

    pub(super) fn paimon_retirable_run(&mut self,id:&PageId)->io::Result<Option<Box<Run>>>{
        let Some(MaintenanceCell::Run(run))=self.maintenance_cell(run_key(self.generation,&id.run).map_err(err)?)?
            else{return Ok(None);};
        if !run.worker
            || run.run != id.run
            || run.table != id.table
            || run.epoch != id.epoch
            || !run.before.starts_with("paimon-publication-v1:")
            || run.terminal.as_ref().is_some_and(|t| !crate::source::maintenance::paimon_abandoned(t))
        {
            return Ok(None);
        }
        Ok(Some(run))
    }

    /// The table lease alone does not authorize creating a physical attempt.
    /// The active page, run and assigning owner are compared at dispatch too.
    pub(super) fn compaction_dispatch(
        &mut self,
        id: &PageId,
        group: u64,
        intent: &TaskWindowIntent,
        target: &MetaScopeRoute,
        now: InstantValue,
    ) -> io::Result<bool> {
        let Some((route, _)) = self.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
            return Ok(false);
        };
        if route.group_id != target.group_id
            || route.cluster_incarnation != target.cluster_incarnation
            || !self.current_scope_clock(SECURITY_SOURCE_PUBLICATION_SCOPE, now)?
        {
            return Ok(false);
        }
        let key = id.key(self.generation, None).map_err(err)?;
        let planning = PageId::is_planning(&intent.identity);
        if planning || PageId::is_finalization(&intent.identity) {
            if planning && self.compaction_cell(key)?.is_some() {
                return Ok(false);
            }
            let Some(run) = self.open_compaction(id)? else {
                return Ok(false);
            };
            let fence = intent.action.owner_fence();
            let Some(ms) = run.detail("compaction_deadline_ms").parse::<i64>().ok().filter(|ms| *ms > 0) else {
                return Ok(false);
            };
            let deadline = InstantValue {
                epoch_second: ms / 1000,
                nano: (ms % 1000) as u32 * 1_000_000,
            };
            if deadline <= now || run.fence() != fence.fencing_token
                || run.detail("compaction_owner_id") != fence.owner_id
                || run.detail("compaction_owner_incarnation") != fence.owner_incarnation
            {
                return Ok(false);
            }
            if !planning {
                let role = u8::try_from(group).map_err(err)?;
                let Some(assignment) = super::apply::compaction::lance::active(self, id, role)? else {
                    return Ok(false);
                };
                if assignment.deadline <= now || assignment.deadline > deadline {
                    return Ok(false);
                }
                return Ok(match &intent.action {
                    TaskWindowAction::Open {
                        plan_roster_sha256, roster_manifest, participant_set_sha256, expires_at, ..
                    } => {
                        *plan_roster_sha256 == assignment.seal_sha256
                            && *plan_roster_sha256 == roster_manifest.content_sha256
                            && *participant_set_sha256 == assignment.worker_incarnation_sha256
                            && *expires_at == assignment.deadline
                    }
                    TaskWindowAction::Reserve { task_id, .. } => task_id == &assignment.task_id,
                    TaskWindowAction::Dispatch {
                        task_id, worker: Some(worker), worker_incarnation_sha256, plan_roster_sha256, ..
                    } => {
                        task_id == &assignment.task_id
                            && worker.worker_id == assignment.worker_id
                            && *worker_incarnation_sha256 == assignment.worker_incarnation_sha256
                            && *plan_roster_sha256 == assignment.seal_sha256
                    }
                    _ => false,
                });
            }
            return Ok(match &intent.action {
                TaskWindowAction::Open { plan_roster_sha256, roster_manifest, .. } => {
                    *plan_roster_sha256 == roster_manifest.content_sha256
                }
                TaskWindowAction::Reserve { task_id, .. } | TaskWindowAction::Dispatch { task_id, .. } => {
                    task_id == &format!("lance-recorded-planning-{}", uuid(&id.run))
                }
                _ => false,
            });
        }
        let Some(Cell::Page { value, owner, .. }) = self.compaction_cell(key)? else {
            return Ok(false);
        };
        let fence = intent.action.owner_fence();
        if value.settled.is_some()
            || fence.owner_id != owner.owner_id
            || fence.owner_incarnation != owner.owner_incarnation
            || fence.fencing_token != owner.fence
            || self.compaction_run(id, &owner)?.is_none()
        {
            return Ok(false);
        }
        let Some(attempt) = group
            .checked_sub(id.ordinal)
            .and_then(|n| value.attempts.get(n as usize))
        else {
            return Ok(false);
        };
        Ok(match &intent.action {
            TaskWindowAction::Open {
                plan_roster_sha256,
                roster_manifest,
                ..
            } => *plan_roster_sha256 == roster_manifest.content_sha256,
            TaskWindowAction::Reserve { task_id, .. }
            | TaskWindowAction::Dispatch { task_id, .. } => {
                task_id == &format!("compact-{}", uuid(attempt))
            }
            _ => false,
        })
    }
    pub(super) fn compaction_authority(
        &mut self,
        intent: &Intent,
        target: &MetaScopeRoute,
        now: InstantValue,
    ) -> io::Result<Option<InstantValue>> {
        let claim = match &intent.action {
            Action::Publish(v) => v.claim,
            Action::Paimon(v) => v.claim,
            Action::ConfirmTail(_, claim, _) | Action::SettleTail(_, claim, _) => Some(*claim),
            Action::Objects(_, _, claim) => *claim,
            _ => None,
        };
        if let Some(lease) = claim {
            let id = intent.id();
            let candidate=if matches!(&intent.action,Action::Paimon(v) if matches!(v.record.value,meta_protocol::source::compaction::paimon::Evidence::Abandon)){
                self.paimon_retirable_run(id)?
            }else{self.open_compaction(id)?};
            let Some(run)=candidate else{
                return Ok(None);
            };
            let owner = &intent.owner;
            let Some(expires) = self.coordinator_owner_purpose(
                owner.coordinator_certificate_sha256,
                owner.coordinator_enrollment_revision,
                &owner.owner_id,
                &owner.owner_incarnation,
                target,
                now,
                CoordinatorPurpose::ExistingExecutionRead,
            )?
            else {
                return Ok(None);
            };
            let Some((_, a)) = self.execution_anchor(&owner.execution_id, |a| {
                a.owner_id == owner.owner_id && a.owner_incarnation == owner.owner_incarnation
            })?
            else {
                return Ok(None);
            };
            if a.retired
                || a.quality_parent.is_some()
                || a.coordinator_work_pending()
                || a.anchor.expires_at <= now
                || a.anchor.acquired_at > now
                || a.query_tenant.as_deref() != Some(run.tenant.as_str())
                || a.recovery_drain_state != 1
                || a.anchor.fencing_token != owner.fence
                || owner.fence <= run.fence()
                || lease.epoch <= run.epoch
            {
                return Ok(None);
            }
            let mut key = b"PANGROVA-ICEBERG-RECOVERY-V1\0".to_vec();
            key.extend(id.run);
            key.extend(owner.fence.to_be_bytes());
            if lease.attempt != meta_common::digest::sha256(&key)[..16]
                || !self.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
            {
                return Ok(None);
            }
            let purpose = meta_protocol::execution::owner::LeadershipPurpose::TableMaintenance {
                table_id: id.table,
                attempt_id: lease.attempt,
            };
            let Some(term) = self.leadership(target, purpose, lease.epoch, now)? else {
                return Ok(None);
            };
            let process = term.holder.identity;
            if process.coordinator_id != owner.owner_id
                || process.incarnation != owner.owner_incarnation
            {
                return Ok(None);
            }
            return Ok(Some(
                expires.min(a.anchor.expires_at).min(term.valid_through),
            ));
        }
        let Some(anchor) = self.ddl_owner(&intent.owner, target, now)? else {
            return Ok(None);
        };
        let id = intent.id();
        let Some(run) = self.compaction_run(id, &intent.owner)? else {
            return Ok(None);
        };
        if !self.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
            || anchor.anchor.coordinator_work_pending()
            || anchor.anchor.query_tenant.as_deref() != Some(run.tenant.as_str())
        {
            return Ok(None);
        }
        let expires = anchor
            .member_expires_at
            .min(anchor.anchor.anchor.expires_at);
        // A worker result may be recorded while draining, but no new issuance
        // or cursor advancement is legal under a superseded table lease.
        if matches!(&intent.action, Action::Report(_)) {
            return Ok(Some(expires));
        }
        let purpose = id.term();
        let Some(term) = self.leadership(target, purpose, id.epoch, now)? else {
            return Ok(None);
        };
        let process = term.holder.identity;
        if process.coordinator_id != intent.owner.owner_id
            || process.incarnation != intent.owner.owner_incarnation
        {
            return Ok(None);
        }
        Ok(Some(expires.min(term.valid_through)))
    }
}
pub fn read_compaction_page(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &Query,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Option<Vec<u8>>>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let key = if let Some(part)=query.lance_part {
        if query.objects || query.group.is_some() || query.paimon_part.is_some() || query.preparation_kind!=0 {return Ok(None)}
        meta_protocol::source::compaction::lance::part_key(generation,&query.id,part)
    } else if query.preparation_kind != 0 {
        if query.preparation_kind > 2 || query.group.is_some() || query.objects || query.paimon_part.is_some()
                || query.preparation_kind == 1 && query.id.ordinal != 0 { return Ok(None); }
        meta_protocol::source::compaction::preparation::key(generation,&query.id,query.preparation_kind==1)
    } else if let Some(part) = query.paimon_part {
        if query.objects || query.group.is_some() {
            return Ok(None);
        }
        meta_protocol::source::compaction::paimon::part_key(generation, &query.id, part)
    } else if query.objects {
        query.id.objects_key(generation, query.group)
    } else {
        query.id.key(generation, query.group)
    }
    .map_err(err)?;
    let cell = selected.compaction_cell(key)?;
    if selected.exhausted {
        return Ok(None);
    }
    match cell {
        None | Some(Cell::Expected(_)) => Ok(Some(None)),
        Some(c) => Ok(Some(Some(c.bytes().map_err(err)?))),
    }
}
