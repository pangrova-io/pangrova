// SPDX-License-Identifier: Apache-2.0
//! One exact external-write dispatch owns a private fragment. A late provider
//! receipt may close an already started effect, never authorize another write.
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::{
        event::slot::{self, Action, Command, Issue, Slot},
        stream::checkpoint,
    },
    task::window::{
        self, TaskWindowAttemptState, TaskWindowRoot, TaskWindowSinkContract, TaskWindowSlot,
        TaskWindowState,
    },
    worker::WorkerLifecycle,
};

fn active_target(selected: &mut Selected<'_, '_>, issue: &Issue) -> io::Result<bool> {
    let Some(row) = crate::source::stream::head(selected, &issue.tenant, &issue.stream)? else {
        return Ok(false);
    };
    let identity = &row.identity;
    if row.suspended
        || row.epoch != issue.epoch
        || identity.subject.principal != issue.principal
        || identity.checkpoint != issue.checkpoint
    {
        return Ok(false);
    }
    let key = checkpoint::key(selected.generation, &issue.checkpoint).map_err(err)?;
    let Some(SourceCell::StreamCheckpoint(current)) = selected.source(key)? else {
        return Ok(false);
    };
    let (_, f) = issue.originals().map_err(err)?;
    if current.identity != *identity
        || current.provider != f.source_provider
        || current.incarnation != f.source_incarnation
        || !current.partitions.iter().any(|p| {
            p.topic == f.topic
                && p.partition == f.partition as u32
                && p.next <= f.first_offset as u64
        })
    {
        return Ok(false);
    }
    let target = &identity.table;
    let Some(acl) = load_acl(selected, &issue.tenant, &issue.principal)? else {
        return Ok(false);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    if view
        .require_active(&issue.principal, &issue.tenant)
        .is_err()
        || view.require_insert(&issue.principal, target).is_err()
        || !read::semantic::visible_catalog(selected, &issue.tenant, &target.catalog)?
    {
        return Ok(false);
    }
    let g = selected.generation;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &target.catalog).map_err(err)?)?
    else {
        return Ok(false);
    };
    if catalog.provider != "lance" || catalog.revision != issue.catalog_revision {
        return Ok(false);
    }
    let key = published::source_head_identity_key(g, target, &catalog.incarnation).map_err(err)?;
    let Some(SourceCell::EventHead(h)) = selected.source(key)? else {
        return Ok(false);
    };
    Ok(!selected.exhausted
        && h.source.table == *target
        && h.source.deployment_incarnation == catalog.incarnation
        && catalog
            .require_lance_source(
                target,
                &catalog.incarnation,
                catalog.revision,
                &h.source.dataset_uri,
            )
            .is_ok()
        && issue.require_base(&h).is_ok())
}

fn dispatch(
    selected: &mut Selected<'_, '_>,
    issue: &Issue,
    authority: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let (seal, _) = issue.originals().map_err(err)?;
    let Some(attempt) = seal.attempt else {
        return Ok(None);
    };
    let Some(owner) = attempt.execution_owner else {
        return Ok(None);
    };
    let Some(peer) = attempt.worker_execution_identity else {
        return Ok(None);
    };
    let Some((execution, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    let Some((workers, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(None);
    };
    if execution.group_id != authority.group_id
        || workers.group_id != authority.group_id
        || execution.authority_epoch != attempt.control_epoch
    {
        return Ok(None);
    }
    let Some(anchor) = selected.original_execution_anchor(
        &attempt.query_or_job_id,
        &owner.owner_id,
        &owner.owner_incarnation,
        owner.fencing_token as i64,
    )?
    else {
        return Ok(None);
    };
    let id = issue.window(attempt.query_or_job_id);
    let g = selected.generation;
    let Some(raw) = selected.get(window::task_window_root_key(g, &id).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let (attempt_sha, worker_sha) = issue.participant().map_err(err)?;
    if root.identity != id
        || root.owner_fence.require_anchor(&anchor).is_err()
        || root.roster.expected_slots != 1
        || root.roster.plan_roster_sha256 != issue.fingerprint()
        || root.roster.participant_set_sha256 != worker_sha
        || root.state != TaskWindowState::Open
        || root.released
    {
        return Ok(None);
    }
    let Some(raw) = selected.get(window::task_window_slot_key(g, &id, 0).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let [entry] = slot.attempts.as_slice() else {
        return Ok(None);
    };
    let Some(sent) = &entry.dispatch else {
        return Ok(None);
    };
    let Some(endpoint) = &sent.worker else {
        return Ok(None);
    };
    if slot.identity != id
        || slot.task_id != attempt.task_id
        || slot.slot_index != 0
        || slot.sink != TaskWindowSinkContract::ExternalWrites
        || slot.roster_entry_sha256 != attempt_sha
        || entry.attempt_id != attempt_sha[..16]
        || entry.state != TaskWindowAttemptState::Dispatched
        || entry.credit_released
        || sent.worker_incarnation_sha256 != worker_sha
        || sent.task_id != attempt.task_id
        || sent.plan_roster_sha256 != issue.fingerprint()
        || !seal
            .canonical_request_checksum
            .is_some_and(|c| c.digest == sent.request_checksum)
    {
        return Ok(None);
    }
    let Some(member) = selected.registered_worker_by_id(&endpoint.worker_id, now)? else {
        return Ok(None);
    };
    let identity = &member.fence.identity;
    if !endpoint.matches(&member.registration)
        || identity.incarnation_id != peer.incarnation_id
        || identity.admission_domain_id != peer.admission_domain_id
        || member.lifecycle != WorkerLifecycle::Ready
    {
        return Ok(None);
    }
    let deadline = InstantValue {
        epoch_second: (seal.deadline_epoch_ms / 1000) as i64,
        nano: (seal.deadline_epoch_ms % 1000) as u32 * 1_000_000,
    };
    let until = deadline
        .min(root.expiry)
        .min(anchor.anchor.expires_at)
        .min(member.expires_at);
    Ok((until > now).then_some(until))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    command: &Command,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, Option<Box<Slot>>)>> {
    let Some(lease) = selected.coordinator_owner_purpose(
        command.certificate,
        command.enrollment,
        &command.actor,
        &command.incarnation,
        target,
        now,
        CoordinatorPurpose::ExistingExecutionRead,
    )?
    else {
        return Ok(None);
    };
    let old = match selected.source(
        slot::key(
            selected.generation,
            &command.fingerprint,
            &command.template_sha256,
        )
        .map_err(err)?,
    )? {
        Some(SourceCell::EventSlot(v)) => Some(v),
        None => None,
        _ => return Err(err("unexpected event slot owner")),
    };
    let issue = match (&command.action, &old) {
        (_, Some(slot)) => &slot.issue,
        (Action::Reserve(issue), None) => issue.as_ref(),
        _ => return Ok(None),
    };
    if selected.exhausted || !command.matches(issue) {
        return Ok(None);
    }
    let (seal, _) = issue.originals().map_err(err)?;
    let Some(owner) = seal.attempt.and_then(|a| a.execution_owner) else {
        return Ok(None);
    };
    if owner.owner_id != command.actor || owner.owner_incarnation != command.incarnation {
        return Ok(None);
    }
    if command.custody_only() {
        return Ok(Some((lease, old)));
    }
    let Some(term) = selected.leadership(
        target,
        LeadershipPurpose::MaintenanceControl,
        issue.term,
        now,
    )?
    else {
        return Ok(None);
    };
    if term.holder.identity.coordinator_id != command.actor
        || term.holder.identity.incarnation != command.incarnation
        || !active_target(selected, issue)?
    {
        return Ok(None);
    }
    let Some(until) = dispatch(selected, issue, target, now)? else {
        return Ok(None);
    };
    Ok((!selected.exhausted).then_some((lease.min(term.valid_through).min(until), old)))
}

impl Transition<'_> {
    pub(super) fn event_slot(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, old)) = authorize(selected, intent, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let next = intent
            .apply(old.as_deref())
            .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
        if let Action::Reserve(issue) = &intent.action {
            let mut inventory = slot::Inventory::default();
            let prefix = slot::prefix(selected.generation, &intent.fingerprint).map_err(err)?;
            let complete = selected.table_range::<SourceCell>(
                &prefix,
                slot::Inventory::LIMIT,
                |_, page| {
                    for (_, value) in page.rows {
                        let SourceCell::EventSlot(existing) = value else {
                            return Err(err("invalid event task inventory"));
                        };
                        inventory.include(&existing.issue).map_err(err)?;
                    }
                    Ok(())
                },
            )?;
            if !complete || selected.exhausted {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
            }
            inventory
                .include(issue)
                .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
        }
        let applied_revision = self.applied.index;
        let changes = if old.as_deref() == Some(&next) {
            Vec::new()
        } else {
            vec![Change::Put(
                next.key(selected.generation).map_err(err)?,
                SourceCell::EventSlot(Box::new(next))
                    .encode(applied_revision)
                    .map_err(err)?,
            )]
        };
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, Action::Start),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::EventSlot(
                    cmd.operation_id
                        .as_slice()
                        .try_into()
                        .map_err(|_| err("invalid event slot operation"))?,
                ),
            },
        })
    }
}
