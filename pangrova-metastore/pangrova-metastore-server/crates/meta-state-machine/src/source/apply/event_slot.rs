// SPDX-License-Identifier: Apache-2.0
//! One exact external-write dispatch owns a private fragment. A late provider
//! receipt may close an already started effect, never authorize another write.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::event::slot::{self, Action, Command, Slot},
};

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
        if command.custody_only() {
            CoordinatorPurpose::ExistingExecutionRead
        } else {
            CoordinatorPurpose::NewQuery
        },
    )?
    else {
        return Ok(None);
    };
    if let Action::Commit(value)=&command.action {
        return Ok(super::event_posting::assignment(selected,command,value,target,now)?
            .map(|(cut,_)|(lease.min(cut),None)));
    }
    if let Action::Admit(task) = &command.action {
        let seal = task.original().map_err(err)?;
        let Some(owner) = seal.attempt.and_then(|a| a.execution_owner) else {
            return Ok(None);
        };
        if owner.owner_id != command.actor || owner.owner_incarnation != command.incarnation {
            return Ok(None);
        }
        let current = selected.source(task.key(selected.generation).map_err(err)?)?;
        if current
            .is_some_and(|v| !matches!(v,SourceCell::EventDispatch(original) if original==*task))
        {
            return Ok(None);
        }
        return Ok(super::event_dispatch::live(selected, task, target, now)?
            .map(|(until, _)| (until.min(lease), None)));
    }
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
    let Some(attempt) = seal.attempt else {
        return Ok(None);
    };
    let Some(owner) = attempt.execution_owner else {
        return Ok(None);
    };
    if owner.owner_id != command.actor || owner.owner_incarnation != command.incarnation {
        return Ok(None);
    }
    if command.custody_only() {
        return Ok(Some((lease, old)));
    }
    let key =
        meta_protocol::source::event::dispatch::key(selected.generation, &attempt.query_or_job_id)
            .map_err(err)?;
    let Some(SourceCell::EventDispatch(plan)) = selected.source(key)? else {
        return Ok(None);
    };
    if plan.owns(issue).is_err() {
        return Ok(None);
    }
    let permit = match &command.action {
        Action::Publish(value) => Some(value.as_ref()),
        Action::Terminal(result) => Some(&result.permit),
        _ => None,
    };
    if let Some(permit) = permit {
        let Some(cut) = super::event_posting::publisher(selected, &plan, permit, target, now)? else {
            return Ok(None);
        };
        return Ok(Some((lease.min(cut),old)));
    }
    let Some((cut, _)) = super::event_dispatch::live(selected, &plan, target, now)? else {
        return Ok(None);
    };
    let (seal, _) = issue.originals().map_err(err)?;
    let Some(until) = super::external_window::dispatch(
        selected,
        seal,
        issue.window(attempt.query_or_job_id),
        issue.fingerprint(),
        target,
        now,
    )?
    else {
        return Ok(None);
    };
    Ok((!selected.exhausted).then_some((lease.min(cut).min(until), old)))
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
        let applied_revision = self.applied.index;
        let changes = if let Action::Commit(value) = &intent.action {
            self.event_checkpoint(selected,intent,value)?
        } else if let Action::Admit(task) = &intent.action {
            let key = task.key(selected.generation).map_err(err)?;
            if selected.source(key.clone())?.is_some() {
                Vec::new()
            } else {
                vec![Change::Put(
                    key,
                    SourceCell::EventDispatch(task.clone())
                        .encode(applied_revision)
                        .map_err(err)?,
                )]
            }
        } else {
            fragment(selected, intent, old.as_deref(), applied_revision)?
        };
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, Action::Start | Action::Publish(_)),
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
fn fragment(
    selected: &mut Selected<'_, '_>,
    intent: &Command,
    old: Option<&Slot>,
    applied_revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let next = intent
        .apply(old)
        .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
    if let Action::Reserve(issue) = &intent.action {
        let mut inventory = slot::Inventory::default();
        let prefix = slot::prefix(selected.generation, &intent.fingerprint).map_err(err)?;
        let complete =
            selected.table_range::<SourceCell>(&prefix, slot::Inventory::LIMIT, |_, page| {
                for (_, value) in page.rows {
                    let SourceCell::EventSlot(existing) = value else {
                        return Err(err("invalid event task inventory"));
                    };
                    inventory.include(&existing.issue).map_err(err)?;
                }
                Ok(())
            })?;
        if !complete || selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        inventory
            .include(issue)
            .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
    }
    let changes = if old == Some(&next) {
        Vec::new()
    } else {
        vec![Change::Put(
            next.key(selected.generation).map_err(err)?,
            SourceCell::EventSlot(Box::new(next))
                .encode(applied_revision)
                .map_err(err)?,
        )]
    };
    Ok(changes)
}
