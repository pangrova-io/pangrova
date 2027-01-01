// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    source::{
        compaction::{uuid, Action, Cell, Intent, Page},
        publication::DdlExecutionOwner,
    },
    task::window::*,
};
pub(in crate::source) mod lance;
mod membership;
mod preparation;
mod objects;
pub(in crate::source) mod paimon;
mod publish;
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

fn put(g: u64, revision: u64, row: Cell) -> Result<Change, PlanError> {
    let key = row.key(g).map_err(err)?;
    let value = SourceCell::CompactionPage(Box::new(row))
        .encode(revision)
        .map_err(err)?;
    Ok(Change::Put(key, value))
}

/// Read both the window root and its sole dispatch in this same Selected
/// transaction. Neither an ACK nor a caller's statement of release suffices.
fn window(
    selected: &mut Selected<'_, '_>,
    owner: &DdlExecutionOwner,
    page: &meta_protocol::source::compaction::PageId,
    group: u64,
    id: &[u8; 16],
    request: Option<&[u8; 32]>,
    settle: bool,
) -> Result<(), PlanError> {
    let identity = page.window(group).map_err(err)?;
    let g = selected.generation;
    let raw = selected
        .get(task_window_root_key(g, &identity).map_err(err)?)?
        .ok_or_else(conflict)?;
    let (at, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(at, selected.previous)?;
    if root.identity != identity
        || root.roster.expected_slots != 1
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.plan_roster_sha256 != root.roster.manifest.content_sha256
        || root.owner_fence.owner_id != owner.owner_id
        || root.owner_fence.owner_incarnation != owner.owner_incarnation
        || root.owner_fence.fencing_token != owner.fence
    {
        return Err(conflict());
    }
    let raw = selected
        .get(task_window_slot_key(g, &identity, 0).map_err(err)?)?
        .ok_or_else(conflict)?;
    let (at, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
    prior(at, selected.previous)?;
    let [attempt] = slot.attempts.as_slice() else {
        return Err(conflict());
    };
    let dispatch = attempt.dispatch.as_ref().ok_or_else(conflict)?;
    if slot.identity != identity
        || slot.slot_index != 0
        || slot.task_id != format!("compact-{}", uuid(id))
        || dispatch.task_id != slot.task_id
        || slot.sink != TaskWindowSinkContract::ExternalWrites
        || dispatch.worker.is_none()
        || dispatch.plan_roster_sha256 != root.roster.plan_roster_sha256
        || dispatch.worker_incarnation_sha256 != root.roster.participant_set_sha256
        || dispatch.request_checksum == [0; 32]
        || attempt.attempt_number != 1
        || attempt.attempt_id == [0; 16]
        || request.is_some_and(|digest| attempt.attempt_id != digest[..16])
    {
        return Err(conflict());
    }
    if settle {
        let terminal = attempt.terminal.as_ref().ok_or_else(conflict)?;
        if root.state != TaskWindowState::Complete
            || !root.released
            || root.credits_used != 0
            || root.coverage.bits != 1
            || terminal.winning_attempt_number != Some(1)
            || terminal.coverage.bits != 1
            || attempt.state != TaskWindowAttemptState::Completed
            || !attempt.credit_released
            || terminal.outcome != TaskWindowOutcome::Finished
            || terminal.drain_state != TaskWindowDrainState::Drained
            || terminal.output_manifest.is_none()
        {
            return Err(conflict());
        }
    } else if root.state != TaskWindowState::Open
        || root.released
        || root.coverage.bits != 0
        || attempt.state != TaskWindowAttemptState::Dispatched
        || attempt.credit_released
        || attempt.terminal.is_some()
    {
        return Err(conflict());
    }
    Ok(())
}

fn collect_stage_proof(
    selected: &mut Selected<'_, '_>,
    owner: &DdlExecutionOwner,
    page: &Page,
    range: std::ops::Range<usize>,
    verify_windows: bool,
) -> Result<Vec<u8>, PlanError> {
    let mut p = Vec::with_capacity(range.len() * 32);
    for n in range {
        let n = n as u64;
        let key = page
            .id
            .key(selected.generation, Some(page.id.ordinal + n))
            .map_err(err)?;
        let Some(Cell::Stage(stage)) = selected.compaction_cell(key)? else {
            return Err(conflict());
        };
        if !stage.matches(page) {
            return Err(conflict());
        }
        if verify_windows {
            window(
                selected,
                owner,
                &stage.id,
                stage.group,
                &stage.attempt,
                None,
                true,
            )?
        }
        p.extend(stage.original.content_sha256)
    }
    Ok(p)
}

fn settled_digest(
    selected: &mut Selected<'_, '_>,
    owner: &DdlExecutionOwner,
    page: &Page,
) -> Result<[u8; 32], PlanError> {
    let mut p = page.original.content_sha256.to_vec();
    if page.drain_chunks() == 0 {
        p.extend(collect_stage_proof(
            selected,
            owner,
            page,
            0..page.attempts.len(),
            true,
        )?);
    } else {
        for chunk in 0..page.drain_chunks() {
            let range = page.drain_range(chunk).ok_or_else(conflict)?;
            let proof = collect_stage_proof(selected, owner, page, range, false)?;
            let key = page.id.drain_key(selected.generation, chunk).map_err(err)?;
            let Some(Cell::Drains { digest, .. }) = selected.compaction_cell(key)? else {
                return Err(conflict());
            };
            if meta_common::digest::sha256(&proof) != digest {
                return Err(conflict());
            }
            p.extend(proof);
        }
    }
    Ok(meta_common::digest::sha256(&p))
}

impl Transition<'_> {
    pub(super) fn compaction(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some(until) = selected.compaction_authority(intent, &cmd.route, cmd.observed_at)?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let g = selected.generation;
        let revision = self.applied.index;
        let key = intent.id().key(g, None).map_err(err)?;
        let current = selected.compaction_cell(key)?;
        let mut changes = Vec::new();
        let mut entered_now = matches!(&intent.action,Action::Lance(v) if v.issued());
        if let Action::Issue(page) = &intent.action {
            changes.extend(preparation::issue(selected, page, matches!(&current, Some(Cell::Page { .. })), revision)?);
            for digest in &page.inventories {
                let index = Cell::Inventory {
                    page: page.id.clone(),
                    digest: *digest,
                };
                let key = index.key(g).map_err(err)?;
                match (selected.compaction_cell(key)?, &current) {
                    (Some(original), Some(Cell::Page { .. })) if original == index => (),
                    (None, None | Some(Cell::Expected(_))) => {
                        changes.push(put(g, revision, index)?)
                    }
                    _ => return Err(conflict()),
                }
            }
        }
        match (&intent.action, current) {
            (Action::Prepare(page), _) => changes.extend(preparation::append(selected,page,revision)?),
            (Action::Lance(v), Some(Cell::Page { .. })) => {
                changes.extend(lance::plan(selected,&intent.owner,v,&cmd.route,cmd.observed_at,revision)?)
            }
            (Action::Paimon(v), Some(Cell::Page { value, .. })) => {
                changes.extend(self.paimon_compaction(selected, &intent.owner, v, &value)?)
            }
            (Action::Publish(v), Some(Cell::Page { value, .. })) => changes.extend(
                self.publish_iceberg_compaction(selected, &intent.owner, v, &value, until)?,
            ),
            (Action::Objects(row, check, claim), page) => {
                if claim.is_some()
                    && selected
                        .compaction_cell(row.key(g).map_err(err)?)?
                        .is_none()
                {
                    return Err(conflict());
                }
                if let Some((change, started)) = objects::advance(
                    selected,
                    &intent.owner,
                    row,
                    *check,
                    page,
                    revision,
                    (cmd.observed_at, until),
                )? {
                    entered_now = started;
                    changes.push(change);
                }
            }
            (Action::Issue(page), None) if page.id.ordinal == 0 => {
                changes.push(put(
                    g,
                    revision,
                    Cell::Page {
                        value: page.clone(),
                        previous: None,
                        owner: intent.owner.clone(),
                    },
                )?);
            }
            (Action::Issue(page), Some(Cell::Expected(c))) if c.matches(page) => {
                let previous = c.previous;
                let mut prior = page.id.clone();
                prior.ordinal = previous;
                let Some(Cell::Page { value, owner, .. }) =
                    selected.compaction_cell(prior.key(g, None).map_err(err)?)?
                else {
                    return Err(conflict());
                };
                if value.settled.is_none()
                    || value.continuation() != Some(c)
                    || owner != intent.owner
                {
                    return Err(conflict());
                }
                changes.push(put(
                    g,
                    revision,
                    Cell::Page {
                        value: page.clone(),
                        previous: Some(previous),
                        owner,
                    },
                )?);
            }
            (
                action,
                Some(Cell::Page {
                    mut value,
                    previous,
                    owner,
                }),
            ) if owner == intent.owner
                || (value.continuation().is_none()
                    && matches!(action, Action::ConfirmTail(..) | Action::SettleTail(..))
                    && selected.compaction_run(&value.id, &owner)?.is_some()) =>
            {
                match action {
                    Action::Issue(page) => {
                        value.settled = None;
                        if &value != page {
                            return Err(conflict());
                        }
                    }
                    Action::Report(stage)|Action::ReportPaimon(stage,_) if stage.matches(&value) => {
                        if matches!(action,Action::Report(_)) && selected.compaction_run(&value.id,&owner)?
                                .is_some_and(|run|run.before.starts_with("paimon-publication-v1:")){return Err(conflict());}
                        if let Action::ReportPaimon(_,m)=action{
                            let run=selected.compaction_run(&value.id,&owner)?.ok_or_else(conflict)?;
                            let Some(Cell::Objects(physical,_))=selected.compaction_cell(value.id.objects_key(g,Some(stage.group)).map_err(err)?)?
                                else{return Err(conflict());};
                            let index=(stage.group-stage.id.ordinal) as usize;
                            if !matches!(physical.phase,meta_protocol::source::compaction::objects::Phase::Sealed(_))
                                || !physical.group.as_ref().is_some_and(|group|group.number==stage.group && group.attempt==stage.attempt)
                                || value.inventories.get(index)!=Some(&m.inventory) || !m.binds(stage)
                                || run.detail("compaction_input_files").parse::<u32>().ok().is_none_or(|max|m.input>max)
                                || run.detail("compaction_output_files").parse::<u32>().ok().is_none_or(|max|m.output>max)
                                || m.output as usize>physical.slots.len() {return Err(conflict());}
                            let original=Cell::Counts(m.clone());
                            match selected.compaction_cell(original.key(g).map_err(err)?)?{
                                Some(saved) if saved==original=>(),
                                None if value.settled.is_none()=>changes.push(put(g,revision,original)?),
                                _=>return Err(conflict()),
                            }
                        }
                        let key = stage.id.key(g, Some(stage.group)).map_err(err)?;
                        match selected.compaction_cell(key)? {
                            Some(Cell::Stage(original)) if &original == stage => (),
                            None if value.settled.is_none() => {
                                window(
                                    selected,
                                    &owner,
                                    &stage.id,
                                    stage.group,
                                    &stage.attempt,
                                    None,
                                    false,
                                )?;
                                changes.push(put(g, revision, Cell::Stage(stage.clone()))?);
                            }
                            _ => return Err(conflict()),
                        }
                    }
                    Action::Confirm(id, chunk) | Action::ConfirmTail(id, _, chunk)
                        if value.settled.is_none() =>
                    {
                        let range = value.drain_range(*chunk).ok_or_else(conflict)?;
                        let proof = collect_stage_proof(selected, &owner, &value, range, true)?;
                        let confirmed = Cell::Drains {
                            page: id.clone(),
                            chunk: *chunk,
                            digest: meta_common::digest::sha256(&proof),
                        };
                        match selected.compaction_cell(confirmed.key(g).map_err(err)?)? {
                            Some(original) if original == confirmed => (),
                            None => changes.push(put(g, revision, confirmed)?),
                            _ => return Err(conflict()),
                        }
                    }
                    Action::Settle(_, digest) | Action::SettleTail(_, _, digest)
                        if value.settled == Some(*digest) =>
                    {
                        ()
                    }
                    Action::Settle(_, digest) | Action::SettleTail(_, _, digest)
                        if value.settled.is_none()
                            && settled_digest(selected, &owner, &value)? == *digest =>
                    {
                        if let Some(next) = value.continuation() {
                            if selected
                                .compaction_cell(next.id.key(g, None).map_err(err)?)?
                                .is_some()
                            {
                                return Err(conflict());
                            }
                            changes.push(put(g, revision, Cell::Expected(next))?);
                        }
                        value.settled = Some(*digest);
                        changes.push(put(
                            g,
                            revision,
                            Cell::Page {
                                value,
                                previous,
                                owner,
                            },
                        )?);
                    }
                    _ => return Err(conflict()),
                }
            }
            _ => return Err(conflict()),
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::CompactionPage(intent.digest().map_err(err)?),
            },
        })
    }
}
