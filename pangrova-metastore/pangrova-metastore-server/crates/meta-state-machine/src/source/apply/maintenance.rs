// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::{
    compaction::{self, PageId},
    maintenance::{self as model, Action, Cell, Intent, Run, Summary},
};
use meta_storage::{ScanStart, StateFamily};
mod protected_blob;
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

fn summary(selected: &mut Selected<'_, '_>, table: [u8; 16]) -> Result<Summary, PlanError> {
    match selected
        .maintenance_cell(model::summary_key(selected.generation, &table).map_err(err)?)?
    {
        Some(Cell::Summary(s)) => Ok(*s),
        None => Ok(Summary {
            table,
            ..Default::default()
        }),
        _ => Err(conflict()),
    }
}

fn no_windows(selected: &Selected<'_, '_>, run: &Run) -> Result<bool, PlanError> {
    let (lo, hi) = meta_protocol::task::window::execution_roots_range(
        selected.generation,
        &compaction::uuid(&run.run),
    )
    .map_err(err)?;
    let first = selected
        .view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?
        .next_page(1, selected.max_bytes)
        .map_err(err)?;
    Ok(first.records.is_empty() && !first.has_more)
}

pub(super) fn terminal_allowed(
    selected: &mut Selected<'_, '_>,
    run: &Run,
    recovery: bool,
    success: bool,
) -> Result<bool, PlanError> {
    if !run.worker {
        return Ok(!recovery);
    }
    let mut id = PageId {
        table: run.table,
        run: run.run,
        epoch: run.epoch,
        ordinal: 0,
    };
    // A settled rewrite is not a finalizer exit. A generic failure must not
    // release a table while either private Worker can still write or observe.
    if !recovery && !success {
        let key = id.objects_key(selected.generation, None).map_err(err)?;
        if let Some(compaction::Cell::Objects(row, _)) = selected.compaction_cell(key)? {
            if row.phase.lance() && !super::compaction::lance::custody::failure_permitted(selected, run, &row)? {
                return Ok(false);
            }
        }
    }
    // Window roots survive release, including Lance planning windows. Group
    // ledgers and stages require their window at admission. An unsettled
    // first page alone is a durable plan, never evidence of Worker exit.
    if recovery && (success || !no_windows(selected, run)?
        || selected.compaction_cell(id.objects_key(selected.generation, None).map_err(err)?)?.is_some()) {
        return Ok(false);
    }
    loop {
        let key = id.key(selected.generation, None).map_err(err)?;
        match selected.compaction_cell(key)? {
            None if id.ordinal == 0 => return Ok(!success && (recovery || no_windows(selected, run)?)),
            Some(compaction::Cell::Page { value, previous, owner }) if recovery => {
                return Ok(value.id == id && previous.is_none() && value.settled.is_none()
                    && owner.execution_id == compaction::uuid(&run.run)
                    && owner.owner_id == run.detail("compaction_owner_id")
                    && owner.owner_incarnation == run.detail("compaction_owner_incarnation")
                    && owner.fence == run.fence());
            }
            Some(compaction::Cell::Page { value, .. })
                if !recovery && value.id == id && value.settled.is_some() =>
            {
                let Some(next) = value.continuation() else {
                    return Ok(true);
                };
                if next.id.ordinal <= id.ordinal {
                    return Err(conflict());
                }
                id = next.id;
            }
            _ => return Ok(false),
        }
    }
}

pub(super) fn finish(
    selected: &mut Selected<'_, '_>,
    mut old: Box<Run>,
    terminal: &model::Terminal,
    recovery: bool,
) -> Result<Vec<Cell>, PlanError> {
    let mut cells = Vec::new();
    if recovery != crate::source::maintenance::unissued(terminal)
        || old.terminal.is_some()
        || terminal.time < old.started
        || old
            .details
            .iter()
            .any(|(k, v)| terminal.details.get(k) != Some(v))
        || !terminal_allowed(selected, &old, recovery, terminal.state == 1)?
    {
        return Err(conflict());
    }
    let mut summary = summary(selected, old.table)?;
    if old.worker {
        if summary.pending != old.run {
            return Err(conflict());
        }
        summary.pending = [0; 16];
    }
    let time = &mut summary.terminal[old.operation as usize];
    *time = (*time).max(terminal.time);
    old.terminal = Some(terminal.clone());
    cells.push(Cell::Summary(Box::new(summary)));
    cells.push(Cell::Run(old));
    Ok(cells)
}
impl Transition<'_> {
    pub(super) fn maintenance(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if selected
            .maintenance_authority(intent, &cmd.route, cmd.observed_at)?
            .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let g = selected.generation;
        let mut cells = Vec::new();
        match &intent.action {
            Action::ProtectedBlob {run,table,catalog_incarnation,catalog_revision,authorization_revision} => {
                protected_blob::require_all_protected(selected, &intent.actor, run, table, catalog_incarnation,
                    *catalog_revision, *authorization_revision, cmd.observed_at)?;
            }
            Action::Policy(value) => {
                if let Some(Cell::Policy(old)) =
                    selected.maintenance_cell(model::policy_key(g, &value.table).map_err(err)?)?
                {
                    if value.time <= old.time && *value != old {
                        return Err(conflict());
                    }
                }
                cells.push(Cell::Policy(value.clone()));
            }
            Action::Admit(run) => {
                // Only the Lance controlled SQL path records retention arguments. Validate its
                // durable invocation before accepting a run; never accept a caller's separate bounds.
                if run.details.keys().any(|k| k.starts_with("retention_arg")) {
                    meta_protocol::source::lance::retention::Window::for_run(run, &intent.actor)
                        .map_err(|_| conflict())?;
                }
                if selected
                    .maintenance_cell(model::run_key(g, &run.run).map_err(err)?)?
                    .is_some()
                {
                    return Err(conflict());
                }
                let mut summary = summary(selected, run.table)?;
                let mut original = run.clone();
                original.previous = summary.last;
                summary.last = run.run;
                summary.operations[run.operation as usize] = run.run;
                if summary.pending != [0; 16] {
                    return Err(conflict());
                }
                if run.worker {
                    let index = Cell::Worker(run.run, None);
                    if selected
                        .maintenance_cell(index.key(g).map_err(err)?)?
                        .is_some()
                    {
                        return Err(conflict());
                    }
                    summary.worker = run.run;
                    summary.pending = run.run;
                    cells.push(index);
                }
                cells.push(Cell::Summary(Box::new(summary)));
                cells.push(Cell::Run(original));
            }
            Action::Finish {
                run,
                terminal,
                recovery,
                ..
            } => {
                let Some(Cell::Run(old)) =
                    selected.maintenance_cell(model::run_key(g, run).map_err(err)?)?
                else {
                    return Err(conflict());
                };
                // Only the Paimon original owner/slot cut can produce this terminal and its fenced proof.
                if terminal.details.get("compaction_recovery").is_some_and(|s|s==meta_protocol::source::compaction::paimon::ABANDONED){
                    return Err(conflict());
                }
                if old.worker && terminal.state != 2 {
                    let id = PageId {
                        run: old.run,
                        table: old.table,
                        epoch: old.epoch,
                        ordinal: 0,
                    };
                    if selected
                        .compaction_cell(id.objects_key(g, None).map_err(err)?)?
                        .is_some()
                    {
                        return Err(conflict());
                    }
                }
                if let Some(token) = recovery {
                    let id = PageId { run: old.run, table: old.table, epoch: old.epoch, ordinal: 0 };
                    let kind = if selected.compaction_cell(id.key(g, None).map_err(err)?)?.is_some() {
                        "RETIRED_BEFORE_FIRST_WORKER"
                    } else {
                        "RETIRED_BEFORE_FIRST_PAGE"
                    };
                    let mut expected = old.details.clone();
                    if expected.insert("compaction_recovery".into(), kind.into()).is_some()
                        || terminal.details != expected || !terminal.after.is_empty() || terminal.state != 2 {
                        return Err(conflict());
                    }
                    let pointer = Cell::Worker(old.run, Some(*token));
                    let Some(Cell::Worker(saved, fence)) = selected.maintenance_cell(pointer.key(g).map_err(err)?)? else {
                        return Err(conflict());
                    };
                    if saved != old.run || fence.is_some_and(|prior| prior > *token)
                        || old.terminal.is_some() != fence.is_some() {
                        return Err(conflict());
                    }
                    // Recheck the same immutable terminal under the replacement grant.
                    // Do not rewrite history or mutate the table's newer pending pointer.
                    if let Some(done) = &old.terminal {
                        if done != terminal || !terminal_allowed(selected, &old, true, false)? {
                            return Err(conflict());
                        }
                    } else {
                        cells.extend(finish(selected, old, terminal, true)?);
                    }
                    cells.push(pointer);
                } else {
                    cells.extend(finish(selected, old, terminal, false)?);
                }
            }
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let revision = self.applied.index;
        let changes = source_rows(
            g,
            revision,
            cells
                .into_iter()
                .map(|c| SourceCell::TableMaintenance(Box::new(c)))
                .collect(),
        )?;
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::TableMaintenance(intent.digest().map_err(err)?),
            },
        })
    }
}
