// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceCell, SourceSnapshotContext};
use meta_protocol::source::maintenance::{self as model, Cell, Run};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    fn maintenance_row(&mut self, id: &[u8; 16]) -> io::Result<Box<Run>> {
        if let SourceCell::TableMaintenance(cell) =
            self.source(model::run_key(self.generation, id).map_err(err)?)?
        {
            if let Cell::Run(run) = *cell {
                return Ok(run);
            }
        }
        Err(err("missing maintenance run"))
    }
    pub(super) fn check_maintenance(&mut self, cell: &Cell) -> io::Result<()> {
        let nil = [0; 16];
        match cell {
            Cell::Policy(_) => Ok(()),
            Cell::Worker(id, proof) => {
                let run = self.maintenance_row(id)?;
                if !run.worker || run.run != *id ||
                    run.terminal.as_ref().is_some_and(|t|crate::source::maintenance::unissued(t)||crate::source::maintenance::paimon_abandoned(t)) != proof.is_some() {
                    return Err(err("inconsistent maintenance recovery receipt"));
                }
                let Some(token) = proof else { return Ok(()); };
                let execution = meta_protocol::source::compaction::uuid(id);
                let key = meta_protocol::state::authoritative_anchor_key(self.generation, &execution).map_err(err)?;
                let raw = self.optional_raw(&key)?.ok_or_else(|| err("missing maintenance recovery owner"))?;
                let (revision, grant) = meta_protocol::state::AnchorState::decode(&raw).map_err(err)?;
                let done = run.terminal.as_ref().ok_or_else(|| err("missing unissued terminal"))?;
                if revision > self.applied || grant.anchor.execution_id != execution
                    || grant.query_tenant.as_deref() != Some(run.tenant.as_str())
                    || *token <= run.fence() || *token > grant.anchor.fencing_token
                    || grant.retired && *token != grant.anchor.fencing_token
                    || grant.recovery_drain_state != 1 || done.state != 2 || !done.after.is_empty() {
                    return Err(err("invalid unissued maintenance fence"));
                }
                let page = meta_protocol::source::compaction::PageId { table: run.table, run: *id,
                    epoch: run.epoch, ordinal: 0 };
                let key = page.key(self.generation, None).map_err(err)?;
                if crate::source::maintenance::paimon_abandoned(done) {
                    use meta_protocol::source::compaction::{Cell as C,paimon::{Evidence,retirement_key,ABANDONED}};
                    let mut details=run.details.clone();details.insert("compaction_recovery".into(),ABANDONED.into());
                    let row=self.source(retirement_key(self.generation,&page).map_err(err)?)?;
                    let SourceCell::CompactionPage(r)=row else{return Err(err("absent Paimon retirement"));};
                    let C::Paimon(record)=r.as_ref() else{return Err(err("foreign Paimon retirement"));};
                    details.insert("paimon_compaction_fingerprint".into(),meta_common::hex::encode_lower(&record.fingerprint));
                    if done.details!=details || record.id!=page || !matches!(record.value,Evidence::Retired(fence,_) if fence==*token){
                        return Err(err("missing exact retired Paimon successor"));
                    }
                    return Ok(());
                }
                let has_plan = self.optional_raw(&key)?.is_some();
                let expected = if has_plan { "RETIRED_BEFORE_FIRST_WORKER" } else { "RETIRED_BEFORE_FIRST_PAGE" };
                if done.details.get("compaction_recovery").map(String::as_str) != Some(expected)
                    || self.optional_raw(&page.objects_key(self.generation, None).map_err(err)?)?.is_some() {
                    return Err(err("unissued plan scope changed"));
                }
                if has_plan {
                    let SourceCell::CompactionPage(row) = self.source(key)? else {
                        return Err(err("missing recovered compaction page"));
                    };
                    if !matches!(*row, meta_protocol::source::compaction::Cell::Page { value, previous: None, owner }
                        if value.id == page && value.settled.is_none() && owner.execution_id == execution
                        && owner.owner_id == run.detail("compaction_owner_id") && owner.fence == run.fence()
                        && owner.owner_incarnation == run.detail("compaction_owner_incarnation")) {
                        return Err(err("invalid recovered compaction page"));
                    }
                }
                let (lo, hi) = meta_protocol::task::window::execution_roots_range(self.generation, &execution).map_err(err)?;
                let cursor = self.projected.partition_point(|(k,_)| k < &lo);
                if self.projected.get(cursor).is_some_and(|(k,_)| k < &hi) {
                    return Err(err("unexpected staged maintenance window"));
                }
                let range = self.view.state_cursor(meta_storage::StateFamily::State, meta_storage::ScanStart::Inclusive(&lo),
                    Some(&hi)).map_err(err)?.next_page(1, self.remaining_bytes).map_err(err)?;
                if !range.records.is_empty() || range.has_more {
                    return Err(err("unissued recovery has Worker windows"));
                }
                Ok(())
            },
            Cell::Run(run) => {
                let SourceCell::TableMaintenance(cell) =
                    self.source(model::summary_key(self.generation, &run.table).map_err(err)?)?
                else {
                    return Err(err("missing maintenance summary"));
                };
                let Cell::Summary(summary) = *cell else {
                    return Err(err("foreign maintenance summary"));
                };
                if run.previous != nil && self.maintenance_row(&run.previous)?.table != run.table
                    || (run.worker && run.terminal.is_none()) != (summary.pending == run.run)
                    || summary.operations[run.operation as usize] == nil
                    || run
                        .terminal
                        .as_ref()
                        .is_some_and(|t| summary.terminal[run.operation as usize] < t.time)
                {
                    return Err(err(
                        "maintenance predecessor, pending run or terminal index changed",
                    ));
                }
                if run.worker {
                    let key = Cell::Worker(run.run, None).key(self.generation).map_err(err)?;
                    if !matches!(self.source(key)?,SourceCell::TableMaintenance(c) if matches!(*c, Cell::Worker(id, _) if id == run.run))
                    {
                        return Err(err("missing worker execution index"));
                    }
                }
                Ok(())
            }
            Cell::Summary(summary) => {
                if self.maintenance_row(&summary.last)?.table != summary.table {
                    return Err(err("foreign maintenance head"));
                }
                for (n, id) in summary.operations.iter().enumerate() {
                    if *id == nil {
                        continue;
                    }
                    let record = self.maintenance_row(id)?;
                    if record.table != summary.table || record.operation as usize != n {
                        return Err(err("foreign maintenance operation index"));
                    }
                }
                for id in [summary.pending, summary.worker] {
                    if id == nil {
                        continue;
                    }
                    let run = self.maintenance_row(&id)?;
                    if !run.worker
                        || run.table != summary.table
                        || id == summary.pending && run.terminal.is_some()
                    {
                        return Err(err("invalid worker run index"));
                    }
                }
                Ok(())
            }
            _ => Err(err("orphan maintenance execution index")),
        }
    }
}
