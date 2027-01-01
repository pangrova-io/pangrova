// SPDX-License-Identifier: Apache-2.0
//! All maintenance writes require the live issuing process. A table term and
//! the selected execution must both belong to that process at the apply cut.
mod status;
pub(super) use status::latest as latest_compaction_page;
mod index_work;
pub(in crate::source) mod native_retirement;
mod native_drop_discovery;
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::{LeadershipPurpose, LeadershipTerm},
    root::directory::EXECUTION_OWNER_SCOPE,
    source::{
        compaction::uuid,
        maintenance::{self as model, Action, Cell, Intent, Query},
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{ScanStart, StateFamily};

impl Selected<'_, '_> {
    pub(super) fn maintenance_cell(&mut self, key: Vec<u8>) -> io::Result<Option<Cell>> {
        match self.source(key)? {
            Some(SourceCell::TableMaintenance(cell)) => Ok(Some(*cell)),
            None if !self.exhausted => Ok(None),
            _ => Err(err("unavailable maintenance preimage")),
        }
    }
    pub(super) fn maintenance_authority(
        &mut self,
        i: &Intent,
        target: &MetaScopeRoute,
        now: InstantValue,
    ) -> io::Result<Option<InstantValue>> {
        let purpose = if matches!(i.action, Action::Finish { .. }) {
            CoordinatorPurpose::ExistingExecutionRead
        } else {
            CoordinatorPurpose::NewQuery
        };
        let Some(mut until) = self.coordinator_owner_purpose(
            i.certificate,
            i.enrollment,
            &i.actor,
            &i.incarnation,
            target,
            now,
            purpose,
        )?
        else {
            return Ok(None);
        };
        let stored;
        let (run, recovery) = match &i.action {
            Action::Policy(_) => return Ok(Some(until)),
            Action::Admit(v) => (v.as_ref(), None),
            Action::ProtectedBlob {run, ..} => {
                let Some(Cell::Run(original)) =
                    self.maintenance_cell(model::run_key(self.generation,run).map_err(err)?)?
                    else { return Ok(None); };
                if original.run != *run || original.terminal.is_some() || original.operation != 4
                    || original.worker { return Ok(None); }
                stored=original;
                (stored.as_ref(),None)
            }
            Action::Finish {
                run,
                admission,
                recovery,
                ..
            } => {
                let Some(Cell::Run(v)) =
                    self.maintenance_cell(model::run_key(self.generation, run).map_err(err)?)?
                else {
                    return Ok(None);
                };
                if meta_common::digest::sha256(&v.admission().map_err(err)?) != *admission {
                    return Ok(None);
                }
                stored = v;
                (stored.as_ref(), *recovery)
            }
        };
        let Some((route, _)) = self.active_route(EXECUTION_OWNER_SCOPE)? else {
            return Ok(None);
        };
        if route.group_id != target.group_id
            || route.cluster_incarnation != target.cluster_incarnation
            || !self.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
        {
            return Ok(None);
        }
        let term = LeadershipPurpose::TableMaintenance {
            table_id: run.table,
            attempt_id: run.run,
        };
        if run.worker {
            let Some((_, a)) = self.execution_anchor(&uuid(&run.run), |a| {
                a.owner_id == i.actor && a.owner_incarnation == i.incarnation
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
            {
                return Ok(None);
            }
            until = until.min(a.anchor.expires_at);
            if let Some(token) = recovery {
                if a.recovery_drain_state != 1 || a.anchor.fencing_token != token || token <= run.fence() {
                    return Ok(None);
                }
                // Releasing a table lease removes its slot. The checked absence
                // participates in the same compare batch as the original run.
                let Some(raw) = self.get(term.key(self.generation).map_err(err)?)? else {
                    return Ok((!self.exhausted).then_some(until));
                };
                let (revision, current) =
                    LeadershipTerm::decode_slot(&raw, term.clone()).map_err(err)?;
                prior(revision, self.previous)?;
                let Some(current) = current else {
                    return Ok(None);
                };
                if current.epoch < run.epoch
                    || current.epoch == run.epoch
                        && (current.purpose != term
                            || !current.released && current.expires_at > now)
                {
                    return Ok(None);
                }
                return Ok(Some(until));
            }
            if a.recovery_drain_state != 0
                || a.anchor.fencing_token != run.fence()
                || i.actor != run.detail("compaction_owner_id")
                || i.incarnation != run.detail("compaction_owner_incarnation")
            {
                return Ok(None);
            }
        } else if recovery.is_some() {
            return Ok(None);
        }
        let Some(holder) = self.leadership(target, term, run.epoch, now)? else {
            return Ok(None);
        };
        if i.actor != holder.holder.identity.coordinator_id
            || i.incarnation != holder.holder.identity.incarnation
        {
            return Ok(None);
        }
        Ok(Some(until.min(holder.valid_through)))
    }
}

pub fn read_table_maintenance(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &Query,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider:&rustls::crypto::CryptoProvider,
) -> io::Result<Option<Option<Vec<u8>>>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let key = match query {
        Query::Run(id) | Query::WorkerStatus(id) => model::run_key(generation, id),
        Query::Policy(id) => model::policy_key(generation, id),
        Query::Summary(id) => model::summary_key(generation, id),
        Query::IndexCommits(after, limit) => return index_work::page(&mut selected,*after,*limit).map(|v|Some(Some(v))),
        Query::NativeIndexSealedAudit(a)=>return native_retirement::audit(&mut selected,route,certificate,a,now),
        Query::NativeIndexRetirementDiscovery(search)=>return native_drop_discovery::page(&mut selected,route,certificate,search,now,provider).map(|v|v.map(Some)),
        Query::NativeIndexRetirement(lookup) => return native_retirement::read(&mut selected,route,certificate,lookup,now).map(|v|v.map(Some)),
        Query::TextCommitHolder(table,i)=>return super::apply::index_text_commit::locate(&mut selected,route,certificate,*table,i,now),
        Query::IndexCommitHolder(intent) => return index_work::holder(&mut selected,route,certificate,intent,now).map(Some),
        Query::Expired(after, limit) => {
            return expired(&mut selected, *after, *limit, now).map(|v| Some(Some(v)))
        }
    }
    .map_err(err)?;
    let Some(row) = selected.maintenance_cell(key)? else {
        return Ok(Some(None));
    };
    if let Query::WorkerStatus(id) = query {
        return status::read(&mut selected, *id, row, now).map(Some);
    }
    let mut bytes = Vec::new();
    row.append(&mut bytes).map_err(err)?;
    Ok(Some(Some(bytes)))
}

fn expired(
    selected: &mut Selected<'_, '_>,
    after: Option<[u8; 16]>,
    limit: u32,
    now: InstantValue,
) -> io::Result<Vec<u8>> {
    if !(1..=64).contains(&limit) {
        return Err(err("invalid maintenance page"));
    }
    let g = selected.generation;
    let mut start = model::worker_prefix(g).map_err(err)?;
    let mut stop = start.clone();
    stop.push(0xff);
    stop.extend([0xff; 16]);
    if let Some(after) = after {
        start.extend(after);
    }
    let page = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Exclusive(&start),
            Some(&stop),
        )
        .map_err(err)?
        .next_page(
            (limit as usize).min(selected.max_records / 4),
            selected.max_bytes,
        )
        .map_err(err)?;
    if page.has_more && page.records.is_empty() {
        return Err(err("maintenance scan did not advance"));
    }
    let mut last = [0; 16];
    let mut ids = Vec::new();
    for row in page.records {
        let Some(Cell::Worker(id, _)) = selected.maintenance_cell(row.key)? else {
            return Err(err("missing worker run pointer"));
        };
        let Some(Cell::Run(run)) =
            selected.maintenance_cell(model::run_key(g, &id).map_err(err)?)?
        else {
            return Err(err("missing worker run"));
        };
        if !run.worker || run.run != id {
            return Err(err("foreign worker run index"));
        }
        last = id;
        let Some((_, a)) = selected.execution_anchor(&uuid(&id), |_| true)? else {
            return Err(err("missing execution of retained worker run"));
        };
        if !a.retired && a.anchor.expires_at <= now {
            ids.extend(id);
        }
    }
    if selected.exhausted {
        return Err(err("incomplete maintenance discovery"));
    }
    let mut p = if page.has_more {
        last.to_vec()
    } else {
        vec![0; 16]
    };
    p.extend(ids);
    Ok(p)
}

pub(super) fn run_id(execution: &str) -> Option<[u8; 16]> {
    if execution.len() != 36 {
        return None;
    }
    let value = u128::from_str_radix(&execution.replace('-', ""), 16).ok()?.to_be_bytes();
    (value != [0; 16] && uuid(&value) == execution).then_some(value)
}

/// The selected run shares the apply batch with retirement. A recovered
/// execution can still owe publication even after its last task has drained.
pub(crate) fn permits_retirement(
    view: &ReadView<'_>,
    g: u64,
    before: u64,
    id: &str,
    mut batch: Option<&mut AtomicBatch>,
) -> io::Result<bool> {
    let Some(run) = run_id(id) else { return Ok(true); };
    let key = model::run_key(g, &run).map_err(err)?;
    let raw = view.read(Family::State, &key).map_err(err)?;
    if let Some(batch) = batch.as_deref_mut() {
        batch
            .compare(Family::State, &key, raw.as_deref())
            .map_err(err)?;
    }
    let Some(raw) = raw else { return Ok(true) };
    let (revision, SourceCell::TableMaintenance(cell)) = SourceCell::decode(&raw).map_err(err)?
    else {
        return Err(err("foreign maintenance index"));
    };
    prior(revision, before)?;
    let Cell::Run(row) = *cell else {
        return Err(err("invalid execution receipt"));
    };
    if row.run != run {
        return Err(err("foreign maintenance execution"));
    }
    if !row.worker { return Ok(true); }
    let Some(done) = &row.terminal else { return Ok(false); };
    if !unissued(done) && !paimon_abandoned(done) { return Ok(true); }
    // A fresh successor must reprove the inert original. Reading a predecessor's
    // terminal receipt alone cannot clear this generation's tenant charge.
    let key = Cell::Worker(run, None).key(g).map_err(err)?;
    let raw = view.read(Family::State, &key).map_err(err)?
        .ok_or_else(|| err("missing maintenance recovery index"))?;
    if let Some(batch) = batch {
        batch.compare(Family::State, &key, Some(&raw)).map_err(err)?;
    }
    let (revision, SourceCell::TableMaintenance(cell)) = SourceCell::decode(&raw).map_err(err)?
        else { return Err(err("invalid maintenance recovery index")); };
    prior(revision, before)?;
    let Cell::Worker(actual, Some(token)) = *cell else { return Ok(false); };
    let key = meta_protocol::state::authoritative_anchor_key(g, id).map_err(err)?;
    let raw = view.read(Family::State, &key).map_err(err)?
        .ok_or_else(|| err("missing maintenance recovery grant"))?;
    let (revision, grant) = meta_protocol::state::AnchorState::decode(&raw).map_err(err)?;
    prior(revision, before)?;
    Ok(actual == run && grant.anchor.execution_id == id && grant.anchor.fencing_token == token
        && token > row.fence() && grant.recovery_drain_state == 1)
}

pub(super) fn paimon_abandoned(done:&model::Terminal)->bool{
    done.state==2 && done.after.is_empty() && done.details.get("compaction_recovery").map(String::as_str)==Some(meta_protocol::source::compaction::paimon::ABANDONED)
}

pub(super) fn unissued(done: &model::Terminal) -> bool {
    matches!(done.details.get("compaction_recovery").map(String::as_str),
        Some("RETIRED_BEFORE_FIRST_WORKER" | "RETIRED_BEFORE_FIRST_PAGE"))
}
