// SPDX-License-Identifier: Apache-2.0
//! Read-only observation. Only apply can settle or release an original.
use super::*;
use meta_protocol::{
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::compaction::{self, PageId},
    task::window::{task_window_root_key, task_window_slot_key, TaskWindowDrainState, TaskWindowRoot, TaskWindowSlot},
};

pub(super) fn read(
    selected: &mut Selected<'_, '_>,
    id: [u8; 16],
    row: Cell,
    now: InstantValue,
) -> io::Result<Option<Vec<u8>>> {
    let Cell::Run(run) = &row else { return Err(err("foreign maintenance selection")); };
    if run.run != id { return Err(err("foreign worker run")); }
    if !run.worker { return Ok(None); }
    let Some((route, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Err(err("unknown maintenance route"));
    };
    let origin = LeadershipPurpose::TableMaintenance { table_id: run.table, attempt_id: id };
    let live = selected.leadership(&route, origin, run.epoch, now)?.is_some_and(|term| {
        term.holder.identity.coordinator_id == run.detail("compaction_owner_id")
            && term.holder.identity.incarnation == run.detail("compaction_owner_incarnation")
    });
    let Some((_, a)) = selected.execution_anchor(&uuid(&id), |_| true)? else {
        return Err(err("missing maintenance grant"));
    };
    if a.query_tenant.as_deref() != Some(run.tenant.as_str()) || a.anchor.fencing_token < run.fence()
        || a.anchor.acquired_at > now || a.quality_parent.is_some() {
        return Err(err("inconsistent maintenance grant"));
    }
    let state = if a.retired { 4 } else if a.anchor.expires_at <= now { 3 }
        else if a.recovery_drain_state == 1 && a.anchor.fencing_token > run.fence() { 2 }
        else if a.recovery_drain_state == 0 && a.anchor.fencing_token == run.fence()
            && a.anchor.owner_id == run.detail("compaction_owner_id")
            && a.anchor.owner_incarnation == run.detail("compaction_owner_incarnation") { 1 }
        else { return Err(err("unrecognized execution replacement")); };
    let mut out = Vec::new();
    row.append(&mut out).map_err(err)?;
    out.extend([state, u8::from(live)]);
    let Some(page) = latest(selected, run)? else {
        out.push(0);
        return Ok(Some(out));
    };
    let mut issued = 0_u64;
    let mut drained = 0_u64;
    let mut settled = 0_u64;
    for (index, attempt) in page.attempts.iter().enumerate() {
        let ordinal = page.id.ordinal + index as u64;
        let identity = page.id.window(ordinal).map_err(err)?;
        let g = selected.generation;
        let Some(raw) = selected.get(task_window_root_key(g, &identity).map_err(err)?)? else {
            if selected.exhausted { return Err(err("truncated maintenance windows")); }
            continue;
        };
        let (rev, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
        prior(rev, selected.previous)?;
        if root.identity != identity || root.roster.expected_slots != 1
            || root.owner_fence.owner_id != run.detail("compaction_owner_id")
            || root.owner_fence.owner_incarnation != run.detail("compaction_owner_incarnation")
            || root.owner_fence.fencing_token != run.fence() {
            return Err(err("foreign maintenance window"));
        }
        let raw = selected.get(task_window_slot_key(g, &identity, 0).map_err(err)?)?
                .ok_or_else(|| err("missing maintenance slot"))?;
        let (rev, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
        prior(rev, selected.previous)?;
        if slot.identity != identity || slot.slot_index != 0
            || slot.task_id != format!("compact-{}", uuid(attempt)) || slot.attempts.len() > 1 {
            return Err(err("foreign maintenance slot"));
        }
        let Some(work) = slot.attempts.first().filter(|work| work.dispatch.is_some()) else { continue };
        issued += 1;
        if work.terminal.as_ref().is_some_and(|t| t.drain_state == TaskWindowDrainState::Drained) {
            drained += 1;
        }
        if let Some(stage) = selected.compaction_cell(page.id.key(g, Some(ordinal)).map_err(err)?)? {
            if !matches!(stage, compaction::Cell::Stage(proof) if proof.matches(&page)) {
                return Err(err("foreign maintenance stage"));
            }
            settled += 1;
        }
    }
    if selected.exhausted { return Err(err("incomplete maintenance status")); }
    out.push(1);
    for n in [page.id.ordinal, page.attempts.len() as u64, issued, drained, settled] {
        out.extend(n.to_be_bytes());
    }
    out.push(u8::from(page.settled.is_some()));
    Ok(Some(out))
}

pub(in crate::source) fn latest(selected: &mut Selected<'_, '_>, run: &model::Run) -> io::Result<Option<compaction::Page>> {
    let mut id = PageId { table: run.table, run: run.run, epoch: run.epoch, ordinal: 0 };
    let mut last = None;
    let mut previous = None;
    loop {
        let key = id.key(selected.generation, None).map_err(err)?;
        match selected.compaction_cell(key)? {
            None if previous.is_none() => return Ok(None),
            Some(compaction::Cell::Expected(v)) if v.id == id && Some(v.previous) == previous => return Ok(last),
            Some(compaction::Cell::Page { value, previous: prior, owner }) if value.id == id && prior == previous
                && owner.execution_id == uuid(&id.run) && owner.fence == run.fence()
                && owner.owner_id == run.detail("compaction_owner_id")
                && owner.owner_incarnation == run.detail("compaction_owner_incarnation") => {
                let Some(next) = value.continuation().filter(|_| value.settled.is_some()) else {
                    return Ok(Some(value));
                };
                if next.id.ordinal <= id.ordinal { return Err(err("cyclic maintenance cursor")); }
                previous = Some(id.ordinal);
                last = Some(value);
                id = next.id;
            }
            _ => return Err(err("broken maintenance page chain")),
        }
    }
}
