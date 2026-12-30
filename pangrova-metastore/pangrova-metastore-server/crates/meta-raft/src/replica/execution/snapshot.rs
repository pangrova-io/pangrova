//! Exact active-generation original execution owner closure, no independent
//! state or cache. Invoked from the one snapshot/reopen selected scanner.
use meta_protocol::{
    execution::owner::{
        self as model, ExecutionExpiryIndex, ExecutionOwnerBudget, ExecutionProtection,
        ExecutionReadWindow, ExecutionReadWindowIndex, ExecutionRelativeValue,
        ExecutionTokenHighwater, WindowProof,
    },
    execution::tenant::{QualityChild, QuerySlot},
    root::directory::EXECUTION_OWNER_SCOPE,
    snapshot::SnapshotManifest,
    state::{self, AnchorState, OwnerIndex, RelativeValue, ValidatedRelativeRecord},
    task::window::{task_window_root_key, TaskWindowRelativeValue, TaskWindowState},
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("execution snapshot missing exact referenced primary/index"))
}
fn prior(rev: u64, manifest: &SnapshotManifest) -> io::Result<()> {
    if rev == 0 || manifest.last_applied.is_none_or(|a| rev > a.index) {
        return Err(err(
            "execution snapshot row outside exact selected applied progress",
        ));
    }
    Ok(())
}
fn selected_anchor(
    view: &ReadView<'_>,
    g: u64,
    manifest: &SnapshotManifest,
    id: &str,
) -> io::Result<(u64, AnchorState)> {
    let raw = need(
        view,
        Family::State,
        &state::authoritative_anchor_key(g, id).map_err(err)?,
    )?;
    let (r, a) = AnchorState::decode(&raw).map_err(err)?;
    prior(r, manifest)?;
    if a.anchor.execution_id != id {
        return Err(err("execution selected anchor identity mismatch"));
    }
    Ok((r, a))
}
fn primary(
    view: &ReadView<'_>,
    g: u64,
    manifest: &SnapshotManifest,
    id: &str,
) -> io::Result<(u64, AnchorState)> {
    let (r, a) = selected_anchor(view, g, manifest, id)?;
    let key = state::authoritative_owner_index_key(
        g,
        &a.anchor.owner_id,
        &a.anchor.owner_incarnation,
        id,
    )
    .map_err(err)?;
    let (ir, index) = OwnerIndex::decode(&need(view, Family::Auxiliary, &key)?).map_err(err)?;
    prior(ir, manifest)?;
    if ir != r || index.token != a.anchor.fencing_token || index.version != a.version {
        return Err(err(
            "execution selected primary/reverse revision and owner fence mismatch",
        ));
    }
    let (tr, token) = ExecutionTokenHighwater::decode(&need(
        view,
        Family::State,
        &model::token_key(g).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(tr, manifest)?;
    token.require_issued(a.anchor.fencing_token).map_err(err)?;
    Ok((r, a))
}

// Check each retained witness against its primary with one point read. The
// reverse direction would incorrectly require already archived receipts.
fn require_grant_history(
    view: &ReadView<'_>,
    g: u64,
    manifest: &SnapshotManifest,
    receipt: &model::ExecutionOwnerReceipt,
) -> io::Result<()> {
    let model::ExecutionOwnerOutcome::Anchor {
        anchor,
        anchor_version,
        recovery_drain_state,
        retired,
        coordinator_work,
        quality_parent,
        query_tenant,
        publication_revision,
    } = &receipt.outcome
    else {
        return Ok(());
    };
    if let Some(observed) = publication_revision {
        use meta_protocol::source::materialization::{clock_key, clock_revision};
        let tenant = query_tenant
            .as_deref()
            .ok_or_else(|| err("missing grant tenant"))?;
        let key = clock_key(g, tenant).map_err(err)?;
        let raw = view.read(Family::State, &key).map_err(err)?;
        let latest = clock_revision(tenant, raw.as_deref()).map_err(err)?;
        if latest < *observed || (latest <= receipt.applied_revision && latest != *observed) {
            return Err(err(
                "materialization clock contradicts retained query admission",
            ));
        }
    }
    let (revision, current) = selected_anchor(view, g, manifest, &anchor.execution_id)?;
    if &current.quality_parent != quality_parent
        || &current.query_tenant != query_tenant
        || revision < receipt.applied_revision
        || current.version < *anchor_version
        || (revision == receipt.applied_revision
            && (current.version != *anchor_version
                || current.anchor != *anchor
                || current.recovery_drain_state != *recovery_drain_state
                || current.retired != *retired
                || &current.coordinator_work != coordinator_work))
    {
        return Err(err("execution anchor differs from retained grant"));
    }
    let Some(original) = coordinator_work else {
        return Ok(());
    };
    let Some(work) = &current.coordinator_work else {
        return Err(err("execution anchor lost retained Coordinator work"));
    };
    let consistent = if revision == receipt.applied_revision {
        current.version == *anchor_version
            && current.anchor == *anchor
            && current.recovery_drain_state == *recovery_drain_state
            && current.retired == *retired
            && work == original
    } else {
        // Renewal and yield change the lease. A later owner can inherit
        // completed work, but cannot replace its identity or reopen it.
        let grant = &current.anchor;
        let same_grant = grant.fencing_token == anchor.fencing_token
            && grant.owner_id == anchor.owner_id
            && grant.owner_incarnation == anchor.owner_incarnation
            && grant.acquired_at == anchor.acquired_at;
        revision > receipt.applied_revision
            && current.version > *anchor_version
            && !*retired
            && (same_grant || (grant.fencing_token > anchor.fencing_token && work.exited))
            && work.token == original.token
            && work.domain_id == original.domain_id
            && work.incarnation_id == original.incarnation_id
            && (!original.exited || work.exited)
    };
    if !consistent || current.query_tenant.is_none() {
        return Err(err(
            "Coordinator work differs from retained execution receipt",
        ));
    }
    Ok(())
}

fn protection(
    view: &ReadView<'_>,
    g: u64,
    manifest: &SnapshotManifest,
    id: &str,
) -> io::Result<(u64, ExecutionProtection)> {
    let (r, p) = ExecutionProtection::decode(&need(
        view,
        Family::State,
        &model::protection_key(g, id).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, manifest)?;
    if p.execution_id != id {
        return Err(err("execution protection identity mismatch"));
    }
    Ok((r, p))
}
fn window(
    view: &ReadView<'_>,
    g: u64,
    manifest: &SnapshotManifest,
    read_id: [u8; 16],
) -> io::Result<(u64, ExecutionReadWindow, ExecutionReadWindowIndex)> {
    let (r, w) = ExecutionReadWindow::decode(&need(
        view,
        Family::State,
        &model::read_window_key(g, read_id).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, manifest)?;
    if w.read_id != read_id {
        return Err(err("execution window selected primary identity mismatch"));
    }
    let (ir, i) = ExecutionReadWindowIndex::decode(&need(
        view,
        Family::Auxiliary,
        &model::window_index_key(g, &w.execution_id, read_id).map_err(err)?,
    )?)
    .map_err(err)?;
    if r != ir {
        return Err(err(
            "execution window selected primary/reverse revision mismatch",
        ));
    }
    i.require(&w, r).map_err(err)?;
    Ok((r, w, i))
}
fn verify_protection(
    view: &ReadView<'_>,
    g: u64,
    manifest: &SnapshotManifest,
    p: &ExecutionProtection,
    budget: ExecutionOwnerBudget,
    scan_records: usize,
    scan_bytes: usize,
) -> io::Result<()> {
    let (lo, hi) = model::window_index_range(g, &p.execution_id).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut rows = Vec::new();
    loop {
        let page = cursor.next_page(scan_records, scan_bytes).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("execution protection closure cursor no progress"));
        }
        for row in page.records {
            if rows.len() >= budget.max_windows_per_execution as usize {
                return Err(err(
                    "execution protection closure exceeds committed window bound",
                ));
            }
            let (r, i) = ExecutionReadWindowIndex::decode(&row.value).map_err(err)?;
            prior(r, manifest)?;
            if i.window.execution_id != p.execution_id
                || model::window_index_key(g, &p.execution_id, i.window.read_id).map_err(err)?
                    != row.key
            {
                return Err(err("execution protection window reverse key mismatch"));
            }
            let exact = window(view, g, manifest, i.window.read_id)?;
            if exact.0 != r || exact.2 != i {
                return Err(err("execution protection reverse value mismatch"));
            }
            rows.push(exact);
        }
        if !page.has_more {
            break;
        }
    }
    WindowProof::verify(
        &p.execution_id,
        Some(p),
        &rows,
        budget.max_windows_per_execution,
    )
    .map_err(err)?;
    Ok(())
}
#[derive(Default)]
pub(in crate::replica) struct ExecutionAccounting {
    budget: Option<ExecutionOwnerBudget>,
    anchors: u64,
    owners: u64,
    protections: u64,
    windows: u64,
    window_indexes: u64,
    expiries: u64,
    expected_expiries: u64,
    charged: u64,
    active_children: u64,
    child_links: u64,
    pending_exits: u64,
    slots: u64,
    task_windows: u64,
    task_window_slots: u64,
    task_window_credits: u64,
    task_window_rows: u64,
    expected_task_window_rows: u64,
    released_task_records: u64,
    leadership_seen: [bool; 2],
    table_terms: u64,
    bytes: u64,
}
impl ExecutionAccounting {
    pub(in crate::replica) fn load(view: &ReadView<'_>, g: u64) -> io::Result<Self> {
        let raw = view
            .read(Family::State, &model::budget_key(g).map_err(err)?)
            .map_err(err)?;
        Ok(Self {
            budget: raw
                .map(|r| ExecutionOwnerBudget::decode(&r).map(|v| v.1))
                .transpose()
                .map_err(err)?,
            ..Self::default()
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(in crate::replica) fn record(
        &mut self,
        view: &ReadView<'_>,
        g: u64,
        manifest: &SnapshotManifest,
        record: &ValidatedRelativeRecord,
        key_bytes: usize,
        value_bytes: usize,
        scan_records: usize,
        scan_bytes: usize,
    ) -> io::Result<()> {
        if record.scope_id != EXECUTION_OWNER_SCOPE {
            return Ok(());
        }
        let budget = self
            .budget
            .ok_or_else(|| err("execution scope missing exact committed domain budget"))?;
        let count = match &record.value {
            RelativeValue::Anchor(a) => {
                let (ar, actual) = primary(view, g, manifest, &a.anchor.execution_id)?;
                if ar != record.revision || &actual != a {
                    return Err(err("execution snapshot anchor scan mismatch"));
                }
                let (pr, p) = protection(view, g, manifest, &a.anchor.execution_id)?;
                if a.retired && p.windows != 0 {
                    return Err(err("retired anchor has live read windows"));
                }
                if a.coordinator_work_pending() {
                    self.pending_exits = self
                        .pending_exits
                        .checked_add(1)
                        .ok_or_else(|| err("execution pending work count overflow"))?;
                }
                if QualityChild::for_anchor(a).is_some() {
                    self.active_children = self
                        .active_children
                        .checked_add(1)
                        .ok_or_else(|| err("active child count overflow"))?;
                }
                if QuerySlot::for_anchor(a).is_some() {
                    self.charged = self
                        .charged
                        .checked_add(1)
                        .ok_or_else(|| err("execution charge overflow"))?;
                }
                let expected = ExecutionExpiryIndex::for_selected(a, ar, &p, pr).map_err(err)?;
                let key = model::expiry_key(g, a.anchor.expires_at, &a.anchor.execution_id)
                    .map_err(err)?;
                let actual = view.read(Family::Auxiliary, &key).map_err(err)?;
                match (expected, actual) {
                    (None, None) => {
                        let reserved =
                            ExecutionExpiryIndex::reserved_bytes(g, a, &p).map_err(err)?;
                        self.bytes = self
                            .bytes
                            .checked_add(reserved)
                            .ok_or_else(|| err("execution expiry reservation overflow"))?;
                    }
                    (Some(index), Some(raw)) if index.encode().map_err(err)? == raw => {
                        self.expected_expiries = self
                            .expected_expiries
                            .checked_add(1)
                            .ok_or_else(|| err("execution expiry count overflow"))?
                    }
                    _ => {
                        return Err(err(
                            "execution snapshot eligibility bijection missing or ineligible index",
                        ))
                    }
                }
                Some(&mut self.anchors)
            }
            RelativeValue::OwnerIndex {
                owner_id,
                owner_incarnation,
                execution_id,
                index,
            } => {
                let (ar, a) = primary(view, g, manifest, execution_id)?;
                if ar != record.revision
                    || &a.anchor.owner_id != owner_id
                    || &a.anchor.owner_incarnation != owner_incarnation
                    || index.token != a.anchor.fencing_token
                    || index.version != a.version
                {
                    return Err(err("execution snapshot owner reverse scan mismatch"));
                }
                Some(&mut self.owners)
            }
            RelativeValue::ExecutionOwner(row) => match &row.value {
                ExecutionRelativeValue::Leadership(purpose, term) => {
                    if let Some(term) = term {
                        let key = state::clock_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
                        let (revision, floor) =
                            state::decode_clock(&need(view, Family::State, &key)?).map_err(err)?;
                        prior(revision, manifest)?;
                        if term.acquired_at > floor || record.revision > revision {
                            return Err(err(
                                "leadership term exceeds the committed execution clock",
                            ));
                        }
                    }
                    if purpose.table().is_some() {
                        Some(&mut self.table_terms)
                    } else {
                        if std::mem::replace(
                            &mut self.leadership_seen[usize::from(purpose.number()) - 1],
                            true,
                        ) {
                            return Err(err("duplicate leadership term slot"));
                        }
                        None
                    }
                }
                ExecutionRelativeValue::Budget(v) => {
                    if v != &budget {
                        return Err(err("execution scan budget selected mismatch"));
                    }
                    None
                }
                ExecutionRelativeValue::Protection(p) => {
                    verify_protection(view, g, manifest, p, budget, scan_records, scan_bytes)?;
                    Some(&mut self.protections)
                }
                ExecutionRelativeValue::Window(w) => {
                    let (r, actual, _) = window(view, g, manifest, w.read_id)?;
                    if r != record.revision || &actual != w {
                        return Err(err("execution snapshot window primary scan mismatch"));
                    }
                    protection(view, g, manifest, &w.execution_id)?;
                    Some(&mut self.windows)
                }
                ExecutionRelativeValue::WindowIndex(i) => {
                    let (r, _, actual) = window(view, g, manifest, i.window.read_id)?;
                    if r != record.revision || &actual != i {
                        return Err(err("execution snapshot window reverse scan mismatch"));
                    }
                    Some(&mut self.window_indexes)
                }
                ExecutionRelativeValue::QualityChild(link) => {
                    let (revision, child) = primary(view, g, manifest, &link.execution_id)?;
                    let (_, parent) = primary(view, g, manifest, &link.parent_execution_id)?;
                    if record.revision > revision
                        || QualityChild::for_anchor(&child).as_ref() != Some(link)
                        || parent.anchor.fencing_token != link.parent_fencing_token
                        || parent.retired
                        || parent.quality_parent.is_some()
                        || parent.recovery_drain_state != 0
                        || parent.coordinator_work.is_none()
                        || parent.query_tenant != child.query_tenant
                        || (child.recovery_drain_state == 0
                            && (child.anchor.owner_id != parent.anchor.owner_id
                                || child.anchor.owner_incarnation
                                    != parent.anchor.owner_incarnation))
                    {
                        return Err(err(
                            "quality child link differs from original charged parent",
                        ));
                    }
                    Some(&mut self.child_links)
                }
                ExecutionRelativeValue::QuerySlot(slot) => {
                    let (revision, anchor) = primary(view, g, manifest, &slot.execution_id)?;
                    if record.revision > revision
                        || QuerySlot::for_anchor(&anchor).as_ref() != Some(slot)
                    {
                        return Err(err("tenant slot does not match charged execution"));
                    }
                    Some(&mut self.slots)
                }
                ExecutionRelativeValue::ExpiryIndex(i) => {
                    let (ar, a) = primary(view, g, manifest, &i.execution_id)?;
                    let (pr, p) = protection(view, g, manifest, &i.execution_id)?;
                    i.require(&a, ar, &p, pr).map_err(err)?;
                    if i.revision() != record.revision {
                        return Err(err("execution expiry scan revision mismatch"));
                    }
                    Some(&mut self.expiries)
                }
                ExecutionRelativeValue::Token(_) => {
                    return Err(err("execution token is sole root-scope global record"))
                }
            },
            RelativeValue::TaskWindow(relative) => match &relative.value {
                TaskWindowRelativeValue::Root(root) => {
                    // The generation scan visits every canonical root and slot on this
                    // same view. Validate the complete, disjoint slot range once per root.
                    let applied = manifest
                        .last_applied
                        .ok_or_else(|| err("task window snapshot lacks applied progress"))?;
                    let selected = meta_state_machine::task::window::read_window(
                        view,
                        g,
                        &root.identity,
                        applied.index,
                        scan_records,
                        scan_bytes,
                    )?
                    .ok_or_else(|| err("task window snapshot lacks its exact root"))?;
                    if selected.root_revision != record.revision || &selected.root != root {
                        return Err(err("task window snapshot root scan mismatch"));
                    }
                    if root.opened_revision > record.revision {
                        return Err(err(
                            "task window snapshot root opened revision exceeds envelope",
                        ));
                    }
                    if root.state == TaskWindowState::Complete
                        && root.confirmed_frontier != root.roster.expected_slots
                    {
                        return Err(err("task window snapshot complete frontier mismatch"));
                    }
                    // Count released windows too. Their records still occupy the snapshot.
                    let rows = 1 + u64::from(root.slots_reserved);
                    self.expected_task_window_rows = self
                        .expected_task_window_rows
                        .checked_add(rows)
                        .ok_or_else(|| err("task window snapshot row count overflow"))?;
                    if root.released {
                        self.released_task_records =
                            self.released_task_records
                                .checked_add(rows)
                                .ok_or_else(|| err("released task row count overflow"))?;
                    } else {
                        let (_, anchor) = primary(view, g, manifest, &root.identity.execution_id)?;
                        if anchor.retired
                            || anchor.quality_parent.is_some()
                            || ((anchor.recovery_drain_state != 0
                                || root.owner_fence.require_anchor(&anchor).is_err())
                                && !meta_state_machine::task::window::compaction_successor(
                                    &selected, &anchor,
                                ))
                        {
                            return Err(err(
                                "live task window without its original execution fence",
                            ));
                        }
                        self.task_windows = self
                            .task_windows
                            .checked_add(1)
                            .ok_or_else(|| err("task window snapshot window count overflow"))?;
                        self.task_window_slots = self
                            .task_window_slots
                            .checked_add(u64::from(root.quota.slot_count))
                            .ok_or_else(|| err("task window snapshot slot capacity overflow"))?;
                        self.task_window_credits = self
                            .task_window_credits
                            .checked_add(root.quota.reserved_credits)
                            .ok_or_else(|| err("task window snapshot credit capacity overflow"))?;
                        if self.task_windows > budget.max_task_windows
                            || self.task_window_slots > budget.max_task_window_slots
                            || self.task_window_credits > budget.max_task_window_credits
                        {
                            return Err(err(
                                "task window snapshot exceeds committed execution budget",
                            ));
                        }
                    }
                    Some(&mut self.task_window_rows)
                }
                TaskWindowRelativeValue::Slot {
                    identity,
                    slot_index,
                    slot,
                } => {
                    prior(record.revision, manifest)?;
                    if slot.identity != *identity || slot.slot_index != *slot_index {
                        return Err(err("task window snapshot slot identity mismatch"));
                    }
                    // Do not rescan all siblings. The root path checks each slot revision,
                    // canonical key and roster membership. An orphan has no such path.
                    need(
                        view,
                        Family::State,
                        &task_window_root_key(g, identity).map_err(err)?,
                    )?;
                    Some(&mut self.task_window_rows)
                }
            },
            RelativeValue::Receipt(state::OperationReceipt::ExecutionOwner(r)) => {
                let (_, token) = ExecutionTokenHighwater::decode(&need(
                    view,
                    Family::State,
                    &model::token_key(g).map_err(err)?,
                )?)
                .map_err(err)?;
                r.require_issued(token).map_err(err)?;
                require_grant_history(view, g, manifest, r)?;
                None
            }
            _ => None,
        };
        if let Some(count) = count {
            *count = count
                .checked_add(1)
                .ok_or_else(|| err("execution domain count overflow"))?;
            self.bytes = self
                .bytes
                .checked_add(
                    u64::try_from(
                        key_bytes
                            .checked_add(value_bytes)
                            .ok_or_else(|| err("execution domain row bytes overflow"))?,
                    )
                    .map_err(err)?,
                )
                .ok_or_else(|| err("execution domain occupied bytes overflow"))?;
            if self.bytes > budget.max_bytes {
                return Err(err("execution domain exceeds committed bytes"));
            }
        }
        Ok(())
    }
    pub(in crate::replica) fn finish(
        self,
        journal_exits: u64,
    ) -> io::Result<Option<ExecutionOwnerBudget>> {
        if self.pending_exits != journal_exits {
            return Err(err(
                "pending Coordinator work lacks accepted journal custody",
            ));
        }
        if self.task_window_rows != self.expected_task_window_rows {
            return Err(err(
                "task window snapshot row count differs from selected roots",
            ));
        }
        if let Some(b) = self.budget {
            if self.leadership_seen != [true; 2] {
                return Err(err("execution scope missing leadership term slot"));
            }
            if self.released_task_records != b.released_task_records {
                return Err(err("released task row count differs from committed budget"));
            }
            if self.anchors != b.anchors
                || self.owners != b.anchors
                || self.protections != b.protections
                || self.windows != b.windows
                || self.window_indexes != b.windows
                || self.expiries != self.expected_expiries
                || self.charged != self.slots
                || self.active_children != self.child_links
                || self.task_windows != b.task_windows
                || self.task_window_slots != b.task_window_slots
                || self.task_window_credits != b.task_window_credits
                || self.table_terms != b.table_terms
                || self.bytes != b.bytes
            {
                return Err(err(
                    "execution domain exact committed occupancy or index bijection mismatch",
                ));
            }
        } else if self.bytes != 0 {
            return Err(err("unprovisioned execution occupancy"));
        }
        Ok(self.budget)
    }
}
