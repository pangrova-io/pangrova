//! Tenant-specific execution reservations in the selected execution generation.
//! Only a new grant and a fenced retirement change the reservation index.
use crate::{
    preimage::{err, need, prior},
    CommittedCapacity,
};
use meta_protocol::{
    execution::{
        owner::{ExecutionAction, ExecutionOwnerBudget, ExecutionOwnerRejection as Reject},
        tenant::{quality_child_key, slot_range, QualityChild, QuerySlot},
    },
    state::{self, AnchorState},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::io;

pub(super) enum SlotChange {
    Unchanged,
    Reserve { key: Vec<u8>, value: Vec<u8> },
    Release {
        key: Vec<u8>,
        value: Vec<u8>,
        withdrawal: Option<Box<crate::task::window::WindowWrite>>,
    },
}

impl SlotChange {
    pub(super) fn window_budget(&self, original: ExecutionOwnerBudget) -> ExecutionOwnerBudget {
        match self {
            Self::Release { withdrawal: Some(write), .. } => write.budget,
            _ => original,
        }
    }

    pub(super) fn occupancy(&self) -> io::Result<(u64, u64)> {
        let bytes = |k: &[u8], v: &[u8]| {
            k.len()
                .checked_add(v.len())
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| err("invalid tenant slot occupancy"))
        };
        match self {
            Self::Unchanged => Ok((0, 0)),
            Self::Reserve { key, value } => Ok((0, bytes(key, value)?)),
            Self::Release { key, value, .. } => Ok((bytes(key, value)?, 0)),
        }
    }

    pub(super) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        match self {
            Self::Unchanged => Ok(()),
            Self::Reserve { key, value } => {
                batch.compare(Family::Auxiliary, &key, None).map_err(err)?;
                batch.put(Family::Auxiliary, &key, &value).map_err(err)
            }
            Self::Release { key, value, withdrawal } => {
                if let Some(write) = withdrawal {
                    write.stage(batch)?;
                }
                batch
                    .compare(Family::Auxiliary, &key, Some(&value))
                    .map_err(err)?;
                batch.delete(Family::Auxiliary, &key).map_err(err)
            }
        }
    }
}

pub(super) struct SelectedSlots<'a, 'db> {
    pub view: &'a ReadView<'db>,
    pub generation: u64,
    pub previous: PersistedLogId,
    pub capacity: CommittedCapacity,
    pub budget: ExecutionOwnerBudget,
}

/// Reuse admission's tenant prefix and anchor validation at the caller's pinned cut.
pub(crate) fn charged_queries(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    tenant: &str,
) -> io::Result<u64> {
    let key = meta_protocol::execution::owner::budget_key(generation).map_err(err)?;
    let (revision, budget) =
        ExecutionOwnerBudget::decode(&need(view, Family::State, &key)?).map_err(err)?;
    prior(revision, previous.index)?;
    SelectedSlots {
        view,
        generation,
        previous,
        capacity: CommittedCapacity::from_view(view, generation)?,
        budget,
    }
    .count_slots(tenant, None)
}

impl SelectedSlots<'_, '_> {
    /// The single Raft apply writer evaluates the selected tenant prefix before
    /// committing this command. A replacement owner keeps the existing charge.
    pub(super) fn plan(
        &self,
        action: &ExecutionAction,
        route: &meta_protocol::command::MetaScopeRoute,
        before: Option<&AnchorState>,
        after: &AnchorState,
        revision: u64,
        batch: &mut AtomicBatch,
    ) -> io::Result<Result<SlotChange, Reject>> {
        let g = self.generation;
        let id = &after.anchor.execution_id;
        match action {
            ExecutionAction::AcquireQualityRead { .. } => {
                let child =
                    QualityChild::for_anchor(after).ok_or_else(|| err("missing child identity"))?;
                let key = child.key(g).map_err(err)?;
                if self
                    .view
                    .read(Family::Auxiliary, &key)
                    .map_err(err)?
                    .is_some()
                {
                    return Ok(Err(Reject::Conflict));
                }
                Ok(Ok(SlotChange::Reserve {
                    key,
                    value: child.encode(revision).map_err(err)?,
                }))
            }
            ExecutionAction::AcquireTenant {
                tenant_id,
                max_concurrent_queries,
                ..
            } => {
                let Some(limits) = crate::source::read::tenant_query_limits(
                    self.view,
                    g,
                    self.previous,
                    tenant_id,
                    batch,
                )?
                else {
                    return Ok(Err(Reject::PermissionDenied));
                };
                // A signed zero forbids new grants even when the caller asks for more.
                // Positive queue and daily ceilings cannot be measured by counting active slots.
                let concurrent = limits.max_concurrent_queries.min(*max_concurrent_queries);
                if limits.max_queued_queries == 0
                    || limits.max_daily_query_count == 0
                    || limits.max_daily_scan_bytes == 0
                    || !self.has_capacity(tenant_id, concurrent)?
                {
                    return Ok(Err(Reject::TenantCapacity));
                }
                let slot =
                    QuerySlot::for_anchor(after).ok_or_else(|| err("grant missing tenant"))?;
                let key = slot.key(g).map_err(err)?;
                if before.is_some()
                    || self
                        .view
                        .read(Family::Auxiliary, &key)
                        .map_err(err)?
                        .is_some()
                {
                    return Err(err("duplicate tenant reservation"));
                }
                Ok(Ok(SlotChange::Reserve {
                    key,
                    value: slot.encode(revision).map_err(err)?,
                }))
            }
            ExecutionAction::ReserveCoordinatorWork { .. } => {
                // Dispatch keeps the exact existing charge. A tenant string on
                // the anchor alone does not establish the reservation.
                let Some(slot) = QuerySlot::for_anchor(after) else {
                    return Ok(Err(Reject::PermissionDenied));
                };
                let (key, value) = self.selected_slot(&slot)?;
                batch
                    .compare(Family::Auxiliary, &key, Some(&value))
                    .map_err(err)?;
                Ok(Ok(SlotChange::Unchanged))
            }
            ExecutionAction::ReplaceExpired { .. }
            | ExecutionAction::Retire { .. }
            | ExecutionAction::RecoverCoordinatorWork { .. } => {
                let original = if matches!(action, ExecutionAction::ReplaceExpired { .. }) {
                    before
                } else {
                    None
                };
                // Only an exact single predecessor CAS may adopt a nonterminal
                // remote read. Bulk claims and every retirement retain their terminal gate.
                if let Some(owner) = original {
                    if !crate::source::journal::permits_retirement(
                        self.view, g, self.previous, id, self.budget.max_journal_event_bytes, None,
                    )? {
                        return Ok(if crate::resumable_shuffle(
                            self.view, g, self.previous, owner, after.anchor.acquired_at, batch,
                        )? {
                            Ok(SlotChange::Unchanged)
                        } else {
                            Err(Reject::Protected)
                        });
                    }
                }
                if !self.retirement_gates(id, original, Some(batch))? {
                    return Ok(Err(Reject::Protected));
                }
                let withdrawal = if self.windows_drained(id, original)? {
                    None
                } else if let (ExecutionAction::RecoverCoordinatorWork { .. }, Some(prior)) = (action, before) {
                    // Do not stage this write until the retired process and its exact
                    // reservation receipt have passed the normal owner checks.
                    let Some(write) = crate::task::window::withdraw_unissued_read(
                        self.view, g, self.previous.index, self.capacity, self.budget, prior, route, revision,
                    )? else {
                        return Ok(Err(Reject::Protected));
                    };
                    Some(Box::new(write))
                } else {
                    return Ok(Err(Reject::Protected));
                };
                if matches!(action, ExecutionAction::ReplaceExpired { .. }) {
                    return Ok(Ok(SlotChange::Unchanged));
                }
                if let Some(child) = before.and_then(QualityChild::for_anchor) {
                    let key = child.key(g).map_err(err)?;
                    let value = need(self.view, Family::Auxiliary, &key)?;
                    let (r, current) = QualityChild::decode(&value).map_err(err)?;
                    prior(r, self.previous.index)?;
                    if child != current {
                        return Err(err("retiring child does not own its parent link"));
                    }
                    return Ok(Ok(SlotChange::Release { key, value, withdrawal: None }));
                }
                let Some(slot) = before.and_then(QuerySlot::for_anchor) else {
                    return Ok(Ok(SlotChange::Unchanged));
                };
                let (key, value) = self.selected_slot(&slot)?;
                Ok(Ok(SlotChange::Release { key, value, withdrawal }))
            }
            _ => Ok(Ok(SlotChange::Unchanged)),
        }
    }

    /// The child borrows an existing charged parent, never a caller's
    /// concurrency allowance. Only the original foreground owner can open it.
    pub(super) fn quality_parent(
        &self,
        child: &AnchorState,
        batch: &mut AtomicBatch,
    ) -> io::Result<Result<AnchorState, Reject>> {
        let (id, token) = child
            .quality_parent
            .as_ref()
            .ok_or_else(|| err("missing parent identity"))?;
        let g = self.generation;
        let key = state::authoritative_anchor_key(g, id).map_err(err)?;
        let Some(raw) = self.view.read(Family::State, &key).map_err(err)? else {
            return Ok(Err(Reject::Conflict));
        };
        let (revision, parent) = AnchorState::decode(&raw).map_err(err)?;
        prior(revision, self.previous.index)?;
        let grant = &parent.anchor;
        if &grant.execution_id != id {
            return Err(err("parent anchor key mismatch"));
        }
        let now = child.anchor.acquired_at;
        if grant.fencing_token != *token
            || grant.acquired_at > now
            || grant.expires_at <= now
            || parent.retired
            || parent.recovery_drain_state != 0
        {
            return Ok(Err(Reject::Conflict));
        }
        if grant.owner_id != child.anchor.owner_id
            || grant.owner_incarnation != child.anchor.owner_incarnation
            || parent.quality_parent.is_some()
            || !parent.coordinator_work_pending()
            || parent.query_tenant != child.query_tenant
        {
            return Ok(Err(Reject::PermissionDenied));
        }
        let ik =
            state::authoritative_owner_index_key(g, &grant.owner_id, &grant.owner_incarnation, id)
                .map_err(err)?;
        let iv = need(self.view, Family::Auxiliary, &ik)?;
        let (ir, index) = state::OwnerIndex::decode(&iv).map_err(err)?;
        if ir != revision || index.token != *token || index.version != parent.version {
            return Err(err("parent execution owner mismatch"));
        }
        let slot = QuerySlot::for_anchor(&parent).ok_or_else(|| err("parent missing charge"))?;
        let (sk, sv) = self.selected_slot(&slot)?;
        batch
            .compare(Family::State, &key, Some(&raw))
            .map_err(err)?;
        batch
            .compare(Family::Auxiliary, &ik, Some(&iv))
            .map_err(err)?;
        batch
            .compare(Family::Auxiliary, &sk, Some(&sv))
            .map_err(err)?;
        Ok(Ok(parent))
    }

    fn selected_slot(&self, expected: &QuerySlot) -> io::Result<(Vec<u8>, Vec<u8>)> {
        let key = expected.key(self.generation).map_err(err)?;
        let value = need(self.view, Family::Auxiliary, &key)?;
        let (revision, selected) = QuerySlot::decode(&value).map_err(err)?;
        prior(revision, self.previous.index)?;
        if selected != *expected {
            return Err(err(
                "tenant reservation differs from the selected execution",
            ));
        }
        Ok((key, value))
    }

    pub(super) fn shuffle_drained(
        &self,
        anchor: &AnchorState,
        batch: &mut AtomicBatch,
    ) -> io::Result<bool> {
        let Some(slot) = QuerySlot::for_anchor(anchor) else {
            return Ok(false);
        };
        let (key, value) = self.selected_slot(&slot)?;
        batch.compare_shared(Family::Auxiliary, &key, Some(&value)).map_err(err)?;
        let id = &anchor.anchor.execution_id;
        if !self.no_quality_child(id, Some(batch))? {
            return Ok(false);
        }
        // Never use the compaction exception to inherit a running Shuffle task.
        crate::task::window::execution_windows(
            self.view, self.generation, id, self.previous.index, self.capacity, self.budget.bytes, None,
        )
    }

    pub(super) fn no_quality_child(&self, id: &str, batch: Option<&mut AtomicBatch>) -> io::Result<bool> {
        // Expiry or recorded parent exit is not proof that a child stopped.
        let key = quality_child_key(self.generation, id).map_err(err)?;
        if self
            .view
            .read(Family::Auxiliary, &key)
            .map_err(err)?
            .is_some()
        {
            return Ok(false);
        }
        if let Some(b) = batch {
            b.compare(Family::Auxiliary, &key, None).map_err(err)?;
        }
        Ok(true)
    }

    pub(super) fn execution_drained(
        &self,
        id: &str,
        batch: Option<&mut AtomicBatch>,
    ) -> io::Result<bool> {
        self.execution_eligible(id, None, batch)
    }

    pub(super) fn execution_eligible(
        &self,
        id: &str,
        original: Option<&AnchorState>,
        batch: Option<&mut AtomicBatch>,
    ) -> io::Result<bool> {
        Ok(self.retirement_gates(id, original, batch)? && self.windows_drained(id, original)?)
    }

    fn retirement_gates(
        &self,
        id: &str,
        original: Option<&AnchorState>,
        mut batch: Option<&mut AtomicBatch>,
    ) -> io::Result<bool> {
        if !self.no_quality_child(id, batch.as_deref_mut())? {
            return Ok(false);
        }
        if original.is_none()
            && !crate::source::maintenance::permits_retirement(
                self.view,
                self.generation,
                self.previous.index,
                id,
                batch.as_deref_mut(),
            )?
        {
            return Ok(false);
        }
        crate::source::journal::permits_retirement(
            self.view,
            self.generation,
            self.previous,
            id,
            self.budget.max_journal_event_bytes,
            batch,
        )
    }

    fn windows_drained(&self, id: &str, original: Option<&AnchorState>) -> io::Result<bool> {
        crate::task::window::execution_windows(
            self.view,
            self.generation,
            id,
            self.previous.index,
            self.capacity,
            self.budget.bytes,
            original,
        )
    }

    fn has_capacity(&self, tenant: &str, limit: u32) -> io::Result<bool> {
        Ok(limit != 0 && self.count_slots(tenant, Some(limit))? < u64::from(limit))
    }

    fn count_slots(&self, tenant: &str, stop_at: Option<u32>) -> io::Result<u64> {
        let g = self.generation;
        let (lo, hi) = slot_range(g, tenant).map_err(err)?;
        let mut cursor = self
            .view
            .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let mut count = 0u64;
        loop {
            let page = cursor
                .next_page(self.capacity.page_records(), self.capacity.page_bytes())
                .map_err(err)?;
            if page.records.is_empty() && page.has_more {
                return Err(err("tenant query range did not advance"));
            }
            for row in page.records {
                let (charged, slot) = QuerySlot::decode(&row.value).map_err(err)?;
                let key = state::authoritative_anchor_key(g, &slot.execution_id).map_err(err)?;
                let raw = need(self.view, Family::State, &key)?;
                let (revision, anchor) = AnchorState::decode(&raw).map_err(err)?;
                prior(revision, self.previous.index)?;
                if charged > revision
                    || slot.tenant_id != tenant
                    || slot.key(g).map_err(err)? != row.key
                    || QuerySlot::for_anchor(&anchor).as_ref() != Some(&slot)
                {
                    return Err(err("tenant slot and execution anchor disagree"));
                }
                count += 1;
                if count > self.budget.anchors {
                    return Err(err("more tenant slots than execution anchors"));
                }
                if stop_at.is_some_and(|limit| count >= u64::from(limit)) {
                    return Ok(count);
                }
            }
            if !page.has_more {
                return Ok(count);
            }
        }
    }
}

/// Every new task operation must still own the original charge. The same
/// batch guards the parent grant, reverse index and both tenant slot keys.
pub(crate) fn quality_task_allowed(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    bounds: (CommittedCapacity, ExecutionOwnerBudget),
    child: &AnchorState,
    now: meta_protocol::command::InstantValue,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    let Some(binding) = QualityChild::for_anchor(child) else {
        return Ok(false);
    };
    let slots = SelectedSlots {
        view,
        generation,
        previous,
        capacity: bounds.0,
        budget: bounds.1,
    };
    let Ok(parent) = slots.quality_parent(child, batch)? else {
        return Ok(false);
    };
    if parent.anchor.expires_at <= now
        || child.anchor.expires_at <= now
        || child.anchor.fencing_token <= parent.anchor.fencing_token
        || child.coordinator_work.is_some()
        || child.recovery_drain_state != 0
    {
        return Ok(false);
    }
    let key = binding.key(generation).map_err(err)?;
    let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
        return Ok(false);
    };
    let (revision, current) = QualityChild::decode(&raw).map_err(err)?;
    prior(revision, previous.index)?;
    let duplicate = QuerySlot {
        tenant_id: binding.tenant_id.clone(),
        execution_id: binding.execution_id.clone(),
    }
    .key(generation)
    .map_err(err)?;
    if current != binding
        || view
            .read(Family::Auxiliary, &duplicate)
            .map_err(err)?
            .is_some()
    {
        return Ok(false);
    }
    batch
        .compare(Family::Auxiliary, &key, Some(&raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &duplicate, None)
        .map_err(err)?;
    Ok(true)
}

impl SelectedSlots<'_, '_> {
    /// The retiring process is already authenticated by the live registry. Its
    /// predecessor's tombstone proves only replacement, not physical exit. Join
    /// the exclusive directory's original reservation with the exact closed
    /// statement and the original credential under the same selected cut.
    pub(super) fn retired_process(
        &self,
        previous: &AnchorState,
        reservation: &str,
        limits: state::ReceiptBudget,
        batch: &mut AtomicBatch,
    ) -> io::Result<bool> {
        use meta_protocol::{
            coordinator::{self, CoordinatorIdentity, RetiredCoordinatorIdentity},
            execution::owner::ExecutionOwnerOutcome,
            root::directory::EXECUTION_OWNER_SCOPE,
            state::OperationReceipt,
        };
        let a = &previous.anchor;
        let identity = CoordinatorIdentity {
            coordinator_id: a.owner_id.clone(),
            incarnation: a.owner_incarnation.clone(),
        };
        let key = coordinator::retired_key(self.generation, &identity).map_err(err)?;
        let Some(raw) = self.view.read(Family::Auxiliary, &key).map_err(err)? else {
            return Ok(false);
        };
        let retired = RetiredCoordinatorIdentity::decode(&raw).map_err(err)?;
        prior(retired.retired_revision, self.previous.index)?;
        if retired.fence.identity != identity {
            return Err(err("retired Coordinator key mismatch"));
        }
        batch
            .compare(Family::Auxiliary, &key, Some(&raw))
            .map_err(err)?;
        let op = reservation.as_bytes();
        let key = state::receipt_key(self.generation, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
        let Some(raw) = self.view.read(Family::Auxiliary, &key).map_err(err)? else {
            return Ok(false);
        };
        let OperationReceipt::ExecutionOwner(r) = state::decode_operation_receipt(
            &raw,
            limits.max_receipt_payload as usize,
            limits.max_roster_anchors as usize,
        )
        .map_err(err)?
        else {
            return Ok(false);
        };
        prior(r.applied_revision, self.previous.index)?;
        if r.operation_id != op
            || r.owner != retired.fence
            || r.applied_revision >= retired.retired_revision
        {
            return Ok(false);
        }
        let ExecutionOwnerOutcome::Anchor {
            anchor,
            anchor_version,
            recovery_drain_state: 0,
            retired: false,
            coordinator_work,
            quality_parent: None,
            query_tenant,
            ..
        } = r.outcome
        else {
            return Ok(false);
        };
        if anchor.execution_id != a.execution_id
            || anchor.owner_id != a.owner_id
            || anchor.owner_incarnation != a.owner_incarnation
            || anchor.acquired_at != a.acquired_at
            || anchor.fencing_token != a.fencing_token
            || anchor_version > previous.version
            || coordinator_work != previous.coordinator_work
            || query_tenant != previous.query_tenant
        {
            return Ok(false);
        }
        batch
            .compare(Family::Auxiliary, &key, Some(&raw))
            .map_err(err)?;
        // execution_eligible already compared this same journal primary in the batch.
        let Some((_, record)) = crate::source::journal::execution_journal(
            self.view,
            self.generation,
            self.previous,
            &a.execution_id,
            self.budget.max_journal_event_bytes,
            None,
        )?
        else {
            return Ok(false);
        };
        let Some(accepted) = record.accepted() else {
            return Ok(false);
        };
        let original = &accepted.original_owner;
        Ok(accepted.terminal.is_some()
            && previous.query_tenant.as_deref() == Some(accepted.subject.tenant.as_str())
            && original.owner_id == a.owner_id
            && original.owner_incarnation == a.owner_incarnation
            && original.fence == a.fencing_token
            && original.coordinator_certificate_sha256 == retired.certificate_sha256)
    }
}
