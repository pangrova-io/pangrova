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
    Release { key: Vec<u8>, value: Vec<u8> },
}

impl SlotChange {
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
            Self::Release { key, value } => Ok((bytes(key, value)?, 0)),
        }
    }

    pub(super) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        match self {
            Self::Unchanged => Ok(()),
            Self::Reserve { key, value } => {
                batch.compare(Family::Auxiliary, &key, None).map_err(err)?;
                batch.put(Family::Auxiliary, &key, &value).map_err(err)
            }
            Self::Release { key, value } => {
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

impl SelectedSlots<'_, '_> {
    /// The single Raft apply writer evaluates the selected tenant prefix before
    /// committing this command. A replacement owner keeps the existing charge.
    pub(super) fn plan(
        &self,
        action: &ExecutionAction,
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
            ExecutionAction::ReplaceExpired { .. } | ExecutionAction::Retire { .. } => {
                if !self.execution_drained(id, Some(batch))? {
                    return Ok(Err(Reject::Protected));
                }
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
                    return Ok(Ok(SlotChange::Release { key, value }));
                }
                let Some(slot) = before.and_then(QuerySlot::for_anchor) else {
                    return Ok(Ok(SlotChange::Unchanged));
                };
                let (key, value) = self.selected_slot(&slot)?;
                Ok(Ok(SlotChange::Release { key, value }))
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

    pub(super) fn execution_drained(
        &self,
        id: &str,
        mut batch: Option<&mut AtomicBatch>,
    ) -> io::Result<bool> {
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
        if let Some(b) = batch.as_deref_mut() {
            b.compare(Family::Auxiliary, &key, None).map_err(err)?;
        }
        if !crate::source::journal::permits_retirement(
            self.view,
            self.generation,
            self.previous,
            id,
            self.budget.max_journal_event_bytes,
            batch,
        )? {
            return Ok(false);
        }
        crate::task::window::execution_drained(
            self.view,
            self.generation,
            id,
            self.previous.index,
            self.capacity,
            self.budget.bytes,
        )
    }

    fn has_capacity(&self, tenant: &str, limit: u32) -> io::Result<bool> {
        if limit == 0 {
            return Ok(false);
        }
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
                if count >= u64::from(limit) {
                    return Ok(false);
                }
            }
            if !page.has_more {
                return Ok(true);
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
