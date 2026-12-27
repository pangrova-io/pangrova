//! Tenant-specific execution reservations in the selected execution generation.
//! Only a new grant and a fenced retirement change the reservation index.
use crate::{
    preimage::{err, need, prior},
    CommittedCapacity,
};
use meta_protocol::{
    execution::{
        owner::{ExecutionAction, ExecutionOwnerBudget, ExecutionOwnerRejection as Reject},
        tenant::{slot_range, QuerySlot},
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
                let Some(slot) = before.and_then(QuerySlot::for_anchor) else {
                    return Ok(Ok(SlotChange::Unchanged));
                };
                let (key, value) = self.selected_slot(&slot)?;
                Ok(Ok(SlotChange::Release { key, value }))
            }
            _ => Ok(Ok(SlotChange::Unchanged)),
        }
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
        batch: Option<&mut AtomicBatch>,
    ) -> io::Result<bool> {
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
