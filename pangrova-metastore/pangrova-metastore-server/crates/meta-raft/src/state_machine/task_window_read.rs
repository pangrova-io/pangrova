//! Read paths for TaskWindow mutation preparation, idempotent resolution and
//! bounded status. Uses the same authenticated Coordinator execution route,
//! current selected archive/root and ReadIndex as every execution domain.
use std::{io, sync::Arc};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    receipt_archive_model::{ArchiveLimits, ArchiveRoot, retention::ArchiveRetentionPolicy},
    root_directory_model::EXECUTION_OWNER_SCOPE,
    state_model::{self, OperationReceipt, ReceiptBudget},
    storage_model::PersistedLogId,
    task_window_model::{
        task_window_root_key, task_window_slot_key, task_window_slots_range, TaskWindowIdentity,
        TaskWindowIntent, TaskWindowRoot, TaskWindowSlot, TaskWindowSnapshot,
    },
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use super::{
    StateMachine, apply_core::Inner,
    authority_read::{self, VerifiedActorContext},
    current_anchor_read::{with_verified_view, deadline_check, ReadFailure, TrustedReadClock},
    execution_owner_read, read_deadline::ReadDeadline,
};
use crate::codec::MetaConfig;
type ActualRaft = openraft::Raft<MetaConfig, StateMachine>;
fn err(error: impl std::fmt::Display) -> io::Error { io::Error::other(error.to_string()) }
fn require_route(route: &MetaScopeRoute) -> Result<(), ReadFailure> {
    if route.scope_id != EXECUTION_OWNER_SCOPE || route.validate().is_err() {
        Err(ReadFailure::StaleRoute)
    } else {
        Ok(())
    }
}
async fn authorization(
    root: &ActualRaft, route: &MetaScopeRoute, certificate: [u8; 32],
    deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    require_route(route)?;
    let value = authority_read::authorize(root, root, route.clone(), certificate, deadline, clock).await?;
    if value.cut.root.group_id != route.group_id || value.cut.registry.group_id != route.group_id {
        return Err(ReadFailure::StaleRoute);
    }
    Ok(value)
}
fn selected_archive(
    inner: &Inner, view: &ReadView<'_>, g: u64, applied: PersistedLogId, route: &MetaScopeRoute,
) -> io::Result<(u64, ArchiveRoot, ArchiveLimits)> {
    let need = |key: &[u8]| view.read(Family::State, key).map_err(err)?.ok_or_else(|| err("task window scope missing original selected row"));
    let (rr, actual, activation) = state_model::decode_route(&need(&state_model::route_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?)?).map_err(err)?;
    let (br, budget) = ReceiptBudget::decode(&need(&state_model::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?)?).map_err(err)?;
    let (pr, policy) = ArchiveRetentionPolicy::decode(&need(&state_model::archive_retention_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?)?).map_err(err)?;
    let limits = policy.limits(&budget).map_err(err)?;
    let (ar, archive) = ArchiveRoot::decode(&need(&state_model::archive_root_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?)?, limits).map_err(err)?;
    if [rr, br, pr, ar].iter().any(|value| *value > applied.index)
        || actual != *route || policy.scope_id != EXECUTION_OWNER_SCOPE || archive.scope_id != EXECUTION_OWNER_SCOPE
    {
        return inner.corrupt("task window selected archive/route mismatch");
    }
    Ok((activation, archive, limits))
}
pub(crate) async fn prepare(
    root: &ActualRaft, route: MetaScopeRoute, intent: &TaskWindowIntent, certificate: [u8; 32],
    deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
) -> Result<(u64, InstantValue, u64, Option<meta_protocol::receipt_archive_model::retention::ArchiveAdmissionEvidence>), ReadFailure> {
    let before = authority_read::authorize_live(root, root, route.clone(), certificate, deadline, clock.clone()).await?;
    if before.fence != intent.owner { return Err(ReadFailure::PermissionDenied); }
    let route_copy = route.clone();
    let context = before.clone();
    let cut = with_verified_view(root, deadline, clock.clone(), move |inner, view, selected, cluster, group, applied, observed| {
        if let Err(e) = execution_owner_read::check_selected(inner, view, selected, cluster, group, applied, observed, &route_copy, &context)? {
            return Ok(Err(e));
        }
        let (activation, archive, limits) = selected_archive(inner, view, selected.generation, applied, &route_copy)?;
        let evidence = if archive.count == 0 {
            Some(archive.empty_admission_evidence(limits).map_err(err)?)
        } else {
            None
        };
        Ok(Ok((activation, evidence)))
    }).await?;
    let after = authority_read::authorize_live(root, root, route.clone(), certificate, deadline, clock.clone()).await?;
    if !execution_owner_read::same(&before, &after) || after.observed < cut.observed
        || clock.now().map_err(|_| ReadFailure::Unavailable)? >= after.authority_expires_at()
    {
        return Err(ReadFailure::Unavailable);
    }
    deadline_check(deadline, clock.as_ref(), Some(after.observed))?;
    Ok((after.cut.enrollment_revision, after.observed, cut.value.0, cut.value.1))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskWindowOperationStatus {
    Receipt(meta_protocol::task_window_model::TaskWindowReceipt),
    KnownMissing { applied: PersistedLogId, observed: InstantValue },
    Unavailable,
}
pub(crate) async fn resolve(
    root: &ActualRaft, route: MetaScopeRoute, intent: TaskWindowIntent, digest: [u8; 32],
    certificate: [u8; 32], deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
) -> Result<TaskWindowOperationStatus, ReadFailure> {
    let before = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    if before.fence != intent.owner || intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest {
        return Err(ReadFailure::PermissionDenied);
    }
    let route_copy = route.clone();
    let context = before.clone();
    let cut = with_verified_view(root, deadline, clock.clone(), move |inner, view, selected, cluster, group, applied, observed| {
        if let Err(e) = execution_owner_read::check_selected(inner, view, selected, cluster, group, applied, observed, &route_copy, &context)? {
            return Ok(Err(e));
        }
        let (_, archive, limits) = selected_archive(inner, view, selected.generation, applied, &route_copy)?;
        let key = state_model::receipt_key(selected.generation, EXECUTION_OWNER_SCOPE, &intent.operation_id).map_err(err)?;
        let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
            return Ok(Ok(if archive.count == 0 {
                TaskWindowOperationStatus::KnownMissing { applied, observed }
            } else {
                TaskWindowOperationStatus::Unavailable
            }));
        };
        let receipt = state_model::decode_operation_receipt(&raw, limits.max_receipt_payload, limits.max_roster_anchors).map_err(err)?;
        if receipt.operation_id().map_err(err)? != intent.operation_id || receipt.applied_revision().map_err(err)? > applied.index {
            return inner.corrupt("task window original receipt key/revision mismatch");
        }
        let OperationReceipt::TaskWindow(receipt) = receipt else { return Ok(Err(ReadFailure::PermissionDenied)); };
        if receipt.intent_sha256 != digest || receipt.require_replay(&intent).is_err() {
            return Ok(Err(ReadFailure::PermissionDenied));
        }
        Ok(Ok(TaskWindowOperationStatus::Receipt(receipt)))
    }).await?;
    let after = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    if !execution_owner_read::same(&before, &after) || after.observed < cut.observed {
        return Err(ReadFailure::Unavailable);
    }
    deadline_check(deadline, clock.as_ref(), Some(after.observed))?;
    Ok(cut.value)
}
fn load_slots(
    inner: &Inner, view: &ReadView<'_>, g: u64, identity: &TaskWindowIdentity, applied: PersistedLogId,
) -> io::Result<Vec<TaskWindowSlot>> {
    let (lo, hi) = task_window_slots_range(g, identity).map_err(err)?;
    let mut cursor = view.state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi)).map_err(err)?;
    let mut slots = Vec::new();
    loop {
        let page = cursor.next_page(inner.apply_limits.scan_records, inner.apply_limits.scan_bytes).map_err(err)?;
        if page.records.is_empty() && page.has_more { return Err(err("task window read range made no progress")); }
        for row in page.records {
            let (revision, slot) = TaskWindowSlot::decode(&row.value).map_err(err)?;
            if revision > applied.index || slot.identity != *identity
                || task_window_slot_key(g, identity, slot.slot_index).map_err(err)? != row.key
            {
                return Err(err("task window read slot key/revision mismatch"));
            }
            slots.push(slot);
        }
        if !page.has_more { break; }
    }
    slots.sort_by_key(|slot| slot.slot_index);
    if slots.windows(2).any(|window| window[0].slot_index >= window[1].slot_index) {
        return Err(err("task window read duplicate slot index"));
    }
    Ok(slots)
}
pub(crate) async fn read(
    root: &ActualRaft, route: MetaScopeRoute, identity: TaskWindowIdentity, certificate: [u8; 32],
    deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
) -> Result<Option<(TaskWindowSnapshot, PersistedLogId, InstantValue)>, ReadFailure> {
    require_route(&route)?;
    identity.validate().map_err(|_| ReadFailure::PermissionDenied)?;
    let before = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    let route_copy = route.clone();
    let context = before.clone();
    let cut = with_verified_view(root, deadline, clock.clone(), move |inner, view, selected, cluster, group, applied, observed| {
        if let Err(e) = execution_owner_read::check_selected(inner, view, selected, cluster, group, applied, observed, &route_copy, &context)? {
            return Ok(Err(e));
        }
        let key = task_window_root_key(selected.generation, &identity).map_err(err)?;
        let Some(raw) = view.read(Family::State, &key).map_err(err)? else { return Ok(Ok(None)); };
        let (root_revision, window) = TaskWindowRoot::decode(&raw).map_err(err)?;
        if root_revision > applied.index || window.identity != identity {
            return inner.corrupt("task window read root identity/revision mismatch");
        }
        let slots = load_slots(inner, view, selected.generation, &identity, applied)?;
        let snapshot = TaskWindowSnapshot { root: window, slots, root_revision };
        snapshot.validate().map_err(err)?;
        Ok(Ok(Some((snapshot, applied, observed))))
    }).await?;
    let after = authorization(root, &route, certificate, deadline, clock.clone()).await?;
    if !execution_owner_read::same(&before, &after) || after.observed < cut.observed {
        return Err(ReadFailure::Unavailable);
    }
    deadline_check(deadline, clock.as_ref(), Some(after.observed))?;
    Ok(cut.value)
}
