//! Exact original provider authority for terminal receipt and index slots.
//! Same root ReadIndex and provider enrollment as backup; never a generic
//! object write or lookup, and no fallback from an invalid backup claim.
use crate::ActualRaft;
pub(crate) mod retirement;
use crate::replica::{
    apply::{Inner, Selected},
    read::deadline::ReadDeadline,
    read::with_verified_view,
    root::backup::{
        AuthorizedBackupOperation, BackupAuthorityClaim, BackupAuthorityObservation,
        BackupSlotClaim, BackupStartedClaim,
    },
    root::control::load_root_actor,
    ReadFailure, TrustedReadClock,
};
use meta_common::digest::sha256 as sha;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectTarget,
    receipt::archive::{
        control::{ArchiveAction, ArchiveControlCommand},
        retention::ArchiveRetentionPolicy,
        safety::{
            classify_terminal_receipt, terminal_archive_scope, within_terminal_watermark,
            ArchiveSafetyBarrier, TerminalReceiptClass,
        },
        transfer::{
            ArchiveAuthority, ArchiveTransferState, ProviderDispatch, ProviderIdentity, SlotKind,
            SlotPhase, TransferSlot,
        },
        ArchiveLimits, ArchiveRoot,
    },
    root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
    snapshot::role::RETENTION,
    snapshot::SnapshotLimits,
    state::{self, AnchorState, GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("actual archive provider selected state absent"))
}
fn prior(revision: u64, applied: PersistedLogId) -> io::Result<()> {
    if revision > applied.index {
        return Err(err("archive provider selected revision beyond current cut"));
    }
    Ok(())
}
fn active_slot<'a>(
    transfer: &'a ArchiveTransferState,
    claim: &BackupSlotClaim,
    kind: SlotKind,
) -> io::Result<&'a TransferSlot> {
    let active = transfer
        .active
        .receipt()
        .ok_or_else(|| err("actual active archive transfer absent"))?;
    if active.route != claim.route
        || active.sequence != claim.sequence
        || claim.archive_operation_id.as_deref() != Some(active.operation_id.as_slice())
    {
        return Err(err(
            "exact original archive route/sequence/operation changed",
        ));
    }
    let slot = match kind {
        SlotKind::Receipt => Some(&active.receipt),
        SlotKind::Index => active.index.as_ref(),
    }
    .ok_or_else(|| err("actual reserved archive slot absent"))?;
    if slot.target != claim.target {
        return Err(err("exact original archive slot target changed"));
    }
    Ok(slot)
}
fn next_target(
    transfer: &ArchiveTransferState,
    kind: SlotKind,
    bytes: &[u8],
) -> io::Result<ImmutableObjectTarget> {
    Ok(ImmutableObjectTarget {
        provider: transfer.namespace.provider,
        scope_sha256: transfer.namespace.scope_sha256,
        object_key: transfer.next_key(kind).map_err(err)?,
        size_bytes: i64::try_from(bytes.len()).map_err(err)?,
        content_sha256: sha(bytes),
    })
}
fn require_original_start(slot: &TransferSlot, claim: &BackupStartedClaim) -> bool {
    slot.start_log() == Some(claim.started_at)
        && slot.started_deadline == Some(claim.slot.absolute_deadline)
        && slot.started_required_through == Some(claim.slot.required_through)
        && slot.original_starter() == Some(&claim.slot.owner)
}
#[derive(Clone, Debug)]
struct ReceiptScopeCut {
    root_route: MetaScopeRoute,
    activation: u64,
    expires: InstantValue,
    root: ArchiveRoot,
    transfer: ArchiveTransferState,
    limits: ArchiveLimits,
    root_raw_sha: [u8; 32],
    transfer_raw_sha: [u8; 32],
    policy: ArchiveRetentionPolicy,
    budget: ReceiptBudget,
    safety: ArchiveSafetyBarrier,
    route_sha: [u8; 32],
    root_commitment: [u8; 32],
    policy_sha: [u8; 32],
    horizon: Option<InstantValue>,
    maintenance: bool,
    provider: ProviderIdentity,
    provider_logical_id: String,
    provider_process_incarnation: String,
}
/// One exact selected original receipt authority shared by ordinary slots,
/// original index path witness and local terminal maintenance work.
#[allow(clippy::too_many_arguments)]
fn selected_receipt_scope(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    now: InstantValue,
    route: &MetaScopeRoute,
    owner: &ArchiveAuthority,
    provider_certificate: [u8; 32],
    original_peer_certificate: [u8; 32],
    verify: bool,
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
) -> io::Result<Result<ReceiptScopeCut, ReadFailure>> {
    if route.cluster_incarnation != cluster
        || route.group_id != group
        || owner.credential_sha256 != original_peer_certificate
        || owner.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
        || provider_certificate == original_peer_certificate
        || original_peer_certificate == [0; 32]
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let g = selected.generation;
    // Enrolled provider and current caller are authenticated before looking
    // up the requested target scope, even if the operation is absent.
    let root_route_raw = need(
        view,
        Family::State,
        &state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
    )?;
    let (rr, root_route, _) = state::decode_route(&root_route_raw).map_err(err)?;
    prior(rr, applied)?;
    if root_route.cluster_incarnation != cluster || root_route.group_id != group {
        return inner.corrupt("actual root provider route differs");
    }
    let pa = match load_root_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        now,
        &root_route,
        provider_certificate,
        RootActorRole::BackupProvider,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    if let Err(e) = load_root_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        now,
        &root_route,
        original_peer_certificate,
        RootActorRole::Administrator,
    )? {
        return Ok(Err(e));
    }
    if pa.enrollment.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
        || !terminal_archive_scope(&route.scope_id)
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let provider = crate::replica::root::backup::provider_identity(&pa);
    let rk = state::route_key(g, &route.scope_id).map_err(err)?;
    let route_raw = need(view, Family::State, &rk)?;
    let (rev, actual, activation) = state::decode_route(&route_raw).map_err(err)?;
    prior(rev, applied)?;
    if actual != *route {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let raw = need(
        view,
        Family::State,
        &state::clock_key(g, &route.scope_id).map_err(err)?,
    )?;
    let (rev, scope_clock) = state::decode_clock(&raw).map_err(err)?;
    prior(rev, applied)?;
    if scope_clock > now {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let raw = need(
        view,
        Family::State,
        &state::authoritative_anchor_key(g, &owner.actor.execution_id).map_err(err)?,
    )?;
    let (rev, anchor) = AnchorState::decode(&raw).map_err(err)?;
    prior(rev, applied)?;
    if owner.require_current(&anchor, now).is_err() {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let mut facts = meta_state_machine::snapshot::AdminPreimages::default();
    // Explicit role selection by current owner digest. A root maintenance
    // holder is a read-only custody authority only after actual ClaimRecovery;
    // it cannot issue Preflight, START or Admit for a scoped writer.
    let maintenance = if verify {
        use meta_protocol::{
            scope::recovery::slots::{RecoveryRoleSlots, RecoveryVersionUse},
            snapshot::role,
        };
        let raw = need(
            view,
            Family::State,
            &role::role_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
        )?;
        let slots = RecoveryRoleSlots::decode(&raw).map_err(err)?;
        if !slots.revision.at_or_before(applied) {
            return inner.corrupt("current root maintenance role exceeds applied");
        }
        let role = if slots.ordinary.is_some() {
            slots.root_ordinary().ok()
        } else {
            slots
                .current
                .as_ref()
                .filter(|v| v.usage == RecoveryVersionUse::Ordinary)
        };
        role.map(|v| v.record_sha256()).transpose().map_err(err)? == Some(owner.scoped_role_sha256)
    } else {
        false
    };
    let selected_role = if maintenance {
        meta_state_machine::archive::require_current_archive_maintenance(
            view, g, route, owner, &anchor, applied, now, snapshot, &mut facts,
        )?
    } else {
        meta_state_machine::snapshot::require_current_scoped_admin(
            view,
            g,
            route,
            &owner.actor,
            &anchor,
            owner.credential_sha256,
            RETENTION,
            applied,
            snapshot.membership,
            scope_clock,
            now,
            &mut facts,
            false,
        )?
    };
    let Some((role, role_sha, _)) = selected_role else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    if role_sha != owner.scoped_role_sha256 {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let mut expires = role
        .expires_at
        .min(anchor.anchor.expires_at)
        .min(deadline.absolute_deadline());
    if expires <= now {
        return Ok(Err(ReadFailure::DeadlineExceeded));
    }
    let raw = need(
        view,
        Family::State,
        &state::receipt_budget_key(g, &route.scope_id).map_err(err)?,
    )?;
    let (rev, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    prior(rev, applied)?;
    let policy_raw = need(
        view,
        Family::State,
        &state::archive_retention_key(g, &route.scope_id).map_err(err)?,
    )?;
    let (rev, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    prior(rev, applied)?;
    let limits = policy.limits(&budget).map_err(err)?;
    let raw = need(
        view,
        Family::State,
        &state::archive_root_key(g, &route.scope_id).map_err(err)?,
    )?;
    let (rev, root) = ArchiveRoot::decode(&raw, limits).map_err(err)?;
    prior(rev, applied)?;
    let root_raw_sha = sha(&raw);
    let transfer_raw = need(
        view,
        Family::State,
        &state::archive_transfer_key(g, &route.scope_id).map_err(err)?,
    )?;
    let (tr, transfer) =
        ArchiveTransferState::decode(&transfer_raw, limits.max_object_bytes).map_err(err)?;
    transfer.require_applied(tr, applied).map_err(err)?;
    transfer.require_current_route(route).map_err(err)?;
    root.require_original_transfer(&transfer, limits)
        .map_err(err)?;
    let raw = need(
        view,
        Family::State,
        &state::archive_safety_key(g, &route.scope_id).map_err(err)?,
    )?;
    let (rev, safety) = ArchiveSafetyBarrier::decode(&raw, limits.max_object_bytes).map_err(err)?;
    prior(rev, applied)?;
    if safety.scope_id != route.scope_id || policy.scope_id != route.scope_id {
        return inner.corrupt("actual original receipt archive policy scope differs");
    }
    let root_commitment = root.commitment(limits).map_err(err)?;
    let policy_sha = sha(&policy_raw);
    let horizon = if !verify {
        let Ok((_, floor_until)) =
            crate::replica::authority::selection::require_live_ordinary_floor(inner, view, now)?
        else {
            return Ok(Err(ReadFailure::Unavailable));
        };
        if deadline.absolute_deadline() > floor_until
            || deadline.absolute_deadline() > role.expires_at
            || deadline.absolute_deadline() > anchor.anchor.expires_at
            || safety.coverage.progress.is_some()
        {
            return Ok(Err(ReadFailure::PermissionDenied));
        }
        expires = expires.min(floor_until);
        let Ok(v) = safety.require_current(
            owner,
            &root,
            &policy,
            sha(&route_raw),
            cluster,
            group,
            applied,
            now,
            limits,
        ) else {
            return Ok(Err(ReadFailure::PermissionDenied));
        };
        Some(v.required_archive_through)
    } else {
        None
    };
    Ok(Ok(ReceiptScopeCut {
        root_route,
        activation,
        expires,
        root,
        transfer_raw_sha: sha(&transfer_raw),
        root_raw_sha,
        transfer,
        limits,
        policy,
        budget,
        safety,
        route_sha: sha(&route_raw),
        root_commitment,
        policy_sha,
        horizon,
        maintenance,
        provider,
        provider_logical_id: pa.enrollment.logical_id,
        provider_process_incarnation: pa.enrollment.process_incarnation,
    }))
}
#[allow(clippy::too_many_arguments)]
pub(in crate::replica) async fn read_current_receipt_authority(
    raft: &ActualRaft,
    local: GroupPlacementIdentity,
    claim: BackupAuthorityClaim,
    provider_certificate: [u8; 32],
    original_peer_certificate: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<AuthorizedBackupOperation, ReadFailure> {
    if claim.route().cluster_incarnation != local.cluster_incarnation
        || claim.route().group_id != local.group_id
        || claim.absolute_deadline() != deadline.absolute_deadline()
        || provider_certificate == original_peer_certificate
        || original_peer_certificate == [0; 32]
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            let (slot_claim, owner, verify) = match &claim {
                BackupAuthorityClaim::Preflight { slot, .. } => (slot, &slot.owner, false),
                BackupAuthorityClaim::Preview(v) => (&v.slot, &v.slot.owner, false),
                BackupAuthorityClaim::Verify(v) => (&v.started.slot, &v.current_owner, true),
                BackupAuthorityClaim::Read(_) => return Ok(Err(ReadFailure::PermissionDenied)),
            };
            let route = &slot_claim.route;
            let Some(kind) = slot_claim.kind.archive_kind() else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let Some(operation) = slot_claim.archive_operation_id.as_ref() else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if operation.is_empty()
                || operation.len() > 128
                || slot_claim.sequence == 0
                || owner.credential_sha256 != original_peer_certificate
                || owner.actor.execution_id
                    != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let selected_cut = match selected_receipt_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                route,
                owner,
                provider_certificate,
                original_peer_certificate,
                verify,
                snapshot,
                deadline,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let ReceiptScopeCut {
                activation,
                expires,
                root,
                transfer,
                limits,
                policy,
                safety,
                route_sha,
                root_commitment,
                policy_sha,
                horizon,
                maintenance,
                provider,
                provider_logical_id,
                provider_process_incarnation,
                ..
            } = selected_cut;
            let g = selected.generation;
            let mut facts = meta_state_machine::snapshot::AdminPreimages::default();
            let mut preview_claim_id = None;
            let mut admission = None;
            match &claim {
                BackupAuthorityClaim::Preflight {
                    slot,
                    expected_applied,
                } => {
                    if *expected_applied != applied
                        || slot.required_through
                            != horizon
                                .ok_or_else(|| err("actual archive safety horizon missing"))?
                        || slot.required_through < slot.absolute_deadline
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    if transfer.active.is_idle() {
                        // Only exact currently selected terminal hot receipt and next
                        // namespace key can be preflighted before Begin; no generic PUT.
                        if kind != SlotKind::Receipt
                            || slot.sequence
                                != transfer
                                    .highwater
                                    .checked_add(1)
                                    .ok_or_else(|| err("archive sequence overflow"))?
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        let key = state::receipt_key(g, &route.scope_id, operation).map_err(err)?;
                        let Some(receipt_raw) = view.read(Family::Auxiliary, &key).map_err(err)?
                        else {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        };
                        let receipt = state::decode_operation_receipt(
                            &receipt_raw,
                            limits.max_receipt_payload,
                            limits.max_roster_anchors,
                        )
                        .map_err(err)?;
                        if receipt.operation_id().map_err(err)? != operation.as_slice()
                            || !within_terminal_watermark(
                                &receipt,
                                applied.index.min(policy.safe_through_revision),
                                policy.safe_before,
                            )
                            .map_err(err)?
                            || classify_terminal_receipt(&route.scope_id, &receipt).map_err(err)?
                                != TerminalReceiptClass::EligibleTerminal
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        let target = next_target(&transfer, kind, &receipt_raw)?;
                        if target != slot.target
                            || target.validate(limits.max_object_bytes).is_err()
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                    } else {
                        let Ok(original) = active_slot(&transfer, slot, kind) else {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        };
                        if transfer.active.receipt().is_none_or(|a| a.actor != *owner)
                            || !matches!(original.phase, SlotPhase::Reserved)
                            || original.dispatch != ProviderDispatch::Unstarted
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                    }
                }
                BackupAuthorityClaim::Preview(v) => {
                    let Ok(slot) = active_slot(&transfer, &v.slot, kind) else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    if transfer.active.receipt().is_none_or(|a| a.actor != *owner)
                        || !require_original_start(slot, v)
                        || !matches!(slot.phase, SlotPhase::Started(_))
                        || !matches!(slot.dispatch, ProviderDispatch::Started { .. })
                        || slot
                            .started_required_through
                            .is_none_or(|frozen| frozen < horizon.unwrap_or(now))
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let claim_id = transfer
                        .receipt_provider_claim_id(
                            v.slot.sequence,
                            kind,
                            v.started_at,
                            &provider,
                            limits.max_object_bytes,
                        )
                        .map_err(err)?;
                    let action = ArchiveAction::ProviderAdmit {
                        sequence: v.slot.sequence,
                        kind,
                        start_log: v.started_at,
                        provider: provider.clone(),
                        claim_id,
                    };
                    admission = Some(
                        ArchiveControlCommand::new(
                            route.clone(),
                            activation,
                            now,
                            root_commitment,
                            policy_sha,
                            owner,
                            &action,
                            limits,
                        )
                        .map_err(err)?,
                    );
                    preview_claim_id = Some(claim_id);
                }
                BackupAuthorityClaim::Verify(v) => {
                    let Ok(slot) = active_slot(&transfer, &v.started.slot, kind) else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    if transfer.active.receipt().is_none_or(|a| a.actor != *owner)
                        || !require_original_start(slot, &v.started)
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let ProviderDispatch::ProviderAdmitted(admitted) = &slot.dispatch else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    let original = match &slot.phase {
                        SlotPhase::Acknowledged(_, v) | SlotPhase::Verified(_, v, _) => v,
                        _ => return Ok(Err(ReadFailure::PermissionDenied)),
                    };
                    let Some(frozen) = slot.started_required_through else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    let required = if maintenance {
                        frozen
                    } else {
                        match safety.require_current(
                            owner, &root, &policy, route_sha, cluster, group, applied, now, limits,
                        ) {
                            Ok(v) => frozen.max(v.required_archive_through),
                            Err(_) => frozen,
                        }
                    };
                    if admitted != &v.admission
                        || original != &v.original
                        || slot.acknowledged_at != Some(v.acknowledged_at)
                        || v.required_through != required
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    meta_state_machine::archive::require_original_provider_slot_custody(
                        view, g, applied, route, slot, &mut facts,
                    )?;
                }
                BackupAuthorityClaim::Read(_) => return Ok(Err(ReadFailure::PermissionDenied)),
            }
            Ok(Ok(AuthorizedBackupOperation {
                observation: BackupAuthorityObservation {
                    publication: crate::replica::ReadPublication::new(deadline, now, expires),
                    applied,
                    expires_at: expires,
                    provider,
                    provider_logical_id,
                    provider_process_incarnation,
                    preview_claim_id,
                },
                admission,
                captured_preflight: None,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}

use crate::replica::root::backup::CapturedWitnessPreflight;
use meta_protocol::{
    index::pages::{PathReadLimits, MAX_PAGE_BYTES},
    index::DEPTH,
    object::ImmutableObjectRef,
    receipt::archive::index::{OriginalReadUse, OriginalReadWitness, WitnessProofSource},
};
#[derive(Clone, Debug)]
pub struct ReceiptIndexPathClaim {
    pub root_route: MetaScopeRoute,
    pub scope_route: MetaScopeRoute,
    pub sequence: u64,
    pub operation: Vec<u8>,
    pub owner: ArchiveAuthority,
    pub root_commitment: [u8; 32],
    pub expected_applied: PersistedLogId,
    pub original: ImmutableObjectRef,
    pub absolute_deadline: InstantValue,
    pub required_through: InstantValue,
    pub offset: u64,
    pub length: u64,
    pub witness_length: u64,
    pub witness_sha256: [u8; 32],
}
fn index_budget(limits: ArchiveLimits) -> io::Result<PathReadLimits> {
    let page = limits.max_object_bytes.min(MAX_PAGE_BYTES as u64);
    Ok(PathReadLimits {
        max_page_reads: DEPTH + 1,
        max_total_bytes: (DEPTH as u64 + 1)
            .checked_mul(page)
            .ok_or_else(|| err("receipt index witness byte bound"))?,
    })
}
struct ReceiptIndexCut {
    publication: crate::replica::ReadPublication,
    selected: ReceiptScopeCut,
    applied: PersistedLogId,
    budget: PathReadLimits,
}
#[allow(clippy::too_many_arguments)]
async fn index_path_cut(
    raft: &ActualRaft,
    claim: ReceiptIndexPathClaim,
    provider: [u8; 32],
    caller: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ReceiptIndexCut, ReadFailure> {
    if claim.root_route.scope_id != ROOT_DIRECTORY_SCOPE
        || claim.operation.is_empty()
        || claim.operation.len() > 128
        || claim.sequence == 0
        || claim.witness_length < 34
        || claim.witness_sha256 == [0; 32]
        || claim.root_commitment == [0; 32]
        || claim.expected_applied.index == 0
        || claim.offset != 0
        || claim.length == 0
        || u64::try_from(claim.original.size_bytes).ok() != Some(claim.length)
        || deadline.absolute_deadline() > claim.absolute_deadline
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            let context = match selected_receipt_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                &claim.scope_route,
                &claim.owner,
                provider,
                caller,
                false,
                snapshot,
                deadline,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Some(active) = context.transfer.active.receipt() else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let Some(horizon) = context.horizon else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if context.root_route != claim.root_route
                || context.root_commitment != claim.root_commitment
                || !claim.expected_applied.at_or_before(applied)
                || active.sequence != claim.sequence
                || active.operation_id != claim.operation
                || active.actor != claim.owner
                || active.route != claim.scope_route
                || !matches!(&active.receipt.phase, SlotPhase::Verified(..))
                || context.root.count == 0
                || claim.required_through != horizon
                || claim.required_through < claim.absolute_deadline
                || claim
                    .original
                    .validate(context.limits.max_object_bytes)
                    .is_err()
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let budget = index_budget(context.limits)?;
            if claim.witness_length
                > OriginalReadWitness::maximum_stream_bytes(budget).map_err(err)?
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(ReceiptIndexCut {
                publication: crate::replica::ReadPublication::new(deadline, now, context.expires),
                selected: context,
                applied,
                budget,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
fn index_observation(c: ReceiptIndexCut) -> BackupAuthorityObservation {
    BackupAuthorityObservation {
        publication: c.publication,
        applied: c.applied,
        expires_at: c.selected.expires,
        provider: c.selected.provider,
        provider_logical_id: c.selected.provider_logical_id,
        provider_process_incarnation: c.selected.provider_process_incarnation,
        preview_claim_id: None,
    }
}
pub(crate) async fn receipt_index_witness_preflight(
    raft: &ActualRaft,
    claim: ReceiptIndexPathClaim,
    provider: [u8; 32],
    caller: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CapturedWitnessPreflight, ReadFailure> {
    let c = index_path_cut(raft, claim, provider, caller, snapshot, deadline, clock).await?;
    Ok(CapturedWitnessPreflight {
        maximum_bytes: OriginalReadWitness::maximum_stream_bytes(c.budget)
            .map_err(|_| ReadFailure::Unavailable)?,
        expires_at: c.selected.expires,
        selected_provider: c.selected.provider,
    })
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn receipt_index_witness(
    raft: &ActualRaft,
    claim: ReceiptIndexPathClaim,
    source: Arc<dyn WitnessProofSource>,
    provider: [u8; 32],
    caller: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<BackupAuthorityObservation, ReadFailure> {
    if source.len() != claim.witness_length || source.sha256() != claim.witness_sha256 {
        return Err(ReadFailure::PermissionDenied);
    }
    let before = index_path_cut(
        raft,
        claim.clone(),
        provider,
        caller,
        snapshot,
        deadline,
        clock.clone(),
    )
    .await?;
    let deadline = before.publication.continuation(clock.as_ref())?;
    let selected = before.selected.clone();
    let operation = claim.operation.clone();
    let object = claim.original.clone();
    let usage = OriginalReadUse::Range {
        offset: claim.offset,
        length: claim.length,
    };
    let budget = before.budget;
    // Same bounded sealed spool owned by the admitted transport. No external
    // I/O or provider permission while an incomplete path is being validated.
    tokio::time::timeout_at(
        deadline.monotonic_end(),
        tokio::task::spawn_blocking(move || {
            OriginalReadWitness::require_index_operation_source(
                source.as_ref(),
                &selected.root,
                &selected.transfer,
                &operation,
                &object,
                usage,
                selected.limits,
                budget,
            )
        }),
    )
    .await
    .map_err(|_| ReadFailure::DeadlineExceeded)?
    .map_err(|_| ReadFailure::Unavailable)?
    .map_err(|_| ReadFailure::PermissionDenied)?;
    let after = index_path_cut(raft, claim, provider, caller, snapshot, deadline, clock).await?;
    let (x, y) = (&before.selected, &after.selected);
    if !before.applied.at_or_before(after.applied)
        || x.root_route != y.root_route
        || x.activation != y.activation
        || x.root_commitment != y.root_commitment
        || x.policy_sha != y.policy_sha
        || x.route_sha != y.route_sha
        || x.limits != y.limits
        || x.transfer != y.transfer
        || x.horizon != y.horizon
        || x.provider != y.provider
        || x.provider_logical_id != y.provider_logical_id
        || x.provider_process_incarnation != y.provider_process_incarnation
    {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(index_observation(after))
}

/// Ephemeral physical capacity observation only. It is tied to the exact
/// actual committed local vote, selector, membership, applied/tail and
/// immutable command. It is never an authorization or a persisted receipt.
pub(crate) struct ReceiptCapacityCredit {
    pub(crate) command_sha256: [u8; 32],
    pub(crate) selector_raw: Vec<u8>,
    pub(crate) membership_raw: Vec<u8>,
    pub(crate) applied: PersistedLogId,
    pub(crate) vote: meta_protocol::storage::PersistedVote,
}
