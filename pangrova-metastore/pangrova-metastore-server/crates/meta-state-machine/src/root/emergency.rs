//! Explicit signed root administrator recovery in one selected ApplyCore
//! transaction. No old actor, role, grant or UNKNOWN transfer is silently
//! cleared. Post-release recovery invalidates but retains the old floor.
use crate::preimage::{err, need, prior};
use meta_common::digest::sha256 as digest;
use meta_protocol::{
    command::TypedResponse,
    execution::owner::{self, ExecutionTokenHighwater},
    receipt::archive::{
        backup::{root_backup_key, RootBackupTransfer},
        retention::{AdmissionDecision, ArchiveRetentionPolicy},
        transfer::ArchiveTransferState,
        ReceiptKind,
    },
    root::actor::RootActorRejection as Reject,
    root::anchor::ROOT_RECOVERY_EXECUTION_ID,
    root::directory::{
        self, DirectoryBudget, GroupDescriptor, RootActorEnrollment, RootActorProcess, RouteState,
        ScopeRoute, ROOT_DIRECTORY_SCOPE,
    },
    root::emergency::{
        PostReleaseEmergencyAuthorityCut, RootEmergencyCommand, RootEmergencyReceipt,
    },
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    snapshot::role,
    state::{self, AnchorState, OperationReceipt, OwnerIndex, ReceiptBudget},
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use sha2::{Digest, Sha256};
use std::io;

fn size(k: &[u8], v: &[u8]) -> io::Result<u64> {
    u64::try_from(
        k.len()
            .checked_add(v.len())
            .ok_or_else(|| err("emergency actor occupancy overflow"))?,
    )
    .map_err(err)
}
/// Exact signed post-release custody cut. The original provider transfer
/// rows remain byte-for-byte selected, including any unknown START/admission.
/// This is the same selected physical root authority, not an external digest.
pub fn read_post_release_authority_cut(
    view: &ReadView<'_>,
    g: u64,
    prior_id: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    group: &GroupDescriptor,
    group_raw: &[u8],
    expires: meta_protocol::command::InstantValue,
    mut batch: Option<&mut AtomicBatch>,
) -> io::Result<PostReleaseEmergencyAuthorityCut> {
    use meta_protocol::{
        group::floor::advance::{GroupRecoveryPending, PriorRecoveryFloor},
        group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
        receipt::archive::ArchiveRoot,
        root::scope::scope_recovery_pending_key,
        scope::local::LocalScopeRoster,
    };
    let marker = RootGenesisCommitment::decode(&need(view, Family::HardState, ROOT_GENESIS_KEY)?)
        .map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(prior_id))
    {
        return Err(err("post-release emergency requires original release"));
    }
    let floor_key = group_recovery_floor_key(g).map_err(err)?;
    let floor_raw = need(view, Family::State, &floor_key)?;
    let floor = GroupRecoveryFloor::decode(&floor_raw).map_err(err)?;
    floor.require_applied(prior_id).map_err(err)?;
    let pending_key = scope_recovery_pending_key(g).map_err(err)?;
    let pending_raw = view.read(Family::State, &pending_key).map_err(err)?;
    let pending = pending_raw
        .as_ref()
        .map(|r| GroupRecoveryPending::decode(r))
        .transpose()
        .map_err(err)?;
    let provisioning = match pending.as_ref() {
        Some(GroupRecoveryPending::ScopeProvision(v)) => Some(v),
        _ => None,
    };
    let dk = directory::directory_budget_key(g).map_err(err)?;
    let dr = need(view, Family::State, &dk)?;
    let (rev, directory) = DirectoryBudget::decode(&dr).map_err(err)?;
    prior(rev, prior_id.index)?;
    let mut roster =
        LocalScopeRoster::begin(&directory, &marker, route, prior_id, provisioning).map_err(err)?;
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-EMERGENCY-SCOPE-CUSTODY-V2\0");
    digest.update(directory.scopes.to_be_bytes());
    let (lo, hi) = directory::scope_range(g).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    loop {
        let page = cursor.next_page(1, 128 * 1024).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("emergency scope roster no progress"));
        }
        for row in page.records {
            let scope = ScopeRoute::decode(&row.value).map_err(err)?;
            let r = scope.binding().map_err(err)?;
            let s = &r.scope_id;
            if directory::scope_key(g, s).map_err(err)? != row.key {
                return Err(err("emergency scope key mismatch"));
            }
            let q = if s.as_slice() == ROOT_DIRECTORY_SCOPE
                || provisioning.is_some_and(|p| p.route == r)
            {
                None
            } else {
                let qk =
                    meta_protocol::scope::recovery::release::scope_recovery_qualified_key(g, s)
                        .map_err(err)?;
                let qr = need(view, Family::State, &qk)?;
                let q =
                    meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&qr)
                        .map_err(err)?;
                if let Some(b) = batch.as_mut() {
                    b.compare(Family::State, &qk, Some(&qr)).map_err(err)?
                }
                Some(q)
            };
            roster.observe(&scope, q.as_ref()).map_err(err)?;
            let rk = state::route_key(g, s).map_err(err)?;
            let rr = need(view, Family::State, &rk)?;
            let (rev, physical, activation) = state::decode_route(&rr).map_err(err)?;
            prior(rev, prior_id.index)?;
            if physical != r || activation != 1 {
                return Err(err("emergency selected physical route mismatch"));
            }
            let pk = state::archive_retention_key(g, s).map_err(err)?;
            let pr = need(view, Family::State, &pk)?;
            let (rev, policy) = ArchiveRetentionPolicy::decode(&pr).map_err(err)?;
            prior(rev, prior_id.index)?;
            let bk = state::receipt_budget_key(g, s).map_err(err)?;
            let br = need(view, Family::State, &bk)?;
            let (rev, budget) = ReceiptBudget::decode(&br).map_err(err)?;
            prior(rev, prior_id.index)?;
            let limits = policy.limits(&budget).map_err(err)?;
            let ak = state::archive_root_key(g, s).map_err(err)?;
            let ar = need(view, Family::State, &ak)?;
            let (rev, root) = ArchiveRoot::decode(&ar, limits).map_err(err)?;
            prior(rev, prior_id.index)?;
            let tk = state::archive_transfer_key(g, s).map_err(err)?;
            let tr = need(view, Family::State, &tk)?;
            let (rev, transfer) =
                ArchiveTransferState::decode(&tr, policy.max_object_bytes).map_err(err)?;
            prior(rev, prior_id.index)?;
            root.require_original_transfer(&transfer, limits)
                .map_err(err)?;
            if policy.scope_id != *s || transfer.scope_id != *s {
                return Err(err("emergency original archive scope mismatch"));
            }
            digest.update((s.len() as u64).to_be_bytes());
            digest.update(s);
            for v in [&row.value, &rr, &pr, &br, &ar, &tr] {
                digest.update(Sha256::digest(v));
            }
            if s.as_slice() != ROOT_DIRECTORY_SCOPE {
                if let Some(b) = batch.as_mut() {
                    for (k, v) in [
                        (row.key, row.value),
                        (rk, rr),
                        (pk, pr),
                        (bk, br),
                        (ak, ar),
                        (tk, tr),
                    ] {
                        b.compare(Family::State, &k, Some(&v)).map_err(err)?;
                    }
                }
            }
        }
        if !page.has_more {
            break;
        }
    }
    roster.finish().map_err(err)?;
    if let Some(b) = batch.as_mut() {
        b.compare(Family::State, &pending_key, pending_raw.as_deref())
            .map_err(err)?;
        if floor.invalidated_at.is_some() {
            b.compare(Family::State, &floor_key, Some(&floor_raw))
                .map_err(err)?;
        }
    }
    Ok(PostReleaseEmergencyAuthorityCut {
        prior_floor: PriorRecoveryFloor::from_selected(&floor, &floor_raw).map_err(err)?,
        membership: group.membership_log_id,
        group_sha256: Sha256::digest(group_raw).into(),
        scoped_transfer_roster_sha256: digest.finalize().into(),
        pending_sha256: pending_raw.as_ref().map(|r| Sha256::digest(r).into()),
        maintenance_role_expires_at: expires,
    })
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &RootEmergencyCommand,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let intent = command.intent().map_err(err)?;
    let op = &intent.operation_id;
    let operation_digest = intent.digest().map_err(err)?;
    let revision = applied.index;
    let rejected = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: operation_digest,
        applied_revision: revision,
        reason,
    };
    let Some(before) = previous else {
        return Ok(rejected(Reject::StaleRoute));
    };
    let prev = before.index;
    let marker_raw = need(view, Family::HardState, ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker
        .ready
        .as_ref()
        .is_none_or(|r| !r.ready_at.at_or_before(before))
    {
        return Ok(rejected(Reject::PermissionDenied));
    }
    if command.verify(&marker, provider).is_err() {
        return Ok(rejected(Reject::PermissionDenied));
    }
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(err)?;
    prior(root.directory_revision, prev)?;
    if root.state != RouteState::Active
        || root.transfer_id.is_some()
        || root.binding().map_err(err)? != intent.route
    {
        return Ok(rejected(Reject::StaleRoute));
    }
    let route = &intent.route;
    let scope = ROOT_DIRECTORY_SCOPE;
    let group_key = directory::group_key(g, &route.group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, group) = GroupDescriptor::decode(&group_raw).map_err(err)?;
    prior(gr, prev)?;
    let membership_raw = need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?;
    let membership =
        PersistedStoredMembership::decode(&membership_raw, membership_limits).map_err(err)?;
    if group.cluster_incarnation != route.cluster_incarnation
        || group.group_id != route.group_id
        || group
            .require_current_membership(&membership, before)
            .is_err()
    {
        return Ok(rejected(Reject::StaleRoute));
    }
    let physical_key = state::route_key(g, scope).map_err(err)?;
    let physical_raw = need(view, Family::State, &physical_key)?;
    let (pr, physical, activation) = state::decode_route(&physical_raw).map_err(err)?;
    prior(pr, prev)?;
    if physical != *route || activation != 1 {
        return Ok(rejected(Reject::StaleRoute));
    }
    let clock_key = state::clock_key(g, scope).map_err(err)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (cr, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(cr, prev)?;
    let now = command.observed_at;
    if now < floor {
        return Ok(rejected(Reject::ClockRegression));
    }
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&marker_raw))
        .map_err(err)?;
    for (k, v) in [
        (root_key.as_slice(), root_raw.as_slice()),
        (group_key.as_slice(), group_raw.as_slice()),
        (physical_key.as_slice(), physical_raw.as_slice()),
    ] {
        batch.compare(Family::State, k, Some(v)).map_err(err)?;
    }

    // Exact shared receipt replay is allowed only with the original signed
    // intent, and new exact enrollment now current. No original old actor is
    // granted anything by a receipt. New mutation remains pre-release only.
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope,
            operation: op,
            kind: ReceiptKind::RootEmergency,
            intent_sha256: operation_digest,
        },
        command.archive_evidence.as_ref(),
        Some(batch),
    )?;
    let new_key = directory::actor_enrollment_key(g, intent.new_administrator.certificate_sha256)
        .map_err(err)?;
    let new_raw = view.read(Family::State, &new_key).map_err(err)?;
    let new_process = RootActorProcess::for_actor(&intent.new_administrator).map_err(err)?;
    let new_process_key = new_process.key(g).map_err(err)?;
    let new_process_raw = view.read(Family::State, &new_process_key).map_err(err)?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::RootEmergency(r)) => {
            let Some(raw) = new_raw.as_ref() else {
                return Ok(rejected(Reject::PermissionDenied));
            };
            let (nr, a) = RootActorEnrollment::decode(raw).map_err(err)?;
            prior(nr, prev)?;
            let Some(p) = new_process_raw.as_ref() else {
                return Err(err("emergency replay missing permanent new process"));
            };
            let (pr, index) = RootActorProcess::decode(p).map_err(err)?;
            prior(pr, prev)?;
            if a != intent.new_administrator
                || index != new_process
                || nr != r.applied_revision
                || r.previous_certificate != intent.old_certificate
                || r.new_certificate != a.certificate_sha256
                || r.previous_enrollment_revision != intent.old_enrollment_revision
                || r.anchor.owner_id != a.logical_id
                || r.anchor.owner_incarnation != a.process_incarnation
                || r.absolute_deadline != intent.absolute_deadline
            {
                return Ok(rejected(Reject::PermissionDenied));
            }
            batch
                .compare(Family::State, &new_key, Some(raw))
                .map_err(err)?;
            batch
                .compare(Family::State, &new_process_key, Some(p))
                .map_err(err)?;
            return Ok(TypedResponse::RootEmergency(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("root emergency original receipt kind mismatch"))
        }
        AdmissionDecision::Conflict => return Ok(rejected(Reject::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: operation_digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    if marker.retention_released.is_some() != intent.post_release.is_some() {
        return Ok(rejected(Reject::PermissionDenied));
    }
    if new_raw.is_some() || new_process_raw.is_some() {
        return Ok(rejected(Reject::Conflict));
    }
    let old_key = directory::actor_enrollment_key(g, intent.old_certificate).map_err(err)?;
    let Some(old_raw) = view.read(Family::State, &old_key).map_err(err)? else {
        return Ok(rejected(Reject::PermissionDenied));
    };
    let (or, mut old) = RootActorEnrollment::decode(&old_raw).map_err(err)?;
    prior(or, prev)?;
    let old_process = RootActorProcess::for_actor(&old).map_err(err)?;
    let old_process_key = old_process.key(g).map_err(err)?;
    let old_process_raw = need(view, Family::State, &old_process_key)?;
    let (pr, index) = RootActorProcess::decode(&old_process_raw).map_err(err)?;
    prior(pr, prev)?;
    if index != old_process {
        return Err(err("old root administrator permanent process mismatch"));
    }
    if intent
        .require_old(or, &old, &old_raw, &old_process_raw)
        .is_err()
    {
        return Ok(rejected(Reject::PermissionDenied));
    }
    let role_key = role::role_key(g, scope).map_err(err)?;
    let role_raw = view.read(Family::State, &role_key).map_err(err)?;
    if role_raw.as_deref().map(digest) != intent.old_scope_role_sha256 {
        return Ok(rejected(Reject::Conflict));
    }
    // Preserve the original transfer and backup rows byte-for-byte, including
    // any durable provider-admitted UNKNOWN. Exact signatures cannot clear
    // UNKNOWN, bless a nonexistent ACK, or authorize repeat provider PUT.
    let policy_key = state::archive_retention_key(g, scope).map_err(err)?;
    let policy_raw = need(view, Family::State, &policy_key)?;
    let (pr, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    prior(pr, prev)?;
    if policy.scope_id != scope {
        return Err(err("root emergency policy mismatch"));
    }
    let transfer_key = state::archive_transfer_key(g, scope).map_err(err)?;
    let transfer_raw = need(view, Family::State, &transfer_key)?;
    let (tr, transfer) =
        ArchiveTransferState::decode(&transfer_raw, policy.max_object_bytes).map_err(err)?;
    prior(tr, prev)?;
    let backup_key = root_backup_key(g).map_err(err)?;
    let backup_raw = need(view, Family::State, &backup_key)?;
    let (br, backup) = RootBackupTransfer::decode(&backup_raw).map_err(err)?;
    backup.require_applied(br, before).map_err(err)?;
    backup.require_owner(&transfer).map_err(err)?;
    if digest(&transfer_raw) != intent.transfer_sha256
        || digest(&backup_raw) != intent.backup_transfer_sha256
    {
        return Ok(rejected(Reject::Conflict));
    }
    let anchor_key = state::authoritative_anchor_key(g, ROOT_RECOVERY_EXECUTION_ID).map_err(err)?;
    let anchor_raw = view.read(Family::State, &anchor_key).map_err(err)?;
    let anchor = anchor_raw
        .as_ref()
        .map(|raw| {
            let (ar, a) = AnchorState::decode(raw).map_err(err)?;
            prior(ar, prev)?;
            Ok::<_, io::Error>(a)
        })
        .transpose()?;
    let old_index_key = state::authoritative_owner_index_key(
        g,
        &old.logical_id,
        &old.process_incarnation,
        ROOT_RECOVERY_EXECUTION_ID,
    )
    .map_err(err)?;
    let old_index_raw = view.read(Family::Auxiliary, &old_index_key).map_err(err)?;
    let index = old_index_raw
        .as_ref()
        .map(|raw| {
            let (ir, v) = OwnerIndex::decode(raw).map_err(err)?;
            prior(ir, prev)?;
            Ok::<_, io::Error>(v)
        })
        .transpose()?;
    let new_index_key = state::authoritative_owner_index_key(
        g,
        &intent.new_administrator.logical_id,
        &intent.new_administrator.process_incarnation,
        ROOT_RECOVERY_EXECUTION_ID,
    )
    .map_err(err)?;
    if view
        .read(Family::Auxiliary, &new_index_key)
        .map_err(err)?
        .is_some()
    {
        return Ok(rejected(Reject::Conflict));
    }
    let token_key = owner::token_key(g).map_err(err)?;
    let token_raw = need(view, Family::State, &token_key)?;
    let (trev, highwater) = ExecutionTokenHighwater::decode(&token_raw).map_err(err)?;
    prior(trev, prev)?;
    if let Some(a) = &anchor {
        highwater
            .require_issued(a.anchor.fencing_token)
            .map_err(err)?;
    }
    let current = match (
        anchor.as_ref(),
        anchor_raw.as_deref(),
        index,
        old_index_raw.as_deref(),
    ) {
        (None, None, None, None) => None,
        (Some(a), Some(raw), Some(index), Some(ir)) => {
            let (ar, _) = AnchorState::decode(raw).map_err(err)?;
            let (rr, _) = OwnerIndex::decode(ir).map_err(err)?;
            if ar != rr {
                return Err(err(
                    "root emergency original anchor/index outer revision mismatch",
                ));
            }
            Some((a, raw, index, ir))
        }
        _ => return Err(err("root emergency original anchor/index closure mismatch")),
    };
    let (next_token, issued) = match highwater.issue() {
        Ok(v) => v,
        Err(_) => return Ok(rejected(Reject::Capacity)),
    };
    let next = match intent.next_anchor(&old, current, issued, now) {
        Ok(v) => v,
        Err(_) => return Ok(rejected(Reject::Conflict)),
    };
    old.active = false;
    let old_value = old.encode(revision).map_err(err)?;
    let new_value = intent.new_administrator.encode(revision).map_err(err)?;
    let process_value = new_process.encode(revision).map_err(err)?;
    let db_key = directory::directory_budget_key(g).map_err(err)?;
    let db_raw = need(view, Family::State, &db_key)?;
    let (dr, mut db) = DirectoryBudget::decode(&db_raw).map_err(err)?;
    prior(dr, prev)?;
    db.actors = db
        .actors
        .checked_add(1)
        .ok_or_else(|| err("emergency actor count overflow"))?;
    db.bytes = db
        .bytes
        .checked_sub(size(&old_key, &old_raw)?)
        .and_then(|v| v.checked_add(size(&old_key, &old_value).ok()?))
        .and_then(|v| v.checked_add(size(&new_key, &new_value).ok()?))
        .and_then(|v| v.checked_add(size(&new_process_key, &process_value).ok()?))
        .ok_or_else(|| err("root emergency directory occupancy overflow"))?;
    if db.actors > db.max_actors
        || db
            .bytes
            .checked_add(db.reserved_group_bytes)
            .is_none_or(|n| n > db.max_bytes)
    {
        return Ok(rejected(Reject::Capacity));
    }
    let maintenance = if let Some(post) = &intent.post_release {
        if read_post_release_authority_cut(
            view,
            g,
            before,
            route,
            &group,
            &group_raw,
            post.maintenance_role_expires_at,
            Some(batch),
        )? != *post
            || post.maintenance_role_expires_at > next.anchor.expires_at
        {
            return Ok(rejected(Reject::Conflict));
        }
        let Some(raw) = role_raw.as_ref() else {
            return Ok(rejected(Reject::PermissionDenied));
        };
        let slots =
            meta_protocol::scope::recovery::slots::RecoveryRoleSlots::decode(raw).map_err(err)?;
        let old = slots
            .ordinary
            .as_ref()
            .or(slots.current.as_ref())
            .ok_or_else(|| err("emergency original root role absent"))?;
        if old.record.credential_sha256 != intent.old_certificate
            || old.record.actor.fencing_token >= issued
        {
            return Ok(rejected(Reject::Conflict));
        }
        let epoch = slots
            .current
            .iter()
            .chain(slots.pending.iter())
            .chain(slots.ordinary.iter())
            .map(|v| v.record.epoch)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| err("emergency role epoch exhausted"))?;
        let role = meta_protocol::snapshot::role::SnapshotArchiveAdminRole {
            route: route.clone(),
            credential_sha256: intent.new_administrator.certificate_sha256,
            actor: meta_protocol::receipt::archive::transfer::ArchiveActor {
                execution_id: next.anchor.execution_id.clone(),
                owner_id: next.anchor.owner_id.clone(),
                owner_incarnation: next.anchor.owner_incarnation.clone(),
                fencing_token: issued,
            },
            root_route_sha256: digest(&root_raw),
            target_route_sha256: digest(&root_raw),
            group_sha256: digest(&group_raw),
            root_actor_sha256: digest(&new_value),
            root_membership: group.membership_log_id,
            issued_at: applied,
            last_change: applied,
            last_intent_sha256: operation_digest,
            epoch,
            capabilities: role::INSTALL | role::RETENTION,
            issued_clock: now,
            expires_at: post.maintenance_role_expires_at,
            active: true,
        };
        Some(
            slots
                .emergency_root_role(role, applied)
                .map_err(err)?
                .encode()
                .map_err(err)?,
        )
    } else {
        None
    };
    let receipt = RootEmergencyReceipt {
        operation_id: op.clone(),
        intent_sha256: operation_digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        previous_certificate: intent.old_certificate,
        new_certificate: intent.new_administrator.certificate_sha256,
        previous_enrollment_revision: intent.old_enrollment_revision,
        anchor: next.anchor.clone(),
        anchor_version: next.version,
    };
    let receipt = OperationReceipt::RootEmergency(receipt);
    let receipt_key = state::receipt_key(g, scope, op).map_err(err)?;
    let budget_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (rr, budget) = ReceiptBudget::decode(&budget_raw).map_err(err)?;
    prior(rr, prev)?;
    let count = state::operation_receipt_storage_bytes(
        scope,
        &receipt,
        budget.max_receipt_payload as usize,
    )
    .map_err(err)?;
    let Some(budget) = budget.admit_encoded_bytes(count).map_err(err)? else {
        return Ok(rejected(Reject::Capacity));
    };
    for (k, v) in [
        (clock_key.as_slice(), Some(clock_raw.as_slice())),
        (old_key.as_slice(), Some(old_raw.as_slice())),
        (old_process_key.as_slice(), Some(old_process_raw.as_slice())),
        (new_key.as_slice(), None),
        (new_process_key.as_slice(), None),
        (role_key.as_slice(), role_raw.as_deref()),
        (transfer_key.as_slice(), Some(transfer_raw.as_slice())),
        (backup_key.as_slice(), Some(backup_raw.as_slice())),
        (anchor_key.as_slice(), anchor_raw.as_deref()),
        (token_key.as_slice(), Some(token_raw.as_slice())),
        (db_key.as_slice(), Some(db_raw.as_slice())),
        (budget_key.as_slice(), Some(budget_raw.as_slice())),
    ] {
        batch.compare(Family::State, k, v).map_err(err)?
    }
    batch
        .compare(Family::Auxiliary, &old_index_key, old_index_raw.as_deref())
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &new_index_key, None)
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    if let Some(role) = maintenance {
        crate::recovery::horizon::invalidate_selected(view, g, before, applied, batch)?;
        batch.put(Family::State, &role_key, &role).map_err(err)?;
    }
    batch
        .put(Family::State, &old_key, &old_value)
        .map_err(err)?;
    batch
        .put(Family::State, &new_key, &new_value)
        .map_err(err)?;
    batch
        .put(Family::State, &new_process_key, &process_value)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &anchor_key,
            &next.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &token_key,
            &next_token.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::State, &db_key, &db.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &budget_key,
            &budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, revision).map_err(err)?,
        )
        .map_err(err)?;
    if old_index_raw.is_some() {
        batch
            .delete(Family::Auxiliary, &old_index_key)
            .map_err(err)?
    }
    batch
        .put(
            Family::Auxiliary,
            &new_index_key,
            &OwnerIndex {
                token: issued,
                version: next.version,
            }
            .encode(revision)
            .map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::Auxiliary,
            &receipt_key,
            &receipt
                .encode(budget.max_receipt_payload as usize)
                .map_err(err)?,
        )
        .map_err(err)?;
    let OperationReceipt::RootEmergency(receipt) = receipt else {
        return Err(err("emergency exact receipt construction failed"));
    };
    Ok(TypedResponse::RootEmergency(receipt))
}

/// Selected original signed recovery admission. ReadyForProposal is not a
/// successful mutation or authority grant; the sole deterministic stage
/// revalidates the exact same signed/selected facts and commits atomically.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EmergencyPreflight {
    ReadyForProposal,
    ExactReplay(RootEmergencyReceipt),
    Rejected(Reject),
    ArchiveUnavailable,
}
/// Read-only, selected current cut. No fake future applied index or write
/// batch, and no external provider I/O under the selected state guard.
pub fn prepare_current_emergency(
    view: &ReadView<'_>,
    g: u64,
    before: PersistedLogId,
    command: &RootEmergencyCommand,
    authenticated_new_leaf: [u8; 32],
    membership_limits: MembershipLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<EmergencyPreflight> {
    use EmergencyPreflight::*;
    let intent = command.intent().map_err(err)?;
    let op = &intent.operation_id;
    let scope = ROOT_DIRECTORY_SCOPE;
    let route = &intent.route;
    let prev = before.index;
    if intent.new_administrator.certificate_sha256 != authenticated_new_leaf {
        return Ok(Rejected(Reject::PermissionDenied));
    }
    let marker = RootGenesisCommitment::decode(&need(view, Family::HardState, ROOT_GENESIS_KEY)?)
        .map_err(err)?;
    if marker
        .ready
        .as_ref()
        .is_none_or(|r| !r.ready_at.at_or_before(before))
        || command.verify(&marker, provider).is_err()
    {
        return Ok(Rejected(Reject::PermissionDenied));
    }
    let root_key = directory::scope_key(g, scope).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(err)?;
    prior(root.directory_revision, prev)?;
    if root.state != RouteState::Active
        || root.transfer_id.is_some()
        || root.binding().map_err(err)? != *route
    {
        return Ok(Rejected(Reject::StaleRoute));
    }
    let group_key = directory::group_key(g, &route.group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, group) = GroupDescriptor::decode(&group_raw).map_err(err)?;
    prior(gr, prev)?;
    let membership = PersistedStoredMembership::decode(
        &need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?,
        membership_limits,
    )
    .map_err(err)?;
    if group.cluster_incarnation != route.cluster_incarnation
        || group.group_id != route.group_id
        || group
            .require_current_membership(&membership, before)
            .is_err()
    {
        return Ok(Rejected(Reject::StaleRoute));
    }
    let pk = state::route_key(g, scope).map_err(err)?;
    let (pr, physical, activation) =
        state::decode_route(&need(view, Family::State, &pk)?).map_err(err)?;
    prior(pr, prev)?;
    if physical != *route || activation != 1 {
        return Ok(Rejected(Reject::StaleRoute));
    }
    let ck = state::clock_key(g, scope).map_err(err)?;
    let (cr, floor) = state::decode_clock(&need(view, Family::State, &ck)?).map_err(err)?;
    prior(cr, prev)?;
    let now = command.observed_at;
    if now < floor {
        return Ok(Rejected(Reject::ClockRegression));
    }
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope,
            operation: op,
            kind: ReceiptKind::RootEmergency,
            intent_sha256: intent.digest().map_err(err)?,
        },
        command.archive_evidence.as_ref(),
        None,
    )?;
    let new_key = directory::actor_enrollment_key(g, intent.new_administrator.certificate_sha256)
        .map_err(err)?;
    let new_raw = view.read(Family::State, &new_key).map_err(err)?;
    let new_process = RootActorProcess::for_actor(&intent.new_administrator).map_err(err)?;
    let new_process_key = new_process.key(g).map_err(err)?;
    let new_process_raw = view.read(Family::State, &new_process_key).map_err(err)?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::RootEmergency(r)) => {
            let Some(raw) = new_raw.as_ref() else {
                return Ok(Rejected(Reject::PermissionDenied));
            };
            let (nr, a) = RootActorEnrollment::decode(raw).map_err(err)?;
            prior(nr, prev)?;
            let Some(raw) = new_process_raw.as_ref() else {
                return Err(err("emergency replay missing permanent new process"));
            };
            let (pr, index) = RootActorProcess::decode(raw).map_err(err)?;
            prior(pr, prev)?;
            if a != intent.new_administrator
                || index != new_process
                || nr != r.applied_revision
                || r.previous_certificate != intent.old_certificate
                || r.new_certificate != a.certificate_sha256
                || r.previous_enrollment_revision != intent.old_enrollment_revision
                || r.anchor.owner_id != a.logical_id
                || r.anchor.owner_incarnation != a.process_incarnation
                || r.absolute_deadline != intent.absolute_deadline
            {
                return Ok(Rejected(Reject::PermissionDenied));
            }
            return Ok(ExactReplay(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("root emergency original receipt kind mismatch"))
        }
        AdmissionDecision::Conflict => return Ok(Rejected(Reject::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => return Ok(ArchiveUnavailable),
        AdmissionDecision::ProvenNewOperation => (),
    }
    if marker.retention_released.is_some() != intent.post_release.is_some() {
        return Ok(Rejected(Reject::PermissionDenied));
    }
    if new_raw.is_some() || new_process_raw.is_some() {
        return Ok(Rejected(Reject::Conflict));
    }
    let old_key = directory::actor_enrollment_key(g, intent.old_certificate).map_err(err)?;
    let Some(old_raw) = view.read(Family::State, &old_key).map_err(err)? else {
        return Ok(Rejected(Reject::PermissionDenied));
    };
    let (or, old) = RootActorEnrollment::decode(&old_raw).map_err(err)?;
    prior(or, prev)?;
    let old_process = RootActorProcess::for_actor(&old).map_err(err)?;
    let pk = old_process.key(g).map_err(err)?;
    let process_raw = need(view, Family::State, &pk)?;
    let (pr, index) = RootActorProcess::decode(&process_raw).map_err(err)?;
    prior(pr, prev)?;
    if index != old_process {
        return Err(err("old root administrator permanent process mismatch"));
    }
    if intent
        .require_old(or, &old, &old_raw, &process_raw)
        .is_err()
    {
        return Ok(Rejected(Reject::PermissionDenied));
    }
    let rk = role::role_key(g, scope).map_err(err)?;
    let role_raw = view.read(Family::State, &rk).map_err(err)?;
    if role_raw.as_deref().map(digest) != intent.old_scope_role_sha256 {
        return Ok(Rejected(Reject::Conflict));
    }
    let pk = state::archive_retention_key(g, scope).map_err(err)?;
    let (pr, policy) =
        ArchiveRetentionPolicy::decode(&need(view, Family::State, &pk)?).map_err(err)?;
    prior(pr, prev)?;
    if policy.scope_id != scope {
        return Err(err("root emergency policy mismatch"));
    }
    let tk = state::archive_transfer_key(g, scope).map_err(err)?;
    let tr = need(view, Family::State, &tk)?;
    let (trv, transfer) =
        ArchiveTransferState::decode(&tr, policy.max_object_bytes).map_err(err)?;
    prior(trv, prev)?;
    let bk = root_backup_key(g).map_err(err)?;
    let br = need(view, Family::State, &bk)?;
    let (brev, backup) = RootBackupTransfer::decode(&br).map_err(err)?;
    backup.require_applied(brev, before).map_err(err)?;
    backup.require_owner(&transfer).map_err(err)?;
    if digest(&tr) != intent.transfer_sha256 || digest(&br) != intent.backup_transfer_sha256 {
        return Ok(Rejected(Reject::Conflict));
    }
    let ak = state::authoritative_anchor_key(g, ROOT_RECOVERY_EXECUTION_ID).map_err(err)?;
    let anchor_raw = view.read(Family::State, &ak).map_err(err)?;
    let anchor = anchor_raw
        .as_ref()
        .map(|raw| {
            let (ar, a) = AnchorState::decode(raw).map_err(err)?;
            prior(ar, prev)?;
            Ok::<_, io::Error>((ar, a))
        })
        .transpose()?;
    let ik = state::authoritative_owner_index_key(
        g,
        &old.logical_id,
        &old.process_incarnation,
        ROOT_RECOVERY_EXECUTION_ID,
    )
    .map_err(err)?;
    let ir = view.read(Family::Auxiliary, &ik).map_err(err)?;
    let index = ir
        .as_ref()
        .map(|r| {
            let (rev, v) = OwnerIndex::decode(r).map_err(err)?;
            prior(rev, prev)?;
            Ok::<_, io::Error>((rev, v))
        })
        .transpose()?;
    let nik = state::authoritative_owner_index_key(
        g,
        &intent.new_administrator.logical_id,
        &intent.new_administrator.process_incarnation,
        ROOT_RECOVERY_EXECUTION_ID,
    )
    .map_err(err)?;
    if view.read(Family::Auxiliary, &nik).map_err(err)?.is_some() {
        return Ok(Rejected(Reject::Conflict));
    }
    let tk = owner::token_key(g).map_err(err)?;
    let (tr, highwater) =
        ExecutionTokenHighwater::decode(&need(view, Family::State, &tk)?).map_err(err)?;
    prior(tr, prev)?;
    if let Some((_, a)) = &anchor {
        highwater
            .require_issued(a.anchor.fencing_token)
            .map_err(err)?;
    }
    let current = match (anchor.as_ref(), anchor_raw.as_deref(), index, ir.as_deref()) {
        (None, None, None, None) => None,
        (Some((ar, a)), Some(raw), Some((rr, index)), Some(ir)) => {
            if *ar != rr {
                return Err(err(
                    "root emergency original anchor/index outer revision mismatch",
                ));
            }
            Some((a, raw, index, ir))
        }
        _ => return Err(err("root emergency original anchor/index closure mismatch")),
    };
    let (_, issued) = match highwater.issue() {
        Ok(v) => v,
        Err(_) => return Ok(Rejected(Reject::Capacity)),
    };
    let next = match intent.next_anchor(&old, current, issued, now) {
        Ok(v) => v,
        Err(_) => return Ok(Rejected(Reject::Conflict)),
    };
    if let Some(post) = &intent.post_release {
        if read_post_release_authority_cut(
            view,
            g,
            before,
            route,
            &group,
            &group_raw,
            post.maintenance_role_expires_at,
            None,
        )? != *post
            || post.maintenance_role_expires_at > next.anchor.expires_at
        {
            return Ok(Rejected(Reject::Conflict));
        }
        let Some(raw) = role_raw.as_ref() else {
            return Ok(Rejected(Reject::PermissionDenied));
        };
        let slots =
            meta_protocol::scope::recovery::slots::RecoveryRoleSlots::decode(raw).map_err(err)?;
        let old = slots
            .ordinary
            .as_ref()
            .or(slots.current.as_ref())
            .ok_or_else(|| err("emergency original root role absent"))?;
        if old.record.credential_sha256 != intent.old_certificate
            || old.record.actor.fencing_token >= issued
        {
            return Ok(Rejected(Reject::Conflict));
        }
    }
    Ok(ReadyForProposal)
}
