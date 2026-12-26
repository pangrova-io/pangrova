//! Sole selected generation retirement stage. No provider request,
//! independent transaction/commit, or separate progress authority. The
//! authenticated archive control transition invokes this stage only after its
//! selected archive actor, retention watermark and hot-miss proof admissions
//! have been verified on the same pinned view.
use meta_common::digest::sha256 as sha;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    receipt::archive::{
        index::OriginalPath,
        retention::{
            plan_terminal_retirement, ArchiveRetentionPolicy, RetirementInput, RetirementPlan,
        },
        safety::ArchiveSafetyBarrier,
        transfer::{ArchiveAuthority, ArchiveTransferState},
        ArchiveInsertCoverage, ArchiveLeaf, ArchiveRoot,
    },
    state::{
        self, decode_operation_receipt, operation_receipt_storage_bytes, AnchorState, ReceiptBudget,
    },
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn prior(revision: u64, previous: u64) -> io::Result<()> {
    if revision > previous {
        return Err(err(
            "archive current persisted value exceeds selected applied boundary",
        ));
    }
    Ok(())
}

/// Private typed command body preparation, not a public authenticated command.
/// The actual original actor must verify transfer/hold and sign/propose exactly
/// these facts through the sole canonical command model before activation.
pub struct VerifiedRetirement<'a> {
    pub route: &'a MetaScopeRoute,
    pub activation_version: u64,
    pub observed_at: InstantValue,
    pub actor: &'a ArchiveAuthority,
    pub transfer_sequence: u64,
    pub expected_root: [u8; 32],
    pub expected_policy_sha256: [u8; 32],
    pub old_path: &'a OriginalPath,
    pub leaf: &'a ArchiveLeaf,
    pub new_index_object: ImmutableObjectRef,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetirementRejection {
    StaleRoute,
    StaleRoot,
    StalePolicy,
    ActorOrTransferUnavailable,
    HotReceiptUnknown,
    RetentionNotSafe,
    InvalidProof,
}
#[derive(Clone, Debug)]
pub enum StagedRetirement {
    Applied(RetirementPlan),
    NotAdmitted(RetirementRejection),
}

fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(ioerr)?
        .ok_or_else(|| err("provisioned archive scope missing exact original state"))
}
/// All preimages are read from one exact selected view. Return explicit
/// nonadmission for stale/unavailable external evidence. Corruption in
/// selected durable state is a hard error. Nothing commits here: exact outer
/// ApplyCore selector/progress/membership CAS must commit all staged changes.
pub fn stage_terminal_retirement(
    view: &ReadView<'_>,
    generation: u64,
    previous_id: PersistedLogId,
    applied: PersistedLogId,
    command: VerifiedRetirement<'_>,
    batch: &mut AtomicBatch,
    membership_limits: meta_protocol::storage::MembershipLimits,
) -> io::Result<StagedRetirement> {
    use RetirementRejection::*;
    let previous = previous_id.index;
    let revision = applied.index;
    if previous.checked_add(1) != Some(revision) || !previous_id.at_or_before(applied) {
        return Err(err(
            "retirement must share exact contiguous committed apply",
        ));
    }
    if command.route.validate().is_err()
        || command.activation_version == 0
        || command.route.scope_id != command.leaf.scope_id
    {
        return Ok(StagedRetirement::NotAdmitted(InvalidProof));
    }
    let scope = &command.route.scope_id;
    let route_key = state::route_key(generation, scope).map_err(ioerr)?;
    let Some(route_raw) = view.read(Family::State, &route_key).map_err(ioerr)? else {
        return Ok(StagedRetirement::NotAdmitted(StaleRoute));
    };
    let (route_rev, route, activation) = state::decode_route(&route_raw).map_err(ioerr)?;
    prior(route_rev, previous)?;
    if route.scope_id != *scope {
        return Err(err("archive route key identity mismatch"));
    }
    if &route != command.route || activation != command.activation_version {
        return Ok(StagedRetirement::NotAdmitted(StaleRoute));
    }
    let clock_key = state::clock_key(generation, scope).map_err(ioerr)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (clock_rev, stored_clock) = state::decode_clock(&clock_raw).map_err(ioerr)?;
    prior(clock_rev, previous)?;
    if command.observed_at.validate().is_err()
        || command.observed_at.nano % 1000 != 0
        || command.observed_at < stored_clock
    {
        return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable));
    }
    let clock = command.observed_at;
    let budget_key = state::receipt_budget_key(generation, scope).map_err(ioerr)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (budget_rev, budget) = ReceiptBudget::decode(&budget_raw).map_err(ioerr)?;
    prior(budget_rev, previous)?;
    let policy_key = state::archive_retention_key(generation, scope).map_err(ioerr)?;
    let policy_raw = need(view, Family::State, &policy_key)?;
    let (policy_rev, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;
    prior(policy_rev, previous)?;
    if policy.scope_id != *scope || policy.safe_before > stored_clock {
        return Err(err("committed archive retention scope or clock mismatch"));
    }
    if sha(&policy_raw) != command.expected_policy_sha256 {
        return Ok(StagedRetirement::NotAdmitted(StalePolicy));
    }
    let limits = policy.limits(&budget).map_err(ioerr)?;
    let root_key = state::archive_root_key(generation, scope).map_err(ioerr)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let (root_rev, root) = ArchiveRoot::decode(&root_raw, limits).map_err(ioerr)?;
    prior(root_rev, previous)?;
    if root.scope_id != *scope {
        return Err(err("committed archive root scope mismatch"));
    }
    if root.commitment(limits).map_err(ioerr)? != command.expected_root {
        return Ok(StagedRetirement::NotAdmitted(StaleRoot));
    }
    let receipt_key =
        state::receipt_key(generation, scope, &command.leaf.operation_id).map_err(ioerr)?;
    let Some(receipt_raw) = view.read(Family::Auxiliary, &receipt_key).map_err(ioerr)? else {
        return Ok(StagedRetirement::NotAdmitted(HotReceiptUnknown));
    };
    let actual = decode_operation_receipt(
        &receipt_raw,
        limits.max_receipt_payload,
        limits.max_roster_anchors,
    )
    .map_err(ioerr)?;
    prior(actual.applied_revision().map_err(ioerr)?, previous)?;
    if meta_protocol::receipt::archive::safety::classify_terminal_receipt(scope, &actual)
        .map_err(ioerr)?
        != meta_protocol::receipt::archive::safety::TerminalReceiptClass::EligibleTerminal
    {
        return Ok(StagedRetirement::NotAdmitted(RetentionNotSafe));
    }
    if actual.operation_id().map_err(ioerr)? != command.leaf.operation_id
        || actual.encode(limits.max_receipt_payload).map_err(ioerr)? != receipt_raw
    {
        return Err(err("hot receipt canonical key/body mismatch"));
    }
    let actual_bytes = operation_receipt_storage_bytes(scope, &actual, limits.max_receipt_payload)
        .map_err(ioerr)?;
    if actual_bytes
        != u64::try_from(
            receipt_key
                .len()
                .checked_add(receipt_raw.len())
                .ok_or_else(|| err("hot receipt byte overflow"))?,
        )
        .map_err(ioerr)?
        || budget.used_count == 0
        || budget.used_bytes < actual_bytes
    {
        return Err(err("hot receipt committed occupancy mismatch"));
    }
    if !meta_protocol::receipt::archive::safety::within_terminal_watermark(
        &actual,
        policy.safe_through_revision,
        policy.safe_before,
    )
    .map_err(ioerr)?
    {
        return Ok(StagedRetirement::NotAdmitted(RetentionNotSafe));
    }
    if command.actor.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
        return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable));
    }
    let anchor_key = state::anchor_key(
        generation,
        meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE,
        &command.actor.actor.execution_id,
    )
    .map_err(ioerr)?;
    let Some(anchor_raw) = view.read(Family::State, &anchor_key).map_err(ioerr)? else {
        return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable));
    };
    let (anchor_rev, anchor) = AnchorState::decode(&anchor_raw).map_err(ioerr)?;
    prior(anchor_rev, previous)?;
    if anchor.anchor.execution_id != command.actor.actor.execution_id {
        return Err(err("archive actor anchor key mismatch"));
    }
    let transfer_key = state::archive_transfer_key(generation, scope).map_err(ioerr)?;
    let transfer_raw = need(view, Family::State, &transfer_key)?;
    let (transfer_rev, transfer) =
        ArchiveTransferState::decode(&transfer_raw, limits.max_object_bytes).map_err(ioerr)?;
    prior(transfer_rev, previous)?;
    transfer
        .require_applied(transfer_rev, previous_id)
        .map_err(ioerr)?;
    transfer.require_current_route(&route).map_err(ioerr)?;
    if transfer.scope_id != *scope || transfer.cluster_incarnation != route.cluster_incarnation {
        return Err(err("archive transfer current scope/cluster mismatch"));
    }
    if transfer
        .active
        .receipt()
        .is_none_or(|a| a.sequence != command.transfer_sequence)
    {
        return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable));
    }
    let mut admin_preimages = crate::snapshot::AdminPreimages::default();
    let selected_admin = if scope.as_slice() == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE
    {
        crate::snapshot::require_current_admin(
            view,
            generation,
            &route,
            &command.actor.actor,
            &anchor,
            command.actor.credential_sha256,
            meta_protocol::snapshot::role::RETENTION,
            previous_id,
            membership_limits,
            stored_clock,
            clock,
            &mut admin_preimages,
        )?
    } else {
        crate::snapshot::require_current_scoped_admin(
            view,
            generation,
            &route,
            &command.actor.actor,
            &anchor,
            command.actor.credential_sha256,
            meta_protocol::snapshot::role::RETENTION,
            previous_id,
            membership_limits,
            stored_clock,
            clock,
            &mut admin_preimages,
            false,
        )?
    };
    let Some((_, role_sha, _)) = selected_admin else {
        return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable));
    };
    if role_sha != command.actor.scoped_role_sha256 {
        return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable));
    }
    let safety_key = state::archive_safety_key(generation, scope).map_err(ioerr)?;
    let safety_raw = need(view, Family::State, &safety_key)?;
    let (safety_rev, safety) =
        ArchiveSafetyBarrier::decode(&safety_raw, limits.max_object_bytes).map_err(ioerr)?;
    prior(safety_rev, previous)?;
    if !crate::recovery::horizon::require_current(
        view,
        generation,
        previous_id,
        &route,
        clock,
        membership_limits,
        batch,
    )? {
        return Ok(StagedRetirement::NotAdmitted(RetentionNotSafe));
    }
    let verified = match safety.require_current(
        command.actor,
        &root,
        &policy,
        sha(&route_raw),
        &route.cluster_incarnation,
        &route.group_id,
        previous_id,
        clock,
        limits,
    ) {
        Ok(v) => v,
        Err(_) => return Ok(StagedRetirement::NotAdmitted(RetentionNotSafe)),
    };
    let active = transfer
        .active
        .receipt()
        .ok_or_else(|| err("missing active exact transfer"))?;
    let coverage = match (
        active.receipt.retention(),
        active.index.as_ref().and_then(|v| v.retention().ok()),
    ) {
        (Ok(chunk), Some(index)) => ArchiveInsertCoverage {
            chunk: chunk.clone(),
            index: index.clone(),
            required: verified.required_archive_through,
            observed_clock: clock,
        },
        _ => return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable)),
    };
    let cleared = match transfer.finish_verified(
        command.actor,
        &anchor,
        clock,
        &root,
        command.leaf,
        &command.new_index_object,
        limits,
    ) {
        Ok(v) => v,
        Err(_) => return Ok(StagedRetirement::NotAdmitted(ActorOrTransferUnavailable)),
    };
    if command
        .old_path
        .require_original_namespace(&transfer, limits)
        .is_err()
    {
        return Ok(StagedRetirement::NotAdmitted(InvalidProof));
    }
    let canonical_page = match meta_protocol::receipt::archive::index::prepare_page(
        &root,
        command.old_path,
        command.leaf,
        limits,
    ) {
        Ok(v) => v,
        Err(_) => return Ok(StagedRetirement::NotAdmitted(InvalidProof)),
    };
    // Both original provider readbacks are already durably VERIFIED. Recreate
    // their expected bytes from actual selected hot receipt and canonical path
    // rather than replicating full external objects in another Raft entry.
    let plan = match plan_terminal_retirement(
        RetirementInput {
            root: &root,
            policy: &policy,
            budget: &budget,
            barrier: &safety,
            actor: command.actor,
            route_sha256: sha(&route_raw),
            cluster: &route.cluster_incarnation,
            group: &route.group_id,
            coverage,
            current_applied: previous_id,
            committed_clock: clock,
            old_path: command.old_path,
            leaf: command.leaf,
            exact_hot_receipt: &receipt_raw,
            verified_receipt_chunk: &receipt_raw,
            new_index_object: command.new_index_object,
            verified_index_page: &canonical_page,
        },
        revision,
    ) {
        Ok(v) => v,
        Err(_) => return Ok(StagedRetirement::NotAdmitted(InvalidProof)),
    };
    // Encode both next values before staging any mutation.
    let next_root = plan.root.next.encode(revision, limits).map_err(ioerr)?;
    let next_budget = plan.next_budget.encode(revision).map_err(ioerr)?;
    let next_transfer = cleared
        .encode(revision, limits.max_object_bytes)
        .map_err(ioerr)?;
    let mut carried = safety
        .carry_after_verified_insert(&root, &plan.root.next, limits)
        .map_err(ioerr)?;
    if let Some(proof) = &safety.coverage.completed {
        if let Ok(next) = proof.carry_verified_insert(
            &root,
            &transfer,
            &cleared,
            &plan.root,
            sha(&policy_raw),
            applied,
            limits,
        ) {
            carried.coverage.completed = Some(next);
        }
    }
    let next_safety = carried
        .encode(revision, limits.max_object_bytes)
        .map_err(ioerr)?;
    for (family, key, raw) in [
        (Family::State, &route_key, &route_raw),
        (Family::State, &clock_key, &clock_raw),
        (Family::State, &policy_key, &policy_raw),
        (Family::State, &root_key, &root_raw),
        (Family::State, &budget_key, &budget_raw),
        (Family::State, &anchor_key, &anchor_raw),
        (Family::State, &transfer_key, &transfer_raw),
        (Family::State, &safety_key, &safety_raw),
        (Family::Auxiliary, &receipt_key, &receipt_raw),
    ] {
        batch.compare(family, key, Some(raw)).map_err(ioerr)?;
    }
    admin_preimages.stage(batch)?;
    batch
        .put(Family::State, &root_key, &next_root)
        .map_err(ioerr)?;
    batch
        .put(Family::State, &budget_key, &next_budget)
        .map_err(ioerr)?;
    batch
        .put(Family::State, &transfer_key, &next_transfer)
        .map_err(ioerr)?;
    batch
        .put(Family::State, &safety_key, &next_safety)
        .map_err(ioerr)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(clock, revision).map_err(ioerr)?,
        )
        .map_err(ioerr)?;
    batch
        .delete(Family::Auxiliary, &receipt_key)
        .map_err(ioerr)?;
    Ok(StagedRetirement::Applied(plan))
}
