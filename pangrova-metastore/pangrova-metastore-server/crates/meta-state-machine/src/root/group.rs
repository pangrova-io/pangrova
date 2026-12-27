//! Root-owned group provisioning. Pending and qualified witnesses share one
//! directory budget; only the authenticated internal collector emits Activate.
use crate::preimage::{err, need, prior};
use crate::CommittedCapacity;
use meta_protocol::{
    command::TypedResponse,
    group::provision::{
        group_provision_key, GroupProvisionWitness, PendingGroupProvision, RootGroupAccepted,
        RootGroupAction, RootGroupOutcome, RootGroupReceipt,
    },
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::actor::RootActorRejection,
    root::directory::{self, DirectoryBudget, ROOT_DIRECTORY_SCOPE},
    state::{self, OperationReceipt, ReceiptBudget},
    storage::{PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &RootGroupAccepted,
    batch: &mut AtomicBatch,
    snapshot: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let intent = match command.intent() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::RootActorRejected {
                operation_id: Vec::new(),
                intent_sha256: command.intent_sha256,
                applied_revision: revision,
                reason: RootActorRejection::Conflict,
            })
        }
    };
    let op = &intent.operation_id;
    let digest = command.intent_sha256;
    let reject = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let current = match crate::root::admin::authorize(
        view,
        g,
        previous,
        &command.route,
        command.activation_version,
        intent.administrator_certificate,
        intent.administrator_revision,
        command.observed_at,
        batch,
        snapshot.membership,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(reject(e)),
    };
    let before = previous.ok_or_else(|| err("group authority before root bootstrap"))?;
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&need(
        view,
        Family::HardState,
        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
    )?)
    .map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(before))
    {
        return Ok(reject(RootActorRejection::PermissionDenied));
    }
    let root = &current.group;
    let root_raw = &current.group_raw;
    if root.voter_configs.len() != 1 || root.replica_nodes.iter().any(|n| !n.voter) {
        return Ok(reject(RootActorRejection::StaleRoute));
    }
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        current.previous,
        crate::archive::admission::OperationIdentity {
            scope: ROOT_DIRECTORY_SCOPE,
            operation: op,
            kind: ReceiptKind::RootGroup,
            intent_sha256: digest,
        },
        command.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::RootGroup(r)) => {
            if r.matches_original(&intent, digest, before) != Ok(true) {
                return Err(err("root group receipt exact replay mismatch"));
            }
            return Ok(TypedResponse::RootGroup(r));
        }
        AdmissionDecision::ExactReplay(_) => return Err(err("root group receipt kind mismatch")),
        AdmissionDecision::Conflict => return Ok(reject(RootActorRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    if matches!(&intent.action, RootGroupAction::Provision(_))
        && !crate::recovery::horizon::require_current(
            view,
            g,
            before,
            &command.route,
            command.observed_at,
            snapshot.membership,
            batch,
        )?
    {
        return Ok(TypedResponse::ArchiveUnavailable {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    }
    batch
        .compare(Family::State, &current.clock_key, Some(&current.clock_raw))
        .map_err(err)?;
    let group_id = intent.group_id();
    let witness_key = group_provision_key(g, group_id).map_err(err)?;
    let descriptor_key = directory::group_key(g, group_id).map_err(err)?;
    let old_raw = view.read(Family::State, &witness_key).map_err(err)?;
    let descriptor_raw = view.read(Family::State, &descriptor_key).map_err(err)?;
    batch
        .compare(Family::State, &witness_key, old_raw.as_deref())
        .map_err(err)?;
    batch
        .compare(Family::State, &descriptor_key, descriptor_raw.as_deref())
        .map_err(err)?;
    if descriptor_raw.is_some() {
        return Ok(reject(RootActorRejection::Conflict));
    }
    let budget_key = directory::directory_budget_key(g).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (br, mut budget) = DirectoryBudget::decode(&budget_raw).map_err(err)?;
    prior(br, before.index)?;
    batch
        .compare(Family::State, &budget_key, Some(&budget_raw))
        .map_err(err)?;
    let old = old_raw
        .as_ref()
        .map(|raw| GroupProvisionWitness::decode(raw).map_err(err))
        .transpose()?;
    if old
        .as_ref()
        .is_some_and(|w| w.group_id() != group_id || !w.revision().at_or_before(before))
    {
        return Err(err("root group witness identity/revision mismatch"));
    }
    let old_reserved = match &old {
        Some(GroupProvisionWitness::Pending(p)) => {
            GroupProvisionWitness::reserved_bytes(g, p).map_err(err)?
        }
        Some(GroupProvisionWitness::Qualified(_)) => {
            return Err(err("qualified group lacks original directory descriptor"))
        }
        None => 0,
    };
    let (next, descriptor, created, commitment, outcome) = match &intent.action {
        RootGroupAction::Provision(signed) => {
            if old.is_some() {
                return Ok(reject(RootActorRejection::Conflict));
            }
            if signed
                .verify(marker.operator_signer_sha256, provider)
                .is_err()
                || signed
                    .manifest
                    .require_current_root(
                        &current.route,
                        root.membership_log_id,
                        &root_raw,
                        command.observed_at,
                    )
                    .is_err()
                || signed
                    .manifest
                    .expected_membership(snapshot.membership)
                    .is_err()
            {
                return Ok(reject(RootActorRejection::PermissionDenied));
            }
            let pending = PendingGroupProvision {
                original: signed.clone(),
                created: applied,
                refreshed: None,
            };
            let commitment = pending.authorization_sha256().map_err(err)?;
            budget.groups = budget
                .groups
                .checked_add(1)
                .ok_or_else(|| err("root group count overflow"))?;
            (
                GroupProvisionWitness::Pending(pending),
                None,
                applied,
                commitment,
                RootGroupOutcome::Provisioned,
            )
        }
        RootGroupAction::Refresh { authorization, .. } => {
            let Some(GroupProvisionWitness::Pending(p)) = old.as_ref() else {
                return Ok(reject(RootActorRejection::Conflict));
            };
            if authorization
                .verify(marker.operator_signer_sha256, provider)
                .is_err()
            {
                return Ok(reject(RootActorRejection::PermissionDenied));
            }
            let Ok(next) = p.refresh(
                authorization.clone(),
                applied,
                &current.route,
                root.membership_log_id,
                &root_raw,
                command.observed_at,
            ) else {
                return Ok(reject(RootActorRejection::StaleRoute));
            };
            let commitment = next.authorization_sha256().map_err(err)?;
            (
                GroupProvisionWitness::Pending(next),
                None,
                p.created,
                commitment,
                RootGroupOutcome::Refreshed,
            )
        }
        RootGroupAction::Activate { proof, .. } => {
            let Some(GroupProvisionWitness::Pending(p)) = old.as_ref() else {
                return Ok(reject(RootActorRejection::Conflict));
            };
            if p.require_current_root(
                &current.route,
                root.membership_log_id,
                &root_raw,
                command.observed_at,
            )
            .is_err()
            {
                return Ok(reject(RootActorRejection::StaleRoute));
            }
            let Ok((w, d)) = GroupProvisionWitness::qualify(p, proof, applied) else {
                return Ok(reject(RootActorRejection::PermissionDenied));
            };
            let proof_digest = match proof.digest() {
                Ok(v) => v,
                Err(_) => return Ok(reject(RootActorRejection::PermissionDenied)),
            };
            (
                w,
                Some(d.encode(revision).map_err(err)?),
                p.created,
                proof_digest,
                RootGroupOutcome::Activated,
            )
        }
    };
    let next_raw = next.encode().map_err(err)?;
    let future_reserved = match &next {
        GroupProvisionWitness::Pending(p) => {
            GroupProvisionWitness::reserved_bytes(g, p).map_err(err)?
        }
        GroupProvisionWitness::Qualified(_) => 0,
    };
    let occupied = |key: &[u8], value: &[u8]| -> io::Result<u64> {
        u64::try_from(
            key.len()
                .checked_add(value.len())
                .ok_or_else(|| err("group occupancy overflow"))?,
        )
        .map_err(err)
    };
    let prior_bytes = old_raw
        .as_ref()
        .map(|v| occupied(&witness_key, v))
        .transpose()?
        .unwrap_or(0);
    let new_bytes = occupied(&witness_key, &next_raw)?
        .checked_add(
            descriptor
                .as_ref()
                .map(|v| occupied(&descriptor_key, v))
                .transpose()?
                .unwrap_or(0),
        )
        .ok_or_else(|| err("group occupancy overflow"))?;
    budget.bytes = budget
        .bytes
        .checked_sub(prior_bytes)
        .and_then(|n| n.checked_add(new_bytes))
        .ok_or_else(|| err("group directory byte mismatch"))?;
    budget.reserved_group_bytes = budget
        .reserved_group_bytes
        .checked_sub(old_reserved)
        .and_then(|n| n.checked_add(future_reserved))
        .ok_or_else(|| err("group reservation mismatch"))?;
    if budget.groups > budget.max_groups
        || budget
            .bytes
            .checked_add(budget.reserved_group_bytes)
            .is_none_or(|n| n > budget.max_bytes)
    {
        return Ok(reject(RootActorRejection::Capacity));
    }
    let future_value = GroupProvisionWitness::max_encoded_bytes().map_err(err)?;
    if future_value > snapshot.max_value_bytes
        || witness_key.len().saturating_sub(9) > snapshot.max_key_bytes
        || descriptor
            .as_ref()
            .is_some_and(|v| v.len() > snapshot.max_value_bytes)
    {
        return Err(err(
            "physical snapshot cannot cover canonical group witness",
        ));
    }
    let rb_key = state::receipt_budget_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, before.index)?;
    let receipt_key = state::receipt_key(g, ROOT_DIRECTORY_SCOPE, op).map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    let receipt = RootGroupReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        group_id: group_id.to_vec(),
        created,
        changed: applied,
        commitment_sha256: commitment,
        outcome,
    };
    let value = OperationReceipt::RootGroup(receipt.clone());
    let Some((rb, receipt_bytes)) = rb
        .admit_receipt(ROOT_DIRECTORY_SCOPE, &value)
        .map_err(err)?
    else {
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    batch
        .put(Family::State, &witness_key, &next_raw)
        .map_err(err)?;
    if let Some(value) = descriptor {
        batch
            .put(Family::State, &descriptor_key, &value)
            .map_err(err)?;
    }
    batch
        .put(
            Family::State,
            &budget_key,
            &budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::State, &rb_key, &rb.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &receipt_bytes)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &current.clock_key,
            &state::encode_clock(command.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::RootGroup(receipt))
}

/// Actual target physical owner; never creates a root directory or ordinary
/// route. The immutable marker must have been installed by the independently
/// qualified pending bootstrap at this exact physical target.
pub fn stage_target(
    view: &ReadView<'_>,
    g: u64,
    canonical: &[u8],
    applied: PersistedLogId,
    membership: &PersistedStoredMembership,
    placement: &state::GroupPlacementIdentity,
    batch: &mut AtomicBatch,
) -> io::Result<TypedResponse> {
    stage_target_with_placement(
        view,
        g,
        canonical,
        applied,
        membership,
        Some(placement),
        batch,
    )
}

/// Unified planner entry for target bootstrap. The physical placement identity
/// is checked when supplied by the actual group owner; the compatibility
/// command staging entry point has no alternate placement authority and skips
/// only that physical comparison while retaining all marker/body checks.
pub fn stage_target_with_placement(
    view: &ReadView<'_>,
    g: u64,
    canonical: &[u8],
    applied: PersistedLogId,
    membership: &PersistedStoredMembership,
    placement: Option<&state::GroupPlacementIdentity>,
    batch: &mut AtomicBatch,
) -> io::Result<TypedResponse> {
    use meta_protocol::{
        group::provision::{GroupBootstrapBody, GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY},
        root::scope::{group_capacity_key, GroupScopeCapacity},
    };
    use meta_storage::{ScanStart, StateFamily};
    let root_key = meta_protocol::root::genesis::ROOT_GENESIS_KEY;
    if view
        .read(Family::HardState, root_key)
        .map_err(err)?
        .is_some()
    {
        return Err(err("nonroot target cannot replace actual root genesis"));
    }
    batch
        .compare(Family::HardState, root_key, None)
        .map_err(err)?;
    let raw = need(view, Family::HardState, GROUP_BOOTSTRAP_KEY)?;
    let marker = GroupBootstrapMarker::decode(&raw).map_err(err)?;
    batch
        .compare(Family::HardState, GROUP_BOOTSTRAP_KEY, Some(&raw))
        .map_err(err)?;
    let body = match GroupBootstrapBody::decode(canonical) {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::NotAdmitted {
                operation_id: Vec::new(),
                intent_sha256: [0; 32],
                applied_revision: applied.index,
            })
        }
    };
    let snapshot = CommittedCapacity::from_target_body(&body);
    if placement.is_some_and(|placement| {
        body.target_group_id != placement.group_id
            || body.root_route.cluster_incarnation != placement.cluster_incarnation
    }) || body.digest().map_err(err)? != marker.body_sha256
        || body.root_route.group_id != marker.root_group_id
    {
        return Err(err("nonroot immutable target/body mismatch"));
    }
    if let Some(id) = marker.committed_at {
        if id != applied {
            return Err(err(
                "nonroot target bootstrap already committed under original log identity",
            ));
        }
        return Ok(TypedResponse::ControlApplied {
            applied_revision: id.index,
        });
    }
    if body.capability_set & !snapshot.supported_features != 0
        || body.max_group_records > snapshot.max_records
        || body.max_group_bytes > snapshot.max_stream_bytes
    {
        return Err(err(
            "actual target configuration cannot cover signed target capacity",
        ));
    }
    let (lo, hi) = state::generation_range(g).map_err(err)?;
    for family in [StateFamily::State, StateFamily::Auxiliary] {
        let mut cursor = view
            .state_cursor(family, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let page = cursor.next_page(1, snapshot.page_bytes()).map_err(err)?;
        if !page.records.is_empty() || page.has_more {
            return Err(err(
                "nonroot bootstrap requires truly empty selected generation",
            ));
        }
    }
    let next = marker
        .committed(applied, &body, membership, snapshot.membership)
        .map_err(err)?;
    let cap_key = group_capacity_key(g).map_err(err)?;
    // Reserve the physical group capacity record itself. No scope/role is
    // created here; each later scoped recovery must separately reserve quota.
    let mut cap = GroupScopeCapacity {
        max_records: body.max_group_records,
        max_bytes: body.max_group_bytes,
        reserved_records: 0,
        reserved_bytes: 0,
        reserved_hot_receipts: 0,
    };
    let bytes = u64::try_from(
        cap_key
            .len()
            .checked_add(cap.encode(applied.index).map_err(err)?.len())
            .ok_or_else(|| err("target capacity bytes overflow"))?,
    )
    .map_err(err)?;
    cap = cap
        .admit(1, bytes, 0)
        .map_err(err)?
        .ok_or_else(|| err("signed target capacity cannot cover initial physical row"))?;
    batch.compare(Family::State, &cap_key, None).map_err(err)?;
    batch
        .put(
            Family::State,
            &cap_key,
            &cap.encode(applied.index).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::HardState,
            GROUP_BOOTSTRAP_KEY,
            &next.encode().map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::ControlApplied {
        applied_revision: applied.index,
    })
}
