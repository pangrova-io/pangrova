//! Root administrator-only group provisioning and exact operation resolution.
//! ReadIndex current root selection; a pending witness is never an active
//! directory route or general peer authorization.
use crate::replica::{
    apply::{Inner, Selected},
    read::deadline::ReadDeadline,
    read::{with_verified_view, ReadFailure, TrustedReadClock},
    root::control::{archive_cut, select_root_actor, RootActorSelection},
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    group::provision::{
        group_provision_key, group_provision_range, GroupProvisionWitness, PendingGroupProvision,
        RootGroupAction, RootGroupIntent, RootGroupReceipt,
    },
    receipt::archive::retention::ArchiveAdmissionEvidence,
    root::directory::{
        self, GroupDescriptor, RootActorEnrollment, RootActorProcess, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    state::{self, OperationReceipt},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn selected_administrator(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    applied: PersistedLogId,
    route: &MetaScopeRoute,
) -> io::Result<Result<([u8; 32], u64), ReadFailure>> {
    let (lo, hi) = directory::actor_enrollment_range(selected.generation).map_err(err)?;
    let max = directory::max_encoded_actor_bytes()
        .map_err(err)?
        .checked_add(state::max_state_key_bytes())
        .ok_or_else(|| err("actor enrollment scan bound overflow"))?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut seen = 0usize;
    loop {
        let page = cursor.next_page(1, max).map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("actor enrollment scan made no progress"));
        }
        for row in page.records {
            seen = seen
                .checked_add(1)
                .ok_or_else(|| err("actor enrollment scan count overflow"))?;
            if seen > inner.apply_limits.scan_records {
                return Err(err("actor enrollment scan exceeds configured bound"));
            }
            let (rev, actor) = RootActorEnrollment::decode(&row.value).map_err(|e| {
                inner.db.quarantine();
                err(e)
            })?;
            if actor.certificate_sha256 == [0; 32] {
                return inner.corrupt("actor enrollment scan zero certificate");
            }
            if directory::actor_enrollment_key(selected.generation, actor.certificate_sha256)
                .map_err(err)?
                != row.key
                || rev > applied.index
            {
                return inner.corrupt("actor enrollment scan key/revision mismatch");
            }
            if !actor.active
                || actor.role != RootActorRole::Administrator
                || actor.cluster_incarnation != cluster
                || actor.root_authority_epoch != route.authority_epoch
                || actor.registry_authority_epoch != route.authority_epoch
                || actor.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            {
                continue;
            }
            let process = RootActorProcess::for_actor(&actor).map_err(err)?;
            let Some(raw) = view
                .read(
                    Family::State,
                    &process.key(selected.generation).map_err(err)?,
                )
                .map_err(err)?
            else {
                continue;
            };
            let (pr, index) = RootActorProcess::decode(&raw).map_err(err)?;
            if pr > applied.index || index != process {
                return inner.corrupt("actor enrollment scan process index mismatch");
            }
            return Ok(Ok((actor.certificate_sha256, rev)));
        }
        if !page.has_more {
            break;
        }
    }
    Ok(Err(ReadFailure::PermissionDenied))
}
#[derive(Clone, Debug)]
pub struct PendingRootGroupActivation {
    pub route: MetaScopeRoute,
    pub root_descriptor: GroupDescriptor,
    pub root_membership: PersistedLogId,
    pub root_applied: PersistedLogId,
    pub observed: InstantValue,
    pub pending: PendingGroupProvision,
    pub administrator_certificate: [u8; 32],
    pub administrator_revision: u64,
}
pub(crate) async fn pending_activations(
    root: &ActualRaft,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Vec<PendingRootGroupActivation>, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let marker = match crate::replica::authority::selection::require_ready_root(
                inner, view, selected, applied,
            )? {
                Ok(marker) => marker,
                Err(e) => return Ok(Err(e)),
            };
            let Some(root_scope) = crate::replica::authority::selection::decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let root_route = root_scope.binding().map_err(err)?;
            if root_scope.state != meta_protocol::root::directory::RouteState::Active
                || root_scope.transfer_id.is_some()
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = crate::replica::read::exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
            )? {
                return Ok(Err(e));
            }
            let Some(raw) = view
                .read(
                    Family::State,
                    &directory::group_key(selected.generation, group).map_err(err)?,
                )
                .map_err(err)?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let (revision, root_descriptor) = GroupDescriptor::decode(&raw).map_err(err)?;
            if revision > applied.index
                || root_descriptor.cluster_incarnation != cluster
                || root_descriptor.group_id != group
            {
                return inner.corrupt("root group current descriptor identity mismatch");
            }
            if let Err(e) = crate::replica::authority::selection::exact_membership(
                selected,
                &root_descriptor,
                cluster,
                group,
                applied,
            ) {
                return Ok(Err(e));
            }
            let (lo, hi) = group_provision_range(selected.generation).map_err(err)?;
            let max = GroupProvisionWitness::max_encoded_bytes()
                .map_err(err)?
                .checked_add(state::max_state_key_bytes())
                .ok_or_else(|| err("group witness scan bound overflow"))?;
            let mut cursor = view
                .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
                .map_err(err)?;
            let mut pending = Vec::new();
            let mut seen = 0usize;
            loop {
                let page = cursor.next_page(1, max).map_err(err)?;
                if page.records.is_empty() && page.has_more {
                    return Err(err("group witness scan made no progress"));
                }
                for row in page.records {
                    seen = seen
                        .checked_add(1)
                        .ok_or_else(|| err("group witness scan count overflow"))?;
                    if seen > inner.apply_limits.scan_records {
                        return Err(err("group witness scan exceeds configured bound"));
                    }
                    let witness = GroupProvisionWitness::decode(&row.value).map_err(err)?;
                    if group_provision_key(selected.generation, witness.group_id()).map_err(err)?
                        != row.key
                        || !witness.revision().at_or_before(applied)
                    {
                        return Err(err("group witness scan provenance differs"));
                    }
                    if let GroupProvisionWitness::Pending(p) = witness {
                        pending.push(p)
                    }
                }
                if !page.has_more {
                    break;
                }
            }
            if pending.is_empty() {
                return Ok(Ok(Vec::new()));
            }
            if marker
                .retention_released
                .as_ref()
                .is_none_or(|r| !r.released_at.at_or_before(applied))
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            let (archive, _) = archive_cut(inner, view, selected, applied)?;
            if archive.count != 0 {
                return Ok(Err(ReadFailure::Unavailable));
            }
            let (administrator_certificate, administrator_revision) =
                match selected_administrator(inner, view, selected, cluster, applied, &root_route)?
                {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
            let root_membership = root_descriptor.membership_log_id;
            Ok(Ok(pending
                .into_iter()
                .map(|pending| PendingRootGroupActivation {
                    route: root_route.clone(),
                    root_descriptor: root_descriptor.clone(),
                    root_membership,
                    root_applied: applied,
                    observed,
                    pending,
                    administrator_certificate,
                    administrator_revision,
                })
                .collect()))
        },
    )
    .await?;
    Ok(cut.value)
}
fn selected_root(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
) -> io::Result<Result<RootActorSelection, ReadFailure>> {
    let root = match select_root_actor(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        route,
        certificate,
        RootActorRole::Administrator,
    )? {
        Ok(root) => root,
        Err(e) => return Ok(Err(e)),
    };
    if root
        .marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(applied))
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    Ok(Ok(root))
}
fn selected_witness(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    group: &[u8],
    applied: PersistedLogId,
) -> io::Result<Option<GroupProvisionWitness>> {
    let g = selected.generation;
    let raw = view
        .read(Family::State, &group_provision_key(g, group).map_err(err)?)
        .map_err(err)?;
    let descriptor = view
        .read(Family::State, &directory::group_key(g, group).map_err(err)?)
        .map_err(err)?;
    match (raw, descriptor) {
        (None, None) => Ok(None),
        (None, Some(_)) => {
            inner.corrupt("nonroot directory descriptor without qualified original witness")
        }
        (Some(raw), descriptor) => {
            let witness = GroupProvisionWitness::decode(&raw).map_err(err)?;
            if witness.group_id() != group || !witness.revision().at_or_before(applied) {
                return inner.corrupt("root group current witness mismatch");
            }
            match (&witness, descriptor) {
                (GroupProvisionWitness::Pending(_), None) => (),
                (GroupProvisionWitness::Qualified(q), Some(raw)) => {
                    let (revision, descriptor) = GroupDescriptor::decode(&raw).map_err(err)?;
                    if q.require_descriptor_record(revision, &descriptor, applied)
                        .is_err()
                    {
                        return inner.corrupt("qualified group descriptor mismatch");
                    }
                }
                _ => return inner.corrupt("root group witness/descriptor phase mismatch"),
            }
            Ok(Some(witness))
        }
    }
}
fn selected_receipt(
    inner: &Inner,
    raw: &[u8],
    limits: meta_protocol::receipt::archive::ArchiveLimits,
    intent: &RootGroupIntent,
    applied: PersistedLogId,
) -> io::Result<Result<RootGroupReceipt, ReadFailure>> {
    let value =
        state::decode_operation_receipt(raw, limits.max_receipt_payload, limits.max_roster_anchors)
            .map_err(err)?;
    if value.operation_id().map_err(err)? != intent.operation_id
        || value.applied_revision().map_err(err)? > applied.index
    {
        return inner.corrupt("root group receipt key/revision mismatch");
    }
    let OperationReceipt::RootGroup(receipt) = value else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let Ok(digest) = intent.digest() else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    match receipt.matches_original(intent, digest, applied) {
        Ok(true) => Ok(Ok(receipt)),
        Ok(false) => Ok(Err(ReadFailure::PermissionDenied)),
        Err(_) => inner.corrupt("root group receipt contradicts original intent or selected cut"),
    }
}
pub(crate) enum PreparedRootGroup {
    Known(RootGroupReceipt),
    New {
        activation: u64,
        observed: InstantValue,
        proof: ArchiveAdmissionEvidence,
    },
}
pub(crate) async fn prepare(
    root: &ActualRaft,
    route: MetaScopeRoute,
    intent: RootGroupIntent,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<PreparedRootGroup, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let RootActorSelection {
                actor,
                marker,
                descriptor,
                descriptor_raw: root_raw,
            } = match selected_root(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let membership = descriptor.membership_log_id;
            if intent.administrator_certificate != certificate
                || intent.administrator_revision != actor.enrollment_revision
                || intent.group_id() == group
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let (archive, limits) = archive_cut(inner, view, selected, applied)?;
            let key = state::receipt_key(
                selected.generation,
                ROOT_DIRECTORY_SCOPE,
                &intent.operation_id,
            )
            .map_err(err)?;
            if let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? {
                return Ok(selected_receipt(inner, &raw, limits, &intent, applied)?
                    .map(PreparedRootGroup::Known));
            }
            if archive.count != 0 {
                return Ok(Err(ReadFailure::Unavailable));
            }
            let witness = selected_witness(inner, view, selected, intent.group_id(), applied)?;
            let provider = inner.crypto_provider()?;
            let valid = match (&intent.action, witness) {
                (RootGroupAction::Provision(signed), None) => {
                    signed
                        .verify(marker.operator_signer_sha256, provider)
                        .is_ok()
                        && signed
                            .manifest
                            .require_current_root(&route, membership, &root_raw, observed)
                            .is_ok()
                        && signed
                            .manifest
                            .expected_membership(inner.entry_limits.membership)
                            .is_ok()
                }
                (
                    RootGroupAction::Refresh { authorization, .. },
                    Some(GroupProvisionWitness::Pending(p)),
                ) => {
                    authorization
                        .verify(marker.operator_signer_sha256, provider)
                        .is_ok()
                        && p.require_refresh(authorization, &route, membership, &root_raw, observed)
                            .is_ok()
                }
                (
                    RootGroupAction::Activate { proof, .. },
                    Some(GroupProvisionWitness::Pending(p)),
                ) => {
                    p.require_current_root(&route, membership, &root_raw, observed)
                        .is_ok()
                        && proof.require(&p).is_ok()
                }
                _ => false,
            };
            if !valid {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let bound = meta_protocol::group::provision::root_group_command_required_bytes(
                limits.max_receipt_payload,
                limits.max_leaf_bytes,
            )
            .map_err(err)?;
            if bound > inner.entry_limits.max_command_bytes
                || bound
                    .checked_add(37)
                    .is_none_or(|n| n > inner.entry_limits.max_entry_payload_bytes)
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            Ok(Ok(PreparedRootGroup::New {
                activation: actor.activation_version,
                observed,
                proof: archive.empty_admission_evidence(limits).map_err(err)?,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootGroupStatus {
    Receipt(RootGroupReceipt),
    KnownMissing { applied: PersistedLogId },
    Unavailable,
}
pub(crate) async fn resolve(
    root: &ActualRaft,
    route: MetaScopeRoute,
    intent: RootGroupIntent,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<RootGroupStatus, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let RootActorSelection { actor, .. } = match selected_root(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if intent.administrator_certificate != certificate
                || intent.administrator_revision != actor.enrollment_revision
                || intent.group_id() == group
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let (archive, limits) = archive_cut(inner, view, selected, applied)?;
            let key = state::receipt_key(
                selected.generation,
                ROOT_DIRECTORY_SCOPE,
                &intent.operation_id,
            )
            .map_err(err)?;
            let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
                return Ok(Ok(if archive.count == 0 {
                    RootGroupStatus::KnownMissing { applied }
                } else {
                    RootGroupStatus::Unavailable
                }));
            };
            Ok(selected_receipt(inner, &raw, limits, &intent, applied)?
                .map(RootGroupStatus::Receipt))
        },
    )
    .await?;
    Ok(cut.value)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGroupObservation {
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub witness: Option<GroupProvisionWitness>,
}
pub(crate) async fn status(
    root: &ActualRaft,
    route: MetaScopeRoute,
    group_id: Vec<u8>,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<RootGroupObservation, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = selected_root(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
            )? {
                return Ok(Err(e));
            }
            if group_id == group || group_provision_key(1, &group_id).is_err() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(RootGroupObservation {
                applied,
                observed,
                witness: selected_witness(inner, view, selected, &group_id, applied)?,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
