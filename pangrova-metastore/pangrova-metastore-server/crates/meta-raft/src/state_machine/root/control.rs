//! Current root actor authorization used by actual dedicated admin/provider
//! ingress. The certificate hash originates from the verified TLS leaf; this
//! private object cannot be submitted as a bearer authority. Every new apply
//! rechecks the exact original root actor/role/process and current route.
use crate::state_machine::{
    apply::{Inner, Selected},
    authority::selection::{group_record, decode_scope, exact_membership, require_ready_root},
    read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
    read::deadline::ReadDeadline,
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        ArchiveRoot,
    },
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, RouteState,
        ROOT_DIRECTORY_SCOPE,
    },
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use sha2::{Digest, Sha256};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone)]
pub(crate) struct CurrentRootActor {
    pub(crate) route: MetaScopeRoute,
    pub(crate) activation_version: u64,
    pub(crate) enrollment: RootActorEnrollment,
    pub(crate) enrollment_revision: u64,
    pub(crate) enrollment_sha256: [u8; 32],
    pub(crate) permanent_process_sha256: [u8; 32],
    pub(crate) applied: PersistedLogId,
    pub(crate) observed: InstantValue,
}
pub(in crate::state_machine) fn load_root_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    role: RootActorRole,
) -> io::Result<Result<CurrentRootActor, ReadFailure>> {
    Ok(select_root_actor(
        inner, view, selected, cluster, group, applied, observed, route, certificate, role,
    )?.map(|selection| selection.actor))
}

/// Authentication and its supporting records belong to the same pinned
/// view. Ordinary actor reads release the record bytes before publication.
pub(in crate::state_machine) struct RootActorSelection {
    pub(in crate::state_machine) actor: CurrentRootActor,
    pub(in crate::state_machine) marker: meta_protocol::root::genesis::RootGenesisCommitment,
    pub(in crate::state_machine) descriptor: directory::GroupDescriptor,
    pub(in crate::state_machine) descriptor_raw: Vec<u8>,
}

pub(in crate::state_machine) fn select_root_actor(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    role: RootActorRole,
) -> io::Result<Result<RootActorSelection, ReadFailure>> {
    if certificate == [0; 32] {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let marker = match require_ready_root(inner, view, selected, applied)? {
        Ok(marker) => marker,
        Err(e) => return Ok(Err(e)),
    };
    let Some(directory) = decode_scope(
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
    if directory.state != RouteState::Active
        || directory.transfer_id.is_some()
        || directory.binding().map_err(err)? != *route
    {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let activation_version = match exact_scope(
        inner, view, selected, cluster, group, applied, observed, route,
    )? {
        Ok(activation) => activation,
        Err(denied) => return Ok(Err(denied)),
    };
    let Some((descriptor, descriptor_raw)) =
        group_record(inner, view, selected, group, cluster, applied)?
    else {
        return Ok(Err(ReadFailure::Unavailable));
    };
    if let Err(e) = exact_membership(selected, &descriptor, cluster, group, applied) {
        return Ok(Err(e));
    }
    let key = directory::actor_enrollment_key(selected.generation, certificate)
        .map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (revision, enrollment) = RootActorEnrollment::decode(&raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if revision > applied.index || enrollment.certificate_sha256 != certificate {
        return inner.corrupt("root current enrollment key/revision mismatch");
    }
    let process = RootActorProcess::for_actor(&enrollment).map_err(err)?;
    let Some(process_raw) = view
        .read(
            Family::State,
            &process.key(selected.generation).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("root current actor missing exact permanent process");
    };
    let (pr, index) = RootActorProcess::decode(&process_raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if pr > applied.index || index != process {
        return inner.corrupt("root current actor process index mismatch");
    }
    if !enrollment.active
        || enrollment.role != role
        || enrollment.cluster_incarnation != cluster
        || enrollment.root_authority_epoch != route.authority_epoch
        || enrollment.registry_authority_epoch != route.authority_epoch
        || enrollment
            .allowed_scopes
            .binary_search(&ROOT_DIRECTORY_SCOPE.to_vec())
            .is_err()
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let actor = CurrentRootActor {
        route: route.clone(),
        activation_version,
        enrollment,
        enrollment_revision: revision,
        enrollment_sha256: Sha256::digest(&raw).into(),
        permanent_process_sha256: Sha256::digest(&process_raw).into(),
        applied,
        observed,
    };
    Ok(Ok(RootActorSelection {
        actor,
        marker,
        descriptor,
        descriptor_raw,
    }))
}
pub(in crate::state_machine) fn archive_cut(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
) -> io::Result<(ArchiveRoot, meta_protocol::receipt::archive::ArchiveLimits)> {
    let g = selected.generation;
    let s = ROOT_DIRECTORY_SCOPE;
    let Some(raw) = view
        .read(
            Family::State,
            &state::receipt_budget_key(g, s).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("root receipt budget missing");
    };
    let (rev, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    if rev > applied.index {
        return inner.corrupt("root receipt budget future revision");
    }
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_retention_key(g, s).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("root archive policy missing");
    };
    let (rev, policy) = ArchiveRetentionPolicy::decode(&raw).map_err(err)?;
    if rev > applied.index || policy.scope_id != s {
        return inner.corrupt("root archive policy scope/revision mismatch");
    };
    let limits = policy.limits(&budget).map_err(err)?;
    let Some(raw) = view
        .read(
            Family::State,
            &state::archive_root_key(g, s).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("root archive root missing");
    };
    let (rev, root) = ArchiveRoot::decode(&raw, limits).map_err(err)?;
    if rev > applied.index || root.scope_id != s {
        return inner.corrupt("root archive scope/revision mismatch");
    };
    Ok((root, limits))
}
pub(crate) async fn read_current_root_actor(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    role: RootActorRole,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CurrentRootActor, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
                role,
            )
        },
    )
    .await?;
    Ok(cut.value)
}
mod mutation;
pub(crate) use mutation::{prepare_root_admin, SnapshotTarget};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootControlOperationStatus {
    Receipt(OperationReceipt),
    KnownMissing { applied: PersistedLogId },
    Unavailable,
}
/// Authorize before resolving either presence or absence. The request owner
/// derives the operation identity from this exact administrator enrollment.
pub(crate) async fn resolve_root_operation(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    identify: impl FnOnce(&CurrentRootActor) -> Result<(Vec<u8>, [u8; 32]), ReadFailure>
        + Send
        + 'static,
) -> Result<(RootControlOperationStatus, Vec<u8>, [u8; 32]), ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let actor = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
                RootActorRole::Administrator,
            )? {
                Ok(actor) => actor,
                Err(denied) => return Ok(Err(denied)),
            };
            let (operation, digest) = match identify(&actor) {
                Ok(identity) => identity,
                Err(denied) => return Ok(Err(denied)),
            };
            let (archive, limits) = archive_cut(inner, view, selected, applied)?;
            let key =
                state::receipt_key(selected.generation, ROOT_DIRECTORY_SCOPE, &operation)
                    .map_err(err)?;
            let status = match view.read(Family::Auxiliary, &key).map_err(err)? {
                None if archive.count == 0 => RootControlOperationStatus::KnownMissing { applied },
                None => RootControlOperationStatus::Unavailable,
                Some(raw) => {
                    let receipt = state::decode_operation_receipt(
                        &raw,
                        limits.max_receipt_payload,
                        limits.max_roster_anchors,
                    )
                    .map_err(err)?;
                    if receipt.operation_id().map_err(err)? != operation
                        || receipt.applied_revision().map_err(err)? > applied.index
                    {
                        return inner.corrupt("root current operation key/revision mismatch");
                    }
                    if receipt.intent_sha256().map_err(err)? != digest
                        || !matches!(
                            &receipt,
                            OperationReceipt::RootActor(_)
                                | OperationReceipt::RootRecoveryAnchor(_)
                                | OperationReceipt::RootScope(_)
                        )
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    RootControlOperationStatus::Receipt(receipt)
                }
            };
            Ok(Ok((status, operation, digest)))
        },
    )
    .await?;
    Ok(cut.value)
}
