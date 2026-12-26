//! Read paths for TaskWindow mutation preparation, idempotent resolution and
//! bounded status. Uses the same authenticated Coordinator execution route,
//! current selected archive/root and ReadIndex as every execution domain.
use crate::replica::{
    execution::owner,
    read::deadline::ReadDeadline,
    read::{with_verified_view, ReadFailure, TrustedReadClock},
};
use crate::{replica::ReadPublication, ActualRaft};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::EXECUTION_OWNER_SCOPE,
    state::{self, OperationReceipt},
    storage::PersistedLogId,
    task::window::{TaskWindowIdentity, TaskWindowIntent, TaskWindowSnapshot},
};
use meta_storage::Family;
use std::{io, sync::Arc};
fn err(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskWindowOperationStatus {
    Receipt(meta_protocol::task::window::TaskWindowReceipt),
    KnownMissing {
        applied: PersistedLogId,
        observed: InstantValue,
    },
    Unavailable,
}
pub(crate) async fn resolve(
    root: &ActualRaft,
    route: MetaScopeRoute,
    intent: TaskWindowIntent,
    digest: [u8; 32],
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(TaskWindowOperationStatus, ReadPublication), ReadFailure> {
    let before = owner::authorization(root, &route, certificate, deadline, clock.clone()).await?;
    if before.fence != intent.owner
        || intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let route_copy = route.clone();
    let context = before.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = owner::check_selected(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route_copy,
                &context,
            )? {
                return Ok(Err(e));
            }
            let (_, archive, limits) =
                owner::selected_archive(inner, view, selected.generation, applied, &route_copy)?;
            let key = state::receipt_key(
                selected.generation,
                EXECUTION_OWNER_SCOPE,
                &intent.operation_id,
            )
            .map_err(err)?;
            let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
                return Ok(Ok(if archive.count == 0 {
                    TaskWindowOperationStatus::KnownMissing { applied, observed }
                } else {
                    TaskWindowOperationStatus::Unavailable
                }));
            };
            let receipt = state::decode_operation_receipt(
                &raw,
                limits.max_receipt_payload,
                limits.max_roster_anchors,
            )
            .map_err(err)?;
            if receipt.operation_id().map_err(err)? != intent.operation_id
                || receipt.applied_revision().map_err(err)? > applied.index
            {
                return inner.corrupt("task window original receipt key/revision mismatch");
            }
            let OperationReceipt::TaskWindow(receipt) = receipt else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if receipt.intent_sha256 != digest || receipt.require_replay(&intent).is_err() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(TaskWindowOperationStatus::Receipt(receipt)))
        },
    )
    .await?;
    let publication = owner::finish(
        root,
        &route,
        certificate,
        &before,
        cut.observed,
        deadline,
        clock,
    )
    .await?;
    Ok((cut.value, publication))
}
pub(crate) async fn read(
    root: &ActualRaft,
    route: MetaScopeRoute,
    identity: TaskWindowIdentity,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<
    (
        Option<(TaskWindowSnapshot, PersistedLogId, InstantValue)>,
        ReadPublication,
    ),
    ReadFailure,
> {
    owner::require_route(&route)?;
    identity
        .validate()
        .map_err(|_| ReadFailure::PermissionDenied)?;
    let before = owner::authorization(root, &route, certificate, deadline, clock.clone()).await?;
    let route_copy = route.clone();
    let context = before.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = owner::check_selected(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route_copy,
                &context,
            )? {
                return Ok(Err(e));
            }
            let snapshot = meta_state_machine::task::window::read_window(
                view,
                selected.generation,
                &identity,
                applied.index,
                inner.apply_limits.scan_records,
                inner.apply_limits.scan_bytes,
            )
            .inspect_err(|failure| {
                if failure.kind() == io::ErrorKind::InvalidData {
                    inner.db.quarantine();
                }
            })?;
            Ok(Ok(snapshot.map(|window| (window, applied, observed))))
        },
    )
    .await?;
    let publication = owner::finish(
        root,
        &route,
        certificate,
        &before,
        cut.observed,
        deadline,
        clock,
    )
    .await?;
    Ok((cut.value, publication))
}
