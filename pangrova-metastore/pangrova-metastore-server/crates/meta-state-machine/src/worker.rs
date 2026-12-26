//! Registration and inventory validation for live and restored workers.
mod apply;
mod receipt;
mod snapshot;
pub use apply::{verify_inventory, WorkerApplyLimits};
pub use snapshot::{require_member, require_retired_relationship, WorkerSnapshotProof};

use crate::ApplyLimits;
use apply::{err, ioerr};
use meta_protocol::{
    command::TypedResponse,
    storage::{MembershipLimits, PersistedLogId},
    worker::WorkerCommand,
};
use meta_storage::{AtomicBatch, ReadView};
use std::io;

/// A committed replay still requires current authority and its original pool.
/// Only a new mutation needs a live recovery horizon.
pub(crate) fn stage(
    view: &ReadView<'_>,
    generation: u64,
    previous_id: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &WorkerCommand,
    batch: &mut AtomicBatch,
    limits: ApplyLimits,
    membership: MembershipLimits,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let previous = previous_id.map(|v| v.index);
    let worker_authority = match apply::authorize(
        view,
        generation,
        cmd,
        applied,
        previous_id,
        batch,
        membership,
    )? {
        Ok(v) => v,
        Err(r) => return Ok(TypedResponse::Worker(r)),
    };
    if let Some(response) = receipt::resolve(view, generation, previous, revision, cmd, batch)? {
        if let TypedResponse::Worker(receipt) = &response {
            receipt
                .require_qualified_pool(worker_authority.qualified_worker_pool_id.as_deref())
                .map_err(ioerr)?;
        }
        return Ok(response);
    }
    let before =
        previous_id.ok_or_else(|| err("worker recovery horizon before applied baseline"))?;
    if !crate::recovery::horizon::require_current(
        view,
        generation,
        before,
        &cmd.route,
        cmd.observed_at,
        membership,
        batch,
    )? {
        return Ok(TypedResponse::ArchiveUnavailable {
            operation_id: cmd.intent.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            applied_revision: revision,
        });
    }
    apply::stage(
        view,
        generation,
        cmd,
        applied,
        previous_id,
        batch,
        WorkerApplyLimits {
            max_receipt_payload: limits.max_receipt_bytes,
        },
        worker_authority,
    )
    .map(TypedResponse::Worker)
}
