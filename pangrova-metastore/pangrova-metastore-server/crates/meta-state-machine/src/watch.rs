//! Atomic journal stage for the original selected FSM apply. No own commit,
//! no local clock, no second mutable cursor authority. Called exactly once for
//! accepted committed Worker changes, never receipt replay/reject/no-admit.
use meta_protocol::{
    storage::PersistedLogId,
    watch::{self, WatchChange, WatchEvent, WatchWatermark},
    worker::WorkerLeaseRecord,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(crate) fn stage_worker_change(
    view: &ReadView<'_>,
    generation: u64,
    scope: &[u8],
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    lease: WorkerLeaseRecord,
    static_changed: bool,
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    if applied.index != lease.revision {
        return Err(invalid("worker watch lease revision differs"));
    }
    stage_change(
        view,
        generation,
        scope,
        applied,
        previous,
        WatchChange::Worker {
            lease,
            static_changed,
        },
        batch,
    )
}
pub(crate) fn stage_worker_transport_fenced(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    previous: PersistedLogId,
    lease: WorkerLeaseRecord,
    certificate_sha256: [u8; 32],
    revoked_actor_sha256: [u8; 32],
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    stage_change(
        view,
        generation,
        meta_protocol::worker::WORKER_REGISTRY_SCOPE,
        applied,
        Some(previous),
        WatchChange::WorkerTransportFenced {
            lease,
            certificate_sha256,
            revoked_actor_sha256,
        },
        batch,
    )
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn stage_catalog_change(
    view: &ReadView<'_>,
    generation: u64,
    scope: &[u8],
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    catalog_name: String,
    incarnation: String,
    descriptor_revision: u64,
    descriptor_sha256: [u8; 32],
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    stage_change(
        view,
        generation,
        scope,
        applied,
        previous,
        WatchChange::Catalog {
            catalog_name,
            incarnation,
            descriptor_revision,
            descriptor_sha256,
        },
        batch,
    )
}
fn stage_change(
    view: &ReadView<'_>,
    generation: u64,
    scope: &[u8],
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    change: WatchChange,
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    let key = watch::watermark_key(generation, scope).map_err(ioerr)?;
    let raw = view
        .read(Family::State, &key)
        .map_err(ioerr)?
        .ok_or_else(|| invalid("qualified watch scope lacks committed journal policy"))?;
    let watermark = WatchWatermark::decode(&raw).map_err(ioerr)?;
    let previous =
        previous.ok_or_else(|| invalid("watch mutation lacks previous exact applied entry"))?;
    watermark.require_applied(previous).map_err(ioerr)?;
    if previous.index.checked_add(1) != Some(applied.index)
        || (applied.term, applied.node_id) < (previous.term, previous.node_id)
    {
        return Err(invalid(
            "watch journal beyond selected original commit boundary",
        ));
    }
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(ioerr)?;
    let oldest = if let Some(sequence) = watermark.oldest_required_for_append().map_err(ioerr)? {
        let k = watch::event_key(generation, scope, sequence).map_err(ioerr)?;
        let old = view
            .read(Family::Auxiliary, &k)
            .map_err(ioerr)?
            .ok_or_else(|| invalid("watch journal oldest exact event missing"))?;
        let event = WatchEvent::decode(&old).map_err(ioerr)?;
        if event.position.sequence != sequence
            || event.position.log.index > previous.index
            || (event.position.log.term, event.position.log.node_id)
                > (previous.term, previous.node_id)
            || event.position.log.index == previous.index && event.position.log != previous
        {
            return Err(invalid("watch retained event key/revision differs"));
        }
        event.require_scope(scope).map_err(ioerr)?;
        batch
            .compare(Family::Auxiliary, &k, Some(&old))
            .map_err(ioerr)?;
        Some((k, event))
    } else {
        None
    };
    let plan = watermark
        .append_change(scope, applied, change, oldest.as_ref().map(|(_, e)| e))
        .map_err(ioerr)?;
    let new_key =
        watch::event_key(generation, scope, plan.event.position.sequence).map_err(ioerr)?;
    if view
        .read(Family::Auxiliary, &new_key)
        .map_err(ioerr)?
        .is_some()
    {
        return Err(invalid("watch next event already present"));
    }
    batch
        .compare(Family::Auxiliary, &new_key, None)
        .map_err(ioerr)?;
    if let Some((k, event)) = oldest {
        if Some(event.position) != plan.evict {
            return Err(invalid("watch compaction differs from exact oldest event"));
        }
        batch.delete(Family::Auxiliary, &k).map_err(ioerr)?;
    }
    batch
        .put(
            Family::Auxiliary,
            &new_key,
            &plan.event.encode().map_err(ioerr)?,
        )
        .map_err(ioerr)?;
    batch
        .put(Family::State, &key, &plan.next.encode().map_err(ioerr)?)
        .map_err(ioerr)?;
    Ok(())
}
