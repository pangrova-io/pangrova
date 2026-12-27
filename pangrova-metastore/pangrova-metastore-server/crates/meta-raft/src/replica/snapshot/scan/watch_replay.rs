//! Watch closure replay for snapshot generation accounting.
use super::super::{err, ioerr, SnapshotOwner};
use meta_protocol::{
    snapshot::{SnapshotFamily, SnapshotManifest},
    watch::{self, WatchClosure, WatchEvent, WatchWatermark},
};
use meta_state_machine::ApplyLimits;
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::io;

impl SnapshotOwner {
    pub(super) fn load_watch(
        &self,
        view: &ReadView<'_>,
        generation: u64,
        manifest: &SnapshotManifest,
        apply: ApplyLimits,
        scope: &[u8],
    ) -> io::Result<Option<WatchClosure>> {
        let watch_key = watch::watermark_key(generation, scope).map_err(ioerr)?;
        let watch_raw = view.read(Family::State, &watch_key).map_err(ioerr)?;
        Ok(if let Some(raw) = watch_raw {
            let watermark = WatchWatermark::decode(&raw).map_err(ioerr)?;
            watermark
                .require_applied(
                    manifest
                        .last_applied
                        .ok_or_else(|| err("watch journal missing full applied identity"))?,
                )
                .map_err(ioerr)?;
            if watermark.max_events > self.limits.max_records
                || watermark.max_bytes > self.limits.max_stream_bytes
            {
                return Err(err("watch policy exceeds complete snapshot capacity"));
            }
            let mut closure = WatchClosure::new(scope, watermark).map_err(ioerr)?;
            let (lo, hi) = watch::event_range(generation, scope).map_err(ioerr)?;
            let mut cursor = view
                .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
                .map_err(ioerr)?;
            loop {
                let page = cursor
                    .next_page(apply.scan_records, apply.scan_bytes)
                    .map_err(ioerr)?;
                if page.records.is_empty() && page.has_more {
                    return Err(err("watch closure cursor made no progress"));
                }
                for row in page.records {
                    let relative = self.relative(generation, &row.key)?;
                    let event = WatchEvent::decode(&row.value).map_err(ioerr)?;
                    if watch::event_key(generation, scope, event.position.sequence)
                        .map_err(ioerr)?
                        != row.key
                    {
                        return Err(err("watch event key differs from canonical event"));
                    }
                    self.typed(
                        manifest,
                        SnapshotFamily::Auxiliary,
                        &relative,
                        &row.value,
                        apply,
                    )
                    .map_err(ioerr)?;
                    if let watch::WatchChange::WorkerTransportFenced {
                        lease,
                        certificate_sha256,
                        ..
                    } = &event.change
                    {
                        let actor_key = meta_protocol::root::directory::actor_enrollment_key(
                            generation,
                            *certificate_sha256,
                        )
                        .map_err(ioerr)?;
                        let process_key =
                            meta_protocol::root::directory::RootActorProcess::worker_identity_key(
                                generation,
                                &lease.fence.identity,
                            )
                            .map_err(ioerr)?;
                        let actor = view
                            .read(Family::State, &actor_key)
                            .map_err(ioerr)?
                            .ok_or_else(|| {
                                err("transport-fenced watch event lacks durable root enrollment")
                            })?;
                        let process = view
                            .read(Family::State, &process_key)
                            .map_err(ioerr)?
                            .ok_or_else(|| {
                                err("transport-fenced watch event lacks permanent process identity")
                            })?;
                        event
                            .require_worker_transport_revocation(&actor, &process)
                            .map_err(ioerr)?;
                    }
                    closure
                        .event(&event)
                        .map_err(|_| err("watch retained events are not dense"))?;
                }
                if !page.has_more {
                    break;
                }
            }
            closure
                .finish_events()
                .map_err(|_| err("watch retained event coverage differs from watermark"))?;
            Some(closure)
        } else {
            None
        })
    }
}
