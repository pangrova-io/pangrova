//! Bounded complete immutable captured roster and exact contiguous catalog
//! invalidation endpoint owned by the same CoordinatorMembershipService.
use super::{super::watch, fence};
use crate::{
    codec::{invalid, required, route, time, wire_route},
    transport::{ReadCursorSeal, LARGE_WIRE_BYTES as WIRE_MAX},
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::cache::{CoordinatorCacheBaseline, CoordinatorInvalidationProgress},
    coordinator::{CoordinatorFence, CoordinatorMembershipAction},
    rpc as wire,
    watch::{WatchChange, WatchPosition},
};
use meta_raft::{
    node::RunningGroup,
    replica::{
        CatalogBaselineCapture, CatalogCacheActor, DeadlineFailure, ReadDeadline, ReadFailure,
        TrustedReadClock, WorkerReadRevision,
    },
};
use prost::Message;
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Request, Response, Status};
const BASELINE_DOMAIN: &[u8] = b"PANGROVA-META-CATALOG-BASELINE-SEAL-V1\0";
const PROGRESS_DOMAIN: &[u8] = b"PANGROVA-META-CATALOG-PROGRESS-SEAL-V1\0";
struct Saved {
    capture: CatalogBaselineCapture,
    offset: usize,
    registry: MetaScopeRoute,
    expected: CoordinatorFence,
    certificate: [u8; 32],
    absolute: InstantValue,
    max_records: usize,
    max_bytes: usize,
    _memory: Arc<OwnedSemaphorePermit>,
}
pub struct CatalogBaselineService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
    slots: Arc<Semaphore>,
    sessions: Arc<Mutex<BTreeMap<[u8; 32], Saved>>>,
    seal: Arc<ReadCursorSeal>,
    max_sessions: usize,
    max_capture_records: u64,
    max_capture_bytes: u64,
    workflow_cap_millis: u64,
}
fn position(v: Option<WatchPosition>) -> Option<wire::WorkerWatchPosition> {
    v.map(watch::position)
}
fn parse_position(v: Option<wire::WorkerWatchPosition>) -> Result<Option<WatchPosition>, Status> {
    v.map(|v| {
        Ok(WatchPosition {
            sequence: required(v.sequence, "catalog watch sequence")?,
            log: crate::codec::log(required(v.producing_log, "catalog watch full LogId")?)?,
        })
    })
    .transpose()
}
fn wire_baseline(v: &CoordinatorCacheBaseline) -> wire::CoordinatorCatalogBaseline {
    wire::CoordinatorCatalogBaseline {
        catalog_route: Some(wire_route(v.catalog_route.clone())),
        applied: Some(crate::codec::wire_log(v.applied)),
        generation: Some(v.generation),
        activation_version: Some(v.activation_version),
        newest: position(v.newest),
        registration_revision: Some(v.registration_revision),
        registration_sha256: v.registration_sha256.to_vec(),
        catalog_count: Some(v.catalog_count),
        catalog_roster_sha256: v.catalog_roster_sha256.to_vec(),
    }
}
fn wire_progress(
    v: &CoordinatorInvalidationProgress,
) -> wire::CoordinatorCatalogInvalidationProgress {
    wire::CoordinatorCatalogInvalidationProgress {
        catalog_route: Some(wire_route(v.catalog_route.clone())),
        applied: Some(crate::codec::wire_log(v.applied)),
        generation: Some(v.generation),
        activation_version: Some(v.activation_version),
        from: position(v.from),
        to: position(v.to),
        events_sha256: v.events_sha256.to_vec(),
        event_count: Some(u32::from(v.event_count)),
        registration_revision: Some(v.registration_revision),
        registration_sha256: v.registration_sha256.to_vec(),
    }
}
pub(super) fn parse_baseline(
    v: wire::CoordinatorCatalogBaseline,
) -> Result<CoordinatorCacheBaseline, Status> {
    let value = CoordinatorCacheBaseline {
        catalog_route: route(required(v.catalog_route, "catalog route")?)?,
        applied: crate::codec::log(required(v.applied, "catalog full applied")?)?,
        generation: required(v.generation, "catalog generation")?,
        activation_version: required(v.activation_version, "catalog activation")?,
        newest: parse_position(v.newest)?,
        registration_revision: required(v.registration_revision, "registration revision")?,
        registration_sha256: crate::codec::require_sha256_bytes(v.registration_sha256)?,
        catalog_count: required(v.catalog_count, "catalog count")?,
        catalog_roster_sha256: crate::codec::require_sha256_bytes(v.catalog_roster_sha256)?,
    };
    value
        .canonical_bytes()
        .map_err(|_| invalid("catalog baseline proof canonical"))?;
    Ok(value)
}
pub(super) fn parse_progress(
    v: wire::CoordinatorCatalogInvalidationProgress,
) -> Result<CoordinatorInvalidationProgress, Status> {
    let value = CoordinatorInvalidationProgress {
        catalog_route: route(required(v.catalog_route, "catalog route")?)?,
        applied: crate::codec::log(required(v.applied, "catalog full applied")?)?,
        generation: required(v.generation, "catalog generation")?,
        activation_version: required(v.activation_version, "catalog activation")?,
        from: parse_position(v.from)?,
        to: parse_position(v.to)?,
        events_sha256: crate::codec::require_sha256_bytes(v.events_sha256)?,
        event_count: u16::try_from(required(v.event_count, "catalog event count")?)
            .map_err(|_| invalid("catalog event count bound"))?,
        registration_revision: required(v.registration_revision, "registration revision")?,
        registration_sha256: crate::codec::require_sha256_bytes(v.registration_sha256)?,
    };
    value
        .canonical_bytes()
        .map_err(|_| invalid("catalog invalidation progress canonical"))?;
    Ok(value)
}
/// Same precharged retained and transient capture memory. A slot is held
/// through the physical blocking read even when its RPC is cancelled.
pub fn required_catalog_memory(sessions: usize, records: u64, bytes: u64) -> io::Result<u64> {
    if sessions == 0 || sessions > 128 || records == 0 || bytes == 0 {
        return Err(io::Error::other("catalog capture capacity"));
    }
    let baseline = bytes
        .checked_mul(3)
        .and_then(|v| v.checked_add(records.checked_mul(512)?))
        .ok_or_else(|| io::Error::other("catalog baseline memory overflow"))?;
    let event = meta_protocol::storage::max_encoded_envelope_bytes(
        meta_protocol::watch::MAX_WATCH_EVENT_PAYLOAD,
    )
    .map_err(|e| io::Error::other(e.to_string()))? as u64;
    // Raw, decoded, identity map, DTO/encoding, plus one strict 64KiB cell.
    let invalidation = (WIRE_MAX as u64)
        .checked_mul(4)
        .and_then(|v| v.checked_add(128u64.checked_mul(event.checked_mul(4)?.checked_add(512)?)?))
        .and_then(|v| v.checked_add(3 * 65536))
        .ok_or_else(|| io::Error::other("catalog invalidation memory overflow"))?;
    baseline
        .max(invalidation)
        .checked_mul(sessions as u64)
        .ok_or_else(|| io::Error::other("catalog total capture memory overflow"))
}
impl CatalogBaselineService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
        seal: Arc<ReadCursorSeal>,
        max_sessions: usize,
        max_capture_records: u64,
        max_capture_bytes: u64,
        max_total_bytes: u64,
        workflow_cap_millis: u64,
        tasks: crate::task::TaskGroup,
    ) -> io::Result<Self> {
        // Actual bounded memory: raw compact cell bytes plus identity overhead
        // ≤ conservative 3× raw + 512 bytes/record, globally pre-admitted.
        let memory = required_catalog_memory(max_sessions, max_capture_records, max_capture_bytes)?;
        if max_sessions == 0
            || max_sessions > 128
            || max_capture_records == 0
            || max_capture_bytes == 0
            || workflow_cap_millis == 0
            || workflow_cap_millis > 60_000
            || memory > max_total_bytes
            || admission.is_closed()
        {
            return Err(io::Error::other(
                "catalog baseline explicit capacity invalid",
            ));
        }
        let sessions = Arc::new(Mutex::new(BTreeMap::<[u8; 32], Saved>::new()));
        let weak = Arc::downgrade(&sessions);
        let trusted = clock.clone();
        tasks.spawn(
            "catalog_session_reaper",
            move |mut cancellation| async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
                loop {
                    tokio::select! {
                        biased;
                        _ = cancellation.stopped() => break,
                        _ = interval.tick() => {}
                    }
                    let Some(active) = weak.upgrade() else { break };
                    if let Ok(mut m) = active.lock() {
                        // A failed sample has already released every retained capture.
                        let _ = Self::clean(trusted.as_ref(), &mut m);
                    };
                }
            },
        )?;
        Ok(Self {
            root,
            clock,
            admission,
            slots: Arc::new(Semaphore::new(max_sessions)),
            sessions,
            seal,
            max_sessions,
            max_capture_records,
            max_capture_bytes,
            workflow_cap_millis,
        })
    }
    fn deadline(&self, absolute: InstantValue) -> Result<ReadDeadline, ReadFailure> {
        ReadDeadline::start_catalog_workflow(
            self.clock.now().map_err(|_| ReadFailure::Unavailable)?,
            absolute,
            self.workflow_cap_millis,
        )
        .map_err(|e| match e {
            DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
            DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
        })
    }
    fn clean(
        clock: &dyn TrustedReadClock,
        sessions: &mut BTreeMap<[u8; 32], Saved>,
    ) -> Result<(), ReadFailure> {
        watch::clean_sessions(clock, sessions, |saved| saved.capture.deadline)
    }
    fn issue(
        &self,
        domain: &[u8],
        data: &[u8],
        actor: &CatalogCacheActor,
        observed: InstantValue,
        deadline: ReadDeadline,
    ) -> Result<Vec<u8>, ReadFailure> {
        self.seal
            .issue_bytes(
                domain,
                data,
                &actor
                    .seal_identity()
                    .map_err(|_| ReadFailure::Unavailable)?,
                observed,
                deadline.absolute_deadline(),
                self.clock.now().map_err(|_| ReadFailure::Unavailable)?,
                deadline,
            )
            .map_err(|_| ReadFailure::DeadlineExceeded)
    }
    /// Proof only; the actual membership mutation still reauthorizes the same
    /// original root enrollment and repeats deterministic selected state checks.
    pub(super) async fn qualify_mutation(
        &self,
        registry: MetaScopeRoute,
        certificate: [u8; 32],
        action: &CoordinatorMembershipAction,
        seal: Option<&[u8]>,
        deadline: ReadDeadline,
    ) -> Result<bool, ReadFailure> {
        let (domain, data, actor) = match action {
            CoordinatorMembershipAction::MarkReady { expected, baseline } => (
                BASELINE_DOMAIN,
                baseline
                    .canonical_bytes()
                    .map_err(|_| ReadFailure::PermissionDenied)?,
                self.root
                    .recheck_catalog_baseline(
                        registry,
                        expected.clone(),
                        certificate,
                        baseline.clone(),
                        deadline,
                        self.clock.clone(),
                    )
                    .await?,
            ),
            CoordinatorMembershipAction::CommitInvalidation { expected, progress } => (
                PROGRESS_DOMAIN,
                progress
                    .canonical_bytes()
                    .map_err(|_| ReadFailure::PermissionDenied)?,
                self.root
                    .recheck_catalog_invalidation(
                        registry,
                        expected.clone(),
                        certificate,
                        progress.clone(),
                        deadline,
                        self.clock.clone(),
                    )
                    .await?,
            ),
            _ => return Ok(seal.is_none()),
        };
        // A mutation checks the original signed cut. It issues no new page.
        let Some((actor, _)) = actor else {
            return Ok(false);
        };
        let Some(seal) = seal else { return Ok(false) };
        let now = self.clock.now().map_err(|_| ReadFailure::Unavailable)?;
        Ok(self.seal.verify_bytes(
            domain,
            &data,
            &actor
                .seal_identity()
                .map_err(|_| ReadFailure::Unavailable)?,
            seal,
            now,
        ))
    }
    pub(super) async fn baseline_page(
        &self,
        request: Request<wire::ReadCoordinatorCatalogBaselineRequest>,
    ) -> Result<Response<wire::ReadCoordinatorCatalogBaselineResponse>, Status> {
        use wire::{
            coordinator_catalog_baseline_page::Continuation as C,
            read_coordinator_catalog_baseline_request::Start as S,
            read_coordinator_catalog_baseline_response::Result as R,
        };
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let registry = route(required(w.registry_route, "registry route")?)?;
        let expected = fence(required(w.expected, "current coordinator fence")?)?;
        let absolute = time(required(w.absolute_deadline, "baseline deadline")?)?;
        let max_records = required(w.max_page_records, "page records")? as usize;
        let max_bytes = required(w.max_response_bytes, "page bytes")? as usize;
        if max_records == 0 || max_records > 128 || !(16384..=WIRE_MAX).contains(&max_bytes) {
            return Err(invalid("catalog page bound"));
        }
        let start = required(w.start, "baseline start")?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let mut saved = match start {
                S::Fresh(_) => {
                    let d = self.deadline(absolute)?;
                    {
                        let mut m = self.sessions.lock().map_err(|_| ReadFailure::Unavailable)?;
                        Self::clean(self.clock.as_ref(), &mut m)?;
                    }
                    let memory = Arc::new(
                        self.slots
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| ReadFailure::Unavailable)?,
                    );
                    let capture = self
                        .root
                        .capture_catalog_baseline(
                            registry.clone(),
                            expected.clone(),
                            certificate,
                            d,
                            self.clock.clone(),
                            self.max_capture_records,
                            self.max_capture_bytes,
                            memory.clone(),
                        )
                        .await?;
                    Saved {
                        capture,
                        offset: 0,
                        registry,
                        expected,
                        certificate,
                        absolute,
                        max_records,
                        max_bytes,
                        _memory: memory,
                    }
                }
                S::PageToken(token) => {
                    let token = <[u8; 32]>::try_from(token).map_err(|_| ReadFailure::StaleRoute)?;
                    let mut m = self.sessions.lock().map_err(|_| ReadFailure::Unavailable)?;
                    Self::clean(self.clock.as_ref(), &mut m)?;
                    let Some(v) = m.get(&token) else {
                        return Err(ReadFailure::StaleRoute);
                    };
                    if v.certificate != certificate {
                        return Err(ReadFailure::PermissionDenied);
                    }
                    let v = m.remove(&token).ok_or(ReadFailure::StaleRoute)?;
                    if v.registry != registry
                        || v.expected != expected
                        || v.absolute != absolute
                        || v.max_records != max_records
                        || v.max_bytes != max_bytes
                    {
                        return Err(ReadFailure::StaleRoute);
                    }
                    v
                }
            };
            let capture = &saved.capture;
            let Some((actor, publication)) = self
                .root
                .recheck_catalog_baseline(
                    saved.registry.clone(),
                    saved.expected.clone(),
                    certificate,
                    capture.baseline.clone(),
                    capture.deadline,
                    self.clock.clone(),
                )
                .await?
            else {
                return Err(ReadFailure::StaleRoute);
            };
            if actor != capture.actor {
                return Err(ReadFailure::PermissionDenied);
            }
            let mut catalogs = Vec::new();
            let mut charged = 0usize;
            let mut offset = saved.offset;
            while offset < capture.records.len() && catalogs.len() < max_records {
                let r = &capture.records[offset];
                let estimated = r
                    .canonical_cell
                    .len()
                    .checked_add(r.name.len())
                    .and_then(|n| n.checked_add(r.incarnation.len()))
                    .and_then(|n| n.checked_add(128))
                    .ok_or(ReadFailure::Unavailable)?;
                if charged
                    .checked_add(estimated)
                    .is_none_or(|n| n > max_bytes - 8192)
                {
                    if catalogs.is_empty() {
                        return Err(ReadFailure::Unavailable);
                    }
                    break;
                }
                let value = wire::CoordinatorCatalogRecord {
                    catalog_name: r.name.clone(),
                    catalog_incarnation: r.incarnation.clone(),
                    descriptor_revision: Some(r.descriptor_revision),
                    descriptor_sha256: r.descriptor_sha256.to_vec(),
                    canonical_catalog_cell: r.canonical_cell.clone(),
                };
                let amount = value
                    .encoded_len()
                    .checked_add(16)
                    .ok_or(ReadFailure::Unavailable)?;
                if charged
                    .checked_add(amount)
                    .is_none_or(|n| n > max_bytes - 8192)
                {
                    if catalogs.is_empty() {
                        return Err(ReadFailure::Unavailable);
                    }
                    break;
                }
                charged += amount;
                catalogs.push(value);
                offset += 1
            }
            let mut pending = None;
            let continuation = if offset == capture.records.len() {
                let raw = capture
                    .baseline
                    .canonical_bytes()
                    .map_err(|_| ReadFailure::Unavailable)?;
                C::Complete(wire::CoordinatorCatalogBaselineComplete {
                    baseline: Some(wire_baseline(&capture.baseline)),
                    completed_seal: self.issue(
                        BASELINE_DOMAIN,
                        &raw,
                        &actor,
                        capture.observed,
                        capture.deadline,
                    )?,
                })
            } else {
                let token = self
                    .seal
                    .random_token()
                    .map_err(|_| ReadFailure::Unavailable)?;
                pending = Some(token);
                C::NextPageToken(token.to_vec())
            };
            let cut = watch::cut(WorkerReadRevision {
                route: capture.baseline.catalog_route.clone(),
                activation_version: capture.baseline.activation_version,
                generation: capture.baseline.generation,
                applied: capture.baseline.applied,
                observed_at: capture.observed,
                expires_at: capture.deadline.absolute_deadline(),
            });
            let response = wire::ReadCoordinatorCatalogBaselineResponse {
                result: Some(R::Page(wire::CoordinatorCatalogBaselinePage {
                    cut: Some(cut),
                    catalogs,
                    continuation: Some(continuation),
                })),
            };
            if response.encoded_len() > max_bytes {
                return Err(ReadFailure::Unavailable);
            }
            if let Some(token) = pending {
                saved.offset = offset;
                let mut m = self.sessions.lock().map_err(|_| ReadFailure::Unavailable)?;
                Self::clean(self.clock.as_ref(), &mut m)?;
                if m.len() >= self.max_sessions || m.contains_key(&token) {
                    return Err(ReadFailure::Unavailable);
                }
                // Serialize admission with the final check. A failed page
                // drops its capture and never leaves a continuation behind.
                publication.check(self.clock.as_ref())?;
                m.insert(token, saved);
            } else {
                publication.check(self.clock.as_ref())?;
            }
            Ok(response)
        }
        .await
        .unwrap_or_else(|e| wire::ReadCoordinatorCatalogBaselineResponse {
            result: Some(if e == ReadFailure::StaleRoute {
                R::ResyncRequired(wire::WorkerResyncRequired {})
            } else {
                R::Unavailable(crate::codec::worker_unavailable(e))
            }),
        });
        Ok(Response::new(result))
    }
    pub(super) async fn invalidation_page(
        &self,
        request: Request<wire::ReadCoordinatorCatalogInvalidationRequest>,
    ) -> Result<Response<wire::ReadCoordinatorCatalogInvalidationResponse>, Status> {
        use wire::read_coordinator_catalog_invalidation_response::Result as R;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let registry = route(required(w.registry_route, "registry route")?)?;
        let expected = fence(required(w.expected, "coordinator fence")?)?;
        let absolute = time(required(w.absolute_deadline, "invalidation deadline")?)?;
        let max_bytes = required(w.max_response_bytes, "response bound")? as usize;
        if !(16384..=WIRE_MAX).contains(&max_bytes) {
            return Err(invalid("catalog invalidation response bound"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = self.deadline(absolute)?;
            let memory = Arc::new(
                self.slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ReadFailure::Unavailable)?,
            );
            let captured = self
                .root
                .capture_catalog_invalidation(
                    registry.clone(),
                    expected.clone(),
                    certificate,
                    d,
                    self.clock.clone(),
                    max_bytes,
                    memory.clone(),
                )
                .await?;
            let Some((actor, publication)) = self
                .root
                .recheck_catalog_invalidation(
                    registry,
                    expected,
                    certificate,
                    captured.progress.clone(),
                    captured.deadline,
                    self.clock.clone(),
                )
                .await?
            else {
                return Err(ReadFailure::StaleRoute);
            };
            if actor != captured.actor {
                return Err(ReadFailure::PermissionDenied);
            }
            let events = captured
                .events
                .into_iter()
                .map(|(e, raw)| match e.change {
                    WatchChange::Catalog {
                        catalog_name,
                        incarnation,
                        descriptor_revision,
                        descriptor_sha256,
                    } => Ok(wire::CoordinatorCatalogInvalidationRecord {
                        position: Some(watch::position(e.position)),
                        catalog_name,
                        catalog_incarnation: incarnation,
                        descriptor_revision: Some(descriptor_revision),
                        descriptor_sha256: descriptor_sha256.to_vec(),
                        canonical_event: raw,
                    }),
                    _ => Err(ReadFailure::Unavailable),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let cut = watch::cut(WorkerReadRevision {
                route: captured.progress.catalog_route.clone(),
                activation_version: captured.progress.activation_version,
                generation: captured.progress.generation,
                applied: captured.progress.applied,
                observed_at: captured.observed,
                expires_at: captured.deadline.absolute_deadline(),
            });
            let raw = captured
                .progress
                .canonical_bytes()
                .map_err(|_| ReadFailure::Unavailable)?;
            let seal = self.issue(
                PROGRESS_DOMAIN,
                &raw,
                &actor,
                captured.observed,
                captured.deadline,
            )?;
            let affected_catalogs = captured
                .affected_catalogs
                .into_iter()
                .map(|r| wire::CoordinatorCatalogRecord {
                    catalog_name: r.name,
                    catalog_incarnation: r.incarnation,
                    descriptor_revision: Some(r.descriptor_revision),
                    descriptor_sha256: r.descriptor_sha256.to_vec(),
                    canonical_catalog_cell: r.canonical_cell,
                })
                .collect();
            let response = wire::ReadCoordinatorCatalogInvalidationResponse {
                result: Some(R::Page(wire::CoordinatorCatalogInvalidationPage {
                    cut: Some(cut),
                    events,
                    progress: Some(wire_progress(&captured.progress)),
                    completed_seal: seal,
                    affected_catalogs,
                })),
            };
            if response.encoded_len() > max_bytes {
                return Err(ReadFailure::StaleRoute);
            }
            publication.check(self.clock.as_ref())?;
            drop(memory);
            Ok(response)
        }
        .await
        .unwrap_or_else(|e| wire::ReadCoordinatorCatalogInvalidationResponse {
            result: Some(if e == ReadFailure::StaleRoute {
                R::ResyncRequired(wire::WorkerResyncRequired {})
            } else {
                R::Unavailable(crate::codec::worker_unavailable(e))
            }),
        });
        Ok(Response::new(result))
    }
}

#[cfg(test)]
mod capture_memory_tests {
    use super::*;
    #[test]
    fn aggregate_catalog_memory_precharges_bounded_retained_and_transient() {
        let small = required_catalog_memory(1, 128, 1024).unwrap();
        assert!(small > 4 * WIRE_MAX as u64);
        assert_eq!(required_catalog_memory(2, 128, 1024).unwrap(), small * 2);
        assert!(required_catalog_memory(129, 128, 1024).is_err());
        assert!(required_catalog_memory(1, u64::MAX, u64::MAX).is_err());
    }
    #[tokio::test]
    async fn cancellation_does_not_release_actual_blocking_capture_capacity() {
        let slots = Arc::new(Semaphore::new(1));
        let memory = Arc::new(slots.clone().try_acquire_owned().unwrap());
        let (entered, enter) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let physical = memory.clone();
        let call = tokio::spawn(async move {
            let _caller_memory = memory;
            tokio::task::spawn_blocking(move || {
                let _physical_capture_memory = physical;
                entered.send(()).unwrap();
                wait.recv().unwrap();
            })
            .await
            .unwrap();
        });
        enter.await.unwrap();
        call.abort();
        let _ = call.await;
        assert!(slots.clone().try_acquire_owned().is_err());
        release.send(()).unwrap();
        let next = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            slots.clone().acquire_owned(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(next);
    }
}
