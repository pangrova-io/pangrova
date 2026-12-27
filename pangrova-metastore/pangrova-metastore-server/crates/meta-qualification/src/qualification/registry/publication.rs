use super::*;

/// Use isolated clocks for direct calls against the very same running group.
/// First trace a successful read, then change only the publication sample.
/// This avoids hard-coding how many times each ReadIndex reads the clock.
pub(super) async fn worker_publication_boundaries(
    group: &meta_raft::node::RunningGroup,
    route: &meta_protocol::command::MetaScopeRoute,
    fence: &WorkerFence,
    worker: [u8; 32],
    coordinator: [u8; 32],
    start: InstantValue,
) {
    use meta_raft::replica::{
        ReadFailure, ReadPublication, WorkerListLimits, WorkerListRequest,
        WorkerPointAuthorization, WorkerPointRequest, WorkerReadRevision, WorkerWatchRequest,
    };
    use std::sync::atomic::AtomicU32;

    struct TraceClock {
        start: InstantValue,
        count: AtomicU32,
        last: Option<(u32, InstantValue)>,
    }
    impl TraceClock {
        fn change_last(&self, value: InstantValue) -> Arc<Self> {
            let n = self.count.load(Ordering::Acquire);
            assert!(n > 1);
            Arc::new(Self {
                start: self.start,
                count: AtomicU32::new(0),
                last: Some((n, value)),
            })
        }
    }
    impl TrustedReadClock for TraceClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            let n = self.count.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some((i, value)) = self.last {
                if n == i {
                    return Ok(value);
                }
            }
            Ok(meta_protocol::state::plus_millis(self.start, i64::from(n)).unwrap())
        }
    }
    // The service can spend time encoding a response after Raft has returned.
    // Sample each boundary independently without moving the running host's clock.
    fn delivery(
        publication: ReadPublication,
        revision: &WorkerReadRevision,
        clock: &TraceClock,
    ) -> InstantValue {
        let now = clock.now().unwrap();
        assert_eq!(publication.check(&AdvancingClock::new(now)), Ok(()));
        assert_eq!(
            publication.check(&AdvancingClock::new(revision.observed_at)),
            Err(ReadFailure::Unavailable),
        );
        assert_eq!(
            publication.check(&AdvancingClock::new(revision.expires_at)),
            Err(ReadFailure::DeadlineExceeded),
        );
        now
    }
    let trace = || {
        Arc::new(TraceClock {
            start,
            count: AtomicU32::new(0),
            last: None,
        })
    };
    let deadline = || ReadDeadline::start(start, shift(start, 20)).unwrap();
    let id = &fence.identity.worker_id;
    let point = |clock: Arc<TraceClock>| {
        group.read_worker_point(
            group,
            group,
            WorkerPointRequest {
                route: route.clone(),
                worker_id: id.clone(),
                expected: None,
                minimum: None,
            },
            worker,
            deadline(),
            clock,
        )
    };
    let point_clock = trace();
    let selected = point(point_clock.clone()).await.unwrap();
    assert!(matches!(
        selected.authorization,
        WorkerPointAuthorization::WorkerSelf(_)
    ));
    // Equal to the original selection, but earlier than reauthorization.
    assert_eq!(
        point(point_clock.change_last(selected.revision.observed_at))
            .await
            .unwrap_err(),
        ReadFailure::Unavailable,
    );
    delivery(selected.publication, &selected.revision, &point_clock);

    let clock = trace();
    let selected = group
        .read_worker_point(
            group,
            group,
            WorkerPointRequest {
                route: route.clone(),
                worker_id: id.clone(),
                expected: Some(fence.clone()),
                minimum: None,
            },
            coordinator,
            deadline(),
            clock.clone(),
        )
        .await
        .unwrap();
    let WorkerPointAuthorization::Coordinator(actor) = selected.authorization else {
        panic!("Coordinator point was not authorized as Coordinator");
    };
    delivery(selected.publication, &selected.revision, &clock);

    // Drain the actual pinned List one member at a time. A later page
    // cannot reuse the first page's authorization or widen the List cut.
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let open = |clock: Arc<dyn TrustedReadClock>| {
        group.open_worker_list(
            group,
            group,
            WorkerListRequest {
                route: route.clone(),
                minimum: Some(selected.revision.applied),
                limits: WorkerListLimits {
                    max_members: 1,
                    max_response_bytes: 1024 * 1024 - 16 * 1024,
                    scan_bytes: 8 * 1024 * 1024,
                },
            },
            coordinator,
            deadline(),
            clock,
            slots.clone().try_acquire_owned().unwrap(),
        )
    };

    // A canceled request cannot leave a retained handle able to resume
    // a cursor that might already have advanced. Keep that handle alive
    // until the blocking pin owner has actually released its permit.
    struct CancelClock {
        source: Arc<TraceClock>,
        caller: std::sync::OnceLock<std::thread::ThreadId>,
        release: std::sync::Mutex<()>,
    }
    impl TrustedReadClock for CancelClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            if self
                .caller
                .get()
                .is_some_and(|id| *id != std::thread::current().id())
            {
                drop(self.release.lock().unwrap());
            }
            self.source.now()
        }
    }
    let canceled_clock = Arc::new(CancelClock {
        source: trace(),
        caller: std::sync::OnceLock::new(),
        release: std::sync::Mutex::new(()),
    });
    let mut canceled = open(canceled_clock.clone()).await.unwrap();
    {
        // Even a fast voter cannot finish synchronously. At least the pin
        // owner needs a clock sample on its own blocking thread. There is
        // no await or wall-clock sleep while the test holds this gate.
        let _blocked = canceled_clock.release.lock().unwrap();
        canceled_clock
            .caller
            .set(std::thread::current().id())
            .unwrap();
        let mut pending = Box::pin(group.next_worker_list(
            group,
            group,
            coordinator,
            &mut canceled,
            canceled_clock.clone(),
        ));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(pending.as_mut(), &mut cx).is_pending());
    }
    let end = canceled.cursor_deadline().monotonic_end();
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        group
            .next_worker_list(group, group, coordinator, &mut canceled, canceled_clock,)
            .await
            .unwrap_err(),
        ReadFailure::StaleRoute
    );

    // Regress only the last sample after the real pin returned page one.
    let probe_clock = trace();
    let mut probe = open(probe_clock.clone()).await.unwrap();
    let page = group
        .next_worker_list(group, group, coordinator, &mut probe, probe_clock.clone())
        .await
        .unwrap();
    assert!(page.page.has_more);
    let rollback_clock = probe_clock.change_last(page.page.revision.observed_at);
    let end = probe.cursor_deadline().monotonic_end();
    drop(probe);
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    let mut failed = open(rollback_clock.clone()).await.unwrap();
    assert_eq!(
        group
            .next_worker_list(
                group,
                group,
                coordinator,
                &mut failed,
                rollback_clock.clone(),
            )
            .await
            .unwrap_err(),
        ReadFailure::Unavailable
    );
    let end = failed.cursor_deadline().monotonic_end();
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        group
            .next_worker_list(group, group, coordinator, &mut failed, rollback_clock,)
            .await
            .unwrap_err(),
        ReadFailure::StaleRoute
    );

    let mut session = open(clock.clone()).await.unwrap();
    assert_eq!(session.identity(), actor);
    let mut previous = None;
    let (cursor, activation_version) = loop {
        let page = group
            .next_worker_list(group, group, coordinator, &mut session, clock.clone())
            .await
            .unwrap();
        let revision = &page.page.revision;
        assert_eq!(revision.expires_at, session.absolute_deadline());
        assert_eq!(page.page.members.len(), 1);
        let published = delivery(page.publication, revision, &clock);
        if let Some(prior) = previous {
            assert_eq!(
                page.publication.check(&AdvancingClock::new(prior)),
                Err(ReadFailure::Unavailable),
            );
        }
        if let Some(cursor) = page.completed_watch {
            assert!(previous.is_some());
            assert!(!page.page.has_more);
            break (cursor, revision.activation_version);
        }
        assert!(page.page.has_more);
        assert_eq!(slots.available_permits(), 0);
        previous = Some(published);
    };
    let end = session.cursor_deadline().monotonic_end();
    drop(session);
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );

    let watch_request = WorkerWatchRequest {
        route: route.clone(),
        cursor,
        activation_version,
        max_events: 128,
        max_bytes: 1024 * 1024 - 16 * 1024,
    };
    let mut stale = watch_request.clone();
    stale.activation_version = activation_version.checked_add(1).unwrap();
    for (request, valid) in [(stale, true), (watch_request.clone(), false)] {
        assert_eq!(
            group
                .read_worker_watch(
                    group,
                    group,
                    request,
                    coordinator,
                    deadline(),
                    clock.clone(),
                    |current| valid && current == &actor,
                )
                .await
                .unwrap_err(),
            ReadFailure::StaleRoute
        );
    }
    let watch = group
        .read_worker_watch(
            group,
            group,
            watch_request,
            coordinator,
            deadline(),
            clock.clone(),
            |current| current == &actor,
        )
        .await
        .unwrap();
    assert_eq!(watch.actor, actor);
    assert_eq!(
        watch.deadline.absolute_deadline(),
        watch.revision.expires_at
    );
    delivery(watch.publication, &watch.revision, &clock);

    let report = |clock: Arc<TraceClock>| {
        group.report_worker_soft_telemetry(
            group,
            route.clone(),
            id.clone(),
            fence.clone(),
            worker,
            deadline(),
            clock,
        )
    };
    let report_clock = trace();
    let binding = report(report_clock.clone()).await.unwrap();
    let expiry = binding.lease_expires_at;
    assert!(expiry < shift(start, 5));
    assert_eq!(binding.expires_at, expiry);
    assert_eq!(
        report(report_clock.change_last(expiry)).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );

    let read = |clock: Arc<TraceClock>| {
        group.read_worker_soft_telemetry(
            group,
            group,
            route.clone(),
            id.clone(),
            coordinator,
            deadline(),
            clock,
        )
    };
    let read_clock = trace();
    let auth = read(read_clock.clone()).await.unwrap();
    assert_eq!(auth.member.unwrap().lease.fence, *fence);
    assert_eq!(auth.revision.expires_at, expiry);
    assert!(auth.reauthorized_at > auth.revision.observed_at);
    assert_eq!(
        read(read_clock.change_last(expiry)).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );
    assert_eq!(
        read(read_clock.change_last(auth.revision.observed_at))
            .await
            .unwrap_err(),
        ReadFailure::Unavailable,
    );
}

pub(super) fn observation(
    response: wire::ReadWorkerSoftTelemetryResponse,
) -> wire::WorkerSoftTelemetryObservation {
    match response.result {
        Some(wire::read_worker_soft_telemetry_response::Result::Observation(o)) => o,
        other => panic!("expected Worker soft telemetry observation: {other:?}"),
    }
}
pub(super) fn assert_absent(response: wire::ReadWorkerSoftTelemetryResponse, worker_id: &str) {
    match response.result {
        Some(wire::read_worker_soft_telemetry_response::Result::Absent(a)) => {
            assert_eq!(a.worker_id, worker_id);
            assert!(a.cut.is_some());
        }
        other => panic!("expected Worker soft telemetry absence: {other:?}"),
    }
}
pub(super) fn read_unavailable_reason(response: &wire::ReadWorkerSoftTelemetryResponse) -> i32 {
    match &response.result {
        Some(wire::read_worker_soft_telemetry_response::Result::Unavailable(u)) => u.reason,
        other => panic!("expected Worker telemetry read unavailable: {other:?}"),
    }
}
