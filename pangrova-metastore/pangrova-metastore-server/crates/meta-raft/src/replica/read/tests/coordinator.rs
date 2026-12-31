//! Check the publication boundary on a recovered OpenRaft voter. The request
//! clock is independent of the node's recovery and election clock.
mod membership_queue;
use super::*;
use crate::replica::{
    authority::selection,
    coordinator::catalog,
    directory::route,
    execution::owner,
    snapshot::fixture::install::DenySnapshotAuthority,
    task::window::{self, TaskWindowOperationStatus},
};
use meta_protocol::{
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    scope::recovery::release::scope_recovery_qualified_key,
    storage::PersistedLogId,
    task::window::{
        TaskWindowAction, TaskWindowIdentity, TaskWindowIntent, TaskWindowOwnerFence,
        TaskWindowSinkContract,
    },
};
use meta_storage::{AtomicBatch, CommitOutcome, Family};

struct PublicationClock {
    start: InstantValue,
    expiry: InstantValue,
    samples: AtomicUsize,
    expire_on: usize,
}

impl TrustedReadClock for PublicationClock {
    fn now(&self) -> io::Result<InstantValue> {
        let sample = self.samples.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(if sample >= self.expire_on {
            self.expiry
        } else {
            self.start
        })
    }
}

async fn require_final_lease(
    expiry: InstantValue,
    read: impl std::ops::AsyncFn(ReadDeadline, Arc<dyn TrustedReadClock>) -> Result<(), ReadFailure>,
) {
    let start = shift(expiry, -2);
    // A rollback to the request start is inside the original budget
    // but predates the final authorization and must still be rejected.
    let deadline = || ReadDeadline::start(shift(start, -1), shift(expiry, 3)).unwrap();
    let clock = |expire_on| {
        Arc::new(PublicationClock {
            start,
            expiry,
            samples: AtomicUsize::new(0),
            expire_on,
        })
    };
    // Count the actual successful path so the test has no hard-coded number
    // of clock samples per ReadIndex. Only the final sample changes.
    let live = clock(usize::MAX);
    read(deadline(), live.clone()).await.unwrap();
    let last = live.samples.load(Ordering::SeqCst);
    assert!(last > 1);
    let expired = clock(last);
    assert_eq!(
        read(deadline(), expired.clone()).await,
        Err(ReadFailure::PermissionDenied)
    );
    assert_eq!(expired.samples.load(Ordering::SeqCst), last);
    // An earlier caller limit must still win when the lease is live.
    let caller_limit = shift(expiry, -1);
    let overdue = Arc::new(PublicationClock {
        start,
        expiry: caller_limit,
        samples: AtomicUsize::new(0),
        expire_on: last,
    });
    assert_eq!(
        read(ReadDeadline::start(start, caller_limit).unwrap(), overdue).await,
        Err(ReadFailure::DeadlineExceeded)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_window_publication_and_catalog_scope_qualification() {
    Box::pin(coordinator_read_case()).await;
}

async fn coordinator_read_case() {
    let t = now().unwrap();
    let path = std::env::temp_dir().join(format!(
        "pangrova-coordinator-read-{}-{}-{}",
        std::process::id(),
        t.epoch_second,
        t.nano
    ));
    private(&path);
    let root = Root(std::fs::canonicalize(path).unwrap());
    let placement = GroupPlacementIdentity {
        cluster_incarnation: b"coordinator-read-cluster".to_vec(),
        group_id: b"coordinator-read-group".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (batch, mut entry, apply, mut snapshot, runtime) = fixture_limits();
    entry.supported_features |= meta_protocol::task::window::FEATURE_TASK_WINDOW;
    snapshot.supported_features = entry.supported_features;
    let limits = (batch, entry, apply, snapshot, runtime);
    let (db, mut sm, permits) = make_physical(&root, &placement, limits, provider.clone()).await;
    let (initial, mut entries) = root_fixture::qualify_initial_root_replicated_at(
        &db,
        &mut sm,
        &placement,
        &mut [],
        entry.membership,
        apply,
        snapshot,
        shift(t, -8),
    )
    .await;
    let f = domain::qualify_execution_domain_replicated(
        &db,
        &mut sm,
        &placement,
        &mut [],
        &mut entries,
        initial,
        entry.membership,
        snapshot,
        apply,
        &provider,
    )
    .await;
    let local = crate::peer::VerifiedPeer {
        placement: placement.clone(),
        process_incarnation: b"fixture-node-inc".to_vec(),
        role: crate::peer::PeerRole::Voter,
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 1,
            index: 0,
        },
    };
    let ingress = make_node(
        placement,
        db.clone(),
        sm,
        permits,
        Arc::new(Mutex::new(BTreeMap::new())),
        Arc::new(AtomicBool::new(false)),
        FixturePeerAuthority {
            voters: Arc::new(BTreeMap::from([(1, local)])),
        },
        &entries,
        provider,
        Arc::new(DenySnapshotAuthority),
        Arc::new(FixtureClock),
    )
    .await;
    ingress
        .wait_for_recovery(Duration::from_secs(15))
        .await
        .unwrap();
    let node = ingress.qualification_raft();
    node.wait(Some(Duration::from_secs(10)))
        .current_leader(1, "single voter elected")
        .await
        .unwrap();

    let registry = f
        .root
        .active_scopes
        .iter()
        .find(|r| r.scope_id == membership::COORDINATOR_REGISTRY_SCOPE)
        .unwrap();
    let caller_limit = shift(now().unwrap(), 5);
    let policy = |limit| {
        let now = now().unwrap();
        catalog::read_config_policy(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            ReadDeadline::start(now, limit).unwrap(),
            Arc::new(FixtureClock),
        )
    };
    let (selected, policy_publication) = policy(caller_limit).await.unwrap();
    assert_eq!(selected.route.scope_id, SECURITY_SOURCE_PUBLICATION_SCOPE);
    let member_key =
        membership::member_key(selected.generation, &f.coordinator.identity.coordinator_id)
            .unwrap();
    let raw = db.read(Family::State, &member_key).unwrap().unwrap();
    let (_, member) = membership::CoordinatorMembershipCell::decode(&raw).unwrap();
    let expiry = member.member.expires_at;
    assert!(expiry > caller_limit);
    Box::pin(qualify_endpoint(&node, &f, registry, &member, caller_limit)).await;
    assert_eq!(selected.expires, caller_limit);
    let at = |start| PublicationClock {
        start,
        expiry,
        samples: AtomicUsize::new(0),
        expire_on: usize::MAX,
    };
    assert_eq!(
        policy_publication.check(&at(caller_limit)),
        Err(ReadFailure::DeadlineExceeded)
    );
    // The hard lease can expire without erasing the registration CAS.
    // This read cannot make the same expired member eligible for catalog work.
    let expired_deadline = || ReadDeadline::start(expiry, shift(expiry, 5)).unwrap();
    let enrolled = crate::replica::coordinator::membership::read_enrollment(
        &node,
        registry.clone(),
        f.certificate,
        expired_deadline(),
        Arc::new(at(expiry)),
    )
    .await
    .unwrap();
    assert_eq!(enrolled.member_fence.as_ref(), Some(&f.coordinator));
    assert!(matches!(
        catalog::read_config_policy(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            expired_deadline(),
            Arc::new(at(expiry)),
        )
        .await,
        Err(ReadFailure::PermissionDenied)
    ));
    require_final_lease(expiry, async |deadline, clock| {
        let result = route::resolve_scope(
            &node,
            f.root.route.clone(),
            f.route.scope_id.clone(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert_eq!(result.route, f.route);
        assert_eq!(result.expires_at, expiry);
        Ok(())
    })
    .await;
    // Initial own-registry discovery does not require membership. The same
    // five-second wall cap still applies at the final publication sample.
    let start = shift(expiry, -2);
    let cap = shift(start, 5);
    let initial = |expire_on| {
        Arc::new(PublicationClock {
            start,
            expiry: cap,
            samples: AtomicUsize::new(0),
            expire_on,
        })
    };
    let own = |clock| {
        route::resolve_scope(
            &node,
            f.root.route.clone(),
            registry.scope_id.clone(),
            f.certificate,
            ReadDeadline::start(start, shift(start, 30)).unwrap(),
            clock,
        )
    };
    let live = initial(usize::MAX);
    assert_eq!(own(live.clone()).await.unwrap().expires_at, cap);
    let last = live.samples.load(Ordering::SeqCst);
    assert!(last > 1);
    assert_eq!(own(initial(last)).await, Err(ReadFailure::DeadlineExceeded));
    let capture_deadline = || {
        let t = now().unwrap();
        ReadDeadline::start(t, shift(t, 5)).unwrap()
    };
    let memory = || Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap());
    let baseline = catalog::capture_baseline(
        &node,
        registry.clone(),
        f.coordinator.clone(),
        f.certificate,
        capture_deadline(),
        Arc::new(FixtureClock),
        100_000,
        64 * 1024 * 1024,
        memory(),
    )
    .await
    .unwrap();
    let invalidation = catalog::capture_invalidation(
        &node,
        registry.clone(),
        f.coordinator.clone(),
        f.certificate,
        capture_deadline(),
        Arc::new(FixtureClock),
        1024 * 1024,
        memory(),
    )
    .await
    .unwrap();
    // Encoding and waiting for a continuation slot happen after the last
    // ReadIndex. Test that separate boundary without altering the trace.
    let check_delivery = |publication: crate::replica::ReadPublication, expiry| {
        assert_eq!(publication.check(&at(shift(expiry, -2))), Ok(()));
        assert_eq!(publication.check(&at(shift(expiry, -1))), Ok(()));
        assert_eq!(
            publication.check(&at(expiry)),
            Err(ReadFailure::PermissionDenied)
        );
        assert_eq!(
            publication.check(&at(shift(expiry, -3))),
            Err(ReadFailure::Unavailable)
        );
    };
    require_final_lease(expiry, async |deadline, clock| {
        let (value, publication) = catalog::read_config_policy(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert_eq!(value.route, selected.route);
        assert_eq!(value.expires, expiry);
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let actor = catalog::recheck_baseline(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            baseline.baseline.clone(),
            deadline,
            clock,
        )
        .await?;
        let (actor, publication) = actor.expect("current catalog baseline");
        assert_eq!(actor, baseline.actor);
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let actor = catalog::recheck_invalidation(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            invalidation.progress.clone(),
            deadline,
            clock,
        )
        .await?;
        let (actor, publication) = actor.expect("current catalog invalidation");
        assert_eq!(actor, invalidation.actor);
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;
    // Mutation preparation shares the owner scope and additionally requires
    // the ordinary recovery floor. Whichever expires first must still cover
    // publication of the archive evidence.
    let live = selection::authorize_live(
        &node,
        &node,
        f.route.clone(),
        f.certificate,
        capture_deadline(),
        Arc::new(FixtureClock),
    )
    .await
    .unwrap();
    assert!(live.unchanged_at(&live, live.observed));
    assert!(!live.unchanged_at(&live, shift(live.observed, -1)));
    assert!(!live.unchanged_at(&live, shift(live.observed, 1)));
    let mut different = live.clone();
    different.member_expires_at = shift(live.member_expires_at, 1);
    assert!(!live.unchanged_at(&different, live.observed));
    let mut other_peer = live.clone();
    other_peer.certificate[0] ^= 1;
    assert!(!live.unchanged_at(&other_peer, live.observed));
    require_final_lease(live.authority_expires_at(), async |deadline, clock| {
        let prepared = owner::prepare(
            &node,
            &f.route,
            &f.coordinator,
            f.certificate,
            false,
            deadline,
            clock,
        )
        .await?;
        assert_eq!(prepared.enrollment_revision, f.enrollment_revision);
        assert_eq!(prepared.activation, 1);
        assert!(prepared.evidence.is_some());
        check_delivery(prepared.publication, live.authority_expires_at());
        Ok(())
    })
    .await;
    let mut stale = f.coordinator.clone();
    stale.token += 1;
    for (scope, owner, expected) in [
        (registry, &f.coordinator, ReadFailure::StaleRoute),
        (&f.route, &stale, ReadFailure::PermissionDenied),
    ] {
        let result = owner::prepare(
            &node,
            scope,
            owner,
            f.certificate,
            false,
            capture_deadline(),
            Arc::new(FixtureClock),
        )
        .await;
        assert_eq!(result.err(), Some(expected));
    }
    let original = ExecutionOwnerIntent {
        operation_id: b"unsubmitted-owner".to_vec(),
        execution_id: "unsubmitted-execution".into(),
        owner: f.coordinator.clone(),
        // Resolve can run under a fresh budget after this original deadline.
        absolute_deadline: shift(expiry, -5),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 1_000,
        },
    };
    require_final_lease(expiry, async |deadline, clock| {
        let (status, publication) = owner::resolve(
            &node,
            f.route.clone(),
            original.clone(),
            original.digest().unwrap(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert!(matches!(
            status,
            owner::ReceiptResolution::Known(owner::ExecutionOperationStatus::KnownMissing { .. })
        ));
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let (ownership, publication) = owner::read_ownership(
            &node,
            f.route.clone(),
            original.execution_id.clone(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert!(ownership.anchor.is_none());
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;
    let identity = TaskWindowIdentity {
        execution_id: "execution".into(),
        window_id: b"window".to_vec(),
        attempt_number: 1,
    };
    let intent = TaskWindowIntent {
        operation_id: b"unsubmitted-reserve".to_vec(),
        identity: identity.clone(),
        owner: f.coordinator.clone(),
        absolute_deadline: expiry,
        action: TaskWindowAction::Reserve {
            owner_fence: TaskWindowOwnerFence {
                execution_id: identity.execution_id.clone(),
                owner_id: f.coordinator.identity.coordinator_id.clone(),
                owner_incarnation: f.coordinator.identity.incarnation.clone(),
                fencing_token: 1,
            },
            slot_index: 0,
            task_id: "task".into(),
            sink: TaskWindowSinkContract::ExternalWrites,
            roster_entry_sha256: [1; 32],
            credit_cost: 1,
            attempt_id: [2; 16],
        },
    };
    require_final_lease(expiry, async |deadline, clock| {
        let (snapshot, publication) = window::read(
            &node,
            f.route.clone(),
            identity.clone(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert!(snapshot.is_none());
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let (result, publication) = window::resolve(
            &node,
            f.route.clone(),
            intent.clone(),
            intent.digest().unwrap(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert!(matches!(
            result,
            owner::ReceiptResolution::Known(TaskWindowOperationStatus::KnownMissing { .. })
        ));
        check_delivery(publication, expiry);
        Ok(())
    })
    .await;

    Box::pin(qualify_metadata_queue(&ingress, &f, expiry)).await;
    Box::pin(qualify_queued_expiry(
        &ingress,
        &f,
        live.authority_expires_at(),
    ))
    .await;
    Box::pin(qualify_execution_queue(
        &ingress,
        &f,
        original,
        intent,
        live.authority_expires_at(),
    ))
    .await;

    Box::pin(membership_queue::qualify_registration_queue(&ingress, &f)).await;

    // The catalog descriptor, physical route and Coordinator registration
    // remain intact. Only the selected source recovery proof is missing.
    let key = scope_recovery_qualified_key(selected.generation, SECURITY_SOURCE_PUBLICATION_SCOPE)
        .unwrap();
    let proof = db.read(Family::State, &key).unwrap().unwrap();
    let mut writes = AtomicBatch::new(batch);
    writes.compare(Family::State, &key, Some(&proof)).unwrap();
    writes.delete(Family::State, &key).unwrap();
    assert_eq!(db.commit(writes).unwrap(), CommitOutcome::Applied);
    assert!(matches!(
        policy(shift(now().unwrap(), 5)).await,
        Err(ReadFailure::Unavailable)
    ));
    assert!(db.check_healthy().is_err());
    ingress.shutdown().await.unwrap();
}

struct QueueClock(Mutex<InstantValue>);

impl TrustedReadClock for QueueClock {
    fn now(&self) -> io::Result<InstantValue> {
        Ok(*self.0.lock().unwrap())
    }
}

// Hold this voter's real proposal gate until the production command has
// finished preparation and reached the lock. Neither sleep nor resubmission
// is needed to cross a particular boundary while queued.
async fn release_queued<T>(
    ingress: &FixtureIngress,
    pending: impl Future<Output = Result<T, ReadFailure>>,
    clock: &QueueClock,
    resume: InstantValue,
) -> Result<T, ReadFailure> {
    let before = ingress.qualification_capacity().await.unwrap();
    let gate = ingress.qualification_hold_proposal_gate().await;
    let reached = Arc::new(tokio::sync::Notify::new());
    let pending = crate::node::PROPOSAL_GATE_WAIT.scope(reached.clone(), pending);
    tokio::pin!(pending);
    tokio::select! {
        _ = reached.notified() => {}
        result = &mut pending => panic!("did not queue a proposal: {:?}", result.err()),
    }
    *clock.0.lock().unwrap() = resume;
    drop(gate);
    let result = pending.await;
    if result.is_err() {
        assert_eq!(
            ingress.qualification_capacity().await.unwrap(),
            before,
            "no append while queuing"
        );
    }
    result
}

async fn qualify_metadata_queue(
    ingress: &FixtureIngress,
    f: &domain::QualifiedExecutionFixture,
    expiry: InstantValue,
) {
    use crate::replica::{SourceAuthorityOriginal, SourceAuthorityStatus};
    use meta_protocol::source::{
        file::{FileSpaceAction, FileSpaceIntent, FileSpaceType},
        publication::{SourceAuthorityCommand, SourceIntent},
    };
    let group = ingress.qualification_group();
    let route = f
        .root
        .active_scopes
        .iter()
        .find(|r| r.scope_id == SECURITY_SOURCE_PUBLICATION_SCOPE)
        .unwrap();
    let operation_id = b"queued-drop".to_vec();
    let intent = SourceIntent::FileSpace(Box::new(FileSpaceIntent {
        coordinator_certificate_sha256: f.certificate,
        coordinator_enrollment_revision: f.enrollment_revision,
        coordinator_id: f.coordinator.identity.coordinator_id.clone(),
        coordinator_incarnation: f.coordinator.identity.incarnation.clone(),
        action: FileSpaceAction::Drop {
            space_type: FileSpaceType::Stage,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "absent".into(),
            if_exists: true,
        },
    }));
    let absolute_deadline = shift(expiry, 1);
    let original = SourceAuthorityOriginal {
        route: route.clone(),
        intent_sha256: SourceAuthorityCommand::intent_digest(
            &route.scope_id,
            &operation_id,
            absolute_deadline,
            &intent,
        )
        .unwrap(),
        operation_id,
        absolute_deadline,
        intent,
        archive_evidence: None,
    };
    let start = shift(expiry, -2);
    // A cold lookup selects the current credential again. Its lease may
    // now end before the original request, even with an unchanged identity.
    let certificate = f.certificate;
    for resolve in [false, true] {
        use meta_protocol::{
            receipt::admission::ReceiptAdmissionIntent, source::publication::SourceIntentPreimage,
        };
        let route = original.route.clone();
        let preimage = SourceIntentPreimage {
            scope_id: route.scope_id.clone(),
            operation_id: original.operation_id.clone(),
            absolute_deadline,
            intent: original.intent.clone(),
        };
        let intent = ReceiptAdmissionIntent::SourceAuthority {
            preimage: Box::new(preimage),
            resolve,
        };
        let selected = Box::pin(crate::replica::read::with_verified_view(
            &ingress.qualification_raft(),
            ReadDeadline::start(start, absolute_deadline).unwrap(),
            Arc::new(QueueClock(Mutex::new(start))),
            move |inner, view, selected, cluster, group, applied, observed| {
                crate::replica::source::authority::select_cold_source_actor(
                    inner,
                    view,
                    selected,
                    cluster,
                    group,
                    applied,
                    observed,
                    &route,
                    certificate,
                    &intent,
                    !resolve,
                    absolute_deadline,
                )
            },
        ))
        .await
        .unwrap();
        let (actor, end) = selected.value;
        assert_eq!(actor.certificate_sha256, certificate);
        assert_eq!(end, expiry, "cold lookup must honor the reselected lease");
    }
    for (resume, failure) in [
        (expiry, ReadFailure::DeadlineExceeded),
        (shift(start, -1), ReadFailure::Unavailable),
    ] {
        let clock = Arc::new(QueueClock(Mutex::new(start)));
        let deadline = ReadDeadline::start(shift(start, -2), absolute_deadline).unwrap();
        let pending = Box::pin(group.mutate_source_authority(
            original.clone(),
            f.certificate,
            deadline,
            clock.clone(),
        ));
        let result = release_queued(ingress, pending, &clock, resume).await;
        assert_eq!(result.err(), Some(failure));
    }
    require_final_lease(expiry, async |deadline, clock| {
        let (result, publication, clock) = Box::pin(group.resolve_source_authority(
            original.clone(),
            f.certificate,
            deadline,
            clock,
        ))
        .await?;
        publication.check(clock.as_ref())?;
        assert!(matches!(result, SourceAuthorityStatus::KnownMissing { .. }));
        Ok(())
    })
    .await;
}

async fn qualify_execution_queue(
    ingress: &FixtureIngress,
    f: &domain::QualifiedExecutionFixture,
    mut owner: ExecutionOwnerIntent,
    mut window: TaskWindowIntent,
    expires: InstantValue,
) {
    let group = ingress.qualification_group();
    let original = shift(expires, 1);
    let authorized = shift(expires, -2);
    let deadline = || ReadDeadline::start(shift(expires, -4), original).unwrap();
    for (name, signed, resume, expected) in [
        ("lease", original, expires, ReadFailure::DeadlineExceeded),
        (
            "intent",
            shift(expires, -1),
            shift(expires, -1),
            ReadFailure::DeadlineExceeded,
        ),
        (
            "rollback",
            original,
            shift(expires, -3),
            ReadFailure::Unavailable,
        ),
    ] {
        // All three samples still satisfy the original outer wait.
        assert_eq!(deadline().check(resume, None), Ok(()));
        owner.absolute_deadline = signed;
        owner.operation_id = format!("queued-owner-{name}").into_bytes();
        let clock = Arc::new(QueueClock(Mutex::new(authorized)));
        let pending = Box::pin(group.mutate_execution_owner(
            f.route.clone(),
            owner.clone(),
            owner.digest().unwrap(),
            f.certificate,
            deadline(),
            clock.clone(),
        ));
        assert_eq!(
            Box::pin(release_queued(ingress, pending, &clock, resume))
                .await
                .err(),
            Some(expected)
        );
        window.absolute_deadline = signed;
        window.operation_id = format!("queued-window-{name}").into_bytes();
        let clock = Arc::new(QueueClock(Mutex::new(authorized)));
        let pending = Box::pin(group.mutate_task_window(
            f.route.clone(),
            window.clone(),
            window.digest().unwrap(),
            f.task_window_certificate,
            deadline(),
            clock.clone(),
        ));
        assert_eq!(
            Box::pin(release_queued(ingress, pending, &clock, resume))
                .await
                .err(),
            Some(expected)
        );
    }

    // Measure a successful proposal. Move only its final, post-commit
    // clock sample across the limit on a different real acquisition.
    let start = shift(expires, -6);
    let limit = shift(expires, -2);
    let clock = |expire_on| {
        Arc::new(PublicationClock {
            start,
            expiry: limit,
            samples: AtomicUsize::new(0),
            expire_on,
        })
    };
    let issue = |id: &str, timing| {
        let intent = ExecutionOwnerIntent {
            operation_id: id.as_bytes().to_vec(),
            execution_id: id.to_owned(),
            absolute_deadline: limit,
            ..owner.clone()
        };
        let proposal = Box::pin(group.mutate_execution_owner(
            f.route.clone(),
            intent.clone(),
            intent.digest().unwrap(),
            f.certificate,
            ReadDeadline::start(start, limit).unwrap(),
            timing,
        ));
        (intent, proposal)
    };
    let live = clock(usize::MAX);
    let (_, proposal) = issue("owner-on-time", live.clone());
    let (result, publication, source) = proposal.await.unwrap();
    let last = live.samples.load(Ordering::SeqCst);
    assert!(last > 1);
    assert_eq!(publication.check(source.as_ref()), Ok(()));
    let TypedResponse::ExecutionOwner(first) = result else {
        panic!("expected admitted acquisition")
    };
    let late = clock(last);
    let (intent, proposal) = issue("owner-too-late", late.clone());
    assert_eq!(proposal.await.err(), Some(ReadFailure::Unavailable));
    assert_eq!(late.samples.load(Ordering::SeqCst), last);
    let (resolved, publication, source) = Box::pin(group.resolve_execution_owner(
        f.route.clone(),
        intent.clone(),
        intent.digest().unwrap(),
        f.certificate,
        ReadDeadline::start(limit, expires).unwrap(),
        late,
    ))
    .await
    .unwrap();
    assert_eq!(publication.check(source.as_ref()), Ok(()));
    let owner::ExecutionOperationStatus::Receipt(saved) = resolved else {
        panic!("a late response cannot prove absence");
    };
    saved.require_replay(&intent).unwrap();
    assert!(saved.applied_revision > first.applied_revision);
}

// Only the business lifetime crosses the queue. Both signed intents, the
// Coordinator and its selected ordinary recovery floor remain valid.
async fn qualify_queued_expiry(
    ingress: &FixtureIngress,
    f: &domain::QualifiedExecutionFixture,
    expires: InstantValue,
) {
    use crate::replica::task::tests::{open_action, owner_fence, reserve_action};
    use meta_protocol::task::window::TaskWindowRejection;

    let group = ingress.qualification_group();
    let offset = expires.epoch_second - f.root.base.epoch_second - 12;
    let start = shift(f.root.base, offset);
    let signed = shift(start, 5);
    let clock = Arc::new(QueueClock(Mutex::new(start)));
    let deadline = || ReadDeadline::start(clock.now().unwrap(), signed).unwrap();
    let submit_execution_owner = |intent: &ExecutionOwnerIntent| {
        Box::pin(group.mutate_execution_owner(
            f.route.clone(),
            intent.clone(),
            intent.digest().unwrap(),
            f.certificate,
            deadline(),
            clock.clone(),
        ))
    };
    let submit_task_window = |intent: &TaskWindowIntent| {
        Box::pin(group.mutate_task_window(
            f.route.clone(),
            intent.clone(),
            intent.digest().unwrap(),
            f.task_window_certificate,
            deadline(),
            clock.clone(),
        ))
    };
    let acquire = ExecutionOwnerIntent {
        operation_id: b"dispatch-acquire".to_vec(),
        execution_id: "dispatch-owner".into(),
        owner: f.coordinator.clone(),
        absolute_deadline: signed,
        action: ExecutionAction::AcquireFresh {
            lease_millis: 3_000,
        },
    };
    let (response, publication, source) = submit_execution_owner(&acquire).await.unwrap();
    publication.check(source.as_ref()).unwrap();
    let TypedResponse::ExecutionOwner(receipt) = response else {
        panic!("expected acquisition")
    };
    receipt.require_replay(&acquire).unwrap();
    let ExecutionOwnerOutcome::Anchor { anchor, .. } = receipt.outcome else {
        panic!("expected anchor")
    };
    assert_eq!(anchor.expires_at, shift(start, 3));
    let fence = owner_fence(&anchor);
    let open = TaskWindowIntent {
        operation_id: b"dispatch-open".to_vec(),
        identity: TaskWindowIdentity {
            execution_id: anchor.execution_id.clone(),
            window_id: b"dispatch-window".to_vec(),
            attempt_number: 1,
        },
        owner: f.coordinator.clone(),
        absolute_deadline: signed,
        action: open_action(f, &fence, 1, 1, 1, offset + 1),
    };
    assert_eq!(
        group
            .mutate_task_window(
                f.route.clone(),
                open.clone(),
                open.digest().unwrap(),
                f.certificate,
                deadline(),
                clock.clone(),
            )
            .await
            .err(),
        Some(ReadFailure::PermissionDenied)
    );
    let (response, publication, source) = submit_task_window(&open).await.unwrap();
    publication.check(source.as_ref()).unwrap();
    let TypedResponse::TaskWindow(opened) = response else {
        panic!("expected open window")
    };
    opened.require_replay(&open).unwrap();

    // Dispatch after the window has closed but before the execution lease ends.
    let reserve = TaskWindowIntent {
        operation_id: b"dispatch-reserve".to_vec(),
        action: reserve_action(
            &fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [2; 16],
            1,
        ),
        ..open.clone()
    };
    let digest = reserve.digest().unwrap();
    let pending = submit_task_window(&reserve);
    let (response, publication, source) =
        Box::pin(release_queued(ingress, pending, &clock, shift(start, 2)))
            .await
            .unwrap();
    publication.check(source.as_ref()).unwrap();
    let TypedResponse::TaskWindowRejected {
        operation_id,
        intent_sha256,
        reason,
        ..
    } = response
    else {
        panic!("queued reservation outlived its window");
    };
    assert_eq!(operation_id, reserve.operation_id);
    assert_eq!(intent_sha256, digest);
    assert_eq!(reason, TaskWindowRejection::Expired);
    // The ordinary Coordinator certificate is not the independent TaskWindow identity.
    assert_eq!(
        group
            .read_task_window(
                f.route.clone(),
                open.identity.clone(),
                f.certificate,
                deadline(),
                clock.clone(),
            )
            .await
            .err(),
        Some(ReadFailure::PermissionDenied)
    );
    let read_task_window = || {
        Box::pin(group.read_task_window(
            f.route.clone(),
            open.identity.clone(),
            f.task_window_certificate,
            deadline(),
            clock.clone(),
        ))
    };
    let (window, publication) = read_task_window().await.unwrap();
    publication.check(clock.as_ref()).unwrap();
    assert!(window.unwrap().0.slots.is_empty());

    // The anchor is still live when renewal starts. It must not be
    // resurrected by a command that leaves the queue after expiry.
    let renew = ExecutionOwnerIntent {
        operation_id: b"dispatch-renew".to_vec(),
        execution_id: String::new(),
        action: ExecutionAction::RenewOwned {
            lease_millis: 10_000,
        },
        ..acquire
    };
    let digest = renew.digest().unwrap();
    let pending = submit_execution_owner(&renew);
    let (response, publication, source) =
        Box::pin(release_queued(ingress, pending, &clock, shift(start, 4)))
            .await
            .unwrap();
    publication.check(source.as_ref()).unwrap();
    let TypedResponse::ExecutionOwner(renewed) = response else {
        panic!("expected renewal receipt")
    };
    renewed.require_replay(&renew).unwrap();
    assert!(
        matches!(&renewed.outcome, ExecutionOwnerOutcome::RenewedOwned { anchors } if anchors.is_empty())
    );
    let read_execution_ownership = || {
        Box::pin(group.read_execution_ownership(
            f.route.clone(),
            anchor.execution_id.clone(),
            f.certificate,
            deadline(),
            clock.clone(),
        ))
    };
    let (ownership, publication) = read_execution_ownership().await.unwrap();
    publication.check(clock.as_ref()).unwrap();
    assert_eq!(ownership.anchor.unwrap().anchor, anchor);

    // Resolve under a fresh read budget after the original signed deadline.
    *clock.0.lock().unwrap() = signed;
    let status = || ReadDeadline::start(signed, expires).unwrap();
    let resolve_execution_owner = || {
        Box::pin(group.resolve_execution_owner(
            f.route.clone(),
            renew,
            digest,
            f.certificate,
            status(),
            clock.clone(),
        ))
    };
    let (saved, publication, source) = resolve_execution_owner().await.unwrap();
    publication.check(source.as_ref()).unwrap();
    assert_eq!(saved, owner::ExecutionOperationStatus::Receipt(renewed));
    let resolve_task_window = || {
        Box::pin(group.resolve_task_window(
            f.route.clone(),
            open.clone(),
            open.digest().unwrap(),
            f.task_window_certificate,
            status(),
            clock,
        ))
    };
    let (saved, publication, source) = resolve_task_window().await.unwrap();
    publication.check(source.as_ref()).unwrap();
    assert_eq!(saved, TaskWindowOperationStatus::Receipt(opened));
}

async fn qualify_endpoint(
    node: &Node,
    f: &domain::QualifiedExecutionFixture,
    registry: &meta_protocol::command::MetaScopeRoute,
    member: &membership::CoordinatorMembershipCell,
    caller_limit: InstantValue,
) {
    let expiry = member.member.expires_at;
    let endpoint = |requester, target, cert, deadline, clock| {
        crate::replica::coordinator::membership::read_endpoint(
            node,
            registry.clone(),
            cert,
            requester,
            target,
            deadline,
            clock,
        )
    };
    let (live, published) = endpoint(
        f.coordinator.clone(),
        f.coordinator.identity.clone(),
        f.certificate,
        ReadDeadline::start(now().unwrap(), caller_limit).unwrap(),
        Arc::new(FixtureClock),
    )
    .await
    .unwrap();
    assert_eq!(live.target, member.member);
    assert_eq!(live.target_certificate, f.certificate);
    assert_eq!(
        live.target_enrollment_revision,
        member.enrollment.enrollment_revision
    );
    assert_eq!(live.requester, f.coordinator);
    assert_eq!(live.expires, caller_limit);
    published.check(&FixtureClock).unwrap();
    let mut stale_actor = f.coordinator.clone();
    stale_actor.token += 1;
    let mut stale_target = f.coordinator.identity.clone();
    stale_target.incarnation.push('x');
    let mut absent = f.coordinator.identity.clone();
    absent.coordinator_id.push('x');
    for (caller, target, cert) in [
        (stale_actor, f.coordinator.identity.clone(), f.certificate),
        (f.coordinator.clone(), stale_target, f.certificate),
        (f.coordinator.clone(), absent, f.certificate),
        (
            f.coordinator.clone(),
            f.coordinator.identity.clone(),
            [0x56; 32],
        ),
    ] {
        assert_eq!(
            endpoint(
                caller,
                target,
                cert,
                ReadDeadline::start(now().unwrap(), caller_limit).unwrap(),
                Arc::new(FixtureClock),
            )
            .await
            .unwrap_err(),
            ReadFailure::PermissionDenied
        );
    }
    require_final_lease(expiry, async |deadline, clock| {
        let (_, publication) = endpoint(
            f.coordinator.clone(),
            f.coordinator.identity.clone(),
            f.certificate,
            deadline,
            clock.clone(),
        )
        .await?;
        publication.check(clock.as_ref())
    })
    .await;
}
