//! Check the publication boundary on a recovered OpenRaft voter. The request
//! clock is independent of the node's recovery and election clock.
use super::super::{
    coordinator_catalog_read,
    snapshot_install_qualification::DenySnapshotAuthority,
    task_window_read::{self, TaskWindowOperationStatus},
};
use super::*;
use meta_protocol::{
    root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE,
    scope_recovery_release::scope_recovery_qualified_key,
    storage_model::PersistedLogId,
    task_window_model::{
        TaskWindowAction, TaskWindowIdentity, TaskWindowIntent, TaskWindowOwnerFence, TaskWindowSinkContract,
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
        Ok(if sample >= self.expire_on { self.expiry } else { self.start })
    }
}

async fn require_final_lease(
    expiry: InstantValue,
    read: impl std::ops::AsyncFn(ReadDeadline, Arc<dyn TrustedReadClock>) -> Result<(), ReadFailure>,
) {
    let start = shift(expiry, -2);
    let deadline = || ReadDeadline::start(start, shift(expiry, 3)).unwrap();
    let clock = |expire_on| Arc::new(PublicationClock { start, expiry, samples: AtomicUsize::new(0), expire_on });
    // Count the actual successful path so the test has no hard-coded number
    // of clock samples per ReadIndex. Only the final sample changes.
    let live = clock(usize::MAX);
    read(deadline(), live.clone()).await.unwrap();
    let last = live.samples.load(Ordering::SeqCst);
    assert!(last > 1);
    let expired = clock(last);
    assert_eq!(read(deadline(), expired.clone()).await, Err(ReadFailure::PermissionDenied));
    assert_eq!(expired.samples.load(Ordering::SeqCst), last);
    // An earlier caller limit must still win when the lease is live.
    let caller_limit = shift(expiry, -1);
    let overdue =
        Arc::new(PublicationClock { start, expiry: caller_limit, samples: AtomicUsize::new(0), expire_on: last });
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
    let (db, mut sm, permits) = make_physical(&root, &placement, provider.clone()).await;
    let (batch, entry, apply, snapshot, _) = fixture_limits();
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
        membership_log_id: PersistedLogId { term: 0, node_id: 1, index: 0 },
    };
    let ingress = make_node(
        placement,
        db.clone(),
        sm,
        permits,
        Arc::new(Mutex::new(BTreeMap::new())),
        Arc::new(AtomicBool::new(false)),
        FixturePeerAuthority { voters: Arc::new(BTreeMap::from([(1, local)])) },
        &entries,
        provider,
        Arc::new(DenySnapshotAuthority),
        Arc::new(FixtureClock),
    )
    .await;
    ingress.wait_for_recovery(Duration::from_secs(15)).await.unwrap();
    let node = ingress.qualification_raft();
    node.wait(Some(Duration::from_secs(10))).current_leader(1, "single voter elected").await.unwrap();

    let registry =
        f.root.active_scopes.iter().find(|r| r.scope_id == coordinator_model::COORDINATOR_REGISTRY_SCOPE).unwrap();
    let caller_limit = shift(now().unwrap(), 5);
    let policy = |limit| {
        let now = now().unwrap();
        coordinator_catalog_read::read_config_policy(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            ReadDeadline::start(now, limit).unwrap(),
            Arc::new(FixtureClock),
        )
    };
    let selected = policy(caller_limit).await.unwrap();
    assert_eq!(selected.route.scope_id, SECURITY_SOURCE_PUBLICATION_SCOPE);
    let member_key =
        coordinator_model::member_key(selected.generation, &f.coordinator.identity.coordinator_id).unwrap();
    let raw = db.read(Family::State, &member_key).unwrap().unwrap();
    let (_, member) = coordinator_model::CoordinatorMembershipCell::decode(&raw).unwrap();
    let expiry = member.member.expires_at;
    assert!(expiry > caller_limit);
    assert_eq!(selected.expires, caller_limit);
    let capture_deadline = || {
        let t = now().unwrap();
        ReadDeadline::start(t, shift(t, 5)).unwrap()
    };
    let memory = || Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap());
    let baseline = coordinator_catalog_read::capture_baseline(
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
    let invalidation = coordinator_catalog_read::capture_invalidation(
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
    require_final_lease(expiry, async |deadline, clock| {
        let value = coordinator_catalog_read::read_config_policy(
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
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let actor = coordinator_catalog_read::recheck_baseline(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            baseline.baseline.clone(),
            deadline,
            clock,
        )
        .await?;
        assert_eq!(actor.as_ref(), Some(&baseline.actor));
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let actor = coordinator_catalog_read::recheck_invalidation(
            &node,
            registry.clone(),
            f.coordinator.clone(),
            f.certificate,
            invalidation.progress.clone(),
            deadline,
            clock,
        )
        .await?;
        assert_eq!(actor.as_ref(), Some(&invalidation.actor));
        Ok(())
    })
    .await;
    let identity =
        TaskWindowIdentity { execution_id: "execution".into(), window_id: b"window".to_vec(), attempt_number: 1 };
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
        let snapshot =
            task_window_read::read(&node, f.route.clone(), identity.clone(), f.certificate, deadline, clock).await?;
        assert!(snapshot.is_none());
        Ok(())
    })
    .await;
    require_final_lease(expiry, async |deadline, clock| {
        let result = task_window_read::resolve(
            &node,
            f.route.clone(),
            intent.clone(),
            intent.digest().unwrap(),
            f.certificate,
            deadline,
            clock,
        )
        .await?;
        assert!(matches!(result, TaskWindowOperationStatus::KnownMissing { .. }));
        Ok(())
    })
    .await;

    // The catalog descriptor, physical route and Coordinator registration
    // remain intact. Only the selected source recovery proof is missing.
    let key = scope_recovery_qualified_key(selected.generation, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap();
    let proof = db.read(Family::State, &key).unwrap().unwrap();
    let mut writes = AtomicBatch::new(batch);
    writes.compare(Family::State, &key, Some(&proof)).unwrap();
    writes.delete(Family::State, &key).unwrap();
    assert_eq!(db.commit(writes).unwrap(), CommitOutcome::Applied);
    assert!(matches!(policy(shift(now().unwrap(), 5)).await, Err(ReadFailure::Unavailable)));
    assert!(db.check_healthy().is_err());
    ingress.shutdown().await.unwrap();
}
