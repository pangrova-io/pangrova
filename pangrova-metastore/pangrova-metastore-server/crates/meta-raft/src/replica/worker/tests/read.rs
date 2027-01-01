use super::*;
/// Actual post-barrier pinned state-read helper qualification only. The full
/// real ReadIndex leader/quorum barrier is tested in the original S12 suite;
/// these known committed log identities deliberately do not fake consensus.
#[tokio::test]
async fn actual_worker_fixed_revision_list_does_not_mix_later_registry_write() {
    use crate::codec::log_from_library;
    use crate::replica::{
        read::deadline::ReadDeadline,
        worker::view::{WorkerListLimits, WorkerPoint, WorkerReadError, WorkerReadSession},
    };
    let mut f = Fixture::new(16);
    let a = worker("worker-a", 1);
    let b = worker("worker-b", 2);
    let c = worker("worker-c", 3);
    let (db, mut sm) = f.create(&[a.clone(), b.clone(), c.clone()], 8).await;
    f.apply(
        &mut sm,
        1,
        TypedCommand::Worker(f.initial(a.clone(), 1, 10)),
    )
    .await;
    f.apply(
        &mut sm,
        2,
        TypedCommand::Worker(f.initial(b.clone(), 2, 11)),
    )
    .await;
    let am = f.member(&db, &a);
    let receipt = f.worker_receipt(&db, 1);
    let WorkerOutcome::Member {
        registration_revision,
        registration_record_sha256,
        ..
    } = receipt.outcome
    else {
        panic!("worker receipt absent")
    };
    let ready = f.command(
        a.clone(),
        3,
        12,
        WorkerAction::MarkReady {
            expected: am.fence.clone(),
            registration_revision,
            registration_record_sha256,
        },
    );
    f.apply(&mut sm, 3, TypedCommand::Worker(ready)).await;
    let old_view = db.read_view().unwrap();
    let now = t(15);
    let absolute = InstantValue {
        epoch_second: 20,
        nano: 123,
    };
    let deadline = ReadDeadline::start(now, absolute).unwrap();
    let min = log_from_library(&f.log_id(3));
    let mut clock = || Ok(now);
    let read = WorkerReadSession::open_after_shared_read_index(
        &old_view,
        &f.route,
        f.activation,
        min,
        now,
        deadline,
        &mut clock,
    )
    .unwrap();
    assert_eq!(read.revision().applied, min);
    assert!(matches!(
        read.point("unknown-worker", None, &mut clock).unwrap(),
        WorkerPoint::KnownAbsent
    ));
    assert!(
        matches!(read.point(&a.worker_id,Some(&am.fence),&mut clock).unwrap(),WorkerPoint::Member(ref observation) if observation.ready_at_revision)
    );
    let mut wrong = am.fence.clone();
    wrong.token += 1;
    assert!(
        matches!(read.point(&a.worker_id,Some(&wrong),&mut clock).unwrap(),WorkerPoint::Fenced{expected} if expected==wrong)
    );
    let mut cursor = read
        .list(
            WorkerListLimits {
                max_members: 1,
                max_response_bytes: 1 << 20,
                scan_bytes: 8 << 20,
            },
            &mut clock,
        )
        .unwrap();
    assert_eq!(cursor.directory_reads(), 0);
    let first = cursor.next_page(&mut clock).unwrap();
    assert_eq!(first.members.len(), 1);
    assert!(first.has_more);
    assert_eq!(cursor.directory_reads(), 2);
    f.apply(
        &mut sm,
        4,
        TypedCommand::Worker(f.initial(c.clone(), 4, 14)),
    )
    .await;
    let second = cursor.next_page(&mut clock).unwrap();
    assert_eq!(second.members.len(), 1);
    assert!(!second.has_more);
    assert_eq!(cursor.directory_reads(), 2);
    assert_eq!(first.revision, second.revision);
    let distinct = first.members[0].member.fence.identity.worker_id.clone();
    assert_ne!(distinct, second.members[0].member.fence.identity.worker_id);
    assert!(matches!(
        read.point(&c.worker_id, None, &mut clock).unwrap(),
        WorkerPoint::KnownAbsent
    ));
    let new_view = db.read_view().unwrap();
    let min_new = log_from_library(&f.log_id(4));
    let current = WorkerReadSession::open_after_shared_read_index(
        &new_view,
        &f.route,
        f.activation,
        min_new,
        now,
        deadline,
        &mut clock,
    )
    .unwrap();
    assert!(
        matches!(current.point(&c.worker_id,None,&mut clock).unwrap(),WorkerPoint::Member(ref v) if !v.ready_at_revision)
    );
    let mut all = current
        .list(
            WorkerListLimits {
                max_members: 128,
                max_response_bytes: 1 << 20,
                scan_bytes: 8 << 20,
            },
            &mut clock,
        )
        .unwrap();
    let page = all.next_page(&mut clock).unwrap();
    assert_eq!(page.members.len(), 3);
    assert!(!page.has_more);
    assert_eq!(all.directory_reads(), 2);
    assert!(matches!(
        current.list(
            WorkerListLimits {
                max_members: 1,
                max_response_bytes: 9 << 20,
                scan_bytes: 8 << 20
            },
            &mut clock
        ),
        Err(WorkerReadError::Capacity)
    ));
    let mut tiny = current
        .list(
            WorkerListLimits {
                max_members: 1,
                max_response_bytes: 1,
                scan_bytes: 8 << 20,
            },
            &mut clock,
        )
        .unwrap();
    assert!(matches!(
        tiny.next_page(&mut clock),
        Err(WorkerReadError::Capacity)
    ));
    assert!(matches!(
        tiny.next_page(&mut clock),
        Err(WorkerReadError::ResyncRequired)
    ));
    let mut bad_route = f.route.clone();
    bad_route.owner_epoch += 1;
    assert!(matches!(
        WorkerReadSession::open_after_shared_read_index(
            &new_view, &bad_route, 1, min_new, now, deadline, &mut clock
        ),
        Err(WorkerReadError::StaleRoute)
    ));
    let wrong_producer = meta_protocol::storage::PersistedLogId {
        term: 2,
        node_id: 1,
        index: f.offset + 4,
    };
    assert!(matches!(
        WorkerReadSession::open_after_shared_read_index(
            &new_view,
            &f.route,
            f.activation,
            wrong_producer,
            now,
            deadline,
            &mut clock
        ),
        Err(WorkerReadError::NotApplied)
    ));
    // Actual shared deadline final check denies result even though state read
    // was successful and started before the caller's absolute deadline.
    let mut samples = vec![now, absolute].into_iter();
    let mut late = || Ok(samples.next().unwrap());
    assert!(matches!(
        current.point(&a.worker_id, None, &mut late),
        Err(WorkerReadError::Expired)
    ));
    drop(tiny);
    drop(all);
    drop(current);
    drop(new_view);
    drop(cursor);
    drop(read);
    drop(old_view);
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_worker_point_and_list_never_translate_missing_lease_into_absence() {
    use crate::codec::log_from_library;
    use crate::replica::{
        read::deadline::ReadDeadline,
        worker::view::{WorkerListLimits, WorkerReadError, WorkerReadSession},
    };
    use meta_storage::AtomicBatch;
    let mut f = Fixture::new(8);
    let id = worker("worker-pair", 1);
    let (db, mut sm) = f.create(&[id.clone()], 8).await;
    f.apply(
        &mut sm,
        1,
        TypedCommand::Worker(f.initial(id.clone(), 1, 10)),
    )
    .await;
    // Exact test-only corruption after original valid state-machine commit.
    let key = worker::lease_key(Fixture::generation(&db), &f.route.scope_id, &id).unwrap();
    let mut damage = AtomicBatch::new(f.batch);
    damage.delete(Family::State, &key).unwrap();
    db.commit(damage).unwrap();
    let view = db.read_view().unwrap();
    let now = t(15);
    let deadline = ReadDeadline::start(now, t(20)).unwrap();
    let mut clock = || Ok(now);
    let read = WorkerReadSession::open_after_shared_read_index(
        &view,
        &f.route,
        f.activation,
        log_from_library(&f.log_id(1)),
        now,
        deadline,
        &mut clock,
    )
    .unwrap();
    assert!(matches!(
        read.point(&id.worker_id, None, &mut clock),
        Err(WorkerReadError::Corrupt(_))
    ));
    let mut page = read
        .list(
            WorkerListLimits {
                max_members: 2,
                max_response_bytes: 1 << 20,
                scan_bytes: 8 << 20,
            },
            &mut clock,
        )
        .unwrap();
    assert!(matches!(
        page.next_page(&mut clock),
        Err(WorkerReadError::Corrupt(_))
    ));
    assert_eq!(page.directory_reads(), 0);
    assert!(matches!(
        page.next_page(&mut clock),
        Err(WorkerReadError::ResyncRequired)
    ));
    drop(page);
    drop(read);
    drop(view);
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_worker_future_registration_is_never_ready_in_a_pinned_read() {
    use crate::codec::log_from_library;
    use crate::replica::{
        read::deadline::ReadDeadline,
        worker::view::{WorkerListLimits, WorkerReadError, WorkerReadSession},
    };
    use meta_storage::AtomicBatch;
    let mut f = Fixture::new(8);
    let id = worker("worker-future", 1);
    let (db, mut sm) = f.create(&[id.clone()], 8).await;
    f.apply(
        &mut sm,
        1,
        TypedCommand::Worker(f.initial(id.clone(), 1, 10)),
    )
    .await;
    let mut m = f.member(&db, &id);
    // Test-only canonical future time pair in current storage. Actual snapshot
    // closure separately rejects this before install; this directly validates
    // the read boundary even in face of an inconsistent current observation.
    m.registered_at = t(16);
    m.lifecycle = WorkerLifecycle::Ready;
    let (r, l) = m.split_records().unwrap();
    let g = Fixture::generation(&db);
    let s = &f.route.scope_id;
    let mut b = AtomicBatch::new(f.batch);
    b.put(
        Family::State,
        &worker::registration_key(g, s, &id).unwrap(),
        &r.encode().unwrap(),
    )
    .unwrap();
    b.put(
        Family::State,
        &worker::lease_key(g, s, &id).unwrap(),
        &l.encode().unwrap(),
    )
    .unwrap();
    db.commit(b).unwrap();
    let view = db.read_view().unwrap();
    let now = t(15);
    let deadline = ReadDeadline::start(now, t(20)).unwrap();
    let mut clock = || Ok(now);
    let read = WorkerReadSession::open_after_shared_read_index(
        &view,
        &f.route,
        f.activation,
        log_from_library(&f.log_id(1)),
        now,
        deadline,
        &mut clock,
    )
    .unwrap();
    assert!(matches!(
        read.point(&id.worker_id, None, &mut clock),
        Err(WorkerReadError::Unavailable(_))
    ));
    let mut list = read
        .list(
            WorkerListLimits {
                max_members: 2,
                max_response_bytes: 1 << 20,
                scan_bytes: 8 << 20,
            },
            &mut clock,
        )
        .unwrap();
    assert!(matches!(
        list.next_page(&mut clock),
        Err(WorkerReadError::Unavailable(_))
    ));
    assert!(matches!(
        list.next_page(&mut clock),
        Err(WorkerReadError::ResyncRequired)
    ));
    drop(list);
    drop(read);
    drop(view);
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_worker_list_checks_each_process_and_reloads_directory_on_new_pin() {
    use crate::codec::log_from_library;
    use crate::replica::{
        read::deadline::ReadDeadline,
        worker::view::{WorkerListLimits, WorkerReadError, WorkerReadSession},
    };
    use meta_protocol::root::directory::{self, RootActorProcess};
    use meta_storage::AtomicBatch;

    let mut f = Fixture::new(8);
    let first = worker("worker-a", 1);
    let second = worker("worker-b", 2);
    let (db, mut sm) = f.create(&[first.clone(), second.clone()], 8).await;
    f.apply(
        &mut sm,
        1,
        TypedCommand::Worker(f.initial(first.clone(), 1, 10)),
    )
    .await;
    f.apply(
        &mut sm,
        2,
        TypedCommand::Worker(f.initial(second.clone(), 2, 11)),
    )
    .await;
    let generation = Fixture::generation(&db);
    let applied = log_from_library(&f.log_id(2));
    let now = t(15);
    let deadline = ReadDeadline::start(now, t(20)).unwrap();
    let mut clock = || Ok(now);
    let limits = WorkerListLimits {
        max_members: 1,
        max_response_bytes: 1 << 20,
        scan_bytes: 8 << 20,
    };

    let route = f.route.clone();
    let activation = f.activation;
    sm.current_read_core()
        .run(move |inner| {
            use crate::replica::read::{exact_scope, ReadFailure};

            let view = inner.db.read_view().unwrap();
            let selected = inner.selected(&view)?;
            let check = |expected: &MetaScopeRoute, observed| {
                exact_scope(
                    inner,
                    &view,
                    &selected,
                    &inner.placement.cluster_incarnation,
                    &inner.placement.group_id,
                    applied,
                    observed,
                    expected,
                )
            };
            assert_eq!(check(&route, now)?, Ok(activation));
            let mut stale = route.clone();
            stale.owner_epoch += 1;
            assert_eq!(check(&stale, now)?, Err(ReadFailure::StaleRoute));
            assert_eq!(check(&route, t(9))?, Err(ReadFailure::Unavailable));
            Ok(())
        })
        .await
        .unwrap();

    // Damage only the second worker after the original commits. A successful
    // first page must not stand in for its missing permanent process identity.
    let key = RootActorProcess::worker_identity_key(generation, &second).unwrap();
    let mut damage = AtomicBatch::new(f.batch);
    damage.delete(Family::State, &key).unwrap();
    db.commit(damage).unwrap();
    let view = db.read_view().unwrap();
    let session = WorkerReadSession::open_after_shared_read_index(
        &view,
        &f.route,
        f.activation,
        applied,
        now,
        deadline,
        &mut clock,
    )
    .unwrap();
    let mut list = session.list(limits, &mut clock).unwrap();
    let page = list.next_page(&mut clock).unwrap();
    assert_eq!(page.members[0].member.fence.identity, first);
    assert!(page.has_more);
    assert_eq!(list.directory_reads(), 2);
    assert!(matches!(
        list.next_page(&mut clock),
        Err(WorkerReadError::Corrupt(_))
    ));
    assert_eq!(list.directory_reads(), 2);
    assert!(matches!(
        list.next_page(&mut clock),
        Err(WorkerReadError::ResyncRequired)
    ));
    drop(list);
    drop(session);
    drop(view);

    // The physical binding still exists. A missing directory scope on a
    // later pin must be observed before looking up either worker's actor.
    let key = directory::scope_key(generation, &f.route.scope_id).unwrap();
    let mut damage = AtomicBatch::new(f.batch);
    damage.delete(Family::State, &key).unwrap();
    db.commit(damage).unwrap();
    let view = db.read_view().unwrap();
    let session = WorkerReadSession::open_after_shared_read_index(
        &view,
        &f.route,
        f.activation,
        applied,
        now,
        deadline,
        &mut clock,
    )
    .unwrap();
    let mut list = session.list(limits, &mut clock).unwrap();
    assert!(matches!(
        list.next_page(&mut clock),
        Err(WorkerReadError::StaleRoute)
    ));
    assert_eq!(list.directory_reads(), 2);
}
