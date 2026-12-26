//! Actual sole RaftReplica and GroupDb watch integration qualification.
//! No actor/transport or actual quorum ReadIndex is claimed by these tests;
//! the existing real ReadIndex suite separately qualifies that barrier.
use super::*;
use crate::codec::log_from_library;
use crate::replica::{
    read::deadline::ReadDeadline,
    worker::view::{WorkerListLimits, WorkerReadError, WorkerReadSession},
};
use meta_protocol::watch::{self, WatchEvent, WatchWatermark};

fn watermark(f: &Fixture, db: &GroupDb) -> WatchWatermark {
    WatchWatermark::decode(
        &db.read(
            Family::State,
            &watch::watermark_key(Fixture::generation(db), &f.route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap()
}
fn actual_read<'a, 'db>(
    f: &Fixture,
    view: &'a meta_storage::ReadView<'db>,
    index: u64,
    now: InstantValue,
) -> WorkerReadSession<'a, 'db> {
    let mut clock = || Ok(now);
    WorkerReadSession::open_after_shared_read_index(
        view,
        &f.route,
        f.activation,
        log_from_library(&f.log_id(index)),
        now,
        ReadDeadline::start(now, t(1000)).unwrap(),
        &mut clock,
    )
    .unwrap()
}
#[tokio::test]
async fn actual_watch_complete_list_dense_pages_and_compaction_resync() {
    let mut f = Fixture::new(16);
    let a = worker("watch-a", 1);
    let b = worker("watch-b", 2);
    let c = worker("watch-c", 3);
    let (db, mut sm) = f.create(&[a.clone(), b.clone(), c], 3).await;
    let original = f.initial(a.clone(), 1, 10);
    f.apply(&mut sm, 1, TypedCommand::Worker(original.clone()))
        .await;
    f.apply(&mut sm, 2, TypedCommand::Worker(original)).await;
    f.apply(
        &mut sm,
        3,
        TypedCommand::Worker(f.initial(b.clone(), 2, 11)),
    )
    .await;
    let old = watermark(&f, &db);
    assert_eq!(old.count().unwrap(), 2);
    assert_eq!(old.newest.unwrap().log.index, f.offset + 3);
    let now = t(15);
    let mut clock = || Ok(now);
    let view = db.read_view().unwrap();
    let read = actual_read(&f, &view, 3, now);
    let mut list = read
        .list(
            WorkerListLimits {
                max_members: 1,
                max_response_bytes: 1 << 20,
                scan_bytes: 8 << 20,
            },
            &mut clock,
        )
        .unwrap();
    assert!(matches!(
        list.completed_watch_cursor(&mut clock),
        Err(WorkerReadError::ResyncRequired)
    ));
    assert!(list.next_page(&mut clock).unwrap().has_more);
    assert!(matches!(
        list.completed_watch_cursor(&mut clock),
        Err(WorkerReadError::ResyncRequired)
    ));
    assert!(!list.next_page(&mut clock).unwrap().has_more);
    let cursor = list.completed_watch_cursor(&mut clock).unwrap();
    assert_eq!(cursor.after, old.newest);
    drop(list);
    drop(read);
    drop(view);
    let af = f.member(&db, &a).fence;
    let bf = f.member(&db, &b).fence;
    f.apply(
        &mut sm,
        4,
        TypedCommand::Worker(f.command(
            a.clone(),
            3,
            12,
            WorkerAction::BeginDrain {
                expected: af.clone(),
            },
        )),
    )
    .await;
    f.apply(
        &mut sm,
        5,
        TypedCommand::Worker(f.renew(b.clone(), 4, 13, bf)),
    )
    .await;
    f.apply(
        &mut sm,
        6,
        TypedCommand::Worker(f.command(
            a.clone(),
            5,
            14,
            WorkerAction::Unregister { expected: af },
        )),
    )
    .await;
    let w = watermark(&f, &db);
    assert_eq!(w.count().unwrap(), 3);
    assert_eq!(w.compacted.unwrap().sequence, 2);
    let view = db.read_view().unwrap();
    let read = actual_read(&f, &view, 6, now);
    let first = read.watch_page(&cursor, 1, 1 << 20, &mut clock).unwrap();
    assert!(first.has_more);
    assert_eq!(first.events[0].position.sequence, 3);
    assert_eq!(first.next.applied.index, f.offset + 4);
    let second = read
        .watch_page(&first.next, 1, 1 << 20, &mut clock)
        .unwrap();
    assert!(second.has_more);
    assert_eq!(second.next.applied.index, f.offset + 5);
    let last = read
        .watch_page(&second.next, 1, 1 << 20, &mut clock)
        .unwrap();
    assert!(!last.has_more);
    assert_eq!(last.next.after, w.newest);
    assert_eq!(last.next.applied.index, f.offset + 6);
    let idle = read.watch_page(&last.next, 1, 1 << 20, &mut clock).unwrap();
    assert!(idle.events.is_empty() && !idle.has_more);
    drop(read);
    drop(view);
    f.apply(
        &mut sm,
        7,
        TypedCommand::Worker(f.initial(worker("watch-c", 3), 6, 15)),
    )
    .await;
    let view = db.read_view().unwrap();
    let read = actual_read(&f, &view, 7, t(16));
    let mut later = || Ok(t(16));
    assert!(matches!(
        read.watch_page(&cursor, 1, 1 << 20, &mut later),
        Err(WorkerReadError::ResyncRequired)
    ));
    let resumed = read.watch_page(&last.next, 1, 1 << 20, &mut later).unwrap();
    assert_eq!(resumed.next.applied.index, f.offset + 7);
    assert!(!resumed.has_more);
    drop(read);
    drop(view);
    let selected = f.select_current_worker_floor(&db, &mut sm).await;
    let records = sm.qualification_records().await.unwrap();
    let selected_manifest = db
        .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
        .unwrap();
    drop(sm);
    drop(db);
    let (db, mut sm) = f.reopen().await;
    assert_eq!(sm.qualification_records().await.unwrap(), records);
    assert_eq!(
        db.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
            .unwrap(),
        selected_manifest
    );
    assert_eq!(watermark(&f, &db).newest.unwrap().log.index, f.offset + 7);
    let selector = db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap();
    let oldest = watch::event_key(1, &f.route.scope_id, 4).unwrap();
    let mut missing = records.clone();
    missing.retain(|(family, key, _)| {
        *family != SnapshotFamily::Auxiliary || key.as_slice() != &oldest[9..]
    });
    assert_eq!(missing.len() + 1, records.len());
    let membership = sm.applied_state().await.unwrap().1;
    let bad = sm
        .fixture_snapshot(
            Some(Fixture::absolute_log_id(selected.index + 1)),
            membership,
            missing,
        )
        .await
        .expect("canonical individual retained events remain sealable");
    let failure = sm
        .install_snapshot(&bad.meta, bad.snapshot)
        .await
        .expect_err("missing retained event cannot select");
    assert!(
        failure
            .to_string()
            .contains("watch retained events are not dense"),
        "unexpected missing retained event failure: {failure}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.applied_state().await.unwrap().0, Some(selected));
    drop(sm);
    drop(db);
}
#[tokio::test]
async fn actual_watch_replay_and_receipt_full_only_advance_applied_progress() {
    let mut f = Fixture::new(1);
    let id = worker("watch-full", 1);
    let (db, mut sm) = f.create(&[id.clone()], 2).await;
    let original = f.initial(id.clone(), 1, 10);
    f.apply(&mut sm, 1, TypedCommand::Worker(original.clone()))
        .await;
    let selected = watermark(&f, &db);
    let member = f.member(&db, &id);
    let view = db.read_view().unwrap();
    let now = t(15);
    let mut clock = || Ok(now);
    let read = actual_read(&f, &view, 1, now);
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
    assert!(!list.next_page(&mut clock).unwrap().has_more);
    let cursor = list.completed_watch_cursor(&mut clock).unwrap();
    drop(list);
    drop(read);
    drop(view);
    let renew = f.renew(id.clone(), 2, 11, member.fence.clone());
    assert!(matches!(
        f.apply_and_response(&mut sm, 2, TypedCommand::Worker(renew))
            .await,
        TypedResponse::Worker(WorkerReceipt {
            outcome: WorkerOutcome::NotAdmitted,
            ..
        })
    ));
    f.apply(&mut sm, 3, TypedCommand::Worker(original)).await;
    assert_eq!(watermark(&f, &db), selected);
    assert_eq!(f.member(&db, &id), member);
    let view = db.read_view().unwrap();
    let read = actual_read(&f, &view, 3, now);
    let page = read.watch_page(&cursor, 2, 1 << 20, &mut clock).unwrap();
    assert!(page.events.is_empty() && !page.has_more);
    assert_eq!(page.next.after, cursor.after);
    assert_eq!(page.next.applied.index, f.offset + 3);
    drop(read);
    drop(view);
    let value = WatchEvent::decode(
        &db.read(
            Family::Auxiliary,
            &watch::event_key(Fixture::generation(&db), &f.route.scope_id, 1).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    assert_eq!(Some(value.position), selected.newest);
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_root_revocation_fences_worker_transport_without_retiring_lease() {
    use crate::replica::worker::view::WorkerPoint;
    use meta_protocol::{
        root::actor::{RootActorChange, RootActorCommand, RootActorIntent},
        root::directory::{self, RootActorEnrollment, ROOT_DIRECTORY_SCOPE},
        watch::WatchChange,
    };
    use sha2::{Digest, Sha256};
    let mut f = Fixture::new(16);
    let id = worker("revoked-worker", 1);
    let next = worker("revoked-worker", 2);
    f.qualified_pools
        .insert(id.incarnation_id.clone(), "gpu".into());
    f.qualified_pools
        .insert(next.incarnation_id.clone(), "cpu".into());
    let (db, mut sm) = f.create(&[id.clone(), next.clone()], 8).await;
    f.apply(
        &mut sm,
        1,
        TypedCommand::Worker(f.initial(id.clone(), 1, 10)),
    )
    .await;
    let m = f.member(&db, &id);
    let first = f.worker_receipt(&db, 1);
    let WorkerOutcome::Member {
        registration_revision,
        registration_record_sha256,
        ..
    } = first.outcome.clone()
    else {
        panic!("missing original membership receipt")
    };
    let ready = f.command(
        id.clone(),
        2,
        11,
        WorkerAction::MarkReady {
            expected: m.fence,
            registration_revision,
            registration_record_sha256,
        },
    );
    f.apply(&mut sm, 2, TypedCommand::Worker(ready)).await;
    let original = f.member(&db, &id);
    assert_eq!(original.lifecycle, WorkerLifecycle::Ready);
    assert_eq!(original.qualified_worker_pool_id.as_deref(), Some("gpu"));
    let raw = f.raw_member(&db, &id);
    let ready_receipt = f.worker_receipt(&db, 2);
    let before = watermark(&f, &db);
    let g = Fixture::generation(&db);
    let proof = &f.authorities[&id.incarnation_id];
    let actor_key = directory::actor_enrollment_key(g, proof.certificate_sha256).unwrap();
    let old_actor = db.read(Family::State, &actor_key).unwrap().unwrap();
    assert!(RootActorEnrollment::decode(&old_actor).unwrap().1.active);
    // A checksum-valid replacement of the admin-qualified pool with identical size
    // cannot close against the same originally registered static/member digest.
    let original_records = sm.qualification_records().await.unwrap();
    let mut wrong_pool = original_records.clone();
    let mut changed = 0;
    for (family, key, value) in &mut wrong_pool {
        if *family == SnapshotFamily::State && key.as_slice() == &actor_key[9..] {
            let (revision, mut actor) = RootActorEnrollment::decode(value).unwrap();
            actor.qualified_worker_pool_id = Some("cpu".into());
            *value = actor.encode(revision).unwrap();
            assert_eq!(value.len(), old_actor.len());
            changed += 1;
        }
    }
    assert_eq!(changed, 1);
    let membership = sm.applied_state().await.unwrap().1;
    let selector = db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap();
    let valid = sm
        .fixture_snapshot(Some(f.log_id(3)), membership.clone(), original_records)
        .await
        .unwrap();
    drop(valid);
    let bad = sm
        .fixture_snapshot(Some(f.log_id(3)), membership, wrong_pool)
        .await
        .unwrap();
    let error = sm
        .install_snapshot(&bad.meta, bad.snapshot)
        .await
        .expect_err("substituted pool must not close against immutable registration");
    assert!(
        error
            .to_string()
            .contains("snapshot worker immutable pool/root process mismatch"),
        "wrong pool failure: {error}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.applied_state().await.unwrap().0, Some(f.log_id(2)));
    let mut wrong_receipt = sm.qualification_records().await.unwrap();
    let receipt_key = state::receipt_key(g, &f.route.scope_id, &[1]).unwrap();
    let mut changed = 0;
    for (family, key, value) in &mut wrong_receipt {
        if *family == SnapshotFamily::Auxiliary && key.as_slice() == &receipt_key[9..] {
            let mut receipt = WorkerReceipt::decode(value, 32768).unwrap();
            let WorkerOutcome::Member {
                qualified_worker_pool_id,
                ..
            } = &mut receipt.outcome
            else {
                panic!("exact original pool-bearing receipt required")
            };
            *qualified_worker_pool_id = Some("cpu".into());
            let encoded = receipt.encode(32768).unwrap();
            assert_eq!(encoded.len(), value.len());
            *value = encoded;
            changed += 1;
        }
    }
    assert_eq!(changed, 1);
    let membership = sm.applied_state().await.unwrap().1;
    let bad = sm
        .fixture_snapshot(Some(f.log_id(3)), membership, wrong_receipt)
        .await
        .unwrap();
    let error = sm
        .install_snapshot(&bad.meta, bad.snapshot)
        .await
        .expect_err("substituted hot receipt pool must fail immutable root closure");
    assert!(
        error
            .to_string()
            .contains("snapshot Worker receipt differs from immutable root-qualified pool"),
        "wrong receipt pool failure: {error}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.applied_state().await.unwrap().0, Some(f.log_id(2)));
    let (_, root_route, activation) = state::decode_route(
        &db.read(
            Family::State,
            &state::route_key(g, ROOT_DIRECTORY_SCOPE).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    let intent = RootActorIntent {
        operation_id: b"revoke-worker-original".to_vec(),
        administrator_certificate: [7; 32],
        administrator_revision: 1,
        absolute_deadline: t(1000),
        change: RootActorChange::Revoke {
            certificate: proof.certificate_sha256,
            expected_revision: proof.enrollment_revision,
        },
    };
    let revoke = RootActorCommand {
        route: root_route,
        activation_version: activation,
        observed_at: t(12),
        intent_sha256: intent.digest().unwrap(),
        intent,
        archive_evidence: Some(selected_archive(&db, ROOT_DIRECTORY_SCOPE)),
    };
    let response = f
        .apply_and_response(&mut sm, 3, TypedCommand::RootActor(revoke.clone()))
        .await;
    assert!(matches!(response, TypedResponse::RootActor(_)));
    let actor_raw = db.read(Family::State, &actor_key).unwrap().unwrap();
    assert_ne!(actor_raw, old_actor);
    assert!(!RootActorEnrollment::decode(&actor_raw).unwrap().1.active);
    let after = watermark(&f, &db);
    assert_eq!(after.count().unwrap(), before.count().unwrap() + 1);
    let pos = after.newest.unwrap();
    assert_eq!(pos.log, log_from_library(&f.log_id(3)));
    let event_key = watch::event_key(g, &f.route.scope_id, pos.sequence).unwrap();
    let event =
        WatchEvent::decode(&db.read(Family::Auxiliary, &event_key).unwrap().unwrap()).unwrap();
    assert_eq!(event.position, pos);
    assert_eq!(
        event.change,
        WatchChange::WorkerTransportFenced {
            lease: WorkerLeaseRecord::decode(&raw.1).unwrap(),
            certificate_sha256: proof.certificate_sha256,
            revoked_actor_sha256: Sha256::digest(&actor_raw).into()
        }
    );
    assert_eq!(f.raw_member(&db, &id), raw);
    assert_eq!(f.member(&db, &id), original);
    assert_eq!(f.worker_receipt(&db, 1), first);
    assert_eq!(f.worker_receipt(&db, 2), ready_receipt);
    let tombstone = worker::retired_identity_key(g, &f.route.scope_id, &id).unwrap();
    assert!(db.read(Family::Auxiliary, &tombstone).unwrap().is_none());
    let view = db.read_view().unwrap();
    let read = actual_read(&f, &view, 3, t(13));
    let mut clock = || Ok(t(13));
    let WorkerPoint::Member(observed) = read
        .point(&id.worker_id, Some(&original.fence), &mut clock)
        .unwrap()
    else {
        panic!("revoked member must remain known")
    };
    assert_eq!(observed.member, original);
    assert!(observed.transport_fenced);
    assert!(!observed.ready_at_revision);
    drop(read);
    drop(view);
    assert_eq!(
        f.apply_and_response(&mut sm, 4, TypedCommand::RootActor(revoke))
            .await,
        response
    );
    assert_eq!(watermark(&f, &db), after);
    assert_eq!(f.raw_member(&db, &id), raw);
    let records = sm.qualification_records().await.unwrap();
    let selector = db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap();
    let mut omitted = records.clone();
    omitted.retain(|(family, key, _)| {
        *family != SnapshotFamily::Auxiliary || key.as_slice() != &event_key[9..]
    });
    assert_eq!(omitted.len() + 1, records.len());
    let watermark_key = watch::watermark_key(g, &f.route.scope_id).unwrap();
    let mut replaced = 0;
    for (family, key, value) in &mut omitted {
        if *family == SnapshotFamily::State && key.as_slice() == &watermark_key[9..] {
            *value = before.encode().unwrap();
            replaced += 1;
        }
    }
    assert_eq!(replaced, 1);
    let membership = sm.applied_state().await.unwrap().1;
    let valid = sm
        .fixture_snapshot(Some(f.log_id(5)), membership.clone(), records)
        .await
        .expect("exact unmodified selected rows seal at same candidate cut");
    drop(valid);
    let bad = sm
        .fixture_snapshot(Some(f.log_id(5)), membership, omitted)
        .await
        .expect("individual canonical records and recomputed watermark must seal");
    let failure = sm
        .install_snapshot(&bad.meta, bad.snapshot)
        .await
        .expect_err("snapshot cannot omit a retained current transport fence");
    assert!(
        failure
            .to_string()
            .contains("worker transport fence/current lease watch closure invalid"),
        "unexpected transport-fence omission failure: {failure}"
    );
    assert_eq!(
        db.read(Family::HardState, ACTIVE_GENERATION_KEY).unwrap(),
        selector
    );
    assert_eq!(sm.applied_state().await.unwrap().0, Some(f.log_id(4)));
    let old = f.renew(id.clone(), 3, 13, original.fence.clone());
    assert!(matches!(
        f.apply_and_response(&mut sm, 5, TypedCommand::Worker(old))
            .await,
        TypedResponse::Worker(WorkerReceipt {
            outcome: WorkerOutcome::Rejected(worker::WorkerRejection::Fenced),
            ..
        })
    ));
    assert_eq!(watermark(&f, &db), after);
    assert_eq!(f.raw_member(&db, &id), raw);
    let replace = f.command(
        next.clone(),
        4,
        14,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(original.fence.clone()),
            registration: registration(next.clone()),
            lease_millis: 20000,
        },
    );
    f.apply(&mut sm, 6, TypedCommand::Worker(replace)).await;
    let current = f.member(&db, &next);
    assert_eq!(current.fence.identity, next);
    assert_eq!(current.lifecycle, WorkerLifecycle::Registered);
    assert_eq!(current.qualified_worker_pool_id.as_deref(), Some("cpu"));
    let view = db.read_view().unwrap();
    let read = actual_read(&f, &view, 6, t(15));
    let mut clock = || Ok(t(15));
    let WorkerPoint::Member(observed) = read
        .point(&next.worker_id, Some(&current.fence), &mut clock)
        .unwrap()
    else {
        panic!("replacement must be known")
    };
    assert_eq!(observed.member, current);
    assert!(!observed.transport_fenced);
    assert!(!observed.ready_at_revision);
    assert!(matches!(
        read.point(&id.worker_id, Some(&original.fence), &mut clock)
            .unwrap(),
        WorkerPoint::Fenced { .. }
    ));
    drop(read);
    drop(view);
    drop(sm);
    drop(db);
}
