// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::paimon::PaimonWriterCohort;

#[test]
fn all_original_paimon_writer_slots_precede_any_worker_authority() {
    let (directory, db, limits) = source_test_db("paimon-writer-cohort");
    let task = intent();
    let mut anchor = execution_anchor(InstantValue {
        epoch_second: 100,
        nano: 0,
    });
    anchor.query_tenant = Some("tenant".into());
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: task.original_control_epoch,
    };
    let worker = participant(&task, &worker()).unwrap();
    let (mut root, mut first) = dispatched(&anchor, &route, &task, worker);
    root.identity.window_id = b"paimon-insert-cohort/v2".to_vec();
    root.quota.slot_count = 2;
    root.quota.reserved_credits = 2;
    root.roster.expected_slots = 2;
    root.slots_reserved = 2;
    root.credits_used = 2;
    first.identity = root.identity.clone();
    first.sink = TaskWindowSinkContract::ExternalWrites;
    let data = [7; 32];
    let alloc = [8; 32];
    let mut h = Sha256::new();
    h.update(b"PANGROVA-PAIMON-ISSUED-MEMBER-V2\0");
    h.update([0]);
    for d in [
        &task.seal_sha256,
        &task.attempt_sha256,
        &task.request_sha256,
        &worker,
        &alloc,
        &data,
    ] {
        h.update(d);
    }
    first.roster_entry_sha256 = h.finalize().into();
    let mut other = first.clone();
    other.slot_index = 1;
    other.task_id = "next".into();
    other.roster_entry_sha256 = [42; 32];
    other.attempts[0].attempt_id = [43; 16];
    other.attempts[0].state = TaskWindowAttemptState::Reserved;
    other.attempts[0].dispatch = None;
    let manifest = [
        &b"PANGROVA-PAIMON-ISSUANCE-V2\0"[..],
        &[2],
        &first.roster_entry_sha256,
        &other.roster_entry_sha256,
    ]
    .concat();
    let participants = Sha256::digest(
        [
            &b"PANGROVA-PAIMON-ISSUED-WORKERS-V2\0"[..],
            &[2],
            &worker,
            &worker,
        ]
        .concat(),
    )
    .into();
    let hash = Sha256::digest(&manifest).into();
    root.roster.plan_roster_sha256 = hash;
    root.roster.participant_set_sha256 = participants;
    root.roster.manifest.content_sha256 = hash;
    root.roster.manifest.size_bytes = manifest.len() as i64;
    first.attempts[0]
        .dispatch
        .as_mut()
        .unwrap()
        .plan_roster_sha256 = hash;
    let proof = PaimonWriterCohort {
        count: 2,
        ordinal: 0,
        roster: hash,
        participants,
        allocation: alloc,
    };
    let write = |r: &TaskWindowRoot, slots: &[TaskWindowSlot]| {
        r.validate_with_slots(slots).unwrap();
        let mut put = AtomicBatch::new(limits);
        put.put(
            Family::State,
            &task_window_root_key(1, &r.identity).unwrap(),
            &r.encode(9).unwrap(),
        )
        .unwrap();
        for slot in slots {
            put.put(
                Family::State,
                &task_window_slot_key(1, &r.identity, slot.slot_index).unwrap(),
                &slot.encode(8 + u64::from(slot.slot_index)).unwrap(),
            )
            .unwrap();
        }
        assert_eq!(db.commit(put).unwrap(), CommitOutcome::Applied);
    };
    let check = |view: &ReadView<'_>, p: PaimonWriterCohort, max| {
        let mut s = selected_for_read(
            view,
            1,
            PersistedLogId {
                term: 1,
                node_id: 1,
                index: 9,
            },
            PersistedStoredMembership {
                log_id: None,
                membership: PersistedMembership {
                    configs: vec![vec![1]],
                    nodes: vec![(1, "node:1".into())],
                },
            },
            crate::ApplyLimits {
                max_anchors: 1,
                max_receipt_bytes: 32768,
                scan_records: max,
                scan_bytes: 1024 * 1024,
            },
        );
        window::select(
            &mut s,
            &anchor,
            &route,
            &task,
            (worker, &endpoint()),
            window::Issued::PaimonWriters(3, p, data),
            InstantValue {
                epoch_second: 10,
                nano: 0,
            },
        )
        .unwrap()
        .is_some()
    };
    let mut partial = root.clone();
    partial.credits_used = 1;
    partial.slots_reserved = 1;
    write(&partial, std::slice::from_ref(&first));
    assert!(!check(&db.read_view().unwrap(), proof, 64));
    write(&root, &[first.clone(), other.clone()]);
    let pinned = db.read_view().unwrap();
    assert!(check(&pinned, proof, 64));
    assert!(!check(&pinned, proof, 1));
    for change in [
        PaimonWriterCohort {
            ordinal: 1,
            ..proof
        },
        PaimonWriterCohort { count: 3, ..proof },
        PaimonWriterCohort {
            participants: [44; 32],
            ..proof
        },
        PaimonWriterCohort {
            allocation: [45; 32],
            ..proof
        },
        PaimonWriterCohort {
            roster: [46; 32],
            ..proof
        },
    ] {
        assert!(!check(&pinned, change, 64));
    }
    other.roster_entry_sha256 = [47; 32];
    write(&root, &[first, other]);
    assert!(!check(&db.read_view().unwrap(), proof, 64));
    assert!(check(&pinned, proof, 64));
    drop(pinned);
    drop(db);
    std::fs::remove_dir_all(directory).unwrap();
}
