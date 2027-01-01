use super::*;
use crate::source::tests::{execution_anchor, source_test_db};
use meta_capability::original_v2::pangrova::protocol::v2::{
    ExecutionOwnerIdentity, TaskAttemptId, WorkerExecutionIdentity,
};
use meta_protocol::{
    journal::acceptance::{
        AcceptedQueryEvent, QueryJournalAcceptance, TerminalQueryEvent, TerminalQueryState,
    },
    object::{ImmutableObjectRef, ObjectProvider},
    source::task::canonical_attempt,
    storage::PersistedMembership,
    task::window::*,
};
use meta_storage::CommitOutcome;

fn worker() -> WorkerIdentity {
    WorkerIdentity {
        worker_id: "worker".into(),
        admission_domain_id: "12345678-1234-4234-9234-123456789000".into(),
        incarnation_id: "12345678-1234-4234-9234-123456789001".into(),
    }
}

fn intent() -> WorkerExecutionProofIntent {
    let identity = worker();
    let attempt = TaskAttemptId {
        query_or_job_id: "query".into(),
        task_id: "task".into(),
        plan_epoch: 2,
        control_epoch: 5,
        fencing_token: 4,
        execution_owner: Some(ExecutionOwnerIdentity {
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 3,
        }),
        worker_execution_identity: Some(WorkerExecutionIdentity {
            admission_domain_id: identity.admission_domain_id,
            incarnation_id: identity.incarnation_id,
        }),
        ..Default::default()
    };
    let raw = canonical_attempt(&attempt);
    WorkerExecutionProofIntent {
        execution: attempt.query_or_job_id,
        task_id: attempt.task_id,
        owner_id: "owner".into(),
        owner_incarnation: "inc".into(),
        fencing_token: 3,
        attempt_sha256: Sha256::digest(&raw).into(),
        canonical_attempt_body: raw,
        request_sha256: [2; 32],
        seal_sha256: [3; 32],
        original_control_epoch: 5,
    }
}

#[test]
fn exact_attempt_binds_both_processes_owner_and_epoch() {
    let task = intent();
    let id = worker();
    assert!(participant(&task, &id).is_some());
    let mut other = id.clone();
    other.incarnation_id = id.admission_domain_id.clone();
    assert!(participant(&task, &other).is_none());
    let mut extra = task.clone();
    // Unknown protobuf field with an otherwise valid hash is not canonical.
    extra.canonical_attempt_body.extend([0x78, 1]);
    extra.attempt_sha256 = Sha256::digest(&extra.canonical_attempt_body).into();
    for changed in [
        extra,
        WorkerExecutionProofIntent {
            execution: "other".into(),
            ..task.clone()
        },
        WorkerExecutionProofIntent {
            owner_incarnation: "other".into(),
            ..task.clone()
        },
        WorkerExecutionProofIntent {
            task_id: "other".into(),
            ..task.clone()
        },
        WorkerExecutionProofIntent {
            original_control_epoch: 6,
            ..task.clone()
        },
        WorkerExecutionProofIntent {
            fencing_token: 4,
            ..task.clone()
        },
        WorkerExecutionProofIntent {
            attempt_sha256: [1; 32],
            ..task.clone()
        },
    ] {
        assert!(participant(&changed, &id).is_none());
    }
}

fn accepted_read() -> (ReadTaskApproval, QueryJournalAcceptance) {
    let approval = ReadTaskApproval {
        generation: None,
        projected: None, native_ann: None,
        materialization_reader: None,
        materialization_empty:None,
        materialization_native:false,
        materialization_full:None,
        external_lance: None,
        ordinary_scalar: None,lance_quality:None,dataset_snapshot:None,dataset_flight:None,protected_lance: None,
        paimon_read: None,
        embedding: None,
        iceberg: None,
        paimon: None,
        insert: None,
        realtime_event: None,
        iceberg_cdc: false,
        indexed:None,
        remote_shuffle: None,
        shuffle_native: false,
        shuffle_additional_inputs: Vec::new(),
        lance_ordinary: None,
        materialization: None,
        quality: None,
        tenant: "tenant".into(),
        principal: "reader".into(),
        acceptance_sha256: [1; 32],
        coordinator_certificate_sha256: [2; 32],
        coordinator_enrollment_revision: 9,
        worker_id: worker().worker_id,
        expires_at: InstantValue {
            epoch_second: 100,
            nano: 0,
        },
    };
    let accepted = QueryJournalAcceptance {
        original_owner: published::DdlExecutionOwner {
            execution_id: "query".into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fence: 3,
            coordinator_certificate_sha256: [2; 32],
            coordinator_enrollment_revision: 9,
        },
        subject: sql::SqlOwner {
            tenant: "tenant".into(),
            principal: "reader".into(),
        },
        idempotency_key_sha256: [3; 32],
        request_fingerprint: [4; 32],
        sql_admission_sha256: [5; 32],
        assignment_statement_sha256: None,
        explicit_key: true,
        retention_ms: 600_000,
        accepted: AcceptedQueryEvent {
            event_id: [6; 16],
            timestamp_ms: 10_000,
            frame: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [7; 32],
                object_key: "journal/query/queued".into(),
                version_id: "version".into(),
                size_bytes: 42,
                content_sha256: [8; 32],
            },
            acceptance_sha256: [1; 32],
        },
        terminal: None,
    };
    (approval, accepted)
}

#[test]
fn only_the_original_exchange_consumer_can_request_a_successor_check() {
    use meta_protocol::managed::iceberg::{IcebergSnapshot, IcebergTaskSelection};
    let (mut approval, mut accepted) = accepted_read();
    let mut next = intent();
    next.fencing_token += 1;
    next.owner_id = "successor".into();
    next.owner_incarnation = "new".into();
    approval.coordinator_certificate_sha256 = [31; 32];
    approval.coordinator_enrollment_revision = 11;
    approval.remote_shuffle = Some(([0; 8], 9001, true));
    assert!(approval.exchange_successor(&next, &accepted).is_none());
    approval.iceberg = Some(Box::new(IcebergTaskSelection {
        authorization_revision: 12,
        catalog: "catalog".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 1,
        schema: "schema".into(),
        table: "table".into(),
        table_uuid: [3; 16],
        snapshot: IcebergSnapshot { head_revision: 2, snapshot_id: 9, head_sha256: [4; 32] },
        roster_sha256: [5; 32],
        data_sha256: [6; 32],
    }));
    let native = ReadTaskApproval { shuffle_native: true, ..approval.clone() };
    assert!(native.exchange_successor(&next, &accepted).is_some());
    let mut exchange = native.clone();
    let first = exchange.iceberg.as_deref_mut().unwrap();
    first.data_sha256 = [0; 32];
    let mut second = first.clone();
    second.table_uuid = [8; 16];
    second.table = "another".into();
    assert!(exchange.exchange_successor(&next, &accepted).is_none());
    exchange.shuffle_additional_inputs.push(second);
    assert!(exchange.exchange_successor(&next, &accepted).is_some());
    assert!(ReadTaskApproval { remote_shuffle: Some(([0; 8], 9001, false)), ..exchange.clone() }
        .exchange_successor(&next, &accepted).is_none());
    exchange.shuffle_additional_inputs[0].authorization_revision += 1;
    assert!(exchange.exchange_successor(&next, &accepted).is_none());
    exchange.shuffle_additional_inputs[0].authorization_revision -= 1;
    exchange.shuffle_additional_inputs[0].table_uuid = [3; 16];
    assert!(exchange.exchange_successor(&next, &accepted).is_none());
    assert!(ReadTaskApproval { materialization_native: true, ..native.clone() }
        .exchange_successor(&next, &accepted).is_none());
    assert!(ReadTaskApproval { remote_shuffle: Some(([0; 8], 9001, false)), ..native }
        .exchange_successor(&next, &accepted).is_none());
    let successor = approval.exchange_successor(&next, &accepted).unwrap();
    assert_eq!(successor.owner_id, next.owner_id);
    assert_eq!(successor.coordinator_certificate_sha256, [31; 32]);
    assert_eq!(successor.fence, next.fencing_token);
    assert!(!approval.matches(&next, &accepted));
    assert!(approval.exchange_successor(&intent(), &accepted).is_none());
    for bad in [
        ReadTaskApproval { remote_shuffle: None, ..approval.clone() },
        ReadTaskApproval { remote_shuffle: Some(([0; 8], 9001, false)), ..approval.clone() },
        ReadTaskApproval { insert: Some(([[1; 32]; 2], None)), ..approval.clone() },
        ReadTaskApproval { iceberg_cdc: true, ..approval.clone() },
        ReadTaskApproval { tenant: "other".into(), ..approval.clone() },
        ReadTaskApproval { principal: "other".into(), ..approval.clone() },
        ReadTaskApproval { acceptance_sha256: [8; 32], ..approval.clone() },
    ] {
        assert!(bad.exchange_successor(&next, &accepted).is_none());
    }
    accepted.explicit_key = false;
    assert!(approval.exchange_successor(&next, &accepted).is_none());
}

#[test]
fn accepted_event_never_authorizes_another_principal_owner_assignment_or_terminal_query() {
    let intent = intent();
    let (approval, mut accepted) = accepted_read();
    assert!(approval.matches(&intent, &accepted));
    for changed in [
        ReadTaskApproval {
            principal: "other".into(),
            ..approval.clone()
        },
        ReadTaskApproval {
            tenant: "other".into(),
            ..approval.clone()
        },
        ReadTaskApproval {
            acceptance_sha256: [9; 32],
            ..approval.clone()
        },
        ReadTaskApproval {
            coordinator_certificate_sha256: [9; 32],
            ..approval.clone()
        },
        ReadTaskApproval {
            coordinator_enrollment_revision: 10,
            ..approval.clone()
        },
    ] {
        assert!(!changed.matches(&intent, &accepted));
    }
    accepted.assignment_statement_sha256 = Some([9; 32]);
    assert!(!approval.matches(&intent, &accepted));
    accepted.assignment_statement_sha256 = None;
    accepted.terminal = Some(TerminalQueryEvent {
        successor: None,
        state: TerminalQueryState::Finished,
        event_id: [10; 16],
        timestamp_ms: 12_000,
        frame: accepted.accepted.frame.clone(),
    });
    assert!(!approval.matches(&intent, &accepted));
}

#[test]
fn one_pin_excludes_local_work_writes_windows_and_exhaustion() {
    let (root, db, limits) = source_test_db("read-task");
    let task = intent();
    let mut anchor = execution_anchor(InstantValue {
        epoch_second: 100,
        nano: 0,
    });
    anchor.query_tenant = Some("tenant".into());
    let at = |epoch_second| InstantValue {
        epoch_second,
        nano: 0,
    };
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: task.original_control_epoch,
    };
    let participant = participant(&task, &worker()).unwrap();
    let check_issued = |view: &ReadView<'_>, anchor: &AnchorState, scan_records: usize, issued| {
        let mut selected = selected_for_read(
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
                scan_records,
                scan_bytes: 1024 * 1024,
            },
        );
        if !no_other_work(&mut selected, anchor, &task, &issued).unwrap() {
            return false;
        }
        let dispatch = window::select(
            &mut selected,
            anchor,
            &route,
            &task,
            (participant, &endpoint()),
            issued,
            at(10),
        )
        .unwrap();
        if let Some(dispatch) = dispatch {
            assert_eq!(dispatch.revision, 9);
            assert_eq!(dispatch.expiry, at(50));
            true
        } else {
            false
        }
    };
    let check = |view: &ReadView<'_>, anchor: &AnchorState, scan_records| {
        check_issued(view, anchor, scan_records, window::Issued::TableFree(3))
    };
    let (window_root, slot) = dispatched(&anchor, &route, &task, participant);
    let identity = window_root.identity.clone();
    let install = |root: &TaskWindowRoot, slot: &TaskWindowSlot| {
        let identity = &root.identity;
        root.validate_with_slots(std::slice::from_ref(slot))
            .unwrap();
        let mut put = AtomicBatch::new(limits);
        put.put(
            Family::State,
            &task_window_root_key(1, identity).unwrap(),
            &root.encode(9).unwrap(),
        )
        .unwrap();
        put.put(
            Family::State,
            &task_window_slot_key(1, identity, 0).unwrap(),
            &slot.encode(9).unwrap(),
        )
        .unwrap();
        assert_eq!(db.commit(put).unwrap(), CommitOutcome::Applied);
    };
    assert!(!check(&db.read_view().unwrap(), &anchor, 64));
    install(&window_root, &slot);
    let pinned = db.read_view().unwrap();
    assert!(check(&pinned, &anchor, 64));
    assert!(!check(&pinned, &anchor, 1));
    assert!(!check_issued(
        &pinned,
        &anchor,
        64,
        window::Issued::Iceberg(3)
    ));
    for other in [
        AnchorState {
            retired: true,
            ..anchor.clone()
        },
        AnchorState {
            recovery_drain_state: 1,
            ..anchor.clone()
        },
        AnchorState {
            coordinator_work: Some(owner::CoordinatorWork {
                token: 3,
                domain_id: worker().admission_domain_id,
                incarnation_id: "inc".into(),
                exited: true,
            }),
            ..anchor.clone()
        },
    ] {
        assert!(!check(&pinned, &other, 64));
    }
    let window = TaskWindowIdentity {
        execution_id: "query".into(),
        window_id: vec![1],
        attempt_number: 1,
    };
    for key in [
        published::original_journal_key(1, "query").unwrap(),
        published::original_task_plan_key(1, "query").unwrap(),
        published::original_task_key(1, "query", "task").unwrap(),
        published::original_task_frame_key(1, "query", &TaskFrameRole::Logical).unwrap(),
        task_window_root_key(1, &window).unwrap(),
        task_window_slot_key(1, &identity, 1).unwrap(),
    ] {
        let mut put = AtomicBatch::new(limits);
        put.put(Family::State, &key, &[1]).unwrap();
        assert_eq!(db.commit(put).unwrap(), CommitOutcome::Applied);
        assert!(check(&pinned, &anchor, 64));
        assert!(!check(&db.read_view().unwrap(), &anchor, 64));
        let mut delete = AtomicBatch::new(limits);
        delete.delete(Family::State, &key).unwrap();
        assert_eq!(db.commit(delete).unwrap(), CommitOutcome::Applied);
    }
    let deny = |mutate: fn(&mut TaskWindowRoot, &mut TaskWindowSlot)| {
        let (mut changed, mut different) = (window_root.clone(), slot.clone());
        mutate(&mut changed, &mut different);
        install(&changed, &different);
        assert!(!check(&db.read_view().unwrap(), &anchor, 64));
        assert!(check(&pinned, &anchor, 64));
    };
    reject_nonmatching_dispatches(deny);
    let insert = |view: &ReadView<'_>| check_issued(view, &anchor, 64, window::Issued::Insert(3));
    assert!(!insert(&pinned));
    let mut remove = AtomicBatch::new(limits);
    for key in [
        task_window_root_key(1, &identity).unwrap(),
        task_window_slot_key(1, &identity, 0).unwrap(),
    ] {
        remove.delete(Family::State, &key).unwrap();
    }
    assert_eq!(db.commit(remove).unwrap(), CommitOutcome::Applied);
    let mut output = window_root.clone();
    let mut write = slot.clone();
    output.identity.window_id = b"iceberg-insert-output/v1".to_vec();
    write.identity = output.identity.clone();
    install(&output, &write);
    assert!(!insert(&db.read_view().unwrap()));
    write.sink = TaskWindowSinkContract::ExternalWrites;
    install(&output, &write);
    assert!(insert(&db.read_view().unwrap()));
    // The single external write window is unchanged, but the exact signed multi-object inventory is not a seal.
    let inventory = [0x61;32];
    let partitioned = |view: &ReadView<'_>, hash| check_issued(view, &anchor, 64, window::Issued::PartitionedInsert(3, hash));
    assert!(!partitioned(&db.read_view().unwrap(), inventory));
    let mut multi_root = output.clone();
    let mut multi_slot = write.clone();
    multi_root.roster.plan_roster_sha256 = inventory;
    multi_root.roster.manifest.content_sha256 = inventory;
    multi_slot.attempts[0].dispatch.as_mut().unwrap().plan_roster_sha256 = inventory;
    install(&multi_root, &multi_slot);
    assert!(partitioned(&db.read_view().unwrap(), inventory));
    assert!(!partitioned(&db.read_view().unwrap(), [0x62;32]));
    assert!(!insert(&db.read_view().unwrap()));
    install(&output, &write);
    let paimon = |view: &ReadView<'_>| check_issued(view, &anchor, 64, window::Issued::Paimon(3));
    assert!(!paimon(&pinned));
    assert!(!paimon(&db.read_view().unwrap()));
    let mut remove = AtomicBatch::new(limits);
    for key in [
        task_window_root_key(1, &output.identity).unwrap(),
        task_window_slot_key(1, &output.identity, 0).unwrap(),
    ] {
        remove.delete(Family::State, &key).unwrap();
    }
    assert_eq!(db.commit(remove).unwrap(), CommitOutcome::Applied);
    output.identity.window_id = b"paimon-insert-output/v1".to_vec();
    write.identity = output.identity.clone();
    install(&output, &write);
    assert!(paimon(&db.read_view().unwrap()));
    assert!(!insert(&db.read_view().unwrap()));
    write.sink = TaskWindowSinkContract::PureIdempotent;
    install(&output, &write);
    assert!(!paimon(&db.read_view().unwrap()));
    let mut foreground = anchor.clone();
    foreground.coordinator_work = Some(owner::CoordinatorWork {
        token: task.fencing_token,
        domain_id: worker().admission_domain_id,
        incarnation_id: task.owner_incarnation.clone(),
        exited: false,
    });
    let mat = |view: &ReadView<'_>| {
        check_issued(view, &foreground, 64, window::Issued::Materialization(3))
    };
    assert!(!mat(&db.read_view().unwrap()));
    let mut remove = AtomicBatch::new(limits);
    for key in [
        task_window_root_key(1, &output.identity).unwrap(),
        task_window_slot_key(1, &output.identity, 0).unwrap(),
    ] {
        remove.delete(Family::State, &key).unwrap();
    }
    assert_eq!(db.commit(remove).unwrap(), CommitOutcome::Applied);
    output.identity.window_id = b"materialization-output/v1".to_vec();
    write.identity = output.identity.clone();
    install(&output, &write);
    assert!(!mat(&db.read_view().unwrap()));
    write.sink = TaskWindowSinkContract::ExternalWrites;
    install(&output, &write);
    // A correctly shaped output cannot borrow a standalone query or an unsigned statement.
    assert!(!mat(&db.read_view().unwrap()));
    let subject = SourceSubjectAttestation {
        issuer_certificate_sha256: [19; 32],
        issuer_enrollment_revision: 1,
        query_operation_id: task.execution.as_bytes().to_vec(),
        tenant: "tenant".into(),
        principal: "reader".into(),
        authority: meta_protocol::source::subject::SubjectAuthority::Session { id: [20; 16], revision: 0 },
        original_query_admission_sha256: [21; 32],
        authenticated_at: at(1),
        admitted_at: at(2),
        expires_at: at(100),
        statement_sha256: [31; 32],
    };
    let key = subject::source_subject_key(1, task.execution.as_bytes()).unwrap();
    let mut put = AtomicBatch::new(limits);
    put.put(Family::State, &key, &subject.encode(4).unwrap())
        .unwrap();
    assert_eq!(db.commit(put).unwrap(), CommitOutcome::Applied);
    let refresh = db.read_view().unwrap();
    assert!(mat(&refresh));
    assert!(!check_issued(
        &refresh,
        &anchor,
        64,
        window::Issued::Materialization(3)
    ));
    assert!(!check_issued(
        &refresh,
        &foreground,
        64,
        window::Issued::Insert(3)
    ));
    for mutate in [
        (|a: &mut AnchorState| a.coordinator_work.as_mut().unwrap().exited = true)
            as fn(&mut AnchorState),
        |a| a.coordinator_work.as_mut().unwrap().token += 1,
        |a| {
            a.coordinator_work
                .as_mut()
                .unwrap()
                .incarnation_id
                .push('x')
        },
        |a| a.retired = true,
        |a| a.recovery_drain_state = 1,
    ] {
        let mut changed = foreground.clone();
        mutate(&mut changed);
        assert!(!check_issued(
            &refresh,
            &changed,
            64,
            window::Issued::Materialization(3)
        ));
    }
    write.sink = TaskWindowSinkContract::PureIdempotent;
    install(&output, &write);
    assert!(!mat(&db.read_view().unwrap()));
    assert!(mat(&refresh));
    drop(refresh);
    assert!(!insert(&db.read_view().unwrap()));
    assert!(!paimon(&db.read_view().unwrap()));
    assert!(!check(&db.read_view().unwrap(), &anchor, 64));
    assert!(check(&pinned, &anchor, 64));
    drop(pinned);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

fn endpoint() -> meta_protocol::worker::WorkerEndpoint {
    meta_protocol::worker::WorkerEndpoint {
        worker_id: worker().worker_id,
        host: "worker.example".into(),
        http_port: 8090,
    }
}

fn dispatched(
    anchor: &AnchorState,
    route: &MetaScopeRoute,
    task: &WorkerExecutionProofIntent,
    participant: [u8; 32],
) -> (TaskWindowRoot, TaskWindowSlot) {
    let identity = TaskWindowIdentity {
        execution_id: task.execution.clone(),
        window_id: b"table-free-output/v1".to_vec(),
        attempt_number: 1,
    };
    let window_root = TaskWindowRoot {
        identity: identity.clone(),
        owner_fence: TaskWindowOwnerFence::from_anchor(anchor).unwrap(),
        quota: TaskWindowQuotaEnvelope {
            reserved_credits: 1,
            slot_count: 1,
            scope_fence: TaskWindowScopeFence::from_route(route).unwrap(),
        },
        roster: TaskWindowRosterRoot {
            plan_roster_sha256: task.seal_sha256,
            participant_set_sha256: participant,
            manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [9; 32],
                object_key: "private/roster".into(),
                version_id: "original".into(),
                size_bytes: 112,
                content_sha256: task.seal_sha256,
            },
            expected_slots: 1,
        },
        expiry: InstantValue {
            epoch_second: 50,
            nano: 0,
        },
        state: TaskWindowState::Open,
        coverage: TaskWindowCoverage::EMPTY,
        confirmed_frontier: 0,
        slots_reserved: 1,
        credits_used: 1,
        released: false,
        opened_revision: 4,
    };
    let slot = TaskWindowSlot {
        identity: identity.clone(),
        slot_index: 0,
        task_id: task.task_id.clone(),
        sink: TaskWindowSinkContract::PureIdempotent,
        roster_entry_sha256: task.attempt_sha256,
        attempts: vec![TaskWindowAttempt {
            attempt_number: 1,
            attempt_id: task.attempt_sha256[..16].try_into().unwrap(),
            credit_cost: 1,
            state: TaskWindowAttemptState::Dispatched,
            credit_released: false,
            supersedes: None,
            terminal: None,
            dispatch: Some(TaskWindowDispatch {
                worker: Some(endpoint()),
                worker_incarnation_sha256: participant,
                task_id: task.task_id.clone(),
                plan_roster_sha256: task.seal_sha256,
                request_checksum: task.request_sha256,
            }),
        }],
    };
    (window_root, slot)
}

fn reject_nonmatching_dispatches(deny: impl Fn(fn(&mut TaskWindowRoot, &mut TaskWindowSlot))) {
    deny(|_, s| s.attempts[0].dispatch.as_mut().unwrap().worker = None);
    deny(|_, s| {
        s.attempts[0]
            .dispatch
            .as_mut()
            .unwrap()
            .worker
            .as_mut()
            .unwrap()
            .http_port += 1
    });
    deny(|r, _| r.expiry.epoch_second = 10);
    deny(|r, _| r.opened_revision = 3);
    deny(|r, _| r.owner_fence.fencing_token += 1);
    deny(|r, _| r.quota.scope_fence.authority_epoch += 1);
    deny(|r, _| r.roster.manifest.content_sha256[1] ^= 1);
    deny(|r, s| {
        r.roster.plan_roster_sha256[1] ^= 1;
        s.attempts[0].dispatch.as_mut().unwrap().plan_roster_sha256 = r.roster.plan_roster_sha256;
    });
    deny(|r, _| r.roster.participant_set_sha256[0] ^= 1);
    deny(|_, s| s.sink = TaskWindowSinkContract::ExternalWrites);
    deny(|_, s| s.roster_entry_sha256[31] ^= 1);
    deny(|_, s| s.attempts[0].attempt_id[0] ^= 1);
    deny(|_, s| {
        s.attempts[0]
            .dispatch
            .as_mut()
            .unwrap()
            .worker_incarnation_sha256[1] ^= 1
    });
    deny(|_, s| s.attempts[0].dispatch.as_mut().unwrap().request_checksum[1] ^= 1);
    deny(|_, s| {
        s.attempts[0].state = TaskWindowAttemptState::Reserved;
        s.attempts[0].dispatch = None;
    });
    deny(|r, s| {
        r.state = TaskWindowState::Cancelled;
        r.credits_used = 0;
        r.released = true;
        s.attempts[0].state = TaskWindowAttemptState::Cancelled;
        s.attempts[0].credit_released = true;
        s.attempts[0].terminal = Some(TaskWindowAttemptTerminal {
            outcome: TaskWindowOutcome::Cancelled,
            drain_state: TaskWindowDrainState::Drained,
            winning_attempt_number: None,
            coverage: TaskWindowCoverage::EMPTY,
            output_manifest: None,
            report_sha256: [0; 32],
            native_fragment_sha256: None,
        });
    });
    deny(|_, s| {
        let mut replacement = s.attempts[0].clone();
        replacement.attempt_number = 2;
        replacement.attempt_id[15] ^= 1;
        replacement.supersedes = Some((1, s.attempts[0].attempt_id));
        s.attempts[0].state = TaskWindowAttemptState::Superseded;
        s.attempts[0].dispatch = None;
        s.attempts[0].credit_released = true;
        s.attempts.push(replacement);
    });
    deny(|_, s| {
        s.attempts[0].state = TaskWindowAttemptState::Unknown;
        s.attempts[0].terminal = Some(TaskWindowAttemptTerminal {
            outcome: TaskWindowOutcome::Unknown,
            drain_state: TaskWindowDrainState::Draining,
            winning_attempt_number: None,
            coverage: TaskWindowCoverage::EMPTY,
            output_manifest: None,
            report_sha256: [24; 32],
            native_fragment_sha256: None,
        });
    });
}

#[test]
fn roster_requires_explicit_purpose_and_selected_tenant_scope() {
    use meta_protocol::source::input::FrameProviderPolicy;
    let mut policy = FrameProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [1; 32],
        key_prefix: "private".into(),
        purpose_mask: 47,
    };
    let mut roster = ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [1; 32],
        object_key: format!(
            "private/task-window/{:x}/{:x}/roster/{}.pb",
            Sha256::digest(b"tenant"),
            Sha256::digest(b"execution"),
            "03".repeat(32)
        ),
        version_id: "v1".into(),
        size_bytes: 123,
        content_sha256: [3; 32],
    };
    // Stream uses bit 128, materialization 256. Exactly bit 32 confers the independent window purpose.
    for mask in 0..=511 {
        policy.purpose_mask = mask;
        assert_eq!(
            policy
                .require_task_roster("tenant", "execution", &roster)
                .is_ok(),
            mask & 32 != 0,
            "frame purpose mask {mask}"
        );
    }
    policy.purpose_mask = 63;
    assert!(policy
        .require_task_roster("other", "execution", &roster)
        .is_err());
    assert!(policy
        .require_task_roster("tenant", "foreign", &roster)
        .is_err());
    roster.scope_sha256 = [2; 32];
    assert!(policy
        .require_task_roster("tenant", "execution", &roster)
        .is_err());
}

#[test]
fn only_an_authenticated_managed_scan_can_use_a_frozen_session() {
    let session = QueryOrigin::Session {
        id: [7; 16],
        revision: 4,
    };
    let scheduled = QueryOrigin::ScheduledQuality {
        epoch: 3,
        holder_generation: 1,
        holder_token: 8,
    };
    for managed in [true, false] {
        assert!(foreground_origin(QueryOrigin::Ordinary, managed));
        assert_eq!(foreground_origin(session, managed), managed);
        assert!(!foreground_origin(scheduled, managed));
    }
}

#[path = "tests/paimon_writer_cohort.rs"]
mod paimon_writer_cohort;
