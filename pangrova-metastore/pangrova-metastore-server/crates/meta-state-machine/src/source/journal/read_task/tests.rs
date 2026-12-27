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
    task::window::{task_window_root_key, TaskWindowIdentity},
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
    assert!(attempt_matches(&task, &id));
    let mut other = id.clone();
    other.incarnation_id = id.admission_domain_id.clone();
    assert!(!attempt_matches(&task, &other));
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
        assert!(!attempt_matches(&changed, &id));
    }
}

#[test]
fn accepted_event_never_authorizes_another_principal_owner_assignment_or_terminal_query() {
    let intent = intent();
    let approval = ReadTaskApproval {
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
    let mut accepted = QueryJournalAcceptance {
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
    let check = |view: &ReadView<'_>, anchor: &AnchorState, scan_records: usize| {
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
        no_other_work(&mut selected, anchor, &task).unwrap()
    };
    let pinned = db.read_view().unwrap();
    assert!(check(&pinned, &anchor, 64));
    assert!(!check(&pinned, &anchor, 1));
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
    drop(pinned);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
