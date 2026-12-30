//! A permit belongs to a durable query, not to a process or lease interval.
use super::*;
use meta_protocol::source::acl::TenantQueryLimits;
use owner::{ExecutionOwnerRejection as Reject, ExpectedExecution};

fn request(tenant: &str) -> ExecutionAction {
    ExecutionAction::AcquireTenant {
        lease_millis: 50_000,
        tenant_id: tenant.into(),
        max_concurrent_queries: 1,
    }
}

fn granted(response: &TypedResponse) -> (AnchorReceipt, ExpectedExecution, bool) {
    let TypedResponse::ExecutionOwner(r) = response else {
        panic!("expected committed owner, got {response:?}");
    };
    let ExecutionOwnerOutcome::Anchor {
        anchor,
        anchor_version,
        retired,
        ..
    } = &r.outcome
    else {
        panic!("expected singleton grant");
    };
    (
        anchor.clone(),
        ExpectedExecution {
            owner_id: anchor.owner_id.clone(),
            owner_incarnation: anchor.owner_incarnation.clone(),
            token: anchor.fencing_token,
            version: *anchor_version,
        },
        *retired,
    )
}

fn refusal(response: TypedResponse, expected: Reject) {
    let TypedResponse::ExecutionOwnerRejected { reason, .. } = response else {
        panic!("expected rejection, got {response:?}");
    };
    assert_eq!(reason, expected);
}

pub(super) fn ready(db: &GroupDb, f: &QualifiedExecutionFixture, id: &str, at: i64) -> bool {
    let view = db.read_view().unwrap();
    let g = generation(db);
    let key = state::authoritative_anchor_key(g, id).unwrap();
    let raw = view.read(Family::State, &key).unwrap().unwrap();
    let (_, current) = state::AnchorState::decode(&raw).unwrap();
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: f.root.next_index - 1,
    };
    meta_state_machine::retirement_ready(&view, g, applied, &current, time(&f.root, at)).unwrap()
}

#[tokio::test]
async fn one_tenant_slot_survives_replay_and_restart_and_only_exact_retirement_releases_it() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let grant = f
        .operation(&db, &sm, b"grant-a", "query-a", request("tenant-a"), 4, 90)
        .await;
    let (_, old, retired) = granted(&grant);
    assert!(!retired);
    let duplicate = f
        .operation(&db, &sm, b"grant-a", "query-a", request("tenant-a"), 5, 90)
        .await;
    assert_eq!(grant, duplicate);
    refusal(
        f.operation(&db, &sm, b"grant-b", "query-b", request("tenant-a"), 5, 90)
            .await,
        Reject::TenantCapacity,
    );
    refusal(
        f.operation(
            &db,
            &sm,
            b"absent",
            "query-b",
            request("tenant-missing"),
            5,
            90,
        )
        .await,
        Reject::PermissionDenied,
    );
    assert!(ready(&db, &f, "query-a", 6));
    drop(sm);
    drop(db);
    let (db, sm) = fixture.reopen().await;
    let sm = sm.unwrap();
    let mut wrong = old.clone();
    wrong.version += 1;
    refusal(
        f.operation(
            &db,
            &sm,
            b"stale",
            "query-a",
            ExecutionAction::Retire { old: wrong },
            6,
            90,
        )
        .await,
        Reject::Conflict,
    );
    refusal(
        f.operation(&db, &sm, b"grant-c", "query-b", request("tenant-a"), 7, 90)
            .await,
        Reject::TenantCapacity,
    );
    let done = f
        .operation(
            &db,
            &sm,
            b"retire",
            "query-a",
            ExecutionAction::Retire { old: old.clone() },
            8,
            90,
        )
        .await;
    assert!(granted(&done).2);
    assert!(!ready(&db, &f, "query-a", 8));
    let duplicate = f
        .operation(
            &db,
            &sm,
            b"retire",
            "query-a",
            ExecutionAction::Retire { old },
            9,
            90,
        )
        .await;
    assert_eq!(done, duplicate);
    let next = f
        .operation(&db, &sm, b"next", "query-b", request("tenant-a"), 10, 90)
        .await;
    assert!(!granted(&next).2);
    drop(sm);
    drop(db);
    let (db, sm) = fixture.reopen().await;
    let _sm = sm.unwrap();
    assert!(!ready(&db, &f, "query-a", 11));
    assert!(ready(&db, &f, "query-b", 11));
}

#[tokio::test]
async fn live_task_blocks_retirement_and_yield_does_not_free_capacity() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let grant = f
        .operation(&db, &sm, b"grant", "query-a", request("tenant-a"), 4, 90)
        .await;
    let (anchor, old, _) = granted(&grant);
    open_window(
        &mut f,
        &db,
        &sm,
        &owner_fence(&anchor),
        "query-a",
        "window-a",
        4,
        4,
        8,
        50,
        5,
    )
    .await;
    assert!(!ready(&db, &f, "query-a", 6));
    refusal(
        f.operation(
            &db,
            &sm,
            b"blocked",
            "query-a",
            ExecutionAction::Retire { old: old.clone() },
            6,
            90,
        )
        .await,
        Reject::Protected,
    );
    let yielded = f
        .operation(
            &db,
            &sm,
            b"yield",
            "query-a",
            ExecutionAction::Yield { old },
            7,
            90,
        )
        .await;
    let (_, yielded_fence, retired) = granted(&yielded);
    assert!(!retired);
    refusal(
        f.operation(
            &db,
            &sm,
            b"replace",
            "query-a",
            ExecutionAction::ReplaceExpired {
                old: yielded_fence,
                lease_millis: 1000,
            },
            8,
            90,
        )
        .await,
        Reject::Protected,
    );
    let claim = f
        .operation(
            &db,
            &sm,
            b"claim",
            "",
            ExecutionAction::ClaimExpired {
                lease_millis: 1000,
                max_batch: 1,
            },
            8,
            90,
        )
        .await;
    assert!(
        matches!(&claim, TypedResponse::ExecutionOwner(r)
        if matches!(&r.outcome, ExecutionOwnerOutcome::ClaimedExpired{anchors} if anchors.is_empty())),
        "{claim:?}"
    );
    assert!(!ready(&db, &f, "query-a", 8));
    refusal(
        f.operation(&db, &sm, b"second", "query-b", request("tenant-a"), 8, 90)
            .await,
        Reject::TenantCapacity,
    );
}

#[tokio::test]
async fn signed_tenant_limit_bounds_an_overstated_caller_ceiling_including_zero() {
    for limit in [0, 1] {
        let fixture = Fixture::new();
        let (db, sm, mut f) = fixture
            .qualified_source(
                32,
                tests::SourceFixture::TenantLimits(TenantQueryLimits {
                    max_concurrent_queries: limit,
                    max_queued_queries: 64,
                    max_daily_query_count: 10_000,
                    max_daily_scan_bytes: 1_099_511_627_776,
                }),
            )
            .await;
        let action = ExecutionAction::AcquireTenant {
            tenant_id: "tenant-a".into(),
            lease_millis: 50_000,
            max_concurrent_queries: i32::MAX as u32,
        };
        if limit == 1 {
            let first = f
                .operation(&db, &sm, b"grant", "query-a", action.clone(), 4, 90)
                .await;
            assert!(!granted(&first).2);
        }
        let budget = budget_from_db(&db);
        let blocked = f
            .operation(&db, &sm, b"contender", "query-b", action, 5, 90)
            .await;
        refusal(blocked, Reject::TenantCapacity);
        assert_eq!(budget_from_db(&db), budget);
        let key = state::authoritative_anchor_key(generation(&db), "query-b").unwrap();
        assert!(db.read(Family::State, &key).unwrap().is_none());
    }
}

const POSITIVE: TenantQueryLimits = TenantQueryLimits {
    max_concurrent_queries: 2,
    max_queued_queries: 1,
    max_daily_query_count: 1,
    max_daily_scan_bytes: 1,
};

async fn deny_zero_ceiling(limits: TenantQueryLimits) {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture
        .qualified_source(32, tests::SourceFixture::TenantLimits(limits))
        .await;
    let before = budget_from_db(&db);
    let key = state::authoritative_anchor_key(generation(&db), "zero-query").unwrap();
    let action = ExecutionAction::AcquireTenant {
        tenant_id: "tenant-a".into(),
        lease_millis: 50_000,
        max_concurrent_queries: i32::MAX as u32,
    };
    let denied = f
        .operation(&db, &sm, b"zero", "zero-query", action.clone(), 4, 90)
        .await;
    refusal(denied, Reject::TenantCapacity);
    assert_eq!(budget_from_db(&db), before);
    assert!(db.read(Family::State, &key).unwrap().is_none());
    drop(sm);
    drop(db);
    let (db, sm) = fixture.reopen().await;
    let sm = sm.unwrap();
    refusal(
        f.operation(&db, &sm, b"new", "zero-query", action, 5, 90)
            .await,
        Reject::TenantCapacity,
    );
    assert_eq!(budget_from_db(&db), before);
    assert!(db.read(Family::State, &key).unwrap().is_none());
}

#[tokio::test]
async fn signed_zero_queue_denies_new_tenant_grant() {
    deny_zero_ceiling(TenantQueryLimits {
        max_queued_queries: 0,
        ..POSITIVE
    })
    .await;
}

#[tokio::test]
async fn signed_zero_daily_count_denies_new_tenant_grant() {
    deny_zero_ceiling(TenantQueryLimits {
        max_daily_query_count: 0,
        ..POSITIVE
    })
    .await;
}

#[tokio::test]
async fn signed_zero_daily_bytes_deny_new_tenant_grant() {
    deny_zero_ceiling(TenantQueryLimits {
        max_daily_scan_bytes: 0,
        ..POSITIVE
    })
    .await;
}

#[tokio::test]
async fn positive_queue_and_daily_limits_are_not_concurrent_slot_counts() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture
        .qualified_source(32, tests::SourceFixture::TenantLimits(POSITIVE))
        .await;
    let action = ExecutionAction::AcquireTenant {
        tenant_id: "tenant-a".into(),
        lease_millis: 50_000,
        max_concurrent_queries: 2,
    };
    let first = f
        .operation(&db, &sm, b"first", "query-a", action.clone(), 4, 90)
        .await;
    let (_, old, _) = granted(&first);
    let second = f
        .operation(&db, &sm, b"second", "query-b", action.clone(), 5, 90)
        .await;
    assert!(!granted(&second).2);
    let replay = f
        .operation(&db, &sm, b"first", "query-a", action, 6, 90)
        .await;
    assert_eq!(first, replay);
    // Both concurrent slots are occupied. Replacing an expired owner preserves
    // the original charge and must not try to acquire another permit.
    let yielded = f
        .operation(
            &db,
            &sm,
            b"yield",
            "query-a",
            ExecutionAction::Yield { old },
            7,
            90,
        )
        .await;
    let (_, predecessor, _) = granted(&yielded);
    let replacement = f
        .operation(
            &db,
            &sm,
            b"replace",
            "query-a",
            ExecutionAction::ReplaceExpired {
                old: predecessor.clone(),
                lease_millis: 50_000,
            },
            8,
            90,
        )
        .await;
    let (_, successor, retired) = granted(&replacement);
    assert!(!retired);
    assert!(successor.token > predecessor.token);
    let retired = f
        .operation(
            &db,
            &sm,
            b"retire",
            "query-a",
            ExecutionAction::Retire { old: successor },
            9,
            90,
        )
        .await;
    assert!(granted(&retired).2);
}

#[tokio::test]
async fn failed_drained_attempt_closes_only_the_window_and_preserves_the_original_report() {
    use meta_protocol::task::window::task_window_slot_key;

    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let grant = f
        .operation(&db, &sm, b"grant", "query-a", request("tenant-a"), 4, 90)
        .await;
    let (anchor, old, _) = granted(&grant);
    let owner = owner_fence(&anchor);
    let id = open_window(&mut f, &db, &sm, &owner, "query-a", "win", 1, 1, 4, 10, 5).await;
    let attempt = [37; 16];
    let reserve = reserve_action(
        &owner,
        0,
        TaskWindowSinkContract::ExternalWrites,
        attempt,
        3,
    );
    receipt(submit(&mut f, &db, &sm, b"reserve", id.clone(), reserve, 6, 90).await);
    let dispatch = dispatch_action(&owner, 0, 1, attempt);
    receipt(submit(&mut f, &db, &sm, b"dispatch", id.clone(), dispatch, 7, 90).await);
    let failure = complete_action(
        &id,
        &owner,
        0,
        1,
        attempt,
        TaskWindowOutcome::Failed,
        vec![],
        TaskWindowDrainState::Drained,
        None,
        Some(manifest("task-window/failure")),
    );
    let completed = receipt(
        submit(
            &mut f,
            &db,
            &sm,
            b"failed",
            id.clone(),
            failure.clone(),
            8,
            90,
        )
        .await,
    );
    assert_eq!(completed.state, TaskWindowState::Open);
    assert_eq!(completed.credits_used, 0);
    assert!(!completed.released);
    let key = task_window_slot_key(generation(&db), &id, 0).unwrap();
    let raw = db.read(Family::State, &key).unwrap().unwrap();
    let held = budget_from_db(&db);
    assert_eq!(held.task_window_credits, 4);
    assert_eq!(held.released_task_records, 0);

    // Neither expiry nor an unbound cancellation authorizes retirement.
    let close = |attempt_id, request_checksum, cancel_window, proof: Option<[u8; 32]>| {
        TaskWindowAction::Cancel {
            owner_fence: owner.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id,
            request_checksum,
            cancel_window,
            proven_drain: proof.is_some(),
            drain_proof_sha256: proof,
        }
    };
    let TaskWindowAction::Complete { report_sha256, .. } = &failure else {
        unreachable!()
    };
    let proof = Some(*report_sha256);
    let checksum = super::request(0);
    for (op, action, reason) in [
        (
            "foreign",
            close([41; 16], checksum, true, proof),
            TaskWindowRejection::StaleAttempt,
        ),
        (
            "changed",
            close(attempt, [42; 32], true, proof),
            TaskWindowRejection::Conflict,
        ),
        (
            "duplicate",
            close(attempt, checksum, false, proof),
            TaskWindowRejection::Conflict,
        ),
        (
            "changed-proof",
            close(attempt, checksum, true, Some([99; 32])),
            TaskWindowRejection::Conflict,
        ),
        (
            "unproven",
            close(attempt, checksum, true, None),
            TaskWindowRejection::Conflict,
        ),
    ] {
        let response = submit(&mut f, &db, &sm, op.as_bytes(), id.clone(), action, 11, 90).await;
        assert_eq!(rejected(response), reason);
        assert_eq!(budget_from_db(&db), held);
        assert_eq!(db.read(Family::State, &key).unwrap().unwrap(), raw);
        assert!(!ready(&db, &f, "query-a", 11));
    }

    let cancel = close(attempt, checksum, true, proof);
    let result = receipt(
        submit(
            &mut f,
            &db,
            &sm,
            b"close",
            id.clone(),
            cancel.clone(),
            12,
            90,
        )
        .await,
    );
    assert_eq!(result.state, TaskWindowState::Cancelled);
    assert!(result.released);
    assert_eq!(result.credits_used, 0);
    assert_eq!(result.coverage, TaskWindowCoverage::EMPTY);
    let budget = budget_from_db(&db);
    assert_eq!(
        (
            budget.task_windows,
            budget.task_window_slots,
            budget.task_window_credits
        ),
        (0, 0, 0)
    );
    assert_eq!(budget.released_task_records, 2);
    assert_eq!(budget.bytes, held.bytes);
    assert_eq!(db.read(Family::State, &key).unwrap().unwrap(), raw);
    sm.qualification_records().await.unwrap();

    drop(sm);
    drop(db);
    let (db, sm) = fixture.reopen().await;
    let sm = sm.unwrap();
    assert_eq!(
        receipt(
            submit(
                &mut f,
                &db,
                &sm,
                b"close",
                id.clone(),
                cancel.clone(),
                13,
                90
            )
            .await
        ),
        result
    );
    assert_eq!(
        receipt(submit(&mut f, &db, &sm, b"failed", id.clone(), failure, 13, 90).await),
        completed
    );
    let changed = close(attempt, checksum, true, Some([99; 32]));
    assert_eq!(
        rejected(submit(&mut f, &db, &sm, b"close", id.clone(), changed, 13, 90).await),
        TaskWindowRejection::Conflict
    );
    assert_eq!(
        rejected(submit(&mut f, &db, &sm, b"again", id, cancel, 13, 90).await),
        TaskWindowRejection::WindowClosed
    );
    assert_eq!(budget_from_db(&db), budget);
    assert_eq!(db.read(Family::State, &key).unwrap().unwrap(), raw);
    assert!(ready(&db, &f, "query-a", 13));
    let done = f
        .operation(
            &db,
            &sm,
            b"retire",
            "query-a",
            ExecutionAction::Retire { old },
            14,
            90,
        )
        .await;
    assert!(granted(&done).2);
    let next = f
        .operation(&db, &sm, b"next", "query-b", request("tenant-a"), 15, 90)
        .await;
    assert!(!granted(&next).2);
    sm.qualification_records().await.unwrap();
}

#[tokio::test]
async fn failed_drained_attempt_cannot_close_over_other_work_or_rewrite_success() {
    use meta_protocol::task::window::task_window_slot_key;

    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let grant = f
        .operation(&db, &sm, b"grant", "query-a", request("tenant-a"), 4, 90)
        .await;
    let (anchor, _, _) = granted(&grant);
    let owner = owner_fence(&anchor);
    let id = open_window(&mut f, &db, &sm, &owner, "query-a", "win", 2, 2, 4, 10, 5).await;
    for slot in 0..2 {
        let attempt = [37 + slot as u8; 16];
        let reserve = reserve_action(
            &owner,
            slot,
            TaskWindowSinkContract::ExternalWrites,
            attempt,
            2,
        );
        receipt(
            submit(
                &mut f,
                &db,
                &sm,
                format!("reserve-{slot}").as_bytes(),
                id.clone(),
                reserve,
                7,
                90,
            )
            .await,
        );
        let dispatch = dispatch_action(&owner, slot, 1, attempt);
        receipt(
            submit(
                &mut f,
                &db,
                &sm,
                format!("dispatch-{slot}").as_bytes(),
                id.clone(),
                dispatch,
                7,
                90,
            )
            .await,
        );
    }
    let failure = complete_action(
        &id,
        &owner,
        1,
        1,
        [38; 16],
        TaskWindowOutcome::Failed,
        vec![],
        TaskWindowDrainState::Drained,
        None,
        None,
    );
    let TaskWindowAction::Complete { report_sha256, .. } = failure else {
        unreachable!()
    };
    let failed = receipt(submit(&mut f, &db, &sm, b"failed", id.clone(), failure, 8, 90).await);
    assert_eq!(failed.credits_used, 2);
    let close = TaskWindowAction::Cancel {
        owner_fence: owner.clone(),
        slot_index: 1,
        attempt_number: 1,
        attempt_id: [38; 16],
        request_checksum: super::request(1),
        cancel_window: true,
        proven_drain: true,
        drain_proof_sha256: Some(report_sha256),
    };
    assert_eq!(
        rejected(
            submit(
                &mut f,
                &db,
                &sm,
                b"too-early",
                id.clone(),
                close.clone(),
                11,
                90
            )
            .await
        ),
        TaskWindowRejection::DrainUnproven
    );
    assert_eq!(budget_from_db(&db).task_window_credits, 4);
    assert_eq!(root_from_db(&db, &id).credits_used, 2);
    assert!(!ready(&db, &f, "query-a", 11));

    let success = complete_action(
        &id,
        &owner,
        0,
        1,
        [37; 16],
        TaskWindowOutcome::Finished,
        interval(0, 0),
        TaskWindowDrainState::Draining,
        Some(1),
        Some(manifest("task-window/output")),
    );
    let TaskWindowAction::Complete {
        report_sha256: initial_report,
        ..
    } = success
    else {
        unreachable!()
    };
    let done = receipt(submit(&mut f, &db, &sm, b"success", id.clone(), success, 12, 90).await);
    assert_eq!(done.state, TaskWindowState::Open);
    assert_eq!(done.confirmed_frontier, 1);
    assert_eq!(done.credits_used, 2);
    // A later drain settles the credit, but does not change the originally
    // committed report's digest. The report itself never attested drain.
    let settle = |cancel_window, proof| TaskWindowAction::Cancel {
        owner_fence: owner.clone(),
        slot_index: 0,
        attempt_number: 1,
        attempt_id: [37; 16],
        request_checksum: super::request(0),
        cancel_window,
        proven_drain: true,
        drain_proof_sha256: Some(proof),
    };
    let settled = receipt(
        submit(
            &mut f,
            &db,
            &sm,
            b"settle",
            id.clone(),
            settle(false, [47; 32]),
            12,
            90,
        )
        .await,
    );
    assert_eq!(settled.credits_used, 0);
    assert!(!settled.released);
    for (key, proof) in [
        ("old-report", initial_report),
        ("borrowed", report_sha256),
        ("independent", [47; 32]),
    ] {
        let attempt = settle(true, proof);
        let denied = submit(
            &mut f,
            &db,
            &sm,
            key.as_bytes(),
            id.clone(),
            attempt,
            12,
            90,
        )
        .await;
        assert_eq!(rejected(denied), TaskWindowRejection::Conflict);
        assert!(!ready(&db, &f, "query-a", 12));
    }
    let rows = || {
        [0, 1].map(|n| {
            let key = task_window_slot_key(generation(&db), &id, n).unwrap();
            db.read(Family::State, &key).unwrap().unwrap()
        })
    };
    let before = rows();
    let closed = receipt(submit(&mut f, &db, &sm, b"close", id.clone(), close, 13, 90).await);
    assert!(closed.released);
    assert_eq!(closed.state, TaskWindowState::Cancelled);
    assert_eq!(closed.coverage, done.coverage);
    assert_eq!(closed.confirmed_frontier, done.confirmed_frontier);
    assert_eq!(rows(), before);
    let budget = budget_from_db(&db);
    assert_eq!(budget.task_window_credits, 0);
    assert_eq!(budget.released_task_records, 3);
    assert!(ready(&db, &f, "query-a", 13));
    sm.qualification_records().await.unwrap();
}

#[tokio::test]
async fn close_empty_uses_the_open_receipt_before_at_and_after_expiry_and_survives_restart() {
    for expires in [9, 10, 11] {
        let fixture = Fixture::new();
        let (db, sm, mut f) = fixture.qualified().await;
        let grant = f
            .operation(&db, &sm, b"grant", "query-a", request("tenant-a"), 4, 90)
            .await;
        let (anchor, old, _) = granted(&grant);
        let owner = owner_fence(&anchor);
        let id = task_identity("query-a", "never-issued");
        let open = open_action(&f, &owner, 2, 3, 8, expires);
        let opened =
            receipt(submit(&mut f, &db, &sm, b"open", id.clone(), open.clone(), 5, 90).await);
        let revision = opened.applied_revision;
        let before = root_from_db(&db, &id);
        assert_eq!(before.opened_revision, revision);
        let held = budget_from_db(&db);
        let close = |opened_revision| TaskWindowAction::CloseEmpty {
            owner_fence: owner.clone(),
            opened_revision,
        };
        let expected = close(revision);
        let wrong = submit(
            &mut f,
            &db,
            &sm,
            b"stale",
            id.clone(),
            close(revision + 1),
            8,
            90,
        )
        .await;
        assert_eq!(rejected(wrong), TaskWindowRejection::Conflict);
        let reserve = reserve_action(
            &owner,
            1,
            TaskWindowSinkContract::ExternalWrites,
            [47; 16],
            2,
        );
        if expires <= 10 {
            let expired = submit(
                &mut f,
                &db,
                &sm,
                b"at-expiry",
                id.clone(),
                reserve.clone(),
                expires,
                90,
            )
            .await;
            assert_eq!(rejected(expired), TaskWindowRejection::Expired);
        }
        assert_eq!(root_from_db(&db, &id), before);
        assert_eq!(budget_from_db(&db), held);
        assert!(!ready(&db, &f, "query-a", 10));

        let closed = receipt(
            submit(
                &mut f,
                &db,
                &sm,
                b"close",
                id.clone(),
                expected.clone(),
                10,
                90,
            )
            .await,
        );
        assert!(closed.released);
        assert_eq!(closed.state, TaskWindowState::Cancelled);
        assert_eq!(
            closed.outcome,
            meta_protocol::task::window::TaskWindowReceiptOutcome::ClosedEmpty {
                owner_fence: owner.clone(),
                opened_revision: revision,
            }
        );
        let mut withdrawn = before;
        withdrawn.released = true;
        withdrawn.state = TaskWindowState::Cancelled;
        assert_eq!(root_from_db(&db, &id), withdrawn);
        let budget = budget_from_db(&db);
        assert_eq!(
            (
                budget.task_windows,
                budget.task_window_slots,
                budget.task_window_credits
            ),
            (0, 0, 0)
        );
        assert_eq!(budget.released_task_records, 1);
        assert_eq!(budget.bytes, held.bytes);
        let late = submit(&mut f, &db, &sm, b"late", id.clone(), reserve, 10, 90).await;
        assert_eq!(
            rejected(late),
            if expires > 10 {
                TaskWindowRejection::WindowClosed
            } else {
                TaskWindowRejection::Expired
            }
        );
        assert!(ready(&db, &f, "query-a", 10));
        sm.qualification_records().await.unwrap();

        drop(sm);
        drop(db);
        let (db, sm) = fixture.reopen().await;
        let sm = sm.unwrap();
        assert_eq!(
            receipt(submit(&mut f, &db, &sm, b"open", id.clone(), open, 11, 90).await),
            opened
        );
        assert_eq!(
            receipt(
                submit(
                    &mut f,
                    &db,
                    &sm,
                    b"close",
                    id.clone(),
                    expected.clone(),
                    11,
                    90
                )
                .await
            ),
            closed
        );
        assert_eq!(
            rejected(
                submit(
                    &mut f,
                    &db,
                    &sm,
                    b"close",
                    id.clone(),
                    close(revision + 1),
                    11,
                    90
                )
                .await
            ),
            TaskWindowRejection::Conflict
        );
        assert_eq!(
            rejected(submit(&mut f, &db, &sm, b"other", id.clone(), expected, 11, 90).await),
            TaskWindowRejection::WindowClosed
        );
        assert_eq!(budget_from_db(&db), budget);
        assert_eq!(root_from_db(&db, &id), withdrawn);
        let retired = f
            .operation(
                &db,
                &sm,
                b"retire",
                "query-a",
                ExecutionAction::Retire { old },
                12,
                90,
            )
            .await;
        assert!(granted(&retired).2);
        let admitted = f
            .operation(&db, &sm, b"next", "query-b", request("tenant-a"), 13, 90)
            .await;
        assert!(!granted(&admitted).2);
        sm.qualification_records().await.unwrap();
    }
}

#[tokio::test]
async fn close_empty_cannot_erase_a_prior_reservation_even_if_no_credit_remains() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let grant = f
        .operation(&db, &sm, b"grant", "query-a", request("tenant-a"), 4, 90)
        .await;
    let owner = owner_fence(&granted(&grant).0);
    let id = open_window(
        &mut f, &db, &sm, &owner, "query-a", "reserved", 2, 2, 4, 10, 5,
    )
    .await;
    let opened_revision = root_from_db(&db, &id).opened_revision;
    let empty = TaskWindowAction::CloseEmpty {
        owner_fence: owner.clone(),
        opened_revision,
    };
    let reserve = reserve_action(
        &owner,
        1,
        TaskWindowSinkContract::ExternalWrites,
        [42; 16],
        1,
    );
    receipt(submit(&mut f, &db, &sm, b"reserve", id.clone(), reserve, 6, 90).await);
    assert_eq!(
        rejected(
            submit(
                &mut f,
                &db,
                &sm,
                b"late-close",
                id.clone(),
                empty.clone(),
                7,
                90
            )
            .await
        ),
        TaskWindowRejection::Conflict
    );
    let cancel = TaskWindowAction::Cancel {
        owner_fence: owner,
        slot_index: 1,
        attempt_number: 1,
        attempt_id: [42; 16],
        request_checksum: [0; 32],
        cancel_window: false,
        proven_drain: false,
        drain_proof_sha256: None,
    };
    let cancelled = receipt(submit(&mut f, &db, &sm, b"cancel", id.clone(), cancel, 8, 90).await);
    assert_eq!(cancelled.credits_used, 0);
    let before = root_from_db(&db, &id);
    assert_eq!(
        rejected(
            submit(
                &mut f,
                &db,
                &sm,
                b"expired-close",
                id.clone(),
                empty,
                11,
                90
            )
            .await
        ),
        TaskWindowRejection::Conflict
    );
    assert_eq!(root_from_db(&db, &id), before);
    assert!(!ready(&db, &f, "query-a", 11));
    sm.qualification_records().await.unwrap();
}

#[tokio::test]
async fn grant_replays_exact_tenant_publication_revision_without_changing_anchor() {
    use meta_protocol::source::materialization::MaterializationCell;
    use meta_storage::{AtomicBatch, CommitOutcome};
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let revision = f.root.next_index - 1;
    let g = generation(&db);
    let clock = MaterializationCell::Clock("tenant-a".into());
    let mut batch = AtomicBatch::new(fixture.batch);
    batch
        .put(
            Family::State,
            &clock.key(g).unwrap(),
            &clock.encode(revision).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let response = f
        .operation(
            &db,
            &sm,
            b"grant-cut",
            "query-a",
            request("tenant-a"),
            4,
            90,
        )
        .await;
    let TypedResponse::ExecutionOwner(receipt) = &response else {
        panic!("expected owner grant: {response:?}");
    };
    let ExecutionOwnerOutcome::Anchor {
        anchor,
        publication_revision,
        ..
    } = &receipt.outcome
    else {
        panic!("expected tenant anchor");
    };
    assert_eq!(*publication_revision, Some(revision));
    let key = state::authoritative_anchor_key(g, "query-a").unwrap();
    let raw = db
        .read_view()
        .unwrap()
        .read(Family::State, &key)
        .unwrap()
        .unwrap();
    let (_, current) = state::AnchorState::decode(&raw).unwrap();
    assert_eq!(&current.anchor, anchor);
    drop(sm);
    drop(db);
    let (db, sm) = fixture.reopen().await;
    let sm = sm.unwrap();
    let replay = f
        .operation(
            &db,
            &sm,
            b"grant-cut",
            "query-a",
            request("tenant-a"),
            5,
            90,
        )
        .await;
    assert_eq!(response, replay);
}

/// Lose admission at the storage boundary after every condition has been checked.
/// Neither a reservation nor its retirement can partially update the tenant index.
fn refuse_slot_commit(
    fixture: &Fixture,
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    command: TypedCommand,
) {
    use meta_state_machine::{plan, ApplyInput, PlanContext};
    use meta_storage::GroupError;
    let entry = PersistedEntry {
        log_id: PersistedLogId {
            term: 1,
            node_id: 1,
            index: f.root.next_index,
        },
        body: EntryBody::Normal(command),
    };
    let context = PlanContext {
        batch: fixture.batch,
        provider: Some(&fixture.crypto),
        placement: Some(&fixture.placement),
        snapshot: None,
    };
    let (result, batch) = plan(
        ApplyInput::Entry(&entry),
        &db.read_view().unwrap(),
        &context,
    )
    .unwrap()
    .into_apply()
    .unwrap();
    granted(&result);
    let blocked = crate::replica::apply::commit_planned_checked(db, batch, || {
        Err(GroupError::CommitAdmissionRejected)
    });
    assert!(matches!(blocked, Err(GroupError::CommitAdmissionRejected)));
}

#[tokio::test]
async fn storage_rejection_cannot_split_slot_and_anchor_on_grant_or_retirement() {
    use meta_protocol::execution::tenant::QuerySlot;
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let g = generation(&db);
    let id = "query-a";
    let tenant = "tenant-a";
    let key = state::authoritative_anchor_key(g, id).unwrap();
    let slot = QuerySlot {
        tenant_id: tenant.into(),
        execution_id: id.into(),
    }
    .key(g)
    .unwrap();
    let read = |family, key: &[u8]| db.read_view().unwrap().read(family, key).unwrap();
    refuse_slot_commit(
        &fixture,
        &db,
        &f,
        f.command(&db, b"grant", id, request(tenant), 4, 90),
    );
    assert!(read(Family::State, &key).is_none());
    assert!(read(Family::Auxiliary, &slot).is_none());
    let acquire = f
        .operation(&db, &sm, b"grant", id, request(tenant), 4, 90)
        .await;
    let (_, old, _) = granted(&acquire);
    let original = read(Family::Auxiliary, &slot).unwrap();
    refusal(
        f.operation(&db, &sm, b"full", "denied", request(tenant), 5, 90)
            .await,
        Reject::TenantCapacity,
    );
    assert!(read(
        Family::State,
        &state::authoritative_anchor_key(g, "denied").unwrap()
    )
    .is_none());
    let yielded = f
        .operation(
            &db,
            &sm,
            b"yield",
            id,
            ExecutionAction::Yield { old: old.clone() },
            6,
            90,
        )
        .await;
    let (_, lost, _) = granted(&yielded);
    let takeover = f
        .operation(
            &db,
            &sm,
            b"replace",
            id,
            ExecutionAction::ReplaceExpired {
                old: lost,
                lease_millis: 50_000,
            },
            7,
            90,
        )
        .await;
    let (_, replacement, _) = granted(&takeover);
    assert!(replacement.token > old.token);
    refusal(
        f.operation(
            &db,
            &sm,
            b"stale",
            id,
            ExecutionAction::Retire { old },
            8,
            90,
        )
        .await,
        Reject::Conflict,
    );
    let current = read(Family::State, &key).unwrap();
    let retire = ExecutionAction::Retire { old: replacement };
    refuse_slot_commit(
        &fixture,
        &db,
        &f,
        f.command(&db, b"retire", id, retire.clone(), 9, 90),
    );
    assert_eq!(read(Family::State, &key).unwrap(), current);
    assert_eq!(read(Family::Auxiliary, &slot).unwrap(), original);
    let retired = f.operation(&db, &sm, b"retire", id, retire, 9, 90).await;
    assert!(granted(&retired).2);
    assert!(read(Family::Auxiliary, &slot).is_none());
    assert!(
        state::AnchorState::decode(&read(Family::State, &key).unwrap())
            .unwrap()
            .1
            .retired
    );
}
