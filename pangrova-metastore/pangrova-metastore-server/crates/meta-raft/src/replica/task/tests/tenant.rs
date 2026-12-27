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
