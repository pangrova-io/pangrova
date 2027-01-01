use super::*;
use meta_protocol::{
    command::MetaScopeRoute,
    coordinator::{self, CoordinatorFence},
    execution::owner::{
        expiry_range, validate_relative_record, window_storage_bytes, ExecutionExpiryIndex,
        ExecutionOwnerCommand, ExecutionProtection, ExecutionReadWindow, ExecutionReadWindowIndex,
        ExecutionRelativeValue, ExpectedExecution,
    },
    root::{anchor::ROOT_RECOVERY_EXECUTION_ID, directory::EXECUTION_OWNER_SCOPE},
};

const DOMAIN: &str = "12345678-1234-4234-9234-123456789abc";

fn t(v: i64) -> InstantValue {
    InstantValue {
        epoch_second: v,
        nano: 0,
    }
}

fn budget() -> ExecutionOwnerBudget {
    ExecutionOwnerBudget {
        max_journal_records: 8,
        max_journal_bytes: 262144,
        max_journal_event_bytes: 1048576,
        journal_records: 0,
        journal_bytes: 0,
        journal_reserved_bytes: 0,
        max_task_windows: 0,
        max_task_window_slots: 0,
        max_task_window_credits: 0,
        task_windows: 0,
        task_window_slots: 0,
        task_window_credits: 0,
        released_task_records: 0,
        table_terms: 0,
        max_anchors: 8,
        max_protections: 16,
        max_windows: 32,
        max_windows_per_execution: 4,
        max_bytes: 1024 * 1024,
        max_lease_millis: 10000,
        anchors: 0,
        protections: 0,
        windows: 0,
        bytes: 0,
    }
}

fn receipt_budget() -> state::ReceiptBudget {
    state::ReceiptBudget {
        max_roster_anchors: 3,
        max_receipt_payload: 32768,
        max_count: 4,
        max_bytes: 65536,
        used_count: 0,
        used_bytes: 0,
        reserved_count: 0,
        reserved_bytes: 0,
    }
}

fn intent(owner: &str, action: ExecutionAction) -> ExecutionOwnerIntent {
    ExecutionOwnerIntent {
        operation_id: b"op".to_vec(),
        execution_id: "execution".into(),
        owner: CoordinatorFence {
            identity: coordinator::CoordinatorIdentity {
                coordinator_id: owner.into(),
                incarnation: "inc".into(),
            },
            generation: 1,
            token: 1,
        },
        absolute_deadline: t(100),
        action,
    }
}

#[test]
fn authenticated_bulk_renewal_original_complete_roster_no_expired_revival() {
    let mut cmd = intent("owner", ExecutionAction::RenewOwned { lease_millis: 3000 });
    cmd.execution_id.clear();
    let route = MetaScopeRoute {
        cluster_incarnation: b"c".to_vec(),
        group_id: b"g".to_vec(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let wire = ExecutionOwnerCommand::from_intent(&cmd, route, [7; 32], 1, t(10), 1, None).unwrap();
    let encoded = wire.encode_payload(65536).unwrap();
    assert_eq!(
        ExecutionOwnerCommand::decode_payload(&encoded, 1, 65536).unwrap(),
        wire
    );
    let mut wrong = cmd.clone();
    wrong.execution_id = "foreign".into();
    assert!(wrong.digest().is_err());
    let mut policy = budget();
    policy.anchors = 3;
    policy.protections = 3;
    policy.bytes = 300;
    let rb = receipt_budget();
    let anchor = |name: &str, token: i64, expiry: i64| AnchorState {
        publication_revision: None,
        shuffle_sealed: false,
        anchor: AnchorReceipt {
            execution_id: name.into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: token,
            acquired_at: t(1),
            expires_at: t(expiry),
        },
        version: 7,
        recovery_drain_state: 1,
        retired: false,
        query_tenant: None,
        coordinator_work: None,
        quality_parent: None,
    };
    let mut roster = vec![
        (
            anchor("a", 1, 11),
            OwnerIndex {
                token: 1,
                version: 7,
            },
        ),
        (
            anchor("b", 2, 10),
            OwnerIndex {
                token: 2,
                version: 7,
            },
        ),
        (
            anchor("c", 3, 20),
            OwnerIndex {
                token: 3,
                version: 7,
            },
        ),
    ];
    let h = ExecutionTokenHighwater { last_issued: 3 };
    let planned = plan_owned_leases(&cmd, t(10), 8, &roster, h, policy, rb).unwrap();
    assert_eq!(planned.changed.len(), 2);
    assert_eq!(planned.changed[0].anchor.expires_at, t(13));
    assert_eq!(planned.changed[0].version, 8);
    assert_eq!(planned.changed[0].recovery_drain_state, 1);
    assert_eq!(planned.changed[1].anchor.execution_id, "c");
    assert!(
        matches!(&planned.receipt.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.len()==2&&anchors[0].execution_id=="a")
    );
    let raw = planned.receipt.encode(32768).unwrap();
    assert_eq!(
        ExecutionOwnerReceipt::decode(&raw, 32768, 3).unwrap(),
        planned.receipt
    );
    assert!(ExecutionOwnerReceipt::decode(&raw, 32768, 1).is_err());
    let small = state::ReceiptBudget {
        max_roster_anchors: 2,
        ..rb
    };
    let capped = plan_owned_leases(&cmd, t(10), 8, &roster, h, policy, small).unwrap();
    assert!(
        capped.changed.is_empty()
            && capped.receipt.outcome == ExecutionOwnerOutcome::OwnedLeaseCapacity
    );
    let empty = plan_owned_leases(&cmd, t(10), 8, &[], h, policy, rb).unwrap();
    assert_eq!(empty.receipt.owner, cmd.owner);
    assert!(
        matches!(&empty.receipt.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.is_empty())
    );
    let mut yielding = cmd.clone();
    yielding.action = ExecutionAction::YieldOwned;
    let yielded = plan_owned_leases(&yielding, t(10), 8, &roster, h, policy, rb).unwrap();
    assert_eq!(
        yielded.receipt.outcome,
        ExecutionOwnerOutcome::YieldedOwned { count: 2 }
    );
    assert!(yielded
        .changed
        .iter()
        .all(|a| a.anchor.expires_at == t(10) && a.version == 8));
    assert_eq!(yielded.changed[0].anchor.fencing_token, 1);
    assert!(yielded.receipt.require_replay(&yielding).is_ok());
    assert!(yielded.receipt.require_replay(&cmd).is_err());
    let raw = yielded.receipt.encode(32768).unwrap();
    assert_eq!(
        ExecutionOwnerReceipt::decode(&raw, 32768, 2).unwrap(),
        yielded.receipt
    );
    assert!(ExecutionOwnerReceipt::decode(&raw, 32768, 1).is_err());

    let mut root = roster[0].clone();
    root.0.anchor.execution_id = ROOT_RECOVERY_EXECUTION_ID.into();
    assert!(matches!(
        plan_owned_leases(&cmd, t(10), 8, &[root], h, policy, rb),
        Err(CodecError::Inconsistent)
    ));
    roster[0].1.version = 6;
    assert!(plan_owned_leases(&cmd, t(10), 8, &roster, h, policy, rb).is_err());
}

#[test]
fn global_token_never_reuses_and_exact_expired_recovery_keeps_custody() {
    let empty = WindowProof::verify("execution", None, &[], 4).unwrap();
    let (global, root) = ExecutionTokenHighwater::initial().issue().unwrap();
    assert_eq!(root, 1);
    let first = plan(
        &intent("a", ExecutionAction::AcquireFresh { lease_millis: 2000 }),
        t(10),
        None,
        None,
        &empty,
        global,
        budget(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(first.anchor.anchor.fencing_token, 2);
    let mut old = first.anchor.clone();
    old.version = 2;
    old.query_tenant = Some("tenant".into());
    old.coordinator_work = Some(CoordinatorWork {
        token: 2,
        domain_id: DOMAIN.into(),
        incarnation_id: old.anchor.owner_incarnation.clone(),
        exited: false,
    });
    let expected = ExpectedExecution {
        owner_id: "a".into(),
        owner_incarnation: "inc".into(),
        token: 2,
        version: old.version,
    };
    let claim = intent(
        "b",
        ExecutionAction::ReplaceExpired {
            old: expected.clone(),
            lease_millis: 1000,
        },
    );
    let index = OwnerIndex {
        token: 2,
        version: old.version,
    };
    assert!(matches!(
        plan(
            &claim,
            t(12),
            Some(&old),
            Some(index),
            &empty,
            first.token,
            budget()
        )
        .unwrap(),
        Err(ExecutionOwnerRejection::Protected)
    ));
    old.coordinator_work.as_mut().unwrap().exited = true;
    let live = ExecutionReadWindow {
        read_id: [1; 16],
        execution_id: "execution".into(),
        protected_until: t(13),
    };
    let ix = ExecutionReadWindowIndex::for_window(&live, 5).unwrap();
    let mut protection = ExecutionProtection::empty("execution".into()).unwrap();
    protection.windows = 1;
    protection.bytes = window_storage_bytes(1, &live, 5).unwrap();
    protection.maximum = Some(t(13));
    let proof = WindowProof::verify(
        "execution",
        Some(&protection),
        &[(5, live.clone(), ix.clone())],
        4,
    )
    .unwrap();
    assert!(matches!(
        plan(
            &claim,
            t(12),
            Some(&old),
            Some(index),
            &proof,
            first.token,
            budget()
        )
        .unwrap(),
        Err(ExecutionOwnerRejection::Protected)
    ));
    assert!(matches!(
        plan(
            &claim,
            t(13),
            Some(&old),
            Some(index),
            &proof,
            first.token,
            budget()
        )
        .unwrap(),
        Err(ExecutionOwnerRejection::Protected)
    ));
    let replaced = plan(
        &claim,
        t(13),
        Some(&old),
        Some(index),
        &empty,
        first.token,
        budget(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(replaced.anchor.anchor.fencing_token, 3);
    assert_eq!(replaced.anchor.recovery_drain_state, 1);
    assert_eq!(replaced.anchor.coordinator_work, old.coordinator_work);
    let work = replaced.anchor.coordinator_work.as_ref().unwrap();
    assert_eq!(work.token, 2);
    assert!(work.exited);
    assert!(WindowProof::verify("execution", Some(&protection), &[], 4).is_err());
    assert!(WindowProof::verify("execution", None, &[(5, live, ix)], 4).is_err());
    assert_eq!(
        ExecutionTokenHighwater::decode(&replaced.token.encode(6).unwrap()).unwrap(),
        (6, replaced.token)
    );
    assert!(ExecutionTokenHighwater {
        last_issued: i64::MAX
    }
    .issue()
    .is_err());
}

#[test]
fn expiry_index_requires_positive_window_and_work_drain_and_exact_pair_revision() {
    let proof = WindowProof::verify("execution", None, &[], 4).unwrap();
    let first = plan(
        &intent("a", ExecutionAction::AcquireFresh { lease_millis: 2000 }),
        t(10),
        None,
        None,
        &proof,
        ExecutionTokenHighwater::initial(),
        budget(),
    )
    .unwrap()
    .unwrap();
    let a = first.anchor;
    let p = proof.summary().clone();
    let idx = ExecutionExpiryIndex::for_selected(&a, 2, &p, 1)
        .unwrap()
        .unwrap();
    let raw = idx.encode().unwrap();
    assert_eq!(ExecutionExpiryIndex::decode(&raw).unwrap(), idx);
    let key = idx.key(7).unwrap();
    let (lo, hi) = expiry_range(7, t(12)).unwrap();
    assert!(key >= lo && key < hi);
    assert!(key >= expiry_range(7, t(11)).unwrap().1);
    assert!(idx.require(&a, 1, &p, 1).is_err());
    let mut blocked = a.clone();
    blocked.version = 2;
    blocked.query_tenant = Some("tenant".into());
    blocked.coordinator_work = Some(CoordinatorWork {
        token: 1,
        domain_id: DOMAIN.into(),
        incarnation_id: blocked.anchor.owner_incarnation.clone(),
        exited: false,
    });
    assert!(ExecutionExpiryIndex::for_selected(&blocked, 3, &p, 1)
        .unwrap()
        .is_none());
    blocked.coordinator_work.as_mut().unwrap().exited = true;
    assert!(ExecutionExpiryIndex::for_selected(&blocked, 4, &p, 1)
        .unwrap()
        .is_some());
    let held = ExecutionProtection {
        windows: 1,
        bytes: 10,
        maximum: Some(t(1)),
        ..p
    };
    assert!(ExecutionExpiryIndex::for_selected(&blocked, 4, &held, 5)
        .unwrap()
        .is_none());
    assert!(matches!(
        validate_relative_record(true, &key[9..], &raw)
            .unwrap()
            .value,
        ExecutionRelativeValue::ExpiryIndex(_)
    ));
    assert!(validate_relative_record(false, &key[9..], &raw).is_err());
}

#[test]
fn original_windows_survive_missing_anchor_and_preserve_same_read_id() {
    let w = ExecutionReadWindow {
        read_id: [2; 16],
        execution_id: "execution".into(),
        protected_until: t(10),
    };
    let mut changed = w.clone();
    changed.protected_until = t(9);
    assert_eq!(w.extend(&changed).unwrap(), w);
    changed.execution_id = "other".into();
    assert!(w.extend(&changed).is_err());
    let i = ExecutionReadWindowIndex::for_window(&w, 2).unwrap();
    let mut s = ExecutionProtection::empty("execution".into()).unwrap();
    s.windows = 1;
    s.bytes = window_storage_bytes(1, &w, 2).unwrap();
    s.maximum = Some(t(10));
    let proof =
        WindowProof::verify("execution", Some(&s), &[(2, w.clone(), i.clone())], 4).unwrap();
    let c = intent("a", ExecutionAction::AcquireFresh { lease_millis: 1000 });
    assert!(matches!(
        plan(
            &c,
            t(9),
            None,
            None,
            &proof,
            ExecutionTokenHighwater::initial(),
            budget()
        )
        .unwrap(),
        Err(ExecutionOwnerRejection::Protected)
    ));
    assert!(matches!(
        plan(
            &c,
            t(10),
            None,
            None,
            &proof,
            ExecutionTokenHighwater::initial(),
            budget()
        )
        .unwrap(),
        Err(ExecutionOwnerRejection::Protected)
    ));
    let drained = WindowProof::verify("execution", None, &[], 4).unwrap();
    assert!(plan(
        &c,
        t(10),
        None,
        None,
        &drained,
        ExecutionTokenHighwater::initial(),
        budget()
    )
    .unwrap()
    .is_ok());
    assert_eq!(
        ExecutionReadWindowIndex::decode(&i.encode(2).unwrap()).unwrap(),
        (2, i)
    );
    assert_eq!(
        ExecutionProtection::decode(&s.encode(3).unwrap()).unwrap(),
        (3, s)
    );
}

fn tenant_grant() -> ExecutionPlan {
    plan(
        &intent(
            "a",
            ExecutionAction::AcquireTenant {
                lease_millis: 2000,
                tenant_id: "tenant-a".into(),
                max_concurrent_queries: 1,
            },
        ),
        t(10),
        None,
        None,
        &WindowProof::verify("execution", None, &[], 4).unwrap(),
        ExecutionTokenHighwater::initial(),
        budget(),
    )
    .unwrap()
    .unwrap()
}

fn expected_owner(current: &ExecutionPlan) -> ExpectedExecution {
    let grant = &current.anchor.anchor;
    ExpectedExecution {
        owner_id: grant.owner_id.clone(),
        owner_incarnation: grant.owner_incarnation.clone(),
        token: grant.fencing_token,
        version: current.anchor.version,
    }
}

fn change(
    current: &ExecutionPlan,
    action: ExecutionAction,
    now: i64,
) -> Result<ExecutionPlan, ExecutionOwnerRejection> {
    plan(
        &intent("a", action),
        t(now),
        Some(&current.anchor),
        Some(OwnerIndex {
            token: current.anchor.anchor.fencing_token,
            version: current.anchor.version,
        }),
        &WindowProof::verify("execution", None, &[], 4).unwrap(),
        current.token,
        budget(),
    )
    .unwrap()
}

fn seal_shuffle(current: &ExecutionPlan) -> ExecutionAction {
    ExecutionAction::SealShuffle {
        old: expected_owner(current),
    }
}

#[test]
fn shuffle_seal_preserves_the_original_tenant_publication_and_fence() {
    let mut acquired = tenant_grant();
    acquired.anchor.publication_revision = Some(7);
    assert!(!acquired.anchor.shuffle_sealed);
    let sealed = change(&acquired, seal_shuffle(&acquired), 11).unwrap();
    let mut expected = acquired.anchor.clone();
    expected.shuffle_sealed = true;
    expected.version += 1;
    assert_eq!(sealed.anchor, expected);
    assert_eq!(sealed.token, acquired.token);
    assert!(!sealed.allocated);
    let bytes = sealed.anchor.encode(10).unwrap();
    assert_eq!(AnchorState::decode(&bytes).unwrap(), (10, expected));
    assert!(sealed.anchor.encode(7).is_err());
    assert!(matches!(
        change(&sealed, seal_shuffle(&acquired), 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
}

#[test]
fn shuffle_seal_rejects_expiry_replacement_and_retirement() {
    let mut acquired = tenant_grant();
    acquired.anchor.publication_revision = Some(7);
    for now in [9, 12, 13] {
        assert!(matches!(
            change(&acquired, seal_shuffle(&acquired), now),
            Err(ExecutionOwnerRejection::Conflict)
        ));
    }
    let mut wrong = expected_owner(&acquired);
    wrong.token += 1;
    assert!(matches!(
        change(&acquired, ExecutionAction::SealShuffle { old: wrong }, 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
    // An internally consistent request from the old process cannot seal its successor.
    let previous = seal_shuffle(&acquired);
    acquired.anchor.anchor.owner_incarnation = "replacement".into();
    assert!(matches!(
        change(&acquired, previous, 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
    acquired.anchor.anchor.owner_incarnation = "inc".into();
    let retired = change(
        &acquired,
        ExecutionAction::Retire { old: expected_owner(&acquired) },
        11,
    )
    .unwrap();
    assert!(matches!(
        change(&retired, seal_shuffle(&retired), 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
}

#[test]
fn shuffle_recovery_requires_positive_window_drain_even_after_window_expiry() {
    let mut acquired = tenant_grant();
    acquired.anchor.publication_revision = Some(7);
    let successor = change(
        &acquired,
        ExecutionAction::ReplaceExpired { old: expected_owner(&acquired), lease_millis: 2000 },
        12,
    )
    .unwrap();
    assert_eq!(successor.anchor.recovery_drain_state, 1);
    let window = ExecutionReadWindow {
        execution_id: "execution".into(),
        protected_until: t(13),
        read_id: [1; 16],
    };
    let index = ExecutionReadWindowIndex::for_window(&window, 10).unwrap();
    let mut held = ExecutionProtection::empty("execution".into()).unwrap();
    held.windows = 1;
    held.maximum = Some(t(13));
    held.bytes = window_storage_bytes(1, &window, 10).unwrap();
    let proof = WindowProof::verify("execution", Some(&held), &[(10, window, index)], 4).unwrap();
    let blocked = plan(
        &intent("a", seal_shuffle(&successor)),
        t(13),
        Some(&successor.anchor),
        Some(OwnerIndex {
            token: successor.anchor.anchor.fencing_token,
            version: successor.anchor.version,
        }),
        &proof,
        successor.token,
        budget(),
    )
    .unwrap();
    assert!(matches!(blocked, Err(ExecutionOwnerRejection::Protected)));
    let sealed = change(&successor, seal_shuffle(&successor), 13).unwrap();
    assert!(sealed.anchor.shuffle_sealed);
    assert_eq!(sealed.anchor.publication_revision, Some(7));
    assert_eq!(sealed.anchor.version, successor.anchor.version + 1);
    assert_eq!(sealed.anchor.recovery_drain_state, 1);
    assert_eq!(sealed.token, successor.token);
}

fn reserve_work(current: &ExecutionPlan) -> ExecutionAction {
    ExecutionAction::ReserveCoordinatorWork {
        old: expected_owner(current),
        domain_id: DOMAIN.into(),
    }
}

fn exit_work(current: &ExecutionPlan) -> ExecutionAction {
    ExecutionAction::ExitCoordinatorWork {
        old: expected_owner(current),
        domain_id: DOMAIN.into(),
    }
}

#[test]
fn work_blocks_retirement_until_exact_exit_and_never_allocates_a_fence() {
    let acquired = tenant_grant();
    let reserved = change(&acquired, reserve_work(&acquired), 11).unwrap();
    assert!(!reserved.allocated);
    assert_eq!(reserved.token, acquired.token);
    let mut expected = acquired.anchor.clone();
    expected.version += 1;
    expected.coordinator_work = Some(CoordinatorWork {
        token: expected.anchor.fencing_token,
        domain_id: DOMAIN.into(),
        incarnation_id: "inc".into(),
        exited: false,
    });
    assert_eq!(reserved.anchor, expected);
    assert!(reserved.anchor.coordinator_work_pending());
    let protection = ExecutionProtection::empty("execution".into()).unwrap();
    assert!(
        ExecutionExpiryIndex::for_selected(&reserved.anchor, 2, &protection, 1)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        change(
            &reserved,
            ExecutionAction::Retire {
                old: expected_owner(&reserved)
            },
            11
        ),
        Err(ExecutionOwnerRejection::Protected)
    ));
    let joined = change(&reserved, exit_work(&reserved), 11).unwrap();
    expected.version += 1;
    expected.coordinator_work.as_mut().unwrap().exited = true;
    assert_eq!(joined.anchor, expected);
    assert_eq!(joined.token, acquired.token);
    assert!(!joined.allocated);
    assert!(!joined.anchor.coordinator_work_pending());
    assert!(matches!(
        change(&joined, reserve_work(&joined), 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
    let expiry = ExecutionExpiryIndex::for_selected(&joined.anchor, 3, &protection, 1)
        .unwrap()
        .unwrap();
    assert_eq!(expiry.eligible_after, t(12));
    let retired = change(
        &joined,
        ExecutionAction::Retire {
            old: expected_owner(&joined),
        },
        11,
    )
    .unwrap();
    assert!(retired.anchor.retired);
    assert_eq!(
        retired.anchor.coordinator_work,
        joined.anchor.coordinator_work
    );
}

#[test]
fn work_reservation_requires_the_original_live_undrained_grant() {
    let mut acquired = tenant_grant();
    for now in [9, 12, 13] {
        assert!(matches!(
            change(&acquired, reserve_work(&acquired), now),
            Err(ExecutionOwnerRejection::Conflict)
        ));
    }
    assert!(matches!(
        change(&acquired, exit_work(&acquired), 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
    let mut stale = expected_owner(&acquired);
    stale.version += 1;
    let mut wrong = expected_owner(&acquired);
    wrong.token += 1;
    for old in [stale, wrong] {
        assert!(matches!(
            change(
                &acquired,
                ExecutionAction::ReserveCoordinatorWork {
                    old,
                    domain_id: DOMAIN.into(),
                },
                11
            ),
            Err(ExecutionOwnerRejection::Conflict)
        ));
    }
    acquired.anchor.recovery_drain_state = 1;
    assert!(matches!(
        change(&acquired, reserve_work(&acquired), 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
    acquired.anchor.recovery_drain_state = 0;
    acquired.anchor.query_tenant = None;
    assert!(matches!(
        change(&acquired, reserve_work(&acquired), 11),
        Err(ExecutionOwnerRejection::PermissionDenied)
    ));
    let mut replaced = tenant_grant();
    let stale = reserve_work(&replaced);
    replaced.anchor.anchor.owner_incarnation = "other-process".into();
    assert!(matches!(
        change(&replaced, stale, 11),
        Err(ExecutionOwnerRejection::Conflict)
    ));
}

#[test]
fn concurrent_renewal_preserves_work_and_fences_the_previous_exit_version() {
    let acquired = tenant_grant();
    let mut reserved = change(&acquired, reserve_work(&acquired), 11).unwrap();
    let stale_exit = exit_work(&reserved);
    let mut cmd = intent("a", ExecutionAction::RenewOwned { lease_millis: 3000 });
    cmd.execution_id.clear();
    let index = OwnerIndex {
        token: reserved.anchor.anchor.fencing_token,
        version: reserved.anchor.version,
    };
    let policy = ExecutionOwnerBudget {
        anchors: 1,
        protections: 1,
        bytes: 300,
        ..budget()
    };
    let renewal = plan_owned_leases(
        &cmd,
        t(11),
        4,
        &[(reserved.anchor.clone(), index)],
        reserved.token,
        policy,
        receipt_budget(),
    )
    .unwrap();
    assert_eq!(renewal.changed.len(), 1);
    let renewed = &renewal.changed[0];
    assert_eq!(renewed.coordinator_work, reserved.anchor.coordinator_work);
    assert_eq!(renewed.version, reserved.anchor.version + 1);
    assert_eq!(renewed.anchor.expires_at, t(14));
    reserved.anchor = renewed.clone();
    assert!(matches!(
        change(&reserved, stale_exit, 12),
        Err(ExecutionOwnerRejection::Conflict)
    ));
    let exited = change(&reserved, exit_work(&reserved), 12).unwrap();
    assert_eq!(exited.anchor.anchor, renewed.anchor);
    assert!(exited.anchor.coordinator_work.as_ref().unwrap().exited);
}

#[test]
fn only_exact_work_can_exit_after_expiry_without_reviving_the_lease() {
    let acquired = tenant_grant();
    let reserved = change(&acquired, reserve_work(&acquired), 11).unwrap();
    let wrong_domain = ExecutionAction::ExitCoordinatorWork {
        old: expected_owner(&reserved),
        domain_id: "12345678-1234-4234-9234-123456789abd".into(),
    };
    for action in [reserve_work(&reserved), exit_work(&acquired), wrong_domain] {
        assert!(matches!(
            change(&reserved, action, 11),
            Err(ExecutionOwnerRejection::Conflict)
        ));
    }
    for now in [12, 13] {
        let exited = change(&reserved, exit_work(&reserved), now).unwrap();
        assert_eq!(exited.anchor.anchor, acquired.anchor.anchor);
        assert!(exited.anchor.coordinator_work.as_ref().unwrap().exited);
        assert!(!exited.anchor.retired);
        assert!(matches!(
            change(&exited, exit_work(&exited), now),
            Err(ExecutionOwnerRejection::Conflict)
        ));
        assert!(matches!(
            change(
                &exited,
                ExecutionAction::Retire {
                    old: expected_owner(&exited)
                },
                now
            ),
            Err(ExecutionOwnerRejection::Conflict)
        ));
    }
}

#[test]
fn ownership_requires_a_valid_intent_and_the_same_execution_proof() {
    let proof = WindowProof::verify("other", None, &[], 4).unwrap();
    let mut command = intent("a", ExecutionAction::AcquireFresh { lease_millis: 2000 });
    let check = |intent: &ExecutionOwnerIntent| {
        plan(
            intent,
            t(10),
            None,
            None,
            &proof,
            ExecutionTokenHighwater::initial(),
            budget(),
        )
    };
    assert!(matches!(
        check(&command),
        Ok(Err(ExecutionOwnerRejection::Conflict))
    ));
    command.operation_id.clear();
    assert!(check(&command).is_err());
}

#[test]
fn exact_incarnation_recovery_only_retires_after_expiry_and_all_windows_close() {
    let acquired = tenant_grant();
    let reserved = change(&acquired, reserve_work(&acquired), 11).unwrap();
    let mut recovery = intent(
        "a",
        ExecutionAction::RecoverCoordinatorWork {
            old: expected_owner(&reserved),
            domain_id: DOMAIN.into(),
            reservation_operation_id: "a7c040a8-d11c-4b5e-9f48-1baab9339874".into(),
        },
    );
    assert!(recovery.validate().is_err());
    recovery.owner.identity.incarnation = "next".into();
    recovery.owner.generation += 1;
    let mut foreign = recovery.clone();
    foreign.owner.identity.coordinator_id = "b".into();
    assert!(foreign.validate().is_err());
    let attempt = |cmd: &ExecutionOwnerIntent, now, proof: &WindowProof| {
        plan(
            cmd,
            t(now),
            Some(&reserved.anchor),
            Some(OwnerIndex {
                token: reserved.anchor.anchor.fencing_token,
                version: reserved.anchor.version,
            }),
            proof,
            reserved.token,
            budget(),
        )
        .unwrap()
    };
    let empty = WindowProof::verify("execution", None, &[], 4).unwrap();
    assert!(matches!(attempt(&recovery, 11, &empty), Err(ExecutionOwnerRejection::Conflict)));
    let mut wrong = recovery.clone();
    if let ExecutionAction::RecoverCoordinatorWork { domain_id, .. } = &mut wrong.action {
        *domain_id = "ff345678-1234-4234-9234-123456789abc".into();
    }
    assert!(matches!(attempt(&wrong, 12, &empty), Err(ExecutionOwnerRejection::Conflict)));
    let window = ExecutionReadWindow {
        execution_id: "execution".into(),
        protected_until: t(13),
        read_id: [1; 16],
    };
    let ix = ExecutionReadWindowIndex::for_window(&window, 5).unwrap();
    let mut held = ExecutionProtection::empty("execution".into()).unwrap();
    held.windows = 1;
    held.maximum = Some(t(13));
    held.bytes = window_storage_bytes(1, &window, 5).unwrap();
    let proof = WindowProof::verify("execution", Some(&held), &[(5, window, ix)], 4).unwrap();
    assert!(matches!(attempt(&recovery, 13, &proof), Err(ExecutionOwnerRejection::Protected)));
    let result = attempt(&recovery, 13, &empty).unwrap();
    let after = &result.anchor;
    assert!(after.retired && after.coordinator_work.as_ref().unwrap().exited);
    assert_eq!(after.query_tenant, reserved.anchor.query_tenant);
    assert_eq!(after.recovery_drain_state, 2);
    assert_eq!(after.anchor.acquired_at, after.anchor.expires_at);
    assert_eq!(after.anchor.owner_incarnation, "next");
    assert!(after.anchor.fencing_token > reserved.anchor.anchor.fencing_token);
    assert_eq!(after.coordinator_work.as_ref().unwrap().token, reserved.anchor.anchor.fencing_token);
    assert!(after.encode(1).is_ok());
}
