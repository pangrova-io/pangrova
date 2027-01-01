{
    let over_worker = worker_mutate(
        &mut worker_c,
        true,
        &worker_route,
        b"worker-c-register",
        &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_c),
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&over_worker),
        wire::worker_mutation_rejected::Reason::Capacity as i32
    );

    // Stale Worker fence denial.
    let mut stale_worker_fence = fence_a.clone();
    stale_worker_fence.token += 1;
    let stale_renew = worker_mutate(
        &mut worker_a,
        false,
        &worker_route,
        b"worker-a-stale-renew",
        &w_a,
        WorkerAction::Renew {
            expected: stale_worker_fence,
            lease_millis: 60_000,
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&stale_renew),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );

    // Coordinator registration quota independent of the already-full Worker budget.
    let coord_b_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-b".into(),
            incarnation: "inc-two".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord_b_reg, None, 60_000);
    let over_coordinator = coord_mutate(
        &mut coord_b,
        &coord_route,
        coord_b_leaf,
        coord_b_rev,
        b"coord-register-b",
        d30(),
        action,
        wire_action,
    )
    .await;
    assert_eq!(
        coord_rejected(over_coordinator),
        wire::coordinator_membership_outcome::Rejection::Capacity as i32
    );
    // Stale/invalid post-retire transitions remain typed rejections; valid
    // renew proves the exhausted Coordinator budget did not poison state.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_coord = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-renew-a",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renewed_coord.lifecycle, 2);

    // Worker retirement tombstone quota: first unregister succeeds, second
    // exceeds max_retired_identities=1 and is rejected without mutation.
    let retired_a = worker_mutate(
        &mut worker_a,
        false,
        &worker_route,
        b"worker-a-unregister",
        &w_a,
        WorkerAction::Unregister {
            expected: fence_a.clone(),
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_member(&retired_a).lease.as_ref().unwrap().lifecycle,
        4
    );
    let over_retired = worker_mutate(
        &mut worker_b,
        false,
        &worker_route,
        b"worker-b-unregister",
        &w_b,
        WorkerAction::Unregister {
            expected: fence_b.clone(),
        },
        d30(),
    )
    .await;
    assert_eq!(
        worker_rejected(&over_retired),
        wire::worker_mutation_rejected::Reason::Capacity as i32
    );

    // Cross-scope isolation: Worker exhaustion does not reduce Coordinator
    // receipt/member accounting; Coordinator exhaustion did not block Workers.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_again = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-renew-after-worker",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renewed_again.lifecycle, 2);

    // ---- ExecutionOwner budget: anchors, exact replay/conflict, stale
    // authorization, bounded lease and out-of-quota rejection. ----
    let main_execution = "budget-exec-main";
    let acquire_main = ExecutionOwnerIntent {
        operation_id: b"anchor-main".to_vec(),
        execution_id: main_execution.into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    let main_receipt = execution_mutate(&mut exec_client, &execution_route, &acquire_main)
        .await
        .expect("acquire main execution anchor");
    let main_anchor = match &main_receipt.outcome {
        Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
            ownership.anchor.clone().expect("main execution anchor")
        }
        other => panic!("main anchor outcome differs: {other:?}"),
    };
    let owner_fence = live_owner_fence(&main_anchor);
    assert_eq!(owner_fence.owner_id, "coordinator-a");
    let replay_receipt = execution_mutate(&mut exec_client, &execution_route, &acquire_main)
        .await
        .expect("exact acquire replay");
    assert_eq!(replay_receipt, main_receipt);
    let mut conflicting = acquire_main.clone();
    conflicting.action = ExecutionAction::AcquireFresh {
        lease_millis: 30_000,
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &conflicting)
            .await
            .expect_err("conflicting anchor intent"),
        4
    );
    let mut stale_owner = fence1.clone();
    stale_owner.generation += 1;
    let stale_yield = ExecutionOwnerIntent {
        operation_id: b"anchor-stale-yield".to_vec(),
        execution_id: String::new(),
        owner: stale_owner,
        absolute_deadline: d30(),
        action: ExecutionAction::YieldOwned,
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &stale_yield)
            .await
            .expect_err("stale coordinator fence"),
        104,
        "stale coordinator fence must fail closed with unavailable PermissionDenied"
    );
    let impossible_lease = ExecutionOwnerIntent {
        operation_id: b"anchor-impossible-lease".to_vec(),
        execution_id: "budget-exec-impossible".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_001,
        },
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &impossible_lease)
            .await
            .expect_err("lease beyond budget"),
        6
    );
    for index in 2..=3u8 {
        let intent = ExecutionOwnerIntent {
            operation_id: format!("anchor-{index}").into_bytes(),
            execution_id: format!("budget-exec-{index}"),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: ExecutionAction::AcquireFresh {
                lease_millis: 60_000,
            },
        };
        let _ = execution_mutate(&mut exec_client, &execution_route, &intent)
            .await
            .unwrap_or_else(|error| panic!("anchor {index} failed: {error}"));
    }
    let over_anchor = ExecutionOwnerIntent {
        operation_id: b"anchor-over-quota".to_vec(),
        execution_id: "budget-exec-over".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    assert_eq!(
        execution_mutate(&mut exec_client, &execution_route, &over_anchor)
            .await
            .expect_err("anchor max_anchors quota"),
        6
    );
    let current_main =
        execution_read_ownership(&mut exec_client, &execution_route, main_execution, d30())
            .await
            .expect("read main ownership")
            .expect("main ownership present");
    assert_eq!(current_main.0.fencing_token, main_anchor.fencing_token);
    // Coordination remains usable after execution budget exhaustion.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renewed_after_exec = coord_receipt(
        coord_mutate(
            &mut coord_a,
            &coord_route,
            coord_a_leaf,
            coord_a_rev,
            b"coord-renew-after-exec",
            d30(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renewed_after_exec.lifecycle, 2);

    // ---- TaskWindow quota/admission semantics. ----
    let scope_fence = TaskWindowScopeFence::from_route(&execution_route).unwrap();
    let stale_identity = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"stale-owner-fence".to_vec(),
        attempt_number: 1,
    };
    let mut bad_owner = owner_fence.clone();
    bad_owner.fencing_token += 1;
    let stale_owner_intent = TaskWindowIntent {
        operation_id: b"tw-stale-owner".to_vec(),
        identity: stale_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Open {
            owner_fence: bad_owner,
            scope_fence: scope_fence.clone(),
            reserved_credits: 1,
            slot_count: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: live_window_manifest("task-window/stale"),
            expected_slots: 1,
            expires_at: shift(clock.now().unwrap(), 60),
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &stale_owner_intent)
            .await
            .err(),
        Some(5)
    );
    let stale_scope_intent = TaskWindowIntent {
        operation_id: b"tw-stale-scope".to_vec(),
        identity: stale_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Open {
            owner_fence: owner_fence.clone(),
            scope_fence: {
                let mut wrong = scope_fence.clone();
                wrong.authority_epoch += 1;
                wrong
            },
            reserved_credits: 1,
            slot_count: 1,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: live_window_manifest("task-window/stale"),
            expected_slots: 1,
            expires_at: shift(clock.now().unwrap(), 60),
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &stale_scope_intent)
            .await
            .err(),
        Some(6)
    );
    assert!(live_window_read_optional(
        &mut task_client,
        &execution_route,
        &stale_identity,
        d30()
    )
    .await
    .unwrap()
    .is_none());

    // Impossible TaskWindow action rejected by strict wire validation before
    // proposal; valid action exceeding execution budget rejects Capacity.
    let impossible_identity = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"impossible-credits".to_vec(),
        attempt_number: 1,
    };
    let impossible_action = live_open_action(
        &execution_route,
        &owner_fence,
        1,
        1,
        1_000_001,
        shift(clock.now().unwrap(), 60),
    );
    let impossible_intent = TaskWindowIntent {
        operation_id: b"tw-impossible-credits".to_vec(),
        identity: impossible_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: impossible_action,
    };
    let status =
        live_window_mutate_status(&mut task_client, &execution_route, &impossible_intent).await;
    assert_eq!(
        status
            .expect_err("invalid task window credits must fail request validation")
            .code(),
        tonic::Code::InvalidArgument
    );
    let over_quota_identity = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"over-budget-credits".to_vec(),
        attempt_number: 1,
    };
    let over_quota_intent = TaskWindowIntent {
        operation_id: b"tw-over-budget-credits".to_vec(),
        identity: over_quota_identity.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            5,
            shift(clock.now().unwrap(), 60),
        ),
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &over_quota_intent)
            .await
            .err(),
        Some(4)
    );
    assert!(live_window_read_optional(
        &mut task_client,
        &execution_route,
        &over_quota_identity,
        d30()
    )
    .await
    .unwrap()
    .is_none());

    // Window A: bounded concurrent reservations against reserved_credits=2.
    let window_a = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-a".to_vec(),
        attempt_number: 1,
    };
    let open_a = TaskWindowIntent {
        operation_id: b"tw-open-a".to_vec(),
        identity: window_a.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            4,
            4,
            2,
            shift(clock.now().unwrap(), 120),
        ),
    };
    let opened_a = live_window_mutate(&mut task_client, &execution_route, &open_a)
        .await
        .expect("open window a");
    assert_eq!(opened_a.state, 1);
    assert_eq!(opened_a.released, Some(false));
    let reserve_intents: Vec<TaskWindowIntent> = (0..4u32)
        .map(|slot| TaskWindowIntent {
            operation_id: format!("tw-reserve-a-{slot}").into_bytes(),
            identity: window_a.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(
                &owner_fence,
                slot,
                TaskWindowSinkContract::ExternalWrites,
                live_attempt_id(slot),
                1,
            ),
        })
        .collect();
    let mut concurrent_clients = Vec::new();
    for _ in 0..4 {
        concurrent_clients.push(TaskWindowClient::new(
            mtls_channel(dir, user_addrs[first_leader], "coord-a").await,
        ));
    }
    let mut reserve_tasks = tokio::task::JoinSet::new();
    for (client, intent) in concurrent_clients.into_iter().zip(reserve_intents.iter()) {
        let route = execution_route.clone();
        let intent = intent.clone();
        reserve_tasks.spawn(async move {
            let mut client = client;
            let result = live_window_mutate(&mut client, &route, &intent).await;
            (intent.operation_id.clone(), result)
        });
    }
    let mut reserved_results = Vec::new();
    while let Some(result) = reserve_tasks.join_next().await {
        reserved_results.push(result.unwrap());
    }
    assert_eq!(reserved_results.len(), 4);
    let mut successful = Vec::new();
    let mut rejected = 0usize;
    for (op, result) in &reserved_results {
        match result {
            Ok(receipt) => {
                assert!(matches!(
                    receipt.outcome,
                    Some(wire::task_window_mutation_receipt::Outcome::Reserved(_))
                ));
                successful.push((op.clone(), receipt.clone()));
            }
            Err(4) => rejected += 1,
            Err(other) => {
                panic!("unexpected concurrent reservation rejection {other} for {op:?}")
            }
        }
    }
    assert_eq!(
        successful.len(),
        2,
        "exactly reserved_credits=2 concurrent reservations may succeed"
    );
    assert_eq!(
        rejected, 2,
        "remaining concurrent reservations must fail Capacity"
    );
    let observation_a = live_window_read(&mut task_client, &execution_route, &window_a, d30())
        .await
        .expect("read window a");
    assert_eq!(observation_a.slots_reserved, Some(2));
    assert_eq!(observation_a.credits_used, Some(2));
    assert_eq!(observation_a.state, 1);
    let (winning_op, winning_receipt) = &successful[0];
    let winning_intent = reserve_intents
        .iter()
        .find(|intent| &intent.operation_id == winning_op)
        .unwrap();
    let replay_reserve = live_window_mutate(&mut task_client, &execution_route, winning_intent)
        .await
        .expect("exact reserve replay");
    assert_eq!(&replay_reserve, winning_receipt);
    let mut conflict_intent = winning_intent.clone();
    conflict_intent.operation_id = winning_op.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut conflict_intent.action {
        *attempt_id = [0x9a; 16];
    }
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route, &conflict_intent)
            .await
            .err(),
        Some(3)
    );
    let after_replay = live_window_read(&mut task_client, &execution_route, &window_a, d30())
        .await
        .expect("read after replay");
    assert_eq!(after_replay.slots_reserved, Some(2));
    assert_eq!(after_replay.credits_used, Some(2));
    // Release both reserved attempts; the final cancel closes the window and
    // returns its full task-window quota to the execution budget.
    let reserved_slots: Vec<u32> = successful
        .iter()
        .map(|(_, receipt)| match receipt.outcome.as_ref().unwrap() {
            wire::task_window_mutation_receipt::Outcome::Reserved(r) => r.slot_index.unwrap(),
            _ => unreachable!(),
        })
        .collect();
    for (index, slot) in reserved_slots.iter().enumerate() {
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-a-{slot}").into_bytes(),
            identity: window_a.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: *slot,
                attempt_number: 1,
                attempt_id: live_attempt_id(*slot),
                request_checksum: [0; 32],
                cancel_window: index + 1 == reserved_slots.len(),
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route, &cancel)
            .await
            .expect("cancel reserved window a slot");
        if index + 1 == reserved_slots.len() {
            assert_eq!(receipt.state, 3);
            assert_eq!(receipt.released, Some(true));
            assert_eq!(receipt.credits_used, Some(0));
        }
    }

    // Window B: dispatched PureIdempotent replacement holds superseded credit
    // until exact proven drain settles it (the S27 quota-release bug fix).
    let window_b = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-b".to_vec(),
        attempt_number: 1,
    };
    let open_b = TaskWindowIntent {
        operation_id: b"tw-open-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            2,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &open_b)
        .await
        .expect("open window b");
    let reserve_b = TaskWindowIntent {
        operation_id: b"tw-reserve-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::PureIdempotent,
            [0x71; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &reserve_b)
        .await
        .expect("reserve b");
    let dispatch_b1 = TaskWindowIntent {
        operation_id: b"tw-dispatch-b1".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 1, [0x71; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route, &dispatch_b1)
        .await
        .expect("dispatch b1");
    let replace_b = TaskWindowIntent {
        operation_id: b"tw-replace-b".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [0x71; 16],
            new_attempt_number: 2,
            new_attempt_id: [0x72; 16],
            credit_cost: 1,
        },
    };
    live_window_mutate(&mut task_client, &execution_route, &replace_b)
        .await
        .expect("replace b");
    let after_replace_b =
        live_window_read(&mut task_client, &execution_route, &window_b, d30())
            .await
            .expect("read b after replace");
    assert_eq!(after_replace_b.credits_used, Some(2));
    include!("scene_04_failover_and_recovery.rs");
}
