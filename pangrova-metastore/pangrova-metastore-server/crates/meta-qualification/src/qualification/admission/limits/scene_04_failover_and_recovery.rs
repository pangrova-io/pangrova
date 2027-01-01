{
    let drain_b1 = TaskWindowIntent {
        operation_id: b"tw-cancel-b1-proven".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x71; 16],
            request_checksum: live_request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    let drained_b1 = live_window_mutate(&mut task_client, &execution_route, &drain_b1)
        .await
        .expect("proven drain superseded dispatched attempt");
    assert_eq!(drained_b1.state, 1);
    assert_eq!(drained_b1.credits_used, Some(1));
    assert!(matches!(
        drained_b1.outcome,
        Some(wire::task_window_mutation_receipt::Outcome::Cancelled(_))
    ));
    let after_drain_b = live_window_read(&mut task_client, &execution_route, &window_b, d30())
        .await
        .expect("read b after drain");
    assert_eq!(after_drain_b.credits_used, Some(1));
    assert_eq!(after_drain_b.slots_reserved, Some(1));
    let dispatch_b2 = TaskWindowIntent {
        operation_id: b"tw-dispatch-b2".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x72; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route, &dispatch_b2)
        .await
        .expect("dispatch b2");
    let complete_b2 = TaskWindowIntent {
        operation_id: b"tw-complete-b2".to_vec(),
        identity: window_b.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_complete_action(
            &window_b,
            &owner_fence,
            0,
            2,
            [0x72; 16],
            TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)],
            TaskWindowDrainState::Drained,
            Some(2),
            Some(live_window_manifest("task-window/b-output")),
        ),
    };
    let completed_b = live_window_mutate(&mut task_client, &execution_route, &complete_b2)
        .await
        .expect("complete b2");
    assert_eq!(completed_b.state, 2);
    assert_eq!(completed_b.released, Some(true));
    assert_eq!(completed_b.credits_used, Some(0));

    // Window/slot/credit max quota rejection matrix.
    let open_window = |id: &str, slots: u32, slot_count: u32, credits: u64| TaskWindowIntent {
        operation_id: format!("tw-open-{id}").into_bytes(),
        identity: TaskWindowIdentity {
            execution_id: main_execution.into(),
            window_id: id.as_bytes().to_vec(),
            attempt_number: 1,
        },
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            slots,
            slot_count,
            credits,
            shift(clock.now().unwrap(), 120),
        ),
    };
    let window_c = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-c".to_vec(),
        attempt_number: 1,
    };
    let window_d = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-d".to_vec(),
        attempt_number: 1,
    };
    live_window_mutate(
        &mut task_client,
        &execution_route,
        &open_window("budget-window-c", 1, 1, 1),
    )
    .await
    .expect("open c");
    live_window_mutate(
        &mut task_client,
        &execution_route,
        &open_window("budget-window-d", 1, 1, 1),
    )
    .await
    .expect("open d");
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route,
            &open_window("budget-window-e", 1, 1, 1)
        )
        .await
        .err(),
        Some(4)
    );
    // Cancel c and d (one reserved attempt each) to release quota.
    for (identity, op) in [(&window_c, "c"), (&window_d, "d")] {
        let reserve = TaskWindowIntent {
            operation_id: format!("tw-reserve-{op}").into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(
                &owner_fence,
                0,
                TaskWindowSinkContract::ExternalWrites,
                if op == "c" { [0x61; 16] } else { [0x62; 16] },
                1,
            ),
        };
        live_window_mutate(&mut task_client, &execution_route, &reserve)
            .await
            .expect("reserve c or d");
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-window-{op}").into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: 0,
                attempt_number: 1,
                attempt_id: if op == "c" { [0x61; 16] } else { [0x62; 16] },
                request_checksum: [0; 32],
                cancel_window: true,
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route, &cancel)
            .await
            .expect("cancel window c or d");
        assert_eq!(receipt.state, 3);
        assert_eq!(receipt.released, Some(true));
    }
    let window_f = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"budget-window-f".to_vec(),
        attempt_number: 1,
    };
    live_window_mutate(
        &mut task_client,
        &execution_route,
        &open_window("budget-window-f", 4, 4, 2),
    )
    .await
    .expect("open f");
    // Two more attempts would exceed max_task_window_slots=5 (windows=2 fits).
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route,
            &open_window("budget-window-slots", 2, 2, 1)
        )
        .await
        .err(),
        Some(4)
    );
    // One more slot fits but credits 2+3=5 exceed max_task_window_credits=4.
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route,
            &open_window("budget-window-credits", 1, 1, 3)
        )
        .await
        .err(),
        Some(4)
    );
    let reserve_f = TaskWindowIntent {
        operation_id: b"tw-reserve-f".to_vec(),
        identity: window_f.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x63; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &reserve_f)
        .await
        .expect("reserve f");
    let cancel_f = TaskWindowIntent {
        operation_id: b"tw-cancel-window-f".to_vec(),
        identity: window_f.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x63; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    let cancelled_f = live_window_mutate(&mut task_client, &execution_route, &cancel_f)
        .await
        .expect("cancel window f");
    assert_eq!(cancelled_f.state, 3);
    assert_eq!(cancelled_f.released, Some(true));

    // ---- Leader failover with quorum and linear reads. ----
    let failover_window = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"failover-window".to_vec(),
        attempt_number: 1,
    };
    let failover_open = TaskWindowIntent {
        operation_id: b"tw-open-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            1,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_client, &execution_route, &failover_open)
        .await
        .expect("open failover window");
    let failover_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x51; 16],
            1,
        ),
    };
    let failover_reserve_receipt =
        live_window_mutate(&mut task_client, &execution_route, &failover_reserve)
            .await
            .expect("reserve failover window");
    let old_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    groups[old_leader] = None;
    servings[old_leader]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let new_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(
        new_leader, old_leader,
        "stopped root leader was not replaced under quorum"
    );
    provider.set_root_addr(user_addrs[new_leader]);
    let failover_channel = mtls_channel(dir, user_addrs[new_leader], "coord-a").await;
    let mut task_fail = TaskWindowClient::new(failover_channel.clone());
    let mut exec_fail = ExecutionClient::new(failover_channel.clone());
    let mut coord_fail = CoordClient::new(failover_channel.clone());
    let failover_observed =
        live_window_read(&mut task_fail, &execution_route, &failover_window, d30())
            .await
            .expect("linear TaskWindow read on new leader");
    assert_eq!(failover_observed.state, 1);
    assert_eq!(failover_observed.slots_reserved, Some(1));
    assert_eq!(failover_observed.credits_used, Some(1));
    assert_eq!(failover_observed.released, Some(false));
    let failover_anchor =
        execution_read_ownership(&mut exec_fail, &execution_route, main_execution, d30())
            .await
            .expect("linear execution ownership read on new leader")
            .expect("main anchor after failover");
    assert_eq!(failover_anchor.0.fencing_token, main_anchor.fencing_token);
    let failover_enrollment = read_enrollment(&mut coord_fail, &coord_route, d30()).await;
    assert_eq!(
        failover_enrollment.certificate_sha256,
        coord_a_leaf.to_vec()
    );
    // Exact replay/conflict survive the new leader and never double charge.
    let replay_failover =
        live_window_mutate(&mut task_fail, &execution_route, &failover_reserve)
            .await
            .expect("exact failover reservation replay");
    assert_eq!(replay_failover, failover_reserve_receipt);
    let mut failover_conflict = failover_reserve.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut failover_conflict.action {
        *attempt_id = [0x9b; 16];
    }
    assert_eq!(
        live_window_mutate(&mut task_fail, &execution_route, &failover_conflict)
            .await
            .err(),
        Some(3)
    );
    let cancel_failover = TaskWindowIntent {
        operation_id: b"tw-cancel-failover".to_vec(),
        identity: failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x51; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    let cancelled_failover =
        live_window_mutate(&mut task_fail, &execution_route, &cancel_failover)
            .await
            .expect("cancel failover window on new leader");
    assert_eq!(cancelled_failover.state, 3);
    assert_eq!(cancelled_failover.released, Some(true));
    // Quota release on the new leader allows opening a replacement window.
    let post_failover_window = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"post-failover-window".to_vec(),
        attempt_number: 1,
    };
    let post_failover_open = TaskWindowIntent {
        operation_id: b"tw-open-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_open_action(
            &execution_route,
            &owner_fence,
            1,
            1,
            1,
            shift(clock.now().unwrap(), 120),
        ),
    };
    live_window_mutate(&mut task_fail, &execution_route, &post_failover_open)
        .await
        .expect("open post-failover window with released quota");
    let post_failover_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x52; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_fail, &execution_route, &post_failover_reserve)
        .await
        .expect("reserve post-failover window");
    let post_failover_cancel = TaskWindowIntent {
        operation_id: b"tw-cancel-post-failover".to_vec(),
        identity: post_failover_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x52; 16],
            request_checksum: [0; 32],
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    let cancelled_post =
        live_window_mutate(&mut task_fail, &execution_route, &post_failover_cancel)
            .await
            .expect("cancel post-failover window");
    assert_eq!(cancelled_post.released, Some(true));

    // Minority denial: stop a second voter, leaving 1/3 alive; linear reads
    // and writes must fail closed without serving stale authority.
    let second_stopped = (0..3usize)
        .find(|node| *node != new_leader && groups[*node].is_some())
        .unwrap();
    groups[second_stopped] = None;
    servings[second_stopped]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let minority_read = live_window_read(
        &mut task_fail,
        &execution_route,
        &post_failover_window,
        d30(),
    )
    .await;
    assert!(
        minority_read.is_err(),
        "TaskWindow linear read served without root quorum: {minority_read:?}"
    );
    let minority_exec =
        execution_read_ownership(&mut exec_fail, &execution_route, main_execution, d30()).await;
    assert!(
        minority_exec.is_err(),
        "execution ownership read served without root quorum: {minority_exec:?}"
    );
    let minority_open = live_window_mutate(
        &mut task_fail,
        &execution_route,
        &open_window("minority-window", 1, 1, 1),
    )
    .await;
    assert!(
        minority_open.is_err(),
        "TaskWindow mutation admitted without root quorum: {minority_open:?}"
    );

    // Rejoin both stopped voters through ordinary `serve` authority.
    for node in [old_leader, second_stopped] {
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let (serving, group) = start_existing_serving_node(
            dir,
            node as u64,
            &storage_name,
            peer_addrs[node],
            user_addrs[node],
            provider_addr,
            provider_leaf,
            &process,
            clock.clone(),
            crypto.clone(),
        )
        .await
        .unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let leader_after_rejoin = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.clear_authority_channels();
    provider.set_root_addr(user_addrs[leader_after_rejoin]);
    let rejoin_channel = mtls_channel(dir, user_addrs[leader_after_rejoin], "coord-a").await;
    let mut task_restart = TaskWindowClient::new(rejoin_channel.clone());
    let mut exec_restart = ExecutionClient::new(rejoin_channel.clone());
    let mut coord_restart = CoordClient::new(rejoin_channel.clone());
    let post_rejoin_read = live_window_read(
        &mut task_restart,
        &execution_route,
        &post_failover_window,
        d30(),
    )
    .await
    .expect("linear read after quorum rejoin");
    assert_eq!(post_rejoin_read.state, 3);
    assert_eq!(post_rejoin_read.released, Some(true));
    assert!(execution_read_ownership(
        &mut exec_restart,
        &execution_route,
        main_execution,
        d30()
    )
    .await
    .expect("ownership read after rejoin")
    .is_some());
    let _ = read_enrollment(&mut coord_restart, &coord_route, d30()).await;

    // ---- Restart durability of budget accounting, reservations and the
    // drained superseded-attempt state. ----
    let restart_window = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"restart-window".to_vec(),
        attempt_number: 1,
    };
    let restart_open = TaskWindowIntent {
        operation_id: b"tw-open-restart".to_vec(),
        identity: restart_window.clone(),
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
    live_window_mutate(&mut task_restart, &execution_route, &restart_open)
        .await
        .expect("open restart window");
    let restart_reserve = TaskWindowIntent {
        operation_id: b"tw-reserve-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::PureIdempotent,
            [0x81; 16],
            1,
        ),
    };
    let restart_reserve_receipt =
        live_window_mutate(&mut task_restart, &execution_route, &restart_reserve)
            .await
            .expect("reserve restart window");
    let restart_dispatch_1 = TaskWindowIntent {
        operation_id: b"tw-dispatch-restart-1".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 1, [0x81; 16]),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_dispatch_1)
        .await
        .expect("dispatch restart attempt 1");
    let restart_replace = TaskWindowIntent {
        operation_id: b"tw-replace-restart".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [0x81; 16],
            new_attempt_number: 2,
            new_attempt_id: [0x82; 16],
            credit_cost: 1,
        },
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_replace)
        .await
        .expect("replace restart attempt");
    let restart_drain_1 = TaskWindowIntent {
        operation_id: b"tw-drain-restart-1".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 1,
            attempt_id: [0x81; 16],
            request_checksum: live_request(0),
            cancel_window: false,
            proven_drain: true,
            drain_proof_sha256: Some([0x88; 32]),
        },
    };
    let drained_restart =
        live_window_mutate(&mut task_restart, &execution_route, &restart_drain_1)
            .await
            .expect("drain superseded restart attempt");
    assert_eq!(drained_restart.credits_used, Some(1));
    let restart_dispatch_2 = TaskWindowIntent {
        operation_id: b"tw-dispatch-restart-2".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x82; 16]),
    };
    live_window_mutate(&mut task_restart, &execution_route, &restart_dispatch_2)
        .await
        .expect("dispatch restart attempt 2");
    let before_restart =
        live_window_read(&mut task_restart, &execution_route, &restart_window, d30())
            .await
            .expect("read restart window before restart");
    assert_eq!(before_restart.state, 1);
    assert_eq!(before_restart.slots_reserved, Some(1));
    assert_eq!(before_restart.credits_used, Some(1));
    assert_eq!(before_restart.released, Some(false));
    assert_eq!(before_restart.slots.len(), 1);
    assert_eq!(before_restart.slots[0].attempt_number, Some(2));
    assert_eq!(before_restart.slots[0].state, 2);
    assert_eq!(before_restart.slots[0].credit_released, Some(false));

    for node in 0..3usize {
        groups[node] = None;
        if let Some(serving) = servings[node].take() {
            serving.shutdown().await.unwrap();
        }
    }
    let mut restarts = tokio::task::JoinSet::new();
    include!("scene_05_restart_and_cleanup.rs");
}
