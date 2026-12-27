{
    for node in 0..3usize {
        let dir_owned = dir.to_path_buf();
        let storage_name = storage_names[node].to_string();
        let process = processes[node].clone();
        let peer = peer_addrs[node];
        let user = user_addrs[node];
        let clock = clock.clone();
        let crypto = crypto.clone();
        restarts.spawn(async move {
            let (serving, group) = start_existing_serving_node(
                &dir_owned,
                node as u64,
                &storage_name,
                peer,
                user,
                provider_addr,
                provider_leaf,
                &process,
                clock,
                crypto,
            )
            .await
            .unwrap();
            (node, serving, group)
        });
    }
    while let Some(result) = restarts.join_next().await {
        let (node, serving, group) = result.unwrap();
        servings[node] = Some(serving);
        groups[node] = Some(group);
    }
    let restarted_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.clear_authority_channels();
    provider.set_root_addr(user_addrs[restarted_leader]);
    let restart_channel = mtls_channel(dir, user_addrs[restarted_leader], "coord-a").await;
    let mut task_after = TaskWindowClient::new(restart_channel.clone());
    let mut exec_after = ExecutionClient::new(restart_channel.clone());
    let mut coord_after = CoordClient::new(restart_channel.clone());
    let after_restart =
        live_window_read(&mut task_after, &execution_route, &restart_window, d30())
            .await
            .expect("read restart window after full restart");
    assert_eq!(after_restart.state, 1);
    assert_eq!(after_restart.slots_reserved, Some(1));
    assert_eq!(after_restart.credits_used, Some(1));
    assert_eq!(after_restart.released, Some(false));
    assert_eq!(after_restart.slots.len(), 1);
    assert_eq!(after_restart.slots[0].attempt_number, Some(2));
    assert_eq!(after_restart.slots[0].state, 2);
    assert_eq!(after_restart.slots[0].credit_released, Some(false));
    let after_main =
        execution_read_ownership(&mut exec_after, &execution_route, main_execution, d30())
            .await
            .expect("read execution ownership after restart")
            .expect("anchor survives restart");
    assert_eq!(after_main.0.fencing_token, main_anchor.fencing_token);
    let after_enrollment = read_enrollment(&mut coord_after, &coord_route, d30()).await;
    assert_eq!(after_enrollment.certificate_sha256, coord_a_leaf.to_vec());
    // Exact original receipt replay and conflict survive full restart.
    let replay_after_restart =
        live_window_mutate(&mut task_after, &execution_route, &restart_reserve)
            .await
            .expect("exact reserve replay after restart");
    assert_eq!(replay_after_restart, restart_reserve_receipt);
    let mut conflict_after_restart = restart_reserve.clone();
    if let TaskWindowAction::Reserve { attempt_id, .. } = &mut conflict_after_restart.action {
        *attempt_id = [0x9c; 16];
    }
    assert_eq!(
        live_window_mutate(&mut task_after, &execution_route, &conflict_after_restart)
            .await
            .err(),
        Some(3)
    );
    // Persisted scope quotas remain exhausted after restart (no reset of
    // Coordinator member, Worker member/retired or ExecutionOwner anchor
    // occupancy).
    let mut coord_b_after =
        CoordClient::new(mtls_channel(dir, user_addrs[restarted_leader], "coord-b").await);
    let (action, wire_action) = coord_register(
        CoordinatorRegistration {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator-b".into(),
                incarnation: "inc-two".into(),
            },
            host: "coordinator.example".into(),
            http_port: 8080,
            capabilities: None,
        },
        None,
        60_000,
    );
    let over_coord_after = coord_mutate(
        &mut coord_b_after,
        &coord_route,
        coord_b_leaf,
        coord_b_rev,
        b"coord-register-b-after-restart",
        d30(),
        action,
        wire_action,
    )
    .await;
    assert_eq!(
        coord_rejected(over_coord_after),
        wire::coordinator_membership_outcome::Rejection::Capacity as i32
    );
    let mut worker_c_after =
        WorkerClient::new(mtls_channel(dir, user_addrs[restarted_leader], "worker-c").await);
    let over_worker_after = worker_mutate(
        &mut worker_c_after,
        true,
        &worker_route,
        b"worker-c-register-after-restart",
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
        worker_rejected(&over_worker_after),
        wire::worker_mutation_rejected::Reason::Capacity as i32
    );
    let over_anchor_after = ExecutionOwnerIntent {
        operation_id: b"anchor-after-restart-over".to_vec(),
        execution_id: "budget-exec-after-restart-over".into(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    assert_eq!(
        execution_mutate(&mut exec_after, &execution_route, &over_anchor_after)
            .await
            .expect_err("persisted anchor quota"),
        6
    );
    // Complete the replacement attempt after restart: persisted superseded
    // custody and window quota accounting release exactly.
    let restart_complete = TaskWindowIntent {
        operation_id: b"tw-complete-restart-2".to_vec(),
        identity: restart_window.clone(),
        owner: fence1.clone(),
        absolute_deadline: d30(),
        action: live_complete_action(
            &restart_window,
            &owner_fence,
            0,
            2,
            [0x82; 16],
            TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)],
            TaskWindowDrainState::Drained,
            Some(2),
            Some(live_window_manifest("task-window/restart-output")),
        ),
    };
    let completed_restart =
        live_window_mutate(&mut task_after, &execution_route, &restart_complete)
            .await
            .expect("complete restart replacement after restart");
    assert_eq!(completed_restart.state, 2);
    assert_eq!(completed_restart.released, Some(true));
    assert_eq!(completed_restart.credits_used, Some(0));
    let after_complete =
        live_window_read(&mut task_after, &execution_route, &restart_window, d30())
            .await
            .expect("read completed restart window");
    assert_eq!(after_complete.released, Some(true));
    // Full quota is free: two fresh windows both fit within max_task_windows=2.
    let post_one = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"post-restart-one".to_vec(),
        attempt_number: 1,
    };
    let post_two = TaskWindowIdentity {
        execution_id: main_execution.into(),
        window_id: b"post-restart-two".to_vec(),
        attempt_number: 1,
    };
    for identity in [&post_one, &post_two] {
        let open = TaskWindowIntent {
            operation_id: format!("tw-open-{}", String::from_utf8_lossy(&identity.window_id))
                .into_bytes(),
            identity: identity.clone(),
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
        live_window_mutate(&mut task_after, &execution_route, &open)
            .await
            .expect("open post-restart window within released quota");
    }
    for (identity, attempt) in [(&post_one, [0x91; 16]), (&post_two, [0x92; 16])] {
        let reserve = TaskWindowIntent {
            operation_id: format!(
                "tw-reserve-{}",
                String::from_utf8_lossy(&identity.window_id)
            )
            .into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: live_reserve_action(
                &owner_fence,
                0,
                TaskWindowSinkContract::ExternalWrites,
                attempt,
                1,
            ),
        };
        live_window_mutate(&mut task_after, &execution_route, &reserve)
            .await
            .expect("reserve post-restart window");
        let cancel = TaskWindowIntent {
            operation_id: format!("tw-cancel-{}", String::from_utf8_lossy(&identity.window_id))
                .into_bytes(),
            identity: identity.clone(),
            owner: fence1.clone(),
            absolute_deadline: d30(),
            action: TaskWindowAction::Cancel {
                owner_fence: owner_fence.clone(),
                slot_index: 0,
                attempt_number: 1,
                attempt_id: attempt,
                request_checksum: [0; 32],
                cancel_window: true,
                proven_drain: false,
                drain_proof_sha256: None,
            },
        };
        let cancelled = live_window_mutate(&mut task_after, &execution_route, &cancel)
            .await
            .expect("cancel post-restart window");
        assert_eq!(cancelled.released, Some(true));
    }

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}
