{
    assert!(matches!(
        replaced.outcome,
        Some(wire::task_window_mutation_receipt::Outcome::Replaced(_))
    ));
    let dispatch_c = TaskWindowIntent {
        operation_id: b"live-cancel-dispatch".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x52; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route_live, &dispatch_c)
        .await
        .unwrap();
    let cancel_unproven = TaskWindowIntent {
        operation_id: b"live-cancel-unproven".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 2,
            attempt_id: [0x52; 16],
            request_checksum: live_request(0),
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &cancel_unproven)
            .await
            .unwrap_err(),
        8
    );
    let cancel_wrong_request = TaskWindowIntent {
        operation_id: b"live-cancel-wrong-request".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 2,
            attempt_id: [0x52; 16],
            request_checksum: [0x7f; 32],
            cancel_window: true,
            proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    assert_eq!(
        live_window_mutate(
            &mut task_client,
            &execution_route_live,
            &cancel_wrong_request
        )
        .await
        .unwrap_err(),
        3
    );
    let cancel_proven = TaskWindowIntent {
        operation_id: b"live-cancel-proven".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 2,
            attempt_id: [0x52; 16],
            request_checksum: live_request(0),
            cancel_window: true,
            proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    let cancelled = live_window_mutate(&mut task_client, &execution_route_live, &cancel_proven)
        .await
        .expect("live proven-drain cancellation");
    assert_eq!(cancelled.state, 3);
    assert_eq!(cancelled.released, Some(true));

    // Coordinator change with unchanged execution scope fence. Enroll and
    // qualify a second coordinator, yield the old anchor, then replace it.
    let coord3_leaf = cert(dir, "coord-3");
    let coord3_channel = mtls_channel(dir, user_addr, "coord-3").await;
    let mut coord3_client = CoordClient::new(coord3_channel.clone());
    match mutate_root(
        &mut admin,
        enroll(
            coord3_leaf,
            1,
            "coordinator-b",
            "inc-three",
            None,
            coord_scopes.clone(),
            b"enroll-coord-3",
            admin_rev,
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(receipt) => {
            assert_eq!(receipt.certificate_sha256, coord3_leaf.to_vec())
        }
        other => panic!("coord-3 enrollment failed: {other:?}"),
    }
    let coord3_rev = read_enrollment(&mut coord3_client, &coord_route, w_deadline())
        .await
        .enrollment_revision
        .unwrap();
    let coord3_registration = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-b".into(),
            incarnation: "inc-three".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord3_registration, None, 60_000);
    let register3 = coord_receipt(
        coord_mutate(
            &mut coord3_client,
            &coord_route,
            coord3_leaf,
            coord3_rev,
            b"coord3-register",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    let fence3 = fence_from_wire(register3.fence.as_ref().unwrap());
    let baseline_reply3 = coord3_client
        .read_coordinator_catalog_baseline(wire::ReadCoordinatorCatalogBaselineRequest {
            registry_route: Some(wire_route(&coord_route)),
            expected: Some(wire_fence(&fence3)),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_page_records: Some(16),
            max_response_bytes: Some(1024 * 1024),
            start: Some(
                wire::read_coordinator_catalog_baseline_request::Start::Fresh(
                    wire::StartWorkerList {},
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    let complete3 = match baseline_reply3.result {
        Some(wire::read_coordinator_catalog_baseline_response::Result::Page(page)) => {
            match page.continuation {
                Some(wire::coordinator_catalog_baseline_page::Continuation::Complete(c)) => c,
                other => panic!("coord3 baseline did not complete: {other:?}"),
            }
        }
        other => panic!("coord3 baseline failed: {other:?}"),
    };
    let baseline3_wire = complete3.baseline.clone().expect("baseline");
    let baseline3 = baseline_from_wire(&baseline3_wire);
    let (action, wire_action) = coord_mark_ready(
        fence3.clone(),
        baseline3,
        baseline3_wire,
        complete3.completed_seal.clone(),
    );
    let ready3 = coord_receipt(
        coord_mutate(
            &mut coord3_client,
            &coord_route,
            coord3_leaf,
            coord3_rev,
            b"coord3-ready",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(ready3.lifecycle, 2);
    advancing.set_offset(6);
    let yield_deadline = tw_deadline();
    let yield_intent = ExecutionOwnerIntent {
        operation_id: b"live-anchor-yield".to_vec(),
        execution_id: String::new(),
        owner: fence2.clone(),
        absolute_deadline: yield_deadline,
        action: ExecutionAction::YieldOwned,
    };
    let yield_reply = execution_client
        .mutate_execution_owner(live_execution_owner_request(
            &execution_route_live,
            &yield_intent,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        yield_reply.result,
        Some(wire::execution_owner_mutation_response::Result::Receipt(_))
    ));
    let ownership_reply = execution_client
        .read_execution_ownership(wire::ReadExecutionOwnershipRequest {
            route: Some(wire_route(&execution_route_live)),
            execution_id: execution_id.into(),
            absolute_deadline: Some(wire_time(tw_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    let (old_anchor, old_version) = match ownership_reply.result {
        Some(wire::read_execution_ownership_response::Result::Observation(observation)) => {
            match observation.value {
                Some(wire::execution_ownership_observation::Value::Owner(owner)) => (
                    owner.anchor.expect("old live anchor"),
                    owner.version.expect("old live anchor version"),
                ),
                other => panic!("old execution ownership differs: {other:?}"),
            }
        }
        other => panic!("old execution ownership read failed: {other:?}"),
    };
    let replace_deadline = tw_deadline();
    let replace_intent = ExecutionOwnerIntent {
        operation_id: b"live-anchor-replace".to_vec(),
        execution_id: execution_id.into(),
        owner: fence3.clone(),
        absolute_deadline: replace_deadline,
        action: ExecutionAction::ReplaceExpired {
            old: meta_protocol::execution::owner::ExpectedExecution {
                owner_id: old_anchor.owner_id.clone(),
                owner_incarnation: old_anchor.owner_incarnation.clone(),
                token: old_anchor.fencing_token.unwrap(),
                version: old_version,
            },
            lease_millis: 60_000,
        },
    };
    let mut execution3_client = ExecutionClient::new(coord3_channel.clone());
    let replaced_anchor_reply = execution3_client
        .mutate_execution_owner(live_execution_owner_request(
            &execution_route_live,
            &replace_intent,
        ))
        .await
        .unwrap()
        .into_inner();
    let new_anchor = match replaced_anchor_reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => {
            match receipt.outcome {
                Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
                    ownership.anchor.expect("new live execution anchor")
                }
                other => panic!("new anchor outcome differs: {other:?}"),
            }
        }
        other => panic!("new anchor replace failed: {other:?}"),
    };
    let new_owner_fence = live_owner_fence(&new_anchor);
    assert_eq!(new_owner_fence.owner_id, "coordinator-b");
    assert_eq!(new_owner_fence.execution_id, execution_id);
    assert_eq!(
        TaskWindowScopeFence::from_route(&execution_route_live).unwrap(),
        TaskWindowScopeFence {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: GROUP.to_vec(),
            scope_id: meta_protocol::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            authority_epoch: 1,
        }
    );
    let mut task_client3 = TaskWindowClient::new(coord3_channel.clone());
    let stale_old_owner = TaskWindowIntent {
        operation_id: b"live-stale-old-owner".to_vec(),
        identity: TaskWindowIdentity {
            execution_id: execution_id.into(),
            window_id: b"live-stale".to_vec(),
            attempt_number: 1,
        },
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(
            &execution_route_live,
            &owner_fence,
            1,
            1,
            2,
            shift(clock.now().unwrap(), 60),
        ),
    };
    assert_eq!(
        live_window_mutate(&mut task_client3, &execution_route_live, &stale_old_owner)
            .await
            .unwrap_err(),
        5
    );
    let after_change = TaskWindowIdentity {
        execution_id: execution_id.into(),
        window_id: b"live-after-coordinator".to_vec(),
        attempt_number: 1,
    };
    let open_after = TaskWindowIntent {
        operation_id: b"live-open-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(
            &execution_route_live,
            &new_owner_fence,
            2,
            2,
            4,
            shift(clock.now().unwrap(), 60),
        ),
    };
    live_window_mutate(&mut task_client3, &execution_route_live, &open_after)
        .await
        .expect("open after coordinator change");
    let reserve_after = TaskWindowIntent {
        operation_id: b"live-reserve-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_reserve_action(
            &new_owner_fence,
            0,
            TaskWindowSinkContract::PureIdempotent,
            live_attempt_id(0),
            1,
        ),
    };
    live_window_mutate(&mut task_client3, &execution_route_live, &reserve_after)
        .await
        .unwrap();
    let dispatch_after = TaskWindowIntent {
        operation_id: b"live-dispatch-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_dispatch_action(&new_owner_fence, 0, 1, live_attempt_id(0)),
    };
    live_window_mutate(&mut task_client3, &execution_route_live, &dispatch_after)
        .await
        .unwrap();
    let complete_after = TaskWindowIntent {
        operation_id: b"live-complete-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &after_change,
            &new_owner_fence,
            0,
            1,
            live_attempt_id(0),
            TaskWindowOutcome::Finished,
            vec![wire_interval(0, 0)],
            TaskWindowDrainState::Drained,
            Some(1),
            Some(live_window_manifest("task-window/live-after-output")),
        ),
    };
    let after_receipt =
        live_window_mutate(&mut task_client3, &execution_route_live, &complete_after)
            .await
            .expect("complete after coordinator change");
    assert_eq!(after_receipt.state, 1);
    assert_eq!(after_receipt.confirmed_frontier, Some(1));
    let before_restart = live_window_read(
        &mut task_client3,
        &execution_route_live,
        &after_change,
        window_deadline(),
    )
    .await
    .expect("read before restart");
    assert_eq!(before_restart.confirmed_frontier, Some(1));
    assert_eq!(before_restart.state, 1);

    // Close all client handles and restart the same production host from its
    // durable directory; exact committed receipt and coverage survive.
    drop(task_client);
    drop(task_client3);
    drop(execution_client);
    drop(execution3_client);
    drop(coord3_client);
    drop(coord3_channel);
    drop(journal_admin);
    drop(registry_client);
    drop(denied_coord);
    drop(admin);
    drop(admin_channel);
    drop(source_client);
    drop(worker_a1_client);
    drop(worker_a2_client);
    drop(worker_b_client);
    drop(worker_c_client);
    drop(coord1_client);
    drop(coord2_client);
    drop(worker_a1_channel);
    drop(worker_a2_channel);
    drop(worker_b_channel);
    drop(worker_c_channel);
    drop(coord1_channel);
    drop(coord2_channel);
    serving.shutdown().await.unwrap();
    let restarted_config = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap();
    let restarted_current = Arc::new(LocalRootAuthority::new(clock.clone()));
    let restarted_host = runtime::start_existing_root(
        restarted_config,
        GROUP,
        b"proc-0",
        restarted_current,
        crypto.clone(),
        clock.clone(),
    )
    .await
    .expect("restart existing production root host");
    let restarted_user = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving2 = restarted_host
        .start_user_listener(GROUP, restarted_user, clock.clone(), crypto.clone())
        .await
        .expect("restart production user listener");
    let restarted_channel = mtls_channel(dir, user_addr, "coord-3").await;
    metadata::ready(&restarted_channel, &source_route, w_deadline(), &ready3).await;
    iceberg::verify(
        &restarted_channel,
        &source_route,
        w_deadline(),
        &ready3,
        last_binding,
    )
    .await;
    let mut task_client_restarted = TaskWindowClient::new(restarted_channel.clone());
    let after_restart = live_window_read(
        &mut task_client_restarted,
        &execution_route_live,
        &after_change,
        window_deadline(),
    )
    .await
    .expect("read after restart");
    assert_eq!(after_restart.confirmed_frontier, Some(1));
    assert_eq!(after_restart.state, before_restart.state);
    assert_eq!(
        after_restart.coverage_bitmap,
        before_restart.coverage_bitmap
    );
    assert_eq!(after_restart.credits_used, before_restart.credits_used);
    let resolve_restarted = task_client_restarted
        .resolve_task_window(wire::ResolveTaskWindowRequest {
            original: Some(live_window_request(&execution_route_live, &complete_after)),
            status_deadline: Some(wire_time(tw_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match resolve_restarted.result {
        Some(wire::resolve_task_window_response::Result::Receipt(receipt)) => {
            assert_eq!(receipt.operation_id, after_receipt.operation_id);
            assert_eq!(receipt.intent_sha256, after_receipt.intent_sha256);
            assert_eq!(receipt.confirmed_frontier, Some(1));
        }
        other => panic!("restarted TaskWindow resolve failed: {other:?}"),
    }
    drop(task_client_restarted);
    // Keep the transport, enrollment and SQL principal unchanged. The
    // selected member lease alone must shorten, then end, read authority.
    let lease_end = from_wire_time(ready3.expires_at.as_ref().unwrap());
    let expires_in = lease_end.epoch_second - base_now.epoch_second;
    assert!(expires_in > advancing.offset() + 2);
    advancing.set_offset(expires_in - 2);
    metadata::ready(&restarted_channel, &source_route, w_deadline(), &ready3).await;
    iceberg::verify(
        &restarted_channel,
        &source_route,
        w_deadline(),
        &ready3,
        last_binding,
    )
    .await;
    advancing.set_offset(expires_in + 1);
    metadata::denied(&restarted_channel, &source_route, w_deadline()).await;
    iceberg::denied(&restarted_channel, &source_route, w_deadline()).await;
    drop(restarted_channel);
    let _ = provider_stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), provider_task).await;
    serving2.shutdown().await.unwrap();
}
