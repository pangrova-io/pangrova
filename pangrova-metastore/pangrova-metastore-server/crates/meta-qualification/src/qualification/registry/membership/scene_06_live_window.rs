{
    let a3_ready = worker_mutate(
        &mut worker_a3_client,
        false,
        &worker_route,
        b"w-a3-ready",
        &w_a3,
        WorkerAction::MarkReady {
            expected: fence_a3.clone(),
            registration_revision: a3_registration_revision,
            registration_record_sha256: a3_record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&a3_ready).lease.as_ref().unwrap().lifecycle,
        2
    );
    assert_absent(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-a",
            w_deadline(),
        )
        .await,
        "worker-a",
    );
    let sample_a3 = wire_soft_sample(1, 2048);
    let accepted = worker_report_soft(
        &mut worker_a3_client,
        &worker_route,
        &fence_a3,
        sample_a3.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    let read_a3 = observation(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-a",
            w_deadline(),
        )
        .await,
    );
    assert_eq!(
        read_a3.lease.as_ref().unwrap().fence,
        Some(wire_worker_fence(&fence_a3))
    );
    assert_eq!(read_a3.sample, Some(sample_a3.clone()));
    // Revocation of the enrolled Worker certificate denies the next report.
    let a3_revision = enrollment_revisions[&worker_a3_leaf];
    match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: Some(b"revoke-worker-a3".to_vec()),
            absolute_deadline: Some(deadline(30)),
            action: Some(wire::root_recovery_mutation_request::Action::Revoke(
                wire::RootRevokeActor {
                    certificate_sha256: worker_a3_leaf.to_vec(),
                    expected_enrollment_revision: Some(a3_revision),
                },
            )),
            original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
            original_admin_enrollment_revision: Some(admin_rev),
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, worker_a3_leaf.to_vec());
            assert_eq!(r.active, Some(false));
        }
        other => panic!("Worker revocation failed: {other:?}"),
    }
    let revoked_report = worker_report_soft(
        &mut worker_a3_client,
        &worker_route,
        &fence_a3,
        wire_soft_sample(2, 2048),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&revoked_report), 4);
    // Ready worker-c reports on its short lease, then real expiry removes it.
    let c_member = worker_member(&c_register);
    let c_registration_revision = c_member
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let c_record_sha: [u8; 32] = c_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    let c_ready = worker_mutate(
        &mut worker_c_client,
        false,
        &worker_route,
        b"w-c-ready",
        &w_c,
        WorkerAction::MarkReady {
            expected: fence_c.clone(),
            registration_revision: c_registration_revision,
            registration_record_sha256: c_record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&c_ready).lease.as_ref().unwrap().lifecycle, 2);
    let sample_c = wire_soft_sample(1, 512);
    let accepted = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        sample_c.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    let read_c = observation(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-c",
            w_deadline(),
        )
        .await,
    );
    assert_eq!(read_c.sample, Some(sample_c.clone()));
    let original_expiry = read_c.lease.unwrap().committed_expires_at.unwrap();
    assert_eq!(read_c.cut.unwrap().expires_at.unwrap(), original_expiry);
    worker_publication_boundaries(
        &worker_group.upgrade().unwrap(),
        &worker_route,
        &fence_c,
        worker_c_leaf,
        coord2_leaf,
        advancing.current(),
    )
    .await;
    // The same Ready fence renews from 1.5s to 3s. The old sample still
    // expires at 1.5s even though the committed Worker lease is now longer.
    let renewed = worker_mutate(
        &mut worker_c_client,
        false,
        &worker_route,
        b"w-c-renew",
        &w_c,
        WorkerAction::Renew {
            expected: fence_c.clone(),
            lease_millis: 3000,
        },
        w_deadline(),
    )
    .await;
    let renewed_expiry = wire_time(shift(advancing.current(), 3));
    assert_eq!(
        worker_member(&renewed)
            .lease
            .as_ref()
            .unwrap()
            .committed_expires_at,
        Some(renewed_expiry)
    );
    let retained = observation(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-c",
            w_deadline(),
        )
        .await,
    );
    assert_eq!(retained.sample, Some(sample_c));
    assert_eq!(
        retained.lease.unwrap().committed_expires_at,
        Some(renewed_expiry)
    );
    assert_eq!(retained.cut.unwrap().expires_at, Some(original_expiry));
    advancing.set_offset(2);
    assert_absent(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-c",
            w_deadline(),
        )
        .await,
        "worker-c",
    );
    let fresh = wire_soft_sample(2, 1024);
    let accepted = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        fresh.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    let observed = observation(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-c",
            w_deadline(),
        )
        .await,
    );
    assert_eq!(observed.sample, Some(fresh));
    assert_eq!(observed.cut.unwrap().expires_at, Some(renewed_expiry));
    // At 5s the renewed lease has also expired while the root floor is live.
    advancing.set_offset(5);
    let stale_lease = worker_mutate(
        &mut worker_c_client,
        false,
        &worker_route,
        b"w-c-expired-renew",
        &w_c,
        WorkerAction::Renew {
            expected: fence_c.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&stale_lease),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );
    // Real lease expiry removes the old telemetry sample and rejects new reports.
    let expired_report = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        wire_soft_sample(3, 512),
        w_deadline(),
    )
    .await;
    assert!(matches!(
        expired_report.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(_))
    ));
    assert_absent(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-c",
            w_deadline(),
        )
        .await,
        "worker-c",
    );

    // Live production mTLS TaskWindow qualification: bounded roster,
    // multi-participant out-of-order coverage, hole blocking, duplicate and
    // conflict rejection, coordinator replacement with unchanged scope fence,
    // proven-drain cancellation, never-dispatched replacement, and durable
    // restart/readback through the same production runtime.
    let mut task_client = TaskWindowClient::new(coord2_channel.clone());
    let mut execution_client = ExecutionClient::new(coord2_channel.clone());
    let execution_route_live = execution_route.clone();
    let execution_id = "live-task-window-execution";
    let tw_deadline = || shift(clock.now().unwrap(), 20);
    let acquire_anchor = |operation: &[u8], deadline: InstantValue| ExecutionOwnerIntent {
        operation_id: operation.to_vec(),
        execution_id: execution_id.into(),
        owner: fence2.clone(),
        absolute_deadline: deadline,
        action: ExecutionAction::AcquireFresh {
            lease_millis: 60_000,
        },
    };
    let anchor_intent = acquire_anchor(b"tw-anchor-acquire", tw_deadline());
    let anchor_reply = execution_client
        .mutate_execution_owner(live_execution_owner_request(
            &execution_route_live,
            &anchor_intent,
        ))
        .await
        .unwrap()
        .into_inner();
    let anchor = match anchor_reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => {
            match receipt.outcome {
                Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
                    ownership.anchor.expect("live execution anchor")
                }
                other => panic!("live execution anchor outcome differs: {other:?}"),
            }
        }
        other => panic!("live execution anchor failed: {other:?}"),
    };
    let owner_fence = live_owner_fence(&anchor);
    assert_eq!(owner_fence.owner_id, "coordinator-a");
    assert_eq!(owner_fence.execution_id, execution_id);
    let live_window = TaskWindowIdentity {
        execution_id: execution_id.into(),
        window_id: b"live-window".to_vec(),
        attempt_number: 1,
    };
    let open_intent = TaskWindowIntent {
        operation_id: b"live-open".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(
            &execution_route_live,
            &owner_fence,
            4,
            4,
            8,
            shift(clock.now().unwrap(), 60),
        ),
    };
    let opened = live_window_mutate(&mut task_client, &execution_route_live, &open_intent)
        .await
        .expect("live TaskWindow open");
    assert_eq!(opened.state, 1);
    assert_eq!(opened.confirmed_frontier, Some(0));
    // Reserve and dispatch four distinct participant slots out of order.
    for slot in [2u32, 0, 3, 1] {
        let reserve = TaskWindowIntent {
            operation_id: format!("live-reserve-{slot}").into_bytes(),
            identity: live_window.clone(),
            owner: fence2.clone(),
            absolute_deadline: tw_deadline(),
            action: live_reserve_action(
                &owner_fence,
                slot,
                TaskWindowSinkContract::ExternalWrites,
                live_attempt_id(slot),
                1,
            ),
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route_live, &reserve)
            .await
            .expect("live TaskWindow reserve");
        assert!(matches!(
            receipt.outcome,
            Some(wire::task_window_mutation_receipt::Outcome::Reserved(_))
        ));
    }
    for slot in [2u32, 0, 3, 1] {
        let dispatch = TaskWindowIntent {
            operation_id: format!("live-dispatch-{slot}").into_bytes(),
            identity: live_window.clone(),
            owner: fence2.clone(),
            absolute_deadline: tw_deadline(),
            action: live_dispatch_action(&owner_fence, slot, 1, live_attempt_id(slot)),
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route_live, &dispatch)
            .await
            .expect("live TaskWindow dispatch");
        assert!(matches!(
            receipt.outcome,
            Some(wire::task_window_mutation_receipt::Outcome::Dispatched(_))
        ));
    }
    // Out-of-order completion of slot 2: max index 2 cannot advance frontier.
    let complete_slot2 = TaskWindowIntent {
        operation_id: b"live-complete-2".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &live_window,
            &owner_fence,
            2,
            1,
            live_attempt_id(2),
            TaskWindowOutcome::Finished,
            vec![wire_interval(2, 2)],
            TaskWindowDrainState::Drained,
            Some(1),
            Some(live_window_manifest("task-window/live-output-2")),
        ),
    };
    let first_complete =
        live_window_mutate(&mut task_client, &execution_route_live, &complete_slot2)
            .await
            .expect("live TaskWindow complete slot 2");
    assert_eq!(first_complete.state, 1);
    assert_eq!(first_complete.confirmed_frontier, Some(0));
    assert_eq!(first_complete.released, Some(false));
    // Duplicate completion and overlapping coverage conflict are rejected.
    let duplicate = TaskWindowIntent {
        operation_id: b"live-complete-2-duplicate".to_vec(),
        ..complete_slot2.clone()
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &duplicate)
            .await
            .unwrap_err(),
        3
    );
    let overlap = TaskWindowIntent {
        operation_id: b"live-complete-0-overlap".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &live_window,
            &owner_fence,
            0,
            1,
            live_attempt_id(0),
            TaskWindowOutcome::Finished,
            vec![wire_interval(0, 2)],
            TaskWindowDrainState::Drained,
            Some(1),
            Some(live_window_manifest("task-window/live-output-0")),
        ),
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &overlap)
            .await
            .unwrap_err(),
        3
    );
    // Slot 0 advances the strict prefix to 1; slot 3 blocks on the hole at 1.
    for (slot, expected_frontier, expected_state) in [(0u32, 1u32, 1i32), (3u32, 1u32, 1i32)] {
        let complete = TaskWindowIntent {
            operation_id: format!("live-complete-{slot}").into_bytes(),
            identity: live_window.clone(),
            owner: fence2.clone(),
            absolute_deadline: tw_deadline(),
            action: live_complete_action(
                &live_window,
                &owner_fence,
                slot,
                1,
                live_attempt_id(slot),
                TaskWindowOutcome::Finished,
                vec![wire_interval(slot, slot)],
                TaskWindowDrainState::Drained,
                Some(1),
                Some(live_window_manifest(&format!(
                    "task-window/live-output-{slot}"
                ))),
            ),
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route_live, &complete)
            .await
            .expect("live TaskWindow middle completion");
        assert_eq!(receipt.confirmed_frontier, Some(expected_frontier));
        assert_eq!(receipt.state, expected_state);
    }
    let window_deadline = || shift(SystemReadClock::default().now().unwrap(), 30);
    let hole = live_window_read(
        &mut task_client,
        &execution_route_live,
        &live_window,
        window_deadline(),
    )
    .await
    .expect("live TaskWindow read hole");
    assert_eq!(hole.confirmed_frontier, Some(1));
    assert_eq!(hole.state, 1);
    let hole_bits: u64 = u64::from_be_bytes(hole.coverage_bitmap.clone().try_into().unwrap());
    assert_eq!(hole_bits, 0b1101);
    // Final contiguous slot 1 closes the whole roster with proven drain.
    let complete_slot1 = TaskWindowIntent {
        operation_id: b"live-complete-1".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &live_window,
            &owner_fence,
            1,
            1,
            live_attempt_id(1),
            TaskWindowOutcome::Finished,
            vec![wire_interval(1, 1)],
            TaskWindowDrainState::Drained,
            Some(1),
            Some(live_window_manifest("task-window/live-output-1")),
        ),
    };
    let complete_all =
        live_window_mutate(&mut task_client, &execution_route_live, &complete_slot1)
            .await
            .expect("live TaskWindow final completion");
    assert_eq!(complete_all.state, 2);
    assert_eq!(complete_all.confirmed_frontier, Some(4));
    assert_eq!(complete_all.released, Some(true));
    assert_eq!(complete_all.credits_used, Some(0));
    // Never-dispatched replacement, unproven drain rejection, and exact cancel.
    let cancel_window = TaskWindowIdentity {
        execution_id: execution_id.into(),
        window_id: b"live-cancel".to_vec(),
        attempt_number: 1,
    };
    let cancel_open = TaskWindowIntent {
        operation_id: b"live-cancel-open".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(
            &execution_route_live,
            &owner_fence,
            2,
            2,
            4,
            shift(clock.now().unwrap(), 60),
        ),
    };
    live_window_mutate(&mut task_client, &execution_route_live, &cancel_open)
        .await
        .unwrap();
    let reserve_c = TaskWindowIntent {
        operation_id: b"live-cancel-reserve".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_reserve_action(
            &owner_fence,
            0,
            TaskWindowSinkContract::ExternalWrites,
            [0x51; 16],
            1,
        ),
    };
    live_window_mutate(&mut task_client, &execution_route_live, &reserve_c)
        .await
        .unwrap();
    let replace_c = TaskWindowIntent {
        operation_id: b"live-cancel-replace".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [0x51; 16],
            new_attempt_number: 2,
            new_attempt_id: [0x52; 16],
            credit_cost: 1,
        },
    };
    let replaced = live_window_mutate(&mut task_client, &execution_route_live, &replace_c)
        .await
        .expect("live never-dispatched replacement");
    include!("scene_07_restart_and_cleanup.rs");
}
