{
    let mut enrollment_revisions = HashMap::new();
    for (leaf, role, logical, process, admission, scopes, op) in actor_plans {
        match mutate_root(
            &mut admin,
            enroll(
                leaf, role, logical, process, admission, scopes, op, admin_rev,
            ),
        )
        .await
        {
            wire::root_recovery_mutation_response::Result::Actor(receipt) => {
                assert_eq!(receipt.certificate_sha256, leaf.to_vec());
                assert_eq!(receipt.active, Some(true));
                enrollment_revisions.insert(leaf, receipt.applied_revision.unwrap());
            }
            other => panic!("actor enrollment {logical} failed: {other:?}"),
        }
    }

    let worker_a1_channel = mtls_channel(dir, user_addr, "worker-a1").await;
    let worker_a2_channel = mtls_channel(dir, user_addr, "worker-a2").await;
    let worker_a3_channel = mtls_channel(dir, user_addr, "worker-a3").await;
    let worker_foreign_channel = mtls_channel(dir, user_addr, "worker-foreign").await;
    let worker_b_channel = mtls_channel(dir, user_addr, "worker-b").await;
    let worker_c_channel = mtls_channel(dir, user_addr, "worker-c").await;
    let coord1_channel = mtls_channel(dir, user_addr, "coord-1").await;
    let coord2_channel = mtls_channel(dir, user_addr, "coord-2").await;
    let mut worker_a1_client = WorkerClient::new(worker_a1_channel.clone());
    let mut worker_a2_client = WorkerClient::new(worker_a2_channel.clone());
    let mut worker_a3_client = WorkerClient::new(worker_a3_channel.clone());
    let mut worker_foreign_client = WorkerClient::new(worker_foreign_channel.clone());
    let mut worker_b_client = WorkerClient::new(worker_b_channel.clone());
    let mut worker_c_client = WorkerClient::new(worker_c_channel.clone());
    let mut coord1_client = CoordClient::new(coord1_channel.clone());
    let mut coord2_client = CoordClient::new(coord2_channel.clone());
    let mut registry_client = WorkerClient::new(coord2_channel.clone());

    // Worker Register -> MarkReady (wrong revision/digest first) -> Renew.
    let w_deadline = || shift(clock.now().unwrap(), 20);
    // A valid enrollment with no current member does not grant metadata reads.
    metadata::denied(&coord2_channel, &source_route, w_deadline()).await;
    let receipt = worker_mutate(
        &mut worker_a1_client,
        true,
        &worker_route,
        b"w-a1-register",
        &w_a1,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_a1),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let registered = worker_member(&receipt);
    assert_eq!(registered.lease.as_ref().unwrap().lifecycle, 1);
    let fence_a1 = member_fence(registered);
    assert_eq!(fence_a1.generation, 1);
    assert_eq!(fence_a1.token, 1);
    let registration_revision = registered
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let record_sha: [u8; 32] = registered
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    // Duplicate initial registration is fenced and never replaces state.
    let duplicate = worker_mutate(
        &mut worker_a1_client,
        true,
        &worker_route,
        b"w-a1-duplicate",
        &w_a1,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_a1),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&duplicate),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );
    // MarkReady with the wrong registration revision or digest fails closed.
    let wrong_revision = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-ready-rev",
        &w_a1,
        WorkerAction::MarkReady {
            expected: fence_a1.clone(),
            registration_revision: registration_revision + 1,
            registration_record_sha256: record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&wrong_revision),
        wire::worker_mutation_rejected::Reason::QualificationMismatch as i32
    );
    let wrong_digest = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-ready-sha",
        &w_a1,
        WorkerAction::MarkReady {
            expected: fence_a1.clone(),
            registration_revision,
            registration_record_sha256: [9; 32],
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&wrong_digest),
        wire::worker_mutation_rejected::Reason::QualificationMismatch as i32
    );
    let ready = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-ready",
        &w_a1,
        WorkerAction::MarkReady {
            expected: fence_a1.clone(),
            registration_revision,
            registration_record_sha256: record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&ready).lease.as_ref().unwrap().lifecycle, 2);
    let renewed = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-renew",
        &w_a1,
        WorkerAction::Renew {
            expected: fence_a1.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&renewed).lease.as_ref().unwrap().lifecycle, 2);
    // Exact Worker self-read: the replacement process resolves its own current
    // predecessor fence before Replace; no other Worker or route is readable.
    let self_predecessor = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    let self_applied = match &self_predecessor.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            obs.cut.as_ref().unwrap().applied.clone().unwrap()
        }
        other => panic!("self-read has no original applied revision: {other:?}"),
    };
    let denied_minimum = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: Some(self_applied),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(denied_minimum.result,
        Some(wire::get_worker_response::Result::Unavailable(u)) if u.reason == 4
    ));
    match self_predecessor.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(
                    m.lease.as_ref().unwrap().fence,
                    Some(wire_worker_fence(&fence_a1))
                );
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 2);
            }
            other => panic!("replacement process predecessor read failed: {other:?}"),
        },
        other => panic!("replacement process predecessor read failed: {other:?}"),
    }
    // Worker self-read never accepts expected/minimum and never reads another Worker.
    let denied_worker_expected = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: Some(wire_worker_fence(&fence_a1)),
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_worker_expected.result {
        Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("Worker self-read with expected fence must be denied: {other:?}"),
    }
    for worker_id in ["worker-b", "missing-worker"] {
        let denied_other = worker_a2_client
            .get_worker(wire::GetWorkerRequest {
                route: Some(wire_route(&worker_route)),
                worker_id: worker_id.into(),
                expected: None,
                absolute_deadline: Some(wire_time(w_deadline())),
                minimum_applied: None,
            })
            .await
            .unwrap()
            .into_inner();
        match denied_other.result {
            Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
            other => panic!("Worker self-read of another Worker must be denied: {other:?}"),
        }
    }
    let mut wrong_self_route = worker_route.clone();
    wrong_self_route.directory_revision += 1;
    let denied_route = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&wrong_self_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        denied_route.result,
        Some(wire::get_worker_response::Result::Unavailable(u)) if u.reason != 0
    ));
    // Replacement by a new enrolled process of the same worker id fences the
    // predecessor generation; the old process and old fence are then rejected.
    let replaced = worker_mutate(
        &mut worker_a2_client,
        true,
        &worker_route,
        b"w-a2-replace",
        &w_a2,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(fence_a1.clone()),
            registration: worker_registration(&w_a2),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let replaced_member = worker_member(&replaced);
    let fence_a2 = member_fence(replaced_member);
    assert_eq!(fence_a2.generation, 2);
    assert_eq!(fence_a2.token, 2);
    assert_eq!(fence_a2.identity.incarnation_id, w_a2.incarnation_id);
    let stale_renew = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-stale-renew",
        &w_a1,
        WorkerAction::Renew {
            expected: fence_a1.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&stale_renew),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );
    let a2_registration_revision = replaced_member
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let a2_record_sha: [u8; 32] = replaced_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    let a2_ready = worker_mutate(
        &mut worker_a2_client,
        false,
        &worker_route,
        b"w-a2-ready",
        &w_a2,
        WorkerAction::MarkReady {
            expected: fence_a2.clone(),
            registration_revision: a2_registration_revision,
            registration_record_sha256: a2_record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&a2_ready).lease.as_ref().unwrap().lifecycle,
        2
    );
    let a2_renew = worker_mutate(
        &mut worker_a2_client,
        false,
        &worker_route,
        b"w-a2-renew",
        &w_a2,
        WorkerAction::Renew {
            expected: fence_a2.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&a2_renew).lease.as_ref().unwrap().lifecycle,
        2
    );
    let self_current = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match self_current.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(
                    m.lease.as_ref().unwrap().fence,
                    Some(wire_worker_fence(&fence_a2))
                );
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 2);
            }
            other => panic!("Worker current self-read failed: {other:?}"),
        },
        other => panic!("Worker current self-read failed: {other:?}"),
    }
    // Complete drain/unregister lifecycle on worker-b.
    let b_register = worker_mutate(
        &mut worker_b_client,
        true,
        &worker_route,
        b"w-b-register",
        &w_b,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_b),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let b_member = worker_member(&b_register);
    let fence_b = member_fence(b_member);
    let b_registration_revision = b_member
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let b_record_sha: [u8; 32] = b_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    let _ = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-ready",
        &w_b,
        WorkerAction::MarkReady {
            expected: fence_b.clone(),
            registration_revision: b_registration_revision,
            registration_record_sha256: b_record_sha,
        },
        w_deadline(),
    )
    .await;
    let _ = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-renew",
        &w_b,
        WorkerAction::Renew {
            expected: fence_b.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let b_drain = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-drain",
        &w_b,
        WorkerAction::BeginDrain {
            expected: fence_b.clone(),
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&b_drain).lease.as_ref().unwrap().lifecycle, 3);
    let b_unregister = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-unregister",
        &w_b,
        WorkerAction::Unregister {
            expected: fence_b.clone(),
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&b_unregister)
            .lease
            .as_ref()
            .unwrap()
            .lifecycle,
        4
    );
    // Short lease used later for real clock-expiry rejection.
    let c_register = worker_mutate(
        &mut worker_c_client,
        true,
        &worker_route,
        b"w-c-register",
        &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_c),
            lease_millis: 1500,
        },
        w_deadline(),
    )
    .await;
    let fence_c = member_fence(worker_member(&c_register));

    // Coordinator membership enrollment and lifecycle including replacement.
    let read_enrollment = |client: &mut CoordClient,
                           route: &meta_protocol::command::MetaScopeRoute,
                           deadline: InstantValue| {
        let mut client = client.clone();
        let route = route.clone();
        async move {
            let reply = client
                .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
                    endpoint: None,
                    route: Some(wire_route(&route)),
                    absolute_deadline: Some(wire_time(deadline)),
                })
                .await
                .unwrap()
                .into_inner();
            match reply.result {
                Some(wire::read_coordinator_enrollment_response::Result::Enrollment(e)) => e,
                other => panic!("coordinator enrollment read failed: {other:?}"),
            }
        }
    };
    let coord1_enrollment =
        read_enrollment(&mut coord1_client, &coord_route, w_deadline()).await;
    let coord1_rev = coord1_enrollment.enrollment_revision.unwrap();
    assert_eq!(coord1_enrollment.certificate_sha256, coord1_leaf.to_vec());
    let coord2_enrollment =
        read_enrollment(&mut coord2_client, &coord_route, w_deadline()).await;
    let coord2_rev = coord2_enrollment.enrollment_revision.unwrap();
    assert_eq!(coord2_enrollment.certificate_sha256, coord2_leaf.to_vec());
    let coord_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-a".into(),
            incarnation: "inc-one".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let coord1_register_deadline = shift(clock.now().unwrap(), 20);
    let (action, wire_action) = coord_register(coord_reg.clone(), None, 60_000);
    include!("scene_04_coordinator_and_registry.rs");
}
