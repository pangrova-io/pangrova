{
    let mut watch_cursor = cursor.clone();
    let mut watched = 0usize;
    let mut last_sequence = 0u64;
    loop {
        let mut stream = registry_client
            .watch_workers(wire::WatchWorkersRequest {
                route: Some(worker_route_wire.clone()),
                absolute_deadline: Some(wire_time(w_deadline())),
                cursor: Some(watch_cursor.clone()),
                max_events: Some(1),
                max_response_bytes: Some(1024 * 1024),
            })
            .await
            .unwrap()
            .into_inner();
        let reply = stream.message().await.unwrap().expect("watch response");
        let page = match reply.result {
            Some(wire::watch_workers_response::Result::Page(page)) => page,
            other => panic!("watch failed: {other:?}"),
        };
        for event in &page.events {
            let position = event.position.as_ref().expect("position");
            let sequence = position.sequence.unwrap();
            if watched > 0 {
                assert_eq!(sequence, last_sequence + 1);
            }
            last_sequence = sequence;
            let lease = event.lease.as_ref().expect("lease");
            assert_eq!(
                lease
                    .fence
                    .as_ref()
                    .unwrap()
                    .identity
                    .as_ref()
                    .unwrap()
                    .worker_id,
                "worker-a"
            );
            watched += 1;
        }
        let next = page.next.expect("next cursor");
        let has_more = page.has_more.unwrap_or(false);
        watch_cursor = next;
        if !has_more {
            break;
        }
        assert!(watched <= 2);
    }
    assert_eq!(watched, 2);
    // Tampered sealed cursor cannot be reused and fails closed with resync.
    let mut tampered_cursor = cursor.clone();
    tampered_cursor.sealed_token[0] ^= 1;
    let mut tampered_stream = registry_client
        .watch_workers(wire::WatchWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            cursor: Some(tampered_cursor),
            max_events: Some(8),
            max_response_bytes: Some(1024 * 1024),
        })
        .await
        .unwrap()
        .into_inner();
    let tampered_watch = tampered_stream
        .message()
        .await
        .unwrap()
        .expect("watch response");
    assert!(matches!(
        tampered_watch.result,
        Some(wire::watch_workers_response::Result::ResyncRequired(_))
    ));
    // Negative reads: worker TLS identity cannot read another Worker and
    // Worker self-read never grants List/Watch/peer verification.
    let denied_point = worker_c_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_point.result {
        Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("worker TLS read should be denied: {other:?}"),
    }
    // An enrolled Worker certificate with the same logical id but a foreign
    // admission domain cannot read the current member record.
    let foreign_domain_point = worker_foreign_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match foreign_domain_point.result {
        Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("foreign admission-domain Worker self-read must be denied: {other:?}"),
    }
    // A Worker may read its own exact retired or non-Ready current member;
    // the response preserves the real lifecycle and never becomes Fenced for expected=None.
    let self_retired = worker_b_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-b".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match self_retired.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(
                    m.lease.as_ref().unwrap().fence,
                    Some(wire_worker_fence(&fence_b))
                );
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 4);
            }
            other => panic!("retired Worker self-read failed: {other:?}"),
        },
        other => panic!("retired Worker self-read failed: {other:?}"),
    }
    let self_registered = worker_c_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-c".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match self_registered.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(
                    m.lease.as_ref().unwrap().fence,
                    Some(wire_worker_fence(&fence_c))
                );
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 1);
            }
            other => panic!("non-Ready Worker self-read failed: {other:?}"),
        },
        other => panic!("non-Ready Worker self-read failed: {other:?}"),
    }
    let denied_list = worker_a2_client
        .list_workers(wire::ListWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_members: Some(1),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::list_workers_request::Start::Fresh(
                wire::StartWorkerList {},
            )),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_list.result {
        Some(wire::list_workers_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("Worker TLS List must be denied: {other:?}"),
    }
    let mut denied_watch_stream = worker_a2_client
        .watch_workers(wire::WatchWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            cursor: Some(cursor.clone()),
            max_events: Some(1),
            max_response_bytes: Some(1024 * 1024),
        })
        .await
        .unwrap()
        .into_inner();
    let denied_watch = denied_watch_stream
        .message()
        .await
        .unwrap()
        .expect("watch response");
    match denied_watch.result {
        Some(wire::watch_workers_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("Worker TLS Watch must be denied: {other:?}"),
    }
    let denied_telemetry_peer = worker_a2_client
        .verify_worker_telemetry_peer(wire::VerifyWorkerTelemetryPeerRequest {
            route: Some(worker_route_wire.clone()),
            original_leaf_sha256: vec![5; 32],
            expected: Some(wire::WorkerProcessIdentity {
                worker_id: w_a2.worker_id.clone(),
                admission_domain_id: w_a2.admission_domain_id.clone(),
                incarnation_id: w_a2.incarnation_id.clone(),
            }),
            absolute_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match denied_telemetry_peer.result {
        Some(wire::verify_worker_telemetry_peer_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4)
        }
        other => panic!("Worker TLS VerifyWorkerTelemetryPeer must be denied: {other:?}"),
    }
    let denied_private_peer = worker_a2_client
        .verify_worker_private_peer(wire::VerifyWorkerPrivatePeerRequest {
            route: Some(worker_route_wire.clone()),
            original_leaf_sha256: vec![6; 32],
            expected: Some(wire::WorkerProcessIdentity {
                worker_id: w_a2.worker_id.clone(),
                admission_domain_id: w_a2.admission_domain_id.clone(),
                incarnation_id: w_a2.incarnation_id.clone(),
            }),
            absolute_deadline: Some(wire_time(w_deadline())),
            purpose: 1,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_private_peer.result {
        Some(wire::verify_worker_private_peer_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4)
        }
        other => panic!("Worker TLS VerifyWorkerPrivatePeer must be denied: {other:?}"),
    }

    // Soft telemetry round-trip over the same production listener. Reporting
    // must not append any Raft log/revision; only the bounded service store changes.
    let mut point_before_client = registry_client.clone();
    let point_before = point_before_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: Some(wire_worker_fence(&fence_a2)),
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    let applied_before = match point_before.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            obs.cut.expect("cut").applied.expect("applied")
        }
        other => panic!("pre-telemetry point read failed: {other:?}"),
    };
    // No registered member and a live member without a sample both return
    // an authorized absence. Neither can invent telemetry or advance Raft.
    for worker_id in ["worker-missing", "worker-a"] {
        assert_absent(
            worker_read_soft(&mut registry_client, &worker_route, worker_id, w_deadline())
                .await,
            worker_id,
        );
    }
    let sample_a2_seq1 = wire_soft_sample(1, 4096);
    let accepted = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a2,
        sample_a2_seq1.clone(),
        w_deadline(),
    )
    .await;
    assert!(
        report_accepted(&accepted),
        "Worker telemetry report rejected: {accepted:?}"
    );
    let read_a2 = observation(
        worker_read_soft(
            &mut registry_client,
            &worker_route,
            "worker-a",
            w_deadline(),
        )
        .await,
    );
    assert_eq!(read_a2.worker_id, "worker-a");
    assert_eq!(
        read_a2.lease.as_ref().unwrap().fence,
        Some(wire_worker_fence(&fence_a2))
    );
    assert_eq!(read_a2.lease.as_ref().unwrap().lifecycle, 2);
    assert_eq!(read_a2.sample, Some(sample_a2_seq1.clone()));
    assert_eq!(
        read_a2.cut.as_ref().unwrap().applied,
        Some(applied_before.clone())
    );
    assert_eq!(
        read_a2.cut.as_ref().unwrap().expires_at,
        Some(wire_time(shift(advancing.current(), 5))),
    );
    let mut point_after_client = registry_client.clone();
    let point_after = point_after_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: Some(wire_worker_fence(&fence_a2)),
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match point_after.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            assert_eq!(obs.cut.expect("cut").applied, Some(applied_before.clone()));
            match obs.value {
                Some(wire::worker_point_observation::Value::Member(m)) => {
                    assert_eq!(
                        m.lease.as_ref().unwrap().fence,
                        Some(wire_worker_fence(&fence_a2))
                    )
                }
                other => panic!("post-telemetry Coordinator GetWorker changed: {other:?}"),
            }
        }
        other => panic!("post-telemetry Coordinator GetWorker failed: {other:?}"),
    }
    // Same exact fence requires strictly newer sample sequence.
    let stale_sequence = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a2,
        sample_a2_seq1.clone(),
        w_deadline(),
    )
    .await;
    assert!(matches!(
        stale_sequence.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(_))
    ));
    assert_eq!(
        observation(
            worker_read_soft(
                &mut registry_client,
                &worker_route,
                "worker-a",
                w_deadline()
            )
            .await
        )
        .sample,
        Some(sample_a2_seq1.clone())
    );
    let sample_a2_seq2 = wire_soft_sample(2, 8192);
    let accepted = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a2,
        sample_a2_seq2.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    assert_eq!(
        observation(
            worker_read_soft(
                &mut registry_client,
                &worker_route,
                "worker-a",
                w_deadline()
            )
            .await
        )
        .sample,
        Some(sample_a2_seq2.clone())
    );
    // Negative authorization: wrong fence, foreign admission domain, stale
    // route, non-Ready lease, Coordinator caller and Worker read calls.
    let wrong_fence = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a1,
        wire_soft_sample(3, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&wrong_fence), 4);
    let mut foreign_domain = fence_a2.clone();
    foreign_domain.identity.admission_domain_id = "00000000-0000-0000-0000-000000000099".into();
    let foreign_domain_report = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &foreign_domain,
        wire_soft_sample(4, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&foreign_domain_report), 4);
    let mut wrong_report_route = worker_route.clone();
    wrong_report_route.directory_revision += 1;
    let wrong_route_report = worker_report_soft(
        &mut worker_a2_client,
        &wrong_report_route,
        &fence_a2,
        wire_soft_sample(5, 1024),
        w_deadline(),
    )
    .await;
    assert!(matches!(
        wrong_route_report.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(_))
    ));
    let non_ready_report = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        wire_soft_sample(1, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&non_ready_report), 4);
    let coordinator_report = worker_report_soft(
        &mut registry_client,
        &worker_route,
        &fence_a2,
        wire_soft_sample(6, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&coordinator_report), 4);
    assert_eq!(
        read_unavailable_reason(
            &worker_read_soft(
                &mut worker_a2_client,
                &worker_route,
                "worker-b",
                w_deadline()
            )
            .await
        ),
        4
    );
    assert_eq!(
        read_unavailable_reason(
            &worker_read_soft(
                &mut worker_a2_client,
                &worker_route,
                "worker-a",
                w_deadline()
            )
            .await
        ),
        4
    );
    // Oversized collection, long text and zero sequence fail before any update.
    for invalid_sample in [
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec!["/x".into(); 257],
            ..wire_soft_sample(7, 1024)
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec!["x".repeat(1025)],
            ..wire_soft_sample(7, 1024)
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: (0..256)
                .map(|i| format!("{i:02}-{}", "x".repeat(180)))
                .collect(),
            ..wire_soft_sample(7, 1024)
        },
        wire_soft_sample(0, 1024),
    ] {
        let rejected = worker_a2_client
            .report_worker_soft_telemetry(wire::ReportWorkerSoftTelemetryRequest {
                route: Some(wire_route(&worker_route)),
                expected: Some(wire_worker_fence(&fence_a2)),
                absolute_deadline: Some(wire_time(w_deadline())),
                sample: Some(invalid_sample),
            })
            .await
            .unwrap_err();
        assert_eq!(rejected.code(), Code::InvalidArgument);
    }
    assert_eq!(
        observation(
            worker_read_soft(
                &mut registry_client,
                &worker_route,
                "worker-a",
                w_deadline()
            )
            .await
        )
        .sample,
        Some(sample_a2_seq2.clone())
    );
    // Replacement process reads exact predecessor fence, then removes the old
    // fence sample before reporting under its new fence.
    let a3_register = worker_mutate(
        &mut worker_a3_client,
        true,
        &worker_route,
        b"w-a3-replace",
        &w_a3,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(fence_a2.clone()),
            registration: worker_registration(&w_a3),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let a3_member = worker_member(&a3_register);
    let fence_a3 = member_fence(a3_member);
    assert_eq!(fence_a3.generation, 3);
    let a3_registration_revision = a3_member
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let a3_record_sha: [u8; 32] = a3_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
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
    include!("scene_06_live_window.rs");
}
