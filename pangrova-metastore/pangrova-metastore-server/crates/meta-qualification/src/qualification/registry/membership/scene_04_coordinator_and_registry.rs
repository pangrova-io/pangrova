{
    use wire::current_coordinator_enrollment::Member;
    assert!(matches!(
        coord1_enrollment.member,
        Some(Member::MemberAbsent(_))
    ));
    assert!(matches!(
        coord2_enrollment.member,
        Some(Member::MemberAbsent(_))
    ));
    let coord1_register_request = coord_request(
        &coord_route,
        coord1_leaf,
        coord1_rev,
        b"coord-register-1",
        coord1_register_deadline,
        action,
        wire_action,
    );
    let coord1_register_reply = coord1_client
        .mutate_coordinator_membership(coord1_register_request.clone())
        .await
        .unwrap()
        .into_inner();
    let coord1_register_receipt = coord_receipt(coord1_register_reply);
    assert_eq!(coord1_register_receipt.lifecycle, 1);
    let fence1 = fence_from_wire(coord1_register_receipt.fence.as_ref().unwrap());
    assert_eq!(fence1.generation, 1);
    assert_eq!(fence1.token, 1);
    let coord2_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-a".into(),
            incarnation: "inc-two".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let live_predecessor = {
        let own = read_enrollment(&mut coord1_client, &coord_route, w_deadline()).await;
        assert_eq!(own.member, Some(Member::MemberFence(wire_fence(&fence1))));
        let previous = read_enrollment(&mut coord2_client, &coord_route, w_deadline()).await;
        assert_eq!(previous.identity, coord2_enrollment.identity);
        assert_eq!(previous.certificate_sha256, coord2_leaf.to_vec());
        assert_eq!(previous.enrollment_revision, Some(coord2_rev));
        assert_eq!(previous.member, own.member);
        let Some(Member::MemberFence(prior)) = previous.member else {
            panic!("missing live predecessor");
        };
        fence_from_wire(&prior)
    };
    // A successor can read the same fence across a renewal and drain. Only
    // the state machine can decide whether the current lease permits succession.
    let mut reject_live_replacement = async |operation_id: &[u8]| {
        let (action, wire_action) =
            coord_register(coord2_reg.clone(), Some(live_predecessor.clone()), 60_000);
        let rejected = coord_rejected(
            coord_mutate(
                &mut coord2_client,
                &coord_route,
                coord2_leaf,
                coord2_rev,
                operation_id,
                w_deadline(),
                action,
                wire_action,
            )
            .await,
        );
        assert_eq!(rejected, 6); // INVALID_TRANSITION
    };
    reject_live_replacement(b"coord-replace-registered").await;
    // Renew with the exact current fence advances member version.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renew1 = coord_receipt(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-1",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renew1.lifecycle, 1);
    assert_eq!(
        renew1.member_version.unwrap(),
        coord1_register_receipt.member_version.unwrap() + 1
    );
    // Wrong fence on renew is rejected without advancing membership.
    let mut wrong_fence = fence1.clone();
    wrong_fence.token += 1;
    let (action, wire_action) = coord_renew(wrong_fence, 60_000);
    let wrong_renew = coord_rejected(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-wrong",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(wrong_renew, 6); // INVALID_TRANSITION
                                // BeginDrain -> Retire on the exact fence, then reject post-retire renew.
    let (action, wire_action) = coord_drain(fence1.clone());
    let drained = coord_receipt(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-drain-1",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(drained.lifecycle, 3);
    assert_eq!(
        drained.member_version.unwrap(),
        renew1.member_version.unwrap() + 1
    );
    reject_live_replacement(b"coord-replace-draining").await;
    metadata::denied(&coord1_channel, &source_route, w_deadline()).await;
    let (action, wire_action) = coord_retire(fence1.clone());
    let retired = coord_receipt(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-retire-1",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(retired.lifecycle, 4);
    assert_eq!(
        retired.member_version.unwrap(),
        drained.member_version.unwrap() + 1
    );
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let retired_renew = coord_rejected(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-retired",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(retired_renew, 5); // FENCED

    // Replacement by a new enrolled process of the same coordinator id.
    let predecessor = {
        // Retirement leaves the logical member in place. Registration without
        // the predecessor is still rejected, and its exact CAS is readable.
        let (action, wire_action) = coord_register(coord2_reg.clone(), None, 60_000);
        let missing_predecessor = coord_rejected(
            coord_mutate(
                &mut coord2_client,
                &coord_route,
                coord2_leaf,
                coord2_rev,
                b"coord-replace-without-fence",
                w_deadline(),
                action,
                wire_action,
            )
            .await,
        );
        assert_eq!(missing_predecessor, 6); // INVALID_TRANSITION
        let current = read_enrollment(&mut coord2_client, &coord_route, w_deadline()).await;
        assert_eq!(current.identity, coord2_enrollment.identity);
        let Some(Member::MemberFence(prior)) = current.member else {
            panic!("retired member lost its registration fence");
        };
        assert_eq!(prior, wire_fence(&fence1));
        fence_from_wire(&prior)
    };
    let (action, wire_action) = coord_register(coord2_reg.clone(), Some(predecessor), 60_000);
    let replaced = coord_receipt(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-replace",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(replaced.lifecycle, 1);
    let fence2 = fence_from_wire(replaced.fence.as_ref().unwrap());
    assert_eq!(fence2.generation, 2);
    assert_eq!(fence2.token, 2);
    let replacement = read_enrollment(&mut coord2_client, &coord_route, w_deadline()).await;
    assert_eq!(
        replacement.member,
        Some(Member::MemberFence(wire_fence(&fence2)))
    );
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let old_fence_renew = coord_rejected(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-old-fence",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(old_fence_renew, 5); // FENCED
                                    // Resolve exact original receipt and a known-missing operation.
    let resolve_reply = coord1_client
        .resolve_coordinator_membership(wire::ResolveCoordinatorMembershipRequest {
            original: Some(coord1_register_request.clone()),
            status_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match resolve_reply.result {
        Some(wire::resolve_coordinator_membership_response::Result::Receipt(r)) => {
            assert_eq!(r.operation_id, coord1_register_receipt.operation_id);
            assert_eq!(r.applied_revision, coord1_register_receipt.applied_revision);
            assert_eq!(r.fence, coord1_register_receipt.fence);
        }
        other => panic!("coordinator receipt resolve failed: {other:?}"),
    }
    let mut missing_request = coord1_register_request.clone();
    missing_request.operation_id = b"coord-never-committed".to_vec();
    let missing_intent = CoordinatorMembershipIntent {
        operation_id: missing_request.operation_id.clone(),
        certificate_sha256: coord1_leaf,
        enrollment_revision: coord1_rev,
        absolute_deadline: from_wire_time(missing_request.absolute_deadline.as_ref().unwrap()),
        action: CoordinatorMembershipAction::Register {
            registration: coord_reg.clone(),
            expected: None,
            lease_millis: 60_000,
        },
    };
    missing_request.intent_sha256 = missing_intent.digest().unwrap().to_vec();
    let missing_reply = coord1_client
        .resolve_coordinator_membership(wire::ResolveCoordinatorMembershipRequest {
            original: Some(missing_request),
            status_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        missing_reply.result,
        Some(wire::resolve_coordinator_membership_response::Result::Missing(_))
    ));
    // Negative authority: a Worker TLS identity is not a Coordinator.
    let mut denied_coord = CoordClient::new(worker_c_channel.clone());
    let denied_enrollment = denied_coord
        .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
            endpoint: None,
            route: Some(wire_route(&coord_route)),
            absolute_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match denied_enrollment.result {
        Some(wire::read_coordinator_enrollment_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4) // PERMISSION_DENIED
        }
        other => panic!("worker TLS coordinator enrollment read should be denied: {other:?}"),
    }
    // Read the exact catalog baseline + seal as the registered Coordinator.
    let baseline_reply = coord2_client
        .read_coordinator_catalog_baseline(wire::ReadCoordinatorCatalogBaselineRequest {
            registry_route: Some(wire_route(&coord_route)),
            expected: Some(wire_fence(&fence2)),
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
    let complete = match baseline_reply.result {
        Some(wire::read_coordinator_catalog_baseline_response::Result::Page(page)) => {
            match page.continuation {
                Some(wire::coordinator_catalog_baseline_page::Continuation::Complete(c)) => c,
                other => panic!("catalog baseline did not complete: {other:?}"),
            }
        }
        other => panic!("catalog baseline failed: {other:?}"),
    };
    let baseline_wire = complete.baseline.clone().expect("baseline");
    let baseline_rust = baseline_from_wire(&baseline_wire);
    // Tampered baseline is rejected as superseded and keeps Registered state.
    let mut tampered_wire = baseline_wire.clone();
    tampered_wire.catalog_count = Some(tampered_wire.catalog_count.unwrap() + 1);
    let tampered_rust = baseline_from_wire(&tampered_wire);
    let (action, wire_action) = coord_mark_ready(
        fence2.clone(),
        tampered_rust,
        tampered_wire,
        complete.completed_seal.clone(),
    );
    let tampered = coord_rejected(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-ready-tampered",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(tampered, 8); // BASELINE_SUPERSEDED
    metadata::denied(&coord2_channel, &source_route, w_deadline()).await;
    let (action, wire_action) = coord_mark_ready(
        fence2.clone(),
        baseline_rust,
        baseline_wire.clone(),
        complete.completed_seal.clone(),
    );
    let ready_coord = coord_receipt(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-ready",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(ready_coord.lifecycle, 2);
    assert_eq!(ready_coord.fence, Some(wire_fence(&fence2)));
    // A Coordinator renewal changes the authenticated membership cut even
    // when the process, credential, route and original page budget still match.
    let worker_route_wire = wire_route(&worker_route);
    let fresh_worker_list = || wire::ListWorkersRequest {
        route: Some(worker_route_wire.clone()),
        absolute_deadline: Some(wire_time(w_deadline())),
        max_members: Some(1),
        max_response_bytes: Some(1024 * 1024),
        start: Some(wire::list_workers_request::Start::Fresh(
            wire::StartWorkerList {},
        )),
        minimum_applied: None,
    };
    let mut prior = fresh_worker_list();
    let first = registry_client
        .list_workers(prior.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(wire::list_workers_response::Result::Page(first)) = first.result else {
        panic!("expected a Worker page before renewal");
    };
    assert_eq!(first.members.len(), 1);
    let prior_expiry = from_wire_time(first.cut.as_ref().unwrap().expires_at.as_ref().unwrap());
    let Some(wire::worker_list_page::Continuation::NextPageToken(token)) = first.continuation
    else {
        panic!("expected a retained Worker pin before renewal");
    };
    prior.start = Some(wire::list_workers_request::Start::PageToken(token));
    let (action, wire_action) = coord_renew(fence2.clone(), 60_000);
    let ready_renew = coord_receipt(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-ready-renew",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(ready_renew.lifecycle, 2);
    assert_eq!(ready_renew.fence, ready_coord.fence);
    assert_eq!(
        ready_renew.member_version.unwrap(),
        ready_coord.member_version.unwrap() + 1
    );
    let invalidated = registry_client
        .list_workers(prior)
        .await
        .unwrap()
        .into_inner();
    assert!(clock.now().unwrap() < prior_expiry);
    assert!(matches!(
        invalidated.result,
        Some(wire::list_workers_response::Result::ResyncRequired(_))
    ));
    if scenario == Scenario::Principal513 {
        metadata::check_memberships(&coord2_channel, &source_route, w_deadline(), &ready_renew)
            .await;
        drop((registry_client, denied_coord, coord1_client, coord2_client));
        drop((
            worker_a1_client,
            worker_a2_client,
            worker_a3_client,
            worker_foreign_client,
            worker_b_client,
            worker_c_client,
        ));
        drop((
            worker_a1_channel,
            worker_a2_channel,
            worker_a3_channel,
            worker_foreign_channel,
            worker_b_channel,
            worker_c_channel,
            coord1_channel,
            coord2_channel,
        ));
        drop((journal_admin, admin, source_client, admin_channel));
        serving.shutdown().await.unwrap();
        provider_stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), provider_task)
            .await
            .unwrap()
            .unwrap();
        return;
    }
    metadata::ready(&coord2_channel, &source_route, w_deadline(), &ready_renew).await;
    metadata::denied(&coord1_channel, &source_route, w_deadline()).await;
    metadata::denied(&worker_c_channel, &source_route, w_deadline()).await;
    let last_binding =
        iceberg::create_bindings(&coord2_channel, coord2_leaf, &source_route, w_deadline())
            .await;
    iceberg::verify(
        &coord2_channel,
        &source_route,
        w_deadline(),
        &ready_renew,
        last_binding,
    )
    .await;
    iceberg::denied(&worker_c_channel, &source_route, w_deadline()).await;

    // Real generated Worker Registry List/Get/Watch on the same listener,
    // authenticated by the current Ready Coordinator mTLS leaf.
    let mut list_request = fresh_worker_list();
    let mut first_page_token = None;
    let mut member_names = Vec::new();
    let completed_cursor;
    let mut page_count = 0usize;
    let mut first_cut = None;
    loop {
        let reply = registry_client
            .list_workers(list_request.clone())
            .await
            .unwrap()
            .into_inner();
        let page = match reply.result {
            Some(wire::list_workers_response::Result::Page(page)) => page,
            other => panic!("worker list failed: {other:?}"),
        };
        let cut = page.cut.clone().expect("list cut");
        if let Some(previous) = &first_cut {
            assert_eq!(&cut, previous);
        } else {
            first_cut = Some(cut.clone());
        }
        assert_eq!(cut.route, Some(worker_route_wire.clone()));
        for member in &page.members {
            let registration = member.registration.as_ref().expect("registration");
            member_names.push(registration.identity.as_ref().unwrap().worker_id.clone());
            assert_eq!(member.transport_fenced, Some(false));
            assert!(member.lease.is_some());
        }
        page_count += 1;
        match page.continuation {
            Some(wire::worker_list_page::Continuation::NextPageToken(token)) => {
                if first_page_token.is_none() {
                    first_page_token = Some(token.clone());
                }
                list_request.start = Some(wire::list_workers_request::Start::PageToken(token));
            }
            Some(wire::worker_list_page::Continuation::CompleteWatchCursor(cursor)) => {
                completed_cursor = Some(cursor);
                break;
            }
            None => panic!("worker list page without continuation"),
        }
    }
    assert_eq!(page_count, 3);
    assert_eq!(member_names, vec!["worker-a", "worker-b", "worker-c"]);
    let cursor = completed_cursor.expect("complete watch cursor");
    assert_eq!(cursor.route, Some(worker_route_wire.clone()));
    assert!(!cursor.sealed_token.is_empty());
    // Consumed page token cannot be replayed; stale route requires resync.
    let replay = registry_client
        .list_workers(wire::ListWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_members: Some(1),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::list_workers_request::Start::PageToken(
                first_page_token.unwrap(),
            )),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        replay.result,
        Some(wire::list_workers_response::Result::ResyncRequired(_))
    ));
    let mut stale_route = worker_route.clone();
    stale_route.directory_revision += 1;
    let stale_list = registry_client
        .list_workers(wire::ListWorkersRequest {
            route: Some(wire_route(&stale_route)),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_members: Some(8),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::list_workers_request::Start::Fresh(
                wire::StartWorkerList {},
            )),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        stale_list.result,
        Some(wire::list_workers_response::Result::ResyncRequired(_))
    ));
    // Point reads: current Ready member, fenced retired predecessor, known absence.
    let get = |room_route: &meta_protocol::command::MetaScopeRoute,
               worker_id: &str,
               expected: Option<&WorkerFence>| {
        let route = wire_route(room_route);
        let worker_id = worker_id.to_owned();
        let expected = expected.cloned();
        let deadline = w_deadline();
        let mut client = registry_client.clone();
        async move {
            client
                .get_worker(wire::GetWorkerRequest {
                    route: Some(route),
                    worker_id,
                    expected: expected.as_ref().map(wire_worker_fence),
                    absolute_deadline: Some(wire_time(deadline)),
                    minimum_applied: None,
                })
                .await
                .unwrap()
                .into_inner()
        }
    };
    let point_member = get(&worker_route, "worker-a", Some(&fence_a2)).await;
    match point_member.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(member)) => {
                assert_eq!(member.lease.as_ref().unwrap().lifecycle, 2);
                assert_eq!(member.transport_fenced, Some(false));
            }
            other => panic!("expected current worker-a member: {other:?}"),
        },
        other => panic!("get worker failed: {other:?}"),
    }
    let point_fenced = get(&worker_route, "worker-b", Some(&fence_b)).await;
    match point_fenced.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Fenced(f)) => {
                let expected = f.expected.expect("expected fence");
                assert_eq!(expected.identity.unwrap().worker_id, "worker-b");
            }
            other => panic!("expected fenced worker-b: {other:?}"),
        },
        other => panic!("get worker failed: {other:?}"),
    }
    let point_absent = get(&worker_route, "missing-worker", None).await;
    match point_absent.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            assert!(matches!(
                obs.value,
                Some(wire::worker_point_observation::Value::Absent(_))
            ));
        }
        other => panic!("get absent worker failed: {other:?}"),
    }
    // Watch: create two new committed events after the List snapshot cursor,
    // then consume both with max_events=1 and an authenticated sealed cursor.
    for (index, op) in [b"w-a2-watch-1".as_slice(), b"w-a2-watch-2".as_slice()]
        .into_iter()
        .enumerate()
    {
        let renewed = worker_mutate(
            &mut worker_a2_client,
            false,
            &worker_route,
            op,
            &w_a2,
            WorkerAction::Renew {
                expected: fence_a2.clone(),
                lease_millis: 60_000,
            },
            w_deadline(),
        )
        .await;
        assert_eq!(
            worker_member(&renewed).lease.as_ref().unwrap().lifecycle,
            2,
            "watch event renewal {index}"
        );
    }
    include!("scene_05_metadata_and_publication.rs");
}
