{
    // Before provision, ordinary remote serve cannot open an absent group,
    // and a tampered signed manifest is rejected
    // before any target DB creation.
    for storage_name in &target_storage_names {
        private(&dir.join(storage_name));
    }
    for node in 0..voter_count {
        let denied = runtime::start_remote_host(
            target_config(
                dir,
                node as u64,
                target_peers[node],
                &target_cert_names[node],
                &target_storage_names[node],
                root_peer,
                root_peer_leaf,
                operator_pin,
            )
            .validate()
            .unwrap(),
            &target_processes[node],
            clock.clone(),
            crypto.clone(),
        )
        .await;
        assert!(
            denied.is_err(),
            "absent placement {node} was served as active"
        );
        assert!(!dir
            .join(&target_storage_names[node])
            .join("group-data")
            .exists());
    }
    let tampered_result = runtime::start_pending_target(
        target_config(
            dir,
            0,
            target_peers[0],
            &target_cert_names[0],
            &target_storage_names[0],
            root_peer,
            root_peer_leaf,
            operator_pin,
        )
        .validate()
        .unwrap(),
        TARGET_GROUP,
        &target_processes[0],
        &tampered_path,
        PersistedLogId {
            term: 1,
            node_id: 0,
            index: 999_999,
        },
        TargetStart::Fresh,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    assert!(
        tampered_result.is_err(),
        "tampered target manifest accepted"
    );
    assert!(!dir
        .join(&target_storage_names[0])
        .join("group-data")
        .exists());

    // Provision the pending group through the real public root service.
    let provision_intent = RootGroupIntent {
        operation_id: b"provision-data".to_vec(),
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: shift(clock.now().unwrap(), 30),
        action: RootGroupAction::Provision(signed_bootstrap.clone()),
    };
    let provision_digest = provision_intent.digest().unwrap();
    let mut groups_client =
        wire::root_group_provision_service_client::RootGroupProvisionServiceClient::new(
            admin_channel.clone(),
        );
    let original = wire::RootGroupMutationRequest {
        root_route: Some(wire_route(&root_route)),
        operation_id: provision_intent.operation_id.clone(),
        original_admin_certificate_sha256: admin_leaf.to_vec(),
        original_admin_enrollment_revision: Some(admin_rev),
        absolute_deadline: Some(wire_time(provision_intent.absolute_deadline)),
        intent_sha256: provision_digest.to_vec(),
        action: Some(wire::root_group_mutation_request::Action::Provision(
            wire::RootGroupProvision {
                signed_canonical_manifest: signed_bytes.clone(),
            },
        )),
    };
    let reply = groups_client
        .mutate_root_group(original.clone())
        .await
        .unwrap()
        .into_inner();
    let receipt = match reply.result {
        Some(wire::root_group_mutation_response::Result::Receipt(r)) => r,
        other => panic!("root group provision failed: {other:?}"),
    };
    assert_eq!(receipt.outcome, 1);
    assert_eq!(receipt.operation_id, original.operation_id);
    assert_eq!(receipt.group_id, TARGET_GROUP);
    assert_eq!(receipt.intent_sha256, provision_digest);
    assert_eq!(receipt.original_deadline, original.absolute_deadline);
    assert_eq!(receipt.changed, receipt.created);
    let root_created = from_wire_log(receipt.created.as_ref().expect("created log id"));
    let placement = placement::Placement {
        dir,
        clock: clock.as_ref(),
        root_peer,
        root: &root_descriptor.replica_nodes[0],
        pending: meta_protocol::group::provision::PendingGroupProvision {
            original: signed_bootstrap,
            created: root_created,
            refreshed: None,
        },
    };
    assert_eq!(
        receipt.commitment_sha256,
        placement.pending.authorization_sha256().unwrap()
    );
    placement.check_pending(&target_cert_names[0]).await;
    // Fail-closed: before any target voter bootstraps, status stays Pending
    // and no qualified directory descriptor exists.
    let status_reply = groups_client
        .read_root_group_status(wire::ReadRootGroupStatusRequest {
            root_route: Some(wire_route(&root_route)),
            group_id: TARGET_GROUP.to_vec(),
            absolute_deadline: Some(deadline(20)),
        })
        .await
        .unwrap()
        .into_inner();
    match status_reply.result {
        Some(wire::read_root_group_status_response::Result::Observation(obs)) => {
            match obs.state {
                Some(wire::root_group_observation::State::Pending(_)) => {}
                other => panic!("expected pending group status: {other:?}"),
            }
        }
        other => panic!("root group status unavailable: {other:?}"),
    }

    // A foreign local process identity is denied against the current pending
    // root witness before the target creates any physical DB.
    let pending_foreign = runtime::start_pending_target(
        target_config(
            dir,
            0,
            target_peers[0],
            &target_cert_names[0],
            &target_storage_names[0],
            root_peer,
            root_peer_leaf,
            operator_pin,
        )
        .validate()
        .unwrap(),
        TARGET_GROUP,
        b"foreign-proc",
        &signed_path,
        root_created,
        TargetStart::Fresh,
        clock.clone(),
        crypto.clone(),
    )
    .await;
    assert!(
        pending_foreign.is_err(),
        "foreign pending target process accepted"
    );
    assert!(!dir
        .join(&target_storage_names[0])
        .join("group-data")
        .exists());

    let spawn_pending = |node: usize| {
        tokio::spawn(start_pending_voter(
            dir.to_path_buf(),
            node,
            target_peers.clone(),
            target_cert_names.clone(),
            target_storage_names.clone(),
            target_processes.clone(),
            root_peer,
            root_peer_leaf,
            operator_pin,
            signed_path.clone(),
            root_created,
            clock.clone(),
            crypto.clone(),
        ))
    };
    let await_started = |handles: Vec<
        tokio::task::JoinHandle<std::io::Result<runtime::PendingTargetHost>>,
    >| async move {
        let mut started = Vec::with_capacity(handles.len());
        for handle in handles {
            started.push(handle.await.unwrap().unwrap());
        }
        started
    };

    // Boot the real target Raft owners concurrently. A three-voter target
    // commits its original bootstrap only with a quorum of target voters, but
    // the root collector must still observe every voter before activation.
    let initial_handles = if voter_count == 3 {
        vec![spawn_pending(0), spawn_pending(1)]
    } else {
        vec![spawn_pending(0)]
    };
    let mut targets = await_started(initial_handles).await;
    for (node, target) in targets.iter().enumerate() {
        assert!(
            target.peer_running(),
            "target voter {node} peer listener inactive"
        );
    }
    let mut committed = None;
    if voter_count == 3 {
        let held = targets[0]
            .await_activated(Duration::from_millis(1_100))
            .await
            .expect_err("root activated target before all three voter witnesses existed");
        assert!(
            held.to_string()
                .contains("pending target activation deadline"),
            "unexpected premature activation error: {held}"
        );
        let status_reply = groups_client
            .read_root_group_status(wire::ReadRootGroupStatusRequest {
                root_route: Some(wire_route(&root_route)),
                group_id: TARGET_GROUP.to_vec(),
                absolute_deadline: Some(deadline(20)),
            })
            .await
            .unwrap()
            .into_inner();
        match status_reply.result {
            Some(wire::read_root_group_status_response::Result::Observation(obs)) => {
                match obs.state {
                    Some(wire::root_group_observation::State::Pending(_)) => {}
                    other => {
                        panic!("expected pending status without third voter witness: {other:?}")
                    }
                }
            }
            other => panic!("root group status unavailable: {other:?}"),
        }
        let first = placement.check_applied(0, target_peers[0]).await;
        assert_eq!(first, placement.check_applied(1, target_peers[1]).await);
        committed = Some(first);
        targets.extend(await_started(vec![spawn_pending(2)]).await);
    }
    let mut activations = Vec::with_capacity(voter_count);
    for (node, target) in targets.iter().enumerate() {
        assert!(
            target.peer_running(),
            "target voter {node} peer listener inactive before activation"
        );
        // Wall expiry has already arrived, although the monotonic budget
        // remains positive. No late result may arm the local readiness RPC.
        let now = clock.now().unwrap();
        let expired = ReadDeadline::start(shift(now, -1), now).unwrap();
        let error = meta_server::qualification_support::await_target_activated_until(target, expired).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(!meta_server::qualification_support::target_ready(target));
        let active = target
            .await_activated(Duration::from_secs(30))
            .await
            .unwrap();
        assert!(meta_server::qualification_support::target_ready(target));
        assert_eq!(active.descriptor, target_descriptor);
        assert_eq!(active.descriptor.replica_nodes.len(), voter_count);
        assert_eq!(
            active.descriptor.replica_nodes[node].placement.node_id,
            node as u64
        );
        assert_eq!(
            active.descriptor.replica_nodes[node].peer_certificate_sha256,
            target_leaves[node]
        );
        assert_eq!(
            active.descriptor.replica_nodes[node].process_incarnation,
            target_processes[node]
        );
        assert_eq!(
            active.qualified.initial_membership,
            target_descriptor.membership_log_id
        );
        activations.push(active);
    }
    let qualified = activations
        .first()
        .expect("at least one target activation")
        .qualified
        .clone();
    assert!(activations
        .iter()
        .all(|active| active.qualified == qualified));
    if let Some(id) = committed {
        assert_eq!(id, qualified.bootstrap_committed);
    }
    placement.check_revoked(0, target_peers[0]).await;
    placement
        .check_active(0, &target_cert_names[0], &qualified, target_peers[0])
        .await;
    let status_reply = groups_client
        .read_root_group_status(wire::ReadRootGroupStatusRequest {
            root_route: Some(wire_route(&root_route)),
            group_id: TARGET_GROUP.to_vec(),
            absolute_deadline: Some(deadline(20)),
        })
        .await
        .unwrap()
        .into_inner();
    match status_reply.result {
        Some(wire::read_root_group_status_response::Result::Observation(obs)) => {
            match obs.state {
                Some(wire::root_group_observation::State::Qualified(q)) => {
                    assert_eq!(q.created, Some(wire_log(root_created)));
                    assert_eq!(
                        q.bootstrap_committed,
                        Some(wire_log(qualified.bootstrap_committed))
                    );
                    assert_eq!(
                        q.initial_membership.map(|id| from_wire_log(&id)),
                        Some(target_descriptor.membership_log_id)
                    );
                    assert_eq!(
                        q.activated.map(|id| from_wire_log(&id)),
                        Some(qualified.activated)
                    );
                    assert_eq!(
                        q.manifest_sha256,
                        bootstrap_manifest.digest().unwrap().to_vec()
                    );
                    assert_eq!(q.descriptor_sha256, descriptor_sha256.to_vec());
                    assert_eq!(q.proof_sha256, qualified.proof_sha256.to_vec());
                }
                other => panic!("expected qualified group status: {other:?}"),
            }
        }
        other => panic!("root group status unavailable: {other:?}"),
    }
    let owners: Vec<_> = targets
        .iter()
        .map(|target| meta_server::qualification_support::target_weak_owner(target).unwrap())
        .collect();
    for target in targets {
        target.shutdown().await.unwrap();
    }
    for (node, owner) in owners.iter().enumerate() {
        assert!(
            owner.upgrade().is_none(),
            "stopped pending target {node} retained physical owner"
        );
    }

    // Active serve startup reopens every target through the same Qualified
    // root authority and serves the peer listener without signed pending input.
    let spawn_active = |node: usize| {
        tokio::spawn(start_active_voter(
            dir.to_path_buf(),
            node,
            target_peers.clone(),
            target_cert_names.clone(),
            target_storage_names.clone(),
            target_processes.clone(),
            root_peer,
            root_peer_leaf,
            operator_pin,
            clock.clone(),
            crypto.clone(),
        ))
    };
    let await_active = |handles: Vec<
        tokio::task::JoinHandle<std::io::Result<runtime::RemoteRunningHost>>,
    >| async move {
        let mut started = Vec::with_capacity(handles.len());
        for handle in handles {
            started.push(handle.await.unwrap().unwrap());
        }
        started
    };
    let handles = (0..voter_count).map(|node| spawn_active(node)).collect();
    let mut active_hosts = await_active(handles).await;
    for (node, active_host) in active_hosts.iter().enumerate() {
        assert!(
            active_host.peer_running(),
            "active target voter {node} peer inactive"
        );
        assert_eq!(active_host.group_count(), 1);
        let group = active_host
            .group(TARGET_GROUP)
            .expect("active target group");
        assert_eq!(group.placement().node_id, node as u64);
    }
    let owners: Vec<_> = active_hosts
        .iter()
        .map(|host| Arc::downgrade(&host.group(TARGET_GROUP).unwrap()))
        .collect();
    // Restart one active voter through ordinary serve while the remaining
    // target quorum stays live, then prove the restarted owner converges.
    let restarted_node = voter_count - 1;
    let restarted_owner = owners[restarted_node].clone();
    active_hosts.pop().unwrap().shutdown().await.unwrap();
    assert!(
        restarted_owner.upgrade().is_none(),
        "stopped active target retained physical owner"
    );
    // This is a real late bind failure after durable authorization. A
    // failed process must release its group before the same-disk restart.
    let occupied = TcpListener::bind(target_peers[restarted_node])
        .await
        .unwrap();
    let denied = tokio::time::timeout(Duration::from_secs(20), spawn_active(restarted_node))
        .await
        .expect("remote startup did not drain its earlier owner")
        .unwrap();
    match denied {
        Err(error) => {
            assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
            assert!(
                !error.to_string().contains("shutdown not confirmed"),
                "{error}"
            );
        }
        Ok(_) => panic!("remote listener unexpectedly bound an occupied address"),
    }
    drop(occupied);
    let restarted = await_active(vec![spawn_active(restarted_node)])
        .await
        .pop()
        .unwrap();
    assert!(
        restarted.peer_running(),
        "restarted active target peer inactive"
    );
    assert_eq!(restarted.group_count(), 1);
    assert_eq!(
        restarted.group(TARGET_GROUP).unwrap().placement().node_id,
        restarted_node as u64
    );
    // Compare every durable marker with the cut from before shutdown, including
    // the disk just reopened after the late bind failure.
    for host in active_hosts.iter().chain(std::iter::once(&restarted)) {
        let group = host.group(TARGET_GROUP).unwrap();
        group
            .require_current_membership(&target_membership)
            .await
            .unwrap();
        group.require_qualified_target(&qualified).await.unwrap();
    }
    placement
        .check_revoked(restarted_node, target_peers[restarted_node])
        .await;
    placement
        .check_active(
            restarted_node,
            &target_cert_names[restarted_node],
            &qualified,
            target_peers[restarted_node],
        )
        .await;
    let resolved = groups_client
        .resolve_root_group(wire::ResolveRootGroupRequest {
            original: Some(original),
            status_deadline: Some(deadline(5)),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        resolved.result,
        Some(wire::resolve_root_group_response::Result::Receipt(receipt))
    );
    let restarted_owner = Arc::downgrade(&restarted.group(TARGET_GROUP).unwrap());
    restarted.shutdown().await.unwrap();
    assert!(
        restarted_owner.upgrade().is_none(),
        "restarted active target retained physical owner"
    );
    for host in active_hosts {
        host.shutdown().await.unwrap();
    }
    for (node, owner) in owners.iter().enumerate() {
        if node != restarted_node {
            assert!(
                owner.upgrade().is_none(),
                "stopped active target {node} retained physical owner"
            );
        }
    }

    // Wrong local process identity is denied by active remote startup.
    for node in 0..voter_count {
        let wrong_process = runtime::start_remote_host(
            target_config(
                dir,
                node as u64,
                target_peers[node],
                &target_cert_names[node],
                &target_storage_names[node],
                root_peer,
                root_peer_leaf,
                operator_pin,
            )
            .validate()
            .unwrap(),
            b"foreign-proc",
            clock.clone(),
            crypto.clone(),
        )
        .await;
        assert!(
            wrong_process.is_err(),
            "foreign remote process {node} accepted"
        );
    }

    let _ = provider_stop.send(());
    provider_task.await.unwrap();
    serving.shutdown().await.unwrap();
}
