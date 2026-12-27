{
    budget::saturate_before_start(
        servings[old_leader].as_ref().unwrap(),
        groups[old_leader].as_ref().unwrap(),
        clock.clone(),
        admin_leaf,
        &plan,
        &counters,
    )
    .await;

    // Leader failover: quorum 2/3 rejects the old leader and elects a node
    // that never held the node-local artifact.
    groups[old_leader] = None;
    servings[old_leader]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let second_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(
        second_leader, old_leader,
        "stopped root leader was not replaced"
    );
    assert!(
        !snapshot_artifact_path(
            dir,
            &storage_names[second_leader],
            &plan.capture().manifest_sha256
        )
        .exists(),
        "new leader unexpectedly already held the old node-local capture artifact"
    );
    provider.set_root_addr(user_addrs[second_leader]);

    // Phase 2: the new leader commits an explicit abandon for sequence 1
    // (missing node-local artifact), recaptures sequence 2, and the provider
    // admits plus writes content but loses the ACK response.
    counters
        .fail_next_content_put_ack
        .store(true, Ordering::Release);
    let failed = servings[second_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await;
    assert!(failed.is_err(), "simulated lost content ACK was ignored");
    assert!(!counters.fail_next_content_put_ack.load(Ordering::Acquire));
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        2,
        "new capture did not PUT manifest and content once"
    );
    assert_eq!(counters.admits.load(Ordering::Acquire), 2);
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        1,
        "only the manifest verify preceded lost content ACK"
    );
    assert_eq!(counters.objects.lock().unwrap().len(), 2);
    let now = clock.now().unwrap();
    let active = groups[second_leader]
        .as_ref()
        .unwrap()
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await
        .unwrap();
    let plan2 = match active {
        RootBackupRecoveryStatus::Active(plan) => plan,
        _ => panic!("lost content ACK did not leave an active durable capture"),
    };
    assert_eq!(
        plan2.sequence(),
        2,
        "first abandoned sequence was reused or not consumed"
    );
    let attempt2 = plan2.active().unwrap();
    assert!(matches!(attempt2.manifest.phase, SlotPhase::Verified(..)));
    assert!(matches!(attempt2.content.phase, SlotPhase::Started(_)));
    assert!(matches!(
        attempt2.content.dispatch,
        ProviderDispatch::ProviderAdmitted(_)
    ));
    let second_artifact = snapshot_artifact_path(
        dir,
        &storage_names[second_leader],
        &plan2.capture().manifest_sha256,
    );
    assert!(
        second_artifact.is_file(),
        "second leader did not retain its node-local capture artifact"
    );
    let old_objects: Vec<(String, [u8; 32], Vec<u8>)> = counters
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(key, object)| (key.clone(), object.content_sha256, object.bytes.clone()))
        .collect();
    assert_eq!(old_objects.len(), 2);

    // Rejoin the first voter so all three voters are running for the
    // all-voter release proof; the selected attempt remains Started with
    // unknown ACK, so the current leader must abandon sequence 2, recapture
    // sequence 3 under fresh immutable object keys and complete release.
    let (rejoined_serving, rejoined_group) = start_existing_serving_node(
        dir,
        old_leader as u64,
        &storage_names[old_leader],
        peer_addrs[old_leader],
        user_addrs[old_leader],
        provider_addr,
        provider_leaf,
        &processes[old_leader],
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    servings[old_leader] = Some(rejoined_serving);
    groups[old_leader] = Some(rejoined_group);
    let release_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[release_leader]);
    let resumed = servings[release_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert!(
        resumed.released_at.index > 0,
        "abandon and recapture did not release root recovery"
    );
    assert!(
        resumed.floor_hydration.unwrap(),
        "release did not hydrate the proven floor"
    );
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        4,
        "old acknowledged attempt was re-PUT or recapture skipped slots"
    );
    assert_eq!(counters.admits.load(Ordering::Acquire), 4);
    assert_eq!(counters.verify_calls.load(Ordering::Acquire), 3);
    {
        let stored = counters.objects.lock().unwrap();
        assert_eq!(
            stored.len(),
            4,
            "abandoned objects were overwritten instead of retained under their old keys"
        );
        for (key, sha, bytes) in &old_objects {
            let preserved = stored
                .get(key)
                .expect("abandoned acknowledged/unknown object was lost");
            assert_eq!(preserved.content_sha256, *sha);
            assert_eq!(preserved.bytes, *bytes);
        }
        let new_keys = stored
            .keys()
            .filter(|key| !old_objects.iter().any(|(old, _, _)| old == *key))
            .count();
        assert_eq!(
            new_keys, 2,
            "recapture did not use two fresh immutable object keys"
        );
    }
    assert!(counters.authorized_read_calls.load(Ordering::Acquire) > 0);
    assert!(counters.reverse_reads.load(Ordering::Acquire) > 0);
    let released_at = resumed.released_at;
    wait_group_status(
        groups[release_leader].as_ref().unwrap(),
        admin_leaf,
        clock.clone(),
        |status| matches!(status, RootBackupRecoveryStatus::Released(id) if *id == released_at),
        "released state visible on root leader after abandon and recapture",
    )
    .await;

    // Failover and restart after release consume the released state
    // idempotently with no provider PUT/admission/verification.
    let put_after_release = counters.put_calls.load(Ordering::Acquire);
    let admits_after_release = counters.admits.load(Ordering::Acquire);
    let verifies_after_release = counters.verify_calls.load(Ordering::Acquire);
    groups[release_leader] = None;
    servings[release_leader]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let failover_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    assert_ne!(
        failover_leader, release_leader,
        "stopped released leader was not replaced"
    );
    provider.set_root_addr(user_addrs[failover_leader]);
    let (restarted_serving, restarted_group) = start_existing_serving_node(
        dir,
        release_leader as u64,
        &storage_names[release_leader],
        peer_addrs[release_leader],
        user_addrs[release_leader],
        provider_addr,
        provider_leaf,
        &processes[release_leader],
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    servings[release_leader] = Some(restarted_serving);
    groups[release_leader] = Some(restarted_group);
    let restarted_leader = wait_root_leader(&groups, admin_leaf, clock.clone()).await;
    provider.set_root_addr(user_addrs[restarted_leader]);
    let repeated = servings[restarted_leader]
        .as_ref()
        .unwrap()
        .run_root_recovery(recovery_deadline(clock.as_ref()))
        .await
        .unwrap();
    assert_eq!(repeated.released_at, released_at);
    repeated.floor_hydration.unwrap();
    assert_eq!(
        counters.put_calls.load(Ordering::Acquire),
        put_after_release,
        "released failover replayed provider PUT"
    );
    assert_eq!(
        counters.admits.load(Ordering::Acquire),
        admits_after_release,
        "released failover replayed admission"
    );
    assert_eq!(
        counters.verify_calls.load(Ordering::Acquire),
        verifies_after_release,
        "released failover replayed verification"
    );

    // Insufficient quorum still fails closed for status and recovery.
    let keep = restarted_leader;
    for node in 0..3usize {
        if node != keep {
            groups[node] = None;
            if let Some(serving) = servings[node].take() {
                serving.shutdown().await.unwrap();
            }
        }
    }
    let lone_group = groups[keep].clone().unwrap();
    let now = clock.now().unwrap();
    let denied_status = lone_group
        .root_backup_recovery_status(
            admin_leaf,
            clock.clone(),
            ReadDeadline::start(now, shift(now, 2)).unwrap(),
        )
        .await;
    assert!(
        denied_status.is_err(),
        "root backup status was served without an actual root quorum"
    );
    let lone_serving = servings[keep].as_ref().unwrap();
    let now = clock.now().unwrap();
    let denied_recovery = lone_serving
        .run_root_recovery(
            ReadDeadline::start_recovery(now, shift(now, 3), Duration::from_secs(3)).unwrap(),
        )
        .await;
    assert!(
        denied_recovery.is_err(),
        "root recovery proceeded without an actual root quorum"
    );
    drop(lone_group);
    groups[keep] = None;
    servings[keep].take().unwrap().shutdown().await.unwrap();

    let _ = provider_stop.send(());
    drop(provider);
    provider_task.await.unwrap();
}
