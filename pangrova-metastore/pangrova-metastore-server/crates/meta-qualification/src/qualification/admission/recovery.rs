use super::*;

pub(super) fn enroll_request(
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    cert: [u8; 32],
    role: i32,
    logical_id: &str,
    process_incarnation: &str,
    worker_domain: Option<String>,
    scopes: Vec<Vec<u8>>,
    operation_id: &[u8],
) -> wire::RootRecoveryMutationRequest {
    wire::RootRecoveryMutationRequest {
        route: Some(wire_route(route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_deadline(clock, 30)),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(
            wire::RootEnrollActor {
                certificate_sha256: cert.to_vec(),
                role,
                logical_id: logical_id.into(),
                process_incarnation: process_incarnation.into(),
                worker_admission_domain_id: worker_domain,
                qualified_worker_pool_id: None,
                allowed_scope_ids: scopes,
                registry_authority_epoch: Some(1),
            },
        )),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    }
}

pub(super) async fn enroll_actor(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    certificate: [u8; 32],
    role: i32,
    logical_id: &str,
    process_incarnation: &str,
    worker_domain: Option<String>,
    scopes: Vec<Vec<u8>>,
    operation_id: &[u8],
) {
    match mutate_root(
        admin,
        enroll_request(
            clock,
            route,
            admin_leaf,
            admin_rev,
            certificate,
            role,
            logical_id,
            process_incarnation,
            worker_domain,
            scopes,
            operation_id,
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, certificate.to_vec());
            assert_eq!(r.active, Some(true));
        }
        other => panic!("actor enrollment {logical_id} failed: {other:?}"),
    }
}

pub(super) async fn acquire_root_anchor(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
) -> wire::RootRecoveryActorFence {
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: Some(b"acquire-root-anchor".to_vec()),
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Acquire(
                wire::RootAcquireRecoveryAnchor {
                    lease_millis: Some(300_000),
                },
            )),
            original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
            original_admin_enrollment_revision: Some(admin_rev),
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Anchor(r) => {
            let anchor = r.anchor.unwrap();
            wire::RootRecoveryActorFence {
                execution_id: anchor.execution_id,
                owner_id: anchor.owner_id,
                owner_incarnation: anchor.owner_incarnation,
                fencing_token: anchor.fencing_token,
            }
        }
        other => panic!("root recovery anchor acquire failed: {other:?}"),
    }
}

pub(super) async fn issue_root_grant(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    role_sha: [u8; 32],
    node_id: u64,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Grant(
                wire::RootSnapshotGrantChange {
                    target: Some(wire::RootSnapshotTarget {
                        cluster_incarnation: CLUSTER.to_vec(),
                        group_id: ROOT_GROUP.to_vec(),
                        node_id: Some(node_id),
                        storage_generation: Some(1),
                    }),
                    anchor: Some(anchor.clone()),
                    expected_role_sha256: role_sha.to_vec(),
                    expected_grant_sha256: None,
                    action: Some(wire::root_snapshot_grant_change::Action::Issue(
                        wire::RootSnapshotGrantIssue {
                            maximum_target: Some(wire_log(PersistedLogId {
                                term: 1_000_000,
                                node_id: 0,
                                index: 1_000_000,
                            })),
                            expires_at: Some(wire_time(expires_at)),
                        },
                    )),
                    target_route: Some(wire_route(route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            r.record_sha256.try_into().unwrap()
        }
        other => panic!("root grant issue for node {node_id} failed: {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn issue_recovery_role(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    root_route: &MetaScopeRoute,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    attempt: &wire::RootScopeRecoveryAttempt,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Role(
                wire::RootSnapshotRoleChange {
                    expected_role_sha256: None,
                    action: Some(wire::root_snapshot_role_change::Action::IssueRecovery(
                        wire::RootSnapshotRecoveryRoleIssue {
                            attempt: Some(attempt.clone()),
                            anchor: Some(anchor.clone()),
                            expires_at: Some(wire_time(expires_at)),
                        },
                    )),
                    target_route: Some(wire_route(route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            r.record_sha256.try_into().unwrap()
        }
        other => panic!("scope recovery role issue failed: {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn issue_recovery_grant(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    root_route: &MetaScopeRoute,
    route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    role_sha: [u8; 32],
    node_id: u64,
    attempt: &wire::RootScopeRecoveryAttempt,
    expires_at: InstantValue,
) -> [u8; 32] {
    match mutate_root(
        admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_deadline(clock, 30)),
            action: Some(wire::root_recovery_mutation_request::Action::Grant(
                wire::RootSnapshotGrantChange {
                    target: Some(wire::RootSnapshotTarget {
                        cluster_incarnation: CLUSTER.to_vec(),
                        group_id: ROOT_GROUP.to_vec(),
                        node_id: Some(node_id),
                        storage_generation: Some(1),
                    }),
                    anchor: Some(anchor.clone()),
                    expected_role_sha256: role_sha.to_vec(),
                    expected_grant_sha256: None,
                    action: Some(wire::root_snapshot_grant_change::Action::IssueRecovery(
                        wire::RootSnapshotRecoveryGrantIssue {
                            attempt: Some(attempt.clone()),
                            maximum_target: Some(wire_log(PersistedLogId {
                                term: 1_000_000,
                                node_id: 0,
                                index: 1_000_000,
                            })),
                            expires_at: Some(wire_time(expires_at)),
                        },
                    )),
                    target_route: Some(wire_route(route)),
                },
            )),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            r.record_sha256.try_into().unwrap()
        }
        other => panic!("scope recovery grant for node {node_id} failed: {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn stage_scope_recovery(
    admin: &mut RecoveryControl,
    clock: &AdvancingClock,
    root_route: &MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    routes: &[MetaScopeRoute],
    pending: &ScopeRecoveryPending,
    expiry: InstantValue,
    voters: u64,
) {
    let attempt = wire::RootScopeRecoveryAttempt {
        pending_scope_id: pending.route.scope_id.clone(),
        created: Some(wire_log(pending.created)),
    };
    let mut role_shas = Vec::new();
    for route in routes {
        let sha =
            issue_recovery_role(admin, clock, root_route, route, anchor, &attempt, expiry).await;
        role_shas.push((route.clone(), sha));
    }
    for (route, sha) in role_shas {
        for node in 0..voters {
            let _ = issue_recovery_grant(
                admin, clock, root_route, &route, anchor, sha, node, &attempt, expiry,
            )
            .await;
        }
    }
}

pub(super) async fn provision_scope_request(
    admin: &mut RecoveryControl,
    root_route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    clock: &AdvancingClock,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
) -> Result<wire::RootScopeProvisionReceipt, i32> {
    let now = clock.now().unwrap();
    let request = wire::RootRecoveryMutationRequest {
        route: Some(wire_route(root_route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_time(shift(now, 30))),
        action: Some(
            wire::root_recovery_mutation_request::Action::ProvisionScope(
                wire::ProvisionRootScope {
                    receipt: Some(wire::RootScopeReceiptPolicy {
                        max_roster_anchors: Some(8),
                        max_receipt_payload: Some(32768),
                        max_count: Some(64),
                        max_bytes: Some(4 * 1024 * 1024),
                    }),
                    archive: Some(wire::RootScopeArchivePolicy {
                        provider: 1,
                        provider_scope_sha256: archive_scope.to_vec(),
                        exact_key_prefix: archive_prefix.into(),
                        min_hot_replay_millis: Some(1000),
                        min_archive_protection_millis: Some(60_000),
                        max_object_bytes: Some(8 * 1024 * 1024),
                        max_leaf_bytes: Some(8192),
                    }),
                    policy: Some(policy),
                },
            ),
        ),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };
    let result = admin
        .mutate_root_recovery(request)
        .await
        .unwrap()
        .into_inner()
        .result
        .expect("provision result");
    match result {
        wire::root_recovery_mutation_response::Result::Scope(receipt) => {
            assert_eq!(receipt.operation_id, operation_id.to_vec());
            Ok(receipt)
        }
        wire::root_recovery_mutation_response::Result::Unavailable(u) => Err(u.reason),
        other => panic!("scope provisioning failed: {other:?}"),
    }
}

pub(super) async fn provision_scope(
    admin: &mut RecoveryControl,
    root_route: &MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    clock: &AdvancingClock,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
) -> Result<(MetaScopeRoute, ScopeRecoveryPending), i32> {
    let receipt = provision_scope_request(
        admin,
        root_route,
        admin_leaf,
        admin_rev,
        clock,
        policy,
        archive_prefix,
        archive_scope,
        operation_id,
    )
    .await?;
    let route = from_wire_route(receipt.provisioned_route.as_ref().expect("route"));
    let status = admin
        .read_root_scope_status(wire::ReadRootScopeStatusRequest {
            root_route: Some(wire_route(root_route)),
            scope_id: route.scope_id.clone(),
            absolute_deadline: Some(wire_time(shift(clock.now().unwrap(), 30))),
        })
        .await
        .unwrap()
        .into_inner();
    let status = match status.result {
        Some(wire::read_root_scope_status_response::Result::Status(s)) => s,
        other => panic!("root scope status failed: {other:?}"),
    };
    match status.state {
        Some(wire::root_scope_status::State::Pending(pending)) => {
            let pending_route = from_wire_route(pending.route.as_ref().expect("pending route"));
            assert_eq!(pending_route, route);
            let created = from_wire_log(pending.created.as_ref().expect("created"));
            let membership = from_wire_log(pending.membership.as_ref().expect("membership"));
            let descriptor: [u8; 32] = pending
                .group_descriptor_sha256
                .clone()
                .try_into()
                .expect("descriptor sha");
            Ok((
                route.clone(),
                ScopeRecoveryPending {
                    route,
                    created,
                    membership,
                    group_descriptor_sha256: descriptor,
                },
            ))
        }
        other => panic!("scope is not pending: {other:?}"),
    }
}

pub(super) fn transient_root_read_failure(error: &std::io::Error) -> bool {
    let message = error.to_string();
    message == "NoQuorum" || message == "Unavailable" || message == "DeadlineExceeded"
}

// A recovery dispatch is resumable by design: the durable attempt remains the
// sole selected state, and a retry reuses its already-acknowledged/verified
// slots. Under contention a saturated local ReadIndex barrier can time out
// with NoQuorum/Unavailable before any authority changes; retry the same
// production dispatch with a fresh bounded operation deadline instead of
// masking the failure or fabricating a new attempt. Any non-transient error
// fails immediately.
pub(super) async fn recover_on_current_leader(
    groups: &[Option<Arc<meta_raft::node::RunningGroup>>],
    servings: &[Option<runtime::RunningUserHost>],
    user_addrs: &[SocketAddr],
    provider: &ProviderStub,
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    label: &str,
) -> usize {
    for attempt in 0..3 {
        let leader = wait_root_leader(groups, admin_leaf, clock.clone()).await;
        provider.set_root_addr(user_addrs[leader]);
        let now = clock.now().unwrap();
        let deadline =
            ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
        let recovery_outcome = servings[leader]
            .as_ref()
            .unwrap()
            .run_root_recovery(deadline)
            .await;
        match recovery_outcome {
            Ok(result) => {
                assert!(
                    result.released_at.index > 0,
                    "root recovery {label} did not release"
                );
                assert!(
                    result.floor_hydration.unwrap(),
                    "root recovery {label} lacked floor hydration"
                );
                return leader;
            }
            Err(error) if attempt < 2 && transient_root_read_failure(&error) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(error) => panic!("root recovery {label} failed: {error}"),
        }
    }
    unreachable!("bounded recovery resume loop returned");
}
