use super::*;

pub(super) async fn recover_once(
    serving: &runtime::RunningUserHost,
    clock: Arc<dyn TrustedReadClock>,
) {
    let now = clock.now().unwrap();
    let deadline =
        ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
    let result = serving.run_root_recovery(deadline).await.unwrap();
    assert!(result.released_at.index > 0);
    result.floor_hydration.unwrap();
}

pub(super) fn catalog_acceptance_body(policy: &SourceScopePolicy) -> Vec<u8> {
    let cohort = format!(
        "META_CATALOG_CONFIG_V17:{}",
        hex(&policy.catalog_config_provider.commitment().unwrap())
    );
    let source_commit = "e".repeat(40);
    let hashes = [[1u8; 32], [2; 32], [3; 32], [4; 32]];
    let acceptance = [9u8; 32];
    let mut p = Vec::new();
    for value in [
        "pangrova-independent-role-acceptance-v1",
        "META_CATALOG_CONFIG_PROVIDER",
        source_commit.as_str(),
        "fixture",
        "osx-aarch_64",
        "49",
        "1",
    ] {
        frame_u16(&mut p, value.as_bytes());
    }
    for h in hashes {
        frame_u16(&mut p, hex(&h).as_bytes());
    }
    frame_u16(&mut p, b"fixture-role");
    frame_u16(&mut p, hex(&acceptance).as_bytes());
    p.extend(1u32.to_be_bytes());
    frame_u16(&mut p, cohort.as_bytes());
    p
}

pub(super) async fn provision_scope(
    admin: &mut RecoveryControl,
    root_route: &meta_protocol::command::MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
    now: InstantValue,
) -> (meta_protocol::command::MetaScopeRoute, ScopeRecoveryPending) {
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
    let route = match result {
        wire::root_recovery_mutation_response::Result::Scope(receipt) => {
            assert_eq!(receipt.operation_id, operation_id.to_vec());
            from_wire_route(receipt.provisioned_route.as_ref().expect("route"))
        }
        other => panic!("scope provisioning failed: {other:?}"),
    };
    let status = admin
        .read_root_scope_status(wire::ReadRootScopeStatusRequest {
            root_route: Some(wire_route(root_route)),
            scope_id: route.scope_id.clone(),
            absolute_deadline: Some(wire_time(shift(now, 30))),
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
            (
                route.clone(),
                ScopeRecoveryPending {
                    route,
                    created,
                    membership,
                    group_descriptor_sha256: descriptor,
                },
            )
        }
        other => panic!("scope is not pending: {other:?}"),
    }
}

pub(super) async fn stage_scope_recovery(
    admin: &mut RecoveryControl,
    root_route: &meta_protocol::command::MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    routes: &[meta_protocol::command::MetaScopeRoute],
    pending: &ScopeRecoveryPending,
    expiry: InstantValue,
    max_target: PersistedLogId,
    now: InstantValue,
) {
    let attempt = wire::RootScopeRecoveryAttempt {
        pending_scope_id: pending.route.scope_id.clone(),
        created: Some(wire_log(pending.created)),
    };
    let mut role_shas = Vec::new();
    for route in routes {
        let change = wire::RootSnapshotRoleChange {
            expected_role_sha256: None,
            action: Some(wire::root_snapshot_role_change::Action::IssueRecovery(
                wire::RootSnapshotRecoveryRoleIssue {
                    attempt: Some(attempt.clone()),
                    anchor: Some(anchor.clone()),
                    expires_at: Some(wire_time(expiry)),
                },
            )),
            target_route: Some(wire_route(route)),
        };
        let request = wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_time(shift(now, 30))),
            action: Some(wire::root_recovery_mutation_request::Action::Role(change)),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        };
        let result = admin
            .mutate_root_recovery(request)
            .await
            .unwrap()
            .into_inner()
            .result
            .expect("role issue result");
        let sha = match result {
            wire::root_recovery_mutation_response::Result::Snapshot(r) => {
                assert_eq!(r.record_sha256.len(), 32);
                r.record_sha256
            }
            other => panic!("scope recovery role {route:?} failed: {other:?}"),
        };
        role_shas.push((route.clone(), sha));
    }
    for (route, sha) in role_shas {
        let change = wire::RootSnapshotGrantChange {
            target: Some(wire::RootSnapshotTarget {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: GROUP.to_vec(),
                node_id: Some(0),
                storage_generation: Some(1),
            }),
            anchor: Some(anchor.clone()),
            expected_role_sha256: sha,
            expected_grant_sha256: None,
            action: Some(wire::root_snapshot_grant_change::Action::IssueRecovery(
                wire::RootSnapshotRecoveryGrantIssue {
                    attempt: Some(attempt.clone()),
                    maximum_target: Some(wire_log(max_target)),
                    expires_at: Some(wire_time(expiry)),
                },
            )),
            target_route: Some(wire_route(&route)),
        };
        let request = wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_time(shift(now, 30))),
            action: Some(wire::root_recovery_mutation_request::Action::Grant(change)),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        };
        let result = admin
            .mutate_root_recovery(request)
            .await
            .unwrap()
            .into_inner()
            .result
            .expect("grant issue result");
        match result {
            wire::root_recovery_mutation_response::Result::Snapshot(r) => {
                assert_eq!(r.record_sha256.len(), 32)
            }
            other => panic!("scope recovery grant {route:?} failed: {other:?}"),
        }
    }
    let _ = pending;
}

pub(super) fn coord_drain(
    expected: CoordinatorFence,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::BeginDrain {
            expected: expected.clone(),
        },
        wire::coordinator_membership_mutation_request::Action::BeginDrain(
            wire::CoordinatorBeginDrain {
                expected: Some(wire_fence(&expected)),
            },
        ),
    )
}

pub(super) fn coord_retire(
    expected: CoordinatorFence,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::Retire {
            expected: expected.clone(),
        },
        wire::coordinator_membership_mutation_request::Action::Retire(wire::CoordinatorRetire {
            expected: Some(wire_fence(&expected)),
        }),
    )
}

pub(super) fn live_execution_owner_request(
    route: &meta_protocol::command::MetaScopeRoute,
    intent: &ExecutionOwnerIntent,
) -> wire::ExecutionOwnerMutationRequest {
    use wire::execution_owner_mutation_request::Action as A;
    let action = match &intent.action {
        ExecutionAction::AcquireFresh { lease_millis } => {
            A::AcquireFresh(wire::ExecutionAcquireFresh {
                tenant_permit: None,
                lease_millis: Some(*lease_millis),
            })
        }
        ExecutionAction::YieldOwned => A::YieldOwned(wire::ExecutionYieldOwned {}),
        ExecutionAction::ReplaceExpired { old, lease_millis } => {
            A::ReplaceExpired(wire::ExecutionReplaceExpired {
                expected: Some(wire::ExecutionExpectedOwner {
                    owner_id: old.owner_id.clone(),
                    owner_incarnation: old.owner_incarnation.clone(),
                    fencing_token: Some(old.token),
                    version: Some(old.version),
                }),
                lease_millis: Some(*lease_millis),
            })
        }
        _ => panic!("live unsupported execution owner action"),
    };
    wire::ExecutionOwnerMutationRequest {
        route: Some(wire_route(route)),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.execution_id.clone(),
        owner: Some(wire_fence(&intent.owner)),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256: intent.digest().unwrap().to_vec(),
        action: Some(action),
    }
}
