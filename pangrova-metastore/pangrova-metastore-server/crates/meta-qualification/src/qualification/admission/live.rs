use super::*;

pub(super) fn role_acceptance_body(role: &str, cohort: &str) -> Vec<u8> {
    let source_commit = "e".repeat(40);
    let hashes = [[1u8; 32], [2; 32], [3; 32], [4; 32]];
    let acceptance = [9u8; 32];
    let mut p = Vec::new();
    for value in [
        "pangrova-independent-role-acceptance-v1",
        role,
        source_commit.as_str(),
        "fixture",
        "linux-x86_64",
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

pub(super) fn source_policy_fixture(
    operator_pin: [u8; 32],
) -> (SourceScopePolicy, Vec<SourceBootstrapCell>) {
    let mut source_rows = vec![
        SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(1)),
        SourceBootstrapCell::Acl(AclCell::Tenant(TenantAuthority {
            tenant: "tenant-a".into(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
            query_limits: meta_protocol::source::acl::TenantQueryLimits {
                max_concurrent_queries: 32,
                max_queued_queries: 64,
                max_daily_query_count: 10_000,
                max_daily_scan_bytes: 1_099_511_627_776,
            },
        })),
        SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-a").unwrap(),
        )),
    ];
    source_rows.sort_by_key(|row| row.encode_selected(1, 1).unwrap().0);
    let mut source_roster = InitialSourceRoster::new();
    let (mut max_key, mut max_value) = (0usize, 0usize);
    for row in &source_rows {
        let (key, raw) = row.encode_selected(1, 1).unwrap();
        source_roster.observe(&key[9..], &raw).unwrap();
        max_key = max_key.max(key.len());
        max_value = max_value.max(raw.len());
    }
    let (roster_hash, roster_records, roster_bytes) = source_roster.finish();
    let policy = SourceScopePolicy {
        maximum_records: 64,
        maximum_bytes: 1024 * 1024,
        watch_events: 128,
        catalog_baseline_max_records: 64,
        catalog_baseline_max_bytes: 262144,
        frame_provider: FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [11; 32],
            key_prefix: "private/source-frame".into(),
            purpose_mask: 15,
        },
        catalog_config_provider: CatalogConfigProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [12; 32],
            key_prefix: "private/catalog-config".into(),
        },
        native_release_signer_sha256: operator_pin,
        frame_provider_signer_sha256: operator_pin,
        bootstrap_authority_signer_sha256: operator_pin,
        catalog_config_signer_sha256: operator_pin,
        initial_authority: InitialSourceAuthority {
            exact_manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [14; 32],
                object_key: "private/import/fixture/source.pb".into(),
                version_id: "fixture-v1".into(),
                size_bytes: 1,
                content_sha256: roster_hash,
            },
            semantic_roster_sha256: roster_hash,
            origin_authority_sha256: [15; 32],
            records: roster_records,
            bytes: roster_bytes,
            authorization_revision: 1,
            max_key_bytes: max_key as u64,
            max_value_bytes: max_value as u64,
            reference_records: 16,
            reference_bytes: 65536,
            pages: 1,
        },
    };
    (policy, source_rows)
}

pub(super) fn execution_owner_request(
    route: &MetaScopeRoute,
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
        _ => panic!("unsupported execution owner action in budget qualification"),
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

pub(super) async fn execution_mutate(
    client: &mut ExecutionClient,
    route: &MetaScopeRoute,
    intent: &ExecutionOwnerIntent,
) -> Result<wire::ExecutionOwnerMutationReceipt, i32> {
    let reply = client
        .mutate_execution_owner(execution_owner_request(route, intent))
        .await
        .expect("live ExecutionOwner RPC")
        .into_inner();
    match reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => Ok(receipt),
        Some(wire::execution_owner_mutation_response::Result::Rejected(rejected)) => {
            Err(rejected.reason)
        }
        Some(wire::execution_owner_mutation_response::Result::Unavailable(unavailable)) => {
            Err(100 + unavailable.reason)
        }
        Some(wire::execution_owner_mutation_response::Result::ScheduledQualityScan(_)) => {
            panic!("unexpected maintenance scan for execution owner budget mutation")
        }
        None => panic!("ExecutionOwner response missing"),
    }
}

pub(super) async fn execution_read_ownership(
    client: &mut ExecutionClient,
    route: &MetaScopeRoute,
    execution_id: &str,
    deadline: InstantValue,
) -> Result<Option<(wire::CurrentExecutionAnchor, i64)>, i32> {
    let reply = client
        .read_execution_ownership(wire::ReadExecutionOwnershipRequest {
            route: Some(wire_route(route)),
            execution_id: execution_id.into(),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("live ExecutionOwner read RPC")
        .into_inner();
    match reply.result {
        Some(wire::read_execution_ownership_response::Result::Observation(observation)) => {
            match observation.value {
                Some(wire::execution_ownership_observation::Value::Owner(owner)) => Ok(Some((
                    owner.anchor.expect("current execution anchor"),
                    owner.version.expect("current execution anchor version"),
                ))),
                Some(wire::execution_ownership_observation::Value::Missing(_)) => Ok(None),
                None => panic!("ExecutionOwner observation value missing"),
            }
        }
        Some(wire::read_execution_ownership_response::Result::Unavailable(unavailable)) => {
            Err(100 + unavailable.reason)
        }
        None => panic!("ExecutionOwner read response missing"),
    }
}

pub(super) async fn live_window_read_optional(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    identity: &TaskWindowIdentity,
    deadline: InstantValue,
) -> Result<Option<wire::TaskWindowObservation>, i32> {
    let reply = client
        .read_task_window(wire::ReadTaskWindowRequest {
            route: Some(wire_route(route)),
            execution_id: identity.execution_id.clone(),
            window_id: identity.window_id.clone(),
            window_attempt_number: Some(identity.attempt_number),
            absolute_deadline: Some(wire_time(deadline)),
        })
        .await
        .expect("live TaskWindow read RPC")
        .into_inner();
    match reply.result {
        Some(wire::read_task_window_response::Result::Observation(observation)) => {
            Ok(Some(observation))
        }
        Some(wire::read_task_window_response::Result::Absent(_)) => Ok(None),
        Some(wire::read_task_window_response::Result::Unavailable(unavailable)) => {
            Err(unavailable.reason)
        }
        None => panic!("TaskWindow read response missing"),
    }
}

pub(super) async fn live_window_mutate_status(
    client: &mut TaskWindowClient,
    route: &MetaScopeRoute,
    intent: &TaskWindowIntent,
) -> Result<wire::TaskWindowMutationResponse, Status> {
    // Deliberately malformed intents cannot produce a canonical digest; the
    // server still decodes and rejects them through the same wire boundary.
    let digest = intent
        .digest()
        .map(|value| value.to_vec())
        .unwrap_or_else(|_| vec![0; 32]);
    client
        .mutate_task_window(live_window_request_with_digest(route, intent, digest))
        .await
        .map(|response| response.into_inner())
}
