{
    let catalog_config_provider = CatalogConfigProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [12; 32],
        key_prefix: "private/catalog-config".into(),
    };
    iceberg::add_catalog(&mut source_rows, &catalog_config_provider, base_now);
    if scenario == Scenario::Principal513 {
        metadata::extend_signed_memberships(&mut source_rows);
    }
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
    // Only the independently signed bootstrap comparison and its storage
    // reservation grow. The live selected-read limit remains 512 in both runs.
    let (maximum_records, reference_records, reference_bytes) = match scenario {
        Scenario::RegistryLifecycle | Scenario::SourceBootstrapRejections => (64, 16, 65536),
        Scenario::Principal513 => (roster_records, roster_records, 128 * 1024),
    };
    let pages = source_rows.chunks(MAX_SOURCE_BOOTSTRAP_PAGE_ROWS);
    let catalog_baseline_max_bytes = if scenario == Scenario::SourceBootstrapRejections {
        // Allow an individual descriptor to grow one byte. The signed catalog
        // occupancy remains exactly the size of the valid original page.
        max_value += 1;
        current_catalog_bytes(&source_rows)
    } else {
        262144
    };
    let source_policy = SourceScopePolicy {
        maximum_records,
        maximum_bytes: 1024 * 1024,
        watch_events: 128,
        catalog_baseline_max_records: 64,
        catalog_baseline_max_bytes,
        frame_provider: FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [11; 32],
            key_prefix: "private/source-frame".into(),
            purpose_mask: 15,
        },
        catalog_config_provider,
        native_release_signer_sha256: Sha256::digest(source_pub).into(),
        frame_provider_signer_sha256: Sha256::digest(source_pub).into(),
        bootstrap_authority_signer_sha256: Sha256::digest(source_pub).into(),
        catalog_config_signer_sha256: Sha256::digest(catalog_pub).into(),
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
            reference_records,
            reference_bytes,
            pages: u32::try_from(pages.len()).unwrap(),
        },
    };
    let source_policy_sha = source_policy.commitment().unwrap();
    let (source_route, source_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::SecuritySourcePublication(wire_source_policy(
            &source_policy,
        )),
        "archive/source",
        [21; 32],
        b"provision-source",
        clock.now().unwrap(),
    )
    .await;
    let mut source_client = SourceClient::new(admin_channel.clone());
    // Independent catalog configuration qualification over the pending route.
    let catalog_body = catalog_acceptance_body(&source_policy);
    let catalog_sig = sign_ed25519(dir, "catalog-signer", &catalog_body);
    let qualification = InstallCatalogConfigQualification {
        scope_policy_sha256: source_policy_sha,
        administrator_certificate_sha256: admin_leaf,
        administrator_enrollment_revision: admin_rev,
        evidence: SignedOriginalReleaseRole {
            signer_key: catalog_pub,
            body: catalog_body.clone(),
            signature: catalog_sig,
        },
    };
    let cat_op = b"catalog-config-qualification".to_vec();
    let cat_deadline = shift(clock.now().unwrap(), 30);
    let cat_digest = catalog_intent_digest(
        &root_route,
        &source_pending.route,
        &cat_op,
        cat_deadline,
        &qualification,
        clock.now().unwrap(),
    );
    let cat_reply = source_client
        .install_catalog_config_qualification(wire::InstallCatalogConfigQualificationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            operation_id: cat_op,
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(cat_deadline)),
            intent_sha256: cat_digest.to_vec(),
            scope_policy_sha256: source_policy_sha.to_vec(),
            signer_public_key: catalog_pub.to_vec(),
            canonical_original_acceptance: catalog_body,
            detached_signature: catalog_sig.to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    match cat_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::CatalogQualification(q)) => {
                assert_eq!(q.policy_sha256, source_policy_sha.to_vec());
            }
            other => panic!("catalog qualification outcome differs: {other:?}"),
        },
        other => panic!("catalog qualification failed: {other:?}"),
    }
    // Sign every page in the committed roster order before sealing the cut.
    for (ordinal, rows) in pages.enumerate() {
        let mut page = SourceBootstrapImportPage {
            pending: source_pending.clone(),
            policy_sha256: source_policy_sha,
            verified_original_authority: source_policy.initial_authority.clone(),
            ordinal: u32::try_from(ordinal).unwrap(),
            rows: rows.to_vec(),
            signer_key: source_pub,
            signature: [0; 64],
        };
        let page_body = page.canonical_signed_body().unwrap();
        page.signature = sign_ed25519(dir, "source-signer", &page_body);
        let page_bytes = page.encode().unwrap();
        let page_deadline = shift(clock.now().unwrap(), 30);
        let page_intent = meta_protocol::source::bootstrap::command::SourceBootstrapIntent {
            administrator_certificate: admin_leaf,
            administrator_revision: admin_rev,
            absolute_deadline: page_deadline,
            target_route: source_pending.route.clone(),
            action: SourceBootstrapAction::ImportPage(page),
        };
        let page_digest = page_intent.digest().unwrap();
        let request = wire::SourceBootstrapMutationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(page_deadline)),
            intent_sha256: page_digest.to_vec(),
            action: Some(wire::source_bootstrap_mutation_request::Action::ImportPage(
                wire::SourceBootstrapImport {
                    signed_canonical_page: page_bytes,
                },
            )),
        };
        if scenario == Scenario::SourceBootstrapRejections {
            check_import_rejections(dir, &mut source_client, &page_intent, &request).await;
        }
        let page_reply = source_client
            .mutate_source_bootstrap(request)
            .await
            .unwrap()
            .into_inner();
        match page_reply.result {
            Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => {
                assert_eq!(r.operation_id, page_intent.operation_id().unwrap());
                assert_eq!(r.intent_sha256, page_digest);
                assert_eq!(r.original_deadline, Some(wire_time(page_deadline)));
                match r.outcome {
                    Some(wire::source_bootstrap_mutation_receipt::Outcome::Page(p)) => {
                        assert_eq!(p.progress_sha256.len(), 32);
                        assert_ne!(p.progress_sha256, [0; 32]);
                    }
                    other => panic!("source page outcome differs: {other:?}"),
                }
            }
            other => panic!("source page import failed: {other:?}"),
        }
    }
    let mut evidence = SourceBootstrapEvidence {
        pending: source_pending.clone(),
        observed_cut: source_pending.created,
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        signer_key: source_pub,
        signature: [0; 64],
    };
    let evidence_body = evidence.canonical_signed_body().unwrap();
    evidence.signature = sign_ed25519(dir, "source-signer", &evidence_body);
    let evidence_bytes = evidence.encode().unwrap();
    let complete_deadline = shift(clock.now().unwrap(), 30);
    let complete_intent = meta_protocol::source::bootstrap::command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: complete_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::VerifyComplete(evidence),
    };
    let complete_digest = complete_intent.digest().unwrap();
    let complete_reply = source_client
        .mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(complete_deadline)),
            intent_sha256: complete_digest.to_vec(),
            action: Some(
                wire::source_bootstrap_mutation_request::Action::VerifyComplete(
                    wire::SourceBootstrapComplete {
                        signed_canonical_evidence: evidence_bytes,
                    },
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    match complete_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Complete(_)) => {}
            other => panic!("source completion outcome differs: {other:?}"),
        },
        other => panic!("source completion failed: {other:?}"),
    }
    if scenario == Scenario::SourceBootstrapRejections {
        drop((admin, source_client, admin_channel));
        serving.shutdown().await.unwrap();
        provider_stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), provider_task)
            .await
            .unwrap()
            .unwrap();
        return;
    }
    let staging_routes = vec![source_pending.route.clone()];
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &source_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    let mut active_nonroot = vec![source_route.clone()];

    let (worker_route, worker_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::Worker(wire::RootWorkerScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(8),
            max_retired_identities: Some(8),
            max_bytes: Some(1024 * 1024),
            max_watch_events: Some(256),
        }),
        "archive/worker",
        [22; 32],
        b"provision-worker",
        clock.now().unwrap(),
    )
    .await;
    let mut staging_routes = active_nonroot.clone();
    staging_routes.push(worker_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &worker_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    active_nonroot.push(worker_route.clone());

    let (coord_route, coord_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::Coordinator(wire::RootCoordinatorScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(8),
            max_retired: Some(8),
            max_credentials: Some(16),
            max_bytes: Some(1024 * 1024),
        }),
        "archive/coordinator",
        [23; 32],
        b"provision-coordinator",
        clock.now().unwrap(),
    )
    .await;
    let mut staging_routes = active_nonroot.clone();
    staging_routes.push(coord_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &coord_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    active_nonroot.push(coord_route.clone());
    assert_eq!(active_nonroot.len(), 3);

    // Provision and qualify the execution-owner scope, including the signed
    // original journal provider role, before any Coordinator may own work.
    let execution_budget = meta_protocol::execution::owner::ExecutionOwnerBudget {
        max_anchors: 8,
        max_protections: 16,
        max_windows: 16,
        max_windows_per_execution: 4,
        max_bytes: 4 * 1024 * 1024,
        max_lease_millis: 60_000,
        anchors: 0,
        protections: 0,
        windows: 0,
        bytes: 0,
        max_journal_records: 16,
        max_journal_bytes: 512 * 1024,
        max_journal_event_bytes: 65536,
        journal_records: 0,
        journal_bytes: 0,
        journal_reserved_bytes: 0,
        max_task_windows: 4,
        max_task_window_slots: 16,
        max_task_window_credits: 64,
        task_windows: 0,
        task_window_slots: 0,
        task_window_credits: 0,
        released_task_records: 0,
            table_terms: 0,
    };
    let journal_policy = QueryJournalProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [41; 32],
        key_prefix: "fixture/query-journal".into(),
        signer_sha256: Sha256::digest(journal_pub).into(),
        maximum_event_bytes: 65536,
    };
    let execution_spec = RootScopeSpec {
        policy: RegistryProvisionPolicy::ExecutionOwner {
            budget: execution_budget,
            journal_provider: journal_policy.clone(),
        },
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 64,
            max_bytes: 4 * 1024 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [24; 32],
            key_prefix: "archive/execution".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60_000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let execution_policy_sha = execution_spec.commitment().unwrap();
    let (execution_route, execution_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::ExecutionOwner(
            wire::RootExecutionOwnerScopePolicy {
                max_anchors: Some(8),
                max_protections: Some(16),
                max_windows: Some(16),
                max_windows_per_execution: Some(4),
                max_bytes: Some(4 * 1024 * 1024),
                max_lease_millis: Some(60_000),
                max_journal_records: Some(16),
                max_journal_bytes: Some(512 * 1024),
                journal_provider: Some(wire::RootQueryJournalProviderPolicy {
                    provider: 1,
                    provider_scope_sha256: vec![41; 32],
                    exact_key_prefix: "fixture/query-journal".into(),
                    signer_sha256: Sha256::digest(journal_pub).to_vec(),
                    maximum_event_bytes: Some(65536),
                }),
                max_task_windows: Some(4),
                max_task_window_slots: Some(16),
                max_task_window_credits: Some(64),
            },
        ),
        "archive/execution",
        [24; 32],
        b"provision-execution",
        clock.now().unwrap(),
    )
    .await;
    let journal_commitment = hex(&journal_policy.commitment().unwrap());
    let role_body = {
        let source_commit = "e".repeat(40);
        let coordinator = "01".repeat(32);
        let worker = "02".repeat(32);
        let native = "03".repeat(32);
        let inventory = "04".repeat(32);
        let acceptance = "09".repeat(32);
        let cohort = format!("META_QUERY_JOURNAL_V17:{journal_commitment}");
        let mut body = Vec::new();
        for value in [
            "pangrova-independent-role-acceptance-v1",
            "META_QUERY_JOURNAL_PROVIDER",
            &source_commit,
            "fixture",
            "linux-x86_64",
            "49",
            "1",
            &coordinator,
            &worker,
            &native,
            &inventory,
            "fixture-role",
            &acceptance,
        ] {
            frame_u16(&mut body, value.as_bytes());
        }
        body.extend(1u32.to_be_bytes());
        frame_u16(&mut body, cohort.as_bytes());
        body
    };
    let journal_evidence = SignedOriginalReleaseRole {
        signer_key: journal_pub,
        signature: sign_ed25519(dir, "journal-signer", &role_body),
        body: role_body,
    };
    let qualify_deadline = shift(clock.now().unwrap(), 30);
    let qualify_intent = QueryJournalIntent::QualifyProvider {
        scope_policy_sha256: execution_policy_sha,
        created: execution_pending.created,
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        evidence: journal_evidence,
    };
    let qualify_digest =
        QueryJournalCommand::intent_digest(&qualify_intent, qualify_deadline).unwrap();
    let qualify_body = qualify_intent.encode_body().unwrap();
    let mut journal_admin = wire::query_journal_service_client::QueryJournalServiceClient::new(
        admin_channel.clone(),
    );
    let qualify_reply = journal_admin
        .mutate_query_journal(wire::QueryJournalMutationRequest {
            route: Some(wire_route(&execution_pending.route)),
            operation_id: qualify_intent.operation_id().unwrap(),
            absolute_deadline: Some(wire_time(qualify_deadline)),
            intent_sha256: qualify_digest.to_vec(),
            action: Some(
                wire::query_journal_mutation_request::Action::QualifyProvider(
                    wire::IntentEnvelope::from_body(1, qualify_body),
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    match qualify_reply.result {
        Some(wire::query_journal_mutation_response::Result::Receipt(receipt)) => {
            match receipt.outcome {
                Some(wire::query_journal_mutation_receipt::Outcome::Qualified(outcome)) => {
                    assert_eq!(outcome.scope_policy_sha256, execution_policy_sha.to_vec());
                }
                other => panic!("journal provider qualification outcome differs: {other:?}"),
            }
        }
        other => panic!("journal provider qualification failed: {other:?}"),
    }
    let mut staging_routes = active_nonroot.clone();
    staging_routes.push(execution_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &execution_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    active_nonroot.push(execution_route.clone());
    assert_eq!(active_nonroot.len(), 4);

    let actor_plans = [
        (
            worker_a1_leaf,
            2,
            "worker-a",
            w_a1.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-a1".as_slice(),
        ),
        (
            worker_a2_leaf,
            2,
            "worker-a",
            w_a2.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-a2".as_slice(),
        ),
        (
            worker_a3_leaf,
            2,
            "worker-a",
            w_a3.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-a3".as_slice(),
        ),
        (
            worker_foreign_leaf,
            2,
            "worker-a",
            "00000000-0000-0000-0000-000000000016",
            Some("00000000-0000-0000-0000-000000000099".to_string()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-foreign".as_slice(),
        ),
        (
            worker_b_leaf,
            2,
            "worker-b",
            w_b.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-b".as_slice(),
        ),
        (
            worker_c_leaf,
            2,
            "worker-c",
            w_c.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-c".as_slice(),
        ),
        (
            coord1_leaf,
            1,
            "coordinator-a",
            "inc-one",
            None,
            coord_scopes.clone(),
            b"enroll-coord-1".as_slice(),
        ),
        (
            coord2_leaf,
            1,
            "coordinator-a",
            "inc-two",
            None,
            coord_scopes.clone(),
            b"enroll-coord-2".as_slice(),
        ),
    ];
    include!("scene_03_worker_membership.rs");
}
