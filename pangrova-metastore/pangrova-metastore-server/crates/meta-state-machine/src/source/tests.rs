mod leadership;
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::{
        CoordinatorEnrollment, CoordinatorIdentity, CoordinatorPolicy, CoordinatorRegistration,
        VerifiedInvalidationBaseline,
    },
    root::directory::{CoverageRange, ReplicaNode},
    state::GroupPlacementIdentity,
    storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity};
fn t(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
pub(super) fn execution_anchor(expires_at: InstantValue) -> AnchorState {
    AnchorState {
        shuffle_sealed: false,
        publication_revision: None,
        anchor: meta_protocol::command::AnchorReceipt {
            execution_id: "query".into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 3,
            acquired_at: t(1),
            expires_at,
        },
        version: 4,
        recovery_drain_state: 0,
        retired: false,
        query_tenant: None,
        coordinator_work: None,
        quality_parent: None,
    }
}

pub(super) fn publication(
    name: &str,
    id: u8,
) -> meta_protocol::source::materialization::MaterializationHead {
    use meta_protocol::{
        managed::iceberg::ManagedTableTarget,
        source::{
            acl::TableIdentity,
            materialization::{MaterializationHead, PublicationId},
        },
    };
    let version = semantic_version();
    MaterializationHead {
        id: PublicationId {
            name: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "sales".into(),
                table: name.into(),
            },
            catalog_incarnation: "lake-1".into(),
            generation_id: [id; 16],
        },
        definition_revision: 1,
        published_at: version.created_at,
        suspended: false,
        publication: version.definition,
        sources: vec![ManagedTableTarget {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "lake-1".into(),
            schema: "sales".into(),
            table: "orders".into(),
            table_uuid: [55; 16],
        }],
    }
}

pub(super) fn semantic_version() -> meta_protocol::source::semantic::SemanticVersion {
    use meta_protocol::{
        object::{transfer::OriginalTransferCuts, ImmutableObjectRef, ObjectProvider},
        source::{
            acl::TableIdentity,
            semantic::{SemanticValidation, SemanticVersion, SemanticViewId},
            session::SqlOwner,
        },
    };
    let log = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let body = br#"{"logicalTables":[{"source":"lake.sales.orders"}]}"#;
    let digest = meta_common::digest::sha256(body);
    SemanticVersion {
        id: SemanticViewId {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "sales".into(),
            view: "revenue".into(),
        },
        version: 7,
        owner: SqlOwner {
            tenant: "tenant".into(),
            principal: "alice".into(),
        },
        created_at: t(6),
        definition: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: "definitions/revenue".into(),
            version_id: "v1".into(),
            size_bytes: body.len() as i64,
            content_sha256: digest,
        },
        definition_sha256: digest,
        sources: vec![TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "sales".into(),
            table: "orders".into(),
        }],
        validation: SemanticValidation::Validated,
        reserved_at: log(2),
        transfer: OriginalTransferCuts::reserved()
            .started(log(3))
            .unwrap()
            .acknowledged(log(4))
            .unwrap()
            .verified(log(5))
            .unwrap(),
    }
}

pub(super) fn source_test_db(name: &str) -> (std::path::PathBuf, GroupDb, BatchLimits) {
    let root = std::env::temp_dir().join(format!("meta-source-{name}-{}", std::process::id()));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(128, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(
            format!("test-source-{name}").as_bytes(),
            b"test-format",
            128,
        )
        .unwrap(),
        limits,
    )
    .unwrap();
    (root, db, limits)
}

#[test]
fn tenant_query_limit_compares_the_exact_committed_active_tenant() {
    let (root, db, limits) = source_test_db("tenant-limit");
    let applied = PersistedLogId {
        term: 2,
        node_id: 1,
        index: 8,
    };
    let key = AclIdentity::Tenant("tenant-a".into()).key(2).unwrap();
    let policy = |max_concurrent_queries| meta_protocol::source::acl::TenantQueryLimits {
        max_concurrent_queries,
        max_queued_queries: 64,
        max_daily_query_count: 10_000,
        max_daily_scan_bytes: 1_099_511_627_776,
    };
    let row = |tenant: &str, active, query_limits, revision| {
        AclCell::Tenant(TenantAuthority {
            tenant: tenant.into(),
            active,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
            query_limits,
        })
        .encode(revision)
        .unwrap()
    };
    let write = |value: &[u8]| {
        let mut update = AtomicBatch::new(limits);
        update.put(Family::State, &key, value).unwrap();
        assert_eq!(db.commit(update).unwrap(), CommitOutcome::Applied);
    };
    let read_limit = |view: &ReadView<'_>, batch: &mut AtomicBatch| {
        read::tenant_query_limits(view, 2, applied, "tenant-a", batch)
    };
    // The read and the guarded mutation must lose together if absence,
    // activity or the signed maximum changes after the selected read.
    let mut no_scan = policy(32);
    no_scan.max_daily_scan_bytes = 0;
    for (expected, replacement) in [
        (None, row("tenant-a", true, policy(32), 4)),
        (Some(policy(32)), row("tenant-a", true, no_scan, 5)),
        (Some(no_scan), row("tenant-a", true, policy(0), 6)),
        (Some(policy(0)), row("tenant-a", false, policy(12), 7)),
        (None, row("tenant-a", true, policy(12), 8)),
    ] {
        let pinned = db.read_view().unwrap();
        let mut guarded = AtomicBatch::new(limits);
        assert_eq!(read_limit(&pinned, &mut guarded).unwrap(), expected);
        guarded.delete(Family::State, &key).unwrap();
        write(&replacement);
        assert_eq!(db.commit(guarded).unwrap(), CommitOutcome::CompareFailed);
        assert_eq!(
            read_limit(&pinned, &mut AtomicBatch::new(limits)).unwrap(),
            expected
        );
    }
    let current = || read_limit(&db.read_view().unwrap(), &mut AtomicBatch::new(limits));
    assert_eq!(current().unwrap(), Some(policy(12)));
    for invalid in [
        row("tenant-b", false, policy(0), 8),
        row("tenant-a", true, policy(32), 9),
        AclCell::AuthorizationRevision(1).encode(8).unwrap(),
    ] {
        write(&invalid);
        assert!(current().is_err());
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn actual_source_global_execution_anchor_requires_exact_owner_index_never_target_scope() {
    let (root, db, limits) = source_test_db("global-anchor");
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 10,
    };
    let membership = PersistedStoredMembership {
        log_id: None,
        membership: PersistedMembership {
            configs: vec![vec![1]],
            nodes: vec![(1, "node:1".into())],
        },
    };
    let anchor = execution_anchor(t(100));
    let check = |id, owner, inc, fence| {
        let view = db.read_view().unwrap();
        let mut selected = Selected {
            view: &view,
            generation: 1,
            previous: 9,
            raw: BTreeMap::new(),
            bytes: 0,
            max_records: 64,
            max_bytes: 1024 * 1024,
            exhausted: false,
            membership: membership.clone(),
            applied,
        };
        selected.original_execution_anchor(id, owner, inc, fence)
    };
    let mut wrong = state::generation_prefix(1).unwrap();
    wrong.extend([2, 1]);
    wrong.extend((SECURITY_SOURCE_PUBLICATION_SCOPE.len() as u16).to_be_bytes());
    wrong.extend(SECURITY_SOURCE_PUBLICATION_SCOPE);
    wrong.extend(5u16.to_be_bytes());
    wrong.extend(b"query");
    let key = state::authoritative_anchor_key(1, "query").unwrap();
    let index = state::authoritative_owner_index_key(1, "owner", "inc", "query").unwrap();
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &wrong, &anchor.encode(5).unwrap())
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check("query", "owner", "inc", 3).unwrap().is_none());
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &key, &anchor.encode(5).unwrap())
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check("query", "owner", "inc", 3).unwrap().is_none());
    // Even a byte-exact index in the wrong family must not grant authority.
    let mut b = AtomicBatch::new(limits);
    b.put(
        Family::State,
        &index,
        &state::OwnerIndex {
            token: 3,
            version: 4,
        }
        .encode(5)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check("query", "owner", "inc", 3).unwrap().is_none());
    let mut b = AtomicBatch::new(limits);
    b.delete(Family::State, &index).unwrap();
    b.put(
        Family::Auxiliary,
        &index,
        &state::OwnerIndex {
            token: 2,
            version: 4,
        }
        .encode(5)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check("query", "owner", "inc", 3).is_err());
    let mut b = AtomicBatch::new(limits);
    b.put(
        Family::Auxiliary,
        &index,
        &state::OwnerIndex {
            token: 3,
            version: 4,
        }
        .encode(6)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check("query", "owner", "inc", 3).is_err());
    let mut b = AtomicBatch::new(limits);
    b.put(
        Family::Auxiliary,
        &index,
        &state::OwnerIndex {
            token: 3,
            version: 4,
        }
        .encode(5)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert_eq!(
        check("query", "owner", "inc", 3).unwrap(),
        Some(anchor.clone())
    );
    let mut child = anchor.clone();
    child.quality_parent = Some(("parent".into(), 2));
    child.query_tenant = Some("tenant".into());
    let mut recovery = anchor.clone();
    recovery.recovery_drain_state = 1;
    for excluded in [child, recovery] {
        let mut b = AtomicBatch::new(limits);
        b.put(Family::State, &key, &excluded.encode(5).unwrap())
            .unwrap();
        assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        assert!(check("query", "owner", "inc", 3).unwrap().is_none());
    }
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &key, &anchor.encode(5).unwrap())
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check("query", "owner", "inc", 2).unwrap().is_none());
    assert!(check("query", "other", "inc", 3).unwrap().is_none());
    assert!(check(
        meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID,
        "owner",
        "inc",
        3
    )
    .unwrap()
    .is_none());
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn actual_selected_coordinator_auxiliary_current_registry_clock_and_membership() {
    let root = std::env::temp_dir().join(format!(
        "meta-source-authority-current-{}",
        std::process::id()
    ));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(128, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(b"test-source-auth", b"test-format", 128).unwrap(),
        limits,
    )
    .unwrap();
    let id = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 1,
    };
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 10,
    };
    let scope = |name: &[u8]| ScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        stable_scope_id: name.to_vec(),
        parent_id: None,
        coverage: CoverageRange::SingletonSystem,
        home_group_id: b"group".to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 9,
        state: RouteState::Active,
        transfer_id: None,
    };
    let root_scope = scope(ROOT_DIRECTORY_SCOPE);
    let registry_scope = scope(COORDINATOR_REGISTRY_SCOPE);
    let target_scope = scope(SECURITY_SOURCE_PUBLICATION_SCOPE);
    let execution_scope = scope(directory::EXECUTION_OWNER_SCOPE);
    let execution = execution_scope.binding().unwrap();
    let registry = registry_scope.binding().unwrap();
    let target = target_scope.binding().unwrap();
    let group = GroupDescriptor {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        replica_nodes: vec![ReplicaNode {
            placement: GroupPlacementIdentity {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"group".to_vec(),
                node_id: 1,
                storage_generation: 1,
            },
            voter: true,
            failure_domain: "zone".into(),
            peer_endpoint: "node:1".into(),
            peer_certificate_sha256: [9; 32],
            process_incarnation: b"peer-1".to_vec(),
        }],
        voter_configs: vec![vec![1]],
        membership_log_id: id,
        minimum_distinct_voter_domains: 1,
        capability_set: meta_protocol::managed::format::MANAGED_SOURCE_FEATURES,
    };
    let membership = PersistedStoredMembership {
        log_id: Some(id),
        membership: PersistedMembership {
            configs: vec![vec![1]],
            nodes: vec![(1, "node:1".into())],
        },
    };
    let cert = [3; 32];
    let actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: cert,
        role: RootActorRole::Coordinator,
        logical_id: "owner".into(),
        process_incarnation: "inc".into(),
        worker_admission_domain_id: None,
        root_authority_epoch: 9,
        registry_authority_epoch: 9,
        active: true,
        allowed_scopes: vec![
            registry.scope_id.clone(),
            execution.scope_id.clone(),
            target.scope_id.clone(),
        ],
    };
    let process = RootActorProcess::for_actor(&actor).unwrap();
    let registered = coordinator::register(
        &registry,
        None,
        None,
        CoordinatorRegistration {
            identity: CoordinatorIdentity {
                coordinator_id: "owner".into(),
                incarnation: "inc".into(),
            },
            host: "host".into(),
            http_port: 8080,
            capabilities: None,
        },
        false,
        t(1),
        30000,
        CoordinatorPolicy {
            max_lease_ms: 60000,
        },
        1,
    )
    .unwrap()
    .member;
    let baseline = VerifiedInvalidationBaseline {
        fence: registered.fence.clone(),
        registration_sha256: registered.registration.digest().unwrap(),
        registration_revision: registered.registration_revision,
        position: coordinator::CoordinatorInvalidationMark::Position(
            meta_protocol::watch::WatchPosition {
                sequence: 2,
                log: PersistedLogId { index: 2, ..id },
            },
        ),
        baseline_applied_revision: 3,
    };
    let member = coordinator::mark_ready(&registered, &registered.fence, t(2), &baseline).unwrap();
    let cell = CoordinatorMembershipCell {
        member: member.clone(),
        enrollment: CoordinatorEnrollment {
            cluster_incarnation: b"cluster".to_vec(),
            authority_epoch: 9,
            enrollment_revision: 5,
            certificate_sha256: cert,
        },
    };
    let credential = CoordinatorCredentialIndex {
        certificate_sha256: cert,
        fence: member.fence,
        retired: false,
    };
    let credential_key = coordinator::credential_key(1, cert).unwrap();
    let clock_key = state::clock_key(1, COORDINATOR_REGISTRY_SCOPE).unwrap();
    let mut b = AtomicBatch::new(limits);
    for scope in [root_scope, registry_scope, target_scope, execution_scope] {
        b.put(
            Family::State,
            &directory::scope_key(1, &scope.stable_scope_id).unwrap(),
            &scope.encode().unwrap(),
        )
        .unwrap();
        b.put(
            Family::State,
            &state::route_key(1, &scope.stable_scope_id).unwrap(),
            &state::encode_route(&scope.binding().unwrap(), 1, 5).unwrap(),
        )
        .unwrap();
        if scope.stable_scope_id != ROOT_DIRECTORY_SCOPE {
            use meta_protocol::scope::recovery::release::{self, ScopeRecoveryQualified};
            let q = ScopeRecoveryQualified {
                route: scope.binding().unwrap(),
                created: id,
                activated: PersistedLogId { index: 4, ..id },
                floor_applied: PersistedLogId { index: 3, ..id },
                membership: id,
                stable_route_sha256: ScopeRecoveryQualified::stable_route_sha256(&scope).unwrap(),
                proof_sha256: [4; 32],
                retained_through: t(100),
                authorization_valid_through: t(90),
            };
            b.put(
                Family::State,
                &release::scope_recovery_qualified_key(1, &scope.stable_scope_id).unwrap(),
                &q.encode().unwrap(),
            )
            .unwrap();
        }
    }
    b.put(
        Family::State,
        &directory::group_key(1, b"group").unwrap(),
        &group.encode(5).unwrap(),
    )
    .unwrap();
    b.put(
        Family::State,
        &directory::actor_enrollment_key(1, cert).unwrap(),
        &actor.encode(5).unwrap(),
    )
    .unwrap();
    b.put(
        Family::State,
        &process.key(1).unwrap(),
        &process.encode(5).unwrap(),
    )
    .unwrap();
    b.put(
        Family::State,
        &coordinator::member_key(1, "owner").unwrap(),
        &cell.encode(5).unwrap(),
    )
    .unwrap();
    b.put(
        Family::State,
        &credential_key,
        &credential.encode(5).unwrap(),
    )
    .unwrap(); // deliberate wrong family
    b.put(
        Family::State,
        &clock_key,
        &state::encode_clock(t(2), 5).unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    let check = |now, selected_membership: PersistedStoredMembership| {
        let view = db.read_view().unwrap();
        let mut selected = Selected {
            view: &view,
            generation: 1,
            previous: 9,
            raw: BTreeMap::new(),
            bytes: 0,
            max_records: 64,
            max_bytes: 1024 * 1024,
            exhausted: false,
            membership: selected_membership,
            applied,
        };
        selected
            .coordinator_owner(cert, 5, "owner", "inc", &target, now)
            .unwrap()
    };
    assert!(!check(t(3), membership.clone())); // misplaced credential cannot authorize
    let mut b = AtomicBatch::new(limits);
    b.delete(Family::State, &credential_key).unwrap();
    b.put(
        Family::Auxiliary,
        &credential_key,
        &credential.encode(5).unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(check(t(3), membership.clone()));
    leadership::commit_requires_original_role_and_term(
        &db,
        limits,
        &target,
        &credential.fence,
        membership.clone(),
        applied,
    );
    // The original persisted qualification can be checksummed and have an
    // earlier index yet still be from a future leader. The incoming command
    // must not make its own leader authoritative for the Selected preimage.
    let prior_id = PersistedLogId { index: 9, ..id };
    let incoming = PersistedLogId {
        term: 2,
        node_id: 1,
        index: 10,
    };
    let qkey =
        meta_protocol::scope::recovery::release::scope_recovery_qualified_key(1, &target.scope_id)
            .unwrap();
    let genuine = db
        .read_view()
        .unwrap()
        .read(Family::State, &qkey)
        .unwrap()
        .unwrap();
    let q =
        meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&genuine).unwrap();
    let mut future = q.clone();
    future.activated = PersistedLogId {
        term: incoming.term,
        node_id: incoming.node_id,
        ..q.activated
    };
    let corrupt = future.encode().unwrap();
    assert!(future.activated.index < prior_id.index && future.activated.at_or_before(incoming));
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &qkey, &corrupt).unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    let selected_limits = crate::ApplyLimits {
        max_anchors: 10,
        max_receipt_bytes: 32768,
        scan_records: 64,
        scan_bytes: 1024 * 1024,
    };
    let actual_gate = |prior| {
        let view = db.read_view().unwrap();
        let mut selected = Selected::at_prior(&view, 1, prior, membership.clone(), selected_limits);
        selected.active_route(&target.scope_id).unwrap().is_some()
    };
    assert!(!actual_gate(prior_id));
    // A byte-exact hot original receipt must not be disclosed by a future
    // selected route. Exercise both actual stage entrypoints, then commit only
    // the enclosing test marker and confirm original rows are untouched.
    let root_route = scope(ROOT_DIRECTORY_SCOPE).binding().unwrap();
    let transport = |route: &MetaScopeRoute| {
        meta_protocol::source::transport::SourceTransportActor::from_selected(
            &RootActorRole::Coordinator,
            root_route.clone(),
            registry.clone(),
            route,
            cert,
            &actor.encode(5).unwrap(),
            &process.encode(5).unwrap(),
            prior_id,
        )
        .unwrap()
    };
    let owner = published::DdlExecutionOwner {
        execution_id: "query".into(),
        owner_id: "owner".into(),
        owner_incarnation: "inc".into(),
        fence: 3,
        coordinator_certificate_sha256: cert,
        coordinator_enrollment_revision: 5,
    };
    let mut command = SourceAuthorityCommand {
        route: target.clone(),
        operation_id: b"query".to_vec(),
        absolute_deadline: t(15),
        intent: SourceIntent::RevokeInsertRestrict(published::RevokeSourceIntent {
            owner: owner.clone(),
            table: meta_protocol::source::acl::TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "t".into(),
            },
            actor_principal: "owner".into(),
            target_role: "writer".into(),
            subject_attestation_sha256: [11; 32],
        }),
        intent_sha256: [0; 32],
        observed_at: t(3),
        activation_version: 5,
        archive_evidence: None,
        transport_actor: transport(&target),
    };
    command.intent_sha256 = command.digest().unwrap();
    command.validate().unwrap();
    let source_receipt = OperationReceipt::SourceAuthority(SourceAuthorityReceipt {
        operation_id: command.operation_id.clone(),
        intent_sha256: command.intent_sha256,
        applied_revision: 6,
        absolute_deadline: command.absolute_deadline,
        outcome: SourceOutcome::RevokedInsert {
            removed_count: 1,
            authorization_revision: 2,
            recorded_at: t(2),
        },
    });
    let source_key = state::receipt_key(1, &target.scope_id, &command.operation_id).unwrap();
    let source_raw = source_receipt.encode(32768).unwrap();
    use meta_protocol::{
        journal::acceptance::QueryJournalDraft,
        journal::command::{
            QueryJournalCommand, QueryJournalIntent, QueryJournalOutcome, QueryJournalReceipt,
        },
        object::{ImmutableObjectTarget, ObjectProvider},
    };
    let intent = QueryJournalIntent::Reserve(QueryJournalDraft {
        owner: owner.clone(),
        subject: sql::SqlOwner {
            tenant: "tenant".into(),
            principal: "owner".into(),
        },
        idempotency_key_sha256: [12; 32],
        request_fingerprint: [13; 32],
        sql_admission_sha256: [14; 32],
        assignment_statement_sha256: None,
        explicit_key: true,
        retention_ms: 1000,
        event_id: [15; 16],
        timestamp_ms: 2000,
        acceptance_sha256: [16; 32],
        target: ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [17; 32],
            object_key: "journal/query/event".into(),
            size_bytes: 32,
            content_sha256: [18; 32],
        },
    });
    let journal = QueryJournalCommand {
        route: execution.clone(),
        operation_id: intent.operation_id().unwrap(),
        intent_sha256: QueryJournalCommand::intent_digest(&intent, t(15)).unwrap(),
        absolute_deadline: t(15),
        observed_at: t(3),
        activation_version: 5,
        transport: transport(&execution),
        archive_evidence: None,
        intent,
    };
    journal.validate().unwrap();
    let journal_receipt = OperationReceipt::QueryJournal(QueryJournalReceipt {
        operation_id: journal.operation_id.clone(),
        intent_sha256: journal.intent_sha256,
        absolute_deadline: journal.absolute_deadline,
        applied_revision: 6,
        outcome: QueryJournalOutcome::Progress {
            action: 2,
            query_id: "query".into(),
            event_id: [15; 16],
            primary_sha256: [19; 32],
        },
    });
    let journal_key = state::receipt_key(1, &execution.scope_id, &journal.operation_id).unwrap();
    let journal_raw = journal_receipt.encode(32768).unwrap();
    let jqkey = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
        1,
        &execution.scope_id,
    )
    .unwrap();
    let original_jq = db
        .read_view()
        .unwrap()
        .read(Family::State, &jqkey)
        .unwrap()
        .unwrap();
    let mut future_jq =
        meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&original_jq)
            .unwrap();
    future_jq.activated = PersistedLogId {
        term: incoming.term,
        node_id: incoming.node_id,
        ..future_jq.activated
    };
    let membership_limits = meta_protocol::storage::MembershipLimits {
        max_configs: 2,
        max_voters_per_config: 8,
        max_nodes: 8,
        max_endpoint_bytes: 1024,
        max_payload_bytes: 32768,
    };
    let snapshot_limits = crate::CommittedCapacity::protocol_defaults();
    let crypto = rustls::crypto::aws_lc_rs::default_provider();
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &jqkey, &future_jq.encode().unwrap())
        .unwrap();
    b.put(
        Family::HardState,
        state::APPLIED_MEMBERSHIP_KEY,
        &membership.encode(membership_limits).unwrap(),
    )
    .unwrap();
    b.put(Family::Auxiliary, &source_key, &source_raw).unwrap();
    b.put(Family::Auxiliary, &journal_key, &journal_raw)
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    let mut b = AtomicBatch::new(limits);
    {
        let view = db.read_view().unwrap();
        let response = stage_source_authority(
            &view,
            1,
            Some(prior_id),
            incoming,
            &command,
            &mut b,
            snapshot_limits,
            &crypto,
        )
        .unwrap();
        assert!(matches!(
            response,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::StaleRoute,
                ..
            }
        ));
    }
    b.put(Family::HardState, b"source-prior-test-marker", b"applied")
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    let mut b = AtomicBatch::new(limits);
    {
        let view = db.read_view().unwrap();
        let response = journal::stage_query_journal(
            &view,
            1,
            Some(prior_id),
            incoming,
            &journal,
            &mut b,
            snapshot_limits,
            &crypto,
        )
        .unwrap();
        assert!(matches!(response, TypedResponse::ArchiveUnavailable { .. }));
    }
    b.put(Family::HardState, b"journal-prior-test-marker", b"applied")
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    {
        let view = db.read_view().unwrap();
        assert_eq!(
            view.read(Family::Auxiliary, &source_key).unwrap(),
            Some(source_raw)
        );
        assert_eq!(
            view.read(Family::Auxiliary, &journal_key).unwrap(),
            Some(journal_raw)
        );
        assert!(view
            .read(
                Family::State,
                &meta_protocol::journal::acceptance::query_acceptance_key(1, "query").unwrap()
            )
            .unwrap()
            .is_none());
        assert!(view
            .read(Family::State, &source_domain_budget_key(1).unwrap())
            .unwrap()
            .is_none());
    }
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &qkey, &genuine).unwrap();
    b.put(Family::State, &jqkey, &original_jq).unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(actual_gate(prior_id));
    assert!(actual_gate(incoming)); // genuine prior survives normal leader change
    check_file_membership_selection(
        &db,
        limits,
        &target,
        &membership,
        applied,
        &transport(&target),
    );
    assert!(!check(t(1), membership.clone())); // observed before committed registry clock
    let mut wrong = membership.clone();
    wrong.membership.nodes[0].1 = "other:1".into();
    assert!(!check(t(3), wrong));
    // A draining member can still serve an existing execution. Either lease
    // cuts off the selected authorization, including at the exact boundary.
    let mut draining = cell.clone();
    draining.member = coordinator::begin_drain(&cell.member, &cell.member.fence, t(3)).unwrap();
    let authorize = |now| {
        let view = db.read_view().unwrap();
        Selected::at_prior(&view, 1, prior_id, membership.clone(), selected_limits)
            .ddl_authorization(&owner, &target, now)
            .unwrap()
    };
    let key = state::authoritative_anchor_key(1, "query").unwrap();
    let index = state::authoritative_owner_index_key(1, "owner", "inc", "query").unwrap();
    for (revision, member, anchor_expiry, expected) in
        [(7, &cell, t(9), t(9)), (8, &draining, t(60), t(31))]
    {
        let mut anchor = execution_anchor(anchor_expiry);
        anchor.version = revision as i64;
        let owner_index = state::OwnerIndex {
            token: owner.fence,
            version: anchor.version,
        };
        let mut b = AtomicBatch::new(limits);
        b.put(
            Family::State,
            &coordinator::member_key(1, "owner").unwrap(),
            &member.encode(revision).unwrap(),
        )
        .unwrap();
        b.put(Family::State, &key, &anchor.encode(revision).unwrap())
            .unwrap();
        b.put(
            Family::Auxiliary,
            &index,
            &owner_index.encode(revision).unwrap(),
        )
        .unwrap();
        assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        assert_eq!(authorize(t(3)).unwrap().expires_at, Some(expected));
        assert!(authorize(expected).is_none());
    }
    let mut b = AtomicBatch::new(limits);
    b.put(
        Family::State,
        &clock_key,
        &state::encode_clock(t(0), 6).unwrap(),
    )
    .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(!check(t(3), membership));
    // Same actual selected root group and dedicated provider actor. A
    // Coordinator certificate or missing permanent process cannot authorize.
    let cfg_cert = [77; 32];
    let cfg_actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: cfg_cert,
        role: RootActorRole::CatalogConfigProvider,
        logical_id: "cfg-provider".into(),
        process_incarnation: "cfg-inc".into(),
        worker_admission_domain_id: None,
        root_authority_epoch: 9,
        registry_authority_epoch: 9,
        active: true,
        allowed_scopes: vec![target.scope_id.clone()],
    };
    let cfg = RootActorProcess::for_actor(&cfg_actor).unwrap();
    let verify = |cert, rev| {
        let view = db.read_view().unwrap();
        let mut selected = Selected {
            view: &view,
            generation: 1,
            previous: 9,
            raw: BTreeMap::new(),
            bytes: 0,
            max_records: 64,
            max_bytes: 1024 * 1024,
            exhausted: false,
            membership: PersistedStoredMembership {
                log_id: Some(id),
                membership: PersistedMembership {
                    configs: vec![vec![1]],
                    nodes: vec![(1, "node:1".into())],
                },
            },
            applied,
        };
        selected
            .catalog_config_actor(
                &catalog::CatalogConfigActor {
                    certificate_sha256: cert,
                    enrollment_revision: rev,
                },
                &target,
            )
            .unwrap()
    };
    assert!(!verify(cert, 5));
    let key = directory::actor_enrollment_key(1, cfg_cert).unwrap();
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &key, &cfg_actor.encode(7).unwrap())
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(!verify(cfg_cert, 7));
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &cfg.key(1).unwrap(), &cfg.encode(7).unwrap())
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(verify(cfg_cert, 7));
    assert!(!verify(cfg_cert, 6));
    let mut revoked = cfg_actor;
    revoked.active = false;
    let mut b = AtomicBatch::new(limits);
    b.put(Family::State, &key, &revoked.encode(8).unwrap())
        .unwrap();
    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
    assert!(!verify(cfg_cert, 8));
    // Malformed committed command content is a deterministic rejection, not
    // selected-state corruption; no staged write or quarantine occurs.
    let view = db.read_view().unwrap();
    let mut malformed = command.clone();
    malformed.observed_at = malformed.absolute_deadline;
    let mut rejected_batch = AtomicBatch::new(limits);
    let response = stage_source_authority(
        &view,
        1,
        Some(prior_id),
        incoming,
        &malformed,
        &mut rejected_batch,
        crate::CommittedCapacity::protocol_defaults(),
        &crypto,
    )
    .unwrap();
    assert!(matches!(
        response,
        TypedResponse::SourceAuthorityRejected {
            reason: SourceAuthorityRejection::Conflict,
            ..
        }
    ));
    let mut malformed_journal = journal.clone();
    malformed_journal.observed_at = malformed_journal.absolute_deadline;
    let response = journal::stage_query_journal(
        &view,
        1,
        Some(prior_id),
        incoming,
        &malformed_journal,
        &mut rejected_batch,
        crate::CommittedCapacity::protocol_defaults(),
        &crypto,
    )
    .unwrap();
    assert!(matches!(response, TypedResponse::ArchiveUnavailable { .. }));
    assert!(db.check_healthy().is_ok());
    drop(view);
    drop(rejected_batch);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn source_worker_authorization_stops_at_lease_expiry_for_issue_and_finish() {
    use meta_protocol::{
        object::ObjectProvider,
        source::input::FrameProviderPolicy,
        worker::{WorkerFence, WorkerIdentity, WorkerLifecycle, WorkerRegistration},
    };
    use sha2::{Digest, Sha256};

    let route = |scope: &[u8]| MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: scope.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 2,
    };
    let source = route(SECURITY_SOURCE_PUBLICATION_SCOPE);
    let identity = WorkerIdentity {
        worker_id: "worker".into(),
        admission_domain_id: "01234567-89ab-cdef-0123-456789abcdef".into(),
        incarnation_id: "12345678-89ab-cdef-0123-456789abcdef".into(),
    };
    let worker = StageWorker {
        fence: WorkerFence {
            identity: identity.clone(),
            generation: 1,
            token: 2,
        },
        certificate_sha256: [3; 32],
        enrollment_revision: 3,
        registration_revision: 5,
    };
    let enrollment = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: source.cluster_incarnation.clone(),
        certificate_sha256: worker.certificate_sha256,
        role: RootActorRole::Worker,
        logical_id: identity.worker_id.clone(),
        process_incarnation: identity.incarnation_id.clone(),
        worker_admission_domain_id: Some(identity.admission_domain_id.clone()),
        root_authority_epoch: 2,
        registry_authority_epoch: 2,
        active: true,
        allowed_scopes: vec![WORKER_REGISTRY_SCOPE.to_vec()],
    };
    let member = WorkerMember {
        qualified_worker_pool_id: None,
        registration: WorkerRegistration {
            identity,
            host: "worker".into(),
            http_port: 1,
            transport_port: 2,
            protocol_version: 2,
            rack_id: None,
            data_locality: vec![],
            result_port: 3,
            capability_inventory: vec![1, 2, 3],
            copy_tls_port: 4,
            shuffle: None,
            cdc_ingest_supported: false,
            stage: None,
        },
        fence: worker.fence.clone(),
        lifecycle: WorkerLifecycle::Ready,
        registered_at: t(1),
        expires_at: t(8),
        revision: 6,
        registration_revision: worker.registration_revision,
    };
    let stable = [17; 32];
    let qualification = SignedSourceQualification {
        stable_scope_sha256: stable,
        acceptance_sha256: [18; 32],
        inventory_sha256: Sha256::digest(&member.registration.capability_inventory).into(),
        retirement_enabled: true,
        frame_provider: FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [30; 32],
            key_prefix: "private/original-frames".into(),
            purpose_mask: 15,
        },
        frame_authority_sha256: [19; 32],
    };
    let (registration, mut lease) = member.split_records().unwrap();
    let mut selected = OwnedStageWorker {
        root: route(ROOT_DIRECTORY_SCOPE),
        registry: route(WORKER_REGISTRY_SCOPE),
        enrollment_revision: worker.enrollment_revision,
        enrollment,
        member: WorkerMember::join_records(registration.clone(), lease.clone()).unwrap(),
        qualification,
    };
    let authorize = |selected: &OwnedStageWorker, now, issuing, prior| {
        SourceAuthorization {
            expires_at: Some(prior),
        }
        .with_worker(selected.current(&source, now), &worker, stable, issuing)
    };
    assert_eq!(
        authorize(&selected, t(3), true, t(31)).unwrap().expires_at,
        Some(t(8))
    );
    assert_eq!(
        authorize(&selected, t(3), true, t(6)).unwrap().expires_at,
        Some(t(6))
    );
    assert!(authorize(&selected, t(8), true, t(31)).is_none());
    lease.lifecycle = WorkerLifecycle::Draining;
    lease.revision += 1;
    selected.member = WorkerMember::join_records(registration, lease).unwrap();
    assert!(authorize(&selected, t(3), true, t(31)).is_none());
    assert_eq!(
        authorize(&selected, t(3), false, t(31)).unwrap().expires_at,
        Some(t(8))
    );
    assert!(authorize(&selected, t(8), false, t(31)).is_none());
}

#[test]
fn original_task_selection_preflight_fails_closed_without_exact_current_source_state() {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        write_output_binding::Binding, AcceptedSourceSnapshotRef, CatalogExecutionBinding,
        ExecutionOwnerIdentity, LanceWriteBinding, OriginalArrowInputAllocation,
        OriginalArrowInputTaskIssuance, SecurityContext, TaskAdmissionSealRequest, TaskAttemptId,
        TaskExecutionOptions, TaskRequest, WorkerExecutionIdentity, WriteOutputBinding,
        WriteTaskOptions,
    };
    use meta_protocol::{
        object::{ImmutableObjectRef, ObjectProvider},
        source::task::{frames, OriginalTaskSelectionRequest},
        source::transport::SourceTransportActor,
    };
    use sha2::{Digest, Sha256};
    let root =
        std::env::temp_dir().join(format!("meta-source-task-selection-{}", std::process::id()));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    let _ = std::fs::remove_dir_all(&root);
    directory.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(128, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(b"test-source-task-selection", b"test-format", 128).unwrap(),
        limits,
    )
    .unwrap();
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 10,
    };
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let mut root_route = route.clone();
    root_route.scope_id = ROOT_DIRECTORY_SCOPE.to_vec();
    let mut registry_route = route.clone();
    registry_route.scope_id = WORKER_REGISTRY_SCOPE.to_vec();
    let transport = SourceTransportActor {
        certificate_sha256: [3; 32],
        enrollment_revision: 1,
        enrollment_sha256: [4; 32],
        permanent_process_sha256: [5; 32],
        root_route,
        registry_route,
    };
    let membership = PersistedStoredMembership {
        log_id: None,
        membership: PersistedMembership {
            configs: vec![vec![1]],
            nodes: vec![(1, "node:1".into())],
        },
    };
    let limits = crate::ApplyLimits {
        max_anchors: 10,
        max_receipt_bytes: 32768,
        scan_records: 64,
        scan_bytes: 1024 * 1024,
    };
    let crypto = rustls::crypto::aws_lc_rs::default_provider();
    let now = InstantValue {
        epoch_second: 10,
        nano: 0,
    };
    let make = |deadline: u64, fence: u64, partitions: Vec<(i32, i32)>| {
        let attempt = TaskAttemptId {
            query_or_job_id: "query".into(),
            task_id: "task".into(),
            stage_id: 0,
            partition_id: 0,
            plan_epoch: 1,
            attempt_id: 0,
            fencing_token: 1,
            control_epoch: 1,
            execution_owner: Some(ExecutionOwnerIdentity {
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fencing_token: fence,
            }),
            worker_execution_identity: Some(WorkerExecutionIdentity {
                admission_domain_id: "domain".into(),
                incarnation_id: "inc".into(),
            }),
        };
        let catalog = CatalogExecutionBinding {
            catalog_name: "catalog".into(),
            catalog_incarnation_id: "deployment".into(),
            catalog_revision: 1,
            ..Default::default()
        };
        let original = LanceWriteBinding {
            original_input_allocation: Some(OriginalArrowInputAllocation::default()),
            base_snapshot: Some(AcceptedSourceSnapshotRef {
                table_id: "table".into(),
                dataset_uri: "s3://bucket/table".into(),
                table_generation: 1,
                exact_revision_scope_sha256: vec![7; 32],
                catalog: Some(catalog.clone()),
                ..Default::default()
            }),
            catalog: Some(catalog),
            ..Default::default()
        };
        let bound = LanceWriteBinding {
            original_input_task: Some(OriginalArrowInputTaskIssuance::default()),
            ..Default::default()
        };
        let request = TaskRequest {
            attempt: Some(attempt.clone()),
            security: Some(SecurityContext {
                tenant_id: "tenant".into(),
                principal: "writer".into(),
                ..Default::default()
            }),
            execution_options: Some(TaskExecutionOptions {
                write: Some(WriteTaskOptions {
                    target_table: "catalog.db.records".into(),
                    write_mode: "INSERT".into(),
                    output_binding: Some(WriteOutputBinding {
                        binding: Some(Binding::Lance(Box::new(bound))),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let seal = TaskAdmissionSealRequest {
            attempt: Some(attempt),
            deadline_epoch_ms: deadline,
            ..Default::default()
        };
        let write = WriteOutputBinding {
            binding: Some(Binding::Lance(Box::new(original))),
        };
        let raw_request = frames::encode_original_task_request(&request);
        let raw_seal = frames::encode_task_admission_seal(&seal);
        let raw_write = frames::encode_write_output_binding(&write);
        let frame = |content: &[u8], role: u8| -> ImmutableObjectRef {
            let h: [u8; 32] = Sha256::digest(content).into();
            ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [9; 32],
                object_key: format!(
                    "private/source-frames/{}/{}.pb",
                    role,
                    h.iter().map(|b| format!("{b:02x}")).collect::<String>()
                ),
                version_id: "version".into(),
                size_bytes: content.len() as i64,
                content_sha256: h,
            }
        };
        OriginalTaskSelectionRequest {
            operation_id: vec![1; 32],
            execution_id: "query".into(),
            task_id: "task".into(),
            worker_id: "worker".into(),
            raw_request: raw_request.clone(),
            request_frame: frame(&raw_request, 2),
            raw_seal,
            raw_write_binding: raw_write.clone(),
            write_binding_frame: frame(&raw_write, 1),
            authorization_receipt_sha256: [8; 32],
            partitions,
        }
    };
    let preflight = |request: &OriginalTaskSelectionRequest| {
        let view = db.read_view().unwrap();
        crate::source::prepare_original_task_selection(
            &view,
            1,
            applied,
            &route,
            &transport,
            request,
            now,
            membership.clone(),
            limits,
            &crypto,
        )
    };
    assert!(
        preflight(&make(60_000, 3, vec![(0, 0)])).unwrap().is_none(),
        "missing source head must fail closed"
    );
    assert!(
        preflight(&make(60_000, 3, vec![(0, 1), (0, 0)]))
            .unwrap()
            .is_none(),
        "unsorted partition roster must fail closed"
    );
    assert!(
        preflight(&make(10_000, 3, vec![(0, 0)])).unwrap().is_none(),
        "expired task deadline must fail closed"
    );
    assert!(
        preflight(&make(60_000, 0, vec![(0, 0)])).unwrap().is_none(),
        "stale zero owner fence must fail closed"
    );
    let mut malformed = make(60_000, 3, vec![(0, 0)]);
    malformed.raw_seal = vec![0x80];
    assert!(preflight(&malformed).is_err());
    malformed.partitions.clear();
    assert!(
        preflight(&malformed).unwrap().is_none(),
        "invalid selector must be rejected before decoding any frame"
    );

    let mut duplicate = make(60_000, 3, vec![(0, 0)]);
    duplicate.raw_seal.extend_from_within(..);
    assert!(preflight(&duplicate).unwrap().is_none());
    duplicate.raw_write_binding = vec![0x80];
    assert!(
        preflight(&duplicate).is_err(),
        "malformed write binding precedes the canonical byte comparison"
    );
    duplicate.raw_seal.resize(64 * 1024 + 1, 0);
    assert!(
        preflight(&duplicate).unwrap().is_none(),
        "input limits must be checked before decoding the malformed binding"
    );

    let mut noncanonical = make(60_000, 3, vec![(0, 0)]);
    noncanonical.raw_request.push(0);
    assert!(
        preflight(&noncanonical).is_err(),
        "noncanonical request bytes must fail closed"
    );
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

/// Exercise the FILE authorization entry with the same authenticated
/// Coordinator, physical root and selected security route as its caller.
fn check_file_membership_selection(
    db: &GroupDb,
    batch_limits: BatchLimits,
    target: &MetaScopeRoute,
    membership: &PersistedStoredMembership,
    applied: PersistedLogId,
    transport: &meta_protocol::source::transport::SourceTransportActor,
) {
    use meta_protocol::{
        source::acl::{FileAclObject, OriginalGrant},
        source::bootstrap::import::SourceBootstrapCell,
        source::policy::InitialSourceRoster,
    };
    let limits = crate::ApplyLimits {
        max_anchors: 10,
        max_receipt_bytes: 32768,
        scan_records: 64,
        scan_bytes: 1024 * 1024,
    };
    let check = FileAclCheck {
        privilege: "USAGE_STAGE".into(),
        object: FileAclObject::Stage,
        catalog: Some("lake".into()),
        schema: Some("raw".into()),
        name: Some("events".into()),
    };
    let read = |view: &ReadView<'_>, tenant: Option<&str>, principal: &str| {
        read::read_file_acl(
            view,
            1,
            applied,
            target,
            tenant,
            principal,
            Some(&check),
            Some(5),
            transport,
            t(3),
            membership.clone(),
            limits,
        )
    };
    let member = |tenant: &str, principal: &str| {
        AclCell::Membership(TenantMembership {
            tenant: tenant.into(),
            principal: principal.into(),
            role: "writer".into(),
        })
    };
    let mut rows = vec![
        AclCell::Tenant(TenantAuthority {
            tenant: "tenant-a".into(),
            active: true,
            allowed_catalogs: vec!["lake".into()],
            allowed_schemas: vec!["raw".into()],
            query_limits: meta_protocol::source::acl::TenantQueryLimits {
                max_concurrent_queries: 32,
                max_queued_queries: 64,
                max_daily_query_count: 10_000,
                max_daily_scan_bytes: 1_099_511_627_776,
            },
        }),
        AclCell::DirectRoles(DirectRoleAssignments {
            principal: "alice".into(),
            roles: vec!["writer".into()],
        }),
        AclCell::RoleGrants(RoleGrants {
            role: "writer".into(),
            grants: vec![OriginalGrant {
                id: 1,
                privilege: check.privilege.clone(),
                object_type: "STAGE".into(),
                catalog: check.catalog.clone(),
                schema: check.schema.clone(),
                table: check.name.clone(),
                column: None,
                with_grant_option: false,
                cascade_revoke: false,
                granted_by: Some("owner".into()),
                granted_at: t(1),
                parent_grant_id: None,
            }],
        }),
        AclCell::AuthorizationRevision(5),
        member("tenant-a", "alice"),
        member("tenant-a", "alice-guest"),
        member("tenant-a", "ali"),
    ];
    // Cross both the complete ACL-cell and the membership-only boundaries.
    while rows.len() < 517 {
        rows.push(member("tenant-a", &format!("user-{}", rows.len())));
    }
    let physical: Vec<_> = rows
        .into_iter()
        .map(|cell| {
            SourceBootstrapCell::Acl(cell)
                .encode_selected(1, 5)
                .unwrap()
        })
        .collect();
    let mut initial = AtomicBatch::new(batch_limits);
    initial
        .put(
            Family::State,
            &state::clock_key(1, &target.scope_id).unwrap(),
            &state::encode_clock(t(2), 5).unwrap(),
        )
        .unwrap();
    let other = member("tenant-b", "alice");
    initial
        .put(
            Family::State,
            &other.identity().key(2).unwrap(),
            &other.encode(5).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(initial).unwrap(), CommitOutcome::Applied);
    let mut inserted = 0;
    for count in 511..=517 {
        for chunk in physical[inserted..count].chunks(96) {
            let mut batch = AtomicBatch::new(batch_limits);
            for (key, raw) in chunk {
                batch.put(Family::State, key, raw).unwrap();
            }
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        }
        inserted = count;
        let budget = SourceDomainBudget {
            max_records: 1024,
            max_bytes: 1024 * 1024,
            used_records: count as u64,
            used_bytes: physical[..count]
                .iter()
                .map(|(k, v)| (k.len() + v.len()) as u64)
                .sum(),
            max_catalog_records: 32,
            max_catalog_bytes: 65536,
            used_catalog_records: 0,
            used_catalog_bytes: 0,
            native_identity_highwater: 0,
            reserved_native_bytes: 0,
        };
        let mut batch = AtomicBatch::new(batch_limits);
        batch
            .put(
                Family::State,
                &source_domain_budget_key(1).unwrap(),
                &budget.encode(5).unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        let inferred = read(&view, None, "alice").unwrap().unwrap();
        assert!(inferred.checked && inferred.authorized);
        assert_eq!(inferred.membership.tenant, "tenant-a");
        assert_eq!(
            Some(inferred),
            read(&view, Some("tenant-a"), "alice").unwrap()
        );
        assert!(read(&view, None, "alic").unwrap().is_none());
    }
    let mut ordered = physical;
    ordered.sort_by(|a, b| a.0.cmp(&b.0));
    let pinned = db.read_view().unwrap();
    let mut expected = InitialSourceRoster::new();
    let mut actual = InitialSourceRoster::new();
    for (key, value) in &ordered {
        expected.observe(&key[9..], value).unwrap();
        let raw = pinned.read(Family::State, key).unwrap().unwrap();
        actual.observe(&key[9..], &raw).unwrap();
    }
    assert_eq!(actual.finish(), expected.finish());

    let key = member("tenant-a", "alice").identity().key(1).unwrap();
    let other_key = other.identity().key(1).unwrap();
    let mut duplicate = AtomicBatch::new(batch_limits);
    duplicate
        .put(Family::State, &other_key, &other.encode(5).unwrap())
        .unwrap();
    assert_eq!(db.commit(duplicate).unwrap(), CommitOutcome::Applied);
    let ambiguous = db.read_view().unwrap();
    assert!(read(&ambiguous, None, "alice")
        .unwrap_err()
        .to_string()
        .contains("duplicate principal"));
    assert!(
        read(&ambiguous, Some("tenant-a"), "alice")
            .unwrap()
            .unwrap()
            .authorized
    );
    assert!(read(&pinned, None, "alice").unwrap().unwrap().authorized);

    let mut corrupt = member("tenant-a", "alice").encode(5).unwrap();
    *corrupt.last_mut().unwrap() ^= 1;
    for invalid in [
        corrupt,
        other.encode(5).unwrap(),
        member("tenant-a", "mallory").encode(5).unwrap(),
        member("tenant-a", "alice")
            .encode(applied.index + 1)
            .unwrap(),
        AclCell::AuthorizationRevision(5).encode(5).unwrap(),
    ] {
        let mut batch = AtomicBatch::new(batch_limits);
        batch.delete(Family::State, &other_key).unwrap();
        batch.put(Family::State, &key, &invalid).unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        assert!(read(&view, None, "alice").is_err());
        assert!(read(&view, Some("tenant-a"), "alice").is_err());
    }
    let mut missing = AtomicBatch::new(batch_limits);
    missing.delete(Family::State, &key).unwrap();
    assert_eq!(db.commit(missing).unwrap(), CommitOutcome::Applied);
    assert!(read(&db.read_view().unwrap(), None, "alice")
        .unwrap()
        .is_none());
    assert!(read(&pinned, None, "alice").unwrap().unwrap().authorized);
}
