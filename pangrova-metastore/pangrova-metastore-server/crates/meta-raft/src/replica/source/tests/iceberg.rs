//! Real meta-storage + production deterministic apply/read qualification for
//! managed Iceberg namespace/table pointer CAS. The fixture writes only
//! controlled test setup rows; each action runs through the actual signed
//! SourceAuthority command and selected view.
use crate::replica::execution::tests::{
    empty_evidence, qualify_execution_domain, qualify_execution_domain_replicated,
    QualifiedExecutionFixture,
};
use crate::replica::root::recovery::tests as root;
use crate::replica::{physical_identity, ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    managed::format::ManagedNativeAuthority,
    managed::iceberg::{
        ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent, ManagedIcebergCatalogQuery,
    },
    object::{ImmutableObjectRef, ObjectProvider},
    root::directory::{
        RootActorEnrollment, RootActorProcess, RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    snapshot::SnapshotLimits,
    source::acl::{AclCell, AclIdentity, OriginalGrant, RoleGrants},
    source::catalog::{
        catalog_current_key, catalog_revision_key, CatalogCell, CatalogDescriptor, CatalogState,
        CatalogType, DeploymentUse,
    },
    source::publication::{
        SourceAuthorityCommand, SourceAuthorityRejection, SourceIntent, SourceOutcome,
    },
    source::transport::SourceTransportActor,
    state::{self, GroupPlacementIdentity},
    storage::entry::EntryLimits,
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

static ID: AtomicU64 = AtomicU64::new(1);

fn t(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn root_operator() -> [u8; 32] {
    let raw = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
    let mut out = [0; 32];
    for (i, part) in raw.as_bytes().chunks_exact(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(part).unwrap(), 16).unwrap();
    }
    out
}

fn value(db: &GroupDb, family: Family, key: &[u8]) -> Vec<u8> {
    db.read(family, key).unwrap().unwrap()
}

fn generation(db: &GroupDb) -> u64 {
    state::decode_active_generation(&value(db, Family::HardState, state::ACTIVE_GENERATION_KEY))
        .unwrap()
}

struct Fixture {
    path: PathBuf,
    dir: GroupDirectory,
    place: GroupPlacementIdentity,
    batch: BatchLimits,
    entry: EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
    crypto: Arc<rustls::crypto::CryptoProvider>,
}

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "meta-managed-iceberg-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            directory.mode(0o700);
        }
        directory.create(&path).unwrap();
        let path = fs::canonicalize(path).unwrap();
        let dir = GroupDirectory::new(&path, std::ffi::OsStr::new("db")).unwrap();
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 10,
            max_nodes: 20,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        };
        let features = 1
            | 4
            | 8
            | 32
            | 64
            | 128
            | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
            | meta_protocol::journal::acceptance::FEATURE_QUERY_JOURNAL;
        let entry = EntryLimits {
            max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
            max_command_bytes: 4 * 1024 * 1024,
            membership,
            supported_features: features,
        };
        Self {
            path,
            dir,
            place: GroupPlacementIdentity {
                cluster_incarnation: b"actual-managed-iceberg".to_vec(),
                group_id: b"root".to_vec(),
                node_id: 1,
                storage_generation: 1,
            },
            batch: BatchLimits::new(
                4096,
                16384,
                entry.max_encoded_entry_bytes().unwrap(),
                128 * 1024 * 1024,
            )
            .unwrap(),
            entry,
            apply: ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: meta_protocol::source::policy::sql_roster_required_scan_bounds()
                    .unwrap()
                    .0,
                scan_bytes: 8 * 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 8192,
                max_records: 8192,
                max_stream_bytes:
                    crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                max_key_bytes: 16375,
                max_value_bytes: 4 * 1024 * 1024,
            },
            runtime: SnapshotRuntimeLimits {
                stage_records: 16,
                stage_bytes: 8 * 1024 * 1024,
                artifact_files: 32,
                artifact_bytes: 256 * 1024 * 1024,
                max_inactive_records: 16384,
                max_inactive_bytes: 128 * 1024 * 1024,
                gc_records: 16,
                gc_bytes: 8 * 1024 * 1024,
                uniqueness_records: 8192,
                uniqueness_bytes: usize::try_from(
                    crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                )
                .unwrap(),
            },
            crypto: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        }
    }

    #[inline(never)]
    fn qualified(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = (GroupDb, RaftReplica, QualifiedExecutionFixture)>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let (db, mut sm) = RaftReplica::create_new(
                &self.dir,
                &self.place,
                self.batch,
                self.entry,
                self.apply,
                self.snapshot,
                self.runtime,
                Arc::new(tokio::sync::Semaphore::new(2)),
                self.crypto.clone(),
            )
            .await
            .unwrap();
            let (root, _) = root::qualify_initial_root_replicated_at_with_signer(
                &db,
                &mut sm,
                &self.place,
                &mut [],
                self.entry.membership,
                self.apply,
                self.snapshot,
                t(0),
                sha(&root_operator()),
                1,
            )
            .await;
            let execution = qualify_execution_domain(
                &db,
                &mut sm,
                &self.place,
                root,
                self.entry.membership,
                self.snapshot,
                self.apply,
                &self.crypto,
            )
            .await;
            (db, sm, execution)
        })
    }

    async fn reopen(&self) -> std::io::Result<(GroupDb, RaftReplica)> {
        let db = GroupDb::open_existing(&self.dir, &physical_identity(&self.place)?, self.batch)
            .unwrap();
        let reopened = RaftReplica::claim(
            db.clone(),
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(tokio::sync::Semaphore::new(2)),
            &self.place,
            self.crypto.clone(),
        )
        .await?;
        Ok((db, reopened))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.path).unwrap();
    }
}

fn source_route(db: &GroupDb) -> (MetaScopeRoute, u64) {
    let g = generation(db);
    let raw = value(
        db,
        Family::State,
        &state::route_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    );
    let (_, route, activation) = state::decode_route(&raw).unwrap();
    (route, activation)
}

fn coordinator_transport(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
) -> SourceTransportActor {
    let g = generation(db);
    let actor_raw = value(
        db,
        Family::State,
        &meta_protocol::root::directory::actor_enrollment_key(g, f.certificate).unwrap(),
    );
    let (_, actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
    let process = RootActorProcess::for_actor(&actor).unwrap();
    let process_raw = value(db, Family::State, &process.key(g).unwrap());
    let registry_scope =
        meta_protocol::source::transport::registry_scope(&RootActorRole::Coordinator).unwrap();
    let (_, registry, _) = state::decode_route(&value(
        db,
        Family::State,
        &state::route_key(g, registry_scope).unwrap(),
    ))
    .unwrap();
    SourceTransportActor::from_selected(
        &RootActorRole::Coordinator,
        f.root.route.clone(),
        registry,
        route,
        f.certificate,
        &actor_raw,
        &process_raw,
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: f.root.next_index - 1,
        },
    )
    .unwrap()
}

fn write_source_cells(db: &GroupDb, fixture: &Fixture, cells: &[(Vec<u8>, Vec<u8>, bool)]) {
    use meta_protocol::source::budget::{source_domain_budget_key, SourceDomainBudget};
    let g = generation(db);
    let budget_key = source_domain_budget_key(g).unwrap();
    let (budget_revision, budget) =
        SourceDomainBudget::decode(&value(db, Family::State, &budget_key)).unwrap();
    // Controlled setup replaces cells in the existing cut. Updating fixture
    // rows must never invent a later Raft revision than the applied log.
    let applied =
        PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    assert!(budget_revision <= applied.index);
    let mut batch = AtomicBatch::new(fixture.batch);
    let mut deltas = Vec::with_capacity(cells.len());
    for (key, raw, catalog) in cells {
        let before = db.read(Family::State, key).unwrap();
        let size = |len: usize| u64::try_from(key.len() + len).unwrap();
        deltas.push((
            before.as_ref().map(|value| size(value.len())),
            Some(size(raw.len())),
            *catalog,
        ));
        batch.put(Family::State, key, raw).unwrap();
    }
    let next = budget.apply(&deltas).unwrap().unwrap();
    batch
        .put(
            Family::State,
            &budget_key,
            &next.encode(applied.index).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
}

fn original_grant(id: u64, privilege: &str, object_type: &str, catalog: &str) -> OriginalGrant {
    OriginalGrant {
        id,
        privilege: privilege.into(),
        object_type: object_type.into(),
        catalog: Some(catalog.into()),
        schema: None,
        table: None,
        column: None,
        with_grant_option: true,
        cascade_revoke: false,
        granted_by: Some("owner".into()),
        granted_at: t(1),
        parent_grant_id: None,
    }
}

fn managed_catalog_descriptor() -> CatalogDescriptor {
    CatalogDescriptor {
        name: "lake".into(),
        catalog_type: CatalogType::Connector,
        provider: "iceberg".into(),
        state: CatalogState::Active,
        deployment_use: DeploymentUse::Serving,
        incarnation: "iceberg-inc".into(),
        revision: 1,
        allowed_tenants: vec!["tenant-a".into()],
        storage: None,
        native_format_owner: Some(ManagedNativeAuthority::InternalMetaManaged {
            namespace_id: b"managed-iceberg".to_vec(),
        }),
        content: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [8; 32],
            object_key: "config/descriptor".into(),
            version_id: "v1".into(),
            size_bytes: 10,
            content_sha256: [9; 32],
        },
        configuration_fingerprint_sha256: [1; 32],
        verified_descriptor_receipt: [2; 32],
    }
}

fn install_managed_catalog(db: &GroupDb, fixture: &Fixture) {
    let g = generation(db);
    let policy_key = meta_protocol::source::policy::source_scope_policy_key(g).unwrap();
    let (_, policy) = meta_protocol::source::policy::SourceScopePolicy::decode(&value(
        db,
        Family::State,
        &policy_key,
    ))
    .unwrap();
    let mut descriptor = managed_catalog_descriptor();
    descriptor.content.provider = policy.catalog_config_provider.provider;
    descriptor.content.scope_sha256 = policy.catalog_config_provider.scope_sha256;
    let name: [u8; 32] = Sha256::digest(descriptor.name.as_bytes()).into();
    let incarnation: [u8; 32] = Sha256::digest(descriptor.incarnation.as_bytes()).into();
    descriptor.content.object_key = format!(
        "{}/{}/{}/{}/{}.json",
        policy.catalog_config_provider.key_prefix,
        hex(&name),
        hex(&incarnation),
        descriptor.revision,
        hex(&descriptor.content.content_sha256),
    );
    policy
        .catalog_config_provider
        .require_descriptor(&descriptor)
        .unwrap();
    let current_key = catalog_current_key(g, "lake").unwrap();
    let revision_key = catalog_revision_key(
        g,
        &descriptor.name,
        &descriptor.incarnation,
        descriptor.revision,
    )
    .unwrap();
    write_source_cells(
        db,
        fixture,
        &[
            (
                current_key,
                CatalogCell::Current(descriptor.clone()).encode(1).unwrap(),
                true,
            ),
            (
                revision_key,
                CatalogCell::Revision(descriptor).encode(1).unwrap(),
                false,
            ),
        ],
    );
}

fn install_schema_scope(db: &GroupDb, fixture: &Fixture, schemas: &[&str]) {
    let key = AclIdentity::Tenant("tenant-a".into())
        .key(generation(db))
        .unwrap();
    let (revision, AclCell::Tenant(mut tenant)) =
        AclCell::decode(&value(db, Family::State, &key)).unwrap()
    else {
        unreachable!()
    };
    tenant.allowed_schemas = schemas.iter().map(|s| s.to_string()).collect();
    let encoded = AclCell::Tenant(tenant).encode(revision).unwrap();
    write_source_cells(db, fixture, &[(key, encoded, false)]);
}

fn install_grants(db: &GroupDb, fixture: &Fixture, grants: Vec<OriginalGrant>) {
    let g = generation(db);
    let roles = AclCell::RoleGrants(RoleGrants {
        role: "writer".into(),
        grants,
    });
    let authorization = AclCell::AuthorizationRevision(2);
    write_source_cells(
        db,
        fixture,
        &[
            (
                roles.identity().key(g).unwrap(),
                roles.encode(1).unwrap(),
                false,
            ),
            (
                authorization.identity().key(g).unwrap(),
                authorization.encode(1).unwrap(),
                false,
            ),
        ],
    );
}

fn intent(
    f: &QualifiedExecutionFixture,
    action: ManagedIcebergCatalogAction,
) -> ManagedIcebergCatalogIntent {
    ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: f.certificate,
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        catalog: "lake".into(),
        catalog_incarnation: "iceberg-inc".into(),
        catalog_revision: 1,
        action,
    }
}

fn command(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    activation: u64,
    intent: ManagedIcebergCatalogIntent,
    operation_id: Vec<u8>,
    at: i64,
) -> TypedCommand {
    let transport_actor = coordinator_transport(db, f, route);
    let mut cmd = SourceAuthorityCommand {
        transport_actor,
        route: route.clone(),
        operation_id,
        absolute_deadline: t(200),
        intent: SourceIntent::ManagedIcebergCatalog(intent),
        intent_sha256: [0; 32],
        observed_at: t(at),
        activation_version: activation,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    TypedCommand::SourceAuthority(cmd)
}

async fn apply_cmd(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    command: TypedCommand,
) -> TypedResponse {
    let response = root::apply_replicated(&[sm], &mut Vec::new(), f.root.next_index, command).await;
    f.root.next_index += 1;
    response
}
async fn create_fixture_state(f: &Fixture) -> (GroupDb, RaftReplica) {
    RaftReplica::create_new(
        &f.dir,
        &f.place,
        f.batch,
        f.entry,
        f.apply,
        f.snapshot,
        f.runtime,
        Arc::new(tokio::sync::Semaphore::new(2)),
        f.crypto.clone(),
    )
    .await
    .unwrap()
}

async fn apply_replicated_cmd(
    sm1: &RaftReplica,
    sm2: &RaftReplica,
    sm3: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    entries: &mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    command: TypedCommand,
) -> TypedResponse {
    let response =
        root::apply_replicated(&[sm1, sm2, sm3], entries, f.root.next_index, command).await;
    f.root.next_index += 1;
    response
}

async fn apply_intent(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    db: &GroupDb,
    route: &MetaScopeRoute,
    activation: u64,
    intent: ManagedIcebergCatalogIntent,
    operation_id: &[u8],
    at: i64,
) -> TypedResponse {
    let command = command(db, f, route, activation, intent, operation_id.to_vec(), at);
    apply_cmd(sm, f, command).await
}

fn read_state(
    db: &GroupDb,
    fixture: &Fixture,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    query: ManagedIcebergCatalogQuery,
) -> Option<meta_protocol::managed::iceberg::ManagedIcebergCatalogRead> {
    let g = generation(db);
    let applied =
        PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let membership = PersistedStoredMembership::decode(
        &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
        fixture.entry.membership,
    )
    .unwrap();
    let transport = coordinator_transport(db, f, route);
    let now = InstantValue {
        epoch_second: f.root.base.epoch_second + 5,
        nano: f.root.base.nano,
    };
    let view = db.read_view().unwrap();
    meta_state_machine::source::read_managed_iceberg_catalog(
        &view,
        g,
        applied,
        route,
        "tenant-a",
        "alice",
        "lake",
        &query,
        &transport,
        now,
        membership,
        fixture.apply,
        fixture.crypto.as_ref(),
    )
    .unwrap()
}

#[tokio::test]
async fn actual_managed_iceberg_lists_follow_utf8_name_order() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let (route, activation) = source_route(&db);
    install_managed_catalog(&db, &fixture);
    install_grants(
        &db,
        &fixture,
        vec![original_grant(1, "ALL", "CATALOG", "lake")],
    );

    let expected = ["a", "aa", "raw", "z", "é", "éa", "雪"];

    use meta_protocol::{
        managed::iceberg::{namespace_key, namespace_prefix, table_key, table_prefix},
        source::budget::{source_domain_budget_key, SourceDomainBudget},
    };
    use meta_storage::{ScanStart, StateFamily};
    let g = generation(&db);
    let budget_key = source_domain_budget_key(g).unwrap();
    let budget = |db: &GroupDb| {
        SourceDomainBudget::decode(&value(db, Family::State, &budget_key))
            .unwrap()
            .1
    };
    let initial = budget(&db);
    install_schema_scope(&db, &fixture, &expected);

    // Use the tenant's authorized schema "raw" for all table writes. The
    // former length prefix placed "z" before "aa" in both lists.
    let created = ["raw", "z", "aa", "a", "雪", "é", "éa"];
    for (i, name) in created.into_iter().enumerate() {
        let location = format!("/warehouse/lake/raw/{name}");
        let actions = [
            ManagedIcebergCatalogAction::CreateNamespace {
                permit: None,
                namespace: name.into(),
                properties: vec![],
            },
            ManagedIcebergCatalogAction::CreateTable {
                permit: None,
                namespace: "raw".into(),
                table: name.into(),
                table_uuid: [(i + 1) as u8; 16],
                metadata_location: format!("{location}/metadata/00000.json"),
                location,
                format_version: 2,
            },
        ];
        for (kind, action) in actions.into_iter().enumerate() {
            let create = intent(&f, action);
            let operation = format!("list-order-{i}-{kind}");
            let reply = apply_intent(
                &sm,
                &mut f,
                &db,
                &route,
                activation,
                create,
                operation.as_bytes(),
                4,
            )
            .await;
            assert!(
                matches!(reply, TypedResponse::SourceAuthority(_)),
                "{reply:?}"
            );
        }
    }

    let schemas = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::ListNamespaces,
    )
    .expect("authorized namespace list");
    assert!(schemas.present);
    assert_eq!(
        schemas
            .namespaces
            .iter()
            .map(|n| n.namespace.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let tables = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::ListTables {
            namespace: "raw".into(),
        },
    )
    .expect("authorized table list");
    assert!(tables.present);
    assert_eq!(
        tables
            .tables
            .iter()
            .map(|t| t.table.as_str())
            .collect::<Vec<_>>(),
        expected
    );

    for table in &tables.tables {
        let i = created
            .iter()
            .position(|name| *name == table.table)
            .unwrap();
        assert_eq!(table.table_uuid, [(i + 1) as u8; 16]);
    }

    // Read the same ordered keys one at a time, with a single pinned view.
    // Every point lookup must return that page's exact value. No sorting or
    // full result buffering can hide a page boundary or a missing mapping.
    // Restore the signed tenant roster before validating the physical indexes.
    install_schema_scope(&db, &fixture, &["raw"]);
    drop((sm, db));
    let (db, reopened) = fixture.reopen().await.unwrap();
    let mut bytes = 0;
    {
        let view = db.read_view().unwrap();
        let schema_prefix = namespace_prefix(g, "tenant-a", "lake", "iceberg-inc").unwrap();
        let raw_prefix = table_prefix(g, "tenant-a", "lake", "iceberg-inc", "raw").unwrap();
        for (prefix, is_table) in [(schema_prefix, false), (raw_prefix, true)] {
            let end = state::prefix_upper_bound(&prefix).unwrap();
            let mut cursor = view
                .state_cursor(
                    StateFamily::State,
                    ScanStart::Inclusive(&prefix),
                    Some(&end),
                )
                .unwrap();
            for (i, name) in expected.iter().enumerate() {
                let page = cursor.next_page(1, fixture.apply.scan_bytes).unwrap();
                assert_eq!(page.records.len(), 1);
                assert_eq!(page.has_more, i + 1 < expected.len());
                let row = &page.records[0];
                let key = if is_table {
                    table_key(g, "tenant-a", "lake", "iceberg-inc", "raw", name).unwrap()
                } else {
                    namespace_key(g, "tenant-a", "lake", "iceberg-inc", name).unwrap()
                };
                assert_eq!(row.key, key);
                assert_eq!(view.read(Family::State, &key).unwrap().unwrap(), row.value);
                bytes += (key.len() + row.value.len()) as u64;
                if is_table {
                    use meta_protocol::source::publication::SourceCell;
                    let (version, SourceCell::ManagedIcebergTable(table)) =
                        SourceCell::decode(&row.value).unwrap()
                    else {
                        panic!("expected managed table")
                    };
                    for index in [
                        SourceCell::IcebergUuid(Box::new(table.identity())),
                        SourceCell::IcebergRoot(Box::new(table.identity())),
                    ] {
                        let key = index.key(g).unwrap();
                        let raw = view.read(Family::State, &key).unwrap().unwrap();
                        assert_eq!(SourceCell::decode(&raw).unwrap(), (version, index));
                        bytes += (key.len() + raw.len()) as u64;
                    }
                }
            }
            assert!(cursor
                .next_page(1, fixture.apply.scan_bytes)
                .unwrap()
                .records
                .is_empty());
        }
    }
    let current = budget(&db);
    assert_eq!(
        current.used_records - initial.used_records,
        4 * expected.len() as u64
    );
    assert_eq!(current.used_bytes - initial.used_bytes, bytes);

    // A previous-format key of identical size must fail the same validation
    // used for snapshot publication. A point lookup must never mistake it
    // for a missing binding in a successfully reopened generation.
    let key = table_key(g, "tenant-a", "lake", "iceberg-inc", "raw", "aa").unwrap();
    let mut previous = table_prefix(g, "tenant-a", "lake", "iceberg-inc", "raw").unwrap();
    previous.extend(b"\0\x02aa");
    assert_eq!(key.len(), previous.len());
    let mut batch = AtomicBatch::new(fixture.batch);
    batch.delete(Family::State, &key).unwrap();
    batch
        .put(Family::State, &previous, &value(&db, Family::State, &key))
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    drop((reopened, db));
    let error = fixture
        .reopen()
        .await
        .err()
        .expect("rejected previous-format binding");
    assert!(error.to_string().contains("Inconsistent"), "{error}");
}

// Select the original transport proof while the member is Ready. Only the
// registry changes before Apply; the source actor, ACL and intent stay valid.
#[tokio::test]
async fn actual_managed_iceberg_apply_rechecks_coordinator_before_writing() {
    use meta_protocol::coordinator::{
        member_key, CoordinatorLifecycle as Lifecycle, CoordinatorMembershipAction as Action,
        CoordinatorMembershipCell, CoordinatorMembershipCommand, CoordinatorMembershipIntent,
        COORDINATOR_REGISTRY_SCOPE,
    };
    use meta_storage::{ScanStart, StateFamily};

    for (lifecycle, expired) in [
        (Lifecycle::Ready, false),
        (Lifecycle::Ready, true),
        (Lifecycle::Registered, false),
        (Lifecycle::Draining, false),
        (Lifecycle::Retired, false),
    ] {
        let fixture = Fixture::new();
        let (db, sm, mut f) = fixture.qualified().await;
        let (route, activation) = source_route(&db);
        install_managed_catalog(&db, &fixture);
        install_grants(
            &db,
            &fixture,
            vec![original_grant(1, "ALL", "CATALOG", "lake")],
        );

        let g = generation(&db);
        let key = member_key(g, &f.coordinator.identity.coordinator_id).unwrap();
        let member = || {
            CoordinatorMembershipCell::decode(&value(&db, Family::State, &key))
                .unwrap()
                .1
                .member
        };
        let ready = member();
        assert_eq!(ready.lifecycle, Lifecycle::Ready);
        assert!(ready.invalidation_qualified && ready.expires_at > t(5));
        let create = command(
            &db,
            &f,
            &route,
            activation,
            intent(
                &f,
                ManagedIcebergCatalogAction::CreateNamespace {
                    permit: None,
                    namespace: "raw".into(),
                    properties: vec![],
                },
            ),
            b"pending-create".to_vec(),
            5,
        );
        let TypedCommand::SourceAuthority(pending) = &create else {
            unreachable!()
        };
        let (_, registry, version) = state::decode_route(&value(
            &db,
            Family::State,
            &state::route_key(g, COORDINATOR_REGISTRY_SCOPE).unwrap(),
        ))
        .unwrap();
        let expected = ready.fence.clone();
        let first = match lifecycle {
            // Same original command, observed at the exclusive lease
            // boundary or one millisecond before it.
            Lifecycle::Ready => Action::Renew {
                expected,
                lease_millis: if expired { 1000 } else { 1001 },
            },
            Lifecycle::Registered => {
                let mut registration = ready.registration;
                registration.http_port += 1;
                Action::Register {
                    registration,
                    expected: Some(expected),
                    lease_millis: 60_000,
                }
            }
            Lifecycle::Draining | Lifecycle::Retired => Action::BeginDrain { expected },
        };
        let retire = (lifecycle == Lifecycle::Retired).then(|| Action::Retire {
            expected: f.coordinator.clone(),
        });
        for (i, action) in std::iter::once(first).chain(retire).enumerate() {
            let change = CoordinatorMembershipCommand::from_intent(
                &CoordinatorMembershipIntent {
                    operation_id: format!("change-member-{i}").into_bytes(),
                    certificate_sha256: f.certificate,
                    enrollment_revision: f.enrollment_revision,
                    absolute_deadline: t(200),
                    action,
                },
                registry.clone(),
                t(4),
                version,
                Some(empty_evidence(&db, COORDINATOR_REGISTRY_SCOPE)),
            )
            .unwrap();
            let changed = apply_cmd(&sm, &mut f, TypedCommand::CoordinatorMembership(change)).await;
            assert!(
                matches!(changed, TypedResponse::CoordinatorMembership(_)),
                "{changed:?}"
            );
        }
        let selected = member();
        assert_eq!(selected.lifecycle, lifecycle);
        assert_eq!(selected.fence, f.coordinator);
        assert_eq!(
            selected.invalidation_qualified,
            matches!(lifecycle, Lifecycle::Ready | Lifecycle::Draining)
        );
        if lifecycle == Lifecycle::Ready {
            assert_eq!(
                selected.expires_at.epoch_second,
                pending.observed_at.epoch_second
            );
            assert_eq!(
                selected.expires_at.nano,
                if expired { 0 } else { 1_000_000 }
            );
        } else {
            assert!(selected.expires_at > pending.observed_at);
        }
        assert_eq!(
            pending.transport_actor,
            coordinator_transport(&db, &f, &route)
        );
        let receipt =
            state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &pending.operation_id)
                .unwrap();
        assert!(db.read(Family::Auxiliary, &receipt).unwrap().is_none());
        let before = db.read_view().unwrap();
        let revision = f.root.next_index;
        let response = apply_cmd(&sm, &mut f, create.clone()).await;
        let applied =
            PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY))
                .unwrap();
        assert_eq!(applied.index, revision);
        if lifecycle == Lifecycle::Ready && !expired {
            assert!(
                matches!(response, TypedResponse::SourceAuthority(ref r)
                if r.operation_id == pending.operation_id && r.intent_sha256 == pending.intent_sha256
                && r.applied_revision == revision),
                "{response:?}"
            );
            assert!(db.read(Family::Auxiliary, &receipt).unwrap().is_some());
            let state = read_state(
                &db,
                &fixture,
                &f,
                &route,
                ManagedIcebergCatalogQuery::ListNamespaces,
            )
            .unwrap();
            assert_eq!(state.namespaces.len(), 1);
            assert_eq!(state.namespaces[0].namespace, "raw");
            continue;
        }
        assert_eq!(
            response,
            TypedResponse::SourceAuthorityRejected {
                operation_id: pending.operation_id.clone(),
                intent_sha256: pending.intent_sha256,
                applied_revision: revision,
                reason: SourceAuthorityRejection::PermissionDenied,
            },
            "{lifecycle:?} expired={expired}"
        );

        // Only HardState may advance. Compare both RocksDB families, including
        // the source clock, occupancy, namespace and original receipt indices.
        assert!(read_state(
            &db,
            &fixture,
            &f,
            &route,
            ManagedIcebergCatalogQuery::ListNamespaces
        )
        .is_none());
        let after = db.read_view().unwrap();
        for family in [StateFamily::State, StateFamily::Auxiliary] {
            let mut old = before
                .state_cursor(family, ScanStart::Beginning, None)
                .unwrap();
            let mut new = after
                .state_cursor(family, ScanStart::Beginning, None)
                .unwrap();
            loop {
                let page = old.next_page(32, fixture.apply.scan_bytes).unwrap();
                assert_eq!(new.next_page(32, fixture.apply.scan_bytes).unwrap(), page);
                if !page.has_more {
                    break;
                }
            }
        }
    }
}

#[tokio::test]
async fn actual_managed_iceberg_namespace_table_pointer_cas_and_read_bound() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let (route, activation) = source_route(&db);
    install_managed_catalog(&db, &fixture);
    install_grants(
        &db,
        &fixture,
        vec![original_grant(1, "ALL", "CATALOG", "lake")],
    );

    // A catalog grant cannot widen the tenant's namespace allowlist.
    let outside = intent(
        &f,
        ManagedIcebergCatalogAction::CreateNamespace {
            permit: None,
            namespace: "private".into(),
            properties: vec![],
        },
    );
    let denied = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        outside,
        b"ns-outside",
        4,
    )
    .await;
    assert!(
        matches!(
            denied,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::PermissionDenied,
                ..
            }
        ),
        "{denied:?}"
    );

    let create_namespace = intent(
        &f,
        ManagedIcebergCatalogAction::CreateNamespace {
            permit: None,
            namespace: "raw".into(),
            properties: vec![("owner".into(), "data".into())],
        },
    );
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        create_namespace,
        b"ns-create",
        4,
    )
    .await;
    let TypedResponse::SourceAuthority(receipt) = response else {
        panic!("managed namespace create rejected: {response:?}");
    };
    assert!(matches!(
        receipt.outcome,
        SourceOutcome::ManagedIcebergCatalog(ref o)
            if o.action == 1 && o.catalog == "lake" && o.namespace == "raw" && o.namespace_revision == 1
    ));
    let listed = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::ListNamespaces,
    )
    .expect("authorized namespace listing");
    assert!(listed.present);
    assert_eq!(listed.namespaces.len(), 1);
    assert_eq!(listed.namespaces[0].namespace, "raw");
    assert_eq!(
        listed.namespaces[0].properties,
        vec![("owner".into(), "data".into())]
    );

    let create_table = intent(
        &f,
        ManagedIcebergCatalogAction::CreateTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            location: "/warehouse/lake/raw/events".into(),
            metadata_location: "/warehouse/lake/raw/events/metadata/00000.json".into(),
            format_version: 2,
        },
    );
    // An active catalog owner and CREATE_TABLE grant alone cannot publish a foreground SQL result.
    let mut unadmitted = create_table.clone();
    let ManagedIcebergCatalogAction::CreateTable { permit, .. } = &mut unadmitted.action else {
        unreachable!()
    };
    *permit = Some(Box::new(
        meta_protocol::managed::iceberg::IcebergDdlPermit {
            ordinary: None,
            generated: None,
            owner: meta_protocol::source::publication::DdlExecutionOwner {
                execution_id: "unadmitted-query".into(),
                owner_id: "coordinator".into(),
                owner_incarnation: "original".into(),
                fence: 3,
                coordinator_certificate_sha256: f.certificate,
                coordinator_enrollment_revision: 1,
            },
            acceptance_sha256: [4; 32],
            authorization_revision: 5,
        },
    ));
    let denied = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        unadmitted,
        b"table-create-without-admission",
        4,
    )
    .await;
    assert!(
        matches!(
            denied,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::PermissionDenied,
                ..
            }
        ),
        "{denied:?}"
    );
    // The following declaration of the very same UUID, root and name proves there was no partial claim.
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        create_table,
        b"table-create",
        4,
    )
    .await;
    let TypedResponse::SourceAuthority(_) = response else {
        panic!("managed table create rejected: {response:?}");
    };
    let loaded = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into(),
        },
    )
    .expect("authorized table load");
    assert!(loaded.present);
    assert_eq!(loaded.tables.len(), 1);
    assert_eq!(
        loaded.tables[0].metadata_location,
        "/warehouse/lake/raw/events/metadata/00000.json"
    );
    assert_eq!(loaded.tables[0].head_revision, 1);

    let by_id = ManagedIcebergCatalogQuery::TableById {
        table_uuid: [7; 16],
    };
    assert_eq!(
        read_state(&db, &fixture, &f, &route, by_id.clone()).unwrap(),
        loaded
    );
    assert!(read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::TableById {
            table_uuid: [8; 16]
        }
    )
    .is_none());

    let commit = ManagedIcebergCatalogAction::CommitTable {
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        expected_head_revision: 1,
        expected_metadata_location: "/warehouse/lake/raw/events/metadata/00000.json".into(),
        format_version: 2,
        next_metadata_location: "/warehouse/lake/raw/events/metadata/00001.json".into(),
        permit: None,
    };
    let first = command(
        &db,
        &f,
        &route,
        activation,
        intent(&f, commit.clone()),
        b"table-commit".to_vec(),
        4,
    );
    let first_intent = intent(&f, commit.clone());
    let response = apply_cmd(&sm, &mut f, first.clone()).await;
    let TypedResponse::SourceAuthority(receipt) = response else {
        panic!("managed table commit rejected: {response:?}");
    };
    assert!(matches!(
        receipt.outcome,
        SourceOutcome::ManagedIcebergCatalog(ref o)
            if o.action == 5 && o.head_revision == 2
                && o.metadata_location == "/warehouse/lake/raw/events/metadata/00001.json"
    ));
    // A concurrent writer at the old base is rejected without moving the head.
    let stale = command(
        &db,
        &f,
        &route,
        activation,
        first_intent,
        b"table-commit-stale".to_vec(),
        4,
    );
    let response = apply_cmd(&sm, &mut f, stale).await;
    assert!(matches!(
        response,
        TypedResponse::SourceAuthorityRejected {
            reason: SourceAuthorityRejection::Conflict,
            ..
        }
    ));
    let loaded = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into(),
        },
    )
    .unwrap();
    assert_eq!(
        loaded.tables[0].metadata_location,
        "/warehouse/lake/raw/events/metadata/00001.json"
    );
    assert_eq!(
        loaded.tables[0].previous_metadata_location.as_deref(),
        Some("/warehouse/lake/raw/events/metadata/00000.json")
    );
    // Exact replay of the committed operation returns the identical receipt
    // without re-publishing or advancing the head (unknown-ACK reconciliation).
    let replay = apply_cmd(&sm, &mut f, first).await;
    assert_eq!(replay, TypedResponse::SourceAuthority(receipt));
    let loaded = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into(),
        },
    )
    .unwrap();
    assert_eq!(loaded.tables[0].head_revision, 2);

    let rename = ManagedIcebergCatalogAction::RenameTable {
        permit: None,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        expected_head_revision: 2,
        expected_metadata_location: "/warehouse/lake/raw/events/metadata/00001.json".into(),
        new_namespace: "raw".into(),
        new_table: "events_v2".into(),
    };
    let mut wrong = rename.clone();
    let ManagedIcebergCatalogAction::RenameTable { table_uuid, .. } = &mut wrong else {
        unreachable!()
    };
    *table_uuid = [8; 16];
    let wrong = intent(&f, wrong);
    let rejected = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        wrong,
        b"foreign-rename",
        4,
    )
    .await;
    assert!(
        matches!(
            rejected,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::Conflict,
                ..
            }
        ),
        "{rejected:?}"
    );
    // The destination binding needs CREATE_TABLE even for same-schema moves.
    install_grants(
        &db,
        &fixture,
        vec![original_grant(1, "RENAME_TABLE", "CATALOG", "lake")],
    );
    let without_create = intent(&f, rename.clone());
    let denied = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        without_create,
        b"rename-only",
        4,
    )
    .await;
    assert!(
        matches!(
            denied,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::PermissionDenied,
                ..
            }
        ),
        "{denied:?}"
    );
    install_grants(
        &db,
        &fixture,
        vec![original_grant(1, "ALL", "CATALOG", "lake")],
    );
    let rename_intent = intent(&f, rename);
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        rename_intent,
        b"table-rename",
        4,
    )
    .await;
    assert!(matches!(response, TypedResponse::SourceAuthority(_)));
    let old = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into(),
        },
    )
    .unwrap();
    assert!(!old.present);
    let listed = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::ListTables {
            namespace: "raw".into(),
        },
    )
    .unwrap();
    assert_eq!(listed.tables.len(), 1);
    assert_eq!(listed.tables[0].table, "events_v2");
    assert_eq!(
        listed.tables[0].metadata_location,
        "/warehouse/lake/raw/events/metadata/00001.json"
    );
    assert_eq!(listed.tables[0].head_revision, 3);
    assert_eq!(
        read_state(&db, &fixture, &f, &route, by_id.clone())
            .unwrap()
            .tables,
        listed.tables
    );
    assert!(
        meta_protocol::source::publication::SourceCell::ManagedIcebergTable(Box::new(
            listed.tables[0].clone(),
        ))
        .encode(1)
        .unwrap()
        .len()
            < 4096
    );

    let drop_table = ManagedIcebergCatalogAction::DropTable {
        permit: None,
        namespace: "raw".into(),
        table: "events_v2".into(),
        table_uuid: [7; 16],
        expected_head_revision: 3,
        expected_metadata_location: "/warehouse/lake/raw/events/metadata/00001.json".into(),
    };
    let mut wrong = drop_table.clone();
    let ManagedIcebergCatalogAction::DropTable { table_uuid, .. } = &mut wrong else {
        unreachable!()
    };
    *table_uuid = [8; 16];
    let wrong = intent(&f, wrong);
    let rejected = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        wrong,
        b"foreign-drop_table",
        4,
    )
    .await;
    assert!(
        matches!(
            rejected,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::Conflict,
                ..
            }
        ),
        "{rejected:?}"
    );
    let drop_table_intent = intent(&f, drop_table);
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        drop_table_intent,
        b"table-drop",
        4,
    )
    .await;
    assert!(matches!(response, TypedResponse::SourceAuthority(_)));
    assert!(read_state(&db, &fixture, &f, &route, by_id.clone()).is_none());
    // Neither a root alias nor the old UUID is a safe new native table.
    for (op, uuid, root) in [
        ("retained-uuid", [7; 16], "/warehouse/lake/raw/events-other"),
        (
            "retained-root",
            [8; 16],
            "file:///warehouse/lake/raw/events",
        ),
    ] {
        let create = intent(
            &f,
            ManagedIcebergCatalogAction::CreateTable {
                permit: None,
                namespace: "raw".into(),
                table: "events_v2".into(),
                table_uuid: uuid,
                location: root.into(),
                metadata_location: format!("{root}/metadata/00000.json"),
                format_version: 2,
            },
        );
        let rejected = apply_intent(
            &sm,
            &mut f,
            &db,
            &route,
            activation,
            create,
            op.as_bytes(),
            4,
        )
        .await;
        assert!(
            matches!(
                rejected,
                TypedResponse::SourceAuthorityRejected {
                    reason: SourceAuthorityRejection::Conflict,
                    ..
                }
            ),
            "{rejected:?}"
        );
    }
    let drop_namespace = ManagedIcebergCatalogAction::DropNamespace {
        namespace: "raw".into(),
        expected_revision: 1,
    };
    let drop_namespace_intent = intent(&f, drop_namespace);
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        drop_namespace_intent,
        b"ns-drop",
        4,
    )
    .await;
    assert!(matches!(response, TypedResponse::SourceAuthority(_)));
    let listed = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::ListNamespaces,
    )
    .unwrap();
    assert!(listed.present);
    assert!(listed.namespaces.is_empty());

    // Missing namespace and revoked/inactive actor/principal fail closed.
    let missing = intent(
        &f,
        ManagedIcebergCatalogAction::CreateTable {
            permit: None,
            namespace: "raw".into(),
            table: "t".into(),
            table_uuid: [8; 16],
            location: "/warehouse/t".into(),
            metadata_location: "/warehouse/t/00000.json".into(),
            format_version: 2,
        },
    );
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        missing,
        b"table-missing-ns",
        4,
    )
    .await;
    assert!(matches!(
        response,
        TypedResponse::SourceAuthorityRejected {
            reason: SourceAuthorityRejection::Conflict,
            ..
        }
    ));
    // An external provider catalog has no Meta managed write authority.
    let g = generation(&db);
    let mut batch = AtomicBatch::new(fixture.batch);
    let mut external = managed_catalog_descriptor();
    external.native_format_owner = Some(ManagedNativeAuthority::ExternalProvider);
    batch
        .put(
            Family::State,
            &catalog_current_key(g, "lake").unwrap(),
            &CatalogCell::Current(external).encode(2).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let create_namespace = intent(
        &f,
        ManagedIcebergCatalogAction::CreateNamespace {
            permit: None,
            namespace: "raw".into(),
            properties: vec![],
        },
    );
    let response = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        create_namespace,
        b"ns-external",
        4,
    )
    .await;
    assert!(matches!(
        response,
        TypedResponse::SourceAuthorityRejected {
            reason: SourceAuthorityRejection::PermissionDenied,
            ..
        }
    ));
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_managed_iceberg_pointer_replicates_and_survives_restart() {
    let f1 = Fixture::new();
    let mut f2 = Fixture::new();
    let mut f3 = Fixture::new();
    f2.place = f1.place.clone();
    f2.place.node_id = 2;
    f3.place = f1.place.clone();
    f3.place.node_id = 3;
    let (db1, mut sm1) = create_fixture_state(&f1).await;
    let (db2, mut sm2) = create_fixture_state(&f2).await;
    let (db3, mut sm3) = create_fixture_state(&f3).await;
    let (root_fixture, mut entries) = {
        let mut copies = [(f2.place.clone(), &mut sm2), (f3.place.clone(), &mut sm3)];
        root::qualify_initial_root_replicated_at_with_signer(
            &db1,
            &mut sm1,
            &f1.place,
            &mut copies,
            f1.entry.membership,
            f1.apply,
            f1.snapshot,
            t(0),
            sha(&root_operator()),
            1,
        )
        .await
    };
    let mut f = {
        let mut copies = [(f2.place.clone(), &mut sm2), (f3.place.clone(), &mut sm3)];
        qualify_execution_domain_replicated(
            &db1,
            &mut sm1,
            &f1.place,
            &mut copies,
            &mut entries,
            root_fixture,
            f1.entry.membership,
            f1.snapshot,
            f1.apply,
            &f1.crypto,
        )
        .await
    };
    for (db, fixture) in [(&db1, &f1), (&db2, &f2), (&db3, &f3)] {
        install_managed_catalog(db, fixture);
        install_grants(
            db,
            fixture,
            vec![original_grant(1, "ALL", "CATALOG", "lake")],
        );
    }
    let (route, activation) = source_route(&db1);

    let create_namespace = command(
        &db1,
        &f,
        &route,
        activation,
        intent(
            &f,
            ManagedIcebergCatalogAction::CreateNamespace {
                permit: None,
                namespace: "raw".into(),
                properties: vec![("owner".into(), "data".into())],
            },
        ),
        b"rep-ns-create".to_vec(),
        4,
    );
    let response =
        apply_replicated_cmd(&sm1, &sm2, &sm3, &mut f, &mut entries, create_namespace).await;
    let TypedResponse::SourceAuthority(namespace_receipt) = response else {
        panic!("replicated managed namespace create rejected: {response:?}");
    };
    assert!(
        matches!(namespace_receipt.outcome, SourceOutcome::ManagedIcebergCatalog(ref o) if o.action == 1)
    );

    let create_table = command(
        &db1,
        &f,
        &route,
        activation,
        intent(
            &f,
            ManagedIcebergCatalogAction::CreateTable {
                permit: None,
                namespace: "raw".into(),
                table: "events".into(),
                table_uuid: [7; 16],
                location: "/warehouse/lake/raw/events".into(),
                metadata_location: "/warehouse/lake/raw/events/metadata/00000.json".into(),
                format_version: 2,
            },
        ),
        b"rep-table-create".to_vec(),
        4,
    );
    let response = apply_replicated_cmd(&sm1, &sm2, &sm3, &mut f, &mut entries, create_table).await;
    assert!(matches!(response, TypedResponse::SourceAuthority(_)));

    let commit_action = ManagedIcebergCatalogAction::CommitTable {
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        expected_head_revision: 1,
        expected_metadata_location: "/warehouse/lake/raw/events/metadata/00000.json".into(),
        format_version: 2,
        next_metadata_location: "/warehouse/lake/raw/events/metadata/00001.json".into(),
        permit: None,
    };
    let committed = command(
        &db1,
        &f,
        &route,
        activation,
        intent(&f, commit_action.clone()),
        b"rep-table-commit".to_vec(),
        4,
    );
    let first =
        apply_replicated_cmd(&sm1, &sm2, &sm3, &mut f, &mut entries, committed.clone()).await;
    let TypedResponse::SourceAuthority(ref first_receipt) = first else {
        panic!("replicated managed table commit rejected: {first:?}");
    };
    assert!(
        matches!(first_receipt.outcome, SourceOutcome::ManagedIcebergCatalog(ref o) if o.action == 5 && o.head_revision == 2)
    );

    let stale = command(
        &db1,
        &f,
        &route,
        activation,
        intent(&f, commit_action.clone()),
        b"rep-table-commit-stale".to_vec(),
        4,
    );
    let response = apply_replicated_cmd(&sm1, &sm2, &sm3, &mut f, &mut entries, stale).await;
    assert!(matches!(
        response,
        TypedResponse::SourceAuthorityRejected {
            reason: SourceAuthorityRejection::Conflict,
            ..
        }
    ));

    for (db, fixture) in [(&db1, &f1), (&db2, &f2), (&db3, &f3)] {
        let loaded = read_state(
            db,
            fixture,
            &f,
            &route,
            ManagedIcebergCatalogQuery::Table {
                namespace: "raw".into(),
                table: "events".into(),
            },
        )
        .expect("replicated authorized table load");
        assert_eq!(loaded.tables.len(), 1);
        assert_eq!(
            loaded.tables[0].metadata_location,
            "/warehouse/lake/raw/events/metadata/00001.json"
        );
        assert_eq!(loaded.tables[0].head_revision, 2);
        assert_eq!(
            loaded.tables[0].previous_metadata_location.as_deref(),
            Some("/warehouse/lake/raw/events/metadata/00000.json")
        );
    }

    let replay =
        apply_replicated_cmd(&sm1, &sm2, &sm3, &mut f, &mut entries, committed.clone()).await;
    assert_eq!(replay, first);

    drop((sm1, sm2, sm3, db2, db3));
    drop(db1);
    let (db, reopened) = f1.reopen().await.unwrap();
    let loaded = read_state(
        &db,
        &f1,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into(),
        },
    )
    .expect("reopened authorized table load");
    assert_eq!(loaded.tables.len(), 1);
    assert_eq!(
        loaded.tables[0].metadata_location,
        "/warehouse/lake/raw/events/metadata/00001.json"
    );
    assert_eq!(loaded.tables[0].head_revision, 2);

    let mut post_restart_entries = Vec::new();
    let restart_replay = root::apply_replicated(
        &[&reopened],
        &mut post_restart_entries,
        f.root.next_index,
        committed,
    )
    .await;
    assert_eq!(restart_replay, first);
    let loaded = read_state(
        &db,
        &f1,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into(),
        },
    )
    .expect("reopened table load after exact replay");
    assert_eq!(
        loaded.tables[0].metadata_location,
        "/warehouse/lake/raw/events/metadata/00001.json"
    );
    assert_eq!(loaded.tables[0].head_revision, 2);
    drop(reopened);
    drop(db);
}

#[tokio::test]
async fn actual_managed_iceberg_identity_is_exclusive_across_restart_and_recreation() {
    use meta_protocol::managed::iceberg::{table_root_key, table_uuid_key};
    use meta_protocol::source::publication::SourceCell;
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let (route, activation) = source_route(&db);
    install_managed_catalog(&db, &fixture);
    let mut exact = original_grant(203, "ALL", "TABLE", "lake");
    exact.schema = Some("raw".into());
    exact.table = Some("events".into());
    let children = AclCell::GrantChildren(meta_protocol::source::acl::GrantChildren {
        parent: exact.id,
        children: vec![],
    });
    write_source_cells(
        &db,
        &fixture,
        &[(
            children.identity().key(generation(&db)).unwrap(),
            children.encode(1).unwrap(),
            false,
        )],
    );
    let wildcard = original_grant(1, "ALL", "CATALOG", "lake");
    install_grants(&db, &fixture, vec![wildcard.clone(), exact.clone()]);
    let create = |table: &str, uuid: u8, root: &str| ManagedIcebergCatalogAction::CreateTable {
        permit: None,
        namespace: "raw".into(),
        table: table.into(),
        table_uuid: [uuid; 16],
        location: root.into(),
        metadata_location: format!("{root}/metadata/1.json"),
        format_version: 2,
    };
    let root = "/warehouse/lake/raw/events-a";
    let replacement = "/warehouse/lake/raw/events-b";
    let read = |db: &GroupDb, f: &QualifiedExecutionFixture, uuid: u8| {
        read_state(
            db,
            &fixture,
            f,
            &route,
            ManagedIcebergCatalogQuery::TableById {
                table_uuid: [uuid; 16],
            },
        )
    };
    let remove = ManagedIcebergCatalogAction::DropTable {
        permit: None,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        expected_head_revision: 1,
        expected_metadata_location: format!("{root}/metadata/1.json"),
    };
    for (op, action, accept) in [
        (
            "identity-ns",
            ManagedIcebergCatalogAction::CreateNamespace {
                permit: None,
                namespace: "raw".into(),
                properties: vec![],
            },
            true,
        ),
        ("identity-live", create("events", 7, root), true),
        ("duplicate-uuid", create("foreign", 7, replacement), false),
        ("duplicate-root", create("foreign", 8, root), false),
        ("identity-drop", remove, true),
        ("identity-recreate", create("events", 8, replacement), true),
    ] {
        // Freeze both contenders against the same selected view, then let Raft
        // order them. The loser must leave neither a UUID nor a reserved root.
        let contender = (op == "identity-live").then(|| {
            command(
                &db,
                &f,
                &route,
                activation,
                intent(&f, create("events", 8, replacement)),
                b"same-name-loser".to_vec(),
                4,
            )
        });
        let action = intent(&f, action);
        let result = apply_intent(
            &sm,
            &mut f,
            &db,
            &route,
            activation,
            action,
            op.as_bytes(),
            4,
        )
        .await;
        if let Some(contender) = contender {
            let second = apply_cmd(&sm, &mut f, contender).await;
            assert!(
                matches!(
                    second,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::Conflict,
                        ..
                    }
                ),
                "{second:?}"
            );
            assert_eq!(read(&db, &f, 7).unwrap().tables[0].location, root);
            assert!(read(&db, &f, 8).is_none());
        }
        if accept {
            assert!(
                matches!(result, TypedResponse::SourceAuthority(_)),
                "{op}: {result:?}"
            );
        } else {
            assert!(
                matches!(
                    result,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::Conflict,
                        ..
                    }
                ),
                "{op}: {result:?}"
            );
            assert_eq!(read(&db, &f, 7).unwrap().tables[0].table, "events");
        }
    }
    drop((sm, db));
    let (db, sm) = fixture.reopen().await.unwrap();
    assert!(read(&db, &f, 7).is_none());
    let current = read(&db, &f, 8).unwrap();
    assert_eq!(current.tables[0].location, replacement);
    assert_eq!(current.tables[0].head_revision, 1);
    let g = generation(&db);
    for key in [
        table_uuid_key(g, [7; 16]).unwrap(),
        table_root_key(g, root).unwrap(),
    ] {
        let (_, cell) = SourceCell::decode(&value(&db, Family::State, &key)).unwrap();
        let (SourceCell::IcebergUuid(identity) | SourceCell::IcebergRoot(identity)) = cell else {
            panic!("missing retention")
        };
        assert!(
            matches!(*identity,meta_protocol::managed::iceberg::IcebergIdentity::Retained{table_uuid,..} if table_uuid==[7;16])
        );
    }
    // A same-name catalog with another incarnation must not resolve a stale UUID.
    let key = catalog_current_key(g, "lake").unwrap();
    let (_, CatalogCell::Current(mut descriptor)) =
        CatalogCell::decode(&value(&db, Family::State, &key)).unwrap()
    else {
        unreachable!()
    };
    let original = descriptor.clone();
    descriptor.incarnation = "another-inc".into();
    let set = |descriptor| {
        write_source_cells(
            &db,
            &fixture,
            &[(
                key.clone(),
                CatalogCell::Current(descriptor).encode(1).unwrap(),
                true,
            )],
        )
    };
    set(descriptor);
    assert!(read(&db, &f, 8).is_none());
    set(original);
    assert_eq!(read(&db, &f, 8).unwrap(), current);
    // SHOW_TABLES alone must not expose a native metadata path through either query.
    install_grants(
        &db,
        &fixture,
        vec![original_grant(1, "SHOW_TABLES", "CATALOG", "lake")],
    );
    assert!(read(&db, &f, 8).is_none());
    let list = read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::ListTables {
            namespace: "raw".into(),
        },
    )
    .unwrap();
    assert!(list.present && list.tables.is_empty());
    // This exact name grant predates both UUIDs. A role update cannot
    // convert it to a grant for the new native object.
    install_grants(&db, &fixture, vec![exact.clone()]);
    assert!(
        read(&db, &f, 8).is_none(),
        "an old exact-name grant exposed the rebuilt table by ID"
    );
    assert!(read_state(
        &db,
        &fixture,
        &f,
        &route,
        ManagedIcebergCatalogQuery::Table {
            namespace: "raw".into(),
            table: "events".into()
        }
    )
    .is_none());
    let drop_new = intent(
        &f,
        ManagedIcebergCatalogAction::DropTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [8; 16],
            expected_head_revision: 1,
            expected_metadata_location: format!("{replacement}/metadata/1.json"),
        },
    );
    let denied = apply_intent(
        &sm,
        &mut f,
        &db,
        &route,
        activation,
        drop_new,
        b"drop-old-name",
        4,
    )
    .await;
    assert!(
        matches!(
            denied,
            TypedResponse::SourceAuthorityRejected {
                reason: SourceAuthorityRejection::PermissionDenied,
                ..
            }
        ),
        "{denied:?}"
    );
    let mut explicit = exact.clone();
    explicit.table = Some("*".into());
    install_grants(&db, &fixture, vec![explicit]);
    assert_eq!(read(&db, &f, 8).unwrap(), current);
    install_grants(&db, &fixture, vec![wildcard, exact]);
    assert_eq!(read(&db, &f, 8).unwrap(), current);
    drop((sm, db));
    let (db, sm) = fixture.reopen().await.unwrap();
    assert_eq!(read(&db, &f, 8).unwrap(), current);

    // Individually valid same-size index from a stale revision cannot reopen.
    let key = table_root_key(g, replacement).unwrap();
    let (version, cell) = SourceCell::decode(&value(&db, Family::State, &key)).unwrap();
    let mut batch = AtomicBatch::new(fixture.batch);
    batch
        .put(Family::State, &key, &cell.encode(version - 1).unwrap())
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    drop((sm, db));
    let error = fixture
        .reopen()
        .await
        .err()
        .expect("reject outdated root index");
    assert!(
        error
            .to_string()
            .contains("managed Iceberg row and index revision mismatch"),
        "{error}"
    );
}

// Reserved names are owned by materialization. Seed the committed internal
// rows and both indexes separately from the public DDL rejection checks.
fn install_internal_names(db: &GroupDb, fixture: &Fixture) {
    use meta_protocol::{
        managed::iceberg::{ManagedIcebergNamespace, ManagedIcebergTable, VisibleNames},
        source::publication::SourceCell,
    };
    let mut cells = vec![SourceCell::ManagedIcebergNamespace(Box::new(
        ManagedIcebergNamespace {
            tenant: "tenant-a".into(),
            catalog: "lake".into(),
            catalog_incarnation: "iceberg-inc".into(),
            catalog_revision: 1,
            namespace: VisibleNames::RESERVED.into(),
            properties: vec![],
            revision: 1,
        },
    ))];
    for (name, uuid) in [("__PANGROVA_MAT_hidden", 5), ("__pg_dt_hidden", 6)] {
        let location = format!("/warehouse/lake/raw/{name}");
        let table = ManagedIcebergTable {
            tenant: "tenant-a".into(),
            catalog: "lake".into(),
            catalog_incarnation: "iceberg-inc".into(),
            catalog_revision: 1,
            namespace: "raw".into(),
            table: name.into(),
            table_uuid: [uuid; 16],
            metadata_location: format!("{location}/metadata/1.json"),
            location,
            previous_metadata_location: None,
            format_version: 2,
            head_revision: 1,
            column_tags: Default::default(),
            ordinary: None,
            generated: None,
        };
        cells.push(SourceCell::IcebergUuid(Box::new(table.identity())));
        cells.push(SourceCell::IcebergRoot(Box::new(table.identity())));
        cells.push(SourceCell::ManagedIcebergTable(Box::new(table)));
    }
    let revision = PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY))
        .unwrap()
        .index;
    let rows = cells
        .iter()
        .map(|cell| {
            let key = cell.key(generation(db)).unwrap();
            assert!(db.read(Family::State, &key).unwrap().is_none());
            (key, cell.encode(revision).unwrap(), false)
        })
        .collect::<Vec<_>>();
    write_source_cells(db, fixture, &rows);
}

#[tokio::test]
async fn visible_namespaces_pin_acl_and_project_only_selectable_names_after_reopen() {
    let fixture = Fixture::new();
    let (db, sm, mut f) = fixture.qualified().await;
    let (route, activation) = source_route(&db);
    install_managed_catalog(&db, &fixture);
    install_grants(
        &db,
        &fixture,
        vec![original_grant(1, "ALL", "CATALOG", "lake")],
    );
    install_schema_scope(
        &db,
        &fixture,
        &["__pangrova_materializations", "private", "raw"],
    );
    for name in ["raw", "private", "__pangrova_materializations"] {
        let create = intent(
            &f,
            ManagedIcebergCatalogAction::CreateNamespace {
                permit: None,
                namespace: name.into(),
                properties: vec![("owner".into(), "sensitive".into())],
            },
        );
        let reply = apply_intent(
            &sm,
            &mut f,
            &db,
            &route,
            activation,
            create,
            name.as_bytes(),
            4,
        )
        .await;
        if name == "__pangrova_materializations" {
            assert!(
                matches!(
                    reply,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::PermissionDenied,
                        ..
                    }
                ),
                "{reply:?}"
            );
        } else {
            assert!(
                matches!(reply, TypedResponse::SourceAuthority(_)),
                "{reply:?}"
            );
        }
    }
    for (table, uuid) in [
        ("orders", 4),
        ("__PANGROVA_MAT_hidden", 5),
        ("__pg_dt_hidden", 6),
        ("events", 7),
    ] {
        let root = format!("/warehouse/lake/raw/{table}");
        let create = intent(
            &f,
            ManagedIcebergCatalogAction::CreateTable {
                permit: None,
                namespace: "raw".into(),
                table: table.into(),
                table_uuid: [uuid; 16],
                location: root.clone(),
                metadata_location: format!("{root}/metadata/1.json"),
                format_version: 2,
            },
        );
        let reply = apply_intent(
            &sm,
            &mut f,
            &db,
            &route,
            activation,
            create,
            table.as_bytes(),
            4,
        )
        .await;
        if uuid == 5 || uuid == 6 {
            assert!(
                matches!(
                    reply,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::PermissionDenied,
                        ..
                    }
                ),
                "{reply:?}"
            );
        } else {
            assert!(
                matches!(reply, TypedResponse::SourceAuthority(_)),
                "{reply:?}"
            );
        }
    }
    install_internal_names(&db, &fixture);
    install_schema_scope(&db, &fixture, &["raw"]);
    drop((sm, db));
    let (db, _reopened) = fixture.reopen().await.unwrap();
    let lookup = |query| read_state(&db, &fixture, &f, &route, query);
    let all = lookup(ManagedIcebergCatalogQuery::ListNamespaces).unwrap();
    assert_eq!(all.namespaces.len(), 1);
    assert_eq!(all.namespaces[0].namespace, "raw");
    assert!(lookup(ManagedIcebergCatalogQuery::Namespace {
        namespace: "private".into(),
    })
    .is_none());
    let visible = |authorization_revision| {
        read_state(
            &db,
            &fixture,
            &f,
            &route,
            ManagedIcebergCatalogQuery::VisibleNamespaces {
                authorization_revision,
            },
        )
    };
    assert!(visible(1).is_none());
    assert!(visible(3).is_none());
    let current = visible(2).expect("authorized SQL projection");
    assert!(current.present && current.tables.is_empty() && current.namespaces.is_empty());
    let projection = current.visible_names.unwrap();
    assert_eq!(projection.authorization_revision, 2);
    // The tenant allows only raw even with a catalog-wide SELECT.
    assert_eq!(projection.names, ["raw"]);
    let tables = |name: &str, revision| {
        read_state(
            &db,
            &fixture,
            &f,
            &route,
            ManagedIcebergCatalogQuery::VisibleTables {
                namespace: name.into(),
                authorization_revision: revision,
            },
        )
    };
    assert!(tables("raw", 1).is_none());
    assert!(tables("raw", 3).is_none());
    assert!(tables("private", 2).is_none());
    assert!(tables("__pangrova_materializations", 2).is_none());
    let current = tables("raw", 2).expect("authorized table names");
    assert!(current.present && current.tables.is_empty() && current.namespaces.is_empty());
    let projection = current.visible_names.unwrap();
    assert_eq!(projection.namespace.as_deref(), Some("raw"));
    assert_eq!(projection.authorization_revision, 2);
    assert_eq!(projection.names, ["events", "orders"]);
    let show = original_grant(2, "SHOW_SCHEMAS", "CATALOG", "lake");
    let mut one_table = original_grant(3, "SELECT", "TABLE", "lake");
    one_table.schema = Some("raw".into());
    one_table.table = Some("events".into());
    let show_tables = original_grant(5, "SHOW_TABLES", "CATALOG", "lake");
    install_grants(&db, &fixture, vec![show, one_table, show_tables]);
    assert!(tables("raw", 2)
        .unwrap()
        .visible_names
        .unwrap()
        .names
        .is_empty());
    assert!(visible(2).unwrap().visible_names.unwrap().names.is_empty());
    install_grants(
        &db,
        &fixture,
        vec![original_grant(4, "SELECT", "CATALOG", "lake")],
    );
    assert!(visible(2).is_none());
    assert!(tables("raw", 2).is_none());
}
