//! Real meta-storage + production signed source bootstrap fixture for the
//! current catalog/ACL metadata read. The fixture state is actual canonical
//! bootstrap state, not a synthetic derived ACL cache.
use super::{ApplyLimits, SnapshotRuntimeLimits, StateMachine};
use super::execution_domain_native::{QualifiedExecutionFixture, qualify_execution_domain};
use super::root_recovery_local::tests::{self as root};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    entry_model::EntryLimits,
    root_directory_model::{
        RootActorEnrollment, RootActorProcess, RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    snapshot_model::SnapshotLimits,
    source_acl_model::{AclCell, OriginalGrant, RoleGrants},
    state_model::{self, GroupPlacementIdentity},
    storage_model::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
    source_transport_model::SourceTransportActor,
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory,
};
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
    InstantValue { epoch_second, nano: 0 }
}
fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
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
    state_model::decode_active_generation(
        &value(db, Family::HardState, state_model::ACTIVE_GENERATION_KEY),
    )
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
            "meta-source-catalog-acl-{}-{}",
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
        let features = 1 | 4 | 8 | 32 | 64 | 128
            | meta_protocol::managed_format_model::MANAGED_SOURCE_FEATURES
            | meta_protocol::query_journal_acceptance::FEATURE_QUERY_JOURNAL;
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
                cluster_incarnation: b"actual-source-catalog-acl".to_vec(),
                group_id: b"root".to_vec(),
                node_id: 1,
                storage_generation: 1,
            },
            batch: BatchLimits::new(4096, 16384, entry.max_encoded_entry_bytes().unwrap(), 128 * 1024 * 1024)
                .unwrap(),
            entry,
            apply: ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: meta_protocol::source_scope_policy::sql_roster_required_scan_bounds().unwrap().0,
                scan_bytes: 8 * 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 8192,
                max_records: 8192,
                max_stream_bytes: super::execution_domain_native::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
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
                uniqueness_bytes: usize::try_from(super::execution_domain_native::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES)
                    .unwrap(),
            },
            crypto: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        }
    }
    #[inline(never)]
    fn qualified(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = (GroupDb, StateMachine, QualifiedExecutionFixture)> + Send + '_>,
    > {
        Box::pin(async move {
            let (db, mut sm) = StateMachine::create_new(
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
        &state_model::route_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    );
    let (_, route, activation) = state_model::decode_route(&raw).unwrap();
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
        &meta_protocol::root_directory_model::actor_enrollment_key(g, f.certificate).unwrap(),
    );
    let (_, actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
    let process = RootActorProcess::for_actor(&actor).unwrap();
    let process_raw = value(db, Family::State, &process.key(g).unwrap());
    let registry_scope =
        meta_protocol::source_transport_model::registry_scope(&RootActorRole::Coordinator).unwrap();
    let (_, registry, _) = state_model::decode_route(
        &value(db, Family::State, &state_model::route_key(g, registry_scope).unwrap()),
    )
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

fn put_cell(db: &GroupDb, fixture: &Fixture, cell: &AclCell, revision: u64) {
    let g = generation(db);
    let mut batch = AtomicBatch::new(fixture.batch);
    batch
        .put(
            Family::State,
            &cell.identity().key(g).unwrap(),
            &cell.encode(revision).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
}

fn original_grant(
    id: u64,
    privilege: &str,
    object_type: &str,
    catalog: &str,
    schema: Option<&str>,
    table: Option<&str>,
) -> OriginalGrant {
    OriginalGrant {
        id,
        privilege: privilege.into(),
        object_type: object_type.into(),
        catalog: Some(catalog.into()),
        schema: schema.map(str::to_owned),
        table: table.map(str::to_owned),
        column: None,
        with_grant_option: false,
        cascade_revoke: false,
        granted_by: Some("owner".into()),
        granted_at: t(1),
        parent_grant_id: None,
    }
}

#[tokio::test]
async fn actual_source_catalog_acl_read_enforces_current_grants_revocation_and_actor() {
    let fixture = Fixture::new();
    let (db, sm, f) = fixture.qualified().await;
    let g = generation(&db);
    let (source, _) = source_route(&db);
    let applied = PersistedLogId::decode(&value(&db, Family::HardState, state_model::LAST_APPLIED_KEY)).unwrap();
    let membership = PersistedStoredMembership::decode(
        &value(&db, Family::HardState, state_model::APPLIED_MEMBERSHIP_KEY),
        fixture.entry.membership,
    )
    .unwrap();
    let now = InstantValue {
        epoch_second: f.root.base.epoch_second + 5,
        nano: f.root.base.nano,
    };
    let transport = coordinator_transport(&db, &f, &source);

    let read = |view: &meta_storage::ReadView<'_>,
                check: Option<meta_state_machine::CatalogAclCheck>,
                expected: Option<u64>| {
        meta_state_machine::read_catalog_acl(
            view,
            g,
            applied,
            &source,
            "tenant-a",
            "alice",
            check.as_ref(),
            expected,
            &transport,
            now,
            membership.clone(),
            fixture.apply,
        )
        .unwrap()
    };

    // The signed initial roster has an active tenant and INSERT-only grant.
    let view = db.read_view().unwrap();
    let initial = read(&view, None, None).expect("active tenant membership is readable");
    assert_eq!(initial.tenant.tenant, "tenant-a");
    assert!(initial.tenant.active);
    assert_eq!(initial.tenant.allowed_catalogs, vec!["lake".to_string()]);
    assert_eq!(initial.tenant.allowed_schemas, vec!["raw".to_string()]);
    assert_eq!(initial.membership.principal, "alice");
    assert_eq!(initial.direct_roles.roles, vec!["writer".to_string()]);
    assert_eq!(initial.role_grants.len(), 1);
    assert_eq!(initial.role_grants[0].role, "writer");
    assert_eq!(initial.catalogs.len(), 1);
    assert_eq!(initial.catalogs[0].name, "lake");
    assert_eq!(initial.catalogs[0].revision, 1);
    assert!(!initial.checked && !initial.authorized, "unchecked read is not a grant");
    // INSERT does not satisfy SQL metadata privileges.
    let select = meta_state_machine::CatalogAclCheck {
        privilege: "SELECT".into(),
        catalog: "lake".into(),
        schema: Some("raw".into()),
        table: Some("events".into()),
    };
    let denied = read(&view, Some(select.clone()), None).unwrap();
    assert!(denied.checked && !denied.authorized);
    // Foreign tenant, missing principal and wrong actor certificate fail closed.
    let foreign_tenant = meta_state_machine::read_catalog_acl(
        &view, g, applied, &source, "tenant-b", "alice", None, None, &transport, now,
        membership.clone(), fixture.apply,
    ).unwrap();
    assert!(foreign_tenant.is_none());
    let missing_principal = meta_state_machine::read_catalog_acl(
        &view, g, applied, &source, "tenant-a", "bob", None, None, &transport, now,
        membership.clone(), fixture.apply,
    ).unwrap();
    assert!(missing_principal.is_none());
    let mut wrong_actor = transport.clone();
    wrong_actor.certificate_sha256[0] ^= 1;
    let denied_actor = meta_state_machine::read_catalog_acl(
        &view, g, applied, &source, "tenant-a", "alice", None, None, &wrong_actor, now,
        membership.clone(), fixture.apply,
    ).unwrap();
    assert!(denied_actor.is_none());
    drop(view);

    // Current grants: catalog/schema/table metadata privileges and SELECT.
    let granted = RoleGrants {
        role: "writer".into(),
        grants: vec![
            original_grant(11, "SELECT", "TABLE", "lake", Some("raw"), Some("events")),
            original_grant(12, "SHOW_SCHEMAS", "CATALOG", "lake", None, None),
            original_grant(13, "SHOW_TABLES", "SCHEMA", "lake", Some("raw"), None),
            original_grant(14, "SHOW_COLUMNS", "TABLE", "lake", Some("raw"), Some("events")),
        ],
    };
    put_cell(&db, &fixture, &AclCell::RoleGrants(granted), applied.index);
    put_cell(&db, &fixture, &AclCell::AuthorizationRevision(2), applied.index);
    let view = db.read_view().unwrap();
    let allowed = read(&view, Some(select.clone()), Some(2)).unwrap();
    assert!(allowed.checked && allowed.authorized);
    assert_eq!(allowed.authorization_revision, 2);
    let stale = read(&view, Some(select.clone()), Some(1));
    assert!(stale.is_none(), "stale expected ACL revision is denied");
    let show_schemas = meta_state_machine::CatalogAclCheck {
        privilege: "SHOW_SCHEMAS".into(),
        catalog: "lake".into(),
        schema: None,
        table: None,
    };
    assert!(read(&view, Some(show_schemas.clone()), Some(2)).unwrap().authorized);
    let show_tables = meta_state_machine::CatalogAclCheck {
        privilege: "SHOW_TABLES".into(),
        catalog: "lake".into(),
        schema: Some("raw".into()),
        table: None,
    };
    assert!(read(&view, Some(show_tables), Some(2)).unwrap().authorized);
    let show_columns = meta_state_machine::CatalogAclCheck {
        privilege: "SHOW_COLUMNS".into(),
        catalog: "lake".into(),
        schema: Some("raw".into()),
        table: Some("events".into()),
    };
    assert!(read(&view, Some(show_columns), Some(2)).unwrap().authorized);
    // Target shape is exact: SHOW_TABLES cannot be claimed for a table object.
    let wrong_shape = meta_state_machine::CatalogAclCheck {
        privilege: "SHOW_TABLES".into(),
        catalog: "lake".into(),
        schema: Some("raw".into()),
        table: Some("events".into()),
    };
    assert!(!read(&view, Some(wrong_shape), Some(2)).unwrap().authorized);
    drop(view);

    // Revocation removes the effective grants and advances the ACL revision.
    let revoked = RoleGrants {
        role: "writer".into(),
        grants: vec![original_grant(
            11, "INSERT", "TABLE", "lake", Some("raw"), Some("events"),
        )],
    };
    put_cell(&db, &fixture, &AclCell::RoleGrants(revoked), applied.index);
    put_cell(&db, &fixture, &AclCell::AuthorizationRevision(3), applied.index);
    let view = db.read_view().unwrap();
    assert!(!read(&view, Some(select.clone()), Some(3)).unwrap().authorized);
    assert!(read(&view, Some(select.clone()), Some(2)).is_none());
    drop(view);

    // An inactive actor enrollment is denied even with a byte-identical proof.
    let actor_raw = value(
        &db,
        Family::State,
        &meta_protocol::root_directory_model::actor_enrollment_key(g, f.certificate).unwrap(),
    );
    let (actor_revision, mut actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
    assert_eq!(actor_revision, f.enrollment_revision);
    actor.active = false;
    let mut batch = AtomicBatch::new(fixture.batch);
    batch
        .put(
            Family::State,
            &meta_protocol::root_directory_model::actor_enrollment_key(g, f.certificate).unwrap(),
            &actor.encode(actor_revision).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let view = db.read_view().unwrap();
    assert!(read(&view, None, None).is_none());
    drop(view);
    drop(sm);
    drop(db);
}
