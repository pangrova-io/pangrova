// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{load_acl, snapshot::SourceSnapshotContext, tests::source_test_db};
use meta_protocol::{
    command::InstantValue,
    object::{ImmutableObjectRef, ObjectProvider},
    source::{
        acl::{
            DirectRoleAssignments, OriginalGrant, ReadColumn, RoleGrants, TenantAuthority,
            TenantMembership, TenantQueryLimits,
        },
        publication::validate_source_relative_record,
    },
    storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, ReadView};

const PRINCIPAL: &str = "reader";
const KEY: &str = "warehouse/events/metadata/v2.metadata.json";
const CUT: PersistedLogId = PersistedLogId {
    term: 1,
    node_id: 1,
    index: 12,
};
const NOW: InstantValue = InstantValue {
    epoch_second: 100,
    nano: 0,
};

fn table() -> ManagedIcebergTable {
    ManagedIcebergTable {
        ordinary: None,
        generated: None,
        column_tags: Default::default(),
        tenant: "tenant".into(),
        catalog: "lake".into(),
        catalog_incarnation: "d1".into(),
        catalog_revision: 1,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [3; 16],
        location: "s3://bucket/warehouse/events".into(),
        metadata_location: format!("s3://bucket/{KEY}"),
        previous_metadata_location: Some(
            "s3://bucket/warehouse/events/metadata/v1.metadata.json".into(),
        ),
        format_version: 2,
        head_revision: 2,
    }
}

fn signed() -> IcebergReadPolicy {
    let t = table();
    IcebergReadPolicy {
        table: t.table_identity(),
        catalog_incarnation: t.catalog_incarnation,
        table_uuid: t.table_uuid,
        principal: PRINCIPAL.into(),
        authorization_revision: 3,
        direct_roles: vec!["auditor".into()],
        head_revision: t.head_revision,
        metadata_location: t.metadata_location,
        snapshot_id: 19,
        metadata: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [8; 32],
            object_key: KEY.into(),
            version_id: "v2".into(),
            size_bytes: 512,
            content_sha256: [9; 32],
        },
        members: Vec::new(),
        row_filter: Some("id > 0".into()),
        columns: vec![ReadColumn {
            field_id: 1,
            name: "id".into(),
            readable: true,
            mask: Some("hide(id)".into()),
        }],
    }
}

fn grants(pattern: &str) -> AclCell {
    AclCell::RoleGrants(RoleGrants {
        role: "auditor".into(),
        grants: vec![OriginalGrant {
            id: 1,
            privilege: "SELECT".into(),
            object_type: "TABLE".into(),
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            table: Some(pattern.into()),
            column: None,
            with_grant_option: false,
            cascade_revoke: false,
            granted_by: None,
            granted_at: NOW,
            parent_grant_id: None,
        }],
    })
}

fn install(db: &GroupDb, limits: BatchLimits, cells: impl IntoIterator<Item = AclCell>) {
    let mut batch = AtomicBatch::new(limits);
    for cell in cells {
        batch
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(1).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
}

fn initialize(db: &GroupDb, limits: BatchLimits) {
    install(
        db,
        limits,
        [
            AclCell::Tenant(TenantAuthority {
                tenant: "tenant".into(),
                active: true,
                allowed_catalogs: vec!["lake".into()],
                allowed_schemas: vec!["raw".into()],
                query_limits: TenantQueryLimits {
                    max_concurrent_queries: 10,
                    max_queued_queries: 32,
                    max_daily_query_count: 100,
                    max_daily_scan_bytes: 10000,
                },
            }),
            AclCell::Membership(TenantMembership {
                tenant: "tenant".into(),
                principal: PRINCIPAL.into(),
                role: "auditor".into(),
            }),
            AclCell::DirectRoles(DirectRoleAssignments {
                principal: PRINCIPAL.into(),
                roles: vec!["auditor".into()],
            }),
            grants("*"),
            AclCell::AuthorizationRevision(3),
        ],
    );
}

fn read(
    view: &ReadView<'_>,
    table: &ManagedIcebergTable,
    revision: u64,
    records: usize,
) -> Option<IcebergReadPolicy> {
    let mut selected = Selected::at_prior(
        view,
        2,
        CUT,
        PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "node:1".into())],
            },
        },
        crate::ApplyLimits {
            max_anchors: 10,
            max_receipt_bytes: 32768,
            scan_records: records,
            scan_bytes: 1024 * 1024,
        },
    );
    let owned = load_acl(&mut selected, &table.tenant, PRINCIPAL).unwrap()?;
    selected
        .table_read_policy(table, &owned, PRINCIPAL, revision)
        .unwrap()
}

// Tenant, membership, direct roles, base role, delegation overlay (including
// absence), global revision and exact table policy all debit the pinned view.
const POLICY_RECORDS: usize = 7;

#[test]
fn iceberg_read_policy_requires_the_same_uuid_original_pointer_and_current_grant() {
    let (path, db, limits) = source_test_db("iceberg-acl");
    initialize(&db, limits);
    assert_eq!(
        read(&db.read_view().unwrap(), &table(), 3, POLICY_RECORDS),
        None
    );
    install(&db, limits, [AclCell::IcebergRead(Box::new(signed()))]);
    let pinned = db.read_view().unwrap();
    assert_eq!(read(&pinned, &table(), 3, POLICY_RECORDS), Some(signed()));
    assert_eq!(read(&pinned, &table(), 3, POLICY_RECORDS - 1), None);
    assert_eq!(read(&pinned, &table(), 3, 5), None);
    assert_eq!(read(&pinned, &table(), 2, POLICY_RECORDS), None);
    let reject = |change: fn(&mut ManagedIcebergTable)| {
        let mut current = table();
        change(&mut current);
        assert_eq!(read(&pinned, &current, 3, POLICY_RECORDS), None);
    };
    reject(|t| t.table_uuid = [4; 16]);
    reject(|t| t.table = "archive".into());
    reject(|t| t.catalog_incarnation = "replacement".into());
    reject(|t| t.head_revision = 1);
    reject(|t| t.metadata_location = t.previous_metadata_location.clone().unwrap());
    reject(|t| t.location = "s3://bucket/warehouse/other".into());
    // An old name-only grant cannot follow a replacement table, even with identical metadata.
    install(&db, limits, [grants("events")]);
    assert_eq!(
        read(&db.read_view().unwrap(), &table(), 3, POLICY_RECORDS),
        None
    );
    install(
        &db,
        limits,
        [grants("*"), AclCell::AuthorizationRevision(4)],
    );
    assert_eq!(
        read(&db.read_view().unwrap(), &table(), 3, POLICY_RECORDS),
        None
    );
    assert_eq!(
        read(&db.read_view().unwrap(), &table(), 4, POLICY_RECORDS),
        None
    );
    assert_eq!(read(&pinned, &table(), 3, POLICY_RECORDS), Some(signed()));
    drop(pinned);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn iceberg_read_policy_recovery_binds_current_roles_and_keeps_revoked_rows_inert() {
    let (path, db, limits) = source_test_db("iceberg-acl-recovery");
    initialize(&db, limits);
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let check = |policy: IcebergReadPolicy, budget| {
        let cell = AclCell::IcebergRead(Box::new(policy));
        let record = validate_source_relative_record(
            false,
            &cell.identity().key(2).unwrap()[9..],
            &cell.encode(1).unwrap(),
        )
        .unwrap();
        let pinned = db.read_view().unwrap();
        let mut recovery =
            SourceSnapshotContext::new(&pinned, 2, CUT, NOW, &provider, budget, 65536).unwrap();
        recovery.check(&record)
    };
    // A signed bootstrap roster may precede CREATE. It cannot refer to a future ACL.
    check(signed(), 3).unwrap();
    assert!(check(signed(), 2).is_err());
    let mut future = signed();
    future.authorization_revision += 1;
    assert!(check(future, 3).is_err());
    let mut wrong_roles = signed();
    wrong_roles.direct_roles = vec!["other".into()];
    assert!(check(wrong_roles, 3).is_err());
    let mut stranger = signed();
    stranger.principal = "other".into();
    assert!(check(stranger, 3).is_err());
    install(
        &db,
        limits,
        [
            AclCell::AuthorizationRevision(4),
            AclCell::DirectRoles(DirectRoleAssignments {
                principal: PRINCIPAL.into(),
                roles: vec![],
            }),
        ],
    );
    check(signed(), 1).unwrap();
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn iceberg_read_policy_denies_a_nested_table_sharing_a_parent_metadata_prefix() {
    use meta_protocol::source::acl::{IcebergReadMember, IcebergReadRole};
    let (path, db, limits) = source_test_db("iceberg-nested");
    initialize(&db, limits);
    let mut policy = signed();
    let nested = "warehouse/events/metadata/nested";
    policy.metadata.object_key = format!("{nested}/metadata/v2.metadata.json");
    policy.metadata_location = format!("s3://bucket/{}", policy.metadata.object_key);
    policy.members = [
        (IcebergReadRole::ManifestList, "list.avro"),
        (IcebergReadRole::Manifest, "manifest.avro"),
    ]
    .into_iter()
    .map(|(role, name)| IcebergReadMember {
        role,
        revision: ImmutableObjectRef {
            object_key: format!("{nested}/metadata/{name}"),
            ..policy.metadata.clone()
        },
    })
    .collect();
    install(
        &db,
        limits,
        [AclCell::IcebergRead(Box::new(policy.clone()))],
    );
    let pinned = db.read_view().unwrap();
    let mut current = table();
    current.metadata_location = policy.metadata_location.clone();
    assert_eq!(read(&pinned, &current, 3, POLICY_RECORDS), None);
    current.location = format!("s3://bucket/{nested}");
    assert_eq!(read(&pinned, &current, 3, POLICY_RECORDS), Some(policy));
    drop(pinned);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn iceberg_column_tag_requires_the_same_field_and_authority_at_commit() {
    use crate::source::iceberg::{plan, PlanDecision};
    use meta_protocol::managed::iceberg::{
        ColumnTagChange, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent,
        ManagedIcebergNamespace,
    };
    use meta_protocol::source::publication::SourceCell;
    let (path, db, limits) = source_test_db("iceberg-tag");
    initialize(&db, limits);
    install(&db, limits, [AclCell::IcebergRead(Box::new(signed()))]);
    let current = table();
    let namespace = ManagedIcebergNamespace {
        tenant: current.tenant.clone(),
        catalog: current.catalog.clone(),
        catalog_incarnation: current.catalog_incarnation.clone(),
        catalog_revision: current.catalog_revision,
        namespace: current.namespace.clone(),
        revision: 1,
        properties: vec![],
    };
    let mut batch = AtomicBatch::new(limits);
    for row in [
        SourceCell::ManagedIcebergNamespace(Box::new(namespace)),
        SourceCell::ManagedIcebergTable(Box::new(current.clone())),
        SourceCell::IcebergRoot(Box::new(current.identity())),
        SourceCell::IcebergUuid(Box::new(current.identity())),
    ] {
        batch
            .put(Family::State, &row.key(2).unwrap(), &row.encode(1).unwrap())
            .unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let decide = |field_id, auth, rev, uuid, head| {
        let intent = ManagedIcebergCatalogIntent {
            coordinator_certificate_sha256: [3; 32],
            tenant: current.tenant.clone(),
            principal: PRINCIPAL.into(),
            catalog: current.catalog.clone(),
            catalog_incarnation: current.catalog_incarnation.clone(),
            catalog_revision: current.catalog_revision,
            action: ManagedIcebergCatalogAction::ColumnTag {
                namespace: current.namespace.clone(),
                table: current.table.clone(),
                table_uuid: uuid,
                expected_head_revision: head,
                expected_metadata_location: current.metadata_location.clone(),
                change: ColumnTagChange {
                    authorization_revision: auth,
                    expected_tag_revision: rev,
                    field_id,
                    column: "id".into(),
                    key: "classification".into(),
                    value: Some("internal".into()),
                },
            },
        };
        let view = db.read_view().unwrap();
        let mut selected = Selected::at_prior(
            &view,
            2,
            CUT,
            PersistedStoredMembership {
                log_id: None,
                membership: PersistedMembership {
                    configs: vec![vec![1]],
                    nodes: vec![(1, "node:1".into())],
                },
            },
            crate::ApplyLimits {
                max_anchors: 10,
                max_receipt_bytes: 32768,
                scan_records: 16,
                scan_bytes: 1024 * 1024,
            },
        );
        matches!(
            plan(&mut selected, &intent, CUT.index + 1).unwrap(),
            PlanDecision::Applied { .. }
        )
    };
    assert!(decide(1, 3, 0, current.table_uuid, 2));
    assert!(!decide(2, 3, 0, current.table_uuid, 2));
    assert!(!decide(1, 2, 0, current.table_uuid, 2));
    assert!(!decide(1, 3, 1, current.table_uuid, 2));
    assert!(!decide(1, 3, 0, [4; 16], 2));
    assert!(!decide(1, 3, 0, current.table_uuid, 1));
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

mod generated;
mod ordinary_first;
