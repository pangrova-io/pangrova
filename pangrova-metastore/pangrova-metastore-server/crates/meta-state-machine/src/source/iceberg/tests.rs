//! Valid catalog inputs can exceed a persisted revision or merged property
//! budget. Keep those conflicts distinct from an unreadable selected cell.
mod ordinary_create;
use super::*;
use crate::ApplyLimits;
use meta_protocol::{
    managed::iceberg::{ManagedIcebergCatalogAction::*, MAX_PROPERTIES, MAX_PROPERTY_TOTAL_BYTES},
    source::publication::SourceIntent,
    storage::{PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity,
};

const LAST: u64 = i64::MAX as u64;
const LOCATION: &str = "/warehouse/events/metadata/a.json";

fn with_db(name: &str, test: impl FnOnce(&GroupDb, BatchLimits)) {
    let root = std::env::temp_dir().join(format!("meta-iceberg-{name}-{}", std::process::id()));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let limits = BatchLimits::new(16, 4096, 128 * 1024, 4 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(
        &path,
        &StorageIdentity::new(b"test-iceberg", b"test-format", 128).unwrap(),
        limits,
    )
    .unwrap();
    test(&db, limits);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

fn namespace(revision: u64, properties: Vec<(String, String)>) -> SourceCell {
    SourceCell::ManagedIcebergNamespace(Box::new(ManagedIcebergNamespace {
        tenant: "tenant".into(),
        catalog: "lake".into(),
        catalog_incarnation: "lake-1".into(),
        catalog_revision: 2,
        namespace: "raw".into(),
        revision,
        properties,
    }))
}

fn table(head_revision: u64) -> SourceCell {
    SourceCell::ManagedIcebergTable(Box::new(ManagedIcebergTable {
        ordinary: None,
        generated: None,
        column_tags: Default::default(),
        tenant: "tenant".into(),
        catalog: "lake".into(),
        catalog_incarnation: "lake-1".into(),
        catalog_revision: 2,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        location: "/warehouse/events".into(),
        metadata_location: LOCATION.into(),
        previous_metadata_location: None,
        format_version: 2,
        head_revision,
    }))
}

fn put(db: &GroupDb, limits: BatchLimits, cell: SourceCell) {
    let mut batch = AtomicBatch::new(limits);
    let records = match &cell {
        SourceCell::ManagedIcebergTable(table) => {
            crate::source::table::LogicalRow::records(table.as_ref())
        }
        _ => vec![cell],
    };
    for cell in records {
        batch
            .put(
                Family::State,
                &cell.key(1).unwrap(),
                &cell.encode(9).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
}

fn decide(db: &GroupDb, action: ManagedIcebergCatalogAction) -> io::Result<PlanDecision> {
    let intent = SourceIntent::ManagedIcebergCatalog(ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: [5; 32],
        tenant: "tenant".into(),
        principal: "writer".into(),
        catalog: "lake".into(),
        catalog_incarnation: "lake-1".into(),
        catalog_revision: 2,
        action,
    });
    let body = intent.encode_body().unwrap();
    let SourceIntent::ManagedIcebergCatalog(intent) =
        SourceIntent::decode_body(intent.discriminator(), &body).unwrap()
    else {
        unreachable!()
    };
    let view = db.read_view().unwrap();
    let mut selected = Selected::at_prior(
        &view,
        1,
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: 10,
        },
        PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "node:1".into())],
            },
        },
        ApplyLimits {
            max_anchors: 10,
            max_receipt_bytes: 32768,
            scan_records: 64,
            scan_bytes: 1024 * 1024,
        },
    );
    let decision = plan(&mut selected, &intent, 11)?;
    assert!(!selected.exhausted);
    if let PlanDecision::Applied { changes, outcome } = &decision {
        assert!(intent.matches_outcome(outcome));
        for change in changes {
            if let Change::Put(key, raw) = change {
                if let Ok((revision, cell @ AclCell::OrdinaryRead(_))) = AclCell::decode(raw) {
                    assert_eq!(revision, 11);
                    assert_eq!(&cell.identity().key(1).unwrap(), key);
                    continue;
                }
                let (revision, record) = SourceCell::decode(raw).unwrap();
                assert_eq!(revision, 11);
                assert_eq!(&record.key(1).unwrap(), key);
            }
        }
    }
    Ok(decision)
}

fn alter(
    expected_revision: u64,
    updates: Vec<(String, String)>,
    removals: Vec<String>,
) -> ManagedIcebergCatalogAction {
    AlterNamespace {
        namespace: "raw".into(),
        expected_revision,
        updates,
        removals,
    }
}

#[test]
fn last_revision_can_be_reached_and_dropped_but_never_advanced() {
    with_db("revision", |db, limits| {
        for base in [LAST - 1, LAST] {
            put(db, limits, namespace(base, Vec::new()));
            put(db, limits, table(base));
            for action in [
                alter(base, vec![("key".into(), "value".into())], vec![]),
                CommitTable {
                    namespace: "raw".into(),
                    table: "events".into(),
                    table_uuid: [7; 16],
                    expected_head_revision: base,
                    expected_metadata_location: LOCATION.into(),
                    format_version: 2,
                    next_metadata_location: "/warehouse/events/metadata/b.json".into(),
                    permit: None,
                },
                RenameTable {
                    permit: None,
                    namespace: "raw".into(),
                    table: "events".into(),
                    table_uuid: [7; 16],
                    expected_head_revision: base,
                    expected_metadata_location: LOCATION.into(),
                    new_namespace: "raw".into(),
                    new_table: "renamed".into(),
                },
            ] {
                match decide(db, action).unwrap() {
                    PlanDecision::Conflict => assert_eq!(base, LAST),
                    PlanDecision::Applied { outcome, .. } => {
                        assert_eq!(base, LAST - 1);
                        assert_eq!(
                            if outcome.action == 2 {
                                outcome.namespace_revision
                            } else {
                                outcome.head_revision
                            },
                            LAST
                        );
                    }
                }
            }
        }
        let drop = DropTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: LAST,
            expected_metadata_location: LOCATION.into(),
        };
        assert!(matches!(
            decide(db, drop).unwrap(),
            PlanDecision::Applied { .. }
        ));
    })
}

#[test]
fn alter_charges_only_the_final_property_count_and_utf8_bytes() {
    with_db("properties", |db, limits| {
        let by_count = (0..MAX_PROPERTIES)
            .map(|i| (format!("k{i:03}"), "v".to_string()))
            .collect();
        // Four ASCII key bytes and 510 two-byte characters per entry.
        let by_bytes = (0..MAX_PROPERTY_TOTAL_BYTES / 1024)
            .map(|i| (format!("k{i:03}"), "é".repeat(510)))
            .collect();
        for properties in [by_count, by_bytes] {
            let original = namespace(1, properties);
            let key = original.key(1).unwrap();
            let raw = original.encode(9).unwrap();
            put(db, limits, original);
            let extra = vec![("next".into(), "v".into())];
            assert!(matches!(
                decide(db, alter(1, extra.clone(), vec![])).unwrap(),
                PlanDecision::Conflict
            ));
            assert_eq!(db.read(Family::State, &key).unwrap().unwrap(), raw);
            assert!(matches!(
                decide(db, alter(1, extra, vec!["k000".into()])).unwrap(),
                PlanDecision::Applied { .. }
            ));
        }
    })
}

#[test]
fn exhausted_revision_cannot_mask_a_corrupt_or_future_selected_row() {
    with_db("corruption", |db, limits| {
        let cell = namespace(LAST, vec![]);
        let mut corrupt = cell.encode(9).unwrap();
        corrupt[0] ^= 1;
        for raw in [
            corrupt,
            cell.encode(11).unwrap(),
            table(LAST).encode(9).unwrap(),
        ] {
            let mut batch = AtomicBatch::new(limits);
            batch
                .put(Family::State, &cell.key(1).unwrap(), &raw)
                .unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            assert!(decide(db, alter(LAST, vec![("key".into(), "v".into())], vec![])).is_err());
        }
    })
}

#[test]
fn missing_wrong_or_stale_reverse_index_cannot_authorize_a_rename() {
    with_db("damaged-index", |db, limits| {
        put(db, limits, namespace(1, vec![]));
        let rename = RenameTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: LOCATION.into(),
            new_namespace: "raw".into(),
            new_table: "renamed".into(),
        };
        let SourceCell::ManagedIcebergTable(mut row) = table(1) else {
            unreachable!()
        };
        let indexes = identity::indexes(row.identity());
        row.table = "foreign".into();
        for (index, other) in indexes.into_iter().zip(identity::indexes(row.identity())) {
            let key = index.key(1).unwrap();
            assert_eq!(other.key(1).unwrap(), key);
            for (replacement, stale) in [
                (None, false),
                (Some(other.encode(9).unwrap()), false),
                (Some(index.encode(8).unwrap()), true),
            ] {
                put(db, limits, table(1));
                let mut batch = AtomicBatch::new(limits);
                if let Some(value) = replacement {
                    batch.put(Family::State, &key, &value).unwrap();
                } else {
                    batch.delete(Family::State, &key).unwrap();
                }
                assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
                let decision = decide(db, rename.clone());
                if stale {
                    assert!(decision
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("revisions differ"));
                } else {
                    assert!(matches!(decision.unwrap(), PlanDecision::Conflict));
                }
            }
        }
    })
}

#[test]
fn unproven_pointer_change_cannot_race_a_rule_on_the_same_tenant_and_uuid() {
    use meta_protocol::source::quality::{QualityCell, QualityName};
    with_db("quality-cas", |db, limits| {
        put(db, limits, namespace(1, Vec::new()));
        put(db, limits, table(1));
        let action = CommitTable {
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: LOCATION.into(),
            format_version: 2,
            next_metadata_location: "/warehouse/events/metadata/b.json".into(),
            permit: None,
        };
        for (tenant, uuid, blocked) in [
            ("elsewhere", [7; 16], false),
            ("tenant", [8; 16], false),
            ("tenant", [7; 16], true),
        ] {
            let index = QualityCell::Name(QualityName {
                rule_id: 9,
                tenant: tenant.into(),
                table_uuid: uuid,
                name: "valid".into(),
                principal: None,
            });
            let mut batch = AtomicBatch::new(limits);
            batch
                .put(
                    Family::State,
                    &index.key(1).unwrap(),
                    &index.encode(9).unwrap(),
                )
                .unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            let plan = decide(db, action.clone()).unwrap();
            assert_eq!(matches!(plan, PlanDecision::Conflict), blocked);
        }
    });
}

#[test]
fn materialization_occupies_original_namespace_and_prevents_table_shadowing() {
    use meta_protocol::source::materialization::MaterializationCell as Cell;
    with_db("publication-name", |db, limits| {
        put(db, limits, namespace(1, vec![]));
        let create = CreateTable {
            permit: None,
            namespace: "raw".into(),
            table: "daily".into(),
            table_uuid: [8; 16],
            location: "/warehouse/daily".into(),
            metadata_location: "/warehouse/daily/metadata/init.json".into(),
            format_version: 2,
        };
        let drop_namespace = DropNamespace {
            namespace: "raw".into(),
            expected_revision: 1,
        };
        let install = |incarnation: &str, id: u8| {
            let mut head = crate::source::tests::publication("daily", id);
            head.id.name.schema = "raw".into();
            head.id.catalog_incarnation = incarnation.into();
            head.suspended = true;
            let mut batch = AtomicBatch::new(limits);
            for cell in [
                Cell::Clock("tenant".into()),
                Cell::Generation(head.id.clone()),
                Cell::Head(Box::new(head)),
            ] {
                batch
                    .put(
                        Family::State,
                        &cell.key(1).unwrap(),
                        &cell.encode(8).unwrap(),
                    )
                    .unwrap();
            }
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        };
        install("retired", 3);
        assert!(matches!(
            decide(db, create.clone()).unwrap(),
            PlanDecision::Applied { .. }
        ));
        assert!(matches!(
            decide(db, drop_namespace.clone()).unwrap(),
            PlanDecision::Applied { .. }
        ));
        install("lake-1", 4);
        assert!(matches!(
            decide(db, create).unwrap(),
            PlanDecision::Conflict
        ));
        assert!(matches!(
            decide(db, drop_namespace).unwrap(),
            PlanDecision::Conflict
        ));
        put(db, limits, table(1));
        let rename = RenameTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: LOCATION.into(),
            new_namespace: "raw".into(),
            new_table: "daily".into(),
        };
        assert!(matches!(
            decide(db, rename).unwrap(),
            PlanDecision::Conflict
        ));
    });
}

#[test]
fn generated_model_index_follows_uuid_and_is_removed_only_with_the_live_binding() {
    use meta_protocol::managed::iceberg::{GeneratedColumns, ModelReference, PinnedModelRevision};
    with_db("generated-index", |db, limits| {
        put(db, limits, namespace(1, vec![]));
        let SourceCell::ManagedIcebergTable(mut row) = table(1) else {
            unreachable!()
        };
        let uri = "s3://bucket/warehouse/events/metadata/a.json";
        row.location = "s3://bucket/warehouse/events".into();
        row.metadata_location = uri.into();
        row.generated = Some(Box::new(GeneratedColumns {
            metadata: meta_protocol::object::ImmutableObjectRef {
                provider: meta_protocol::object::ObjectProvider::S3,
                scope_sha256: [18; 32],
                object_key: "warehouse/events/metadata/a.json".into(),
                version_id: "version-1".into(),
                size_bytes: 79,
                content_sha256: [19; 32],
            },
            snapshot: None,
            declaration: [8; 32],
            models: vec![PinnedModelRevision {
                name: "vec".into(),
                incarnation: [6; 16],
                version: 4,
                dimension: 384,
                digest: [9; 32],
            }],
        }));
        let reverse = row.model_references().next().unwrap();
        let index = reverse.key(1).unwrap();
        assert!(index.starts_with(&ModelReference::prefix(1, "tenant", "vec").unwrap()));
        for (tenant, name) in [("foreign", "vec"), ("tenant", "vector"), ("tenant", "ve")] {
            assert!(!index.starts_with(&ModelReference::prefix(1, tenant, name).unwrap()));
        }
        put(db, limits, SourceCell::ManagedIcebergTable(row));
        let replacement = CommitTable {
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: uri.into(),
            format_version: 2,
            next_metadata_location: "s3://bucket/warehouse/events/metadata/b.json".into(),
            permit: None,
        };
        assert!(matches!(
            decide(db, replacement).unwrap(),
            PlanDecision::Conflict
        ));
        let rename = RenameTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: uri.into(),
            new_namespace: "raw".into(),
            new_table: "later".into(),
        };
        let PlanDecision::Applied { changes, .. } = decide(db, rename).unwrap() else {
            unreachable!()
        };
        assert!(changes.iter().any(|change|matches!(change,Change::Put(k,raw) if k==&index && SourceCell::decode(raw).unwrap()==(11,SourceCell::ModelReference(Box::new(reverse.clone()))))));
        let drop = DropTable {
            permit: None,
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: uri.into(),
        };
        let PlanDecision::Applied { changes, .. } = decide(db, drop.clone()).unwrap() else {
            unreachable!()
        };
        assert!(changes
            .iter()
            .any(|change| matches!(change,Change::Delete(key) if key==&index)));
        let mut damaged = AtomicBatch::new(limits);
        damaged.delete(Family::State, &index).unwrap();
        assert_eq!(db.commit(damaged).unwrap(), CommitOutcome::Applied);
        assert!(!matches!(
            decide(db, drop),
            Ok(PlanDecision::Applied { .. })
        ));
    });
}
